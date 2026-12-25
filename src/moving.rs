//! The part of the agents in moving a volume to another node.
//!
//! The controller says where a volume has to be (`spec.node`), asks the agent of that node for
//! the copy in a `LocalCSIAgentOperation`, and, once the copy is complete, says where the volume
//! is (`status.node`). The agent of the node a volume was sent to fetches it into `incoming` and
//! reports in the status of the operation; the agent of the node that holds the data gives it
//! out, to that node only and only while nothing uses the volume.
//!
//! A `Copy` fetches a volume that pods still write to, into the same place: the `Sync` that
//! follows it has only what changed since to bring over. A `Cancel` stops the chain it belongs
//! to on the node and removes the copy.
//!
//! How the data travels is up to the pool. A volume that is a directory is fetched with rsync;
//! one that is a block device is fetched as the blocks its copy lacks ([`crate::blocks`]).

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use futures_util::{FutureExt, StreamExt};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use kube::api::{Api, Patch, PatchParams};
use kube::runtime::{WatchStreamExt, reflector, watcher};
use serde_json::json;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

use crate::{api, backend, blocks, config, locks, metrics, tls, transfer, volumes};

/// How often the receiving node reports how much of a volume has arrived.
const PROGRESS: Duration = Duration::from_secs(10);

/// How long the receiving node waits after a failed attempt.
const RETRY: Duration = Duration::from_secs(15);

/// Passes over a volume in use that a `Copy` makes: the first brings the volume, the second
/// what changed during the first, which leaves the `Sync` little to do.
const WARM_PASSES: u32 = 2;

/// `Copy` operations a node makes at a time. They wait for nobody, and have slots of their own:
/// a move a pod waits for is not held up by them.
const WARM_CONCURRENCY: usize = 1;

/// The node `volume` has to be fetched from, when it is on its way to `node`.
pub fn wanted<'a>(volume: &'a api::LocalPathVolume, node: &str) -> Option<&'a str> {
    let moving = volume.spec.mobility == api::Mobility::Floating && volume.metadata.deletion_timestamp.is_none();
    (moving && volume.destination() == Some(node)).then(|| volume.data_node())
}

/// The node `volume` has to be fetched from, when it is on its way to `node`: it follows its pod
/// there ([`wanted`]), or a migration takes it there, whatever its mobility.
pub fn sent<'a>(
    volume: &'a api::LocalPathVolume,
    node: &str,
    operations: &[Arc<api::LocalCSIAgentOperation>],
) -> Option<&'a str> {
    wanted(volume, node).or_else(|| {
        let migration = volume.migration(operations.iter().map(AsRef::as_ref));
        migration.filter(|operation| operation.spec.node == node).map(|_| volume.data_node())
    })
}

/// The volume, when the node `holder` may give it out to the node `asker` for the last pass of
/// a migration, `operation`; `Err` is the refusal. Unlike [`may_fetch`] this does not wait for the
/// volume to be detached from `holder`: a pod that came back there keeps the attachment, and
/// gets no volume, since `NodePublishVolume` refuses a volume sent elsewhere. Whether anything
/// has the volume mounted is for the caller to look at.
pub fn may_finish<'a>(
    volume: Option<&'a api::LocalPathVolume>,
    operation: &api::LocalCSIAgentOperation,
    name: &str,
    holder: &str,
    asker: &str,
) -> Result<&'a api::LocalPathVolume, Refusal> {
    let operation_name = operation.metadata.name.clone().unwrap_or_default();
    let spec = &operation.spec;
    if spec.kind != api::OperationType::Sync
        || spec.node != asker
        || spec.volume != name
        || operation.source_node() != Some(holder)
    {
        return Err(Refusal::NotAsked {
            operation: operation_name,
            asker: asker.to_string(),
            volume: name.to_string(),
            holder: holder.to_string(),
        });
    }
    let Some(volume) = volume else { return Err(Refusal::NoVolume(name.to_string())) };
    if volume.data_node() != holder {
        return Err(Refusal::NotHere { volume: name.to_string(), holder: holder.to_string() });
    }
    if !operation.syncs(volume) || volume.metadata.deletion_timestamp.is_some() {
        return Err(Refusal::Outdated { operation: operation_name, volume: name.to_string() });
    }
    Ok(volume)
}

/// Why a node does not give a volume out. The node that asked is told it as a text, and
/// writes it into the status of the volume.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Refusal {
    #[error("{0:?} is not a volume name")]
    NotAName(String),
    /// The API server could not be asked who may have the volume; `error` is what it said.
    #[error("node {holder}: Kubernetes API: {error}")]
    Api { holder: String, error: String },
    #[error("the certificate presented is not the one of the agent of node {0}")]
    Stranger(String),
    #[error("volume {0} does not exist")]
    NoVolume(String),
    #[error("volume {volume} is not on node {holder}")]
    NotHere { volume: String, holder: String },
    #[error("volume {volume} is not on its way to node {asker}")]
    NotSent { volume: String, asker: String },
    #[error("volume {volume} is still attached to node {node}")]
    Attached { volume: String, node: String },
    #[error("node {holder} has no pool {pool}")]
    NoPool { holder: String, pool: String },
    #[error("mountinfo: {0}")]
    Mountinfo(String),
    #[error("pool {pool} on node {holder} is {state:?}")]
    PoolNotReady { holder: String, pool: String, state: api::PoolState },
    #[error("volume {volume} has no directory on node {holder}")]
    NoDirectory { volume: String, holder: String },
    #[error("volume {volume} is still mounted on node {holder} at {}", .at.display())]
    Mounted { volume: String, holder: String, at: PathBuf },
    #[error("operation {0} does not exist")]
    NoOperation(String),
    #[error("operation {operation} does not ask node {asker} to copy volume {volume} from node {holder}")]
    NotAsked { operation: String, asker: String, volume: String, holder: String },
    #[error("volume {volume} has changed or moved since operation {operation} was asked for")]
    Outdated { operation: String, volume: String },
    #[error("volume {volume} of pool {pool} on node {holder} is a directory, and is not given out as blocks")]
    NotBlocks { volume: String, pool: String, holder: String },
    #[error("volume {volume} of pool {pool} on node {holder} is a block device, and is not given out as files")]
    NotFiles { volume: String, pool: String, holder: String },
    #[error("node {holder} is asked to compare volume {volume} and is not told with which of its snapshots")]
    NoToken { volume: String, holder: String },
    /// The snapshot of the volume could not be made or read; `error` says why, a volume that is
    /// still mounted among the reasons.
    #[error("node {holder}: {error}")]
    Snapshot { holder: String, error: String },
}

/// The volume, when the node `holder` may give it out to the node `asker` for `operation`, a
/// `Copy`; `Err` is the refusal. A pod may go on writing to the volume.
pub fn may_copy<'a>(
    volume: Option<&'a api::LocalPathVolume>,
    operation: &api::LocalCSIAgentOperation,
    name: &str,
    holder: &str,
    asker: &str,
) -> Result<&'a api::LocalPathVolume, Refusal> {
    let operation_name = operation.metadata.name.clone().unwrap_or_default();
    let spec = &operation.spec;
    if spec.kind != api::OperationType::Copy
        || spec.node != asker
        || spec.volume != name
        || operation.source_node() != Some(holder)
    {
        return Err(Refusal::NotAsked {
            operation: operation_name,
            asker: asker.to_string(),
            volume: name.to_string(),
            holder: holder.to_string(),
        });
    }
    let Some(volume) = volume else { return Err(Refusal::NoVolume(name.to_string())) };
    if volume.data_node() != holder {
        return Err(Refusal::NotHere { volume: name.to_string(), holder: holder.to_string() });
    }
    if !operation.copies(volume) {
        return Err(Refusal::Outdated { operation: operation_name, volume: name.to_string() });
    }
    Ok(volume)
}

/// The volume, when the node `holder` may give it out to the node `asker`; `Err` is the refusal.
pub fn may_fetch<'a>(
    volume: Option<&'a api::LocalPathVolume>,
    name: &str,
    holder: &str,
    asker: &str,
) -> Result<&'a api::LocalPathVolume, Refusal> {
    let (name, holder) = (name.to_string(), holder.to_string());
    let Some(volume) = volume else { return Err(Refusal::NoVolume(name)) };
    if volume.data_node() != holder {
        return Err(Refusal::NotHere { volume: name, holder });
    }
    if wanted(volume, asker).is_none() {
        return Err(Refusal::NotSent { volume: name, asker: asker.to_string() });
    }
    // A pod that still writes would make the copy differ from the volume.
    if let Some(attached) = volume.status.as_ref().and_then(|s| s.attached_node.as_deref()) {
        return Err(Refusal::Attached { volume: name, node: attached.to_string() });
    }
    Ok(volume)
}

/// Whether `certificate` (DER) is the one the agent of `node` has published.
pub fn presents(node: &api::LocalPathNode, certificate: &[u8]) -> bool {
    let published = node.status.as_ref().and_then(|s| s.transfer_certificate.as_deref()).and_then(tls::certificate);
    published.is_some_and(|published| published.as_ref() == certificate)
}

/// Follows the LocalPathNodes of the cluster, and tells whether a certificate is the one of some
/// agent: what the serving side asks in the handshake, before it reads or does anything for the
/// peer. Until the LocalPathNodes have been read it knows nobody.
pub fn known_agents(client: kube::Client) -> tls::Admits {
    let (store, writer) = reflector::store::<api::LocalPathNode>();
    tokio::spawn(async move {
        let api: Api<api::LocalPathNode> = Api::all(client);
        let stream = reflector(writer, watcher(api, watcher::Config::default()).default_backoff());
        let mut stream = std::pin::pin!(stream);
        while let Some(event) = stream.next().await {
            if let Err(e) = event {
                tracing::warn!(error = %e, "watch of LocalPathNodes failed, retrying");
            }
        }
    });
    Arc::new(move |certificate: &[u8]| store.state().iter().any(|node| presents(node, certificate)))
}

/// The serving side: gives the volumes of this node out to the nodes they are sent to.
pub struct Holder {
    node: String,
    pools: backend::Pools,
    volumes: Api<api::LocalPathVolume>,
    nodes: Api<api::LocalPathNode>,
    operations: Api<api::LocalCSIAgentOperation>,
}

impl Holder {
    pub fn new(client: kube::Client, node: String, config: Arc<config::Config>) -> Self {
        let pools = backend::Pools::new(&config);
        // The lists of the passes an agent before this one was giving out: nobody asks for
        // their parts any more.
        for lists in pools.iter().filter_map(|pool| pool.lists()) {
            if let Err(error) = crate::tree::sweep(&lists) {
                tracing::warn!(directory = %lists.display(), %error, "cannot remove the lists of earlier passes");
            }
        }
        Self {
            node,
            pools,
            volumes: Api::all(client.clone()),
            nodes: Api::all(client.clone()),
            operations: Api::all(client),
        }
    }

    fn api_error(&self) -> impl Fn(kube::Error) -> Refusal + '_ {
        |e: kube::Error| Refusal::Api { holder: self.node.clone(), error: e.to_string() }
    }

    /// Whether `certificate` is the one of the agent of `node`, read anew.
    async fn known(&self, node: &str, certificate: &[u8], volume: &str) -> Result<(), Refusal> {
        if !volumes::valid_name(volume) {
            return Err(Refusal::NotAName(volume.to_string()));
        }
        let asker = self.nodes.get_opt(node).await.map_err(self.api_error())?;
        if !asker.is_some_and(|asker| presents(&asker, certificate)) {
            return Err(Refusal::Stranger(node.to_string()));
        }
        Ok(())
    }
}

impl transfer::Gate for Holder {
    type Refusal = Refusal;

    async fn admit(&self, node: &str, certificate: &[u8], volume: &str) -> Result<PathBuf, Refusal> {
        // Read anew: who may have the volume is decided by what the cluster says now.
        self.known(node, certificate, volume).await?;
        let _publishing_waits = locks::volume(volume).await;
        let record = self.volumes.get_opt(volume).await.map_err(self.api_error())?;
        let record = may_fetch(record.as_ref(), volume, &self.node, node)?;
        self.directory(&record.spec.pool, volume, true).await
    }

    async fn admit_operation(
        &self,
        node: &str,
        certificate: &[u8],
        volume: &str,
        operation: &str,
    ) -> Result<PathBuf, Refusal> {
        self.known(node, certificate, volume).await?;
        let _publishing_waits = locks::volume(volume).await;
        let (record, at_rest) = self.allowed(node, volume, operation).await?;
        self.directory(&record.spec.pool, volume, at_rest).await
    }

    async fn admit_blocks(
        &self,
        node: &str,
        certificate: &[u8],
        volume: &str,
        operation: &str,
        asked: &blocks::Asked,
    ) -> Result<transfer::Outgoing, String> {
        let admitted = async {
            self.known(node, certificate, volume).await?;
            // Kept until the snapshot of a volume at rest is made: a pod is given the volume
            // before that, and is seen here, or after it, and then learns that the volume is
            // sent elsewhere. A snapshot of a volume in use holds up no pod.
            let publishing_waits = locks::volume(volume).await;
            let (record, at_rest) = self.allowed(node, volume, operation).await?;
            let _publishing_waits = at_rest.then_some(publishing_waits);
            let (pools, holder, pool_name) = (self.pools.clone(), self.node.clone(), record.spec.pool.clone());
            let (volume, asked) = (volume.to_string(), asked.clone());
            crate::blocking(move || snapshot(&pools, &holder, &pool_name, &volume, &asked, at_rest)).await
        };
        // A refusal crosses the wire as a text.
        admitted.await.map_err(|refusal: Refusal| refusal.to_string())
    }

    async fn admit_tree(
        &self,
        node: &str,
        certificate: &[u8],
        volume: &str,
        operation: &str,
    ) -> Result<transfer::Tree, String> {
        let admitted = async {
            self.known(node, certificate, volume).await?;
            let _publishing_waits = locks::volume(volume).await;
            let (record, at_rest) = self.allowed(node, volume, operation).await?;
            let directory = self.directory(&record.spec.pool, volume, at_rest).await?;
            let pool = self.pools.get(&record.spec.pool).and_then(|pool| pool.lists());
            let lists = pool.ok_or_else(|| Refusal::NotFiles {
                volume: volume.to_string(),
                pool: record.spec.pool.clone(),
                holder: self.node.clone(),
            })?;
            Ok(transfer::Tree { directory, lists })
        };
        admitted.await.map_err(|refusal: Refusal| refusal.to_string())
    }

    async fn admit_part(&self, node: &str, certificate: &[u8], volume: &str, operation: &str) -> Result<(), String> {
        let admitted = async {
            self.known(node, certificate, volume).await?;
            self.allowed(node, volume, operation).await.map(|_| ())
        };
        admitted.await.map_err(|refusal: Refusal| refusal.to_string())
    }
}

impl Holder {
    /// The volume as the API server has it now, when `node` may have it for `operation`, and
    /// whether nothing here may have it mounted for that.
    async fn allowed(
        &self,
        node: &str,
        volume: &str,
        operation: &str,
    ) -> Result<(api::LocalPathVolume, bool), Refusal> {
        let asked = self.operations.get_opt(operation).await.map_err(self.api_error())?;
        let Some(asked) = asked else { return Err(Refusal::NoOperation(operation.to_string())) };
        let record = self.volumes.get_opt(volume).await.map_err(self.api_error())?;
        let (record, at_rest) = match asked.spec.kind {
            api::OperationType::Copy => (may_copy(record.as_ref(), &asked, volume, &self.node, node)?, false),
            // The last pass of a migration: at rest, but maybe still attached here.
            api::OperationType::Sync if record.as_ref().is_some_and(|record| asked.for_migration(record)) => {
                (may_finish(record.as_ref(), &asked, volume, &self.node, node)?, true)
            }
            // A `Sync` of a volume that follows its pod is given out as every move is.
            _ => (may_fetch(record.as_ref(), volume, &self.node, node)?, true),
        };
        Ok((record.clone(), at_rest))
    }

    /// The directory of `volume` in `pool_name`, when it is there and, if `at_rest`, nothing
    /// has it mounted.
    async fn directory(&self, pool_name: &str, volume: &str, at_rest: bool) -> Result<PathBuf, Refusal> {
        let (pools, holder) = (self.pools.clone(), self.node.clone());
        let (pool_name, volume) = (pool_name.to_string(), volume.to_string());
        crate::blocking(move || directory(&pools, &holder, &pool_name, &volume, at_rest)).await
    }
}

/// The pool `pool_name` of this node, `holder`, when it can be read from; `Err` is the refusal.
fn ready_pool<'a>(
    pools: &'a backend::Pools,
    holder: &str,
    pool_name: &str,
    mountinfo: &str,
) -> Result<&'a Arc<dyn backend::Backend>, Refusal> {
    let (holder, pool_name) = (holder.to_string(), pool_name.to_string());
    let Some(pool) = pools.get(&pool_name) else { return Err(Refusal::NoPool { holder, pool: pool_name }) };
    let state = pool.examine(mountinfo).state;
    if state != api::PoolState::Ready {
        return Err(Refusal::PoolNotReady { holder, pool: pool_name, state });
    }
    Ok(pool)
}

/// A snapshot of `volume` on this node, `holder`, with what the copy that `asked` describes
/// lacks of it; `Err` is the refusal. With `at_rest` nothing may have the volume mounted.
/// Everything here waits for a disk.
fn snapshot(
    pools: &backend::Pools,
    holder: &str,
    pool_name: &str,
    volume: &str,
    asked: &blocks::Asked,
    at_rest: bool,
) -> Result<transfer::Outgoing, Refusal> {
    let mountinfo = std::fs::read_to_string("/proc/self/mountinfo").map_err(|e| Refusal::Mountinfo(e.to_string()))?;
    let pool = ready_pool(pools, holder, pool_name, &mountinfo)?;
    let (holder, name) = (holder.to_string(), volume.to_string());
    let Some(volumes) = pool.blocks() else {
        return Err(Refusal::NotBlocks { volume: name, pool: pool_name.to_string(), holder });
    };
    let pass = match (asked.compare, asked.have.as_deref()) {
        (true, Some(token)) => volumes.kept(volume, token),
        (true, None) => return Err(Refusal::NoToken { volume: name, holder }),
        (false, have) => volumes.snapshot(volume, have, at_rest),
    };
    let pass = pass.map_err(|e| Refusal::Snapshot { holder, error: e.to_string() })?;
    let after = {
        let pool = pool.clone();
        move || {
            if let Some(volumes) = pool.blocks() {
                volumes.rest(&name);
            }
        }
    };
    Ok(transfer::Outgoing { pass, after: Box::new(after) })
}

/// The directory of `volume` on this node, `holder`, when it is there and, if `at_rest`, nothing
/// has it mounted; `Err` is the refusal. Everything here waits for a disk.
fn directory(
    pools: &backend::Pools,
    holder: &str,
    pool_name: &str,
    volume: &str,
    at_rest: bool,
) -> Result<PathBuf, Refusal> {
    let mountinfo = std::fs::read_to_string("/proc/self/mountinfo").map_err(|e| Refusal::Mountinfo(e.to_string()))?;
    let pool = ready_pool(pools, holder, pool_name, &mountinfo)?;
    let (holder, volume_name) = (holder.to_string(), volume.to_string());
    if pool.blocks().is_some() {
        return Err(Refusal::NotFiles { volume: volume_name, pool: pool_name.to_string(), holder });
    }
    // A volume the pool cannot be asked about is not given out.
    let Some(directory) = pool.source(volume).ok().flatten() else {
        return Err(Refusal::NoDirectory { volume: volume_name, holder });
    };
    if at_rest && let Some(mounted) = pool.mounted_at(&mountinfo, volume).first() {
        return Err(Refusal::Mounted { volume: volume_name, holder, at: mounted.clone() });
    }
    Ok(directory)
}

/// The tree of `volume` in the thin pool `pool_name` of this node, `holder`: of a snapshot of it,
/// or of the volume itself when `at_rest`, which nothing may have mounted then. Everything here
/// waits for a disk.
fn tree(
    pools: &backend::Pools,
    holder: &str,
    pool_name: &str,
    volume: &str,
    at_rest: bool,
) -> Result<PathBuf, CopyError> {
    let mountinfo = std::fs::read_to_string("/proc/self/mountinfo").map_err(CopyError::Mountinfo)?;
    let pool = ready_pool(pools, holder, pool_name, &mountinfo).map_err(CopyError::Source)?;
    let no_tree = || std::io::Error::other(format!("pool {pool_name} keeps no filesystems of its volumes"));
    pool.tree(volume, at_rest).map_err(CopyError::Tree)?.ok_or_else(|| CopyError::Tree(no_tree()))
}

/// The trees thin pools gave for a pass on the node of the volume: the one that is read and the
/// one that is written. They are taken back when the pass ends, however it ends.
struct Trees {
    read: Option<Arc<dyn backend::Backend>>,
    written: Option<Arc<dyn backend::Backend>>,
    volume: String,
}

impl Trees {
    /// Takes back the tree that is read, the one that is written, or both.
    async fn take_back(&mut self, read: bool, written: bool) -> std::io::Result<()> {
        let read = self.read.take_if(|_| read);
        let written = self.written.take_if(|_| written);
        let volume = self.volume.clone();
        crate::blocking(move || give_back(read, written, &volume)).await
    }
}

impl Drop for Trees {
    fn drop(&mut self) {
        let (read, written, volume) = (self.read.take(), self.written.take(), self.volume.clone());
        if read.is_some() || written.is_some() {
            // A pass that was stopped: its rsync ends first, and the trees wait for that.
            tokio::task::spawn_blocking(move || {
                if let Err(error) = give_back(read, written, &volume) {
                    tracing::warn!(%volume, %error, "cannot take back the tree of the volume");
                }
            });
        }
    }
}

/// Whether a filesystem is mounted at `at`: the directory is on another device than the one it
/// is in.
fn mounted_there(at: &std::path::Path) -> std::io::Result<bool> {
    use std::os::unix::fs::MetadataExt;
    let inside = at.parent().ok_or_else(|| std::io::Error::other("a root is no place of a copy"))?;
    Ok(std::fs::metadata(at)?.dev() != std::fs::metadata(inside)?.dev())
}

fn give_back(
    read: Option<Arc<dyn backend::Backend>>,
    written: Option<Arc<dyn backend::Backend>>,
    volume: &str,
) -> std::io::Result<()> {
    let written = written.map_or(Ok(()), |pool| pool.release_incoming_tree(volume));
    let read = read.map_or(Ok(()), |pool| pool.release_tree(volume));
    written.and(read)
}

/// What a volume is fetched for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Work {
    /// A `Sync`: passes until one finds nothing to bring over, and the copy is sealed.
    Sync { checksum: bool },
    /// A `Copy`: [`WARM_PASSES`] passes over the volume in use, and the copy is kept unsealed.
    Copy,
}

/// A volume this node is asked to fetch, and what for.
struct Asked<'a> {
    volume: &'a api::LocalPathVolume,
    /// The node that holds the data.
    source: &'a str,
    operation: &'a api::LocalCSIAgentOperation,
    work: Work,
}

impl Asked<'_> {
    /// What tells this work from other work on the same volume. A `Sync` goes on across a change
    /// of the volume - its operation is named after the generation, and the copy finds out
    /// itself that it has to be gone over again - a `Copy` is one operation.
    fn key(&self) -> String {
        match self.work {
            Work::Sync { .. } => "Sync".to_string(),
            Work::Copy => self.operation.metadata.name.clone().unwrap_or_default(),
        }
    }
}

/// What `operations` ask this node, `node`, to fetch `volume` for: the `Sync` of the move that
/// takes the volume here, or else a `Copy` of it that is neither complete nor called off.
fn asked<'a>(
    volume: &'a api::LocalPathVolume,
    node: &str,
    operations: &'a [Arc<api::LocalCSIAgentOperation>],
) -> Option<Asked<'a>> {
    let all = || operations.iter().map(AsRef::as_ref);
    if let Some(source) = sent(volume, node, operations)
        && let Some(sync) = all().find(|operation| operation.syncs(volume))
    {
        let verify = sync.spec.sync.as_ref().and_then(|sync| sync.verify).unwrap_or_default();
        let work = Work::Sync { checksum: verify != api::Verify::QuickCheck };
        return Some(Asked { volume, source, operation: sync, work });
    }
    let copy = all().find(|operation| {
        operation.spec.node == node
            && operation.copies(volume)
            && operation.state() != Some(api::TransferState::Copied)
            && !operation.cancelled(all())
    })?;
    Some(Asked { volume, source: volume.data_node(), operation: copy, work: Work::Copy })
}

struct Running {
    source: String,
    uid: Option<String>,
    /// See [`Asked::key`].
    key: String,
    /// Returns the generation of the volume its complete copy was reported for.
    task: JoinHandle<Option<i64>>,
}

/// A complete copy that waits for the controller.
struct Complete {
    source: String,
    uid: Option<String>,
    key: String,
    /// The generation of the volume the copy was reported for.
    generation: i64,
}

/// What a receiving task needs.
struct Context {
    node: String,
    config: Arc<config::Config>,
    pools: backend::Pools,
    volumes: Api<api::LocalPathVolume>,
    nodes: Api<api::LocalPathNode>,
    operations: Api<api::LocalCSIAgentOperation>,
    identity: Arc<tls::Identity>,
    counters: Arc<metrics::AgentCounters>,
    slots: Arc<Semaphore>,
    /// Slots of the `Copy` operations.
    warm_slots: Arc<Semaphore>,
    rsync: PathBuf,
    rsh: PathBuf,
}

/// The receiving side: fetches the volumes that are sent to this node.
pub struct Receiver {
    context: Arc<Context>,
    running: HashMap<String, Running>,
    /// Volumes whose copy is complete and waits for the controller.
    copied: HashMap<String, Complete>,
}

impl Receiver {
    pub fn new(
        client: kube::Client,
        node: String,
        config: Arc<config::Config>,
        identity: Arc<tls::Identity>,
        counters: Arc<metrics::AgentCounters>,
        rsync: PathBuf,
    ) -> std::io::Result<Self> {
        let context = Context {
            slots: Arc::new(Semaphore::new(config.transfer.concurrency)),
            warm_slots: Arc::new(Semaphore::new(WARM_CONCURRENCY)),
            rsh: std::env::current_exe()?,
            volumes: Api::all(client.clone()),
            nodes: Api::all(client.clone()),
            operations: Api::all(client),
            node,
            pools: backend::Pools::new(&config),
            config,
            identity,
            counters,
            rsync,
        };
        Ok(Self { context: Arc::new(context), running: HashMap::new(), copied: HashMap::new() })
    }

    /// Whether the directory of the received copy of `volume` is in use: a copy is being made, or
    /// its task is still winding down.
    pub fn busy(&self, volume: &str) -> bool {
        // A task that has finished touches nothing any more, even before `sync` has noticed.
        self.running.get(volume).is_some_and(|running| !running.task.is_finished())
    }

    /// Starts the copies this node is asked for, stops the ones nobody asks for any more, and
    /// does the `Cancel`s. `volumes` and `operations` are everything the agent knows of: a volume
    /// is copied once the controller has asked this node for the copy.
    pub async fn sync(
        &mut self,
        volumes: &[Arc<api::LocalPathVolume>],
        operations: &[Arc<api::LocalCSIAgentOperation>],
    ) {
        let node = self.context.node.clone();
        let asked: HashMap<&str, Asked> =
            volumes.iter().filter_map(|v| Some((v.metadata.name.as_deref()?, asked(v, &node, operations)?))).collect();
        let same = |name: &str, source: &str, uid: &Option<String>, key: &str| {
            asked.get(name).is_some_and(|a| a.source == source && a.volume.metadata.uid == *uid && a.key() == key)
        };
        let mut stopped = Vec::new();
        for (name, running) in &self.running {
            if !running.task.is_finished() && !same(name, &running.source, &running.uid, &running.key) {
                tracing::info!(volume = %name, work = %running.key, "nothing asks for the copy any more: it is stopped");
                // Dropping the task kills its rsync.
                running.task.abort();
                stopped.push(name.clone());
            }
        }
        // Waited for: what the copy wrote is not touched while it may still be writing.
        for name in stopped {
            if let Some(running) = self.running.get_mut(&name) {
                let _ = (&mut running.task).await;
            }
        }
        for (name, running) in self.running.extract_if(|_, running| running.task.is_finished()) {
            let reported = running.task.now_or_never().and_then(Result::ok).flatten();
            if let Some(generation) = reported
                && same(&name, &running.source, &running.uid, &running.key)
            {
                let complete = Complete { source: running.source, uid: running.uid, key: running.key, generation };
                self.copied.insert(name, complete);
            }
        }
        // A volume with a newer generation was called back or resized since: the report about
        // the copy does not count any more, and the copy is gone over once again. An older one
        // is the cache lagging behind what the task has read.
        self.copied.retain(|name, copy| {
            let newer = |asked: &Asked| asked.volume.metadata.generation > Some(copy.generation);
            same(name, &copy.source, &copy.uid, &copy.key) && !asked.get(name.as_str()).is_some_and(newer)
        });

        // Which of the volumes asked to be synced have a complete copy here already: read from
        // the disk. The copy a `Copy` makes is not sealed, and never complete.
        let idle = asked
            .iter()
            .filter(|(name, asked)| !self.running.contains_key(**name) && matches!(asked.work, Work::Sync { .. }));
        let places: Vec<(String, Arc<dyn backend::Backend>)> = idle
            .filter_map(|(name, asked)| {
                Some((name.to_string(), self.context.pools.get(&asked.volume.spec.pool)?.clone()))
            })
            .collect();
        // A copy that cannot be looked at is made again.
        let arrived: HashSet<String> = crate::blocking(move || {
            let arrived = |(name, pool): &(String, Arc<dyn backend::Backend>)| pool.arrived(name).unwrap_or(false);
            places.into_iter().filter(arrived).map(|(name, _)| name).collect()
        })
        .await;
        for (name, asked) in &asked {
            if self.running.contains_key(*name) {
                continue;
            }
            let done = match asked.work {
                Work::Sync { .. } => {
                    let reported = asked.operation.state() == Some(api::TransferState::Copied);
                    arrived.contains(*name) && (reported || self.copied.contains_key(*name))
                }
                Work::Copy => self.copied.contains_key(*name),
            };
            if done {
                continue;
            }
            let fetch = Fetch {
                name: name.to_string(),
                source: asked.source.to_string(),
                uid: asked.volume.metadata.uid.clone(),
                operation: asked.operation.metadata.name.clone().unwrap_or_default(),
                generation: asked.operation.spec.volume_generation,
                migration: asked.operation.for_migration(asked.volume),
                parallelism: asked.operation.spec.parallelism,
                description: asked.operation.description().cloned(),
                work: asked.work,
                started: api::time(crate::unix_now()),
            };
            let running = Running {
                source: fetch.source.clone(),
                uid: fetch.uid.clone(),
                key: asked.key(),
                task: tokio::spawn(receive(self.context.clone(), fetch)),
            };
            self.running.insert(name.to_string(), running);
        }
        self.context.counters.transfers_running.store(self.running.len() as u64, Ordering::Relaxed);
        self.cancel(volumes, operations, &asked).await;
        // The traffic of a volume is shown for as long as the volume is here or on its way here.
        let here: HashSet<&str> = volumes
            .iter()
            .filter(|v| v.data_node() == node || v.destination() == Some(node.as_str()))
            .filter_map(|v| v.metadata.name.as_deref())
            .chain(asked.keys().copied())
            .collect();
        self.context.counters.retain_traffic(|volume| here.contains(volume));
    }

    /// Does the `Cancel`s of this node that are not done: what their chains copied here is
    /// removed, and each is reported `Completed`. The copy stays when it is the volume, or is
    /// about to become it, and when another operation asks for it now. The copy is not touched
    /// while it is being written: the `Cancel` waits for the next pass.
    async fn cancel(
        &self,
        volumes: &[Arc<api::LocalPathVolume>],
        operations: &[Arc<api::LocalCSIAgentOperation>],
        asked: &HashMap<&str, Asked<'_>>,
    ) {
        let node = self.context.node.as_str();
        let pending = operations.iter().filter(|operation| {
            operation.spec.kind == api::OperationType::Cancel
                && operation.spec.node == node
                && operation.state() != Some(api::TransferState::Completed)
        });
        for cancel in pending {
            let (name, volume) = (cancel.metadata.name.as_deref().unwrap_or_default(), cancel.spec.volume.as_str());
            if self.busy(volume) {
                continue;
            }
            let holds = volumes.iter().any(|v| v.metadata.name.as_deref() == Some(volume) && v.data_node() == node);
            let removed = if asked.contains_key(volume) {
                Ok(())
            } else if holds {
                // The copy of a change of StorageClass lies next to the volume: it goes, and
                // what is the volume, or about to become it, stays. Which pool that is the API
                // server says, not the cache: a copy that was handed over is the volume.
                match self.context.volumes.get_opt(volume).await {
                    Ok(record) => {
                        let stays = record.filter(|record| record.changing().is_none());
                        let stays = stays.map(|record| (record.moves(), record.spec.pool));
                        let (pools, volume) = (self.context.pools.clone(), volume.to_string());
                        crate::blocking(move || {
                            let stays = stays.as_ref().map(|(moves, pool)| (pool.as_str(), *moves));
                            discard_elsewhere(&pools, &volume, stays)
                        })
                        .await
                    }
                    Err(e) => Err(std::io::Error::other(format!("Kubernetes API: {e}"))),
                }
            } else {
                let (pools, volume) = (self.context.pools.clone(), volume.to_string());
                crate::blocking(move || discard_everywhere(&pools, &volume)).await
            };
            let now = api::time(crate::unix_now());
            let status = match &removed {
                Ok(()) => json!({"status": {
                    "state": api::TransferState::Completed, "startedAt": now, "completedAt": now, "message": null,
                }}),
                Err(e) => json!({"status": {
                    "state": api::TransferState::Failed, "startedAt": now, "completedAt": null,
                    "message": format!("cannot remove the copy of volume {volume}: {e}"),
                }}),
            };
            let written =
                self.context.operations.patch_status(name, &PatchParams::default(), &Patch::Merge(&status)).await;
            match (removed, written) {
                (Ok(()), Ok(_)) => tracing::info!(operation = %name, %volume, "the chain is cancelled on this node"),
                (Err(e), _) => tracing::warn!(operation = %name, %volume, error = %e, "cannot cancel the chain"),
                (_, Err(e)) => tracing::warn!(operation = %name, %volume, error = %e, "cannot report the cancel"),
            }
        }
    }
}

/// Removes the received copy of `volume` from every pool of the node that has one.
fn discard_everywhere(pools: &backend::Pools, volume: &str) -> std::io::Result<()> {
    discard_elsewhere(pools, volume, None)
}

/// Removes the received copy of `volume` from every pool of the node that has one, but the pool
/// `stays` names, where the copy is the volume, or about to become it, by a record of that many
/// moves. There the copy goes only from next to a volume that is not older than the record:
/// a volume that was to get another filesystem in its pool, and was called back.
fn discard_elsewhere(pools: &backend::Pools, volume: &str, stays: Option<(&str, u64)>) -> std::io::Result<()> {
    for pool in pools.iter() {
        if let Some((_, moves)) = stays.filter(|(name, _)| pool.pool().name == *name) {
            let passport = || pool.passport(volume).ok().and_then(|json| api::Passport::parse(&json));
            let called_back = pool.exists(volume)?
                && crate::agent::age(passport().as_ref(), moves) == crate::agent::Standing::NotOlder;
            if !called_back {
                continue;
            }
        }
        if pool.incoming()?.iter().any(|name| name == volume) {
            pool.discard_incoming(volume)?;
        }
    }
    Ok(())
}

/// A volume this node fetches.
struct Fetch {
    name: String,
    /// The node that holds the data.
    source: String,
    /// The volume the copy is made of: another one may get its name.
    uid: Option<String>,
    /// The operation that asked for the copy.
    operation: String,
    /// The generation of the volume the operation was asked for.
    generation: i64,
    /// Whether the operation is done for a migration, which takes the volume whatever its
    /// mobility.
    migration: bool,
    /// How many parts at a time the operation asks for, when it says.
    parallelism: Option<u32>,
    /// What the volume is to be, of a `Copy` made for a volume that changes its StorageClass:
    /// the copy is made by it. Any other copy is made by the volume as it is.
    description: Option<api::LocalPathVolumeSpec>,
    work: Work,
    /// When the node started on the volume.
    started: Time,
}

/// How an attempt that did not fail ended.
enum Outcome {
    /// The volume is not sent here any more.
    Unwanted,
    /// The volume was called back or resized while it was being copied: what was verified is
    /// not the volume as it is now.
    Changed,
    /// The copy is complete, sealed and reported for this generation of the volume.
    Copied { generation: Option<i64>, received_bytes: Option<u64> },
}

/// Fetches the volume, trying again after every failure, until the copy is complete or the task
/// is stopped. Returns the generation of the volume the complete copy was reported for.
async fn receive(context: Arc<Context>, fetch: Fetch) -> Option<i64> {
    let (name, source) = (&fetch.name, &fetch.source);
    let started = Instant::now();
    loop {
        match attempt(&context, &fetch).await {
            Ok(Outcome::Unwanted) => return None,
            Ok(Outcome::Changed) => {
                tracing::info!(volume = %name, %source, "the volume has changed while it was being copied: the copy is gone over again");
            }
            Ok(Outcome::Copied { generation, received_bytes }) => {
                metrics::count(&context.counters.transfers_completed);
                context.counters.transfer_seconds.fetch_add(started.elapsed().as_secs(), Ordering::Relaxed);
                context.counters.transfer_bytes.fetch_add(received_bytes.unwrap_or(0), Ordering::Relaxed);
                let (uncompressed, compressed) = context.counters.traffic(name).totals();
                let seconds = started.elapsed().as_secs();
                tracing::info!(volume = %name, %source, ?received_bytes, uncompressed, compressed, seconds, "the copy of the volume is complete");
                return generation;
            }
            Err(Failure { generation, error }) => {
                metrics::count(&context.counters.transfers_failed);
                tracing::warn!(volume = %name, %source, %error, "cannot fetch the volume, trying again");
                let message = Some(error.to_string());
                // The one failure that trying again does not mend: the controller is told so.
                let reason = match &*error {
                    CopyError::Local { source, .. } if transfer::Local::out_of_files(source) => {
                        Some(api::REASON_NO_FILES)
                    }
                    CopyError::Local { source, .. } if transfer::Local::lacks_room(source) => Some(api::REASON_NO_ROOM),
                    _ => None,
                };
                let failed = Progress {
                    state: api::TransferState::Failed,
                    received_bytes: None,
                    message,
                    proof: Proof::default(),
                    reason,
                };
                if let Err(e) = report(&context, &fetch, generation, failed).await {
                    tracing::warn!(volume = %name, error = %e, "cannot report the failure");
                }
                tokio::time::sleep(RETRY).await;
            }
        }
    }
}

struct Progress {
    state: api::TransferState,
    received_bytes: Option<u64>,
    message: Option<String>,
    /// What a copy made as blocks is known to be: see [`Proof`].
    proof: Proof,
    /// Why the copy failed, when the controller acts on it: see [`api::REASON_NO_ROOM`] and
    /// [`api::REASON_NO_FILES`].
    reason: Option<&'static str>,
}

/// What is known of a copy that was made as blocks.
#[derive(Clone, Debug, Default)]
struct Proof {
    /// The snapshot of the volume the copy equals: its uuid.
    token: Option<String>,
    /// When the whole of the copy was compared with that snapshot.
    verified_at: Option<Time>,
}

/// Why an attempt to fetch a volume failed: what the node writes into the status of the volume.
#[derive(Debug, thiserror::Error)]
enum CopyError {
    #[error("Kubernetes API: {0}")]
    Api(#[from] kube::Error),
    #[error("node {node} has no pool {pool}")]
    NoPool { node: String, pool: String },
    #[error("mountinfo: {0}")]
    Mountinfo(#[source] std::io::Error),
    #[error("pool {pool} on node {node} is {state:?}")]
    PoolNotReady { node: String, pool: String, state: api::PoolState },
    #[error("dirMode {0:?} is not an octal mode")]
    DirMode(String),
    #[error("the agent of node {0} has not said where it gives volumes out")]
    NoAddress(String),
    #[error("node {node}: {source}")]
    Identity { node: String, source: tls::Error },
    #[error("cannot prepare the directory for the copy: {0}")]
    Prepare(#[source] std::io::Error),
    #[error("cannot prepare the copy: {0}")]
    Copy(#[source] std::io::Error),
    #[error("node {node} sends blocks that start from snapshot {sent:?}, and the copy equals {have:?}")]
    OtherBase { node: String, sent: Option<String>, have: Option<String> },
    #[error("node {node}: {source}")]
    Pull { node: String, source: transfer::PullError },
    #[error("node {node} does not mount the copy read-only: {source}")]
    Trial { node: String, source: std::io::Error },
    #[error("cannot flush the copy to the disk: {0}")]
    Seal(#[source] std::io::Error),
    /// What the node has against reading its own volume for a copy, in the words it tells
    /// another node.
    #[error("{0}")]
    Source(Refusal),
    #[error("the volume is not copied from pool {from} to pool {to} on node {node}: a device has no tree of files")]
    NotTrees { node: String, from: String, to: String },
    #[error("the tree of the volume in its thin pool: {0}")]
    Tree(#[source] std::io::Error),
    #[error("blocks of the volume on node {node}: {source}")]
    LocalBlocks { node: String, source: std::io::Error },
    #[error("rsync on node {node}: {source}")]
    Local { node: String, source: transfer::PullError },
    #[error("volume without a name")]
    Unnamed,
    /// A task that works on the disk has panicked, or the agent is stopping.
    #[error("{0}")]
    Task(String),
}

/// Why an attempt failed, and the generation of the volume it was made for.
struct Failure {
    generation: Option<i64>,
    error: Box<CopyError>,
}

async fn report(
    context: &Context,
    fetch: &Fetch,
    generation: Option<i64>,
    progress: Progress,
) -> Result<(), kube::Error> {
    let operation = match fetch.work {
        // The report goes to the operation that asked for the copy of this generation of the
        // volume: a report about another one would be about a copy made for a move that is no more.
        Work::Sync { .. } => {
            let Some(generation) = generation else { return Ok(()) };
            api::LocalCSIAgentOperation::sync_name(&fetch.name, generation)
        }
        Work::Copy => fetch.operation.clone(),
    };
    let completed = (progress.state == api::TransferState::Copied).then(|| api::time(crate::unix_now()));
    // All the fields, also the empty ones: a merge patch keeps what it does not mention.
    let patch = json!({"status": {
        "state": progress.state,
        "receivedBytes": progress.received_bytes,
        "startedAt": fetch.started,
        "completedAt": completed,
        "message": progress.message,
        "reason": progress.reason,
        "token": progress.proof.token,
        "verifiedAt": progress.proof.verified_at,
    }});
    let written = context.operations.patch_status(&operation, &PatchParams::default(), &Patch::Merge(&patch)).await;
    written.map(|_| ())
}

/// The volume as the API server has it, when it is still the one this node is to fetch.
async fn still_wanted(context: &Context, fetch: &Fetch) -> Result<Option<api::LocalPathVolume>, kube::Error> {
    let volume = context.volumes.get_opt(&fetch.name).await?;
    let wanted = |volume: &api::LocalPathVolume| {
        let asked = match fetch.work {
            // Called back by sending the volume elsewhere, a migration too.
            Work::Sync { .. } if fetch.migration => {
                volume.destination() == Some(context.node.as_str())
                    && volume.data_node() == fetch.source
                    && volume.metadata.deletion_timestamp.is_none()
            }
            Work::Sync { .. } => wanted(volume, &context.node) == Some(fetch.source.as_str()),
            Work::Copy => {
                volume.data_node() == fetch.source
                    && volume.metadata.generation == Some(fetch.generation)
                    && volume.metadata.deletion_timestamp.is_none()
            }
        };
        volume.metadata.uid == fetch.uid && asked
    };
    Ok(volume.filter(wanted))
}

/// One attempt.
async fn attempt(context: &Context, fetch: &Fetch) -> Result<Outcome, Failure> {
    let unknown = |error: kube::Error| Failure { generation: None, error: Box::new(error.into()) };
    let Some(volume) = still_wanted(context, fetch).await.map_err(unknown)? else { return Ok(Outcome::Unwanted) };
    // Read before the data is gone over: a copy that a pass found complete is a copy of the
    // volume as it was sent here then, and of nothing later.
    let generation = volume.metadata.generation;
    let outcome = copy(context, fetch, &volume).await;
    outcome.map_err(|error| Failure { generation, error: Box::new(error) })
}

async fn copy(context: &Context, fetch: &Fetch, volume: &api::LocalPathVolume) -> Result<Outcome, CopyError> {
    let (name, source) = (fetch.name.as_str(), fetch.source.as_str());
    let generation = volume.metadata.generation;
    let task = |e: tokio::task::JoinError| CopyError::Task(e.to_string());
    let slots = match fetch.work {
        Work::Sync { .. } => &context.slots,
        Work::Copy => &context.warm_slots,
    };
    let _slot = match slots.clone().try_acquire_owned() {
        Ok(slot) => slot,
        Err(_) => {
            let message = Some(format!("node {} is receiving other volumes", context.node));
            let queued = Progress {
                state: api::TransferState::Queued,
                received_bytes: None,
                message,
                proof: Proof::default(),
                reason: None,
            };
            report(context, fetch, generation, queued).await?;
            slots.clone().acquire_owned().await.map_err(|e| CopyError::Task(e.to_string()))?
        }
    };

    // A copy is made by the volume as it is, or as it is to be for one that changes its
    // StorageClass and is copied on its own node.
    let target = fetch.description.as_ref().unwrap_or(&volume.spec);
    let in_place = fetch.source == context.node;
    let pool_name = &target.pool;
    let here = || context.node.clone();
    let Some(pool) = context.pools.get(pool_name) else {
        return Err(CopyError::NoPool { node: here(), pool: pool_name.clone() });
    };
    let state = {
        let pool = pool.clone();
        crate::blocking(move || {
            let mountinfo = std::fs::read_to_string("/proc/self/mountinfo")?;
            std::io::Result::Ok(pool.examine(&mountinfo).state)
        })
        .await
        .map_err(CopyError::Mountinfo)?
    };
    if state != api::PoolState::Ready {
        return Err(CopyError::PoolNotReady { node: here(), pool: pool_name.clone(), state });
    }

    let received = || {
        let (pool, name) = (pool.clone(), name.to_string());
        crate::blocking(move || pool.received_bytes(&name).ok().flatten())
    };
    let copying = |received_bytes| Progress {
        state: api::TransferState::Copying,
        received_bytes,
        message: None,
        proof: Proof::default(),
        reason: None,
    };
    let prepare = || async {
        let mode = target.mode().ok_or_else(|| CopyError::DirMode(target.dir_mode.clone()))?;
        let (pool, name) = (pool.clone(), name.to_string());
        let prepared = tokio::task::spawn_blocking(move || pool.prepare_incoming(&name, mode));
        prepared.await.map_err(task)?.map_err(CopyError::Prepare)
    };
    // Set when the volume changes its StorageClass and its filesystem is copied as blocks.
    let blocks_of_a_change = std::sync::atomic::AtomicBool::new(false);
    // How the volume travels is up to its pool: as blocks, or as a tree of files.
    let fetching = async {
        if in_place {
            // Both ends are on this node: no other agent is asked, and nothing crosses a network.
            let data_pool = volume.data_pool().to_string();
            let no_way = || CopyError::NotTrees { node: here(), from: data_pool.clone(), to: pool_name.clone() };
            let from = context.pools.get(&data_pool).ok_or_else(no_way)?;
            let (thin_from, thin_to) = (from.blocks().is_some(), pool.blocks().is_some());
            let (was, will) = (filesystem_of(&volume.as_kept().spec), filesystem_of(target));
            if data_pool == *pool_name {
                // Inside one pool there is one thing to copy for: another filesystem.
                if !(thin_from && was.is_some() && will.is_some() && was != will) {
                    return Err(no_way());
                }
            } else if thin_from && thin_to && was == will {
                // The blocks of a filesystem are that filesystem: they go where the volume is to
                // have the same one, or is a device.
                report(context, fetch, generation, copying(received().await)).await?;
                blocks_of_a_change.store(will.is_some(), std::sync::atomic::Ordering::Relaxed);
                return local_blocks(context, fetch, &data_pool, pool, will).await;
            }
            // Anything else is a tree of files, and a device has none the driver knows.
            let (Some(was), Some(will)) = (was, will) else { return Err(no_way()) };
            let mode = target.mode().ok_or_else(|| CopyError::DirMode(target.dir_mode.clone()))?;
            let mut trees = Trees { read: None, written: None, volume: name.to_string() };
            let destination = if thin_to {
                // Whatever comes of it: a mount that was made before the failure is taken back.
                trees.written = Some(pool.clone());
                let (pool, name, size, filesystem) = (pool.clone(), name.to_string(), target.size_bytes, will.clone());
                let made = crate::blocking(move || pool.incoming_tree(&name, size, &filesystem, mode)).await;
                made.map_err(CopyError::Prepare)?.ok_or_else(no_way)?
            } else {
                prepare().await?
            };
            report(context, fetch, generation, copying(received().await)).await?;
            let at_rest = matches!(fetch.work, Work::Sync { .. });
            // A snapshot shows the volume as it was when it was taken: every warm pass reads one
            // of its own.
            let passes = if matches!(fetch.work, Work::Copy) { WARM_PASSES } else { 1 };
            for _ in 0..passes {
                let source = {
                    // As the node does for another node: a pod is given the volume before this,
                    // and is seen here, or after it, and then learns that the volume is sent
                    // elsewhere.
                    let _publishing_waits = locks::volume(name).await;
                    let (pools, holder, volume) = (context.pools.clone(), here(), name.to_string());
                    let data_pool = data_pool.clone();
                    if thin_from {
                        trees.read = Some(from.clone());
                        crate::blocking(move || tree(&pools, &holder, &data_pool, &volume, at_rest)).await?
                    } else {
                        let found = crate::blocking(move || directory(&pools, &holder, &data_pool, &volume, at_rest));
                        found.await.map_err(CopyError::Source)?
                    }
                };
                let local = transfer::Local {
                    rsync: context.rsync.clone(),
                    volume: name.to_string(),
                    source,
                    destination: destination.clone(),
                    source_is_ext4: thin_from && was == "ext4",
                    destination_is_ext4: thin_to && will == "ext4",
                };
                let copied = match fetch.work {
                    Work::Sync { checksum } => transfer::local_finish(&local, checksum).await.map(|_| ()),
                    Work::Copy => transfer::local_warm(&local, 1).await,
                };
                copied.map_err(|e| CopyError::Local { node: here(), source: e })?;
                trees.take_back(true, false).await.map_err(CopyError::Tree)?;
            }
            // What was written is on the disk when its filesystem is unmounted, and the copy is
            // complete only then. Unmounted under the pass, its root would be a directory of the
            // agent, and the copy empty.
            if thin_to && !mounted_there(&destination).map_err(CopyError::Tree)? {
                let gone = format!("the copy is not mounted at {} any more", destination.display());
                return Err(CopyError::Tree(std::io::Error::other(gone)));
            }
            trees.take_back(true, true).await.map_err(CopyError::Tree)?;
            return Ok(Proof::default());
        }
        let holder = context.nodes.get_opt(source).await?.and_then(|n| n.status).unwrap_or_default();
        let holder_capabilities = holder.capabilities;
        let (Some(address), Some(certificate)) = (holder.transfer_address, holder.transfer_certificate) else {
            return Err(CopyError::NoAddress(source.to_string()));
        };
        let tls = context
            .identity
            .client_config(&certificate)
            .map_err(|e| CopyError::Identity { node: source.to_string(), source: e })?;
        let from = transfer::Source { address, tls };
        match pool.blocks() {
            Some(_) => {
                report(context, fetch, generation, copying(received().await)).await?;
                let wanted = wanted_parts(fetch.parallelism, context.config.transfer.parallelism);
                let parts = parts_of(&holder_capabilities, wanted);
                fetch_blocks(context, fetch, pool, &from, filesystem_of(&volume.spec), parts).await
            }
            None => {
                let destination = prepare().await?;
                report(context, fetch, generation, copying(received().await)).await?;
                let wanted = wanted_parts(fetch.parallelism, context.config.transfer.parallelism);
                let parts = parts_of(&holder_capabilities, wanted);
                fetch_files(context, fetch, destination, &from, parts).await.map(|()| Proof::default())
            }
        }
    };
    tokio::pin!(fetching);
    let mut tick = tokio::time::interval(PROGRESS);
    tick.tick().await;
    let proof = loop {
        tokio::select! {
            fetched = &mut fetching => break fetched?,
            _ = tick.tick() => {
                // Progress is a courtesy: a failed report does not fail the copy.
                let _ = report(context, fetch, generation, copying(received().await)).await;
            }
        }
    };

    if fetch.work == Work::Copy {
        // Left unsealed: what it holds is the start of a copy, not the volume.
        if still_wanted(context, fetch).await?.is_none() {
            return Ok(Outcome::Unwanted);
        }
        let received_bytes = received().await;
        let copied = Progress { state: api::TransferState::Copied, received_bytes, message: None, proof, reason: None };
        report(context, fetch, generation, copied).await?;
        return Ok(Outcome::Copied { generation, received_bytes });
    }

    let mut passport = api::Passport::of(volume).ok_or(CopyError::Unnamed)?;
    if blocks_of_a_change.load(std::sync::atomic::Ordering::Relaxed) {
        // A copy of blocks has the root directory with the old mode. We must not change the
        // copy here: it has to stay identical to the snapshot it was verified against.
        // So the passport of the copy keeps the old `dirMode`. After the hand over the agent
        // sees that `dirMode` of the passport differs from the spec and sets the new mode,
        // as it does for a change of StorageClass without a copy.
        passport.spec.dir_mode = volume.as_kept().spec.dir_mode.clone();
    }
    let passport = passport.to_json();
    let sealed = {
        let (pool, name) = (pool.clone(), name.to_string());
        tokio::task::spawn_blocking(move || pool.seal_incoming(&name, &passport))
    };
    sealed.await.map_err(task)?.map_err(CopyError::Seal)?;
    // A report for a generation that is gone would only be ignored, and the controller would
    // wait for the next pass of the agent to learn that the copy has to be gone over again.
    match still_wanted(context, fetch).await? {
        None => return Ok(Outcome::Unwanted),
        Some(now) if now.metadata.generation != generation => return Ok(Outcome::Changed),
        Some(_) => {}
    }
    let received_bytes = received().await;
    let copied = Progress { state: api::TransferState::Copied, received_bytes, message: None, proof, reason: None };
    report(context, fetch, generation, copied).await?;
    Ok(Outcome::Copied { generation, received_bytes })
}

/// Fetches the volume with rsync into the directory `destination`.
async fn fetch_files(
    context: &Context,
    fetch: &Fetch,
    destination: PathBuf,
    from: &transfer::Source,
    parts: Option<u32>,
) -> Result<(), CopyError> {
    // One part is the copy of before; so is a node with the data that plans no parts.
    let parts = parts.unwrap_or(1);
    let request = transfer::Pull {
        rsync: context.rsync.clone(),
        rsh: context.rsh.clone(),
        node: context.node.clone(),
        volume: fetch.name.clone(),
        destination,
        bwlimit_kib: context.config.transfer.bandwidth_limit_kib,
        traffic: context.counters.traffic(&fetch.name),
    };
    let fetched = match fetch.work {
        Work::Sync { checksum } => {
            let purpose = transfer::Purpose { operation: Some(fetch.operation.clone()), checksum };
            transfer::finish_in_parts(&request, from, &purpose, parts).await.map(|_| ())
        }
        Work::Copy => {
            let purpose = transfer::Purpose { operation: Some(fetch.operation.clone()), checksum: false };
            // A tree in use is copied in parts only when what follows compares contents. The
            // last pass of a migration does: the controller asks every one for `Checksum`. No
            // other client makes a `Copy` today; one that did would get one part.
            let parts = if fetch.migration { parts } else { 1 };
            transfer::warm_in_parts(&request, from, &purpose, WARM_PASSES, parts).await
        }
    };
    fetched.map_err(|e| CopyError::Pull { node: fetch.source.clone(), source: e })
}

/// Fetches the volume as blocks into its copy in `pool`. A `Sync` makes one pass: the node
/// with the data gives it a snapshot of a volume that nothing has mounted. A `Copy` makes
/// [`WARM_PASSES`] passes, each over a snapshot of the volume in use, and then compares the
/// whole of the copy with the last snapshot: a block that the pool of the other node did not
/// name among the changed ones would otherwise never be noticed.
///
/// A copy with `filesystem` is mounted once on this node, as soon as it equals a snapshot: a
/// filesystem that the kernel of this node refuses is found while the volume is where it was.
/// That is before a pass, when an earlier attempt left such a copy: the node with the data is
/// then not asked for one more snapshot.
async fn fetch_blocks(
    context: &Context,
    fetch: &Fetch,
    pool: &Arc<dyn backend::Backend>,
    from: &transfer::Source,
    filesystem: Option<String>,
    parts: Option<u32>,
) -> Result<Proof, CopyError> {
    let try_mount = || async {
        let Some(filesystem) = filesystem.clone() else { return Ok(()) };
        let name = fetch.name.clone();
        match of_copy(pool, move |volumes| volumes.try_mount(&name, &filesystem)).await? {
            Some(refused) => Err(CopyError::Trial { node: context.node.clone(), source: refused }),
            None => Ok(()),
        }
    };
    let passes = match fetch.work {
        Work::Sync { .. } => 1,
        Work::Copy => WARM_PASSES,
    };
    let mut proof = Proof::default();
    for number in 1..=passes {
        try_mount().await?;
        let (token, received) = block_pass(context, fetch, pool, from, parts).await?;
        let (written, discarded) = (received.written_bytes, received.discarded_bytes);
        tracing::info!(volume = %fetch.name, pass = number, %token, written, discarded, "pass over the blocks of the volume");
        proof.token = Some(token);
    }
    try_mount().await?;
    if fetch.work == Work::Copy {
        let compared = compare_blocks(context, fetch, pool, from, parts).await?;
        tracing::info!(volume = %fetch.name, compared, "the copy holds what the snapshot of the volume holds");
        proof.verified_at = Some(api::time(crate::unix_now()));
    }
    Ok(proof)
}

/// [`fetch_blocks`] for a volume that is copied on its own node, from `data_pool` into `pool`:
/// the same passes, the same trial and the same comparison, with one agent at both ends.
async fn local_blocks(
    context: &Context,
    fetch: &Fetch,
    data_pool: &str,
    pool: &Arc<dyn backend::Backend>,
    filesystem: Option<String>,
) -> Result<Proof, CopyError> {
    let try_mount = || async {
        let Some(filesystem) = filesystem.clone() else { return Ok(()) };
        let name = fetch.name.clone();
        match of_copy(pool, move |volumes| volumes.try_mount(&name, &filesystem)).await? {
            Some(refused) => Err(CopyError::Trial { node: context.node.clone(), source: refused }),
            None => Ok(()),
        }
    };
    let passes = match fetch.work {
        Work::Sync { .. } => 1,
        Work::Copy => WARM_PASSES,
    };
    let mut proof = Proof::default();
    for number in 1..=passes {
        try_mount().await?;
        let (token, received) = local_block_pass(context, fetch, data_pool, pool).await?;
        let (written, discarded) = (received.written_bytes, received.discarded_bytes);
        tracing::info!(volume = %fetch.name, pass = number, %token, written, discarded, "pass over the blocks of the volume, on its node");
        proof.token = Some(token);
    }
    try_mount().await?;
    if fetch.work == Work::Copy {
        let compared = local_compare(context, fetch, data_pool, pool).await?;
        tracing::info!(volume = %fetch.name, compared, "the copy holds what the snapshot of the volume holds");
        proof.verified_at = Some(api::time(crate::unix_now()));
    }
    Ok(proof)
}

/// What this node gives out of the volume in `data_pool` for `asked`, as it would to another
/// node. A pass of a volume at rest holds up the pods until its snapshot is made.
async fn local_outgoing(
    context: &Context,
    fetch: &Fetch,
    data_pool: &str,
    asked: &blocks::Asked,
) -> Result<transfer::Outgoing, CopyError> {
    let at_rest = matches!(fetch.work, Work::Sync { .. });
    let publishing_waits = locks::volume(&fetch.name).await;
    let _publishing_waits = at_rest.then_some(publishing_waits);
    let (pools, holder, data_pool) = (context.pools.clone(), context.node.clone(), data_pool.to_string());
    let (volume, asked) = (fetch.name.clone(), asked.clone());
    let made = crate::blocking(move || snapshot(&pools, &holder, &data_pool, &volume, &asked, at_rest)).await;
    made.map_err(CopyError::Source)
}

/// Sends `outgoing` into what `take` makes of the stream: see [`piped`].
async fn through_a_pipe<T: Send + 'static>(
    outgoing: transfer::Outgoing,
    asked: blocks::Asked,
    take: impl FnOnce(&mut dyn std::io::Read) -> std::io::Result<T> + Send + 'static,
) -> std::io::Result<T> {
    let transfer::Outgoing { pass, after } = outgoing;
    let blocks::Pass { device, changes, .. } = pass;
    piped(move || blocks::open(&device, false), changes, asked, after, take).await
}

/// Sends what `changes` say of the device `source` opens into what `take` makes of the stream,
/// both on threads that may wait for a disk, with a pipe between them. What the sending side
/// failed with is told first: the other side then only saw a stream that was cut. `after` is
/// done when nothing reads the device any more, however the stream ended and whether or not
/// anybody still waits for it.
async fn piped<T: Send + 'static>(
    source: impl FnOnce() -> std::io::Result<std::fs::File> + Send + 'static,
    changes: Vec<blocks::Change>,
    asked: blocks::Asked,
    after: Box<dyn FnOnce() + Send>,
    take: impl FnOnce(&mut dyn std::io::Read) -> std::io::Result<T> + Send + 'static,
) -> std::io::Result<T> {
    /// The reading end of the pipe, which ends the stream once nobody waits for the pass: a
    /// copy that is called off is dropped, and its threads must not write the rest of it.
    struct Wanted(std::io::PipeReader, Arc<std::sync::atomic::AtomicBool>);
    impl std::io::Read for Wanted {
        fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
            if self.1.load(Ordering::Relaxed) {
                return Err(std::io::Error::other("the pass is not waited for any more"));
            }
            self.0.read(buffer)
        }
    }
    struct Dropped(Arc<std::sync::atomic::AtomicBool>);
    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Relaxed);
        }
    }

    let (reader, mut writer) = match std::io::pipe() {
        Ok(ends) => ends,
        Err(error) => {
            crate::blocking(after).await;
            return Err(error);
        }
    };
    let unwanted = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let _dropped = Dropped(unwanted.clone());
    // The thread that reads the device does what comes after: it gets to its end even when
    // the pass is dropped.
    let sending = crate::blocking(move || {
        let sent = source().and_then(|source| blocks::send(&source, &changes, &asked, &mut writer));
        // Closed here, whatever was sent: the other side must not wait for more.
        drop(writer);
        after();
        sent
    });
    let mut reader = Wanted(reader, unwanted);
    let taking = crate::blocking(move || take(&mut reader));
    match tokio::join!(sending, taking) {
        // A pipe the other side has closed says nothing: that side says why.
        (Err(sent), _) if sent.kind() != std::io::ErrorKind::BrokenPipe => Err(sent),
        (_, taken) => taken,
    }
}

/// [`block_pass`] inside this node.
async fn local_block_pass(
    context: &Context,
    fetch: &Fetch,
    data_pool: &str,
    pool: &Arc<dyn backend::Backend>,
) -> Result<(String, blocks::Received), CopyError> {
    let name = fetch.name.clone();
    let failed = |source| CopyError::LocalBlocks { node: context.node.clone(), source };
    let have = of_copy(pool, {
        let name = name.clone();
        move |volumes| volumes.base(&name)
    })
    .await?;
    let asked = blocks::Asked { have: have.clone(), compare: false, limit_kib: 0 };
    let outgoing = local_outgoing(context, fetch, data_pool, &asked).await?;
    let described = outgoing.pass.described.clone();
    if described.base.is_some() && described.base != have {
        crate::blocking(outgoing.after).await;
        return Err(CopyError::OtherBase { node: context.node.clone(), sent: described.base, have });
    }
    let (whole, size_bytes) = (described.base.is_none(), described.size_bytes);
    let pass = pass_name();
    let opened = of_copy(pool, {
        let (name, pass) = (name.clone(), pass.clone());
        move |volumes| volumes.open(&name, size_bytes, whole, &pass).and_then(|device| blocks::open(&device, true))
    })
    .await;
    let device = match opened {
        Ok(device) => device,
        Err(error) => {
            crate::blocking(outgoing.after).await;
            return Err(error);
        }
    };
    let received = through_a_pipe(outgoing, asked, writer(device, size_bytes)).await.map_err(failed)?;
    let token = described.token.clone();
    of_copy(pool, move |volumes| volumes.confirm(&name, &token, &pass)).await?;
    Ok((described.token, received))
}

/// [`compare_blocks`] inside this node.
async fn local_compare(
    context: &Context,
    fetch: &Fetch,
    data_pool: &str,
    pool: &Arc<dyn backend::Backend>,
) -> Result<u64, CopyError> {
    let name = fetch.name.clone();
    let failed = |source| CopyError::LocalBlocks { node: context.node.clone(), source };
    let (have, copy) = of_copy(pool, {
        let name = name.clone();
        move |volumes| Ok((volumes.base(&name)?, volumes.copy(&name)?))
    })
    .await?;
    let asked = blocks::Asked { have, compare: true, limit_kib: 0 };
    let outgoing = local_outgoing(context, fetch, data_pool, &asked).await?;
    let compared = through_a_pipe(outgoing, asked, move |stream| {
        let device = blocks::open(&copy.device, false)?;
        let mut stream = stream;
        blocks::receive(&mut stream, &device, copy.size_bytes, Some(&copy.mapped))
    });
    match compared.await {
        Ok(received) => Ok(received.compared_bytes),
        Err(error) if error.kind() == std::io::ErrorKind::InvalidData => {
            tracing::error!(volume = %name, %error, "the copy of the volume is not what the volume holds: it is removed and made anew");
            let pool = pool.clone();
            let removed = crate::blocking(move || pool.discard_incoming(&name)).await;
            removed.map_err(CopyError::Copy)?;
            Err(failed(error))
        }
        Err(error) => Err(failed(error)),
    }
}

/// A name of one pass alone: one that is stopped must not speak for the copy after the next
/// one has opened it. With the time the agent first made one: a pass does not outlive its
/// agent, and the next agent of the node counts from nothing again.
fn pass_name() -> String {
    static STARTED: OnceLock<u64> = OnceLock::new();
    static PASSES: AtomicU64 = AtomicU64::new(0);
    let started = STARTED.get_or_init(crate::unix_now);
    format!("{started}.{}", PASSES.fetch_add(1, Ordering::Relaxed))
}

/// The filesystem the driver made on a volume of a thin pool, when it made one: a volume that is
/// given as a device has whatever its pod wrote there.
fn filesystem_of(spec: &api::LocalPathVolumeSpec) -> Option<String> {
    let made = spec.volume_mode == api::VolumeMode::Filesystem;
    made.then(|| spec.fs_type.clone().unwrap_or_else(|| backend::thin_lvm::DEFAULT_FILESYSTEM.to_string()))
}

/// What the pool of the copy needs to be asked, on a thread that may wait for a disk.
async fn of_copy<T: Send + 'static>(
    pool: &Arc<dyn backend::Backend>,
    work: impl FnOnce(&dyn blocks::Volumes) -> std::io::Result<T> + Send + 'static,
) -> Result<T, CopyError> {
    let pool = pool.clone();
    let asked = crate::blocking(move || match pool.blocks() {
        Some(volumes) => work(volumes),
        None => Err(std::io::Error::other("the pool keeps no volume as a block device")),
    });
    asked.await.map_err(CopyError::Copy)
}

fn blocks_request(context: &Context, fetch: &Fetch, have: Option<String>, compare: bool) -> transfer::Blocks {
    transfer::Blocks {
        node: context.node.clone(),
        volume: fetch.name.clone(),
        operation: fetch.operation.clone(),
        asked: blocks::Asked { have, compare, limit_kib: context.config.transfer.bandwidth_limit_kib },
        traffic: context.counters.traffic(&fetch.name),
    }
}

/// What a pass does with its stream, on the thread the stream gives it. It takes the device of
/// the copy opened, and not its path: a thread that outlives a pass that was stopped then has
/// the device of that pass from before it was started, whenever it gets to run, and a copy
/// whose device is open is not removed and made anew under it (LVM refuses).
fn writer(
    device: std::fs::File,
    size_bytes: u64,
) -> impl FnOnce(&mut dyn std::io::Read) -> std::io::Result<blocks::Received> + Send + 'static {
    move |stream| {
        let mut stream = stream;
        blocks::receive(&mut stream, &device, size_bytes, None)
    }
}

/// How many parts of a volume travel at a time: what its operation `asked` for, within what a
/// pass is given out in, or what the agent is `configured` with when the operation does not say.
fn wanted_parts(asked: Option<u32>, configured: u32) -> u32 {
    asked.map_or(configured, |parts| parts.clamp(1, transfer::MOST_PARTS))
}

/// In how many parts a node whose agent says `capabilities` is asked for a pass, when `wanted`
/// are wanted: a node that does not say it plans is asked as before, for one stream.
fn parts_of(capabilities: &[String], wanted: u32) -> Option<u32> {
    capabilities.iter().any(|capability| capability == api::CAPABILITY_PARTS).then_some(wanted)
}

/// What a pass that the node with the data has started comes as.
enum Coming {
    /// One stream with everything.
    Whole(transfer::Stream),
    /// A plan, to be taken in parts.
    Parts(transfer::Pass),
}

impl Coming {
    /// Asks the node with the data for a pass: for a plan in `parts` parts when it makes
    /// plans, for one stream when it does not.
    async fn ask(
        request: &transfer::Blocks,
        parts: Option<u32>,
        from: &transfer::Source,
    ) -> Result<Self, transfer::PullError> {
        match parts {
            Some(parts) => transfer::plan_blocks(request, parts, from).await.map(Coming::Parts),
            None => transfer::ask_blocks(request, from).await.map(Coming::Whole),
        }
    }

    fn described(&self) -> &blocks::Described {
        match self {
            Coming::Whole(stream) => &stream.described,
            Coming::Parts(pass) => &pass.described,
        }
    }
}

/// Takes every part of `pass` at the same time, each with what `work` makes for it, and puts
/// together what they did. The first part that fails ends the others. Parts that all ended
/// well have still not brought the pass unless their chunks cover the volume, `size_bytes`.
async fn take_parts<W>(
    pass: &transfer::Pass,
    size_bytes: u64,
    work: impl Fn() -> W,
) -> Result<blocks::Received, transfer::PullError>
where
    W: FnOnce(&mut dyn std::io::Read) -> std::io::Result<(blocks::Received, Vec<blocks::Range>)> + Send + 'static,
{
    let parts = (0..pass.parts).map(|_| {
        let work = work();
        async move { pass.part().await?.read(work).await }
    });
    let taken = futures_util::future::try_join_all(parts).await?;
    let mut received = blocks::Received::default();
    let mut spans = Vec::new();
    for (part, chunks) in taken {
        received.written_bytes += part.written_bytes;
        received.discarded_bytes += part.discarded_bytes;
        received.compared_bytes += part.compared_bytes;
        spans.extend(chunks);
    }
    if !blocks::covers(&spans, size_bytes) {
        let short = std::io::Error::other("the parts of the pass did not bring the whole of the volume");
        return Err(transfer::PullError::Blocks(short));
    }
    Ok(received)
}

/// Brings the copy of the volume up to a new snapshot of it, and returns the snapshot. The
/// copy equals no snapshot while the stream is applied: a pass that fails leaves a copy the
/// next one starts from nothing with.
async fn block_pass(
    context: &Context,
    fetch: &Fetch,
    pool: &Arc<dyn backend::Backend>,
    from: &transfer::Source,
    parts: Option<u32>,
) -> Result<(String, blocks::Received), CopyError> {
    let name = fetch.name.clone();
    let pulled = |e| CopyError::Pull { node: fetch.source.clone(), source: e };
    let have = of_copy(pool, {
        let name = name.clone();
        move |volumes| volumes.base(&name)
    })
    .await?;
    let coming =
        Coming::ask(&blocks_request(context, fetch, have.clone(), false), parts, from).await.map_err(pulled)?;
    let described = coming.described().clone();
    // The other node sends what a copy that equals `base` lacks. It does not have the snapshot
    // this copy equals when it names none: then it sends everything, into an empty copy.
    if described.base.is_some() && described.base != have {
        return Err(CopyError::OtherBase { node: fetch.source.clone(), sent: described.base, have });
    }
    let (whole, size_bytes) = (described.base.is_none(), described.size_bytes);
    let pass = pass_name();
    // From here on the copy equals no snapshot, until the pass is complete and checked.
    let device = of_copy(pool, {
        let name = name.clone();
        let pass = pass.clone();
        move |volumes| volumes.open(&name, size_bytes, whole, &pass)
    })
    .await?;
    // Opened here, before a thread of the pass is started: see `writer`.
    let device = crate::blocking(move || blocks::open(&device, true)).await.map_err(CopyError::Copy)?;
    let received = match coming {
        Coming::Whole(stream) => stream.read(writer(device, size_bytes)).await.map_err(pulled)?,
        Coming::Parts(planned) => {
            tracing::info!(volume = %name, parts = planned.parts, "the pass over the blocks of the volume comes in parts");
            // Every thread of every part has this one descriptor.
            let device = Arc::new(device);
            let part = || {
                let device = device.clone();
                move |stream: &mut dyn std::io::Read| {
                    let mut stream = stream;
                    blocks::receive_part(&mut stream, &device, size_bytes, None)
                }
            };
            take_parts(&planned, size_bytes, part).await.map_err(pulled)?
        }
    };
    let token = described.token.clone();
    of_copy(pool, move |volumes| volumes.confirm(&name, &token, &pass)).await?;
    Ok((described.token, received))
}

/// Compares the whole of the copy with the snapshot it equals. Returns the bytes compared. A
/// copy that differs is removed: the next attempt starts from nothing.
async fn compare_blocks(
    context: &Context,
    fetch: &Fetch,
    pool: &Arc<dyn backend::Backend>,
    from: &transfer::Source,
    parts: Option<u32>,
) -> Result<u64, CopyError> {
    let name = fetch.name.clone();
    let pulled = |e| CopyError::Pull { node: fetch.source.clone(), source: e };
    let have = of_copy(pool, {
        let name = name.clone();
        move |volumes| volumes.base(&name)
    })
    .await?;
    let copy = of_copy(pool, {
        let name = name.clone();
        move |volumes| volumes.copy(&name)
    })
    .await?;
    let coming = Coming::ask(&blocks_request(context, fetch, have, true), parts, from).await.map_err(pulled)?;
    let compared = match coming {
        Coming::Whole(stream) => {
            let comparing = stream.read(move |stream| {
                let device = blocks::open(&copy.device, false)?;
                let mut stream = stream;
                blocks::receive(&mut stream, &device, copy.size_bytes, Some(&copy.mapped))
            });
            comparing.await
        }
        Coming::Parts(planned) => compare_parts(&planned, copy).await,
    };
    match compared {
        Ok(received) => Ok(received.compared_bytes),
        Err(transfer::PullError::Blocks(error)) if error.kind() == std::io::ErrorKind::InvalidData => {
            tracing::error!(volume = %name, %error, "the copy of the volume is not what the volume holds: it is removed and made anew");
            let pool = pool.clone();
            let removed = crate::blocking(move || pool.discard_incoming(&name)).await;
            removed.map_err(CopyError::Copy)?;
            Err(pulled(transfer::PullError::Blocks(error)))
        }
        Err(error) => Err(pulled(error)),
    }
}

/// Compares `copy` with the snapshot of `planned`, in parts. The parts compare the volume, from
/// its first byte to its last; what the copy is larger by must hold nothing, and is looked at
/// here.
async fn compare_parts(planned: &transfer::Pass, copy: blocks::Copy) -> Result<blocks::Received, transfer::PullError> {
    let size_bytes = planned.described.size_bytes;
    let blocks::Copy { device, size_bytes: copy_bytes, mapped } = copy;
    let device = crate::blocking(move || blocks::open(&device, false)).await.map_err(transfer::PullError::Blocks)?;
    let (device, mapped) = (Arc::new(device), Arc::new(mapped));
    let part = || {
        let (device, mapped) = (device.clone(), mapped.clone());
        move |stream: &mut dyn std::io::Read| {
            let mut stream = stream;
            // A copy that is smaller than its volume is refused at the chunk it lacks.
            blocks::receive_part(&mut stream, &device, size_bytes.min(copy_bytes), Some(&mapped))
        }
    };
    let received = take_parts(planned, size_bytes, part).await?;
    if copy_bytes > size_bytes {
        let past = blocks::Range { offset: size_bytes, length: copy_bytes - size_bytes };
        let nothing = crate::blocking(move || blocks::holds_nothing(&device, &mapped, past)).await;
        nothing.map_err(transfer::PullError::Blocks)?;
    }
    Ok(received)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A volume with its data on node `a`, sent to node `target`.
    fn volume(mobility: api::Mobility, target: &str) -> api::LocalPathVolume {
        let spec = api::LocalPathVolumeSpec {
            pool: "default".into(),
            size_bytes: 1 << 30,
            mobility,
            node: target.into(),
            inodes_per_gib: 0,
            dir_mode: "0770".into(),
            delete_grace_seconds: 0,
            access_mode: Default::default(),
            storage_class: None,
            claim: None,
            fs_type: None,
            volume_mode: Default::default(),
            mount_options: Vec::new(),
        };
        let mut volume = api::LocalPathVolume::new("pv-1", spec);
        volume.status = Some(api::LocalPathVolumeStatus { node: Some("a".into()), ..Default::default() });
        volume
    }

    #[test]
    fn only_a_filesystem_the_driver_made_is_tried_on_the_node_that_receives_it() {
        let mut spec = volume(api::Mobility::Floating, "b").spec;
        assert_eq!(filesystem_of(&spec).as_deref(), Some("ext4"), "what the driver makes when none is asked for");
        spec.fs_type = Some("xfs".into());
        assert_eq!(filesystem_of(&spec).as_deref(), Some("xfs"));
        spec.volume_mode = api::VolumeMode::Block;
        assert_eq!(filesystem_of(&spec), None, "what a pod keeps on a device is its own");
    }

    #[test]
    fn only_the_node_a_floating_volume_is_sent_to_fetches_it() {
        let moving = volume(api::Mobility::Floating, "b");
        assert_eq!(wanted(&moving, "b"), Some("a"));
        assert_eq!(wanted(&moving, "c"), None);
        assert_eq!(wanted(&moving, "a"), None, "the node that holds the data fetches nothing");
        assert_eq!(wanted(&volume(api::Mobility::Floating, "a"), "a"), None, "a volume at rest");
        assert_eq!(wanted(&volume(api::Mobility::Pinned, "b"), "b"), None, "a pinned volume never travels");
        let mut deleted = moving.clone();
        let epoch = k8s_openapi::jiff::Timestamp::UNIX_EPOCH;
        deleted.metadata.deletion_timestamp = Some(k8s_openapi::apimachinery::pkg::apis::meta::v1::Time(epoch));
        assert_eq!(wanted(&deleted, "b"), None, "a volume that is being deleted");
    }

    #[test]
    fn agent_is_known_by_the_certificate_its_local_node_shows() {
        let (agent, stranger) = (tls::Identity::generate().unwrap(), tls::Identity::generate().unwrap());
        let der = |identity: &tls::Identity| tls::certificate(identity.certificate_pem()).unwrap().to_vec();
        let mut node = api::LocalPathNode::new("b", api::LocalPathNodeSpec::default());
        assert!(!presents(&node, &der(&agent)), "a node that has not reported");
        node.status = Some(api::LocalPathNodeStatus::default());
        assert!(!presents(&node, &der(&agent)), "a node that gives no volumes out");
        let published = Some(agent.certificate_pem().to_string());
        node.status = Some(api::LocalPathNodeStatus { transfer_certificate: published, ..Default::default() });
        assert!(presents(&node, &der(&agent)));
        assert!(!presents(&node, &der(&stranger)), "another key under the same name");
        assert!(!presents(&node, b""));
    }

    #[test]
    fn volume_is_given_out_only_by_its_node_to_its_destination_and_only_at_rest() {
        let moving = volume(api::Mobility::Floating, "b");
        assert_eq!(may_fetch(Some(&moving), "pv-1", "a", "b"), Ok(&moving));
        let refusal = |volume: Option<&api::LocalPathVolume>, holder: &str, asker: &str| {
            may_fetch(volume, "pv-1", holder, asker).unwrap_err().to_string()
        };
        assert_eq!(refusal(None, "a", "b"), "volume pv-1 does not exist");
        assert_eq!(refusal(Some(&moving), "c", "b"), "volume pv-1 is not on node c");
        assert_eq!(refusal(Some(&moving), "a", "c"), "volume pv-1 is not on its way to node c");
        assert_eq!(
            refusal(Some(&volume(api::Mobility::Pinned, "b")), "a", "b"),
            "volume pv-1 is not on its way to node b"
        );
        let mut attached = moving.clone();
        attached.status.as_mut().unwrap().attached_node = Some("a".into());
        assert_eq!(refusal(Some(&attached), "a", "b"), "volume pv-1 is still attached to node a");
    }

    /// `volume` at generation 3.
    fn at_generation_3(mut volume: api::LocalPathVolume) -> api::LocalPathVolume {
        volume.metadata.generation = Some(3);
        volume
    }

    #[test]
    fn migration_takes_a_pinned_volume_to_where_its_chain_goes() {
        use crate::api::testing;
        let sent_away = at_generation_3(volume(api::Mobility::Pinned, "b"));
        let copy = Arc::new(testing::operation("pv-1-copy", api::OperationType::Copy, "b", "m-1", "pv-1", 2, "a"));
        assert_eq!(sent(&sent_away, "b", std::slice::from_ref(&copy)), Some("a"));
        assert_eq!(sent(&sent_away, "c", std::slice::from_ref(&copy)), None, "another node");
        assert_eq!(sent(&sent_away, "b", &[]), None, "a pinned volume goes nowhere by itself");
        let floating = volume(api::Mobility::Floating, "b");
        assert_eq!(sent(&floating, "b", &[]), Some("a"), "one that follows its pod does");
    }

    #[test]
    fn last_pass_of_a_migration_waits_for_no_detach() {
        use crate::api::testing;
        let mut sent_away = at_generation_3(volume(api::Mobility::Pinned, "b"));
        // A pod came back to node a: the attachment stays there.
        sent_away.status.as_mut().unwrap().attached_node = Some("a".into());
        let sync = testing::operation("pv-1-sync-3", api::OperationType::Sync, "b", "m-1", "pv-1", 3, "a");
        assert!(sync.for_migration(&sent_away));
        assert_eq!(may_finish(Some(&sent_away), &sync, "pv-1", "a", "b"), Ok(&sent_away));

        let refusal =
            |volume: &api::LocalPathVolume, operation: &api::LocalCSIAgentOperation, holder: &str, asker: &str| {
                may_finish(Some(volume), operation, "pv-1", holder, asker).unwrap_err().to_string()
            };
        assert_eq!(
            refusal(&sent_away, &sync, "a", "c"),
            "operation pv-1-sync-3 does not ask node c to copy volume pv-1 from node a"
        );
        let copy = testing::operation("pv-1-sync-3", api::OperationType::Copy, "b", "m-1", "pv-1", 3, "a");
        assert_eq!(
            refusal(&sent_away, &copy, "a", "b"),
            "operation pv-1-sync-3 does not ask node b to copy volume pv-1 from node a"
        );
        let mut handed_over = sent_away.clone();
        handed_over.status.as_mut().unwrap().node = Some("b".into());
        assert_eq!(refusal(&handed_over, &sync, "a", "b"), "volume pv-1 is not on node a");
        let earlier = testing::operation("pv-1-sync-2", api::OperationType::Sync, "b", "m-1", "pv-1", 2, "a");
        let outdated = "volume pv-1 has changed or moved since operation pv-1-sync-2 was asked for";
        assert_eq!(refusal(&sent_away, &earlier, "a", "b"), outdated);
        let called_back = at_generation_3(volume(api::Mobility::Pinned, "a"));
        assert_eq!(
            refusal(&called_back, &sync, "a", "b"),
            "volume pv-1 has changed or moved since operation pv-1-sync-3 was asked for"
        );
        assert_eq!(may_finish(None, &sync, "pv-1", "a", "b").unwrap_err().to_string(), "volume pv-1 does not exist");
    }

    #[test]
    fn copy_of_a_volume_in_use_is_given_only_to_the_node_its_operation_names() {
        use crate::api::testing;
        let pinned = at_generation_3(volume(api::Mobility::Pinned, "a"));
        let copy = testing::operation("pv-1-copy", api::OperationType::Copy, "b", "m-1", "pv-1", 3, "a");
        let mut attached = pinned.clone();
        attached.status.as_mut().unwrap().attached_node = Some("a".into());
        assert_eq!(may_copy(Some(&attached), &copy, "pv-1", "a", "b"), Ok(&attached), "a pod may write to it");

        let refusal =
            |volume: Option<&api::LocalPathVolume>,
             operation: &api::LocalCSIAgentOperation,
             holder: &str,
             asker: &str| { may_copy(volume, operation, "pv-1", holder, asker).unwrap_err().to_string() };
        let not_asked = "operation pv-1-copy does not ask node c to copy volume pv-1 from node a";
        assert_eq!(refusal(Some(&pinned), &copy, "a", "c"), not_asked);
        let not_from_here = "operation pv-1-copy does not ask node b to copy volume pv-1 from node c";
        assert_eq!(refusal(Some(&pinned), &copy, "c", "b"), not_from_here);
        let sync = testing::operation("pv-1-copy", api::OperationType::Sync, "b", "m-1", "pv-1", 3, "a");
        assert_eq!(
            refusal(Some(&pinned), &sync, "a", "b"),
            "operation pv-1-copy does not ask node b to copy volume pv-1 from node a"
        );
        let other = testing::operation("pv-1-copy", api::OperationType::Copy, "b", "m-1", "pv-2", 3, "a");
        assert_eq!(
            refusal(Some(&pinned), &other, "a", "b"),
            "operation pv-1-copy does not ask node b to copy volume pv-1 from node a"
        );
        assert_eq!(refusal(None, &copy, "a", "b"), "volume pv-1 does not exist");
        let resized = testing::operation("pv-1-copy", api::OperationType::Copy, "b", "m-1", "pv-1", 2, "a");
        assert_eq!(
            refusal(Some(&pinned), &resized, "a", "b"),
            "volume pv-1 has changed or moved since operation pv-1-copy was asked for"
        );
        let mut moved = pinned.clone();
        moved.status.as_mut().unwrap().node = Some("c".into());
        assert_eq!(refusal(Some(&moved), &copy, "a", "b"), "volume pv-1 is not on node a");
    }

    #[test]
    fn node_fetches_a_volume_for_its_sync_before_a_copy_and_not_for_a_copy_done_or_cancelled() {
        use crate::api::testing;
        let pinned = at_generation_3(volume(api::Mobility::Pinned, "a"));
        let copy = testing::operation("pv-1-copy", api::OperationType::Copy, "b", "m-1", "pv-1", 3, "a");
        let work = |volume: &api::LocalPathVolume, operations: Vec<api::LocalCSIAgentOperation>| {
            let operations: Vec<Arc<api::LocalCSIAgentOperation>> = operations.into_iter().map(Arc::new).collect();
            asked(volume, "b", &operations)
                .map(|asked| (asked.operation.metadata.name.clone().unwrap(), asked.work, asked.source.to_string()))
        };
        assert_eq!(work(&pinned, vec![copy.clone()]), Some(("pv-1-copy".into(), Work::Copy, "a".into())));
        assert_eq!(
            work(&pinned, vec![testing::reported(copy.clone(), api::TransferState::Copying, None)]).map(|w| w.1),
            Some(Work::Copy)
        );
        assert_eq!(
            work(&pinned, vec![testing::reported(copy.clone(), api::TransferState::Copied, Some(1))]),
            None,
            "done"
        );
        let cancel = testing::operation("pv-1-cancel", api::OperationType::Cancel, "b", "m-1", "pv-1", 3, "");
        assert_eq!(work(&pinned, vec![copy.clone(), cancel]), None, "called off");
        let elsewhere = testing::operation("pv-1-copy", api::OperationType::Copy, "c", "m-1", "pv-1", 3, "a");
        assert_eq!(work(&pinned, vec![elsewhere]), None, "another node's");

        // A floating volume sent here is synced: the copy made before is where the sync starts.
        let sent = at_generation_3(volume(api::Mobility::Floating, "b"));
        let mut sync = testing::operation("pv-1-sync-3", api::OperationType::Sync, "b", "pv-uid", "pv-1", 3, "a");
        assert_eq!(work(&sent, vec![copy.clone()]).map(|w| w.1), Some(Work::Copy), "no sync asked for yet");
        assert_eq!(
            work(&sent, vec![copy.clone(), sync.clone()]),
            Some(("pv-1-sync-3".into(), Work::Sync { checksum: false }, "a".into()))
        );
        sync.spec.sync.as_mut().unwrap().verify = Some(api::Verify::Checksum);
        assert_eq!(work(&sent, vec![sync.clone()]).map(|w| w.1), Some(Work::Sync { checksum: true }));
        sync.spec.sync.as_mut().unwrap().verify = Some(api::Verify::Unknown);
        assert_eq!(
            work(&sent, vec![sync]).map(|w| w.1),
            Some(Work::Sync { checksum: true }),
            "what is not known is checked"
        );
    }

    #[test]
    fn node_is_asked_for_a_plan_only_when_its_agent_says_it_plans() {
        let says = |capabilities: &[&str]| capabilities.iter().map(|c| c.to_string()).collect::<Vec<_>>();
        assert_eq!(parts_of(&says(&["operations", "parts"]), 4), Some(4));
        // One part is a plan as well: the same path, whatever the number.
        assert_eq!(parts_of(&says(&["parts"]), 1), Some(1));
        assert_eq!(parts_of(&says(&["operations"]), 4), None);
        assert_eq!(parts_of(&[], 4), None);
    }

    /// What a part of a pass does with its stream.
    type Part =
        Box<dyn FnOnce(&mut dyn std::io::Read) -> std::io::Result<(blocks::Received, Vec<blocks::Range>)> + Send>;

    /// Makes what a part does with its stream into `device`, a volume of `size_bytes`.
    fn part_into(device: &Arc<std::fs::File>, size_bytes: u64) -> impl Fn() -> Part {
        let device = device.clone();
        move || {
            let device = device.clone();
            Box::new(move |stream: &mut dyn std::io::Read| {
                let mut stream = stream;
                blocks::receive_part(&mut stream, &device, size_bytes, None)
            })
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn parts_that_all_end_well_make_a_pass_only_when_they_cover_the_volume() {
        use transfer::served;
        let size = 8 << 20;
        let volume = served::file("covered", size);
        let copy = volume.with_file_name("copy");
        // Larger than the volume, as a copy in a pool of larger blocks is.
        std::fs::write(&copy, vec![0u8; size as usize + 4096]).unwrap();
        let (source, _) = served::serve_file(&volume, size).await;
        let device = Arc::new(blocks::open(&copy, true).unwrap());

        let pass = transfer::plan_blocks(&served::asking(false), 4, &source).await.unwrap();
        let received = take_parts(&pass, size, part_into(&device, size)).await.unwrap();
        assert_eq!(received.written_bytes, size);
        assert!(std::fs::read(&copy).unwrap()[..size as usize] == std::fs::read(&volume).unwrap());
        drop(pass);

        // The same parts, of a volume that is said to be larger than what they brought.
        let pass = transfer::plan_blocks(&served::asking(false), 4, &source).await.unwrap();
        let short = take_parts(&pass, size + 4096, part_into(&device, size)).await.unwrap_err();
        let transfer::PullError::Blocks(short) = short else { panic!("{short}") };
        assert!(short.to_string().contains("did not bring the whole of the volume"), "{short}");
        // Not the kind that says the copy differs: nothing is known of what did not come.
        assert_ne!(short.kind(), std::io::ErrorKind::InvalidData);
        std::fs::remove_dir_all(volume.parent().unwrap()).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn comparison_in_parts_looks_at_what_a_copy_has_past_its_volume() {
        use transfer::served;
        let size: u64 = 8 << 20;
        let volume = served::file("past", size);
        let copy_path = volume.with_file_name("copy");
        let (source, _) = served::serve_file(&volume, size).await;
        let compare = |tail: u8| {
            let (source, copy_path, volume) = (source.clone(), copy_path.clone(), volume.clone());
            async move {
                let mut bytes = std::fs::read(&volume).unwrap();
                bytes.extend(vec![tail; 4096]);
                std::fs::write(&copy_path, bytes).unwrap();
                // Everything of a copy that is a file counts as mapped.
                let copy = blocks::Copy {
                    device: copy_path,
                    size_bytes: size + 4096,
                    mapped: vec![blocks::Range { offset: 0, length: size + 4096 }],
                };
                let pass = transfer::plan_blocks(&served::asking(true), 2, &source).await.unwrap();
                compare_parts(&pass, copy).await
            }
        };
        assert_eq!(compare(0).await.unwrap().compared_bytes, size);
        let transfer::PullError::Blocks(holds) = compare(7).await.unwrap_err() else { panic!("not of the blocks") };
        assert_eq!(holds.kind(), std::io::ErrorKind::InvalidData);
        assert!(holds.to_string().contains(&format!("holds data at byte {size}")), "{holds}");
        std::fs::remove_dir_all(volume.parent().unwrap()).unwrap();
    }

    #[test]
    fn parts_of_a_copy_are_what_its_operation_asks_for_and_else_what_the_agent_is_configured_with() {
        assert_eq!(wanted_parts(None, 1), 1);
        assert_eq!(wanted_parts(None, 8), 8);
        assert_eq!(wanted_parts(Some(4), 1), 4);
        assert_eq!(wanted_parts(Some(1), 8), 1, "an operation may ask for fewer than the agent is set to");
        // An operation is written by a controller that may be newer than this agent.
        assert_eq!(wanted_parts(Some(0), 8), 1);
        assert_eq!(wanted_parts(Some(1000), 8), 64);
    }

    /// A file of `size` bytes that stands for a device, with `fill` in every byte.
    fn plain_device(test: &str, size: usize, fill: u8) -> PathBuf {
        let path = std::env::temp_dir().join(format!("local-path-csi-piped-{}-{test}", std::process::id()));
        std::fs::write(&path, vec![fill; size]).unwrap();
        path
    }

    fn opened(path: &std::path::Path, write: bool) -> std::io::Result<std::fs::File> {
        std::fs::OpenOptions::new().read(true).write(write).open(path)
    }

    /// What `after` of a pass leaves when it was done.
    fn flag() -> (Arc<std::sync::atomic::AtomicBool>, Box<dyn FnOnce() + Send>) {
        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let after = {
            let done = done.clone();
            Box::new(move || done.store(true, Ordering::SeqCst))
        };
        (done, after)
    }

    #[tokio::test]
    async fn pass_inside_a_node_brings_the_copy_to_what_the_volume_holds() {
        const SIZE: usize = 4 << 20;
        let (source, copy) = (plain_device("whole-source", SIZE, 7), plain_device("whole-copy", SIZE, 0));
        let changes = vec![blocks::Change::Write(blocks::Range { offset: 0, length: SIZE as u64 })];
        let (done, after) = flag();
        let device = opened(&copy, true).unwrap();
        let from = source.clone();
        let received = piped(
            move || opened(&from, false),
            changes.clone(),
            Default::default(),
            after,
            writer(device, SIZE as u64),
        )
        .await
        .unwrap();
        assert_eq!(received.written_bytes, SIZE as u64);
        assert!(std::fs::read(&copy).unwrap() == std::fs::read(&source).unwrap());
        assert!(done.load(Ordering::SeqCst), "the snapshots are put to rest");

        // The comparison of a copy that holds something else says so, and no more is asked of
        // the device.
        std::fs::write(&copy, vec![9; SIZE]).unwrap();
        let (done, after) = flag();
        let asked = blocks::Asked { compare: true, ..Default::default() };
        let (from, other) = (source.clone(), copy.clone());
        let mapped = vec![blocks::Range { offset: 0, length: SIZE as u64 }];
        let compared = piped(
            move || opened(&from, false),
            changes,
            asked,
            after,
            move |stream| {
                let mut stream = stream;
                blocks::receive(&mut stream, &opened(&other, false)?, SIZE as u64, Some(&mapped))
            },
        );
        let differs = compared.await.expect_err("the copy is not what the volume holds");
        assert_eq!(differs.kind(), std::io::ErrorKind::InvalidData, "{differs}");
        assert!(done.load(Ordering::SeqCst));
        let _ = (std::fs::remove_file(source), std::fs::remove_file(copy));
    }

    #[tokio::test]
    async fn pass_inside_a_node_fails_with_what_the_side_that_failed_says() {
        const SIZE: usize = 1 << 20;
        let changes = vec![blocks::Change::Write(blocks::Range { offset: 0, length: SIZE as u64 })];

        // The device of the snapshot cannot be read: the copy saw a stream that was cut, and
        // that is not what is told.
        let copy = plain_device("unread-copy", SIZE, 0);
        let (done, after) = flag();
        let device = opened(&copy, true).unwrap();
        let gone = || Err(std::io::Error::new(std::io::ErrorKind::NotFound, "no snapshot"));
        let failed = piped(gone, changes.clone(), Default::default(), after, writer(device, SIZE as u64)).await;
        let failed = failed.expect_err("nothing was sent");
        assert_eq!((failed.kind(), failed.to_string().as_str()), (std::io::ErrorKind::NotFound, "no snapshot"));
        assert!(done.load(Ordering::SeqCst), "what comes after is done all the same");

        // The copy cannot be written: the sender saw a pipe that was closed, and that is not
        // what is told.
        let source = plain_device("unwritten-source", SIZE, 7);
        let (done, after) = flag();
        let from = source.clone();
        let full = |_: &mut dyn std::io::Read| -> std::io::Result<()> {
            Err(std::io::Error::new(std::io::ErrorKind::StorageFull, "the pool is full"))
        };
        let failed = piped(move || opened(&from, false), changes, Default::default(), after, full).await;
        let failed = failed.expect_err("nothing was written");
        assert_eq!((failed.kind(), failed.to_string().as_str()), (std::io::ErrorKind::StorageFull, "the pool is full"));
        assert!(done.load(Ordering::SeqCst));
        let _ = (std::fs::remove_file(source), std::fs::remove_file(copy));
    }

    #[tokio::test]
    async fn pass_inside_a_node_that_nobody_waits_for_stops_and_does_what_comes_after() {
        const SIZE: usize = 8 << 20;
        let source = plain_device("dropped-source", SIZE, 7);
        let changes = vec![blocks::Change::Write(blocks::Range { offset: 0, length: SIZE as u64 })];
        let (done, after) = flag();
        let from = source.clone();
        // A copy that takes its time over every read.
        let slow = |stream: &mut dyn std::io::Read| -> std::io::Result<u64> {
            let (mut read, mut buffer) = (0, [0u8; 4096]);
            loop {
                std::thread::sleep(Duration::from_millis(5));
                match stream.read(&mut buffer)? {
                    0 => return Ok(read),
                    more => read += more as u64,
                }
            }
        };
        let pass = tokio::spawn(piped(move || opened(&from, false), changes, Default::default(), after, slow));
        tokio::time::sleep(Duration::from_millis(100)).await;
        pass.abort();
        // Far less than the whole of it would take at that pace.
        for _ in 0..200 {
            if done.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(done.load(Ordering::SeqCst), "the thread that read the device has ended");
        let _ = std::fs::remove_file(source);
    }
}
