//! What the agents do when a volume moves to another node.
//!
//! The controller sets the node where the volume must be (`spec.node`). It creates a
//! `LocalCSIAgentOperation` that asks the agent of that node to make a copy. When the copy is
//! complete, the controller records the node that now holds the data (`status.node`).
//!
//! Two agents take part:
//!
//! - The agent of the receiving node fetches the volume into `incoming`, the place of its pool for
//!   received copies. It reports the progress in the status of the operation.
//! - The agent of the source node serves the data. It serves a volume only to the node that the
//!   operation or the volume names. The last pass gets the volume only while nothing uses it.
//!
//! The types of operations:
//!
//! - A `Copy` copies a volume that pods still write to. The `Sync` that follows writes into the
//!   same copy, so it transfers only what has changed since the `Copy`.
//! - A `Cancel` stops the chain of operations that it belongs to on its node and removes the copy.
//!
//! The pool decides how the data is transferred. A volume that is a directory is copied with rsync.
//! A volume that is a block device is copied as the blocks that its copy does not have
//! ([`crate::blocks`]).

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

/// How often the receiving node reports how much of a volume it has received.
const PROGRESS: Duration = Duration::from_secs(10);

/// How long the receiving node waits after a failed attempt before it tries again.
const RETRY: Duration = Duration::from_secs(15);

/// The number of passes that a `Copy` makes over a volume in use. The first pass transfers the
/// volume. The second pass transfers what changed during the first pass, so the `Sync` has little
/// left to transfer.
const WARM_PASSES: u32 = 2;

/// How many `Copy` operations a node runs at the same time. No pod waits for a `Copy`. The `Copy`
/// operations have their own slots, so they do not delay a move that a pod waits for.
const WARM_CONCURRENCY: usize = 1;

/// Returns the node that `node` must fetch `volume` from. Returns `None` unless `volume` is a
/// `Floating` volume that is moving to `node` and is not being deleted.
pub fn wanted<'a>(volume: &'a api::LocalPathVolume, node: &str) -> Option<&'a str> {
    let moving = volume.spec.mobility == api::Mobility::Floating && volume.metadata.deletion_timestamp.is_none();
    (moving && volume.destination() == Some(node)).then(|| volume.data_node())
}

/// Returns the node that `node` must fetch `volume` from. This is the case when the volume follows
/// its pod to `node` ([`wanted`]), or when a migration moves the volume to `node`. A migration
/// moves a volume with any mobility. Returns `None` in every other case.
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

/// Checks whether the node `holder` may serve the volume to the node `asker` for `operation`, the
/// last pass (`Sync`) of a migration. Returns the volume, or the refusal.
///
/// Unlike [`may_fetch`], this function does not require that the volume is detached from `holder`.
/// A pod that returned to `holder` keeps the attachment, but it does not get the volume:
/// `NodePublishVolume` refuses a volume that is moving to another node. The caller must check that
/// nothing has the volume mounted.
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

/// Why a node does not serve a volume. The node that asked gets the refusal as text and writes it
/// into the status of its operation.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Refusal {
    #[error("{0:?} is not a volume name")]
    NotAName(String),
    /// The request to the API server failed, so the node could not check who may get the volume.
    /// `error` is the text of the error.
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
    /// The node could not make or read the snapshot of the volume. `error` says why. One of the
    /// reasons is a volume that is still mounted.
    #[error("node {holder}: {error}")]
    Snapshot { holder: String, error: String },
}

/// Checks whether the node `holder` may serve the volume to the node `asker` for `operation`, a
/// `Copy`. Returns the volume, or the refusal. A pod may continue to write to the volume during a
/// `Copy`.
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

/// Checks whether the node `holder` may serve the volume to the node `asker`. Returns the volume,
/// or the refusal. The volume must be on `holder`, must be moving to `asker` ([`wanted`]) and must
/// not be attached to any node.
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
    // If a pod still wrote to the volume, the copy would differ from the volume.
    if let Some(attached) = volume.status.as_ref().and_then(|s| s.attached_node.as_deref()) {
        return Err(Refusal::Attached { volume: name, node: attached.to_string() });
    }
    Ok(volume)
}

/// Returns whether `certificate` (DER) is the certificate that the agent of `node` has published in
/// the status of its `LocalPathNode`.
pub fn presents(node: &api::LocalPathNode, certificate: &[u8]) -> bool {
    let published = node.status.as_ref().and_then(|s| s.transfer_certificate.as_deref()).and_then(tls::certificate);
    published.is_some_and(|published| published.as_ref() == certificate)
}

/// Watches the `LocalPathNode` objects of the cluster and returns a function that tells whether a
/// certificate belongs to an agent. The serving side calls this function during the TLS handshake,
/// before it reads anything from the peer or does anything for it. Until the `LocalPathNode`
/// objects have been read, the function accepts no certificate.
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

/// The serving side. It serves the volumes of this node to the nodes that they move to.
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
        // Remove the lists of the passes that the previous agent process of this node served. No
        // node asks for the parts of these passes any more.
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

    /// Checks that `volume` is a valid volume name and that `certificate` is the certificate of the
    /// agent of `node`. Reads the `LocalPathNode` from the API server on every call, not from a
    /// cache.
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
        // Everything is read from the API server on every call. The current state of the cluster
        // decides which node may get the volume.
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
            // The lock of the volume is held until the snapshot of a volume at rest is made.
            // `NodePublishVolume` takes the same lock. Either a pod gets the volume first, and the
            // snapshot fails because the volume is mounted. Or the pod comes after the snapshot,
            // and is refused because the volume is moving to another node. For a volume in use the
            // lock is released before the snapshot, so that snapshot delays no pod.
            let publishing_waits = locks::volume(volume).await;
            let (record, at_rest) = self.allowed(node, volume, operation).await?;
            let _publishing_waits = at_rest.then_some(publishing_waits);
            let (pools, holder, pool_name) = (self.pools.clone(), self.node.clone(), record.spec.pool.clone());
            let (volume, asked) = (volume.to_string(), asked.clone());
            crate::blocking(move || snapshot(&pools, &holder, &pool_name, &volume, &asked, at_rest)).await
        };
        // The refusal is sent to the other node as text.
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
    /// Reads `operation` and `volume` from the API server and checks whether `node` may get the
    /// volume for this operation. Returns the volume and a flag, or the refusal. The flag is true
    /// when nothing on this node may have the volume mounted during the copy.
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
            // The last pass of a migration. The volume is at rest, but it may still be attached to
            // this node.
            api::OperationType::Sync if record.as_ref().is_some_and(|record| asked.for_migration(record)) => {
                (may_finish(record.as_ref(), &asked, volume, &self.node, node)?, true)
            }
            // A `Sync` of a volume that follows its pod is checked like a move without an operation
            // ([`may_fetch`]).
            _ => (may_fetch(record.as_ref(), volume, &self.node, node)?, true),
        };
        Ok((record.clone(), at_rest))
    }

    /// Returns the directory of `volume` in the pool `pool_name`. Returns a refusal when the volume
    /// has no directory there, or when `at_rest` is set and something has the volume mounted.
    async fn directory(&self, pool_name: &str, volume: &str, at_rest: bool) -> Result<PathBuf, Refusal> {
        let (pools, holder) = (self.pools.clone(), self.node.clone());
        let (pool_name, volume) = (pool_name.to_string(), volume.to_string());
        crate::blocking(move || directory(&pools, &holder, &pool_name, &volume, at_rest)).await
    }
}

/// Returns the pool `pool_name` of this node, `holder`. Returns a refusal when the node has no such
/// pool, or when the pool is not `Ready`.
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

/// Makes a snapshot of `volume` on this node, `holder`. Returns the snapshot with the changes that
/// the copy described by `asked` does not have. When `asked.compare` is set, it makes no snapshot
/// and returns the existing snapshot `asked.have` for a comparison. Returns a refusal on failure.
/// With `at_rest`, nothing may have the volume mounted.
///
/// This function does disk I/O, so it must run on a blocking thread.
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

/// Returns the directory of `volume` on this node, `holder`. Returns a refusal when the pool keeps
/// its volumes as block devices, when the volume has no directory, or when `at_rest` is set and
/// something has the volume mounted.
///
/// This function does disk I/O, so it must run on a blocking thread.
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
    // When the pool cannot tell whether it has the volume, the volume is not served.
    let Some(directory) = pool.source(volume).ok().flatten() else {
        return Err(Refusal::NoDirectory { volume: volume_name, holder });
    };
    if at_rest && let Some(mounted) = pool.mounted_at(&mountinfo, volume).first() {
        return Err(Refusal::Mounted { volume: volume_name, holder, at: mounted.clone() });
    }
    Ok(directory)
}

/// Makes the file tree of `volume` in the thin pool `pool_name` of this node, `holder`, readable
/// and returns its root directory. Without `at_rest` it is the tree of a new snapshot of the
/// volume. With `at_rest` it is the tree of the volume itself, and nothing may have the volume
/// mounted.
///
/// This function does disk I/O, so it must run on a blocking thread.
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

/// The file trees that thin pools prepared for a pass of a copy on the node of the volume: the tree
/// that the pass reads and the tree that it writes. They are released when the pass ends,
/// successfully or not.
struct Trees {
    read: Option<Arc<dyn backend::Backend>>,
    written: Option<Arc<dyn backend::Backend>>,
    volume: String,
}

impl Trees {
    /// Releases the tree that is read, the tree that is written, or both.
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
            // This happens when the pass was stopped. Its rsync exits first, and the release of the
            // trees waits for that.
            tokio::task::spawn_blocking(move || {
                if let Err(error) = give_back(read, written, &volume) {
                    tracing::warn!(%volume, %error, "cannot take back the tree of the volume");
                }
            });
        }
    }
}

/// Returns whether a filesystem is mounted at `at`. It is mounted when the directory `at` is on
/// another device than its parent directory.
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

/// Why a volume is fetched.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Work {
    /// A `Sync`. The node makes passes until a pass finds nothing to transfer. Then it seals the
    /// copy: it marks the copy as complete. With `checksum`, rsync compares the contents of the
    /// files.
    Sync { checksum: bool },
    /// A `Copy`. The node makes [`WARM_PASSES`] passes over the volume in use and does not seal the
    /// copy.
    Copy,
}

/// A volume that this node must fetch, and why.
struct Asked<'a> {
    volume: &'a api::LocalPathVolume,
    /// The node that holds the data.
    source: &'a str,
    operation: &'a api::LocalCSIAgentOperation,
    work: Work,
}

impl Asked<'_> {
    /// Returns a key that distinguishes this work from other work on the same volume. Every `Sync`
    /// of a volume has the same key. When the volume changes, a new `Sync` is created with the new
    /// generation in its name. The running task then continues and finds out itself that it must go
    /// over the copy again. A `Copy` is one operation, and its key is the name of the operation.
    fn key(&self) -> String {
        match self.work {
            Work::Sync { .. } => "Sync".to_string(),
            Work::Copy => self.operation.metadata.name.clone().unwrap_or_default(),
        }
    }
}

/// Returns what `operations` ask this node, `node`, to fetch `volume` for. It is the `Sync` of the
/// move that brings the volume to this node. If there is no such `Sync`, it is a `Copy` of the
/// volume that is not complete and not cancelled. Returns `None` when this node has nothing to
/// fetch.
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
    /// The task. It returns the generation of the volume that it reported a complete copy for, or
    /// `None` when it reported none.
    task: JoinHandle<Option<i64>>,
}

/// A copy that is complete. The node now waits for the controller.
struct Complete {
    source: String,
    uid: Option<String>,
    key: String,
    /// The generation of the volume that the complete copy was reported for.
    generation: i64,
}

/// What a task of the receiving side needs.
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
    /// The slots of the `Copy` operations.
    warm_slots: Arc<Semaphore>,
    rsync: PathBuf,
    rsh: PathBuf,
}

/// The receiving side. It fetches the volumes that move to this node.
pub struct Receiver {
    context: Arc<Context>,
    running: HashMap<String, Running>,
    /// The volumes whose copy is complete. The node now waits for the controller.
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

    /// Returns whether the received copy of `volume` is in use: a task is writing it, or a task
    /// that was stopped has not exited yet.
    pub fn busy(&self, volume: &str) -> bool {
        // A finished task does not touch the copy any more, even when `sync` has not removed it
        // from `running` yet.
        self.running.get(volume).is_some_and(|running| !running.task.is_finished())
    }

    /// Starts the copies that this node is asked to make, stops the copies that nothing asks for
    /// any more, and runs the `Cancel` operations. `volumes` and `operations` are all the objects
    /// that the agent knows. The node copies a volume only after the controller has created an
    /// operation that asks this node for the copy.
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
                // Aborting the task drops it, and that kills its rsync.
                running.task.abort();
                stopped.push(name.clone());
            }
        }
        // Wait for the stopped tasks to exit. Nothing may touch the data of a copy while its task
        // can still write to it.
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
        // When the volume has a newer generation than the report, the move was cancelled or the
        // volume was resized after the report. The report does not count any more, and the node
        // goes over the copy again. When the volume has an older generation, the cache of the agent
        // is behind what the task read from the API server, and the report stays.
        self.copied.retain(|name, copy| {
            let newer = |asked: &Asked| asked.volume.metadata.generation > Some(copy.generation);
            same(name, &copy.source, &copy.uid, &copy.key) && !asked.get(name.as_str()).is_some_and(newer)
        });

        // Find which of the volumes that need a `Sync` already have a complete copy on this node.
        // This is read from the disk. A `Copy` does not seal its copy, so its copy is never
        // complete here.
        let idle = asked
            .iter()
            .filter(|(name, asked)| !self.running.contains_key(**name) && matches!(asked.work, Work::Sync { .. }));
        let places: Vec<(String, Arc<dyn backend::Backend>)> = idle
            .filter_map(|(name, asked)| {
                Some((name.to_string(), self.context.pools.get(&asked.volume.spec.pool)?.clone()))
            })
            .collect();
        // When the pool cannot check a copy, the copy counts as not complete and is made again.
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
        // The traffic counters of a volume are kept while the volume is on this node or is moving
        // to it.
        let here: HashSet<&str> = volumes
            .iter()
            .filter(|v| v.data_node() == node || v.destination() == Some(node.as_str()))
            .filter_map(|v| v.metadata.name.as_deref())
            .chain(asked.keys().copied())
            .collect();
        self.context.counters.retain_traffic(|volume| here.contains(volume));
    }

    /// Runs the `Cancel` operations of this node that are not `Completed`. For each one it removes
    /// what the chain copied to this node and reports `Completed`. When the copy cannot be removed,
    /// it reports `Failed`. The copy is not removed when it is the volume or is about to become the
    /// volume, or when another operation asks for it now. While a task still writes the copy, the
    /// `Cancel` is skipped until the next call.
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
                // This node holds the volume, so the copy was made for a change of StorageClass and
                // is next to the volume. The copy is removed. The data that is the volume, or is
                // about to become the volume, stays. The pool of that data is read from the API
                // server and not from the cache: after the hand over the copy is the volume, and
                // the cache may not show it yet.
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

/// Removes the received copy of `volume` from every pool of this node that has one.
fn discard_everywhere(pools: &backend::Pools, volume: &str) -> std::io::Result<()> {
    discard_elsewhere(pools, volume, None)
}

/// Removes the received copy of `volume` from every pool of this node that has one, except the pool
/// that `stays` names. `stays` is the pool where the copy is the volume or is about to become the
/// volume, and `status.moves` of the `LocalPathVolume` object. In that pool the copy is removed
/// only when the pool also has the volume and the passport of the volume is not older than
/// `status.moves`. This is a volume that was to get another filesystem in the same pool, and the
/// change was cancelled.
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

/// A volume that this node fetches.
struct Fetch {
    name: String,
    /// The node that holds the data.
    source: String,
    /// The UID of the volume that the copy is made of. Another volume may get the same name later.
    uid: Option<String>,
    /// The operation that asked for the copy.
    operation: String,
    /// The generation of the volume that the operation was created for.
    generation: i64,
    /// Whether the operation belongs to a migration. A migration moves a volume with any mobility.
    migration: bool,
    /// How many parts the operation asks to copy at the same time. `None` when it does not say.
    parallelism: Option<u32>,
    /// The spec that the volume will have. It is set only for a `Copy` of a volume that changes its
    /// StorageClass, and the copy is then made as this spec says. Every other copy is made as the
    /// current spec of the volume says.
    description: Option<api::LocalPathVolumeSpec>,
    work: Work,
    /// When the node started to work on the volume.
    started: Time,
}

/// How an attempt ended when it did not fail.
enum Outcome {
    /// This node does not have to fetch the volume any more.
    Unwanted,
    /// The move was cancelled or the volume was resized during the copy. The data that the node
    /// verified is not the current volume.
    Changed,
    /// The copy is complete and reported for this generation of the volume. The copy of a `Sync` is
    /// also sealed.
    Copied { generation: Option<i64>, received_bytes: Option<u64> },
}

/// Fetches the volume. After a failure it reports the failure, waits [`RETRY`] and tries again,
/// until the copy is complete or the task is stopped. Returns the generation of the volume that the
/// complete copy was reported for. Returns `None` when this node does not have to fetch the volume
/// any more.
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
                // A copy that does not fit in its destination is the only failure that a new
                // attempt cannot fix. The reason tells the controller about it.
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
    /// What is known about a copy that was made as blocks. See [`Proof`].
    proof: Proof,
    /// Why the copy failed, when the controller acts on the reason. See [`api::REASON_NO_ROOM`] and
    /// [`api::REASON_NO_FILES`].
    reason: Option<&'static str>,
}

/// What is known about a copy that was made as blocks.
#[derive(Clone, Debug, Default)]
struct Proof {
    /// The uuid of the snapshot of the volume that the copy is equal to.
    token: Option<String>,
    /// When the whole copy was compared with that snapshot.
    verified_at: Option<Time>,
}

/// Why an attempt to fetch a volume failed. The node writes it into the status of the operation.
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
    /// This node refuses to read its own volume for a copy. The text is the refusal that another
    /// node would get.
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
    /// A task that does disk I/O panicked, or the agent is stopping.
    #[error("{0}")]
    Task(String),
}

/// Why an attempt failed, and the generation of the volume that the attempt was made for.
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
        // The report goes to the `Sync` of the generation that this attempt copied. A report to the
        // `Sync` of another generation would describe a copy made for a move that no longer exists.
        Work::Sync { .. } => {
            let Some(generation) = generation else { return Ok(()) };
            api::LocalCSIAgentOperation::sync_name(&fetch.name, generation)
        }
        Work::Copy => fetch.operation.clone(),
    };
    let completed = (progress.state == api::TransferState::Copied).then(|| api::time(crate::unix_now()));
    // The patch has all the fields, also the empty ones: a merge patch keeps every field that it
    // does not mention.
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

/// Reads the volume from the API server. Returns it when it is still the volume that this node must
/// fetch, and `None` otherwise.
async fn still_wanted(context: &Context, fetch: &Fetch) -> Result<Option<api::LocalPathVolume>, kube::Error> {
    let volume = context.volumes.get_opt(&fetch.name).await?;
    let wanted = |volume: &api::LocalPathVolume| {
        let asked = match fetch.work {
            // A migration is cancelled like any other move: the volume gets another destination.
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

/// Makes one attempt to fetch the volume.
async fn attempt(context: &Context, fetch: &Fetch) -> Result<Outcome, Failure> {
    let unknown = |error: kube::Error| Failure { generation: None, error: Box::new(error.into()) };
    let Some(volume) = still_wanted(context, fetch).await.map_err(unknown)? else { return Ok(Outcome::Unwanted) };
    // The generation is read before the copy starts. When a pass finds the copy complete, the copy
    // is a copy of the volume at that generation, and not at any later one.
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

    // The copy is made as the spec of the volume says. For a volume that changes its StorageClass
    // and is copied on its own node, the copy is made as the spec that the volume will have says.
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
    // The pool of the volume decides how the data is transferred: as blocks or as a tree of files.
    let fetching = async {
        if in_place {
            // The volume and its copy are on this node. The agent asks no other agent and sends
            // nothing over the network.
            let data_pool = volume.data_pool().to_string();
            let no_way = || CopyError::NotTrees { node: here(), from: data_pool.clone(), to: pool_name.clone() };
            let from = context.pools.get(&data_pool).ok_or_else(no_way)?;
            let (thin_from, thin_to) = (from.blocks().is_some(), pool.blocks().is_some());
            let (was, will) = (filesystem_of(&volume.as_kept().spec), filesystem_of(target));
            if data_pool == *pool_name {
                // Inside one pool there is only one reason for a copy: the volume gets another
                // filesystem.
                if !(thin_from && was.is_some() && will.is_some() && was != will) {
                    return Err(no_way());
                }
            } else if thin_from && thin_to && was == will {
                // The blocks of a volume contain its filesystem. So the volume is copied as blocks
                // only when it keeps the same filesystem, or when it is a raw block device before
                // and after the change.
                report(context, fetch, generation, copying(received().await)).await?;
                blocks_of_a_change.store(will.is_some(), std::sync::atomic::Ordering::Relaxed);
                return local_blocks(context, fetch, &data_pool, pool, will).await;
            }
            // Every other case is copied as a tree of files. A raw block device has no tree of
            // files that the driver knows, so it cannot be copied this way.
            let (Some(was), Some(will)) = (was, will) else { return Err(no_way()) };
            let mode = target.mode().ok_or_else(|| CopyError::DirMode(target.dir_mode.clone()))?;
            let mut trees = Trees { read: None, written: None, volume: name.to_string() };
            let destination = if thin_to {
                // The pool is recorded before the call. If the call fails after it has made the
                // mount, the mount is still released.
                trees.written = Some(pool.clone());
                let (pool, name, size, filesystem) = (pool.clone(), name.to_string(), target.size_bytes, will.clone());
                let made = crate::blocking(move || pool.incoming_tree(&name, size, &filesystem, mode)).await;
                made.map_err(CopyError::Prepare)?.ok_or_else(no_way)?
            } else {
                prepare().await?
            };
            report(context, fetch, generation, copying(received().await)).await?;
            let at_rest = matches!(fetch.work, Work::Sync { .. });
            // A snapshot shows the volume as it was when the snapshot was made. So every pass of a
            // `Copy` reads a new snapshot.
            let passes = if matches!(fetch.work, Work::Copy) { WARM_PASSES } else { 1 };
            for _ in 0..passes {
                let source = {
                    // The same lock as when this node serves the volume to another node. Either a
                    // pod gets the volume first, and the check below sees the mount. Or the pod
                    // comes later, and is refused because the volume is moving.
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
            // The written data is safely on disk only after its filesystem is unmounted, and the
            // copy is complete only then. If something unmounted the filesystem during the pass,
            // the root is a plain directory of the agent and the copy is empty. So check that the
            // filesystem is still mounted.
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
                // A progress report is optional: a failed report does not fail the copy.
                let _ = report(context, fetch, generation, copying(received().await)).await;
            }
        }
    };

    if fetch.work == Work::Copy {
        // The copy is not sealed: it is the start of a copy, not a complete copy of the volume.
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
    // Check the generation before the report. A report for an old generation would be ignored, and
    // the controller would learn that the copy must be gone over again only at the next pass of the
    // agent.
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

/// Fetches the volume with rsync into the directory `destination`. `parts` is the number of parts
/// to ask the source node for, or `None` when the source node does not plan parts.
async fn fetch_files(
    context: &Context,
    fetch: &Fetch,
    destination: PathBuf,
    from: &transfer::Source,
    parts: Option<u32>,
) -> Result<(), CopyError> {
    // One part is the same as a copy without parts. A source node that does not plan parts is also
    // asked for one part.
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
            // A tree in use is copied in parts only when the pass that follows compares the
            // contents of the files. The last pass of a migration does: the controller creates
            // every such `Sync` with `Checksum`. Nothing else creates a `Copy` today. If something
            // did, its `Copy` would get one part.
            let parts = if fetch.migration { parts } else { 1 };
            transfer::warm_in_parts(&request, from, &purpose, WARM_PASSES, parts).await
        }
    };
    fetched.map_err(|e| CopyError::Pull { node: fetch.source.clone(), source: e })
}

/// Fetches the volume as blocks into its copy in `pool`.
///
/// A `Sync` makes one pass. The source node makes a snapshot of the volume, which nothing has
/// mounted. A `Copy` makes [`WARM_PASSES`] passes, each from a new snapshot of the volume in use.
/// Then it compares the whole copy with the last snapshot. Without the comparison, nobody would
/// notice a block that the pool of the source node did not report as changed.
///
/// When the volume has `filesystem`, this node mounts the copy once, as soon as the copy is equal
/// to a snapshot. If the kernel of this node refuses the filesystem, the copy fails while the
/// volume is still on the source node. The mount is also tried before every pass. When an earlier
/// attempt left a copy that is equal to a snapshot, the refusal is found without one more snapshot
/// on the source node.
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

/// Like [`fetch_blocks`], for a volume that is copied on its own node from the pool `data_pool`
/// into `pool`. It makes the same passes, the same trial mount and the same comparison. One agent
/// is both the source and the receiver.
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

/// Prepares what this node would serve to another node for the request `asked`: a snapshot of the
/// volume in `data_pool` and the changes to send. For a pass over a volume at rest, the lock of the
/// volume is held until the snapshot is made, and pods wait for that long.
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

/// Sends `outgoing` through a pipe and returns what `take` makes of the stream. See [`piped`].
async fn through_a_pipe<T: Send + 'static>(
    outgoing: transfer::Outgoing,
    asked: blocks::Asked,
    take: impl FnOnce(&mut dyn std::io::Read) -> std::io::Result<T> + Send + 'static,
) -> std::io::Result<T> {
    let transfer::Outgoing { pass, after } = outgoing;
    let blocks::Pass { device, changes, .. } = pass;
    piped(move || blocks::open(&device, false), changes, asked, after, take).await
}

/// Sends the ranges `changes` of the device that `source` opens as a stream of blocks, and returns
/// what `take` makes of the stream. The sender and `take` run on two blocking threads with a pipe
/// between them.
///
/// When the sender fails, this function returns the error of the sender and not the error of
/// `take`: `take` only saw a stream that ended too early. `after` runs when nothing reads the
/// device any more. It runs however the stream ended, also when the caller no longer waits for the
/// result.
async fn piped<T: Send + 'static>(
    source: impl FnOnce() -> std::io::Result<std::fs::File> + Send + 'static,
    changes: Vec<blocks::Change>,
    asked: blocks::Asked,
    after: Box<dyn FnOnce() + Send>,
    take: impl FnOnce(&mut dyn std::io::Read) -> std::io::Result<T> + Send + 'static,
) -> std::io::Result<T> {
    /// The reading end of the pipe. It ends the stream with an error once nobody waits for the
    /// pass. A copy that is cancelled is dropped, and its threads must not write the rest of the
    /// stream to the copy.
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
    // The thread that reads the device also runs `after`. A blocking thread runs to its end even
    // when the pass is dropped, so `after` always runs.
    let sending = crate::blocking(move || {
        let sent = source().and_then(|source| blocks::send(&source, &changes, &asked, &mut writer));
        // Close the pipe here, whatever was sent, so that the other side does not wait for more
        // data.
        drop(writer);
        after();
        sent
    });
    let mut reader = Wanted(reader, unwanted);
    let taking = crate::blocking(move || take(&mut reader));
    match tokio::join!(sending, taking) {
        // `BrokenPipe` on the sending side only means that the other side closed the pipe. The
        // error of the other side says why.
        (Err(sent), _) if sent.kind() != std::io::ErrorKind::BrokenPipe => Err(sent),
        (_, taken) => taken,
    }
}

/// Like [`block_pass`], with both ends on this node.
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

/// Like [`compare_blocks`], with both ends on this node.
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

/// Returns a name for one pass that no other pass of this node has. A pass that was stopped must
/// not confirm the copy after the next pass has opened it, and the name tells the two apart. The
/// name is the time when this agent process made its first pass, and a counter. A pass does not
/// outlive its agent process, and the next process starts its counter from zero, so the time keeps
/// the names different.
fn pass_name() -> String {
    static STARTED: OnceLock<u64> = OnceLock::new();
    static PASSES: AtomicU64 = AtomicU64::new(0);
    let started = STARTED.get_or_init(crate::unix_now);
    format!("{started}.{}", PASSES.fetch_add(1, Ordering::Relaxed))
}

/// Returns the filesystem that the driver made on a volume of a thin pool. Returns `None` for a
/// volume that a pod gets as a raw block device: the driver does not know what the pod wrote there.
fn filesystem_of(spec: &api::LocalPathVolumeSpec) -> Option<String> {
    let made = spec.volume_mode == api::VolumeMode::Filesystem;
    made.then(|| spec.fs_type.clone().unwrap_or_else(|| backend::thin_lvm::DEFAULT_FILESYSTEM.to_string()))
}

/// Runs `work` with the pool of the copy as [`blocks::Volumes`], on a blocking thread. Fails when
/// the pool keeps no volume as a block device.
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

/// Returns what a pass does with its stream: it writes the stream to `device`, the device of the
/// copy. The stream runs it on its own thread.
///
/// It takes the open device and not the path of the device, for two reasons. A thread can outlive a
/// pass that was stopped and run later: it then still has the device that its own pass opened. And
/// while the device is open, the copy cannot be removed and made anew under that thread, because
/// LVM refuses to remove it.
fn writer(
    device: std::fs::File,
    size_bytes: u64,
) -> impl FnOnce(&mut dyn std::io::Read) -> std::io::Result<blocks::Received> + Send + 'static {
    move |stream| {
        let mut stream = stream;
        blocks::receive(&mut stream, &device, size_bytes, None)
    }
}

/// Returns how many parts of a volume are transferred at the same time. It is the number that the
/// operation asks for (`asked`), limited to the range from 1 to [`transfer::MOST_PARTS`]. When the
/// operation does not say, it is the number that the agent is `configured` with.
fn wanted_parts(asked: Option<u32>, configured: u32) -> u32 {
    asked.map_or(configured, |parts| parts.clamp(1, transfer::MOST_PARTS))
}

/// Returns in how many parts to ask a node for a pass when `wanted` parts are wanted.
/// `capabilities` are the capabilities that the agent of that node declares. Returns `None` for an
/// agent that does not declare [`api::CAPABILITY_PARTS`]: such a node is asked for one stream, as
/// before.
fn parts_of(capabilities: &[String], wanted: u32) -> Option<u32> {
    capabilities.iter().any(|capability| capability == api::CAPABILITY_PARTS).then_some(wanted)
}

/// How a pass that the source node has started arrives.
enum Coming {
    /// One stream with the whole pass.
    Whole(transfer::Stream),
    /// A plan. The receiving node fetches the pass in parts.
    Parts(transfer::Pass),
}

impl Coming {
    /// Asks the source node for a pass. With `parts`, it asks for a plan with that many parts. With
    /// `None`, which is for a source node that makes no plans, it asks for one stream.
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

/// Fetches all the parts of `pass` at the same time and returns the sum of what they did. `work`
/// makes the function that handles the stream of one part. When one part fails, the other parts are
/// stopped. Even when every part succeeded, the pass fails unless the chunks of the parts cover the
/// whole volume of `size_bytes` bytes.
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

/// Makes one pass: brings the copy of the volume up to a new snapshot of the volume. Returns the
/// uuid of that snapshot and what the stream did to the copy. While the stream is applied, the copy
/// is equal to no snapshot. So after a failed pass the next pass starts from an empty copy.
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
    // The source node sends what a copy that is equal to `base` does not have. When it names no
    // `base`, it does not have the snapshot that this copy is equal to. It then sends the whole
    // volume, and the copy is emptied first.
    if described.base.is_some() && described.base != have {
        return Err(CopyError::OtherBase { node: fetch.source.clone(), sent: described.base, have });
    }
    let (whole, size_bytes) = (described.base.is_none(), described.size_bytes);
    let pass = pass_name();
    // From here the copy is equal to no snapshot, until the pass is complete and confirmed.
    let device = of_copy(pool, {
        let name = name.clone();
        let pass = pass.clone();
        move |volumes| volumes.open(&name, size_bytes, whole, &pass)
    })
    .await?;
    // The device is opened here, before any thread of the pass starts. See `writer`.
    let device = crate::blocking(move || blocks::open(&device, true)).await.map_err(CopyError::Copy)?;
    let received = match coming {
        Coming::Whole(stream) => stream.read(writer(device, size_bytes)).await.map_err(pulled)?,
        Coming::Parts(planned) => {
            tracing::info!(volume = %name, parts = planned.parts, "the pass over the blocks of the volume comes in parts");
            // All the threads of all the parts use this one file descriptor.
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

/// Compares the whole copy with the snapshot that it is equal to. Returns the number of bytes
/// compared. A copy that differs is removed, and the next attempt starts from an empty copy.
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

/// Compares `copy` with the snapshot of `planned`, in parts. The parts compare the volume from its
/// first byte to its last. A copy can be larger than its volume. The bytes of the copy after the
/// end of the volume must be zeros, and this function checks them itself.
async fn compare_parts(planned: &transfer::Pass, copy: blocks::Copy) -> Result<blocks::Received, transfer::PullError> {
    let size_bytes = planned.described.size_bytes;
    let blocks::Copy { device, size_bytes: copy_bytes, mapped } = copy;
    let device = crate::blocking(move || blocks::open(&device, false)).await.map_err(transfer::PullError::Blocks)?;
    let (device, mapped) = (Arc::new(device), Arc::new(mapped));
    let part = || {
        let (device, mapped) = (device.clone(), mapped.clone());
        move |stream: &mut dyn std::io::Read| {
            let mut stream = stream;
            // A copy that is smaller than its volume fails at the first chunk that it does not
            // have.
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

    /// Returns a volume whose data is on node `a` and that moves to node `target`.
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

    /// Returns `volume` at generation 3.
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
        // A pod returned to node a, so the volume stays attached there.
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

        // A floating volume that moves here gets a `Sync`. The `Sync` continues from the copy that
        // the `Copy` made.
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
        // One part is also a plan: the code path is the same for any number of parts.
        assert_eq!(parts_of(&says(&["parts"]), 1), Some(1));
        assert_eq!(parts_of(&says(&["operations"]), 4), None);
        assert_eq!(parts_of(&[], 4), None);
    }

    /// What one part of a pass does with its stream.
    type Part =
        Box<dyn FnOnce(&mut dyn std::io::Read) -> std::io::Result<(blocks::Received, Vec<blocks::Range>)> + Send>;

    /// Returns a function that makes [`Part`]s. Each part writes its stream to `device`, a volume
    /// of `size_bytes` bytes.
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
        // The copy is larger than the volume, as a copy in a pool with larger blocks is.
        std::fs::write(&copy, vec![0u8; size as usize + 4096]).unwrap();
        let (source, _) = served::serve_file(&volume, size).await;
        let device = Arc::new(blocks::open(&copy, true).unwrap());

        let pass = transfer::plan_blocks(&served::asking(false), 4, &source).await.unwrap();
        let received = take_parts(&pass, size, part_into(&device, size)).await.unwrap();
        assert_eq!(received.written_bytes, size);
        assert!(std::fs::read(&copy).unwrap()[..size as usize] == std::fs::read(&volume).unwrap());
        drop(pass);

        // The same parts, but the volume is declared larger than what the parts brought.
        let pass = transfer::plan_blocks(&served::asking(false), 4, &source).await.unwrap();
        let short = take_parts(&pass, size + 4096, part_into(&device, size)).await.unwrap_err();
        let transfer::PullError::Blocks(short) = short else { panic!("{short}") };
        assert!(short.to_string().contains("did not bring the whole of the volume"), "{short}");
        // The error kind is not the one that means that the copy differs: nothing is known about
        // the bytes that did not arrive.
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
                // The copy is a file, so all of it counts as mapped.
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
        // A controller that is newer than this agent may have written the operation, so a number
        // out of range is limited.
        assert_eq!(wanted_parts(Some(0), 8), 1);
        assert_eq!(wanted_parts(Some(1000), 8), 64);
    }

    /// Returns a file of `size` bytes that stands for a device. Every byte is `fill`.
    fn plain_device(test: &str, size: usize, fill: u8) -> PathBuf {
        let path = std::env::temp_dir().join(format!("local-path-csi-piped-{}-{test}", std::process::id()));
        std::fs::write(&path, vec![fill; size]).unwrap();
        path
    }

    fn opened(path: &std::path::Path, write: bool) -> std::io::Result<std::fs::File> {
        std::fs::OpenOptions::new().read(true).write(write).open(path)
    }

    /// Returns a flag and the `after` function of a pass. `after` sets the flag when it runs.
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

        // When the copy holds something else, the comparison fails with an error that says so, and
        // `after` still runs.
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

        // The device of the snapshot cannot be read. The receiving side only saw a stream that
        // ended too early. The returned error must be the error of the sender.
        let copy = plain_device("unread-copy", SIZE, 0);
        let (done, after) = flag();
        let device = opened(&copy, true).unwrap();
        let gone = || Err(std::io::Error::new(std::io::ErrorKind::NotFound, "no snapshot"));
        let failed = piped(gone, changes.clone(), Default::default(), after, writer(device, SIZE as u64)).await;
        let failed = failed.expect_err("nothing was sent");
        assert_eq!((failed.kind(), failed.to_string().as_str()), (std::io::ErrorKind::NotFound, "no snapshot"));
        assert!(done.load(Ordering::SeqCst), "what comes after is done all the same");

        // The copy cannot be written. The sender only saw a closed pipe. The returned error must be
        // the error of the receiving side.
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
        // A receiver that sleeps before every read.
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
        // This is far less time than the whole stream would take at that pace.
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
