//! The agent of a storage node: makes the directories of the pools match the LocalPathVolumes whose
//! data belongs on this node, and reports the pools in the LocalPathNode of the node.
//!
//! Data is never dropped on a doubt. A volume directory without a LocalPathVolume is brought back
//! as a volume, and a volume whose directory vanished is marked lost instead of getting a new one.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::{StreamExt, TryStreamExt};
use k8s_openapi::api::core::v1::Node;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::OwnerReference;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{Condition, Time};
use kube::ResourceExt;
use kube::api::{Api, ListParams, Patch, PatchParams, PostParams};
use kube::runtime::{WatchStreamExt, reflector, watcher};
use serde_json::json;
use tokio::sync::Notify;

use crate::{api, backend, config, events, metrics, moving, pool, quota, tls, volumes};

/// How often pools are re-examined and usage is refreshed when nothing changes.
const RESYNC: Duration = Duration::from_secs(30);

/// How often the node is reported when nothing changes: the report is also the sign of life the
/// controller goes by.
const REPORT: Duration = Duration::from_secs(30);

/// What the agent does about one volume.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    /// Create the directory if needed and apply limits.
    Ensure { limits: quota::Limits, mode: u32 },
    /// Remove the directory and release the volume.
    Remove,
    /// Move the directory to the trash for this many seconds and release the volume.
    Trash { grace_seconds: u64 },
    /// The directory of a volume that was ready is gone: an empty one must not take its place.
    MarkLost,
    /// Nothing can be done now; the reason goes into the status.
    Wait(String),
}

/// Decides what to do about `volume`, whose data belongs on this node. `pool` is the pool of
/// the volume with its state, `exists` tells whether the volume directory is there.
pub fn plan(volume: &api::LocalPathVolume, pool: Option<&api::PoolStatus>, exists: bool) -> Action {
    let Some(pool) = pool else {
        return Action::Wait(format!("this node has no pool {}", volume.spec.pool));
    };
    if pool.state != api::PoolState::Ready {
        // A path that failed its checks is never written to, not even to delete.
        return Action::Wait(format!("pool {} at {} is {:?}", pool.name, pool.path, pool.state));
    }
    if volume.metadata.deletion_timestamp.is_some() {
        return match volume.spec.delete_grace_seconds {
            0 => Action::Remove,
            grace_seconds => Action::Trash { grace_seconds },
        };
    }
    // A volume that has moved between nodes has data somewhere, whatever its phase says.
    let had_data = matches!(volume.phase(), Some(api::Phase::Ready | api::Phase::Orphaned | api::Phase::Lost))
        || volume.moves() > 0;
    if !exists && had_data {
        return Action::MarkLost;
    }
    let Some(mode) = volume.spec.mode() else {
        return Action::Wait(format!("dirMode {:?} is not an octal mode", volume.spec.dir_mode));
    };
    let limits = quota::Limits { bytes: volume.spec.size_bytes, inodes: volume.spec.inode_limit() };
    Action::Ensure { limits, mode }
}

/// Whether `fresh`, just read from the API server, is the volume the agent has in its cache.
///
/// The cache may be behind: a volume it shows as marked for deletion may have been released
/// already (its node was taken for gone), or replaced by a new volume of the same name. Acting
/// on such a view would remove data that is to be kept.
pub fn still_the_same(cached: &api::LocalPathVolume, fresh: Option<&api::LocalPathVolume>) -> bool {
    fresh.is_some_and(|fresh| fresh.metadata.uid.is_some() && fresh.metadata.uid == cached.metadata.uid)
}

/// Bytes the volumes may still write within their sizes. Usage that is not known (a volume not
/// measured yet) counts as none.
pub fn unclaimed_bytes<'a>(volumes: impl IntoIterator<Item = &'a api::LocalPathVolume>) -> u64 {
    volumes
        .into_iter()
        .map(|v| v.spec.size_bytes.saturating_sub(v.status.as_ref().and_then(|s| s.used_bytes).unwrap_or(0)))
        .sum()
}

/// Bytes the trash of `pool` has to leave free for the volumes of the pool: what they may still
/// write. A pool without quota accounts nothing, neither what a volume has written nor what an
/// entry of the trash holds: every volume would count as empty, and with less free space than
/// the sizes add up to the whole trash would go, entry after entry, each freeing nothing that
/// is known. Nothing there says that the trash is in the way: it is kept until it expires.
pub fn room_owed<'a>(pool: &config::Pool, volumes: impl IntoIterator<Item = &'a api::LocalPathVolume>) -> u64 {
    if pool.quota { unclaimed_bytes(volumes) } else { 0 }
}

/// Bytes the trash of a pool has to leave free: `owed`, what its volumes may still write, and
/// for a pool that says how full it is (see [`backend::Fill`]) what keeps it from being short of
/// data by `limits`. With the metadata short the whole trash goes: nothing says what an entry
/// holds of it.
pub fn room_kept_by(limits: &config::FillLimits, fill: Option<&backend::Fill>, capacity_bytes: u64, owed: u64) -> u64 {
    let Some(fill) = fill else { return owed };
    if fill.short_by(limits) == Some(backend::Lack::Metadata) {
        return u64::MAX;
    }
    let reserve = (100.0 - limits.short_of_data) / 100.0;
    owed.max((capacity_bytes as f64 * reserve).ceil() as u64)
}

/// [`room_kept_by`] the limits of a pool that is told none.
pub fn room_kept(fill: Option<&backend::Fill>, capacity_bytes: u64, owed: u64) -> u64 {
    room_kept_by(&config::FillLimits::default(), fill, capacity_bytes, owed)
}

/// Whether the snapshots of a volume stay in its pool: while a copy is made of them (see
/// [`copied_from`]), unless the pool is full and the volume in use. A snapshot of such a volume
/// takes a block of the pool for every block the volume writes over; one of a volume that
/// nothing has mounted takes no more than it has.
pub fn snapshots_stay(copied: bool, pool_is_full: bool, in_use: bool) -> bool {
    copied && !(pool_is_full && in_use)
}

/// Whether a `Copy` keeps a copy of `volume` on `node`: one of the volume as it is now, not
/// called off, and either not complete or completed less than its `retainForSeconds` ago.
pub fn kept_copy(
    volume: &api::LocalPathVolume,
    node: &str,
    operations: &[Arc<api::LocalCSIAgentOperation>],
    unix_now: u64,
) -> bool {
    let all = || operations.iter().map(AsRef::as_ref);
    all().any(|operation| {
        operation.spec.node == node
            && operation.copies(volume)
            && operation.retained(unix_now)
            && !operation.cancelled(all())
    })
}

/// How what a pool has as a volume stands to the record of the volume, by the moves each has
/// seen: a volume is handed over with one move more, and what it was is left with one less.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    /// The data is of before the last hand over: it is put away, and a complete copy that lies
    /// next to it in its pool is the volume.
    Older,
    /// The data is the volume: a copy next to it in its pool is of a change that was called
    /// back, and goes.
    NotOlder,
    /// The passport cannot be read: nothing is put away, and nothing is removed.
    Unknown,
}

/// See [`Standing`]: `passport` is the one of the data, `moves` the ones of the record.
pub fn age(passport: Option<&api::Passport>, moves: u64) -> Standing {
    match passport {
        Some(passport) if passport.moves < moves => Standing::Older,
        Some(_) => Standing::NotOlder,
        None => Standing::Unknown,
    }
}

/// Whether a `Copy` keeps a copy of `volume` in `pool` of `node` for a volume that is to change
/// its StorageClass: the copy is made in the pool the volume is to be in, not in the one it has.
pub fn copied_into(
    volume: &api::LocalPathVolume,
    node: &str,
    pool: &str,
    operations: &[Arc<api::LocalCSIAgentOperation>],
    unix_now: u64,
) -> bool {
    let all = || operations.iter().map(AsRef::as_ref);
    all().any(|operation| {
        operation.spec.node == node
            && operation.description().is_some_and(|becomes| becomes.pool == pool)
            && operation.copies(volume)
            && operation.retained(unix_now)
            && !operation.cancelled(all())
    })
}

/// Whether a copy of `volume` on another node is still made of what this node, `node`, has of
/// it: `operations`, the ones of the volume, have a `Sync` that takes the volume from here and
/// is not done, or a `Copy` from here whose chain is neither closed nor called off, and whose
/// copy is kept or about to be completed by the `Sync` the volume is sent away for. The
/// snapshots a pool keeps for such copies are of use for that long.
pub fn copied_from(
    volume: Option<&api::LocalPathVolume>,
    node: &str,
    operations: &[api::LocalCSIAgentOperation],
    unix_now: u64,
) -> bool {
    let Some(volume) = volume.filter(|volume| volume.data_node() == node) else { return false };
    let name = volume.metadata.name.as_deref();
    operations.iter().any(|operation| match operation.spec.kind {
        api::OperationType::Sync => operation.syncs(volume) && operation.state() != Some(api::TransferState::Copied),
        api::OperationType::Copy => {
            Some(operation.spec.volume.as_str()) == name
                && operation.source_node() == Some(node)
                && !operation.cancelled(operations)
                && operation.chain_open(operations)
                && (operation.retained(unix_now) || volume.destination() == Some(operation.spec.node.as_str()))
        }
        api::OperationType::Cancel | api::OperationType::Unknown => false,
    })
}

/// The phase of a volume whose directory is in place with its limits, and what is said with
/// it. A volume an agent brought back from a directory is `Orphaned` for as long as it carries
/// the mark of that: until an administrator has approved it.
pub fn standing(volume: &api::LocalPathVolume) -> (api::Phase, Option<String>) {
    if !volume.brought_back() {
        return (api::Phase::Ready, None);
    }
    let was = match &volume.spec.claim {
        Some(claim) => format!("its directory says it was the volume of claim {}/{}", claim.namespace, claim.name),
        None => "its directory names no claim".to_string(),
    };
    let message = format!(
        "the volume was brought back from its directory, and {was}: it is given to no pod, and has no PersistentVolume made for it, until an administrator approves it by annotating the volume {}=true",
        crate::restore_approval()
    );
    (api::Phase::Orphaned, Some(message))
}

/// The condition `Ready` an agent writes with the phase of a volume: the same in the form the
/// tools of Kubernetes read, with the reason as a word and with the generation of the volume it
/// is about.
///
/// `waiting` says that the agent could do nothing about the volume this time, and `message` why.
/// The phase is then the one the volume had: of a volume that was ready the agent cannot say
/// whether it still is, and the condition is `Unknown`.
pub fn readiness(
    volume: &api::LocalPathVolume,
    pool: Option<&api::PoolStatus>,
    phase: api::Phase,
    waiting: bool,
    message: Option<&str>,
    now: Time,
) -> Condition {
    let reason = match (waiting, phase) {
        (false, api::Phase::Ready) => api::REASON_PROVISIONED,
        (false, api::Phase::Orphaned) => api::REASON_AWAITING_APPROVAL,
        (false, api::Phase::Lost) => api::REASON_DIRECTORY_LOST,
        // The agent waits: a volume is `Pending` in no other case.
        _ if pool.is_none_or(|pool| pool.state != api::PoolState::Ready) => api::REASON_POOL_NOT_READY,
        _ if volume.spec.mode().is_none() => api::REASON_INVALID_DIR_MODE,
        _ => api::REASON_COPY_INCOMPLETE,
    };
    let status = match (waiting, phase) {
        (false, api::Phase::Ready) => "True",
        (true, api::Phase::Ready | api::Phase::Orphaned | api::Phase::Lost) => "Unknown",
        _ => "False",
    };
    // The time of the last change of the status, not of the last report.
    let since = volume.condition(api::READY).filter(|before| before.status == status);
    Condition {
        type_: api::READY.to_string(),
        status: status.to_string(),
        reason: reason.to_string(),
        message: message.unwrap_or_default().to_string(),
        observed_generation: volume.metadata.generation,
        last_transition_time: since.map(|before| before.last_transition_time.clone()).unwrap_or(now),
    }
}

/// What of a volume the agents act on: where it has to be and where it is, and whether it is
/// being deleted. What an agent reports of its own volumes - the phase, the applied size, the
/// usage - is not among it, and neither is a copy: that is reported in its operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Concern {
    uid: Option<String>,
    /// Changes with every change of the spec.
    generation: Option<i64>,
    deleting: bool,
    /// Brought back from a directory and not approved yet: the phase says so.
    orphaned: bool,
    node: Option<String>,
    moves: u64,
}

impl Concern {
    pub fn of(volume: &api::LocalPathVolume) -> Self {
        let status = volume.status.as_ref();
        Self {
            uid: volume.metadata.uid.clone(),
            generation: volume.metadata.generation,
            deleting: volume.metadata.deletion_timestamp.is_some(),
            orphaned: volume.brought_back(),
            node: status.and_then(|s| s.node.clone()),
            moves: volume.moves(),
        }
    }
}

/// Whether a change of a LocalPathVolume is one the agent has something to do about. `seen` is what
/// it knew of the volumes before.
///
/// Every agent watches every volume, and an agent reports the usage of the volumes of its node:
/// were each report a reason for a pass, a pod that writes would keep the agents of all nodes
/// reading their disks, and its own agent reporting again what the pass before had changed.
pub fn worth_a_pass(seen: &mut HashMap<String, Concern>, event: &watcher::Event<api::LocalPathVolume>) -> bool {
    match event {
        watcher::Event::Apply(volume) | watcher::Event::InitApply(volume) => {
            let concern = Concern::of(volume);
            seen.insert(volume.name_any(), concern.clone()) != Some(concern)
        }
        watcher::Event::Delete(volume) => {
            seen.remove(&volume.name_any());
            true
        }
        // The volumes are listed anew: what is not listed again is gone.
        watcher::Event::Init => {
            seen.clear();
            false
        }
        watcher::Event::InitDone => true,
    }
}

/// Examines a pool of the configuration on this node.
pub fn pool_status(pool: &config::Pool, mountinfo: &str) -> api::PoolStatus {
    let mut status = api::PoolStatus {
        name: pool.name.clone(),
        path: pool.path.display().to_string(),
        state: api::PoolState::Missing,
        quota: pool.quota,
        fs_type: None,
        capacity_bytes: 0,
        allocatable_bytes: 0,
        available_bytes: 0,
        backend: api::PoolBackend::Directory,
        message: None,
    };
    if !pool.path.is_dir() {
        return status;
    }
    status.state = match pool::check(mountinfo, &pool.path, pool.requirements()) {
        Ok(mount) => {
            status.fs_type = mount.map(|m| m.fs_type);
            api::PoolState::Ready
        }
        Err(pool::Unusable::NotMountpoint) => api::PoolState::NotMountpoint,
        Err(pool::Unusable::NoQuota) => api::PoolState::NoQuota,
    };
    if let Ok(stats) = pool::stats(&pool.path) {
        status.capacity_bytes = stats.total_bytes;
        status.available_bytes = stats.available_bytes;
        // A pool that failed its checks holds no volumes: there is nothing to allocate in it.
        if status.state == api::PoolState::Ready {
            status.allocatable_bytes = (stats.total_bytes as f64 * pool.overcommit) as u64;
        }
    }
    status
}

/// Why the agent could not do its part for a volume, or report.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Api(#[from] kube::Error),
    #[error(transparent)]
    Disk(#[from] std::io::Error),
    /// A task that works on the disk has panicked.
    #[error(transparent)]
    Task(#[from] tokio::task::JoinError),
    #[error("volume without a name")]
    Unnamed,
    #[error("volume {volume}: its pool {pool} is not on this node")]
    NoPool { volume: String, pool: String },
    #[error("the cluster has no Node {0}: its LocalPathNode is not created")]
    NoNode(String),
}

/// The event that tells the state of a pool: what is wrong and what to do about it.
pub fn pool_event(pool: &api::PoolStatus) -> events::Notice {
    let (name, path) = (&pool.name, &pool.path);
    let not_ready = |note: String| events::Notice::warning("PoolNotReady", note);
    match pool.state {
        // Ready, and nothing may be allocated in it: it holds its volumes and takes no more.
        api::PoolState::Ready if pool.allocatable_bytes == 0 => {
            let why = pool.message.as_deref().unwrap_or("it takes no more volumes");
            events::Notice::warning("PoolFull", format!("pool {name}: {why}"))
        }
        api::PoolState::Ready => events::Notice::normal("PoolReady", format!("pool {name} at {path} holds volumes")),
        api::PoolState::Missing => not_ready(format!("pool {name}: {path} does not exist on the node")),
        api::PoolState::NotMountpoint => not_ready(format!(
            "pool {name}: {path} is not the root of a mounted filesystem; mount the disk of the pool there, or set requireMountpoint: false to use a plain directory"
        )),
        api::PoolState::NoQuota => not_ready(format!(
            "pool {name}: the filesystem at {path} is mounted without project quota; unmount it and mount it with the prjquota option, or set quota: false to give up limits"
        )),
        api::PoolState::Unusable => {
            not_ready(format!("pool {name}: {}", pool.message.as_deref().unwrap_or("it cannot hold volumes")))
        }
        api::PoolState::Unknown => not_ready(format!("pool {name} at {path} is in a state this agent does not know")),
    }
}

/// Whether what a volume occupies tells how full it is. Not for a block device: what the pool
/// has mapped for it is what its workload ever wrote, and writes within its size do not fail.
pub fn fills(passport: Option<&api::Passport>) -> bool {
    passport.is_none_or(|passport| passport.spec.volume_mode != api::VolumeMode::Block)
}

/// What is on the disks of the node, for the metrics page: pools, volume directories, trash.
pub fn samples(
    config: &config::Config,
) -> (Vec<api::PoolStatus>, Vec<metrics::VolumeSample>, Vec<metrics::TrashSample>) {
    let backends = backend::Pools::new(config);
    let statuses = pools(&backends);
    let (mut volume_samples, mut trash_samples) = (Vec::new(), Vec::new());
    for status in statuses.iter().filter(|p| p.state == api::PoolState::Ready) {
        let Some(backend) = backends.get(&status.name) else { continue };
        let pool = backend.pool();
        for volume in backend.list().unwrap_or_default() {
            let passport = backend.passport(&volume).ok().and_then(|json| api::Passport::parse(&json));
            volume_samples.push(metrics::VolumeSample {
                pool: pool.name.clone(),
                claim: passport
                    .as_ref()
                    .and_then(|p| p.spec.claim.as_ref())
                    .map(|c| (c.namespace.clone(), c.name.clone())),
                size_bytes: passport.as_ref().map(|p| p.spec.size_bytes).unwrap_or(0),
                inode_limit: passport.as_ref().map(|p| p.spec.inode_limit()).unwrap_or(0),
                usage: backend.usage(&volume).ok().flatten().filter(|_| fills(passport.as_ref())),
                volume,
            });
        }
        let trashed = backend.trashed().unwrap_or_default();
        trash_samples.push(metrics::TrashSample {
            pool: pool.name.clone(),
            volumes: trashed.len() as u64,
            bytes: pool.quota.then(|| trashed.iter().filter_map(|(_, bytes)| *bytes).sum()),
        });
    }
    (statuses, volume_samples, trash_samples)
}

/// How full the pools of the node are that say it, and how many of their volumes have
/// snapshots, for the metrics page.
pub fn fill_samples(config: &config::Config) -> Vec<metrics::FillSample> {
    let backends = backend::Pools::new(config);
    let sample = |backend: &Arc<dyn backend::Backend>| {
        let fill = backend.fill().ok().flatten()?;
        let snapshotted = backend.blocks().and_then(|volumes| volumes.snapshotted().ok());
        Some(metrics::FillSample {
            pool: backend.pool().name.clone(),
            metadata_bytes: fill.metadata_bytes,
            metadata_available_bytes: fill.metadata_available_bytes(),
            snapshotted_volumes: snapshotted.map(|volumes| volumes.len() as u64),
        })
    };
    backends.iter().filter_map(sample).collect()
}

fn pools(backends: &backend::Pools) -> Vec<api::PoolStatus> {
    let mountinfo = std::fs::read_to_string("/proc/self/mountinfo").unwrap_or_default();
    backends.iter().map(|backend| backend.examine(&mountinfo)).collect()
}

/// [`pools`], read off the threads of the runtime: a pool on a disk that hangs must not stop
/// the report of the node, the server of the kubelet and the copies under way.
async fn examine_pools(backends: &backend::Pools) -> Vec<api::PoolStatus> {
    let backends = backends.clone();
    crate::blocking(move || pools(&backends)).await
}

/// What `work` does with the pool of `backend`, done off the threads of the runtime.
async fn on_disk<T: Send + 'static>(
    backend: &Arc<dyn backend::Backend>,
    work: impl FnOnce(&dyn backend::Backend) -> T + Send + 'static,
) -> T {
    let backend = backend.clone();
    crate::blocking(move || work(backend.as_ref())).await
}

/// Keeps the LocalPathNode of the node up to date, until the process is stopped. A change of a pool
/// is reported at once, free space and the time of the report every `REPORT`.
async fn report_node(
    node: String,
    backends: backend::Pools,
    nodes: Api<api::LocalPathNode>,
    cluster_nodes: Api<Node>,
    events: Arc<events::Events>,
    counters: Arc<metrics::AgentCounters>,
    transport: Arc<Transport>,
) {
    let mut reported: Option<(Vec<api::PoolStatus>, Instant)> = None;
    loop {
        let pools = examine_pools(&backends).await;
        let changed = reported.as_ref().is_none_or(|(last, _)| !same_but_free_space(last, &pools));
        if changed || reported.as_ref().is_some_and(|(_, at)| at.elapsed() >= REPORT) {
            let status = api::LocalPathNodeStatus {
                pools: pools.clone(),
                reported_at: Some(api::time(crate::unix_now())),
                transfer_address: transport.address.clone(),
                // Without an address nobody connects: the certificate would only mislead.
                transfer_certificate: transport
                    .address
                    .as_ref()
                    .map(|_| transport.identity.certificate_pem().to_string()),
                capabilities: vec![
                    api::CAPABILITY_OPERATIONS.to_string(),
                    api::CAPABILITY_PARTS.to_string(),
                    api::CAPABILITY_CLASSES.to_string(),
                ],
            };
            match report(&node, &nodes, &cluster_nodes, &status).await {
                Ok(()) => {
                    for pool in pools.iter().filter(|_| changed) {
                        tracing::info!(pool = %pool.name, path = %pool.path, state = ?pool.state, allocatable_bytes = pool.allocatable_bytes, "pool");
                        events.node(&node, &pool_event(pool)).await;
                    }
                    reported = Some((pools, Instant::now()));
                }
                Err(e) => {
                    metrics::count(&counters.report_errors);
                    tracing::warn!(error = %e, "cannot report the pools of the node");
                }
            }
        }
        tokio::time::sleep(REPORT / 3).await;
    }
}

async fn report(
    node: &str,
    nodes: &Api<api::LocalPathNode>,
    cluster_nodes: &Api<Node>,
    status: &api::LocalPathNodeStatus,
) -> Result<(), Error> {
    let existing = nodes.get_opt(node).await?;
    let owned = existing.as_ref().is_some_and(|n| n.metadata.owner_references.as_ref().is_some_and(|o| !o.is_empty()));
    if !owned {
        // The uid is read every time: a Node that was deleted and registered again has a new
        // one, and a LocalPathNode owned by the old one would be garbage-collected over and over.
        let owner = cluster_nodes.get_opt(node).await?.as_ref().and_then(owner_reference);
        let owner = owner.ok_or_else(|| Error::NoNode(node.to_string()))?;
        match existing {
            None => {
                let mut local_node = api::LocalPathNode::new(node, Default::default());
                local_node.metadata.owner_references = Some(vec![owner]);
                nodes.create(&PostParams::default(), &local_node).await?;
            }
            Some(_) => {
                let patch = json!({"metadata": {"ownerReferences": [owner]}});
                nodes.patch(node, &PatchParams::default(), &Patch::Merge(&patch)).await?;
            }
        }
    }
    nodes.patch_status(node, &PatchParams::default(), &Patch::Merge(&report_patch(status))).await?;
    Ok(())
}

/// The report of a node as a merge patch. All the fields, also the empty ones: a merge patch
/// keeps what it does not mention, and the status itself leaves out what it has not. An agent
/// that gives volumes out no more would leave its former address and certificate in the object,
/// for the other agents to go by.
fn report_patch(status: &api::LocalPathNodeStatus) -> serde_json::Value {
    json!({"status": {
        "pools": status.pools,
        "reportedAt": status.reported_at,
        "transferAddress": status.transfer_address,
        "transferCertificate": status.transfer_certificate,
        "capabilities": status.capabilities,
    }})
}

/// Whether two sets of pools differ in nothing but their free space.
fn same_but_free_space(a: &[api::PoolStatus], b: &[api::PoolStatus]) -> bool {
    let without_free_space = |pools: &[api::PoolStatus]| -> Vec<api::PoolStatus> {
        pools.iter().cloned().map(|pool| api::PoolStatus { available_bytes: 0, ..pool }).collect()
    };
    without_free_space(a) == without_free_space(b)
}

/// Makes the Node the owner of its LocalPathNode: when the Node is deleted, Kubernetes removes the
/// report of a node that is no more. `None` for a Node the API server has not given a uid.
pub fn owner_reference(node: &Node) -> Option<OwnerReference> {
    Some(OwnerReference {
        api_version: "v1".into(),
        kind: "Node".into(),
        name: node.metadata.name.clone()?,
        uid: node.metadata.uid.clone()?,
        // Not a controller, and the deletion of the Node does not wait for the report.
        controller: None,
        block_owner_deletion: None,
    })
}

/// How the agent exchanges volumes with the agents of other nodes.
pub struct Transport {
    /// Where this agent gives volumes out, `host:port`; `None` when it does not.
    pub address: Option<String>,
    pub identity: Arc<tls::Identity>,
    /// The rsync binary.
    pub rsync: PathBuf,
}

pub struct Agent {
    client: kube::Client,
    node: String,
    config: Arc<config::Config>,
    pools: backend::Pools,
    volumes: Api<api::LocalPathVolume>,
    nodes: Api<api::LocalPathNode>,
    cluster_nodes: Api<Node>,
    events: Arc<events::Events>,
    counters: Arc<metrics::AgentCounters>,
    transport: Arc<Transport>,
}

impl Agent {
    pub fn new(
        client: kube::Client,
        node: String,
        config: Arc<config::Config>,
        counters: Arc<metrics::AgentCounters>,
        transport: Arc<Transport>,
    ) -> Self {
        Self {
            events: Arc::new(events::Events::new(client.clone(), "local-path-csi-agent", Some(node.clone()))),
            counters,
            transport,
            node,
            pools: backend::Pools::new(&config),
            config,
            volumes: Api::all(client.clone()),
            nodes: Api::all(client.clone()),
            cluster_nodes: Api::all(client.clone()),
            client,
        }
    }

    /// Runs until the process is stopped.
    pub async fn run(self) {
        let (store, writer) = reflector::store();
        let changed = Arc::new(Notify::new());
        tokio::spawn({
            let api = self.volumes.clone();
            let changed = changed.clone();
            async move {
                let stream = reflector(writer, watcher(api, watcher::Config::default()).default_backoff());
                let mut stream = std::pin::pin!(stream);
                let mut seen = HashMap::new();
                while let Some(event) = stream.next().await {
                    match event {
                        Ok(event) if worth_a_pass(&mut seen, &event) => changed.notify_one(),
                        Ok(_) => {}
                        Err(e) => tracing::warn!(error = %e, "watch of LocalPathVolumes failed, retrying"),
                    }
                }
            }
        });
        // The operations of this node: the controller asks for a copy there.
        let (operations, operations_writer) = reflector::store();
        tokio::spawn({
            let api: Api<api::LocalCSIAgentOperation> = Api::all(self.client.clone());
            let (changed, node) = (changed.clone(), self.node.clone());
            async move {
                let stream = watcher(api, watcher::Config::default()).default_backoff();
                let mine = move |operation: &api::LocalCSIAgentOperation| operation.spec.node == node;
                let stream = stream.try_filter(move |event| {
                    std::future::ready(match event {
                        watcher::Event::Apply(o) | watcher::Event::InitApply(o) | watcher::Event::Delete(o) => mine(o),
                        watcher::Event::Init | watcher::Event::InitDone => true,
                    })
                });
                let stream = reflector(operations_writer, stream);
                let mut stream = std::pin::pin!(stream);
                while let Some(event) = stream.next().await {
                    match event {
                        // A report of this agent changes the status only: not a reason for a pass.
                        Ok(watcher::Event::Apply(o)) if o.status.is_some() => {}
                        Ok(_) => changed.notify_one(),
                        Err(e) => tracing::warn!(error = %e, "watch of LocalCSIAgentOperations failed, retrying"),
                    }
                }
            }
        });
        // The writers live in tasks that never end.
        let _ = store.wait_until_ready().await;
        let _ = operations.wait_until_ready().await;
        // On its own task: a long removal of a volume must not make the node look dead.
        tokio::spawn(report_node(
            self.node.clone(),
            self.pools.clone(),
            self.nodes.clone(),
            self.cluster_nodes.clone(),
            self.events.clone(),
            self.counters.clone(),
            self.transport.clone(),
        ));
        let mut receiver = match moving::Receiver::new(
            self.client.clone(),
            self.node.clone(),
            self.config.clone(),
            self.transport.identity.clone(),
            self.counters.clone(),
            self.transport.rsync.clone(),
        ) {
            Ok(receiver) => Some(receiver),
            Err(e) => {
                tracing::error!(error = %e, "this node cannot receive volumes: the path of the agent binary is unknown");
                None
            }
        };
        // Directories that could not be brought back or put away: each is complained about once.
        let mut unreadable: HashSet<String> = HashSet::new();
        let mut measured: Option<Instant> = None;
        loop {
            // Usage changes with every write of a pod. It is read and reported once in `RESYNC`,
            // not on every pass: a pass may follow another at once.
            let measure = measured.is_none_or(|at| at.elapsed() >= RESYNC);
            if measure {
                measured = Some(Instant::now());
            }
            let pools = examine_pools(&self.pools).await;
            let all = store.state();
            let busy = |name: &str| receiver.as_ref().is_some_and(|r| r.busy(name));
            for volume in all.iter().filter(|v| v.data_node() == self.node) {
                let name = volume.metadata.name.as_deref().unwrap_or_default();
                // A copy of the volume is still being written here: its directories are not
                // touched until that has stopped.
                if busy(name) {
                    continue;
                }
                if let Err(e) = self.reconcile(volume, &pools, measure).await {
                    metrics::count(&self.counters.reconcile_errors);
                    tracing::warn!(volume = name, error = %e, "cannot reconcile the volume");
                }
            }
            let known: HashSet<&str> = all.iter().filter_map(|v| v.metadata.name.as_deref()).collect();
            let ready: Vec<(&api::PoolStatus, &Arc<dyn backend::Backend>)> = pools
                .iter()
                .filter(|p| p.state == api::PoolState::Ready)
                .filter_map(|status| Some((status, self.pools.get(&status.name)?)))
                .collect();
            for (_, pool) in &ready {
                if let Err(e) = self.adopt_orphans(pool, &known, &mut unreadable).await {
                    metrics::count(&self.counters.reconcile_errors);
                    tracing::warn!(pool = %pool.pool().name, error = %e, "cannot look for volumes without a LocalPathVolume");
                }
                // Before copies are started: a copy this node kept of a volume that comes back is
                // what the new copy starts from.
                if let Err(e) = self.retire_copies(pool, &all, &mut unreadable).await {
                    metrics::count(&self.counters.reconcile_errors);
                    tracing::warn!(pool = %pool.pool().name, error = %e, "cannot put away the copies of volumes that have moved");
                }
            }
            let asked = operations.state();
            if let Some(receiver) = receiver.as_mut() {
                receiver.sync(&all, &asked).await;
            }
            let busy = |name: &str| receiver.as_ref().is_some_and(|r| r.busy(name));
            // A migration sends the volume here after its `Copy`, and so makes another generation
            // of it: the copy is kept as the base of the `Sync` that comes next.
            let kept = |volume: &api::LocalPathVolume| {
                kept_copy(volume, &self.node, &asked, crate::unix_now())
                    || moving::sent(volume, &self.node, &asked).is_some()
            };
            for (status, backend) in ready {
                let pool = backend.pool();
                let warm = |volume: &api::LocalPathVolume| {
                    copied_into(volume, &self.node, &pool.name, &asked, crate::unix_now())
                };
                if let Err(e) = self.clear_incoming(backend, &all, &busy, &kept, &warm).await {
                    metrics::count(&self.counters.reconcile_errors);
                    tracing::warn!(pool = %pool.name, error = %e, "cannot remove the copies nobody waits for");
                }
                // Room for the volumes that live here, for the ones on their way here, and for the
                // copies kept here.
                let here = |v: &api::LocalPathVolume| v.data_node() == self.node;
                let mine = all.iter().filter(|v| {
                    (v.data_pool() == pool.name && here(v))
                        || (v.spec.pool == pool.name && (here(v) || moving::wanted(v, &self.node).is_some() || kept(v)))
                        || copied_into(v, &self.node, &pool.name, &asked, crate::unix_now())
                });
                let owed = room_owed(pool, mine.map(|v| v.as_ref()));
                let fill = on_disk(backend, |b| b.fill()).await.unwrap_or_else(|error| {
                    tracing::warn!(pool = %pool.name, %error, "cannot tell how full the pool is");
                    None
                });
                let room = room_kept_by(&backend.fill_limits(), fill.as_ref(), status.capacity_bytes, owed);
                // What the pool says now, when it says: the volumes were gone over since the
                // pools were examined.
                let available = fill.map(|fill| fill.data_available_bytes(status.capacity_bytes));
                if let Err(e) = self.empty_trash(backend, available.unwrap_or(status.available_bytes), room).await {
                    metrics::count(&self.counters.reconcile_errors);
                    tracing::warn!(pool = %pool.name, error = %e, "cannot empty the trash");
                }
                // After the trash: a pool that is still full then gives up snapshots too.
                if let Err(e) = self.forget_snapshots(backend).await {
                    metrics::count(&self.counters.reconcile_errors);
                    tracing::warn!(pool = %pool.name, error = %e, "cannot remove the snapshots no copy is made of");
                }
            }
            // The node reports on a task of its own: a pass that does not end shows only here.
            self.counters.last_pass.mark();
            let _ = tokio::time::timeout(RESYNC, changed.notified()).await;
        }
    }

    /// Lets a volume go whose data is off the node: takes the finalizer of the driver off it.
    /// The volume is the one just read from the API server; when its finalizers have changed
    /// since, the patch fails and the next pass comes here again.
    async fn release(&self, volume: &api::LocalPathVolume) -> Result<(), kube::Error> {
        let Some(patch) = volume.without_finalizer() else { return Ok(()) };
        self.volumes.patch(&volume.name_any(), &PatchParams::default(), &Patch::Json::<()>(patch)).await?;
        Ok(())
    }

    /// Brings the directory of `volume` in line with it and reports. `measure` says whether
    /// this is a pass that reads the usage anew.
    async fn reconcile(
        &self,
        volume: &api::LocalPathVolume,
        pools: &[api::PoolStatus],
        measure: bool,
    ) -> Result<(), Error> {
        let name = volume.metadata.name.clone().ok_or(Error::Unnamed)?;
        if volume.changing().is_some()
            && let Some(copy) = self.pools.get(&volume.spec.pool)
            && on_disk(copy, with(&name, |b, n| b.arrived(n))).await.unwrap_or(false)
        {
            // Its last pass is copied: the volume is handed over to the copy, or called back,
            // and which of the two the record says a moment later. Kept now, the data would be
            // given the passport of a record that may be behind.
            return Ok(());
        }
        // While a volume changes its StorageClass its data is kept as it was.
        let kept = volume.as_kept();
        let volume: &api::LocalPathVolume = &kept;
        let pool = self.pools.get(&volume.spec.pool).filter(|backend| backend.valid_name(&name));
        let pool_state = pools.iter().find(|p| p.name == volume.spec.pool);
        let usable = pool.filter(|_| pool_state.is_some_and(|p| p.state == api::PoolState::Ready));
        // A pool that cannot be looked at says nothing about the volume: it is not marked lost
        // for that. A pool that is not ready is never looked at.
        let mut exists = match usable {
            Some(pool) => on_disk(pool, with(&name, |b, n| b.exists(n))).await?,
            None => false,
        };
        if let Some(pool) = usable.filter(|_| !exists && volume.metadata.deletion_timestamp.is_none())
            && on_disk(pool, with(&name, |b, n| b.arrived(n))).await?
        {
            // The volume was handed over to this node: its copy becomes the volume.
            let read = self.volumes.get_opt(&name).await?;
            let Some(read) = read.filter(|read| still_the_same(volume, Some(read))) else { return Ok(()) };
            // A copy is the volume only by a record that says so: the data is on this node, in
            // this pool, and the volume is not sent to another StorageClass.
            if read.data_node() != self.node || read.changing().is_some() || read.spec.pool != volume.spec.pool {
                return Ok(());
            }
            // What the volume was before it changed its StorageClass goes first: the two may
            // want one name.
            self.put_away_former(&read, pool).await?;
            on_disk(pool, with(&name, |b, n| b.accept(n))).await?;
            metrics::count(&self.counters.accepted);
            tracing::info!(volume = %name, pool = %pool.pool().name, "the copy that arrived is the volume now");
            exists = true;
        }
        if let Some(pool) =
            usable.filter(|pool| exists && pool.blocks().is_some() && volume.metadata.deletion_timestamp.is_none())
            && on_disk(pool, with(&name, |b, n| b.arrived(n))).await?
        {
            // A complete copy next to the volume, in one thin pool: the volume was given another
            // filesystem there. By the same record as above the copy is the volume, once what
            // it was - older by its passport than the record - is put away. Next to a volume
            // that is not older the copy is of a change that was called back, and goes with
            // the `Cancel` of it.
            let read = self.volumes.get_opt(&name).await?;
            let Some(read) = read.filter(|read| still_the_same(volume, Some(read))) else { return Ok(()) };
            if read.data_node() != self.node || read.changing().is_some() || read.spec.pool != volume.spec.pool {
                return Ok(());
            }
            if self.put_away_older(&read, pool, pool).await? {
                on_disk(pool, with(&name, |b, n| b.accept(n))).await?;
                metrics::count(&self.counters.accepted);
                tracing::info!(volume = %name, pool = %pool.pool().name, "the copy that arrived is the volume now");
            }
        }
        let mut action = plan(volume, pool_state.filter(|_| pool.is_some()), exists);
        let unfinished = |b: &dyn backend::Backend, name: &str| b.incoming().is_ok_and(|i| i.iter().any(|n| n == name));
        if action == Action::MarkLost
            && let Some(pool) = usable
            && on_disk(pool, with(&name, unfinished)).await
        {
            // Never seen in practice: the volume was handed over while its copy was being redone.
            action = Action::Wait(format!(
                "the copy of the volume on node {} was not completed: look into incoming/{name} of pool {}",
                self.node, volume.spec.pool
            ));
        }
        // Before data is removed or a directory is created, the cache is checked against the
        // API server.
        let fresh;
        let mut volume = volume;
        if matches!(action, Action::Remove | Action::Trash { .. })
            || (matches!(action, Action::Ensure { .. }) && !exists)
        {
            match self.volumes.get_opt(&name).await? {
                // A record that names another pool for the data by now is acted on by the pass
                // that reads it from the cache.
                Some(read) if still_the_same(volume, Some(&read)) && read.data_pool() != volume.spec.pool => {
                    return Ok(());
                }
                Some(read) if still_the_same(volume, Some(&read)) => {
                    fresh = read.as_kept().into_owned();
                    volume = &fresh;
                    action = plan(volume, pool_state.filter(|_| pool.is_some()), exists);
                }
                _ => {
                    tracing::info!(volume = %name, "the volume is gone from the API server: its directory is left alone");
                    return Ok(());
                }
            }
        }
        let nothing = api::LocalPathVolumeStatus::default();
        let current = volume.status.as_ref().unwrap_or(&nothing);

        let (phase, message) = match (&action, pool) {
            (Action::Ensure { limits, mode }, Some(pool)) => {
                let passport = api::Passport::of(volume).ok_or(Error::Unnamed)?.to_json();
                let (limits, mode) = (*limits, *mode);
                on_disk(
                    pool,
                    with(&name, move |b, n| b.ensure(n, &volumes::Params { limits, mode, passport: &passport })),
                )
                .await?;
                standing(volume)
            }
            (Action::Remove, Some(pool)) => {
                on_disk(pool, with(&name, |b, n| b.remove(n))).await?;
                self.release(volume).await?;
                metrics::count(&self.counters.removed);
                tracing::info!(volume = %name, pool = %pool.pool().name, "volume removed");
                return Ok(());
            }
            (Action::Trash { grace_seconds }, Some(pool)) => {
                let expires = crate::unix_now() + grace_seconds;
                on_disk(pool, with(&name, move |b, n| b.trash(n, expires))).await?;
                self.release(volume).await?;
                metrics::count(&self.counters.trashed);
                let pool = pool.pool();
                tracing::info!(volume = %name, pool = %pool.name, grace_seconds, "volume moved to the trash");
                let until = api::timestamp(expires);
                let note =
                    format!("the data is kept in the trash of pool {} on node {} until {until}", pool.name, self.node);
                self.events.volume(volume, &events::Notice::normal("MovedToTrash", &note)).await;
                return Ok(());
            }
            (Action::MarkLost, _) => {
                (api::Phase::Lost, Some(format!("the directory of the volume is gone from node {}", self.node)))
            }
            (Action::Wait(reason), _) => (current.phase.unwrap_or(api::Phase::Pending), Some(reason.clone())),
            // `plan` waits with a volume whose pool is not on the node.
            (Action::Ensure { .. } | Action::Remove | Action::Trash { .. }, None) => {
                return Err(Error::NoPool { volume: name, pool: volume.spec.pool.clone() });
            }
        };

        let in_place = matches!(phase, api::Phase::Ready | api::Phase::Orphaned);
        let capacity_bytes = if in_place { Some(volume.spec.size_bytes) } else { current.capacity_bytes };
        // The files are counted by a pool that limits them, and by no other: a count of zero
        // would say that the volume is empty.
        let (used_bytes, used_inodes) = match pool.filter(|_| in_place) {
            Some(pool) if measure || current.used_bytes.is_none() => {
                let counts_files = pool.pool().quota && pool.blocks().is_none();
                let usage = on_disk(pool, with(&name, |b, n| b.usage(n))).await?;
                (usage.map(|usage| usage.used_bytes), usage.filter(|_| counts_files).map(|usage| usage.used_inodes))
            }
            _ => (current.used_bytes, current.used_inodes),
        };
        let waiting = matches!(action, Action::Wait(_));
        let now = Time(k8s_openapi::jiff::Timestamp::now());
        let ready = readiness(volume, pool_state.filter(|_| pool.is_some()), phase, waiting, message.as_deref(), now);
        let changed = current.phase != Some(phase)
            || current.capacity_bytes != capacity_bytes
            || current.used_bytes != used_bytes
            || current.used_inodes != used_inodes
            || current.message != message
            || current.reported_by.as_deref() != Some(self.node.as_str())
            || volume.condition(api::READY) != Some(&ready);
        if changed {
            // The list is written whole: the conditions of other types stay as they are.
            let others = current.conditions.iter().filter(|condition| condition.type_ != api::READY);
            let conditions: Vec<&Condition> = others.chain([&ready]).collect();
            let patch = json!({"status": {
                "phase": phase, "capacityBytes": capacity_bytes, "usedBytes": used_bytes,
                "usedInodes": used_inodes, "message": message,
                "reportedBy": self.node, "conditions": conditions,
            }});
            self.volumes.patch_status(&name, &PatchParams::default(), &Patch::Merge(&patch)).await?;
            match (&action, &message) {
                (Action::MarkLost, Some(note)) if current.phase != Some(api::Phase::Lost) => {
                    self.events.volume(volume, &events::Notice::warning("VolumeLost", note)).await;
                }
                (Action::Wait(_), Some(note)) if current.message.as_ref() != Some(note) => {
                    self.events.volume(volume, &events::Notice::warning("VolumeWaiting", note)).await;
                }
                _ => {}
            }
            if current.phase != Some(phase) || current.capacity_bytes != capacity_bytes {
                tracing::info!(volume = %name, ?phase, ?capacity_bytes, message = message.as_deref().unwrap_or(""), "volume");
            }
        }
        Ok(())
    }
}

impl Agent {
    /// Brings back volumes whose directory is in the pool while their LocalPathVolume is gone: the
    /// node was away when the volume was deleted, the object was removed by force, etcd was
    /// restored from an older backup.
    async fn adopt_orphans(
        &self,
        backend: &Arc<dyn backend::Backend>,
        known: &HashSet<&str>,
        unreadable: &mut HashSet<String>,
    ) -> Result<(), Error> {
        let pool = backend.pool();
        for name in on_disk(backend, |b| b.list()).await?.into_iter().filter(|n| !known.contains(n.as_str())) {
            // The watch may lag behind: only the API server knows that the volume does not exist.
            if self.volumes.get_opt(&name).await?.is_some() {
                continue;
            }
            let passport = on_disk(backend, with(&name, |b, n| b.passport(n))).await;
            let passport = passport.ok().and_then(|json| api::Passport::parse(&json));
            let Some(passport) = passport.filter(|p| p.name == name && backend.valid_name(&name)) else {
                if unreadable.insert(format!("{}/{name}", pool.name)) {
                    tracing::warn!(volume = %name, pool = %pool.name, "a volume directory has neither a LocalPathVolume nor a readable volume.json: it is left alone");
                }
                continue;
            };
            let mut volume = api::LocalPathVolume::new(&name, passport.spec);
            volume.spec.pool = pool.name.clone();
            volume.spec.node = self.node.clone();
            volume.metadata.finalizers = Some(vec![crate::finalizer().to_string()]);
            volume.metadata.labels = Some([(crate::restore_label().to_string(), "true".to_string())].into());
            let created = self.volumes.create(&PostParams::default(), &volume).await?;
            if passport.moves > 0 {
                // What tells this copy from an older one that another node may still have.
                let patch = json!({"status": {"moves": passport.moves}});
                self.volumes.patch_status(&name, &PatchParams::default(), &Patch::Merge(&patch)).await?;
            }
            metrics::count(&self.counters.restored);
            tracing::info!(volume = %name, pool = %pool.name, "volume brought back from its directory");
            let note = format!(
                "a directory of pool {} on node {} had no LocalPathVolume: the volume is brought back, and waits for an administrator to approve it before any pod is given it",
                pool.name, self.node
            );
            self.events.volume(&created, &events::Notice::normal("VolumeRestored", &note)).await;
        }
        Ok(())
    }

    /// Puts away the copies of volumes whose data is on another node now: a volume that has
    /// moved leaves its old copy behind, and it stays in the trash for a while - as a way back,
    /// and as the start of the next copy should the volume return.
    async fn retire_copies(
        &self,
        backend: &Arc<dyn backend::Backend>,
        all: &[Arc<api::LocalPathVolume>],
        complained: &mut HashSet<String>,
    ) -> Result<(), Error> {
        let pool = backend.pool();
        // On another node, or on this one in another pool: a volume that has changed its
        // StorageClass leaves what it was in the pool of before. Two pools of one path are one
        // directory, and what is in it is the volume.
        let same_path = |other: &str| self.pools.get(other).is_some_and(|other| other.pool().path == pool.path);
        let elsewhere = |volume: &api::LocalPathVolume| {
            let holder = volume.status.as_ref().and_then(|s| s.node.as_deref());
            let recorded = volume.status.as_ref().is_some_and(|s| s.from.is_some());
            match holder {
                Some(holder) if holder != self.node => volume.spec.pool == pool.name,
                Some(_) => !recorded && volume.spec.pool != pool.name && !same_path(&volume.spec.pool),
                None => false,
            }
        };
        for name in on_disk(backend, |b| b.list()).await? {
            let cached = all.iter().find(|v| v.metadata.name.as_deref() == Some(name.as_str()));
            let Some(cached) = cached.filter(|v| elsewhere(v)) else { continue };
            let Some(fresh) = self.volumes.get_opt(&name).await? else { continue };
            if !still_the_same(cached, Some(&fresh)) || !elsewhere(&fresh) {
                continue;
            }
            let holder = match fresh.data_node() {
                node if node == self.node => format!("pool {} of this node", fresh.spec.pool),
                node => format!("node {node}"),
            };
            // Of two copies the one that has seen fewer moves is the older. A copy that is not
            // older than what the cluster believes in is evidence of a rollback: it stays.
            let passport = on_disk(backend, with(&name, |b, n| b.passport(n))).await;
            let passport = passport.ok().and_then(|json| api::Passport::parse(&json));
            if passport.is_none_or(|passport| passport.moves >= fresh.moves()) {
                if complained.insert(format!("copy:{}/{name}", pool.name)) {
                    let note = format!(
                        "pool {} on node {} has a copy of the volume that is not older than the one in {holder}: it is left alone",
                        pool.name, self.node
                    );
                    tracing::warn!(volume = %name, "{note}");
                    self.events.volume(&fresh, &events::Notice::warning("VolumeCopyKept", &note)).await;
                }
                continue;
            }
            let keep = self.config.transfer.keep_source_seconds;
            let expires = crate::unix_now() + keep;
            on_disk(
                backend,
                with(&name, move |b, n| match keep {
                    0 => b.remove(n),
                    _ => b.trash(n, expires),
                }),
            )
            .await?;
            tracing::info!(volume = %name, pool = %pool.name, now_in = %holder, keep_seconds = keep, "the volume has moved: its copy here is put away");
            if keep == 0 {
                metrics::count(&self.counters.removed);
                continue;
            }
            metrics::count(&self.counters.trashed);
            let note = format!(
                "the volume is in {holder} now: the copy it left in pool {} on node {} is kept in the trash until {}",
                pool.name,
                self.node,
                api::timestamp(expires)
            );
            self.events.volume(&fresh, &events::Notice::normal("MovedToTrash", &note)).await;
        }
        Ok(())
    }

    /// Puts away what `volume`, which was handed over to its copy in `pool` of this node, was in
    /// the other pools of the node: the data of before a change of StorageClass, older by its
    /// passport than the record. Kept in the trash as the copy a move leaves behind is.
    async fn put_away_former(
        &self,
        volume: &api::LocalPathVolume,
        pool: &Arc<dyn backend::Backend>,
    ) -> Result<(), Error> {
        let name = volume.metadata.name.clone().ok_or(Error::Unnamed)?;
        let others = self.pools.iter().filter(|other| {
            other.pool().name != pool.pool().name && other.pool().path != pool.pool().path && other.valid_name(&name)
        });
        for other in others {
            let mountinfo = std::fs::read_to_string("/proc/self/mountinfo")?;
            if other.examine(&mountinfo).state != api::PoolState::Ready
                || !on_disk(other, with(&name, |b, n| b.exists(n))).await?
            {
                continue;
            }
            self.put_away_older(volume, other, pool).await?;
        }
        Ok(())
    }

    /// Puts away what `other` has as `volume` when it is older by its passport than the record:
    /// the data of before a change of StorageClass that ended in `pool`. Returns whether it did.
    async fn put_away_older(
        &self,
        volume: &api::LocalPathVolume,
        other: &Arc<dyn backend::Backend>,
        pool: &Arc<dyn backend::Backend>,
    ) -> Result<bool, Error> {
        let name = volume.metadata.name.clone().ok_or(Error::Unnamed)?;
        {
            let passport = on_disk(other, with(&name, |b, n| b.passport(n))).await;
            let passport = passport.ok().and_then(|json| api::Passport::parse(&json));
            if age(passport.as_ref(), volume.moves()) != Standing::Older {
                return Ok(false);
            }
            let keep = self.config.transfer.keep_source_seconds;
            let expires = crate::unix_now() + keep;
            on_disk(
                other,
                with(&name, move |b, n| match keep {
                    0 => b.remove(n),
                    _ => b.trash(n, expires),
                }),
            )
            .await?;
            let former = &other.pool().name;
            tracing::info!(volume = %name, pool = %former, now_in = %pool.pool().name, keep_seconds = keep, "the volume has changed its StorageClass: what it was is put away");
            if keep == 0 {
                metrics::count(&self.counters.removed);
                return Ok(true);
            }
            metrics::count(&self.counters.trashed);
            let now = match &pool.pool().name {
                same if same == former => "is its copy in that pool now".to_string(),
                pool => format!("is in pool {pool} now"),
            };
            let note = format!(
                "the volume {now}: what it was in pool {former} on node {} is kept in the trash until {}",
                self.node,
                api::timestamp(expires)
            );
            self.events.volume(volume, &events::Notice::normal("MovedToTrash", &note)).await;
        }
        Ok(true)
    }

    /// Removes received copies nobody waits for: the volume was sent elsewhere, went back to the
    /// node it came from, or is gone, and no `Copy` keeps the copy (see [`kept_copy`]).
    async fn clear_incoming(
        &self,
        backend: &Arc<dyn backend::Backend>,
        all: &[Arc<api::LocalPathVolume>],
        busy: &impl Fn(&str) -> bool,
        kept: &impl Fn(&api::LocalPathVolume) -> bool,
        warm: &impl Fn(&api::LocalPathVolume) -> bool,
    ) -> Result<(), Error> {
        let pool = backend.pool();
        // A copy is needed while the volume is on its way here, from the moment it is handed
        // over until it has become the volume, and while a `Copy` keeps it: in the pool of the
        // volume, or for a volume that is to change its StorageClass in the pool it is to be in.
        let needed = |volume: &api::LocalPathVolume| {
            let here = volume.data_node() == self.node && volume.metadata.deletion_timestamp.is_none();
            (volume.spec.pool == pool.name && (here || moving::wanted(volume, &self.node).is_some() || kept(volume)))
                || warm(volume)
        };
        for name in on_disk(backend, |b| b.incoming()).await? {
            if busy(&name) {
                continue;
            }
            let cached = all.iter().find(|v| v.metadata.name.as_deref() == Some(name.as_str()));
            // A copy next to the volume, in one pool: of a volume that gets another filesystem
            // there.
            let beside = on_disk(backend, with(&name, |b, n| b.exists(n))).await?;
            if cached.is_some_and(|v| needed(v)) && !beside {
                continue;
            }
            // The cache may be behind: the API server has the last word before data is removed.
            if let Some(fresh) = self.volumes.get_opt(&name).await?.filter(|fresh| needed(fresh)) {
                // Needed, but for a copy that only lies next to data that is the volume: the
                // change it was made for was called back, `Cancel` or no `Cancel`.
                let waited_for = fresh.changing().is_some()
                    || kept(&fresh)
                    || warm(&fresh)
                    || moving::wanted(&fresh, &self.node).is_some();
                let passport = match beside && !waited_for {
                    true => on_disk(backend, with(&name, |b, n| b.passport(n))).await.ok(),
                    false => None,
                };
                let passport = passport.and_then(|json| api::Passport::parse(&json));
                if age(passport.as_ref(), fresh.moves()) != Standing::NotOlder {
                    continue;
                }
            }
            on_disk(backend, with(&name, |b, n| b.discard_incoming(n))).await?;
            tracing::info!(volume = %name, pool = %pool.name, "a copy nobody waits for is removed");
        }
        Ok(())
    }

    /// Removes the snapshots of the volumes of a pool that keeps its volumes as block devices,
    /// once no copy on another node is made of them: see [`copied_from`]. A snapshot holds on to
    /// every block the volume has changed since, so in a pool that is full the ones of the
    /// volumes in use go too, and the copies that were made of them start anew: see
    /// [`snapshots_stay`].
    async fn forget_snapshots(&self, backend: &Arc<dyn backend::Backend>) -> Result<(), Error> {
        if backend.blocks().is_none() {
            return Ok(());
        }
        let snapshotted = |b: &dyn backend::Backend| b.blocks().map(|volumes| volumes.snapshotted()).transpose();
        let snapshotted = on_disk(backend, snapshotted).await?.unwrap_or_default();
        if snapshotted.is_empty() {
            return Ok(());
        }
        let pool = &backend.pool().name;
        // Asked now, not at the start of the pass: the trash has been emptied since. A pool that
        // cannot be asked is not taken for full.
        let full = on_disk(backend, |b| b.fill()).await.unwrap_or_else(|error| {
            tracing::warn!(%pool, %error, "cannot tell how full the pool is");
            None
        });
        let limits = backend.fill_limits();
        let full = full.and_then(|fill| fill.full_by(&limits));
        let operations: Api<api::LocalCSIAgentOperation> = Api::all(self.client.clone());
        for name in snapshotted {
            let in_use = |b: &dyn backend::Backend, name: &str| {
                let mountinfo = std::fs::read_to_string("/proc/self/mountinfo")?;
                std::io::Result::Ok(!b.mounted_at(&mountinfo, name).is_empty())
            };
            let squeezed = full.is_some() && on_disk(backend, with(&name, in_use)).await?;
            // The operations of other nodes are not what this agent follows, and the volume may
            // have changed a moment ago: both are asked of the API server. Only a volume that
            // has snapshots gets here.
            let copied = !squeezed && {
                let of_volume = ListParams::default().labels(&format!("{}={name}", crate::volume_label()));
                let asked = operations.list(&of_volume).await?.items;
                let volume = self.volumes.get_opt(&name).await?;
                copied_from(volume.as_ref(), &self.node, &asked, crate::unix_now())
            };
            if snapshots_stay(copied, full.is_some(), squeezed) {
                continue;
            }
            let forget = |b: &dyn backend::Backend, name: &str| match b.blocks() {
                Some(volumes) => volumes.forget(name),
                None => Ok(()),
            };
            // A snapshot that a stream has not closed yet is not removed: the next pass tries
            // again, and the snapshots of the other volumes do not wait for it.
            match on_disk(backend, with(&name, forget)).await {
                Ok(()) if squeezed => {
                    tracing::warn!(volume = %name, %pool, short_of = ?full, "the pool is full: the snapshots of the volume, which is in use, are removed, and a copy that was made of them starts anew")
                }
                Ok(()) => {
                    tracing::info!(volume = %name, %pool, "no copy is made of the snapshots of the volume any more: they are removed")
                }
                Err(error) => {
                    tracing::warn!(volume = %name, %pool, %error, "cannot remove the snapshots of the volume")
                }
            }
        }
        Ok(())
    }

    /// Removes what has expired in the trash of the pool, and more when the volumes need the room.
    async fn empty_trash(
        &self,
        backend: &Arc<dyn backend::Backend>,
        available_bytes: u64,
        unclaimed_bytes: u64,
    ) -> Result<(), Error> {
        let counters = self.counters.clone();
        on_disk(backend, move |b| -> std::io::Result<()> {
            let trashed = b.trashed()?;
            for entry in volumes::purge_candidates(&trashed, crate::unix_now(), available_bytes, unclaimed_bytes) {
                b.purge(&entry)?;
                metrics::count(&counters.purged);
                let pool = &b.pool().name;
                tracing::info!(volume = %entry.volume, pool = %pool, expires = entry.expires, "removed from the trash");
            }
            Ok(())
        })
        .await?;
        Ok(())
    }
}

/// A call of `work` with the name of a volume, for [`on_disk`].
fn with<T>(
    volume: &str,
    work: impl FnOnce(&dyn backend::Backend, &str) -> T + Send + 'static,
) -> impl FnOnce(&dyn backend::Backend) -> T + Send + 'static {
    let volume = volume.to_string();
    move |backend| work(backend, &volume)
}

#[cfg(test)]
mod tests {
    use super::*;

    const GIB: u64 = 1 << 30;

    fn volume(phase: Option<api::Phase>) -> api::LocalPathVolume {
        let spec = api::LocalPathVolumeSpec {
            pool: "default".into(),
            size_bytes: 10 * GIB,
            mobility: api::Mobility::Pinned,
            node: "a".into(),
            inodes_per_gib: 100,
            dir_mode: "0750".into(),
            delete_grace_seconds: 0,
            access_mode: Default::default(),
            storage_class: None,
            claim: None,
            fs_type: None,
            volume_mode: Default::default(),
            mount_options: Vec::new(),
        };
        let mut volume = api::LocalPathVolume::new("pv-1", spec);
        volume.status = Some(api::LocalPathVolumeStatus { node: Some("a".into()), phase, ..Default::default() });
        volume
    }

    #[test]
    fn snapshots_of_a_volume_are_of_use_while_a_copy_is_made_of_them() {
        use api::OperationType::{Cancel, Copy, Sync};
        use api::TransferState::{Completed, Copied, Copying};
        use api::testing::{operation, reported};
        // The volume on node a, where this agent runs; `sent` is the same sent to node b.
        let mut here = volume(Some(api::Phase::Ready));
        here.metadata.generation = Some(1);
        let mut sent = here.clone();
        (sent.spec.node, sent.metadata.generation) = ("b".into(), Some(2));
        let copied = |volume: &api::LocalPathVolume, operations: &[api::LocalCSIAgentOperation], now: u64| {
            copied_from(Some(volume), "a", operations, now)
        };
        assert!(!copied(&here, &[], 0), "nobody copies the volume");

        // A migration copies it to node b while its pod runs.
        let copy = operation("copy", Copy, "b", "m-1", "pv-1", 1, "a");
        assert!(copied(&here, std::slice::from_ref(&copy), 0));
        assert!(copied(&here, &[reported(copy.clone(), Copying, None)], 0));
        assert!(!copied_from(None, "a", std::slice::from_ref(&copy), 0), "the volume is gone");
        // The copy is complete, and kept for the 600 seconds its operation names.
        let complete = reported(copy.clone(), Copied, Some(100));
        assert!(copied(&here, std::slice::from_ref(&complete), 699));
        assert!(!copied(&here, std::slice::from_ref(&complete), 700), "the node that has the copy removes it");
        // Longer when the volume was sent there meanwhile: the last pass starts from the copy.
        assert!(copied(&sent, std::slice::from_ref(&complete), 700));
        let sync = operation("sync", Sync, "b", "m-1", "pv-1", 2, "a");
        assert!(copied(&sent, &[complete.clone(), sync.clone()], 700));
        // The last pass is done: the chain is closed, whether the volume is handed over or not.
        let chain = [complete.clone(), reported(sync, Copied, Some(800))];
        assert!(!copied(&sent, &chain, 800));
        let mut moved = sent.clone();
        moved.status.as_mut().unwrap().node = Some("b".into());
        assert!(!copied(&moved, &chain, 800));

        // The migration is called off, done or not.
        let cancel = operation("cancel", Cancel, "b", "m-1", "pv-1", 1, "");
        assert!(!copied(&here, &[copy.clone(), cancel.clone()], 0));
        assert!(!copied(&here, &[copy.clone(), reported(cancel, Completed, Some(1))], 0));
        // The `Cancel` of another client leaves the copy alone.
        let other = operation("cancel", Cancel, "b", "m-2", "pv-1", 1, "");
        assert!(copied(&here, &[copy.clone(), other], 0));
        // A copy that another node gives out is made of the snapshots there.
        let elsewhere = operation("copy", Copy, "b", "m-1", "pv-1", 1, "c");
        assert!(!copied(&here, &[elsewhere], 0));
        let unrelated = operation("copy", Copy, "b", "m-1", "pv-2", 1, "a");
        assert!(!copied(&here, &[unrelated], 0));

        // A volume that follows its pod: one `Sync`, of the volume as it is now.
        let sync = operation("sync", Sync, "b", "pv-1", "pv-1", 2, "a");
        assert!(copied(&sent, std::slice::from_ref(&sync), 0));
        assert!(copied(&sent, &[reported(sync.clone(), Copying, None)], 0));
        assert!(!copied(&sent, &[reported(sync.clone(), Copied, Some(1))], 1));
        assert!(!copied(&here, std::slice::from_ref(&sync), 0), "the volume was called back");
        let earlier = operation("sync", Sync, "b", "pv-1", "pv-1", 1, "a");
        assert!(!copied(&sent, &[earlier], 0), "the volume has changed since");
    }

    fn deleted(mut volume: api::LocalPathVolume) -> api::LocalPathVolume {
        let epoch = k8s_openapi::jiff::Timestamp::UNIX_EPOCH;
        volume.metadata.deletion_timestamp = Some(k8s_openapi::apimachinery::pkg::apis::meta::v1::Time(epoch));
        volume
    }

    fn pool(state: api::PoolState) -> api::PoolStatus {
        api::PoolStatus {
            name: "default".into(),
            path: "/mnt/pool".into(),
            state,
            quota: true,
            fs_type: None,
            capacity_bytes: 100 * GIB,
            allocatable_bytes: 100 * GIB,
            available_bytes: 100 * GIB,
            backend: Default::default(),
            message: None,
        }
    }

    #[test]
    fn new_volume_gets_a_directory_with_its_size_inode_limit_and_mode() {
        let action = plan(&volume(None), Some(&pool(api::PoolState::Ready)), false);
        assert_eq!(action, Action::Ensure { limits: quota::Limits { bytes: 10 * GIB, inodes: 1000 }, mode: 0o750 });
    }

    #[test]
    fn ready_volume_keeps_being_brought_to_its_spec() {
        // This is how a resize reaches the quota: the directory exists, the size in the spec changed.
        let mut resized = volume(Some(api::Phase::Ready));
        resized.spec.size_bytes = 20 * GIB;
        let action = plan(&resized, Some(&pool(api::PoolState::Ready)), true);
        assert_eq!(action, Action::Ensure { limits: quota::Limits { bytes: 20 * GIB, inodes: 2000 }, mode: 0o750 });
    }

    #[test]
    fn vanished_directory_of_a_ready_volume_is_not_replaced_by_an_empty_one() {
        assert_eq!(plan(&volume(Some(api::Phase::Ready)), Some(&pool(api::PoolState::Ready)), false), Action::MarkLost);
        assert_eq!(plan(&volume(Some(api::Phase::Lost)), Some(&pool(api::PoolState::Ready)), false), Action::MarkLost);
    }

    #[test]
    fn volume_marked_for_deletion_is_removed_whatever_its_phase() {
        for phase in [None, Some(api::Phase::Pending), Some(api::Phase::Ready), Some(api::Phase::Lost)] {
            for exists in [true, false] {
                assert_eq!(plan(&deleted(volume(phase)), Some(&pool(api::PoolState::Ready)), exists), Action::Remove);
            }
        }
    }

    #[test]
    fn cached_volume_is_trusted_only_while_the_api_server_has_the_same_one() {
        let mut cached = deleted(volume(Some(api::Phase::Ready)));
        cached.metadata.uid = Some("one".into());
        assert!(still_the_same(&cached, Some(&cached.clone())));
        // Released while the agent was away: the object is gone.
        assert!(!still_the_same(&cached, None));
        // A new volume got the name.
        let mut replacement = volume(None);
        replacement.metadata.uid = Some("two".into());
        assert!(!still_the_same(&cached, Some(&replacement)));
        // Objects that never reached the API server have no uid and prove nothing.
        assert!(!still_the_same(&volume(None), Some(&volume(None))));
    }

    #[test]
    fn agent_makes_a_pass_for_what_it_acts_on_and_not_for_reports_of_usage() {
        let mut seen = HashMap::new();
        let mut volume = volume(Some(api::Phase::Ready));
        (volume.metadata.uid, volume.metadata.generation) = (Some("one".into()), Some(1));
        fn news(seen: &mut HashMap<String, Concern>, volume: &api::LocalPathVolume) -> bool {
            worth_a_pass(seen, &watcher::Event::Apply(volume.clone()))
        }
        let mut news = |volume: &api::LocalPathVolume| news(&mut seen, volume);
        assert!(news(&volume), "a volume the agent has not seen");
        assert!(!news(&volume));

        // What the agent of the volume reports while a pod writes.
        let status = volume.status.as_mut().unwrap();
        (status.used_bytes, status.capacity_bytes, status.reported_by) = (Some(GIB), Some(10 * GIB), Some("a".into()));
        assert!(!news(&volume));
        volume.status.as_mut().unwrap().used_bytes = Some(2 * GIB);
        assert!(!news(&volume));
        volume.status.as_mut().unwrap().attached_node = Some("a".into());
        assert!(!news(&volume), "which node uses the volume changes nothing on the disks");

        // The spec has changed: a resize, or the volume is sent to another node.
        volume.metadata.generation = Some(2);
        assert!(news(&volume));
        let status = volume.status.as_mut().unwrap();
        (status.node, status.moves) = (Some("b".into()), 1);
        assert!(news(&volume), "the volume is handed over");
        let volume = deleted(volume);
        assert!(news(&volume), "the volume is marked for deletion");

        assert!(worth_a_pass(&mut seen, &watcher::Event::Delete(volume.clone())));
        assert!(worth_a_pass(&mut seen, &watcher::Event::Apply(volume.clone())), "a volume that was gone is new");
        // After a break of the watch everything is listed anew, and what is gone is not.
        assert!(!worth_a_pass(&mut seen, &watcher::Event::Init));
        assert!(worth_a_pass(&mut seen, &watcher::Event::InitApply(volume.clone())));
        assert!(worth_a_pass(&mut seen, &watcher::Event::InitDone));
    }

    #[test]
    fn pool_event_names_the_problem_and_the_way_out() {
        assert!(!pool_event(&pool(api::PoolState::Ready)).is_warning());
        let notice = pool_event(&pool(api::PoolState::NoQuota));
        let (warning, reason, note) = (notice.is_warning(), notice.reason, notice.note);
        assert!(
            warning && reason == "PoolNotReady" && note.contains("prjquota") && note.contains("quota: false"),
            "{note}"
        );
        let notice = pool_event(&pool(api::PoolState::NotMountpoint));
        let (warning, note) = (notice.is_warning(), notice.note);
        assert!(warning && note.contains("/mnt/pool") && note.contains("requireMountpoint: false"), "{note}");
        assert!(pool_event(&pool(api::PoolState::Missing)).note.contains("does not exist"));
    }

    #[test]
    fn pool_event_of_a_pool_that_cannot_be_used_says_what_its_backend_found() {
        let mut unusable = pool(api::PoolState::Unusable);
        unusable.message = Some("thin pool vg/pool does not zero new blocks: lvchange --zero y vg/pool".into());
        let notice = pool_event(&unusable);
        let (warning, reason, note) = (notice.is_warning(), notice.reason, notice.note);
        assert!(warning && reason == "PoolNotReady", "{note}");
        assert!(note.contains("pool default") && note.contains("lvchange --zero y vg/pool"), "{note}");
        // A state of a newer agent is not taken for a pool that holds volumes.
        assert!(pool_event(&pool(api::PoolState::Unknown)).is_warning());
    }

    #[test]
    fn samples_describe_the_volume_directories_of_a_pool() {
        let path = std::env::temp_dir().join(format!("local-path-csi-samples-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        let plain = config::Pool {
            name: "plain".into(),
            path: path.clone(),
            quota: false,
            require_mountpoint: false,
            overcommit: 1.0,
        };
        let config = config::Config {
            pools: vec![plain.clone()],
            project_id_base: 1000,
            transfer: Default::default(),
            thin_pools: Vec::new(),
        };
        let mut with_claim = volume(Some(api::Phase::Ready));
        with_claim.spec.claim = Some(api::Claim { namespace: "infra".into(), name: "data".into() });
        let passport = api::Passport::of(&with_claim).unwrap().to_json();
        let params = volumes::Params { limits: quota::Limits::default(), mode: 0o770, passport: &passport };
        volumes::ensure(&config.pools, 1000, &plain, "pv-1", &params).unwrap();
        volumes::ensure(&config.pools, 1000, &plain, "pv-old", &params).unwrap();
        volumes::trash(&plain, "pv-old", 100).unwrap();

        let (pools, volume_samples, trash) = samples(&config);
        assert_eq!(pools.len(), 1);
        assert_eq!(
            volume_samples,
            [metrics::VolumeSample {
                pool: "plain".into(),
                volume: "pv-1".into(),
                claim: Some(("infra".into(), "data".into())),
                size_bytes: 10 * GIB,
                inode_limit: 1000,
                usage: None,
            }]
        );
        assert_eq!(trash, [metrics::TrashSample { pool: "plain".into(), volumes: 1, bytes: None }]);
        std::fs::remove_dir_all(&path).unwrap();
    }

    #[test]
    fn node_owns_its_report_without_being_held_by_it() {
        let mut node = Node::default();
        node.metadata.name = Some("a".into());
        assert_eq!(owner_reference(&node), None);
        node.metadata.uid = Some("0f6b0d9e".into());
        let owner = owner_reference(&node).unwrap();
        assert_eq!(
            (owner.api_version.as_str(), owner.kind.as_str(), owner.name.as_str(), owner.uid.as_str()),
            ("v1", "Node", "a", "0f6b0d9e")
        );
        assert_eq!((owner.controller, owner.block_owner_deletion), (None, None));
    }

    #[test]
    fn report_of_a_node_takes_back_what_the_node_has_no_more() {
        let serving = api::LocalPathNodeStatus {
            pools: vec![pool(api::PoolState::Ready)],
            reported_at: Some(api::time(1_795_000_000)),
            transfer_address: Some("10.0.0.7:9754".into()),
            transfer_certificate: Some("-----BEGIN CERTIFICATE-----".into()),
            capabilities: vec![api::CAPABILITY_OPERATIONS.into()],
        };
        // Every field the status has is in the patch: one that is added and forgotten here
        // would be reported once and never taken back.
        let patch = report_patch(&serving);
        assert_eq!(patch["status"], serde_json::to_value(&serving).unwrap());

        // The agent was started again without an address: null is what removes a field.
        let silent = api::LocalPathNodeStatus { transfer_address: None, transfer_certificate: None, ..serving };
        let patch = report_patch(&silent);
        let status = patch["status"].as_object().unwrap();
        for field in ["transferAddress", "transferCertificate"] {
            assert_eq!(status.get(field), Some(&serde_json::Value::Null), "{field}");
        }
        assert_eq!(status["reportedAt"], "2026-11-18T11:06:40Z");
        assert_eq!(status["pools"][0]["name"], "default");
    }

    #[test]
    fn free_space_alone_is_not_a_change_of_a_pool() {
        let ready = pool(api::PoolState::Ready);
        let ready = [ready];
        let less_free = [api::PoolStatus { available_bytes: GIB, ..ready[0].clone() }];
        assert!(same_but_free_space(&ready, &less_free));
        assert!(!same_but_free_space(&ready, &[pool(api::PoolState::NoQuota)]));
        assert!(!same_but_free_space(&ready, &[]));
    }

    #[test]
    fn deleted_volume_with_a_grace_period_goes_to_the_trash() {
        let mut kept = deleted(volume(Some(api::Phase::Ready)));
        kept.spec.delete_grace_seconds = 3600;
        assert_eq!(plan(&kept, Some(&pool(api::PoolState::Ready)), true), Action::Trash { grace_seconds: 3600 });
        // A volume that is not deleted is not touched by its grace period.
        let mut alive = volume(Some(api::Phase::Ready));
        alive.spec.delete_grace_seconds = 3600;
        assert!(matches!(plan(&alive, Some(&pool(api::PoolState::Ready)), true), Action::Ensure { .. }));
    }

    #[test]
    fn unclaimed_bytes_are_what_volumes_may_still_write() {
        let mut half_full = volume(Some(api::Phase::Ready));
        half_full.status.as_mut().unwrap().used_bytes = Some(4 * GIB);
        let unmeasured = volume(Some(api::Phase::Ready));
        let mut overfull = volume(Some(api::Phase::Ready));
        overfull.status.as_mut().unwrap().used_bytes = Some(11 * GIB);
        assert_eq!(unclaimed_bytes([&half_full, &unmeasured, &overfull]), 6 * GIB + 10 * GIB);
        assert_eq!(unclaimed_bytes([]), 0);
    }

    #[test]
    fn trash_of_a_pool_without_quota_goes_only_when_it_expires() {
        let path = PathBuf::from("/var/lib/plain");
        let plain =
            config::Pool { name: "default".into(), path, quota: false, require_mountpoint: false, overcommit: 1.0 };
        let accounted = config::Pool { quota: true, ..plain.clone() };
        // Nobody knows what a volume of a pool without quota has written.
        let unmeasured = [volume(Some(api::Phase::Ready)), volume(Some(api::Phase::Ready))];
        assert_eq!(room_owed(&accounted, &unmeasured), 20 * GIB);
        assert_eq!(room_owed(&plain, &unmeasured), 0);

        // The filesystem has less free space than the sizes of the volumes add up to: with
        // quota that is the trash in the way of the volumes. Without, nothing says so, and an
        // entry that has not expired stays.
        let entry = |volume: &str, expires| volumes::Trashed {
            path: plain.path.join(format!("trash/{volume}.{expires}")),
            volume: volume.into(),
            expires,
        };
        let trash = [(entry("pv-old", 100), None), (entry("pv-kept", 5000), None)];
        let purged = |room| volumes::purge_candidates(&trash, 1000, GIB, room);
        assert_eq!(purged(room_owed(&plain, &unmeasured)), [entry("pv-old", 100)]);
    }

    #[test]
    fn trash_gives_way_where_the_pool_is_told_to_make_room() {
        let fill = |data_percent, metadata_percent| backend::Fill { data_percent, metadata_percent, metadata_bytes: 0 };
        let limits = config::FillLimits { short_of_data: 70.0, short_of_metadata: 30.0, ..Default::default() };
        // Three tenths of the pool are kept free, not one.
        assert_eq!(room_kept_by(&limits, Some(&fill(50.0, 10.0)), 100 * GIB, 0), 30 * GIB);
        assert_eq!(room_kept_by(&limits, Some(&fill(50.0, 10.0)), 100 * GIB, 40 * GIB), 40 * GIB);
        // Short of metadata where it is told to be, and the whole trash goes.
        assert_eq!(room_kept_by(&limits, Some(&fill(50.0, 30.0)), 100 * GIB, 0), u64::MAX);
        assert_eq!(room_kept(Some(&fill(50.0, 30.0)), 100 * GIB, 0), 10 * GIB);
        // A pool that does not say how full it is has no levels.
        assert_eq!(room_kept_by(&limits, None, 100 * GIB, 3 * GIB), 3 * GIB);
    }

    #[test]
    fn trash_of_a_pool_that_runs_short_gives_way_before_the_pool_is_full() {
        let fill = |data_percent, metadata_percent| backend::Fill { data_percent, metadata_percent, metadata_bytes: 0 };
        let entry = |volume: &str, expires| volumes::Trashed {
            path: PathBuf::from(format!("vg/trash.{volume}.{expires}")),
            volume: volume.into(),
            expires,
        };
        // A pool of 100 GiB, none of the trash expired: 30 GiB and 20 GiB put away.
        let trash = [(entry("pv-old", 5000), Some(30 * GIB)), (entry("pv-new", 6000), Some(20 * GIB))];
        let purged = |available, room| volumes::purge_candidates(&trash, 1000, available, room);

        // A pool that does not say how full it is leaves what its volumes may still write.
        assert_eq!(room_kept(None, 100 * GIB, 3 * GIB), 3 * GIB);
        // A thin pool leaves a tenth of itself free, whatever its volumes are owed.
        assert_eq!(room_kept(Some(&fill(50.0, 10.0)), 100 * GIB, 0), 10 * GIB);
        assert_eq!(room_kept(Some(&fill(50.0, 10.0)), 100 * GIB, 40 * GIB), 40 * GIB);
        // With a tenth free nothing goes, and with less the oldest entry does.
        assert_eq!(purged(10 * GIB, room_kept(Some(&fill(90.0, 10.0)), 100 * GIB, 0)), []);
        assert_eq!(purged(8 * GIB, room_kept(Some(&fill(92.0, 10.0)), 100 * GIB, 0)), [entry("pv-old", 5000)]);
        // Nothing says what an entry holds of the metadata: all of the trash goes.
        let all = [entry("pv-old", 5000), entry("pv-new", 6000)];
        assert_eq!(purged(80 * GIB, room_kept(Some(&fill(20.0, 60.0)), 100 * GIB, 0)), all);
    }

    #[test]
    fn snapshots_of_a_volume_in_use_go_when_its_pool_is_full() {
        // While a copy is made of them they stay, and without one they go.
        assert!(snapshots_stay(true, false, false) && snapshots_stay(true, false, true));
        assert!(!snapshots_stay(false, false, false) && !snapshots_stay(false, true, true));
        // In a pool that is full the ones of a volume in use go, whatever is copied.
        assert!(!snapshots_stay(true, true, true));
        // The ones of a volume at rest hold nothing more, and the volume is leaving.
        assert!(snapshots_stay(true, true, false));
    }

    #[test]
    fn what_a_block_volume_occupies_is_not_told_as_how_full_it_is() {
        let passport = |mode: &str| {
            let spec = serde_json::json!({"pool": "thin", "sizeBytes": 1 << 30, "node": "a", "dirMode": "0770", "deleteGraceSeconds": 0, "volumeMode": mode});
            api::Passport { name: "pv-1".into(), spec: serde_json::from_value(spec).unwrap(), moves: 0 }
        };
        assert!(fills(Some(&passport("Filesystem"))));
        // The alert on a volume that is almost full reads the metric this decides on.
        assert!(!fills(Some(&passport("Block"))));
        // A volume whose passport cannot be read is measured as before.
        assert!(fills(None));
    }

    #[test]
    fn pool_event_of_a_pool_that_is_full_says_so_and_what_to_do() {
        let mut full = pool(api::PoolState::Ready);
        full.allocatable_bytes = 0;
        full.message = Some("thin pool vg/pool is short of data: lvextend -L +<size> vg/pool".into());
        let notice = pool_event(&full);
        let (warning, reason, note) = (notice.is_warning(), notice.reason, notice.note);
        assert!(warning && reason == "PoolFull", "{reason}: {note}");
        assert!(note.contains("pool default") && note.contains("lvextend -L +<size> vg/pool"), "{note}");
        // The pool that has room again is one that holds volumes, as before.
        let notice = pool_event(&pool(api::PoolState::Ready));
        assert!(!notice.is_warning() && notice.reason == "PoolReady");
    }

    #[test]
    fn nothing_is_written_to_a_pool_that_failed_its_checks() {
        for state in [api::PoolState::Missing, api::PoolState::NotMountpoint, api::PoolState::NoQuota] {
            for candidate in [volume(None), volume(Some(api::Phase::Ready)), deleted(volume(Some(api::Phase::Ready)))] {
                assert!(matches!(plan(&candidate, Some(&pool(state)), true), Action::Wait(_)), "{state:?}");
            }
        }
        assert!(matches!(plan(&volume(None), None, false), Action::Wait(_)));
    }

    #[test]
    fn malformed_mode_keeps_the_volume_waiting() {
        let mut broken = volume(None);
        broken.spec.dir_mode = "rwx".into();
        assert!(matches!(plan(&broken, Some(&pool(api::PoolState::Ready)), false), Action::Wait(_)));
    }

    #[test]
    fn pool_path_that_is_not_there_is_missing() {
        let pool = config::Pool {
            name: "default".into(),
            path: "/nonexistent/local-path-csi-pool".into(),
            quota: true,
            require_mountpoint: true,
            overcommit: 1.0,
        };
        let status = pool_status(&pool, "");
        assert_eq!((status.state, status.allocatable_bytes), (api::PoolState::Missing, 0));
    }

    #[test]
    fn plain_directory_is_a_pool_only_when_both_checks_are_off_and_overcommit_scales_it() {
        let path = std::env::temp_dir();
        let strict = config::Pool {
            name: "p".into(),
            path: path.clone(),
            quota: true,
            require_mountpoint: true,
            overcommit: 1.0,
        };
        let refused = pool_status(&strict, "");
        assert_eq!(refused.state, api::PoolState::NotMountpoint);
        // The filesystem is still measured, but nothing may be allocated in a refused pool.
        assert!(refused.capacity_bytes > 0);
        assert_eq!(refused.allocatable_bytes, 0);
        let no_mount_check = config::Pool { require_mountpoint: false, ..strict.clone() };
        assert_eq!(pool_status(&no_mount_check, "").state, api::PoolState::NoQuota);
        let relaxed = config::Pool { quota: false, require_mountpoint: false, overcommit: 2.0, ..strict };
        let status = pool_status(&relaxed, "");
        assert_eq!(status.state, api::PoolState::Ready);
        assert!(status.capacity_bytes > 0);
        assert_eq!(status.allocatable_bytes, status.capacity_bytes * 2);
    }

    fn brought_back(mut volume: api::LocalPathVolume) -> api::LocalPathVolume {
        volume.metadata.labels = Some([(crate::restore_label().to_string(), "true".to_string())].into());
        volume
    }

    #[test]
    fn volume_brought_back_from_a_directory_is_orphaned_until_an_administrator_approves_it() {
        let mut orphan = brought_back(volume(None));
        orphan.spec.claim = Some(api::Claim { namespace: "infra".into(), name: "storage-postgres-0".into() });
        let (phase, message) = standing(&orphan);
        assert_eq!(phase, api::Phase::Orphaned);
        // Whoever looks at the volume is told what it waits for, and whose it says it was.
        let message = message.expect("an orphaned volume says what it waits for");
        assert!(message.contains("infra/storage-postgres-0"), "{message}");
        assert!(message.contains(&format!("{}=true", crate::restore_approval())), "{message}");
        // Its claim cannot ask for it: an administrator is the only one to approve.
        assert!(!message.contains("spec.volumeName"), "{message}");

        // The controller takes the mark off when the volume is approved.
        orphan.metadata.labels = None;
        assert_eq!(standing(&orphan), (api::Phase::Ready, None));
    }

    #[test]
    fn orphaned_volume_with_no_claim_on_record_waits_for_an_administrator_only() {
        let (phase, message) = standing(&brought_back(volume(None)));
        let message = message.unwrap();
        assert_eq!(phase, api::Phase::Orphaned);
        assert!(!message.contains("spec.volumeName"), "{message}");
        assert!(message.contains(&format!("{}=true", crate::restore_approval())), "{message}");
    }

    #[test]
    fn orphaned_volume_whose_directory_is_gone_is_lost_not_given_an_empty_one() {
        let orphan = brought_back(volume(Some(api::Phase::Orphaned)));
        assert_eq!(plan(&orphan, Some(&pool(api::PoolState::Ready)), false), Action::MarkLost);
    }

    #[test]
    fn agent_makes_a_pass_when_a_volume_it_brought_back_gets_its_persistent_volume() {
        let mut seen = HashMap::new();
        let mut orphan = brought_back(volume(Some(api::Phase::Orphaned)));
        assert!(worth_a_pass(&mut seen, &watcher::Event::Apply(orphan.clone())));
        assert!(!worth_a_pass(&mut seen, &watcher::Event::Apply(orphan.clone())));
        // The mark is gone: the phase is for the agent to write anew.
        orphan.metadata.labels = None;
        assert!(worth_a_pass(&mut seen, &watcher::Event::Apply(orphan.clone())));
    }

    fn at(text: &str) -> Time {
        Time(text.parse().unwrap())
    }

    /// The condition an agent writes of `volume` when it has brought it to `phase`, or could
    /// not look at it (`waiting`).
    fn condition(
        volume: &api::LocalPathVolume,
        pool: api::PoolState,
        phase: api::Phase,
        waiting: bool,
    ) -> (String, String) {
        let ready = readiness(volume, Some(&pool_in(pool)), phase, waiting, None, at("2026-11-27T10:00:00Z"));
        assert_eq!(ready.type_, "Ready");
        (ready.status, ready.reason)
    }

    fn pool_in(state: api::PoolState) -> api::PoolStatus {
        api::PoolStatus { state, ..pool(api::PoolState::Ready) }
    }

    fn told(status: &str, reason: &str) -> (String, String) {
        (status.to_string(), reason.to_string())
    }

    #[test]
    fn condition_says_in_a_word_what_the_phase_and_its_message_say() {
        let plain = volume(None);
        assert_eq!(condition(&plain, api::PoolState::Ready, api::Phase::Ready, false), told("True", "Provisioned"));
        assert_eq!(condition(&plain, api::PoolState::Ready, api::Phase::Lost, false), told("False", "DirectoryLost"));
        assert_eq!(
            condition(&plain, api::PoolState::Ready, api::Phase::Orphaned, false),
            told("False", "AwaitingApproval")
        );
        // The agent could not make the directory.
        assert_eq!(
            condition(&plain, api::PoolState::Missing, api::Phase::Pending, true),
            told("False", "PoolNotReady")
        );
        let mut malformed = volume(None);
        malformed.spec.dir_mode = "rwx".into();
        assert_eq!(
            condition(&malformed, api::PoolState::Ready, api::Phase::Pending, true),
            told("False", "InvalidDirMode")
        );
        assert_eq!(
            condition(&plain, api::PoolState::Ready, api::Phase::Pending, true),
            told("False", "CopyIncomplete")
        );
    }

    #[test]
    fn condition_of_a_volume_the_agent_cannot_look_at_is_unknown() {
        // The pool has failed its checks: the phase stays what it was, and that is all that is known.
        for phase in [api::Phase::Ready, api::Phase::Lost, api::Phase::Orphaned] {
            let was = volume(Some(phase));
            assert_eq!(
                condition(&was, api::PoolState::NoQuota, phase, true),
                told("Unknown", "PoolNotReady"),
                "{phase:?}"
            );
        }
        let node_without_the_pool =
            readiness(&volume(None), None, api::Phase::Pending, true, None, at("2026-11-27T10:00:00Z"));
        assert_eq!(
            (node_without_the_pool.status.as_str(), node_without_the_pool.reason.as_str()),
            ("False", "PoolNotReady")
        );
    }

    #[test]
    fn condition_names_the_generation_it_is_about_and_carries_the_message() {
        let mut resized = volume(Some(api::Phase::Ready));
        resized.metadata.generation = Some(7);
        let ready = readiness(
            &resized,
            Some(&pool(api::PoolState::Ready)),
            api::Phase::Ready,
            false,
            None,
            at("2026-11-27T10:00:00Z"),
        );
        assert_eq!((ready.observed_generation, ready.message.as_str()), (Some(7), ""));
        let why = "pool default at /mnt/default is Missing";
        let waiting = readiness(
            &resized,
            Some(&pool_in(api::PoolState::Missing)),
            api::Phase::Ready,
            true,
            Some(why),
            at("2026-11-27T10:00:00Z"),
        );
        assert_eq!((waiting.observed_generation, waiting.message.as_str()), (Some(7), why));
    }

    #[test]
    fn condition_keeps_the_time_of_its_last_change_while_its_status_stays() {
        let (first, later, much_later) =
            (at("2026-11-27T10:00:00Z"), at("2026-11-27T10:05:00Z"), at("2026-11-27T11:00:00Z"));
        let ready_pool = pool(api::PoolState::Ready);
        let mut seen = volume(Some(api::Phase::Ready));
        let report = |seen: &api::LocalPathVolume, phase: api::Phase, waiting: bool, now: &Time| {
            readiness(seen, Some(&ready_pool), phase, waiting, None, now.clone())
        };
        let became_ready = report(&seen, api::Phase::Ready, false, &first);
        assert_eq!(became_ready.last_transition_time, first);
        seen.status.as_mut().unwrap().conditions = vec![became_ready];

        // Resized: another generation, the same status.
        seen.metadata.generation = Some(2);
        let still_ready = report(&seen, api::Phase::Ready, false, &later);
        assert_eq!((still_ready.observed_generation, &still_ready.last_transition_time), (Some(2), &first));
        seen.status.as_mut().unwrap().conditions = vec![still_ready];

        let lost = report(&seen, api::Phase::Lost, false, &much_later);
        assert_eq!((lost.status.as_str(), &lost.last_transition_time), ("False", &much_later));
    }

    #[test]
    fn copy_is_kept_on_the_node_a_copy_operation_made_it_for_its_time() {
        use crate::api::testing;
        let spec = serde_json::json!({"pool": "default", "sizeBytes": 1, "node": "a", "dirMode": "0770"});
        let mut volume = api::LocalPathVolume::new("pv-1", serde_json::from_value(spec).unwrap());
        volume.metadata.generation = Some(3);
        volume.status = Some(api::LocalPathVolumeStatus { node: Some("a".into()), ..Default::default() });
        let copy = testing::operation("pv-1-copy", api::OperationType::Copy, "b", "m-1", "pv-1", 3, "a");
        let kept = |operations: Vec<api::LocalCSIAgentOperation>, node: &str, now: u64| {
            let operations: Vec<Arc<api::LocalCSIAgentOperation>> = operations.into_iter().map(Arc::new).collect();
            kept_copy(&volume, node, &operations, now)
        };
        assert!(kept(vec![copy.clone()], "b", 0), "while it is made");
        assert!(!kept(vec![copy.clone()], "c", 0), "on another node");
        let complete = testing::reported(copy.clone(), api::TransferState::Copied, Some(1_000));
        assert!(kept(vec![complete.clone()], "b", 1_599));
        assert!(!kept(vec![complete.clone()], "b", 1_600), "it has waited its time");
        let cancel = testing::operation("pv-1-cancel", api::OperationType::Cancel, "b", "m-1", "pv-1", 3, "");
        assert!(!kept(vec![complete, cancel], "b", 1_100), "called off");
        let resized = testing::operation("pv-1-copy", api::OperationType::Copy, "b", "m-1", "pv-1", 2, "a");
        assert!(!kept(vec![resized], "b", 0), "a copy of the volume before it changed");
    }

    #[test]
    fn copy_of_a_volume_that_is_to_change_its_storage_class_is_kept_in_the_pool_it_is_made_in() {
        use crate::api::testing;
        let spec = serde_json::json!({"pool": "default", "sizeBytes": 1, "node": "a", "dirMode": "0770"});
        let mut volume = api::LocalPathVolume::new("pv-1", serde_json::from_value(spec).unwrap());
        volume.metadata.generation = Some(3);
        volume.status = Some(api::LocalPathVolumeStatus { node: Some("a".into()), ..Default::default() });
        let mut copy = testing::operation("pv-1-copy", api::OperationType::Copy, "a", "m-1", "pv-1", 3, "a");
        let becomes = api::LocalPathVolumeSpec { pool: "fast".into(), ..volume.spec.clone() };
        copy.spec.copy.as_mut().unwrap().description = Some(becomes);
        let warm = |operations: Vec<api::LocalCSIAgentOperation>, node: &str, pool: &str, now: u64| {
            let operations: Vec<Arc<api::LocalCSIAgentOperation>> = operations.into_iter().map(Arc::new).collect();
            copied_into(&volume, node, pool, &operations, now)
        };
        assert!(warm(vec![copy.clone()], "a", "fast", 0), "where the volume is to be");
        assert!(!warm(vec![copy.clone()], "a", "default", 0), "not where it is");
        assert!(!warm(vec![copy.clone()], "b", "fast", 0), "not on another node");
        let complete = testing::reported(copy.clone(), api::TransferState::Copied, Some(1_000));
        assert!(warm(vec![complete.clone()], "a", "fast", 1_599));
        assert!(!warm(vec![complete.clone()], "a", "fast", 1_600), "it has waited its time");
        let cancel = testing::operation("pv-1-cancel", api::OperationType::Cancel, "a", "m-1", "pv-1", 3, "");
        assert!(!warm(vec![complete, cancel], "a", "fast", 1_100), "called off");
        // A copy between nodes is made in the pool the volume has.
        let plain = testing::operation("pv-1-copy", api::OperationType::Copy, "a", "m-1", "pv-1", 3, "b");
        assert!(!warm(vec![plain], "a", "default", 0));
    }

    #[test]
    fn data_is_put_away_for_its_copy_only_when_it_is_older_than_the_record() {
        let data = |moves: u64| {
            let spec = serde_json::json!({"pool": "thin", "sizeBytes": 1 << 30, "node": "a", "dirMode": "0750"});
            api::Passport { name: "pv-1".into(), spec: serde_json::from_value(spec).unwrap(), moves }
        };
        // Handed over to its copy: the record has one move more than the data of before.
        assert_eq!(age(Some(&data(2)), 3), Standing::Older);
        // Called back: the record was never handed over, and the data is the volume.
        assert_eq!(age(Some(&data(3)), 3), Standing::NotOlder);
        // Ahead of the record, as after a restore of the cluster from a backup: the volume too.
        assert_eq!(age(Some(&data(4)), 3), Standing::NotOlder);
        // Data that does not say what it is: neither put away, nor a reason to remove a copy.
        assert_eq!(age(None, 3), Standing::Unknown);
        assert_eq!(age(None, 0), Standing::Unknown);
    }
}
