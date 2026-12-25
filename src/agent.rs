//! The agent of a storage node. It makes the volume directories in the pools of this node match the
//! `LocalPathVolume` objects whose data is on this node. It also reports the pools of the node in
//! the `LocalPathNode` object.
//!
//! The agent never deletes data when it is in doubt. If a volume directory has no
//! `LocalPathVolume`, the agent restores the volume from the directory. If the directory of a
//! volume is missing, the agent marks the volume as lost and does not create a new empty directory.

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

/// How often the agent makes a pass and reads the usage of the volumes again when nothing changes.
const RESYNC: Duration = Duration::from_secs(30);

/// How often the agent reports the node when nothing changes. The controller also uses this report
/// as the heartbeat of the agent.
const REPORT: Duration = Duration::from_secs(30);

/// What the agent does with one volume.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    /// Create the volume directory if it is missing, and apply the limits.
    Ensure { limits: quota::Limits, mode: u32 },
    /// Remove the directory and release the volume (see `Agent::release`).
    Remove,
    /// Move the directory to the trash for `grace_seconds` seconds and release the volume.
    Trash { grace_seconds: u64 },
    /// The volume was ready, but its directory is missing. The agent marks the volume as lost. It
    /// must not create an empty directory in its place.
    MarkLost,
    /// The agent can do nothing now. The reason is written to the status.
    Wait(String),
}

/// Decides what to do with `volume`, whose data is on this node. `pool` is the status of the pool
/// of the volume, or `None` if this node has no such pool. `exists` says whether the volume
/// directory exists.
pub fn plan(volume: &api::LocalPathVolume, pool: Option<&api::PoolStatus>, exists: bool) -> Action {
    let Some(pool) = pool else {
        return Action::Wait(format!("this node has no pool {}", volume.spec.pool));
    };
    if pool.state != api::PoolState::Ready {
        // The agent never writes to a pool that failed its checks, not even to delete a volume.
        return Action::Wait(format!("pool {} at {} is {:?}", pool.name, pool.path, pool.state));
    }
    if volume.metadata.deletion_timestamp.is_some() {
        return match volume.spec.delete_grace_seconds {
            0 => Action::Remove,
            grace_seconds => Action::Trash { grace_seconds },
        };
    }
    // A volume that was handed over at least once (`status.moves` > 0) has data somewhere, whatever
    // its phase is.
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

/// Returns whether `fresh`, just read from the API server, is the same object as `cached`, the
/// volume from the cache of the agent. They are the same when both have the same uid.
///
/// The cache can be stale. A volume that the cache shows as marked for deletion may already be
/// released (the controller decided that its node had left the cluster). A new volume with the same
/// name may also have replaced it. If the agent acted on the stale object, it would remove data
/// that must be kept.
pub fn still_the_same(cached: &api::LocalPathVolume, fresh: Option<&api::LocalPathVolume>) -> bool {
    fresh.is_some_and(|fresh| fresh.metadata.uid.is_some() && fresh.metadata.uid == cached.metadata.uid)
}

/// Returns how many bytes the volumes can still write within their sizes. A volume whose usage is
/// not known yet (it was not measured) counts as empty.
pub fn unclaimed_bytes<'a>(volumes: impl IntoIterator<Item = &'a api::LocalPathVolume>) -> u64 {
    volumes
        .into_iter()
        .map(|v| v.spec.size_bytes.saturating_sub(v.status.as_ref().and_then(|s| s.used_bytes).unwrap_or(0)))
        .sum()
}

/// Returns how many bytes the trash of `pool` must leave free for the volumes of the pool: what the
/// volumes can still write.
///
/// For a pool without quota the result is 0. Such a pool does not measure what a volume has written
/// or what a trash entry holds, so every volume would count as empty. If the filesystem had less
/// free space than the sum of the volume sizes, the agent would remove the whole trash, entry by
/// entry, without knowing whether that frees anything. Nothing shows that the trash takes space
/// that the volumes need, so the trash is kept until it expires.
pub fn room_owed<'a>(pool: &config::Pool, volumes: impl IntoIterator<Item = &'a api::LocalPathVolume>) -> u64 {
    if pool.quota { unclaimed_bytes(volumes) } else { 0 }
}

/// Returns how many bytes the trash of a pool must leave free.
///
/// `owed` is what the volumes of the pool can still write. If the pool reports how full it is (see
/// [`backend::Fill`]), the result is also at least the part of `capacity_bytes` above
/// `limits.short_of_data`, so that the pool does not become short of data. If the pool is short of
/// metadata, the result is `u64::MAX` and the whole trash is removed: nothing says how much
/// metadata a trash entry holds.
pub fn room_kept_by(limits: &config::FillLimits, fill: Option<&backend::Fill>, capacity_bytes: u64, owed: u64) -> u64 {
    let Some(fill) = fill else { return owed };
    if fill.short_by(limits) == Some(backend::Lack::Metadata) {
        return u64::MAX;
    }
    let reserve = (100.0 - limits.short_of_data) / 100.0;
    owed.max((capacity_bytes as f64 * reserve).ceil() as u64)
}

/// [`room_kept_by`] with the default limits, for a pool whose configuration sets none.
pub fn room_kept(fill: Option<&backend::Fill>, capacity_bytes: u64, owed: u64) -> u64 {
    room_kept_by(&config::FillLimits::default(), fill, capacity_bytes, owed)
}

/// Returns whether the agent keeps the snapshots of a volume in its pool.
///
/// The snapshots stay while a copy is made from them (`copied`, see [`copied_from`]). There is one
/// exception: the pool is full and the volume is in use. A snapshot of a volume in use takes one
/// more block of the pool for every block that the volume overwrites. A snapshot of a volume that
/// is not mounted does not grow.
pub fn snapshots_stay(copied: bool, pool_is_full: bool, in_use: bool) -> bool {
    copied && !(pool_is_full && in_use)
}

/// Returns whether a `Copy` operation keeps a copy of `volume` on `node`. The operation must copy
/// the volume as it is now and must not be cancelled. Its copy must be either incomplete or
/// completed less than `retainForSeconds` ago.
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

/// How the data that a pool holds under the name of a volume relates to the `LocalPathVolume`
/// object. The agent compares `moves` in the passport of the data with `status.moves` of the
/// object. Every hand over adds one to `status.moves`, so the data from before the hand over has a
/// smaller number.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    /// The data is from before the last hand over. The agent moves it to the trash, and a complete
    /// copy next to it in the same pool becomes the volume.
    Older,
    /// The data is the volume. A copy next to it in the same pool was made for a change that was
    /// cancelled, and the agent removes the copy.
    NotOlder,
    /// The passport cannot be read. The agent moves nothing to the trash and removes nothing.
    Unknown,
}

/// Compares `passport`, the passport of the data, with `moves`, the `status.moves` of the
/// `LocalPathVolume`. See [`Standing`].
pub fn age(passport: Option<&api::Passport>, moves: u64) -> Standing {
    match passport {
        Some(passport) if passport.moves < moves => Standing::Older,
        Some(_) => Standing::NotOlder,
        None => Standing::Unknown,
    }
}

/// Returns whether a `Copy` operation keeps a copy of `volume` in `pool` on `node` for a change of
/// StorageClass. Such a copy is made in the pool that the volume will have, not in the pool that it
/// has now.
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

/// Returns whether a copy of `volume` on another node is still being made from the data on this
/// node, `node`. A pool keeps snapshots for such copies, and it needs them for that long.
///
/// `operations` are the operations of the volume. The result is `true` when one of them is:
///
/// - a `Sync` that takes the volume from this node and has not copied it yet;
/// - a `Copy` from this node whose chain is open and not cancelled, if its copy is still retained
///   or the volume is already being moved to the node of the copy (the `Sync` of that move
///   completes the copy).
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

/// Returns the phase of a volume whose directory exists and has its limits, and the status message
/// for that phase. A volume that an agent restored from a directory has the restore label. It is
/// `Orphaned` while it has the label, that is until an administrator approves it. Any other volume
/// is `Ready`.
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

/// Builds the `Ready` condition that the agent writes together with the phase of a volume. The
/// condition says the same as the phase, in the form that Kubernetes tools read: with a one-word
/// `reason` and with the generation of the volume that the condition describes.
///
/// `waiting` means that the agent could not act on the volume this time, and `message` says why.
/// The phase is then the phase that the volume had before. If that phase is `Ready`, `Orphaned` or
/// `Lost`, the agent cannot tell whether it still holds, so the status of the condition is
/// `Unknown`.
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
        // In all remaining cases the agent waits: a volume is `Pending` only while the agent waits.
        _ if pool.is_none_or(|pool| pool.state != api::PoolState::Ready) => api::REASON_POOL_NOT_READY,
        _ if volume.spec.mode().is_none() => api::REASON_INVALID_DIR_MODE,
        _ => api::REASON_COPY_INCOMPLETE,
    };
    let status = match (waiting, phase) {
        (false, api::Phase::Ready) => "True",
        (true, api::Phase::Ready | api::Phase::Orphaned | api::Phase::Lost) => "Unknown",
        _ => "False",
    };
    // `lastTransitionTime` is the time when the status last changed, not the time of the last
    // report. Keep the old time while the status stays the same.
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

/// The part of a volume that the agents act on: where the volume must be, where it is, and whether
/// it is being deleted. It does not include what an agent reports about its own volumes: the phase,
/// the applied size, the usage. It does not include a copy either: the agent reports a copy in the
/// operation of that copy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Concern {
    uid: Option<String>,
    /// `metadata.generation`. It changes with every change of the spec.
    generation: Option<i64>,
    deleting: bool,
    /// The volume was restored from a directory and is not approved yet. The phase depends on it.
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

/// Returns whether a change of a `LocalPathVolume` gives the agent something to do, so that the
/// agent must make a pass. `seen` is what the agent knew about the volumes before. The function
/// updates it.
///
/// Every agent watches every volume, and every agent reports the usage of the volumes of its node.
/// If each such report started a pass, one pod that writes would make the agents of all nodes read
/// their disks again and again. Its own agent would also report again what the previous pass had
/// just changed.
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
        // The watch lists all volumes again. A volume that is not in the new list was deleted, so
        // forget everything.
        watcher::Event::Init => {
            seen.clear();
            false
        }
        watcher::Event::InitDone => true,
    }
}

/// Examines a directory pool of the configuration on this node and returns its status. `mountinfo`
/// is the content of `/proc/self/mountinfo`.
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
        // A pool that failed its checks holds no volumes, so nothing can be allocated in it.
        if status.state == api::PoolState::Ready {
            status.allocatable_bytes = (stats.total_bytes as f64 * pool.overcommit) as u64;
        }
    }
    status
}

/// Why the agent could not act on a volume or could not report the node.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Api(#[from] kube::Error),
    #[error(transparent)]
    Disk(#[from] std::io::Error),
    /// A task that works on the disk panicked.
    #[error(transparent)]
    Task(#[from] tokio::task::JoinError),
    #[error("volume without a name")]
    Unnamed,
    #[error("volume {volume}: its pool {pool} is not on this node")]
    NoPool { volume: String, pool: String },
    #[error("the cluster has no Node {0}: its LocalPathNode is not created")]
    NoNode(String),
}

/// Builds the event that describes the state of a pool: what is wrong and how to fix it.
pub fn pool_event(pool: &api::PoolStatus) -> events::Notice {
    let (name, path) = (&pool.name, &pool.path);
    let not_ready = |note: String| events::Notice::warning("PoolNotReady", note);
    match pool.state {
        // The pool is ready, but nothing can be allocated in it: it keeps its volumes and accepts
        // no new ones.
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

/// Returns whether the space that a volume occupies shows how full the volume is. This is `false`
/// for a block volume. The space that the pool has mapped for a block volume is everything that its
/// workload ever wrote, and writes within the size of the volume do not fail.
pub fn fills(passport: Option<&api::Passport>) -> bool {
    passport.is_none_or(|passport| passport.spec.volume_mode != api::VolumeMode::Block)
}

/// Collects what is on the disks of the node for the metrics page: the pools, the volume
/// directories and the trash.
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

/// Collects, for the metrics page, how full the pools of the node are and how many of their volumes
/// have snapshots. Only the pools that report how full they are are included.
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

/// Runs [`pools`] outside the threads of the async runtime. A pool on a disk that hangs must not
/// block the report of the node, the server that the kubelet calls, or the copies in progress.
async fn examine_pools(backends: &backend::Pools) -> Vec<api::PoolStatus> {
    let backends = backends.clone();
    crate::blocking(move || pools(&backends)).await
}

/// Runs `work` on the pool of `backend` outside the threads of the async runtime and returns its
/// result.
async fn on_disk<T: Send + 'static>(
    backend: &Arc<dyn backend::Backend>,
    work: impl FnOnce(&dyn backend::Backend) -> T + Send + 'static,
) -> T {
    let backend = backend.clone();
    crate::blocking(move || work(backend.as_ref())).await
}

/// Keeps the `LocalPathNode` of the node up to date until the process stops. A change of a pool is
/// reported immediately. The free space and the time of the report are reported every `REPORT`.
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
                // Without an address no agent connects to this one, so a certificate would only
                // mislead.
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
        // Read the uid of the Node every time. A Node that was deleted and registered again has a
        // new uid. A `LocalPathNode` owned by the old uid would be garbage-collected again and
        // again.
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

/// Builds the report of a node as a merge patch. The patch names every field, and an empty field is
/// `null`. A merge patch keeps the fields that it does not mention, and the serialized status omits
/// its empty fields. Without the `null`, an agent that no longer serves volumes to other agents
/// would leave its old address and certificate in the object, and the other agents would use them.
fn report_patch(status: &api::LocalPathNodeStatus) -> serde_json::Value {
    json!({"status": {
        "pools": status.pools,
        "reportedAt": status.reported_at,
        "transferAddress": status.transfer_address,
        "transferCertificate": status.transfer_certificate,
        "capabilities": status.capabilities,
    }})
}

/// Returns whether two lists of pools are equal when their free space is ignored.
fn same_but_free_space(a: &[api::PoolStatus], b: &[api::PoolStatus]) -> bool {
    let without_free_space = |pools: &[api::PoolStatus]| -> Vec<api::PoolStatus> {
        pools.iter().cloned().map(|pool| api::PoolStatus { available_bytes: 0, ..pool }).collect()
    };
    without_free_space(a) == without_free_space(b)
}

/// Builds the owner reference that makes the Node the owner of its `LocalPathNode`. When the Node
/// is deleted, Kubernetes deletes the `LocalPathNode` of that node too. Returns `None` for a Node
/// that has no name or no uid from the API server.
pub fn owner_reference(node: &Node) -> Option<OwnerReference> {
    Some(OwnerReference {
        api_version: "v1".into(),
        kind: "Node".into(),
        name: node.metadata.name.clone()?,
        uid: node.metadata.uid.clone()?,
        // The Node is not a controller of the object, and the deletion of the Node does not wait
        // for the deletion of the `LocalPathNode`.
        controller: None,
        block_owner_deletion: None,
    })
}

/// How the agent exchanges volume data with the agents of other nodes.
pub struct Transport {
    /// The address, `host:port`, where this agent serves volumes to other agents. `None` when it
    /// does not serve them.
    pub address: Option<String>,
    pub identity: Arc<tls::Identity>,
    /// The path of the rsync binary.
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

    /// Runs the agent until the process stops.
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
        // Watch the `LocalCSIAgentOperation` objects of this node. The controller creates them to
        // ask this agent for a copy.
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
                        // A report of this agent changes only the status of an operation. So an
                        // update of an operation that has a status does not start a pass.
                        Ok(watcher::Event::Apply(o)) if o.status.is_some() => {}
                        Ok(_) => changed.notify_one(),
                        Err(e) => tracing::warn!(error = %e, "watch of LocalCSIAgentOperations failed, retrying"),
                    }
                }
            }
        });
        // `wait_until_ready` fails only when the writer is dropped. The writers live in tasks that
        // never end, so the results are ignored.
        let _ = store.wait_until_ready().await;
        let _ = operations.wait_until_ready().await;
        // The report runs in its own task: a long removal of a volume in the main loop must not
        // delay the report and make the node look dead.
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
        // Directories that the agent could not restore or could not move to the trash. The agent
        // warns about each of them once.
        let mut unreadable: HashSet<String> = HashSet::new();
        let mut measured: Option<Instant> = None;
        loop {
            // The usage changes with every write of a pod. The agent reads and reports it once per
            // `RESYNC`, not on every pass, because one pass can follow another immediately.
            let measure = measured.is_none_or(|at| at.elapsed() >= RESYNC);
            if measure {
                measured = Some(Instant::now());
            }
            let pools = examine_pools(&self.pools).await;
            let all = store.state();
            let busy = |name: &str| receiver.as_ref().is_some_and(|r| r.busy(name));
            for volume in all.iter().filter(|v| v.data_node() == self.node) {
                let name = volume.metadata.name.as_deref().unwrap_or_default();
                // A task is still writing a copy of the volume on this node. The agent does not
                // touch the directories of the volume until the task has stopped.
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
                // This runs before the copies are started (`receiver.sync` below). When a volume
                // returns to this node, the new copy starts from the old copy that this node kept.
                // So the old copy must be in the trash first.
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
            // The copy also stays while the volume is being moved to this node (`moving::sent`). A
            // migration sets `spec.node` to this node after its `Copy`. That changes the generation
            // of the volume, so the `Copy` no longer matches the volume. The copy must stay: the
            // `Sync` that follows starts from it.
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
                // Count the space for the volumes whose data is in this pool, for the volumes that
                // are being moved to it, and for the copies that are kept in it.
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
                // If the pool reports how full it is, use that value: it is fresher than `status`,
                // because the pass has worked on the volumes since the pools were examined.
                let available = fill.map(|fill| fill.data_available_bytes(status.capacity_bytes));
                if let Err(e) = self.empty_trash(backend, available.unwrap_or(status.available_bytes), room).await {
                    metrics::count(&self.counters.reconcile_errors);
                    tracing::warn!(pool = %pool.name, error = %e, "cannot empty the trash");
                }
                // This runs after the trash is emptied. If the pool is still full then, the agent
                // also removes snapshots.
                if let Err(e) = self.forget_snapshots(backend).await {
                    metrics::count(&self.counters.reconcile_errors);
                    tracing::warn!(pool = %pool.name, error = %e, "cannot remove the snapshots no copy is made of");
                }
            }
            // A separate task reports the node, so a pass that never ends is visible only through
            // this timestamp.
            self.counters.last_pass.mark();
            let _ = tokio::time::timeout(RESYNC, changed.notified()).await;
        }
    }

    /// Releases a volume whose data is no longer on the node: removes the finalizer of the driver
    /// from it. `volume` must be the object that was just read from the API server. If its
    /// finalizers have changed since then, the patch fails, and the next pass tries again.
    async fn release(&self, volume: &api::LocalPathVolume) -> Result<(), kube::Error> {
        let Some(patch) = volume.without_finalizer() else { return Ok(()) };
        self.volumes.patch(&volume.name_any(), &PatchParams::default(), &Patch::Json::<()>(patch)).await?;
        Ok(())
    }

    /// Makes the directory of `volume` match the object, and reports the result in the status of
    /// the volume. `measure` says whether this pass reads the usage again.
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
            // The volume is changing its StorageClass, and the last pass of its copy is complete.
            // The controller now either hands the volume over to the copy or cancels the change,
            // and the object shows which of the two only a moment later. If the agent ran `ensure`
            // on the data now, it would write a passport from an object that may be stale. So skip
            // this pass.
            return Ok(());
        }
        // While a volume is changing its StorageClass, the agent keeps its data as the old
        // description (`status.from`) says.
        let kept = volume.as_kept();
        let volume: &api::LocalPathVolume = &kept;
        let pool = self.pools.get(&volume.spec.pool).filter(|backend| backend.valid_name(&name));
        let pool_state = pools.iter().find(|p| p.name == volume.spec.pool);
        let usable = pool.filter(|_| pool_state.is_some_and(|p| p.state == api::PoolState::Ready));
        // The agent never looks inside a pool that is not ready. If a ready pool cannot be read,
        // the error ends this pass for the volume. In both cases the volume is not marked lost.
        let mut exists = match usable {
            Some(pool) => on_disk(pool, with(&name, |b, n| b.exists(n))).await?,
            None => false,
        };
        if let Some(pool) = usable.filter(|_| !exists && volume.metadata.deletion_timestamp.is_none())
            && on_disk(pool, with(&name, |b, n| b.arrived(n))).await?
        {
            // The volume was handed over to this node, and its complete copy waits in `incoming`.
            // The copy becomes the volume.
            let read = self.volumes.get_opt(&name).await?;
            let Some(read) = read.filter(|read| still_the_same(volume, Some(read))) else { return Ok(()) };
            // The copy becomes the volume only if the fresh object says so: the data is on this
            // node and in this pool, and the volume is not changing its StorageClass.
            if read.data_node() != self.node || read.changing().is_some() || read.spec.pool != volume.spec.pool {
                return Ok(());
            }
            // First move the old data of the volume, from before the change of StorageClass, to the
            // trash. The old data and the copy may need the same name.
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
            // A complete copy is next to the volume in the same thin pool: the volume got another
            // filesystem there. The copy becomes the volume under the same conditions as above,
            // after the old data is moved to the trash. The old data is older than the object by
            // its passport (`moves`). If the data is not older, the copy was made for a change that
            // was cancelled. Such a copy is removed together with the `Cancel` of that change.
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
            // This was never seen in practice: the volume was handed over to this node while its
            // copy was being made again.
            action = Action::Wait(format!(
                "the copy of the volume on node {} was not completed: look into incoming/{name} of pool {}",
                self.node, volume.spec.pool
            ));
        }
        // Before the agent removes data or creates a directory, it reads the volume from the API
        // server and checks the cached object against it.
        let fresh;
        let mut volume = volume;
        if matches!(action, Action::Remove | Action::Trash { .. })
            || (matches!(action, Action::Ensure { .. }) && !exists)
        {
            match self.volumes.get_opt(&name).await? {
                // The fresh object already names another pool for the data. Do nothing now: the
                // pass that sees this object in the cache acts on it.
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
            // Not reachable through `plan`: it returns `Wait` for a volume whose pool is not on the
            // node.
            (Action::Ensure { .. } | Action::Remove | Action::Trash { .. }, None) => {
                return Err(Error::NoPool { volume: name, pool: volume.spec.pool.clone() });
            }
        };

        let in_place = matches!(phase, api::Phase::Ready | api::Phase::Orphaned);
        let capacity_bytes = if in_place { Some(volume.spec.size_bytes) } else { current.capacity_bytes };
        // Only a pool that limits the number of files counts them. For any other pool `usedInodes`
        // is not reported: a zero would say that the volume is empty.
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
            // A merge patch replaces the whole list of conditions, so the patch includes the
            // conditions of other types unchanged.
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
    /// Restores volumes that have a directory in the pool but no `LocalPathVolume`. This happens
    /// when the node was out of the cluster while its volume was deleted, when the object was
    /// removed by force, or when etcd was restored from an older backup. The agent creates the
    /// object from the passport and puts the restore label on it.
    async fn adopt_orphans(
        &self,
        backend: &Arc<dyn backend::Backend>,
        known: &HashSet<&str>,
        unreadable: &mut HashSet<String>,
    ) -> Result<(), Error> {
        let pool = backend.pool();
        for name in on_disk(backend, |b| b.list()).await?.into_iter().filter(|n| !known.contains(n.as_str())) {
            // The cache can be stale. Only the API server can confirm that the volume does not
            // exist.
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
                // Keep `moves` from the passport in the status. This number tells this copy from an
                // older copy that another node may still have.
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

    /// Retires the old copies of volumes whose data is now elsewhere. A volume that has moved to
    /// another node leaves its old copy on this node. The agent moves that copy to the trash for
    /// `transfer.keep_source_seconds`, or removes it when that is 0. In the trash the copy is a way
    /// back, and the start of the next copy if the volume returns to this node.
    async fn retire_copies(
        &self,
        backend: &Arc<dyn backend::Backend>,
        all: &[Arc<api::LocalPathVolume>],
        complained: &mut HashSet<String>,
    ) -> Result<(), Error> {
        let pool = backend.pool();
        // `elsewhere` is true when the data of the volume is on another node, or on this node in
        // another pool. A volume that has changed its StorageClass leaves its old data in its old
        // pool. Two pools with the same path are one directory, and the data in it is the volume.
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
            // Of two copies, the one with fewer `moves` is the older one. If the copy here is not
            // older than the `LocalPathVolume` object, the state of the cluster was probably rolled
            // back. The agent leaves such a copy in place and warns about it once.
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

    /// Moves the old data of `volume` in the other pools of this node to the trash. `volume` was
    /// handed over to its copy in `pool` of this node after a change of StorageClass. The old data
    /// is the data from before the change: its passport has fewer `moves` than the object. It is
    /// kept in the trash in the same way as the copy that a move to another node leaves behind.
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

    /// Retires the data that pool `other` holds under the name of `volume`, if its passport has
    /// fewer `moves` than the object. This is the data from before a change of StorageClass that
    /// ended in `pool`. The data is moved to the trash for `transfer.keep_source_seconds`, or
    /// removed when that is 0. Returns `true` if the data was retired, and `false` if it is not
    /// older or its passport cannot be read.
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

    /// Removes the received copies that nobody needs. This is the case when the volume is now being
    /// moved to another node, when its move to this node was cancelled, or when the volume was
    /// deleted, and no `Copy` operation keeps the copy (see [`kept_copy`]).
    async fn clear_incoming(
        &self,
        backend: &Arc<dyn backend::Backend>,
        all: &[Arc<api::LocalPathVolume>],
        busy: &impl Fn(&str) -> bool,
        kept: &impl Fn(&api::LocalPathVolume) -> bool,
        warm: &impl Fn(&api::LocalPathVolume) -> bool,
    ) -> Result<(), Error> {
        let pool = backend.pool();
        // A copy is needed in three cases: the volume is being moved to this node; the volume was
        // handed over to this node and the copy has not become the volume yet; a `Copy` operation
        // keeps the copy. The copy is in the pool of the volume. For a volume that is about to
        // change its StorageClass, it is in the pool that the volume will have (`warm`).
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
            // `beside`: the copy is next to the volume, in the same pool. This is the copy of a
            // volume that gets another filesystem in that pool.
            let beside = on_disk(backend, with(&name, |b, n| b.exists(n))).await?;
            if cached.is_some_and(|v| needed(v)) && !beside {
                continue;
            }
            // The cache can be stale. Before the agent removes data, it reads the volume from the
            // API server.
            if let Some(fresh) = self.volumes.get_opt(&name).await?.filter(|fresh| needed(fresh)) {
                // The volume still needs a copy by `needed`. The copy is removed anyway in one
                // case: it is next to the volume, nothing waits for it (no change of StorageClass,
                // no `Copy`, no move), and the volume next to it is not older than the object. Then
                // that data is the volume, and the change that the copy was made for was cancelled,
                // with or without a `Cancel` operation. In every other case the copy stays.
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

    /// Removes the snapshots of volumes in a pool that keeps its volumes as block devices, when no
    /// copy on another node is made from them any more (see [`copied_from`]). A snapshot holds
    /// every block that the volume has changed since the snapshot was taken. So in a full pool the
    /// agent also removes the snapshots of the volumes in use, and the copies that were made from
    /// them start again (see [`snapshots_stay`]).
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
        // Read how full the pool is now, not at the start of the pass: the trash was emptied in
        // between. If the pool cannot be read, it is not treated as full.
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
            // This agent does not watch the operations of other nodes, and the volume may have
            // changed a moment ago. So the agent reads both from the API server. Only a volume that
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
            // A snapshot that a stream still has open is not removed. The next pass tries again,
            // and the snapshots of the other volumes do not wait for it.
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

    /// Removes the expired entries from the trash of the pool. It removes more entries when the
    /// volumes need the space.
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

/// Wraps `work`, which takes a backend and the name of a volume, into a closure for [`on_disk`].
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
        // `here` is the volume on node a, where this agent runs. `sent` is the same volume with
        // `spec.node` set to node b.
        let mut here = volume(Some(api::Phase::Ready));
        here.metadata.generation = Some(1);
        let mut sent = here.clone();
        (sent.spec.node, sent.metadata.generation) = ("b".into(), Some(2));
        let copied = |volume: &api::LocalPathVolume, operations: &[api::LocalCSIAgentOperation], now: u64| {
            copied_from(Some(volume), "a", operations, now)
        };
        assert!(!copied(&here, &[], 0), "nobody copies the volume");

        // A migration copies the volume to node b while its pod is running.
        let copy = operation("copy", Copy, "b", "m-1", "pv-1", 1, "a");
        assert!(copied(&here, std::slice::from_ref(&copy), 0));
        assert!(copied(&here, &[reported(copy.clone(), Copying, None)], 0));
        assert!(!copied_from(None, "a", std::slice::from_ref(&copy), 0), "the volume is gone");
        // The copy is complete. It is retained for the 600 seconds that its operation sets.
        let complete = reported(copy.clone(), Copied, Some(100));
        assert!(copied(&here, std::slice::from_ref(&complete), 699));
        assert!(!copied(&here, std::slice::from_ref(&complete), 700), "the node that has the copy removes it");
        // The copy is needed longer when the volume is being moved to node b by then: the last pass
        // starts from the copy.
        assert!(copied(&sent, std::slice::from_ref(&complete), 700));
        let sync = operation("sync", Sync, "b", "m-1", "pv-1", 2, "a");
        assert!(copied(&sent, &[complete.clone(), sync.clone()], 700));
        // The last pass is done. The chain is closed, whether the volume is handed over or not.
        let chain = [complete.clone(), reported(sync, Copied, Some(800))];
        assert!(!copied(&sent, &chain, 800));
        let mut moved = sent.clone();
        moved.status.as_mut().unwrap().node = Some("b".into());
        assert!(!copied(&moved, &chain, 800));

        // The migration is cancelled, whether its `Cancel` is done or not.
        let cancel = operation("cancel", Cancel, "b", "m-1", "pv-1", 1, "");
        assert!(!copied(&here, &[copy.clone(), cancel.clone()], 0));
        assert!(!copied(&here, &[copy.clone(), reported(cancel, Completed, Some(1))], 0));
        // A `Cancel` of another client does not affect the copy.
        let other = operation("cancel", Cancel, "b", "m-2", "pv-1", 1, "");
        assert!(copied(&here, &[copy.clone(), other], 0));
        // A copy whose source is another node (c) is made from the snapshots on that node.
        let elsewhere = operation("copy", Copy, "b", "m-1", "pv-1", 1, "c");
        assert!(!copied(&here, &[elsewhere], 0));
        let unrelated = operation("copy", Copy, "b", "m-1", "pv-2", 1, "a");
        assert!(!copied(&here, &[unrelated], 0));

        // A volume that follows its pod has one `Sync`, for the volume as it is now.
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
        // This is how a resize reaches the quota: the directory exists, and the size in the spec
        // has changed.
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
        // The volume was released while the agent was not running: the object no longer exists.
        assert!(!still_the_same(&cached, None));
        // A new volume has the same name.
        let mut replacement = volume(None);
        replacement.metadata.uid = Some("two".into());
        assert!(!still_the_same(&cached, Some(&replacement)));
        // Objects that were never stored in the API server have no uid, so they prove nothing.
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

        // These are the changes that the agent of the volume reports while a pod writes.
        let status = volume.status.as_mut().unwrap();
        (status.used_bytes, status.capacity_bytes, status.reported_by) = (Some(GIB), Some(10 * GIB), Some("a".into()));
        assert!(!news(&volume));
        volume.status.as_mut().unwrap().used_bytes = Some(2 * GIB);
        assert!(!news(&volume));
        volume.status.as_mut().unwrap().attached_node = Some("a".into());
        assert!(!news(&volume), "which node uses the volume changes nothing on the disks");

        // The spec has changed: a resize, or `spec.node` names another node.
        volume.metadata.generation = Some(2);
        assert!(news(&volume));
        let status = volume.status.as_mut().unwrap();
        (status.node, status.moves) = (Some("b".into()), 1);
        assert!(news(&volume), "the volume is handed over");
        let volume = deleted(volume);
        assert!(news(&volume), "the volume is marked for deletion");

        assert!(worth_a_pass(&mut seen, &watcher::Event::Delete(volume.clone())));
        assert!(worth_a_pass(&mut seen, &watcher::Event::Apply(volume.clone())), "a volume that was gone is new");
        // After the watch breaks, all volumes are listed again. A deleted volume is not in the new
        // list.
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
        // A state that only a newer agent knows is not treated as a pool that holds volumes.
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
        // The patch must have every field of the status. This fails when a field is added to the
        // status and forgotten in `report_patch`.
        let patch = report_patch(&serving);
        assert_eq!(patch["status"], serde_json::to_value(&serving).unwrap());

        // The agent was started again without an address. A `null` in a merge patch removes the
        // field.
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
        // The grace period has no effect on a volume that is not being deleted.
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
        // A pool without quota does not measure what its volumes have written.
        let unmeasured = [volume(Some(api::Phase::Ready)), volume(Some(api::Phase::Ready))];
        assert_eq!(room_owed(&accounted, &unmeasured), 20 * GIB);
        assert_eq!(room_owed(&plain, &unmeasured), 0);

        // The filesystem has less free space than the sum of the volume sizes. With quota this
        // means that the trash takes space that the volumes need. Without quota nothing shows that,
        // so an entry that has not expired stays.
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
        // With `short_of_data: 70`, 30% of the pool is kept free, not 10%.
        assert_eq!(room_kept_by(&limits, Some(&fill(50.0, 10.0)), 100 * GIB, 0), 30 * GIB);
        assert_eq!(room_kept_by(&limits, Some(&fill(50.0, 10.0)), 100 * GIB, 40 * GIB), 40 * GIB);
        // The pool is short of metadata by the configured limit (30%), so the whole trash is
        // removed. By the default limit it is not short.
        assert_eq!(room_kept_by(&limits, Some(&fill(50.0, 30.0)), 100 * GIB, 0), u64::MAX);
        assert_eq!(room_kept(Some(&fill(50.0, 30.0)), 100 * GIB, 0), 10 * GIB);
        // A pool that does not report how full it is has no limits: only `owed` counts.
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
        // A pool of 100 GiB. Its trash holds 30 GiB and 20 GiB, and no entry has expired.
        let trash = [(entry("pv-old", 5000), Some(30 * GIB)), (entry("pv-new", 6000), Some(20 * GIB))];
        let purged = |available, room| volumes::purge_candidates(&trash, 1000, available, room);

        // A pool that does not report how full it is keeps free what its volumes can still write.
        assert_eq!(room_kept(None, 100 * GIB, 3 * GIB), 3 * GIB);
        // A thin pool keeps at least 10% of itself free, however little its volumes can still
        // write.
        assert_eq!(room_kept(Some(&fill(50.0, 10.0)), 100 * GIB, 0), 10 * GIB);
        assert_eq!(room_kept(Some(&fill(50.0, 10.0)), 100 * GIB, 40 * GIB), 40 * GIB);
        // With 10% free nothing is removed. With less, the entry that expires first is removed.
        assert_eq!(purged(10 * GIB, room_kept(Some(&fill(90.0, 10.0)), 100 * GIB, 0)), []);
        assert_eq!(purged(8 * GIB, room_kept(Some(&fill(92.0, 10.0)), 100 * GIB, 0)), [entry("pv-old", 5000)]);
        // Nothing says how much metadata a trash entry holds, so the whole trash is removed.
        let all = [entry("pv-old", 5000), entry("pv-new", 6000)];
        assert_eq!(purged(80 * GIB, room_kept(Some(&fill(20.0, 60.0)), 100 * GIB, 0)), all);
    }

    #[test]
    fn snapshots_of_a_volume_in_use_go_when_its_pool_is_full() {
        // The snapshots stay while a copy is made from them. Without a copy they are removed.
        assert!(snapshots_stay(true, false, false) && snapshots_stay(true, false, true));
        assert!(!snapshots_stay(false, false, false) && !snapshots_stay(false, true, true));
        // In a full pool the snapshots of a volume in use are removed, even while a copy is made.
        assert!(!snapshots_stay(true, true, true));
        // The snapshots of a volume that is not in use do not grow, and the volume is leaving the
        // node: they stay.
        assert!(snapshots_stay(true, true, false));
    }

    #[test]
    fn what_a_block_volume_occupies_is_not_told_as_how_full_it_is() {
        let passport = |mode: &str| {
            let spec = serde_json::json!({"pool": "thin", "sizeBytes": 1 << 30, "node": "a", "dirMode": "0770", "deleteGraceSeconds": 0, "volumeMode": mode});
            api::Passport { name: "pv-1".into(), spec: serde_json::from_value(spec).unwrap(), moves: 0 }
        };
        assert!(fills(Some(&passport("Filesystem"))));
        // The alert for an almost full volume reads the metric that depends on this result.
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
        // A pool that has space again gets the `PoolReady` event, as before.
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
        // The filesystem is still measured, but nothing can be allocated in a pool that failed its
        // checks.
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
        // The message says what the volume waits for and which claim its directory names.
        let message = message.expect("an orphaned volume says what it waits for");
        assert!(message.contains("infra/storage-postgres-0"), "{message}");
        assert!(message.contains(&format!("{}=true", crate::restore_approval())), "{message}");
        // The claim cannot request the volume: only an administrator can approve it.
        assert!(!message.contains("spec.volumeName"), "{message}");

        // The controller removes the restore label when the volume is approved.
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
        // The restore label was removed: the agent must write the phase again.
        orphan.metadata.labels = None;
        assert!(worth_a_pass(&mut seen, &watcher::Event::Apply(orphan.clone())));
    }

    fn at(text: &str) -> Time {
        Time(text.parse().unwrap())
    }

    /// Returns the status and the reason of the condition that the agent writes for `volume` in
    /// `phase`. `waiting` means that the agent could not act on the volume.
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
        // The agent could not create the directory.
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
        // The pool failed its checks. The phase stays as it was, and the agent knows nothing more.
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

        // After a resize the generation is new and the status is the same.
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
        // A copy from another node is made in the pool that the volume has now.
        let plain = testing::operation("pv-1-copy", api::OperationType::Copy, "a", "m-1", "pv-1", 3, "b");
        assert!(!warm(vec![plain], "a", "default", 0));
    }

    #[test]
    fn data_is_put_away_for_its_copy_only_when_it_is_older_than_the_record() {
        let data = |moves: u64| {
            let spec = serde_json::json!({"pool": "thin", "sizeBytes": 1 << 30, "node": "a", "dirMode": "0750"});
            api::Passport { name: "pv-1".into(), spec: serde_json::from_value(spec).unwrap(), moves }
        };
        // The volume was handed over to its copy: the object has one more move than the old data.
        assert_eq!(age(Some(&data(2)), 3), Standing::Older);
        // The change was cancelled: the volume was never handed over, and the data is the volume.
        assert_eq!(age(Some(&data(3)), 3), Standing::NotOlder);
        // The data is ahead of the object, as after a restore of the cluster from a backup: the
        // data is the volume here too.
        assert_eq!(age(Some(&data(4)), 3), Standing::NotOlder);
        // The passport cannot be read: the data is not moved to the trash, and it is not a reason
        // to remove a copy.
        assert_eq!(age(None, 3), Standing::Unknown);
        assert_eq!(age(None, 0), Standing::Unknown);
    }
}
