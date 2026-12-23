//! The room of a pool: what its volumes leave of it, and who takes of what is left.

use tonic::Status;

use super::ControllerService;
use super::provision;
use crate::backend::thin_lvm;
use crate::{api, store};

/// Why a pool of a node takes no volumes.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Closed {
    #[error("node {node} runs no agent")]
    NoAgent { node: String },
    /// The report outlives the agent that wrote it: without a fresh one nobody is there to
    /// create a directory or to change a limit.
    #[error("the agent on node {node} has not reported for {age} seconds")]
    Silent { node: String, age: u64 },
    #[error("the agent on node {node} has not reported yet")]
    NeverReported { node: String },
    #[error("node {node} has no pool {pool}")]
    NoPool { node: String, pool: String },
    #[error("pool {pool} on node {node} is {state:?}")]
    NotReady { node: String, pool: String, state: api::PoolState },
    /// A volume travels between two pools of one kind: as files into a directory, or as blocks
    /// into a logical volume.
    #[error("pool {pool} on node {node} keeps its volumes as {there}, and the volume is {kept}")]
    OtherBackend { node: String, pool: String, there: &'static str, kept: &'static str },
    /// The volume groups of two nodes may have names of two lengths, and the name of a volume
    /// is a part of the names of its logical volumes.
    #[error(
        "pool {pool} on node {node} is in volume group {group}, where the name of volume {volume} is too long for the names of its logical volumes"
    )]
    Name { node: String, pool: String, group: String, volume: String },
}

/// Whether the pool of `volume` on the node whose agent reports `local_node` keeps its volumes
/// the way the volume is kept, and can keep a volume of that name: only then can the volume move
/// there. `Ok` also when the node reports no such pool, which [`room_in_pool`] says in its own
/// words.
pub fn fits(local_node: Option<&api::LocalPathNode>, volume: &api::LocalPathVolume) -> Result<(), Closed> {
    let pool = &volume.spec.pool;
    let pools = local_node.and_then(|node| node.status.as_ref()).map(|status| status.pools.as_slice());
    let Some(status) = pools.unwrap_or_default().iter().find(|status| status.name == *pool) else { return Ok(()) };
    let there = match status.backend {
        api::PoolBackend::Directory => "directories",
        api::PoolBackend::ThinLvm => "thin logical volumes",
        api::PoolBackend::Unknown => "something this controller does not know",
    };
    let (device, kept) = match volume.spec.is_device() {
        true => (true, "a thin logical volume"),
        false => (false, "a directory"),
    };
    let alike = match status.backend {
        api::PoolBackend::Directory => !device,
        api::PoolBackend::ThinLvm => device,
        api::PoolBackend::Unknown => false,
    };
    let node = local_node.and_then(|node| node.metadata.name.clone()).unwrap_or_default();
    if !alike {
        return Err(Closed::OtherBackend { node, pool: pool.clone(), there, kept });
    }
    if status.backend == api::PoolBackend::ThinLvm {
        // `<group>/<thin pool>`, as the agent of the node reports it.
        let group = status.path.split_once('/').map(|(group, _)| group).unwrap_or_default();
        let volume = volume.metadata.name.as_deref().unwrap_or_default();
        if !thin_lvm::valid_name(group, volume) {
            let (group, volume) = (group.to_string(), volume.to_string());
            return Err(Closed::Name { node, pool: pool.clone(), group, volume });
        }
    }
    Ok(())
}

/// [`room_in_pool`] with no operations: what is reserved for volumes in the middle of a copy is
/// not counted.
pub fn free_in_pool(
    local_node: Option<&api::LocalPathNode>,
    volumes: &[api::LocalPathVolume],
    node: &str,
    pool: &str,
    unix_now: u64,
    agent_timeout_seconds: u64,
) -> Result<u64, Closed> {
    room_in_pool(local_node, volumes, &[], node, pool, unix_now, agent_timeout_seconds)
}

/// Bytes volumes of `pool` on `node` may still take: what the agent reports as allocatable minus
/// what [`taken_in_pool`] counts. `Err` says why the pool takes no volumes.
pub fn room_in_pool(
    local_node: Option<&api::LocalPathNode>,
    volumes: &[api::LocalPathVolume],
    operations: &[api::LocalCSIAgentOperation],
    node: &str,
    pool: &str,
    unix_now: u64,
    agent_timeout_seconds: u64,
) -> Result<u64, Closed> {
    let (node, pool) = (node.to_string(), pool.to_string());
    let Some(local_node) = local_node else { return Err(Closed::NoAgent { node }) };
    let reported = local_node.status.as_ref();
    match reported.and_then(|reported| reported.report_age(unix_now)) {
        Some(age) if age <= agent_timeout_seconds => {}
        Some(age) => return Err(Closed::Silent { node, age }),
        None => return Err(Closed::NeverReported { node }),
    }
    let Some(status) = reported.and_then(|reported| reported.pools.iter().find(|p| p.name == pool)) else {
        return Err(Closed::NoPool { node, pool });
    };
    if status.state != api::PoolState::Ready {
        return Err(Closed::NotReady { node, pool, state: status.state });
    }
    let (node, pool) = (node.as_str(), pool.as_str());
    Ok(status.allocatable_bytes.saturating_sub(taken_in_pool(volumes, operations, node, pool)))
}

/// [`taken_in_pool`] with no operations.
pub fn allocated_in_pool(volumes: &[api::LocalPathVolume], node: &str, pool: &str) -> u64 {
    taken_in_pool(volumes, &[], node, pool)
}

/// Bytes of `pool` on `node` that are spoken for: the sizes of the volumes whose data is there,
/// of the ones sent there, and of the ones an open chain of operations copies there. The size
/// is the limit of the volume, not what it holds: the copy may grow to that before the chain
/// is closed.
pub fn taken_in_pool(
    volumes: &[api::LocalPathVolume],
    operations: &[api::LocalCSIAgentOperation],
    node: &str,
    pool: &str,
) -> u64 {
    let there = |v: &&api::LocalPathVolume| {
        (v.data_pool() == pool && v.data_node() == node)
            || (v.spec.pool == pool && v.spec.node == node)
            || copied_into(v, operations, node, pool)
    };
    volumes.iter().filter(there).map(|v| v.spec.size_bytes).sum()
}

/// Whether an open chain of operations copies `volume` into `pool` on `node`: the pool of the
/// volume, or for a volume that changes its StorageClass the pool it is to be in.
fn copied_into(
    volume: &api::LocalPathVolume,
    operations: &[api::LocalCSIAgentOperation],
    node: &str,
    pool: &str,
) -> bool {
    let name = volume.metadata.name.as_deref().unwrap_or_default();
    let into = |operation: &api::LocalCSIAgentOperation| {
        operation.description().map_or(volume.spec.pool == pool, |becomes| becomes.pool == pool)
    };
    operations
        .iter()
        .any(|operation| operation.spec.node == node && operation.reserves(name, operations) && into(operation))
}

/// Whether an open chain of operations copies `volume` to `node`.
pub fn copied_to(volume: &api::LocalPathVolume, operations: &[api::LocalCSIAgentOperation], node: &str) -> bool {
    let name = volume.metadata.name.as_deref().unwrap_or_default();
    operations.iter().any(|operation| operation.spec.node == node && operation.reserves(name, operations))
}

/// The nodes an open chain of operations copies `volume` to.
fn copy_targets<'a>(volume: &api::LocalPathVolume, operations: &'a [api::LocalCSIAgentOperation]) -> Vec<&'a str> {
    let name = volume.metadata.name.as_deref().unwrap_or_default();
    let mut nodes: Vec<&str> = operations
        .iter()
        .filter(|operation| operation.reserves(name, operations))
        .map(|operation| operation.spec.node.as_str())
        .collect();
    nodes.sort_unstable();
    nodes.dedup();
    nodes
}

impl<S: store::Store> ControllerService<S> {
    /// See [`free_in_pool`]; an error of the inner result says why the pool takes no volumes.
    pub(super) async fn free_bytes(&self, node: &str, pool: &str) -> Result<Result<u64, Closed>, Status> {
        let local_node = self.store.node(node).await?;
        let volumes = self.store.volumes().await?;
        let operations = self.store.operations().await?;
        let (now, timeout) = (crate::unix_now(), self.agent_timeout.as_secs());
        Ok(room_in_pool(local_node.as_ref(), &volumes, &operations, node, pool, now, timeout))
    }

    /// What `volume` may take of its pool on `node`, a node it is to move to: [`free_bytes`] of
    /// a pool that keeps its volumes the way the volume is kept.
    ///
    /// [`free_bytes`]: Self::free_bytes
    pub(super) async fn room_for(
        &self,
        node: &str,
        volume: &api::LocalPathVolume,
    ) -> Result<Result<u64, Closed>, Status> {
        if let Err(closed) = fits(self.store.node(node).await?.as_ref(), volume) {
            return Ok(Err(closed));
        }
        self.free_bytes(node, &volume.spec.pool).await
    }

    /// Makes `requested` the size of the volume, unless the volume is that large already.
    async fn grow(&self, name: &str, requested: u64) -> Result<(), Status> {
        // The size the volume has is read under the lock: what it grows by is taken of the pool.
        let _placing = self.placing.lock().await;
        // And the new one is written only if nobody has changed the volume since: of two requests
        // that read the same size the one that writes last would otherwise win, also when it
        // asks for less than the other has got.
        for _ in 0..10 {
            let volume = self.store.volume(name).await?;
            let volume = volume.ok_or_else(|| Status::not_found(format!("volume {name} does not exist")))?;
            let current = volume.spec.size_bytes;
            if requested <= current {
                return Ok(());
            }
            // A refusal here is UNAVAILABLE, not FAILED_PRECONDITION: for an expansion that one
            // means "the volume is in use, expand it offline", and the resizer stops trying
            // while a pod has the volume.
            // A volume on its way takes its size of every pool it is in: where its data is, where
            // it is sent, and where a chain of operations copies it.
            let (pool, more) = (&volume.spec.pool, requested - current);
            let operations = self.store.operations().await?;
            // A volume that is being made one of another StorageClass has a copy of the size it
            // had, and its record is the migration's until the copy is the volume.
            if let Some(why) = self.changing_class(&volume).await? {
                return Err(Status::unavailable(format!("volume {name} {why}: it grows once the migration is over")));
            }
            // A volume a migration has sent to its target stays as it is until it is handed
            // over. A new size is a new generation of the volume: the last pass that was copied
            // would be one of an earlier generation, the migration would be taken for one that
            // is over, and a pass asked for the volume itself could take the name of the pass
            // the migration waits for.
            if let Some(migration) = volume.migration(operations.iter()) {
                let client = &migration.spec.client_ref;
                return Err(Status::unavailable(format!(
                    "volume {name} is being migrated to node {} by {} {}: it grows once the migration is over",
                    migration.spec.node, client.kind, client.name
                )));
            }
            let mut nodes: Vec<&str> = [Some(volume.data_node()), volume.destination()].into_iter().flatten().collect();
            nodes.extend(copy_targets(&volume, &operations));
            nodes.sort_unstable();
            nodes.dedup();
            for node in nodes {
                let free =
                    self.free_bytes(node, pool).await?.map_err(|closed| Status::unavailable(closed.to_string()))?;
                if more > free {
                    return Err(Status::out_of_range(format!(
                        "pool {pool} on node {node} has {free} bytes left, {more} more requested"
                    )));
                }
            }
            if self.store.set_size(&volume, requested).await? {
                tracing::info!(volume = %name, from = current, to = requested, "expanding volume");
                return Ok(());
            }
        }
        Err(Status::aborted(format!("volume {name} keeps changing")))
    }

    /// Makes `requested` the size of the volume and waits for the agent of its node to apply it.
    pub(super) async fn expand(&self, name: &str, requested: u64) -> Result<api::LocalPathVolume, Status> {
        self.grow(name, requested).await?;
        self.wait_for(name, "apply the new size", provision::when_ready).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::testing;

    const GIB: u64 = 1 << 30;

    /// Volume `name` of `size` in pool `default`, its data on `data`, sent to `target`.
    fn volume(name: &str, data: &str, target: &str, size: u64) -> api::LocalPathVolume {
        let spec = serde_json::json!({"pool": "default", "sizeBytes": size, "node": target, "dirMode": "0770"});
        let mut volume = api::LocalPathVolume::new(name, serde_json::from_value(spec).unwrap());
        volume.status = Some(api::LocalPathVolumeStatus { node: Some(data.into()), ..Default::default() });
        volume
    }

    #[test]
    fn volume_copied_to_a_node_counts_there_until_its_chain_is_closed() {
        let volumes = [volume("pv-1", "a", "a", 10 * GIB), volume("pv-2", "b", "b", GIB)];
        let copy = testing::operation("pv-1-copy", api::OperationType::Copy, "b", "m-1", "pv-1", 1, "a");
        let taken = |volumes: &[api::LocalPathVolume], operations: &[api::LocalCSIAgentOperation], node: &str| {
            taken_in_pool(volumes, operations, node, "default")
        };
        assert_eq!(taken(&volumes, &[], "b"), GIB);
        assert_eq!(taken(&volumes, std::slice::from_ref(&copy), "b"), 11 * GIB);
        assert_eq!(taken(&volumes, std::slice::from_ref(&copy), "a"), 10 * GIB, "and where its data is");
        assert_eq!(taken_in_pool(&volumes, std::slice::from_ref(&copy), "b", "other"), 0);
        assert!(copied_to(&volumes[0], std::slice::from_ref(&copy), "b"));
        assert!(!copied_to(&volumes[1], std::slice::from_ref(&copy), "b"));

        let complete = testing::reported(copy.clone(), api::TransferState::Copied, Some(1));
        assert_eq!(taken(&volumes, std::slice::from_ref(&complete), "b"), 11 * GIB, "a complete copy keeps its room");
        let cancel = testing::operation("pv-1-cancel", api::OperationType::Cancel, "b", "m-1", "pv-1", 1, "");
        let cancelled = [complete.clone(), testing::reported(cancel, api::TransferState::Completed, Some(2))];
        assert_eq!(taken(&volumes, &cancelled, "b"), GIB);

        // Handed over: the volume counts on node b once, as its own.
        let moved = [volume("pv-1", "b", "b", 10 * GIB), volume("pv-2", "b", "b", GIB)];
        let sync = testing::operation("pv-1-sync-1", api::OperationType::Sync, "b", "m-1", "pv-1", 1, "a");
        let synced = [complete, testing::reported(sync, api::TransferState::Copied, Some(3))];
        assert_eq!(taken(&moved, &synced, "b"), 11 * GIB);
        assert_eq!(taken(&moved, &synced, "a"), 0);
    }

    #[test]
    fn volume_fits_a_pool_that_keeps_its_volumes_the_same_way() {
        let node = |backend: api::PoolBackend| {
            let pool = serde_json::json!({
                "name": "default", "path": "/mnt/default", "state": "Ready", "quota": true,
                "capacityBytes": GIB, "allocatableBytes": GIB, "availableBytes": GIB,
            });
            let pool = api::PoolStatus { backend, ..serde_json::from_value(pool).unwrap() };
            let mut node = api::LocalPathNode::new("b", Default::default());
            node.status = Some(api::LocalPathNodeStatus { pools: vec![pool], ..Default::default() });
            node
        };
        let directory = volume("pv-1", "a", "a", GIB);
        let mut device = directory.clone();
        device.spec.fs_type = Some("ext4".into());
        use api::PoolBackend::{Directory, ThinLvm, Unknown};
        let fits = |backend, volume| fits(Some(&node(backend)), volume).map_err(|closed| closed.to_string());
        assert_eq!(fits(Directory, &directory), Ok(()));
        assert_eq!(fits(ThinLvm, &device), Ok(()));
        let told = "pool default on node b keeps its volumes as thin logical volumes, and the volume is a directory";
        assert_eq!(fits(ThinLvm, &directory), Err(told.to_string()));
        let told = "pool default on node b keeps its volumes as directories, and the volume is a thin logical volume";
        assert_eq!(fits(Directory, &device), Err(told.to_string()));
        // A pool of a later version of the driver: what it keeps is not known here.
        assert!(fits(Unknown, &directory).is_err() && fits(Unknown, &device).is_err());

        // The group of another node has a longer name: the entry the volume would leave in the
        // trash there has a name the kernel does not take for a device.
        let long = |group: &str| {
            let mut node = node(ThinLvm);
            node.status.as_mut().unwrap().pools[0].path = format!("{group}/pool");
            super::fits(Some(&node), &device).map_err(|closed| closed.to_string())
        };
        // trash.pv-1.<ten digits> is 21 characters, and one more for each of its hyphens.
        assert_eq!(long(&"g".repeat(127 - 1 - 22)), Ok(()));
        let group = "g".repeat(127 - 22);
        let told = format!(
            "pool default on node b is in volume group {group}, where the name of volume pv-1 is too long for the names of its logical volumes"
        );
        assert_eq!(long(&group), Err(told));

        // A node that reports no such pool is told of by the count of its room.
        let mut elsewhere = directory.clone();
        elsewhere.spec.pool = "other".into();
        assert_eq!(super::fits(Some(&node(ThinLvm)), &elsewhere), Ok(()));
        assert_eq!(super::fits(None, &directory), Ok(()));
    }

    #[test]
    fn copies_of_one_volume_to_two_nodes_take_room_on_both() {
        let volumes = [volume("pv-1", "a", "a", 10 * GIB)];
        let operations = [
            testing::operation("to-b", api::OperationType::Copy, "b", "m-1", "pv-1", 1, "a"),
            testing::operation("to-c", api::OperationType::Copy, "c", "m-2", "pv-1", 1, "a"),
        ];
        for node in ["a", "b", "c"] {
            assert_eq!(taken_in_pool(&volumes, &operations, node, "default"), 10 * GIB, "{node}");
        }
        assert_eq!(copy_targets(&volumes[0], &operations), ["b", "c"]);
    }
}
