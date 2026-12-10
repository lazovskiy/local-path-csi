//! The room of a pool: what its volumes leave of it, and who takes of what is left.

use tonic::Status;

use super::ControllerService;
use super::provision;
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
        v.spec.pool == pool && (v.data_node() == node || v.spec.node == node || copied_to(v, operations, node))
    };
    volumes.iter().filter(there).map(|v| v.spec.size_bytes).sum()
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
