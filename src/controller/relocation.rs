//! Moving a volume to another node: the steps that complete the move or cancel it, and the events
//! about its progress.
//!
//! A volume is moving while `spec.node` (the target node) is not the node that holds its data. Two
//! parties do the steps of a move: the call that waits for the volume (`publish`), and the leader
//! controller (`relocate`) when no call waits.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tonic::Status;

use super::ControllerService;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::OwnerReference;
use kube::Resource;

use crate::{api, events, store};

/// How long a finished operation is kept as a record of what was done.
const KEEP_OPERATIONS: Duration = Duration::from_secs(7 * 24 * 3600);

/// Returns `true` when the target node of `volume` reports a complete copy that was made for the
/// volume itself. The volume can then be handed over. A copy that was made for a migration returns
/// `false`: the migration hands over its volumes itself, all volumes of a group together, and never
/// a volume whose move it is cancelling.
pub(super) fn copied(sync: Option<&api::LocalCSIAgentOperation>, volume: &api::LocalPathVolume) -> bool {
    sync.is_some_and(|sync| sync.state() == Some(api::TransferState::Copied) && !sync.for_migration(volume))
}

/// Builds the `Sync` operation that copies `volume` to its target node, with the volume itself as
/// the client. Returns `None` when the volume is not moving or has no name.
pub(crate) fn sync_operation(volume: &api::LocalPathVolume) -> Option<api::LocalCSIAgentOperation> {
    let name = volume.metadata.name.clone()?;
    let node = volume.destination()?.to_string();
    let uid = volume.metadata.uid.clone().unwrap_or_default();
    let generation = volume.metadata.generation.unwrap_or(0);
    let client_ref = api::ClientRef {
        api_version: api::LocalPathVolume::api_version(&()).into_owned(),
        kind: api::LocalPathVolume::kind(&()).into_owned(),
        namespace: None,
        name: name.clone(),
        uid: uid.clone(),
    };
    let spec = api::LocalCSIAgentOperationSpec {
        kind: api::OperationType::Sync,
        node,
        client_ref,
        volume: name.clone(),
        volume_generation: generation,
        sync: Some(api::SyncSpec {
            source_node: volume.data_node().to_string(),
            pool: volume.spec.pool.clone(),
            verify: None,
        }),
        copy: None,
        parallelism: None,
    };
    let mut operation =
        api::LocalCSIAgentOperation::new(&api::LocalCSIAgentOperation::sync_name(&name, generation), spec);
    operation.metadata.labels = Some(
        [(crate::volume_label().to_string(), name.clone()), (crate::client_label().to_string(), uid.clone())].into(),
    );
    // The volume owns the operation, so the operation is deleted together with the volume.
    if !uid.is_empty() {
        operation.metadata.owner_references = Some(vec![OwnerReference {
            api_version: api::LocalPathVolume::api_version(&()).into_owned(),
            kind: api::LocalPathVolume::kind(&()).into_owned(),
            name,
            uid,
            controller: None,
            block_owner_deletion: None,
        }]);
    }
    Some(operation)
}

/// Returns `true` when `operation` can be removed. All of these must hold: it is not the current
/// `Sync` of any volume, its chain is closed or its volume is deleted, and it is older than
/// [`KEEP_OPERATIONS`]. An open chain is kept at any age while its volume exists, because the open
/// chain reserves the space for the volume on the target node.
fn expired(
    operation: &api::LocalCSIAgentOperation,
    volumes: &[api::LocalPathVolume],
    operations: &[api::LocalCSIAgentOperation],
    unix_now: u64,
) -> bool {
    if volumes.iter().any(|volume| operation.syncs(volume)) {
        return false;
    }
    let reserving = |other: &api::LocalCSIAgentOperation| {
        other.spec.kind == api::OperationType::Copy && other.same_chain(operation) && other.chain_open(operations)
    };
    let exists = volumes.iter().any(|volume| volume.metadata.name.as_deref() == Some(operation.spec.volume.as_str()));
    if exists && operations.iter().any(reserving) {
        return false;
    }
    let created = operation.metadata.creation_timestamp.as_ref().map(|t| t.0.as_second());
    created
        .and_then(|created| u64::try_from(created).ok())
        .is_some_and(|created| unix_now.saturating_sub(created) >= KEEP_OPERATIONS.as_secs())
}

/// Formats a size for people, for example `1.5 GiB`.
pub(super) fn human(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 { format!("{bytes} B") } else { format!("{value:.1} {}", UNITS[unit]) }
}

/// Returns the event for a volume that moves to `node` when the agent of `node` is too old to do
/// copy operations.
pub(super) fn outdated(node: &str) -> events::Notice {
    events::Notice::warning(
        "VolumeMoveFailed",
        format!(
            "the agent of node {node} runs an older version that is not asked for copies; the volume moves when it is upgraded"
        ),
    )
}

/// Returns the event about the progress of the move of `volume` to `node`. `sync` is the operation
/// that copies the volume there.
pub(super) fn progress(
    volume: &api::LocalPathVolume,
    node: &str,
    sync: Option<&api::LocalCSIAgentOperation>,
) -> events::Notice {
    let source = volume.data_node();
    let moving = |note: String| events::Notice::normal("VolumeMoving", note);
    // Ignore a report about another move, or about this volume before its spec changed.
    let report = sync.filter(|sync| sync.syncs(volume)).and_then(|sync| sync.status.as_ref());
    let Some((transfer, state)) = report.and_then(|report| Some((report, report.state?))) else {
        return moving(format!("waiting for the agent of node {node} to start copying from node {source}"));
    };
    let detail = transfer.message.as_deref().unwrap_or_default();
    match state {
        api::TransferState::Unknown | api::TransferState::Completed => {
            moving(format!("node {node} reports a state this controller does not know"))
        }
        api::TransferState::Queued => moving(format!("waiting for its turn: {detail}")),
        api::TransferState::Failed => {
            events::Notice::warning("VolumeMoveFailed", format!("{detail}; node {node} tries again"))
        }
        api::TransferState::Copied => moving(format!("the copy on node {node} is complete")),
        api::TransferState::Copying => {
            let total = volume.status.as_ref().and_then(|s| s.used_bytes);
            let note = match (transfer.received_bytes, total) {
                (Some(received), Some(total)) => {
                    format!("copying from node {source} to node {node}: {} of about {}", human(received), human(total))
                }
                (Some(received), None) => format!("copying from node {source} to node {node}: {}", human(received)),
                (None, _) => format!("copying from node {source} to node {node}"),
            };
            moving(note)
        }
    }
}

impl<S: store::Store> ControllerService<S> {
    /// Returns the `Sync` operation that copies the volume to its current target node, if it
    /// exists.
    pub(super) async fn sync_of(
        &self,
        volume: &api::LocalPathVolume,
    ) -> Result<Option<api::LocalCSIAgentOperation>, Status> {
        Ok(self.store.operations().await?.into_iter().find(|operation| operation.syncs(volume)))
    }

    /// Returns the `Sync` operation that copies the volume to its target node, and creates it when
    /// it does not exist yet. Returns `None` when the agent of the target node cannot do
    /// operations: an older agent would not see the operation, so the volume waits until the agent
    /// is upgraded. Also returns `None` when a migration controls the volume.
    pub(super) async fn request_sync(
        &self,
        volume: &api::LocalPathVolume,
    ) -> Result<Option<api::LocalCSIAgentOperation>, Status> {
        if let Some(sync) = self.sync_of(volume).await? {
            return Ok(Some(sync));
        }
        // A migration creates its own `Sync` after the pods have released the volume. A volume that
        // changes its StorageClass also belongs to its migration, or the change is being cancelled.
        if self.migration_of(volume).await?.is_some() || volume.changing().is_some() {
            return Ok(None);
        }
        let Some(operation) = sync_operation(volume) else { return Ok(None) };
        let target = self.store.node(&operation.spec.node).await?;
        let capable = target
            .and_then(|node| node.status)
            .is_some_and(|status| status.capabilities.iter().any(|c| c == api::CAPABILITY_OPERATIONS));
        if !capable {
            return Ok(None);
        }
        self.store.create_operation(&operation).await?;
        let name = operation.metadata.name.as_deref().unwrap_or_default();
        tracing::info!(operation = %name, volume = %operation.spec.volume, node = %operation.spec.node, "the copy is asked for");
        Ok(Some(operation))
    }

    pub(super) async fn tell(&self, volume: &api::LocalPathVolume, node: &str, notice: &events::Notice) {
        if let Some(events) = &self.events {
            events.volume_and_pods(volume, node, notice).await;
        }
    }

    /// Hands the volume over to `node`, which has a complete copy. When another writer changed the
    /// volume first, this does nothing: the next reader of the volume decides again.
    pub(super) async fn hand_over(&self, volume: &api::LocalPathVolume, node: &str) -> Result<(), Status> {
        if self.store.commit_move(volume, node).await? {
            let name = volume.metadata.name.as_deref().unwrap_or_default();
            tracing::info!(volume = %name, from = %volume.data_node(), to = %node, "the volume is handed over");
        }
        Ok(())
    }

    /// Returns an operation of the migration that moves the volume to its current target node,
    /// while that migration is in progress: see [`LocalPathVolume::migration`]. The migration
    /// controls such a move, not the pods.
    pub(super) async fn migration_of(
        &self,
        volume: &api::LocalPathVolume,
    ) -> Result<Option<api::LocalCSIAgentOperation>, Status> {
        let operations = self.store.operations().await?;
        Ok(volume.migration(operations.iter()).cloned())
    }

    /// Returns why the volume cannot be resized or deleted now, when the reason is a change of its
    /// StorageClass. There are two such reasons: an open chain of operations copies the volume on
    /// its node, or `status.from` still holds the old description of the data. The copy is made for
    /// one size, and only the migration decides which of the two copies is the volume. Returns
    /// `None` otherwise.
    pub(super) async fn changing_class(&self, volume: &api::LocalPathVolume) -> Result<Option<String>, Status> {
        let name = volume.metadata.name.as_deref().unwrap_or_default();
        let operations = self.store.operations().await?;
        let copy = operations
            .iter()
            .find(|op| op.spec.volume == name && op.description().is_some() && op.chain_open(&operations));
        if let Some(copy) = copy {
            let client = &copy.spec.client_ref;
            return Ok(Some(format!(
                "is being made a volume of another StorageClass by {} {}",
                client.kind, client.name
            )));
        }
        let recorded = volume.status.as_ref().is_some_and(|status| status.from.is_some());
        Ok(recorded.then(|| "is being made a volume of another StorageClass".to_string()))
    }

    /// Returns `true` when the cluster still wants the volume on `node`. When it does not, and the
    /// volume is moving to `node`, the move is cancelled: `spec.node` is set back to the node that
    /// holds the data. A move that a migration controls is not cancelled here.
    pub(super) async fn still_wanted(&self, volume: &api::LocalPathVolume, node: &str) -> Result<bool, Status> {
        let name = volume.metadata.name.as_deref().unwrap_or_default();
        if self.store.attachment_wanted(name, node).await? {
            return Ok(true);
        }
        if self.migration_of(volume).await?.is_some() || volume.changing().is_some() {
            return Ok(false);
        }
        if volume.destination() == Some(node) {
            let source = volume.data_node();
            // Both the call and the leader controller may get here. Only the one whose write
            // succeeded sends the event.
            if self.store.set_target(volume, source).await? {
                tracing::info!(volume = %name, to = %node, "nobody waits for the volume on the node: the move is cancelled");
                let note = format!("the move to node {node} is cancelled: no pod waits for the volume there");
                self.tell(volume, node, &events::Notice::normal("VolumeMoveCancelled", &note)).await;
            }
        }
        Ok(false)
    }

    /// Removes the operations that are no longer needed: see [`expired`].
    async fn forget_old_operations(&self) -> Result<(), Status> {
        let volumes = self.store.volumes().await?;
        let now = crate::unix_now();
        let operations = self.store.operations().await?;
        for operation in &operations {
            if expired(operation, &volumes, &operations, now) {
                let name = operation.metadata.name.as_deref().unwrap_or_default();
                self.store.delete_operation(name).await?;
                tracing::info!(operation = %name, "an old operation is removed");
            }
        }
        Ok(())
    }

    /// Advances every moving volume by one step, in a loop, while this controller is the leader and
    /// until the process is told to stop. It hands over a volume whose copy is complete, and
    /// cancels a move that no pod waits for.
    pub async fn relocate(self: Arc<Self>, mut leading: watch::Receiver<bool>) {
        loop {
            if leading.wait_for(|leads| *leads).await.is_err() {
                return;
            }
            match self.store.volumes().await {
                Ok(volumes) => {
                    // A volume that is being deleted is not moved: its agent removes the data.
                    for volume in volumes.iter().filter(|volume| volume.metadata.deletion_timestamp.is_none()) {
                        let Some(node) = volume.destination() else { continue };
                        // A volume that changes its StorageClass stays on its node. No pod waits
                        // for it on another node, and only its migration hands it over or cancels
                        // the change.
                        if volume.changing().is_some() {
                            continue;
                        }
                        let step = async {
                            // A migration hands over its own volumes, all volumes of a group
                            // together.
                            if self.migration_of(volume).await?.is_some() {
                                return Ok(());
                            }
                            let sync = self.sync_of(volume).await?;
                            if copied(sync.as_ref(), volume) {
                                return self.hand_over(volume, node).await;
                            }
                            if self.still_wanted(volume, node).await? && sync.is_none() {
                                self.request_sync(volume).await?;
                            }
                            Ok(())
                        };
                        if let Err(e) = step.await {
                            let name = volume.metadata.name.as_deref().unwrap_or_default();
                            tracing::warn!(volume = %name, error = %e.message(), "cannot take the volume further on its way");
                        }
                    }
                }
                Err(e) => tracing::warn!(error = %e, "cannot read the volumes on their way"),
            }
            if let Err(e) = self.forget_old_operations().await {
                tracing::warn!(error = %e.message(), "cannot remove old operations");
            }
            if self.pause(self.attachment_check).await.is_err() {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::testing;

    fn volume(name: &str) -> api::LocalPathVolume {
        let spec = serde_json::json!({"pool": "default", "sizeBytes": 1, "node": "a", "dirMode": "0770"});
        api::LocalPathVolume::new(name, serde_json::from_value(spec).unwrap())
    }

    /// Returns `operation` with its creation time set to the Unix epoch.
    fn old(mut operation: api::LocalCSIAgentOperation) -> api::LocalCSIAgentOperation {
        operation.metadata.creation_timestamp = Some(crate::api::time(0));
        operation
    }

    #[test]
    fn open_chain_is_kept_however_old_while_its_volume_exists() {
        let now = KEEP_OPERATIONS.as_secs() + 1;
        let copy = old(testing::operation("c", api::OperationType::Copy, "b", "m-1", "pv-1", 1, "a"));
        let complete = testing::reported(copy.clone(), api::TransferState::Copied, Some(0));
        let cancel = old(testing::operation("x", api::OperationType::Cancel, "b", "m-1", "pv-1", 1, ""));
        let volumes = [volume("pv-1")];

        let open = [complete.clone(), cancel.clone()];
        assert!(!expired(&complete, &volumes, &open, now));
        assert!(!expired(&cancel, &volumes, &open, now), "the cancel that is not done belongs to it");

        let done = testing::reported(cancel, api::TransferState::Completed, Some(0));
        let closed = [complete.clone(), done.clone()];
        assert!(expired(&complete, &volumes, &closed, now));
        assert!(expired(&done, &volumes, &closed, now));
        assert!(!expired(&complete, &volumes, &closed, KEEP_OPERATIONS.as_secs() - 1), "a closed one is kept a while");

        assert!(expired(&complete, &[], &open, now), "the volume is gone");
    }
}
