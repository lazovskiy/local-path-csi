//! A volume on its way to another node: the steps that take it there or leave it where it is,
//! and what is told about it while it travels.
//!
//! The steps are taken by the call that waits for the volume (`publish`) and, with no call
//! there, by the controller that leads (`relocate`).

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tonic::Status;

use super::ControllerService;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::OwnerReference;
use kube::Resource;

use crate::{api, events, store};

/// How long an operation that is done with is kept, as a record of what was done.
const KEEP_OPERATIONS: Duration = Duration::from_secs(7 * 24 * 3600);

/// Whether the node `volume` was sent to reports a complete copy of it, which hands the volume
/// over. The copy of a migration does not: the migration hands its volumes over itself, all of a
/// group at once, and never one it is calling back.
pub(super) fn copied(sync: Option<&api::LocalCSIAgentOperation>, volume: &api::LocalPathVolume) -> bool {
    sync.is_some_and(|sync| sync.state() == Some(api::TransferState::Copied) && !sync.for_migration(volume))
}

/// The operation that copies `volume` to the node it is sent to, done for the volume itself;
/// `None` for a volume that is not on its way or has no name.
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
    // The record of what was done goes with the volume.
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

/// Whether `operation` is kept no more: it copies nothing any volume is on its way for, its
/// chain is closed, and it is older than [`KEEP_OPERATIONS`]. An open chain is kept whatever its
/// age while its volume exists: it is what reserves the room of a volume on its way.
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

/// A size for people: `1.5 GiB`.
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

/// What to tell about a volume on its way to `node` whose agent cannot be asked for a copy.
pub(super) fn outdated(node: &str) -> events::Notice {
    events::Notice::warning(
        "VolumeMoveFailed",
        format!(
            "the agent of node {node} runs an older version that is not asked for copies; the volume moves when it is upgraded"
        ),
    )
}

/// What to tell about a volume that is on its way to `node`; `sync` is the operation that copies
/// it there.
pub(super) fn progress(
    volume: &api::LocalPathVolume,
    node: &str,
    sync: Option<&api::LocalCSIAgentOperation>,
) -> events::Notice {
    let source = volume.data_node();
    let moving = |note: String| events::Notice::normal("VolumeMoving", note);
    // A report about another move, or about this volume before it changed, is not about this one.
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
    /// The operation that copies the volume to the node it is sent to now, when there is one.
    pub(super) async fn sync_of(
        &self,
        volume: &api::LocalPathVolume,
    ) -> Result<Option<api::LocalCSIAgentOperation>, Status> {
        Ok(self.store.operations().await?.into_iter().find(|operation| operation.syncs(volume)))
    }

    /// The operation that copies the volume to the node it is sent to, created when there is none
    /// yet. `None` while the agent of that node cannot do operations: an older agent would not
    /// see it, and the volume waits there until the agent is upgraded.
    pub(super) async fn request_sync(
        &self,
        volume: &api::LocalPathVolume,
    ) -> Result<Option<api::LocalCSIAgentOperation>, Status> {
        if let Some(sync) = self.sync_of(volume).await? {
            return Ok(Some(sync));
        }
        // The migration asks for its own, when the pods have let the volume go. A volume sent
        // to another StorageClass is its migration's, or it is called back.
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

    /// Hands the volume over to `node`, which has a complete copy. Lost to another change of
    /// the volume this does nothing: whoever looks at the volume next decides anew.
    pub(super) async fn hand_over(&self, volume: &api::LocalPathVolume, node: &str) -> Result<(), Status> {
        if self.store.commit_move(volume, node).await? {
            let name = volume.metadata.name.as_deref().unwrap_or_default();
            tracing::info!(volume = %name, from = %volume.data_node(), to = %node, "the volume is handed over");
        }
        Ok(())
    }

    /// The operation of the migration that takes the volume where it is sent now, while it is
    /// under way: see [`LocalPathVolume::migration`]. The migration decides that move, not the
    /// pods.
    pub(super) async fn migration_of(
        &self,
        volume: &api::LocalPathVolume,
    ) -> Result<Option<api::LocalCSIAgentOperation>, Status> {
        let operations = self.store.operations().await?;
        Ok(volume.migration(operations.iter()).cloned())
    }

    /// Why the volume is neither grown nor deleted now, when it changes its StorageClass: a
    /// chain of operations copies it on its node, or its data is on record as kept the way it
    /// was. The copy is made for one size, and which of the two is the volume its migration says.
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

    /// Whether something still waits for the volume on `node`. When nothing does, a volume on
    /// its way there is left where it is - unless a migration takes it there.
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
            // Told by the one whose write went through: the call and the controller that leads
            // may both come here.
            if self.store.set_target(volume, source).await? {
                tracing::info!(volume = %name, to = %node, "nobody waits for the volume on the node: the move is cancelled");
                let note = format!("the move to node {node} is cancelled: no pod waits for the volume there");
                self.tell(volume, node, &events::Notice::normal("VolumeMoveCancelled", &note)).await;
            }
        }
        Ok(false)
    }

    /// Removes the operations that are kept no more: see [`expired`].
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

    /// Takes every volume on its way one step further, again and again, while this controller
    /// leads and until the process is told to stop: a volume whose copy is complete is handed
    /// over, a move nobody waits for is called off.
    pub async fn relocate(self: Arc<Self>, mut leading: watch::Receiver<bool>) {
        loop {
            if leading.wait_for(|leads| *leads).await.is_err() {
                return;
            }
            match self.store.volumes().await {
                Ok(volumes) => {
                    // A volume that is being deleted goes nowhere: its agent removes the data.
                    for volume in volumes.iter().filter(|volume| volume.metadata.deletion_timestamp.is_none()) {
                        let Some(node) = volume.destination() else { continue };
                        // A volume sent to another StorageClass stays on its node: no pod waits
                        // for it elsewhere, and only its migration hands it over or calls it back.
                        if volume.changing().is_some() {
                            continue;
                        }
                        let step = async {
                            // The migration hands its volumes over, all of a group at once.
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

    /// `operation`, created at the Unix epoch.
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
