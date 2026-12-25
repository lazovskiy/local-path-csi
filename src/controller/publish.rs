//! Publishing a volume to a node and unpublishing it. A `Floating` volume is first moved to the
//! node of its pod.

use tokio::time::Instant;
use tonic::Status;

use super::ControllerService;
use super::provision;
use super::relocation;
use crate::{api, events, store};

/// Returns `true` when the agent of `node`, the node that the volume was handed over to, has turned
/// its copy into the volume and reports it as ready.
fn settled(volume: &api::LocalPathVolume, node: &str) -> Result<bool, Status> {
    // A status that the agent of the previous node wrote last does not count.
    if volume.status.as_ref().and_then(|status| status.reported_by.as_deref()) != Some(node) {
        return Ok(false);
    }
    provision::ready(Some(volume))
}

/// Returns `true` when the volume was handed over to `node` and the agent of `node` has not
/// reported about it yet. The hand over clears what the agent of the previous node wrote, and
/// nothing was written after that.
fn arriving(volume: &api::LocalPathVolume, node: &str) -> bool {
    let reported_by = volume.status.as_ref().and_then(|status| status.reported_by.as_deref());
    volume.data_node() == node && volume.destination().is_none() && volume.moves() > 0 && reported_by != Some(node)
}

impl<S: store::Store> ControllerService<S> {
    /// Publishes a volume to the node that holds its data.
    async fn publish_in_place(&self, name: &str, node: &str) -> Result<(), Status> {
        // Each write succeeds only if nobody changed the volume after it was read. Otherwise the
        // loop reads the volume again.
        for _ in 0..10 {
            let volume = self.store.volume(name).await?;
            let volume = volume.ok_or_else(|| Status::not_found(format!("volume {name} does not exist")))?;
            let attached = volume.status.as_ref().and_then(|s| s.attached_node.as_deref());
            if attached == Some(node) && volume.destination().is_none() {
                return Ok(());
            }
            if let Some(other) = attached.filter(|other| *other != node) {
                return Err(Status::failed_precondition(format!("volume {name} is still published to node {other}")));
            }
            if volume.data_node() != node {
                return Err(Status::aborted(format!("volume {name} was handed over to node {}", volume.data_node())));
            }
            if volume.changing().is_some() {
                // Its migration hands the volume over or cancels the change. The pod waits until
                // then.
                return Err(Status::failed_precondition(format!(
                    "volume {name} is being made a volume of another StorageClass"
                )));
            }
            if let Some(other) = volume.destination() {
                // Only the migration itself cancels its move. The pod waits until the migration is
                // over.
                if self.migration_of(&volume).await?.is_some() {
                    return Err(Status::failed_precondition(format!(
                        "volume {name} is being migrated to node {other}"
                    )));
                }
                // The volume was moving to another node, and the pod returned to this node before
                // the hand over. Cancel the move.
                tracing::info!(volume = %name, %node, abandoned = %other, "the volume stays where it is");
                self.store.set_target(&volume, node).await?;
                continue;
            }
            if self.store.attach(&volume, node).await? {
                tracing::info!(volume = %name, %node, "published");
                return Ok(());
            }
        }
        Err(Status::aborted(format!("volume {name} keeps changing")))
    }

    /// Returns the volume with `status.node` set. It is called before the volume is moved to
    /// another node.
    ///
    /// Without `status.node` the data is assumed to be on `spec.node`. A move changes `spec.node`,
    /// so the target node would be treated as the node that holds the data, and a pod there would
    /// get the volume with nothing copied. Every volume gets `status.node` when it is created or
    /// approved. Only a volume that an older version of the driver restored from a directory has
    /// none.
    async fn with_data_node(&self, volume: api::LocalPathVolume) -> Result<api::LocalPathVolume, Status> {
        let on_record =
            |volume: &api::LocalPathVolume| volume.status.as_ref().is_some_and(|status| status.node.is_some());
        // The agent of the node reports that the directory is lost. Nobody knows where the data is,
        // so nothing is recorded. If a node still has the directory, its agent turns it into the
        // volume.
        if on_record(&volume) || volume.phase() == Some(api::Phase::Lost) {
            return Ok(volume);
        }
        let name = volume.metadata.name.clone().unwrap_or_default();
        let changed = || Status::aborted(format!("volume {name} has changed, try again"));
        if !self.store.record_data_node(&volume, &volume.spec.node).await? {
            return Err(changed());
        }
        tracing::info!(volume = %name, node = %volume.spec.node, "the node that holds the data is put on record");
        self.store.volume(&name).await?.filter(on_record).ok_or_else(changed)
    }

    /// Moves a volume to `node` and publishes it there. Returns when the data is on the node,
    /// however long that takes. It does not return an error to make Kubernetes retry later:
    /// Kubernetes waits longer and longer between its attempts, and a pod would start long after
    /// its volume has arrived.
    ///
    /// The move does not depend on this call. The leader controller does the same steps for every
    /// moving volume (`relocate`): it hands the volume over, and it cancels the move. This is
    /// needed because the call can be lost: the controller that received it stops, or the attacher
    /// waits between two attempts. Both the call and the leader write only if nobody has changed
    /// the volume, so the one that comes second just reads the volume again.
    async fn publish_after_move(&self, volume: api::LocalPathVolume, node: &str) -> Result<(), Status> {
        let name = volume.metadata.name.clone().unwrap_or_default();
        let source = volume.data_node().to_string();
        let started = Instant::now();
        let unwanted = || Status::aborted(format!("volume {name}: no pod waits for it on node {node} any more"));
        if volume.spec.node != node {
            // Kubernetes repeats the call for a deleted pod until its own attach times out. The
            // move must not start again on every such call.
            if !self.store.attachment_wanted(&name, node).await? {
                return Err(unwanted());
            }
            let volume = self.with_data_node(volume).await?;
            // A migration has set `spec.node` to its target node, and a pod asks for the volume on
            // a third node. The volume belongs to the migration until it is handed over or the
            // migration is cancelled. A new target would make a new generation of the volume. The
            // last pass of the migration would then be a copy of an older generation, and that is
            // how a finished migration is recognized.
            if let Some(migration) = self.migration_of(&volume).await? {
                return Err(Status::failed_precondition(format!(
                    "volume {name} is being migrated to node {}",
                    migration.spec.node
                )));
            }
            let (pool, size) = (&volume.spec.pool, volume.spec.size_bytes);
            let sent = {
                let _placing = self.placing.lock().await;
                match self.room_for(node, &volume).await? {
                    Ok(free) if free >= size => Ok(self.store.set_target(&volume, node).await?),
                    Ok(free) => Err(format!("pool {pool} there has {free} bytes left, the volume takes {size}")),
                    Err(closed) => Err(closed.to_string()),
                }
            };
            match sent {
                Ok(true) => {}
                Ok(false) => return Err(Status::aborted(format!("volume {name} has changed, try again"))),
                Err(reason) => {
                    let reason = format!("volume {name} cannot move to node {node}: {reason}");
                    self.tell(&volume, node, &events::Notice::warning("VolumeMoveFailed", &reason)).await;
                    return Err(Status::resource_exhausted(reason));
                }
            }
            tracing::info!(volume = %name, from = %source, to = %node, "moving the volume");
            let note =
                format!("the volume moves from node {source} to node {node}: the pod starts when its data has arrived");
            self.tell(&volume, node, &events::Notice::normal("VolumeMoving", &note)).await;
        }

        let mut next_check = Instant::now();
        let mut next_note = Instant::now() + self.progress_note;
        let mut told_failure: Option<String> = None;
        loop {
            let volume = self.store.volume(&name).await?;
            let volume = volume.ok_or_else(|| Status::not_found(format!("volume {name} does not exist")))?;
            if volume.metadata.deletion_timestamp.is_some() {
                return Err(Status::aborted(format!("volume {name} is being deleted")));
            }
            if volume.spec.node != node {
                return Err(Status::aborted(format!("volume {name} was sent to node {} meanwhile", volume.spec.node)));
            }
            if volume.data_node() == node {
                // The volume is handed over. Wait until the agent of the node turns the copy into
                // the volume.
                if settled(&volume, node)? && self.store.attach(&volume, node).await? {
                    let seconds = started.elapsed().as_secs();
                    tracing::info!(volume = %name, from = %source, to = %node, seconds, "moved and published");
                    let note = format!("the volume is on node {node} now");
                    self.tell(&volume, node, &events::Notice::normal("VolumeMoved", &note)).await;
                    return Ok(());
                }
            } else if let Some(migration) = self.migration_of(&volume).await? {
                // The migration hands the volume over. The pod waits for that.
                if Instant::now() >= next_note {
                    let client = &migration.spec.client_ref;
                    let namespace = client.namespace.as_deref().map(|ns| format!("{ns}/")).unwrap_or_default();
                    let note = format!(
                        "{} {namespace}{} migrates the volume from node {source} to node {node}: the pod starts when it is handed over",
                        client.kind, client.name
                    );
                    self.tell(&volume, node, &events::Notice::normal("VolumeMoving", &note)).await;
                    next_note = Instant::now() + self.progress_note;
                }
            } else {
                let sync = self.request_sync(&volume).await?;
                if relocation::copied(sync.as_ref(), &volume) {
                    // If another writer changed the volume first, the loop just reads the volume
                    // again.
                    self.hand_over(&volume, node).await?;
                    continue;
                }
                let notice = match &sync {
                    Some(_) => relocation::progress(&volume, node, sync.as_ref()),
                    None => relocation::outdated(node),
                };
                let news = notice.is_warning() && told_failure.as_ref() != Some(&notice.note);
                if news || Instant::now() >= next_note {
                    self.tell(&volume, node, &notice).await;
                    told_failure = notice.is_warning().then_some(notice.note);
                    next_note = Instant::now() + self.progress_note;
                }
            }
            if Instant::now() >= next_check {
                next_check = Instant::now() + self.attachment_check;
                // The pod was deleted or scheduled to another node: nothing waits for the volume
                // here.
                if !self.still_wanted(&volume, node).await? {
                    return Err(unwanted());
                }
            }
            self.pause(self.poll).await?;
        }
    }

    /// Publishes a volume to `node`: immediately when its data is there, and after a move when the
    /// volume is `Floating`.
    pub(super) async fn publish(&self, volume_id: &str, node_id: &str) -> Result<(), Status> {
        let volume = self.store.volume(volume_id).await?;
        let volume = volume.ok_or_else(|| Status::not_found(format!("volume {volume_id} does not exist")))?;
        // Check the restore label, not the phase: the controller removes the label when the volume
        // is approved, and the agent writes the phase only after that.
        if volume.brought_back() {
            return Err(Status::failed_precondition(format!(
                "volume {volume_id} was brought back from a directory on node {}: that it is the volume of this name is the word of that node alone, and it is given to pods once an administrator has annotated the LocalPathVolume {}=true",
                volume.data_node(),
                crate::restore_approval()
            )));
        }
        let attached = volume.status.as_ref().and_then(|s| s.attached_node.clone());
        if let Some(attached) = attached.filter(|a| *a != node_id) {
            return Err(Status::failed_precondition(format!(
                "volume {volume_id} is still published to node {attached}"
            )));
        }
        if volume.changing().is_some() && volume.data_node() != node_id {
            // The volume stays on its node until the change is completed or cancelled. It is not
            // moved.
            return Err(Status::failed_precondition(format!(
                "volume {volume_id} is being made a volume of another StorageClass on node {}",
                volume.data_node()
            )));
        }
        if arriving(&volume, node_id) {
            // The volume is already handed over to this node, but the call that moved it was lost
            // together with its controller. Wait here for the agent of the node.
            self.publish_after_move(volume, node_id).await?;
        } else if volume.data_node() == node_id {
            self.publish_in_place(volume_id, node_id).await?;
        } else if volume.spec.mobility == api::Mobility::Pinned {
            return Err(Status::failed_precondition(format!(
                "volume {volume_id} is pinned to node {}: only a volume of a StorageClass with mobility Floating follows its pod",
                volume.data_node()
            )));
        } else if volume.metadata.deletion_timestamp.is_some() {
            return Err(Status::failed_precondition(format!("volume {volume_id} is being deleted")));
        } else {
            self.publish_after_move(volume, node_id).await?;
        }
        Ok(())
    }

    /// Unpublishes a volume from `node`, or cancels its move to `node`.
    pub(super) async fn unpublish(&self, volume_id: &str, node_id: &str) -> Result<(), Status> {
        // Each write succeeds only if nobody changed the volume after it was read. This matters for
        // a late call (Kubernetes repeats calls). Meanwhile another call may have unpublished the
        // volume and published it to another node, but the late call has read "published to this
        // node". An unconditional write would remove the newer attachment.
        for _ in 0..10 {
            let Some(volume) = self.store.volume(volume_id).await? else {
                return Ok(());
            };
            let attached = volume.status.as_ref().and_then(|s| s.attached_node.as_deref());
            if attached == Some(node_id) {
                if self.store.detach(&volume).await? {
                    tracing::info!(volume = %volume_id, node = %node_id, "unpublished");
                    return Ok(());
                }
            } else if volume.destination() == Some(node_id) {
                // A migration continues without the pod, and so does a change of StorageClass.
                if self.migration_of(&volume).await?.is_some() || volume.changing().is_some() {
                    return Ok(());
                }
                // The volume was moving to a node that no longer needs it. Cancel the move: the
                // volume stays on its node.
                let source = volume.data_node().to_string();
                if self.store.set_target(&volume, &source).await? {
                    tracing::info!(volume = %volume_id, node = %node_id, "the move to the node is cancelled");
                    let note = format!("the move to node {node_id} is cancelled: no pod waits for the volume there");
                    self.tell(&volume, node_id, &events::Notice::normal("VolumeMoveCancelled", &note)).await;
                    return Ok(());
                }
            } else {
                // The volume is published to another node or to no node: there is nothing to remove
                // for this node.
                return Ok(());
            }
        }
        Err(Status::aborted(format!("volume {volume_id} keeps changing")))
    }
}
