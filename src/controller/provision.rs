//! Creating and deleting a volume. The controller writes the request into a `LocalPathVolume` and
//! waits until the agent of the node has done the work.

use tokio::time::Instant;
use tonic::Status;

use super::ControllerService;
use super::request;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Condition;

use crate::{api, csi, events, store, volumes};

/// Returns `true` when the agent of the node that holds the volume has applied the current spec of
/// the volume. Fails with `ABORTED` when the volume was deleted, and with `DATA_LOSS` when the
/// agent reports that the volume directory is lost.
pub(super) fn ready(volume: Option<&api::LocalPathVolume>) -> Result<bool, Status> {
    let Some(volume) = volume else { return Err(Status::aborted("the volume was deleted while it was being created")) };
    if let Some(condition) = volume.condition(api::READY) {
        return ready_by(volume, condition);
    }
    // An agent of an older version writes no `Ready` condition. For such an agent the controller
    // uses `status.phase` and the size that the agent has applied (`capacity_bytes`).
    let Some(status) = &volume.status else { return Ok(false) };
    match status.phase {
        // A restored volume (`Orphaned`) also counts as ready. Its agent writes `Ready` only after
        // it sees that the volume is approved, and a pod may ask for the volume before that.
        Some(api::Phase::Ready | api::Phase::Orphaned) => {
            Ok(status.capacity_bytes.is_some_and(|applied| applied >= volume.spec.size_bytes))
        }
        Some(api::Phase::Lost) => {
            Err(Status::data_loss(status.message.as_deref().unwrap_or("the volume directory is gone")))
        }
        Some(api::Phase::Pending) | None => Ok(false),
    }
}

/// Does the work of `ready` from the `Ready` condition that the agent wrote. The condition counts
/// only when its `observedGeneration` equals the generation of the volume. A condition that the
/// agent wrote before the spec changed says nothing about the current spec.
fn ready_by(volume: &api::LocalPathVolume, condition: &Condition) -> Result<bool, Status> {
    let of_this_spec = condition.observed_generation.is_some_and(|seen| Some(seen) == volume.metadata.generation);
    match (condition.status.as_str(), condition.reason.as_str()) {
        ("False", api::REASON_DIRECTORY_LOST) => {
            let gone = Some(condition.message.clone()).filter(|message| !message.is_empty());
            Err(Status::data_loss(gone.unwrap_or_else(|| "the volume directory is gone".into())))
        }
        // A restored volume that waits for approval also counts as ready, as in `ready`.
        ("True", _) | ("False", api::REASON_AWAITING_APPROVAL) => Ok(of_this_spec),
        _ => Ok(false),
    }
}

/// Returns the volume when the agent of its node has applied the current spec, and `None` until
/// then. `wait_for` uses it to wait for a volume that is created or resized.
pub(super) fn when_ready(volume: Option<&api::LocalPathVolume>) -> Result<Option<api::LocalPathVolume>, Status> {
    Ok(if ready(volume)? { volume.cloned() } else { None })
}

impl<S: store::Store> ControllerService<S> {
    /// Polls the volume until `done` returns a value, and returns that value. Fails with `ABORTED`
    /// after `self.wait`.
    pub(super) async fn wait_for<T>(
        &self,
        name: &str,
        waiting_for: &str,
        done: impl Fn(Option<&api::LocalPathVolume>) -> Result<Option<T>, Status>,
    ) -> Result<T, Status> {
        let deadline = Instant::now() + self.wait;
        loop {
            let volume = self.store.volume(name).await?;
            if let Some(done) = done(volume.as_ref())? {
                return Ok(done);
            }
            if Instant::now() >= deadline {
                let node = volume.as_ref().map(|v| v.data_node().to_string()).unwrap_or_default();
                return Err(Status::aborted(format!(
                    "volume {name}: still waiting for the agent on node {node} to {waiting_for}"
                )));
            }
            self.pause(self.poll).await?;
        }
    }

    /// Creates the `LocalPathVolume` that the request describes, unless it already exists, and
    /// waits until the agent of its node has created the directory. Returns the name of the volume
    /// and the volume.
    pub(super) async fn create(
        &self,
        request: csi::CreateVolumeRequest,
    ) -> Result<(String, api::LocalPathVolume), Status> {
        if !volumes::valid_name(&request.name) {
            return Err(Status::invalid_argument(format!("volume name {:?} cannot be a directory name", request.name)));
        }
        request::check_access(&request.volume_capabilities)?;
        let size_bytes = request::requested_size(request.capacity_range.as_ref())?;
        let node = request::selected_node(request.accessibility_requirements.as_ref())?;
        let mut spec = request::parse_spec(
            &request.parameters,
            node,
            size_bytes,
            request::access_mode(&request.volume_capabilities),
        )?;
        // What else the request may ask for depends on the backend of the pool. The agent of the
        // node reports the backend.
        let reported = self.store.node(&spec.node).await?;
        let pools = reported.as_ref().and_then(|node| node.status.as_ref()).map(|status| status.pools.as_slice());
        let pool = pools.unwrap_or_default().iter().find(|pool| pool.name == spec.pool);
        request::fit(&mut spec, &request.name, pool, &request.volume_capabilities)?;
        if let Some(claim) = &spec.claim {
            spec.storage_class = self.store.claim_storage_class(&claim.namespace, &claim.name).await?;
        }
        let name = request.name;
        // The name of the volume is a part of the node label of the volume, so it must be valid
        // there.
        if !crate::placement_name(&name) {
            return Err(Status::invalid_argument(format!(
                "volume name {name:?} cannot be a part of a node label: at most 63 letters, digits, '-', '_' and '.', a letter or a digit first and last"
            )));
        }

        match self.store.volume(&name).await? {
            Some(existing) => {
                // A volume with this name exists. With the same spec (the node is not compared)
                // this is a retry of the same request. With another spec it is a conflict.
                let same =
                    api::LocalPathVolumeSpec { node: existing.spec.node.clone(), ..spec.clone() } == existing.spec;
                if !same {
                    return Err(Status::already_exists(format!("volume {name} exists with other parameters")));
                }
            }
            None => {
                let _placing = self.placing.lock().await;
                match self.free_bytes(&spec.node, &spec.pool).await? {
                    Ok(free) if free >= size_bytes => {}
                    Ok(free) => {
                        return Err(Status::resource_exhausted(format!(
                            "pool {} on node {} has {free} bytes left, {size_bytes} requested",
                            spec.pool, spec.node
                        )));
                    }
                    Err(closed) => return Err(Status::resource_exhausted(closed.to_string())),
                }
                tracing::info!(volume = %name, node = %spec.node, pool = %spec.pool, size_bytes, "creating volume");
                self.store.create_volume(&name, spec.clone()).await?;
            }
        }
        // Record the node that holds the data in `status.node`. This also repairs a volume whose
        // creation was interrupted before `status.node` was written.
        let current = self.store.volume(&name).await?;
        if let Some(current) = current.filter(|v| v.status.as_ref().and_then(|s| s.node.as_ref()).is_none()) {
            self.store.set_data_node(&name, &current.spec.node).await?;
        }

        // Label the node before the answer is sent. The scheduler binds the pod only to a node that
        // the new PersistentVolume allows, and that is a node with the label of the volume.
        let node = self.store.volume(&name).await?.map(|volume| volume.data_node().to_string());
        if let Some(node) = node {
            self.admit_to(&name, &node).await?;
        }

        let volume = self.wait_for(&name, "create the directory", when_ready).await?;
        Ok((name, volume))
    }

    /// Deletes the `LocalPathVolume` and waits until the agent has removed its data. Fails with
    /// `FAILED_PRECONDITION` while a migration works on the volume, and with `ABORTED` when the
    /// agent has not removed the data in time.
    pub(super) async fn delete(&self, name: &str) -> Result<(), Status> {
        let Some(volume) = self.store.volume(name).await? else {
            return Ok(());
        };
        // While the volume changes its StorageClass, its data is in two pools. Only the migration
        // decides which of the two copies is the volume.
        if let Some(why) = self.changing_class(&volume).await? {
            return Err(Status::failed_precondition(format!(
                "volume {name} {why}: it is deleted once the migration is over"
            )));
        }
        // While a migration moves the volume, its data is on two nodes. Only the migration decides
        // which of the two copies is the volume.
        if let Some(migration) = self.migration_of(&volume).await? {
            let client = &migration.spec.client_ref;
            return Err(Status::failed_precondition(format!(
                "volume {name} is being migrated to node {} by {} {}: it is deleted once the migration is over",
                migration.spec.node, client.kind, client.name
            )));
        }
        tracing::info!(volume = %name, "deleting volume");
        self.store.delete_volume(name).await?;
        // A node that was removed from the cluster has no agent that could remove the data, so the
        // controller deletes the volume without it. If the node returns, its agent finds the
        // directory and restores the volume.
        let node = volume.data_node();
        if !self.store.node_exists(node).await? {
            tracing::warn!(volume = %name, %node, "the node is gone from the cluster: the volume is deleted without removing its data");
            if let Some(events) = &self.events {
                let note = format!(
                    "node {node} is gone from the cluster: the volume is deleted, its data stays on the disk of that node"
                );
                events.volume(&volume, &events::Notice::warning("DeletedWithoutNode", &note)).await;
            }
            self.store.release_volume(name).await?;
        }
        self.wait_for(name, "remove the directory", |volume| Ok(volume.is_none().then_some(()))).await?;
        Ok(())
    }
}
