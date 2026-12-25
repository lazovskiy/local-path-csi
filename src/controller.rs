//! CSI Controller service: decides which node a volume is on, and on which node it can be used.
//!
//! The controller never touches a disk. It writes what it wants into a `LocalPathVolume` and waits
//! until the agent of the node has done it.

use std::sync::Arc;
use std::time::Duration;

use http::StatusCode;
use tonic::{Request, Response, Status};

use crate::csi::controller_server;
use crate::csi::controller_service_capability;
use crate::csi::controller_service_capability::rpc;
use crate::csi::validate_volume_capabilities_response;
use crate::{csi, events, store};

mod capacity;
mod class;
mod migration;
mod placement;
mod provision;
mod publish;
mod relocation;
mod request;

pub use self::capacity::{Closed, allocated_in_pool, copied_to, fits, free_in_pool, room_in_pool, taken_in_pool};
pub use self::migration::DEFAULT_CUTOVER_TIMEOUT;
pub(crate) use self::migration::holder;
pub use self::placement::{Cause, Change, Picture, Wanted, changes, follows_label, node_affinity, wanted};
// The in-memory store of the tests acts as the agents, and creates copy operations the same way the
// controller does.
#[cfg(test)]
pub(crate) use self::relocation::sync_operation;
pub use self::request::CONTEXT_POOL;
pub(crate) use self::request::is_block;

pub struct ControllerService<S> {
    store: Arc<S>,
    /// How long one call waits for an agent before it returns an error that makes the sidecar
    /// retry.
    wait: Duration,
    poll: Duration,
    /// A node whose agent has not reported for this long is treated as a node without an agent.
    agent_timeout: Duration,
    /// `attachment_check`: how often a call that waits for a move checks that the cluster still
    /// wants the volume on the node. `progress_note`: how often that call sends an event about the
    /// progress of the copy.
    attachment_check: Duration,
    progress_note: Duration,
    events: Option<Arc<events::Events>>,
    /// Held from the read of the free space of a pool until the write that takes some of it.
    /// Without the lock, two calls that read at the same time would both see the space and both
    /// take it. One lock serves all pools, because it only covers a read of the node, a list of the
    /// volumes and one write.
    ///
    /// The lock works inside this process only. Each sidecar elects its leader separately, so one
    /// replica may create a volume while another replica resizes or moves a volume. The lock does
    /// not protect these two from each other.
    placing: tokio::sync::Mutex<()>,
    /// Becomes `true` when the process is told to stop. A gRPC server that stops waits for its open
    /// calls, and a call that waits for a volume to arrive may take hours. So the waiting calls
    /// return an error at that moment, and their sidecars repeat them to the next controller.
    stopping: tokio::sync::watch::Receiver<bool>,
}

/// Default of `agent_timeout`: the time of four reports of an agent.
pub const DEFAULT_AGENT_TIMEOUT: Duration = Duration::from_secs(120);

impl<S: store::Store> ControllerService<S> {
    pub fn new(store: Arc<S>) -> Self {
        Self {
            store,
            wait: Duration::from_secs(20),
            poll: Duration::from_millis(250),
            agent_timeout: DEFAULT_AGENT_TIMEOUT,
            attachment_check: Duration::from_secs(2),
            progress_note: Duration::from_secs(30),
            events: None,
            placing: tokio::sync::Mutex::new(()),
            stopping: tokio::sync::watch::channel(false).1,
        }
    }

    pub fn with_stopping(mut self, stopping: tokio::sync::watch::Receiver<bool>) -> Self {
        self.stopping = stopping;
        self
    }

    /// Waits for `time`. Fails with `UNAVAILABLE` when the process is told to stop meanwhile.
    async fn pause(&self, time: Duration) -> Result<(), Status> {
        let mut stopping = self.stopping.clone();
        let told = async move {
            // The sender is dropped, so no stop signal can arrive any more: only the timer ends the
            // wait.
            if stopping.wait_for(|stopping| *stopping).await.is_err() {
                std::future::pending::<()>().await;
            }
        };
        tokio::select! {
            _ = tokio::time::sleep(time) => Ok(()),
            _ = told => Err(Status::unavailable("the controller is stopping: repeat the call")),
        }
    }

    pub fn with_events(mut self, events: Arc<events::Events>) -> Self {
        self.events = Some(events);
        self
    }

    pub fn with_agent_timeout(mut self, agent_timeout: Duration) -> Self {
        self.agent_timeout = agent_timeout;
        self
    }
}

/// Converts an error of the store into the answer to a CSI call. The sidecar acts on the gRPC code:
/// it decides whether to repeat the call, and whether something may already have been done.
impl From<store::StoreError> for Status {
    fn from(error: store::StoreError) -> Self {
        let text = format!("Kubernetes API: {error}");
        match error {
            // Another writer was first, or the object already exists, or it is deleted. The sidecar
            // repeats the call, and the call reads the state again.
            store::StoreError::Refused { code: StatusCode::NOT_FOUND | StatusCode::CONFLICT, .. } => {
                Status::aborted(text)
            }
            // A retry does not help until the permissions of the service account are fixed.
            store::StoreError::Refused { code: StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN, .. } => {
                Status::permission_denied(text)
            }
            // The API server rejects what the driver wrote, or the driver tried to write with a
            // volume object that did not come from the API server. Both are bugs of the driver.
            store::StoreError::Refused { code: StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY, .. }
            | store::StoreError::Unversioned { .. }
            | store::StoreError::Unnamed => Status::internal(text),
            // The API server is busy or failing, the network is failing, or the watch is behind.
            // The next attempt may succeed.
            store::StoreError::Refused { .. } | store::StoreError::Client(_) | store::StoreError::NotShown { .. } => {
                Status::unavailable(text)
            }
        }
    }
}

fn capability(kind: rpc::Type) -> csi::ControllerServiceCapability {
    csi::ControllerServiceCapability {
        r#type: Some(controller_service_capability::Type::Rpc(controller_service_capability::Rpc {
            r#type: kind.into(),
        })),
    }
}

impl<S: store::Inventory + store::Operations> ControllerService<S> {
    /// Returns the metrics page of the controller.
    pub async fn metrics(&self) -> String {
        match (self.store.volumes().await, self.store.nodes().await, self.store.operations().await) {
            (Ok(volumes), Ok(nodes), Ok(operations)) => {
                let timeout = self.agent_timeout.as_secs();
                crate::metrics::controller(&volumes, &nodes, &operations, crate::unix_now(), timeout)
            }
            (Err(e), _, _) | (_, Err(e), _) | (_, _, Err(e)) => {
                tracing::warn!(error = %e, "cannot read the custom resources for the metrics");
                String::new()
            }
        }
    }
}

#[tonic::async_trait]
impl<S: store::Store> controller_server::Controller for ControllerService<S> {
    async fn create_volume(
        &self,
        request: Request<csi::CreateVolumeRequest>,
    ) -> Result<Response<csi::CreateVolumeResponse>, Status> {
        let (name, volume) = self.create(request.into_inner()).await?;
        Ok(Response::new(csi::CreateVolumeResponse { volume: Some(request::csi_volume(&name, &volume)) }))
    }

    async fn delete_volume(
        &self,
        request: Request<csi::DeleteVolumeRequest>,
    ) -> Result<Response<csi::DeleteVolumeResponse>, Status> {
        self.delete(&request.into_inner().volume_id).await?;
        Ok(Response::new(csi::DeleteVolumeResponse {}))
    }

    async fn controller_publish_volume(
        &self,
        request: Request<csi::ControllerPublishVolumeRequest>,
    ) -> Result<Response<csi::ControllerPublishVolumeResponse>, Status> {
        let csi::ControllerPublishVolumeRequest { volume_id, node_id, .. } = request.into_inner();
        self.publish(&volume_id, &node_id).await?;
        Ok(Response::new(csi::ControllerPublishVolumeResponse::default()))
    }

    async fn controller_unpublish_volume(
        &self,
        request: Request<csi::ControllerUnpublishVolumeRequest>,
    ) -> Result<Response<csi::ControllerUnpublishVolumeResponse>, Status> {
        let csi::ControllerUnpublishVolumeRequest { volume_id, node_id, .. } = request.into_inner();
        self.unpublish(&volume_id, &node_id).await?;
        Ok(Response::new(csi::ControllerUnpublishVolumeResponse {}))
    }

    async fn validate_volume_capabilities(
        &self,
        request: Request<csi::ValidateVolumeCapabilitiesRequest>,
    ) -> Result<Response<csi::ValidateVolumeCapabilitiesResponse>, Status> {
        let request = request.into_inner();
        let Some(volume) = self.store.volume(&request.volume_id).await? else {
            return Err(Status::not_found(format!("volume {} does not exist", request.volume_id)));
        };
        let (confirmed, message) = match request::check_capabilities_of(&volume, &request.volume_capabilities) {
            Ok(()) => {
                let volume_capabilities = request.volume_capabilities;
                let confirmed =
                    validate_volume_capabilities_response::Confirmed { volume_capabilities, ..Default::default() };
                (Some(confirmed), String::new())
            }
            Err(refusal) => (None, refusal.message().to_string()),
        };
        Ok(Response::new(csi::ValidateVolumeCapabilitiesResponse { confirmed, message }))
    }

    async fn get_capacity(
        &self,
        request: Request<csi::GetCapacityRequest>,
    ) -> Result<Response<csi::GetCapacityResponse>, Status> {
        let request = request.into_inner();
        let node = request.accessible_topology.as_ref().and_then(|t| t.segments.get(crate::topology_node()));
        let pool = request.parameters.get(request::PARAM_POOL);
        let available = match (node, pool) {
            (Some(node), Some(pool)) => self.free_bytes(node, pool).await?.unwrap_or(0),
            _ => 0,
        };
        Ok(Response::new(csi::GetCapacityResponse { available_capacity: available as i64, ..Default::default() }))
    }

    async fn controller_expand_volume(
        &self,
        request: Request<csi::ControllerExpandVolumeRequest>,
    ) -> Result<Response<csi::ControllerExpandVolumeResponse>, Status> {
        let request = request.into_inner();
        let name = request.volume_id;
        let requested = request::requested_size(request.capacity_range.as_ref())?;
        let volume = self.expand(&name, requested).await?;
        Ok(Response::new(csi::ControllerExpandVolumeResponse {
            capacity_bytes: volume.spec.size_bytes as i64,
            // The limit of a mounted volume changes in place: the node has nothing to expand.
            node_expansion_required: false,
        }))
    }

    async fn controller_get_capabilities(
        &self,
        _: Request<csi::ControllerGetCapabilitiesRequest>,
    ) -> Result<Response<csi::ControllerGetCapabilitiesResponse>, Status> {
        Ok(Response::new(csi::ControllerGetCapabilitiesResponse {
            capabilities: vec![
                capability(rpc::Type::CreateDeleteVolume),
                capability(rpc::Type::PublishUnpublishVolume),
                capability(rpc::Type::GetCapacity),
                capability(rpc::Type::ExpandVolume),
                // Without this capability the sidecars send ReadWriteOnce and ReadWriteOncePod as
                // the same mode, SINGLE_NODE_WRITER. With it they send SINGLE_NODE_MULTI_WRITER and
                // SINGLE_NODE_SINGLE_WRITER, and `access_mode` can recognize a claim for one pod.
                capability(rpc::Type::SingleNodeMultiWriter),
            ],
        }))
    }

    async fn list_volumes(
        &self,
        _: Request<csi::ListVolumesRequest>,
    ) -> Result<Response<csi::ListVolumesResponse>, Status> {
        Err(Status::unimplemented("ListVolumes"))
    }

    async fn create_snapshot(
        &self,
        _: Request<csi::CreateSnapshotRequest>,
    ) -> Result<Response<csi::CreateSnapshotResponse>, Status> {
        Err(Status::unimplemented("CreateSnapshot"))
    }

    async fn delete_snapshot(
        &self,
        _: Request<csi::DeleteSnapshotRequest>,
    ) -> Result<Response<csi::DeleteSnapshotResponse>, Status> {
        Err(Status::unimplemented("DeleteSnapshot"))
    }

    async fn list_snapshots(
        &self,
        _: Request<csi::ListSnapshotsRequest>,
    ) -> Result<Response<csi::ListSnapshotsResponse>, Status> {
        Err(Status::unimplemented("ListSnapshots"))
    }

    async fn get_snapshot(
        &self,
        _: Request<csi::GetSnapshotRequest>,
    ) -> Result<Response<csi::GetSnapshotResponse>, Status> {
        Err(Status::unimplemented("GetSnapshot"))
    }

    async fn controller_get_volume(
        &self,
        _: Request<csi::ControllerGetVolumeRequest>,
    ) -> Result<Response<csi::ControllerGetVolumeResponse>, Status> {
        Err(Status::unimplemented("ControllerGetVolume"))
    }

    async fn controller_modify_volume(
        &self,
        _: Request<csi::ControllerModifyVolumeRequest>,
    ) -> Result<Response<csi::ControllerModifyVolumeResponse>, Status> {
        Err(Status::unimplemented("ControllerModifyVolume"))
    }
}

#[cfg(test)]
mod tests {
    use tonic::Code;

    use super::*;
    use crate::api;
    use crate::csi::controller_server::Controller as _;
    use crate::csi::volume_capability;
    use crate::csi::volume_capability::access_mode;
    use crate::store::{Inventory as _, Volumes as _};
    use std::collections::{BTreeSet, HashMap};

    #[test]
    fn volume_that_was_brought_back_is_in_place_as_soon_as_it_has_a_persistent_volume() {
        // The agent writes `Ready` when it sees that the restore label is removed. A pod of the
        // claim may ask for the volume before that. The directory exists and has its limits.
        let mut volume = api::LocalPathVolume::new("pv-1", restored_spec());
        let applied = volume.spec.size_bytes;
        volume.status = Some(crate::api::LocalPathVolumeStatus {
            phase: Some(api::Phase::Orphaned),
            capacity_bytes: Some(applied),
            ..Default::default()
        });
        assert!(provision::ready(Some(&volume)).unwrap());
        // As for any volume: it is not ready until the applied limits are the ones in the spec.
        volume.status.as_mut().unwrap().capacity_bytes = Some(applied - 1);
        assert!(!provision::ready(Some(&volume)).unwrap());
    }

    fn restored_spec() -> crate::api::LocalPathVolumeSpec {
        crate::api::LocalPathVolumeSpec {
            pool: "default".into(),
            size_bytes: 10 << 30,
            mobility: crate::api::Mobility::Pinned,
            node: "a".into(),
            inodes_per_gib: 0,
            dir_mode: "0770".into(),
            delete_grace_seconds: 0,
            access_mode: crate::api::AccessMode::ReadWriteOnce,
            storage_class: Some("local".into()),
            claim: None,
            fs_type: None,
            volume_mode: Default::default(),
            mount_options: Vec::new(),
        }
    }
    use crate::store::memory;

    const GIB: u64 = 1 << 30;

    fn capability(mode: access_mode::Mode) -> csi::VolumeCapability {
        csi::VolumeCapability {
            access_mode: Some(volume_capability::AccessMode { mode: mode.into() }),
            access_type: None,
        }
    }

    fn topology(key: &str, value: &str) -> csi::Topology {
        csi::Topology { segments: HashMap::from([(key.to_string(), value.to_string())]) }
    }

    fn create(name: &str, node: &str, size: u64, parameters: &[(&str, &str)]) -> Request<csi::CreateVolumeRequest> {
        let mut all = HashMap::from([(request::PARAM_POOL.to_string(), "default".to_string())]);
        all.extend(parameters.iter().map(|(k, v)| (k.to_string(), v.to_string())));
        Request::new(csi::CreateVolumeRequest {
            name: name.into(),
            capacity_range: Some(csi::CapacityRange { required_bytes: size as i64, limit_bytes: 0 }),
            volume_capabilities: vec![capability(access_mode::Mode::SingleNodeWriter)],
            parameters: all,
            accessibility_requirements: Some(csi::TopologyRequirement {
                requisite: vec![topology(crate::topology_node(), "other"), topology(crate::topology_node(), node)],
                preferred: vec![topology(crate::topology_node(), node)],
            }),
            ..Default::default()
        })
    }

    fn publish(volume: &str, node: &str) -> Request<csi::ControllerPublishVolumeRequest> {
        Request::new(csi::ControllerPublishVolumeRequest {
            volume_id: volume.into(),
            node_id: node.into(),
            ..Default::default()
        })
    }

    fn unpublish(volume: &str, node: &str) -> Request<csi::ControllerUnpublishVolumeRequest> {
        Request::new(csi::ControllerUnpublishVolumeRequest {
            volume_id: volume.into(),
            node_id: node.into(),
            ..Default::default()
        })
    }

    fn expand(volume: &str, size: u64) -> Request<csi::ControllerExpandVolumeRequest> {
        Request::new(csi::ControllerExpandVolumeRequest {
            volume_id: volume.into(),
            capacity_range: Some(csi::CapacityRange { required_bytes: size as i64, limit_bytes: 0 }),
            ..Default::default()
        })
    }

    fn capacity(node: &str, pool: &str) -> Request<csi::GetCapacityRequest> {
        Request::new(csi::GetCapacityRequest {
            parameters: HashMap::from([(request::PARAM_POOL.to_string(), pool.to_string())]),
            accessible_topology: Some(topology(crate::topology_node(), node)),
            ..Default::default()
        })
    }

    /// Returns a service and its store: nodes a and b, each with a ready 100 GiB pool `default`,
    /// and agents that act immediately.
    fn service() -> (ControllerService<memory::MemoryStore>, Arc<memory::MemoryStore>) {
        let store = Arc::new(memory::MemoryStore::with_agent());
        store.add_pool("a", "default", 100 * GIB);
        store.add_pool("b", "default", 100 * GIB);
        (ControllerService::new(store.clone()), store)
    }

    async fn free(service: &ControllerService<memory::MemoryStore>, node: &str) -> u64 {
        service.get_capacity(capacity(node, "default")).await.unwrap().into_inner().available_capacity as u64
    }

    #[tokio::test]
    async fn shared_access_modes_are_rejected() {
        let (service, _) = service();
        let mut request = create("pv-1", "a", GIB, &[]).into_inner();
        request.volume_capabilities = vec![capability(access_mode::Mode::MultiNodeMultiWriter)];
        assert_eq!(service.create_volume(Request::new(request)).await.unwrap_err().code(), Code::InvalidArgument);
    }

    /// Returns a capability as the sidecars send it: with an access type.
    fn typed(access_type: volume_capability::AccessType) -> csi::VolumeCapability {
        csi::VolumeCapability { access_type: Some(access_type), ..capability(access_mode::Mode::SingleNodeWriter) }
    }

    fn mounted(mount_flags: &[&str]) -> csi::VolumeCapability {
        typed(volume_capability::AccessType::Mount(volume_capability::MountVolume {
            mount_flags: mount_flags.iter().map(|flag| flag.to_string()).collect(),
            ..Default::default()
        }))
    }

    fn block() -> csi::VolumeCapability {
        typed(volume_capability::AccessType::Block(volume_capability::BlockVolume {}))
    }

    #[tokio::test]
    async fn block_volumes_and_mount_options_are_refused_with_a_reason() {
        let (service, store) = service();
        for (refused, word) in [(block(), "Block"), (mounted(&["noatime", "nodev"]), "noatime,nodev")] {
            let mut request = create("pv-1", "a", GIB, &[]).into_inner();
            request.volume_capabilities = vec![refused];
            let error = service.create_volume(Request::new(request)).await.unwrap_err();
            assert_eq!(error.code(), Code::InvalidArgument, "{word}");
            assert!(error.message().contains(word), "{}", error.message());
            assert!(store.get("pv-1").is_none(), "{word}: nothing is recorded");
        }
        // This is what the sidecars send for a claim with volumeMode Filesystem and a StorageClass
        // without mountOptions.
        let mut request = create("pv-1", "a", GIB, &[]).into_inner();
        request.volume_capabilities = vec![mounted(&[])];
        service.create_volume(Request::new(request)).await.unwrap();
    }

    /// Like [`service`], and node a also has a ready 100 GiB pool `thin`, which is the LVM thin
    /// pool `vg/pool`.
    fn service_with_a_thin_pool() -> (ControllerService<memory::MemoryStore>, Arc<memory::MemoryStore>) {
        let (service, store) = service();
        store.add_thin_pool("a", "thin", "vg/pool", 100 * GIB);
        (service, store)
    }

    /// Returns a capability for a volume that is mounted with filesystem `fs_type`.
    fn filesystem(fs_type: &str, mount_flags: &[&str]) -> csi::VolumeCapability {
        typed(volume_capability::AccessType::Mount(volume_capability::MountVolume {
            fs_type: fs_type.into(),
            mount_flags: mount_flags.iter().map(|flag| flag.to_string()).collect(),
            ..Default::default()
        }))
    }

    fn create_thin(
        name: &str,
        capability: csi::VolumeCapability,
        parameters: &[(&str, &str)],
    ) -> csi::CreateVolumeRequest {
        let mut all = vec![("pool", "thin")];
        all.extend_from_slice(parameters);
        let mut request = create(name, "a", GIB, &all).into_inner();
        request.volume_capabilities = vec![capability];
        request
    }

    #[tokio::test]
    async fn volume_of_a_thin_pool_is_recorded_with_its_filesystem_and_mount_options() {
        let (service, store) = service_with_a_thin_pool();
        // Nothing is asked for: the filesystem is ext4, and the only mount options are the ones
        // that the driver adds itself at mount time.
        service.create_volume(Request::new(create_thin("pv-1", mounted(&[]), &[]))).await.unwrap();
        let spec = store.get("pv-1").unwrap().spec;
        assert_eq!((spec.fs_type.as_deref(), spec.mount_options.len()), (Some("ext4"), 0));
        assert_eq!(spec.volume_mode, api::VolumeMode::Filesystem);
        assert!(spec.is_device());

        // The volume keeps what the StorageClass asks for, because the PersistentVolume of a
        // restored volume is built from it.
        let asked = filesystem("xfs", &["noatime", "inode64"]);
        service.create_volume(Request::new(create_thin("pv-2", asked, &[("dirMode", "0750")]))).await.unwrap();
        let spec = store.get("pv-2").unwrap().spec;
        assert_eq!(spec.fs_type.as_deref(), Some("xfs"));
        assert_eq!(spec.mount_options, ["noatime", "inode64"]);
        assert_eq!(spec.dir_mode, "0750");

        // A volume of the directory pool on the same node has none of that.
        service.create_volume(create("pv-3", "a", GIB, &[])).await.unwrap();
        let spec = store.get("pv-3").unwrap().spec;
        assert_eq!((spec.fs_type.as_deref(), spec.mount_options.len()), (None, 0));
        assert!(!spec.is_device());
    }

    #[tokio::test]
    async fn volume_of_a_thin_pool_may_follow_its_pods() {
        let (service, store) = service_with_a_thin_pool();
        store.add_thin_pool("b", "thin", "vg/pool", 100 * GIB);
        service
            .create_volume(Request::new(create_thin("pv-1", mounted(&[]), &[("mobility", "Floating")])))
            .await
            .unwrap();
        let spec = store.get("pv-1").unwrap().spec;
        assert_eq!(spec.mobility, api::Mobility::Floating);
        assert!(spec.is_device());

        service.controller_publish_volume(publish("pv-1", "a")).await.unwrap();
        service.controller_unpublish_volume(unpublish("pv-1", "a")).await.unwrap();
        service.controller_publish_volume(publish("pv-1", "b")).await.unwrap();
        let volume = store.get("pv-1").unwrap();
        assert_eq!((volume.spec.node.as_str(), volume.data_node()), ("b", "b"));
    }

    #[tokio::test]
    async fn volume_does_not_move_to_a_pool_of_another_kind() {
        // Pool `thin` is a thin pool on node a and a directory pool on node b.
        let (service, store) = service_with_a_thin_pool();
        store.add_pool("b", "thin", 100 * GIB);
        service
            .create_volume(Request::new(create_thin("pv-1", mounted(&[]), &[("mobility", "Floating")])))
            .await
            .unwrap();
        let error = service.controller_publish_volume(publish("pv-1", "b")).await.unwrap_err();
        assert_eq!(error.code(), Code::ResourceExhausted, "{}", error.message());
        let expected = "pool thin on node b keeps its volumes as directories, and the volume is a thin logical volume";
        assert!(error.message().contains(expected), "{}", error.message());
        let volume = store.get("pv-1").unwrap();
        assert_eq!((volume.spec.node.as_str(), volume.data_node()), ("a", "a"), "the volume is sent nowhere");
        assert!(store.operations.lock().unwrap().is_empty(), "and nothing is asked of an agent");

        // The reverse: a directory does not become a logical volume.
        let (other, store) = self::service();
        store.add_thin_pool("c", "default", "vg/pool", 100 * GIB);
        other.create_volume(create("pv-2", "a", GIB, &[("mobility", "Floating")])).await.unwrap();
        let error = other.controller_publish_volume(publish("pv-2", "c")).await.unwrap_err();
        let expected =
            "pool default on node c keeps its volumes as thin logical volumes, and the volume is a directory";
        assert!(error.message().contains(expected), "{}", error.message());
        assert_eq!(store.get("pv-2").unwrap().spec.node, "a");
    }

    #[tokio::test]
    async fn what_a_thin_pool_cannot_give_is_refused_with_a_reason() {
        let (service, store) = service_with_a_thin_pool();
        let long_option = format!("context={}", "x".repeat(1024));
        let long_name = format!("pvc-{}", "x".repeat(120));
        let refused: Vec<(csi::CreateVolumeRequest, &str)> = vec![
            // Blocks that deleted files free are returned to the thin pool. This cannot be switched
            // off.
            (create_thin("pv-1", mounted(&["nodiscard"]), &[]), "nodiscard"),
            // Read-only is a property of the mount of one pod, not of the filesystem.
            (create_thin("pv-1", mounted(&["noatime", "ro"]), &[]), "ro"),
            (create_thin("pv-1", mounted(&[&long_option]), &[]), "too long"),
            (create_thin("pv-1", filesystem("btrfs", &[]), &[]), "btrfs"),
            // A volume with its own filesystem has its own number of inodes.
            (create_thin("pv-1", mounted(&[]), &[("inodesPerGiB", "1000")]), "inodesPerGiB"),
            // The device name of the trash entry would be longer than the kernel accepts.
            (create_thin(&long_name, mounted(&[]), &[]), "volume group vg"),
        ];
        for (request, word) in refused {
            let name = request.name.clone();
            let error = service.create_volume(Request::new(request)).await.unwrap_err();
            assert_eq!(error.code(), Code::InvalidArgument, "{word}: {}", error.message());
            assert!(error.message().contains(word), "{word}: {}", error.message());
            assert!(store.get(&name).is_none(), "{word}: nothing is recorded");
        }
    }

    #[tokio::test]
    async fn block_volume_of_a_thin_pool_is_a_device_with_no_filesystem_of_the_driver() {
        let (service, store) = service_with_a_thin_pool();
        // The volume is smaller than a filesystem could be, and has a parameter that only applies
        // to a directory.
        let mut request = create_thin("pv-1", block(), &[("dirMode", "0750")]);
        request.capacity_range = Some(csi::CapacityRange { required_bytes: 4 << 20, limit_bytes: 0 });
        service.create_volume(Request::new(request)).await.unwrap();
        let spec = store.get("pv-1").unwrap().spec;
        assert_eq!(spec.volume_mode, api::VolumeMode::Block);
        assert!(spec.is_device());
        assert_eq!((spec.fs_type, spec.mount_options.len()), (None, 0));

        // A volume is either a block device or a filesystem, for every capability of the request.
        let both = csi::CreateVolumeRequest {
            volume_capabilities: vec![block(), mounted(&[])],
            ..create_thin("pv-2", block(), &[])
        };
        let error = service.create_volume(Request::new(both)).await.unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument, "{}", error.message());
        assert!(store.get("pv-2").is_none());

        service.create_volume(Request::new(create_thin("pv-3", mounted(&[]), &[]))).await.unwrap();
        let validate = |volume: &str, capability: csi::VolumeCapability| {
            let request = csi::ValidateVolumeCapabilitiesRequest {
                volume_id: volume.into(),
                volume_capabilities: vec![capability],
                ..Default::default()
            };
            service.validate_volume_capabilities(Request::new(request))
        };
        let confirmed = validate("pv-1", block()).await.unwrap().into_inner();
        assert_eq!(confirmed.confirmed.map(|c| c.volume_capabilities), Some(vec![block()]));
        // A volume that was created with one volume mode is not given with the other.
        for (volume, asked, word) in [("pv-1", mounted(&[]), "Block"), ("pv-3", block(), "Filesystem")] {
            let refused = validate(volume, asked).await.unwrap().into_inner();
            assert_eq!(refused.confirmed, None, "{volume}");
            assert!(refused.message.contains(&format!("made with volumeMode {word}")), "{}", refused.message);
        }
    }

    #[tokio::test]
    async fn volume_too_small_for_its_filesystem_is_refused() {
        // mkfs.xfs cannot make a filesystem smaller than 300 MiB; ext4 has no such limit.
        let (service, store) = service_with_a_thin_pool();
        let sized = |name: &str, fs_type: &str, bytes: i64| {
            let mut request = create_thin(name, filesystem(fs_type, &[]), &[]);
            request.capacity_range = Some(csi::CapacityRange { required_bytes: bytes, limit_bytes: 0 });
            Request::new(request)
        };
        let error = service.create_volume(sized("pv-1", "xfs", (300 << 20) - 1)).await.unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument, "{}", error.message());
        assert!(error.message().contains("300 MiB"), "{}", error.message());
        assert!(store.get("pv-1").is_none());
        service.create_volume(sized("pv-1", "xfs", 300 << 20)).await.unwrap();
        service.create_volume(sized("pv-2", "ext4", 16 << 20)).await.unwrap();
    }

    #[tokio::test]
    async fn volume_is_not_made_in_a_pool_of_a_kind_the_controller_does_not_know() {
        // An agent that is newer than the controller reports a pool with a backend that the
        // controller does not know.
        let (service, store) = service_with_a_thin_pool();
        store.nodes.lock().unwrap().get_mut("a").unwrap().status.as_mut().unwrap().pools[1].backend =
            api::PoolBackend::Unknown;
        let error = service.create_volume(Request::new(create_thin("pv-1", mounted(&[]), &[]))).await.unwrap_err();
        assert_eq!(error.code(), Code::FailedPrecondition, "{}", error.message());
        assert!(store.get("pv-1").is_none());
    }

    #[tokio::test]
    async fn mount_options_of_a_thin_volume_are_confirmed_and_the_ones_it_refuses_are_not() {
        let (service, _) = service_with_a_thin_pool();
        service.create_volume(Request::new(create_thin("pv-1", mounted(&[]), &[]))).await.unwrap();
        let validate = |volume_capabilities: Vec<csi::VolumeCapability>| {
            let request = csi::ValidateVolumeCapabilitiesRequest {
                volume_id: "pv-1".into(),
                volume_capabilities,
                ..Default::default()
            };
            service.validate_volume_capabilities(Request::new(request))
        };
        let confirmed = validate(vec![mounted(&["noatime"])]).await.unwrap().into_inner();
        assert_eq!(confirmed.confirmed.map(|c| c.volume_capabilities), Some(vec![mounted(&["noatime"])]));
        let refused = validate(vec![mounted(&["nodiscard"])]).await.unwrap().into_inner();
        assert_eq!(refused.confirmed, None);
        assert!(refused.message.contains("nodiscard"), "{}", refused.message);
        let shared = validate(vec![capability(access_mode::Mode::MultiNodeMultiWriter)]).await.unwrap().into_inner();
        assert_eq!(shared.confirmed, None);
    }

    #[tokio::test]
    async fn only_what_a_volume_can_do_is_confirmed() {
        let (service, _) = service();
        service.create_volume(create("pv-1", "a", GIB, &[])).await.unwrap();
        let validate = |volume_capabilities: Vec<csi::VolumeCapability>| {
            let request = csi::ValidateVolumeCapabilitiesRequest {
                volume_id: "pv-1".into(),
                volume_capabilities,
                ..Default::default()
            };
            service.validate_volume_capabilities(Request::new(request))
        };
        let confirmed = validate(vec![mounted(&[])]).await.unwrap().into_inner();
        assert_eq!(confirmed.confirmed.map(|c| c.volume_capabilities), Some(vec![mounted(&[])]));
        let refused = validate(vec![mounted(&[]), block()]).await.unwrap().into_inner();
        assert_eq!(refused.confirmed, None);
        assert!(refused.message.contains("Block"), "{}", refused.message);
        let shared = validate(vec![capability(access_mode::Mode::MultiNodeMultiWriter)]).await.unwrap().into_inner();
        assert_eq!(shared.confirmed, None);
        assert!(shared.message.contains("MULTI_NODE_MULTI_WRITER"), "{}", shared.message);
    }

    #[tokio::test]
    async fn misspelled_and_malformed_parameters_are_rejected() {
        let (service, _) = service();
        for parameters in [
            [("mobilty", "Floating")],
            [("mobility", "Sticky")],
            [("dirMode", "rwxrwx---")],
            [("inodesPerGiB", "many")],
            [("deleteGracePeriod", "soon")],
            [("deleteGracePeriod", "24")],
        ] {
            let error = service.create_volume(create("pv-1", "a", GIB, &parameters)).await.unwrap_err();
            assert_eq!(error.code(), Code::InvalidArgument, "{parameters:?}");
        }
        let mut without_pool = create("pv-1", "a", GIB, &[]).into_inner();
        without_pool.parameters.clear();
        assert_eq!(service.create_volume(Request::new(without_pool)).await.unwrap_err().code(), Code::InvalidArgument);
    }

    #[tokio::test]
    async fn volume_name_must_not_escape_the_pool() {
        let (service, _) = service();
        let error = service.create_volume(create("../etc", "a", GIB, &[])).await.unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument);
    }

    #[tokio::test]
    async fn volume_is_recorded_with_everything_the_agent_needs() {
        let (service, store) = service();
        store.claims.lock().unwrap().insert(("infra".into(), "storage-postgres-0".into()), "local-kept".into());
        let parameters = [
            ("mobility", "Floating"),
            ("dirMode", "0750"),
            ("inodesPerGiB", "1000"),
            ("deleteGracePeriod", "24h"),
            (request::PARAM_CLAIM_NAMESPACE, "infra"),
            (request::PARAM_CLAIM_NAME, "storage-postgres-0"),
            ("csi.storage.k8s.io/pv/name", "pv-1"),
        ];
        service.create_volume(create("pv-1", "a", 10 * GIB, &parameters)).await.unwrap();
        let volume = store.get("pv-1").unwrap();
        assert_eq!(
            volume.spec,
            api::LocalPathVolumeSpec {
                pool: "default".into(),
                size_bytes: 10 * GIB,
                mobility: api::Mobility::Floating,
                node: "a".into(),
                inodes_per_gib: 1000,
                dir_mode: "0750".into(),
                delete_grace_seconds: 86400,
                access_mode: api::AccessMode::ReadWriteOnce,
                storage_class: Some("local-kept".into()),
                claim: Some(api::Claim { namespace: "infra".into(), name: "storage-postgres-0".into() }),
                fs_type: None,
                volume_mode: Default::default(),
                mount_options: Vec::new(),
            }
        );
        assert_eq!(volume.spec.inode_limit(), 10_000);
        assert_eq!(volume.data_node(), "a");
        assert_eq!(volume.metadata.finalizers, Some(vec![crate::finalizer().to_string()]));
    }

    #[tokio::test]
    async fn pinned_volume_is_reachable_from_its_node_only() {
        let (service, store) = service();
        let volume = service.create_volume(create("pv-1", "a", GIB, &[])).await.unwrap().into_inner().volume.unwrap();
        assert_eq!(volume.accessible_topology, vec![topology(&crate::placement_label("pv-1"), "true")]);
        assert_eq!(store.labelled("pv-1"), BTreeSet::from(["a".to_string()]), "the node that carries its label");
        assert_eq!(volume.capacity_bytes as u64, GIB);
        assert_eq!(volume.volume_context.get(CONTEXT_POOL).map(String::as_str), Some("default"));
    }

    #[tokio::test]
    async fn floating_volume_is_reachable_from_the_node_with_its_data() {
        let (service, store) = service();
        let request = create("pv-1", "a", GIB, &[("mobility", "Floating")]);
        let volume = service.create_volume(request).await.unwrap().into_inner().volume.unwrap();
        assert_eq!(volume.accessible_topology, vec![topology(&crate::placement_label("pv-1"), "true")]);
        assert_eq!(store.labelled("pv-1"), BTreeSet::from(["a".to_string()]), "the node that carries its label");
    }

    #[tokio::test]
    async fn repeated_create_returns_the_same_volume_and_a_different_one_conflicts() {
        let (service, store) = service();
        service.create_volume(create("pv-1", "a", GIB, &[])).await.unwrap();
        // The retry may come after the scheduler has chosen another node: the volume stays on its
        // node.
        let again = service.create_volume(create("pv-1", "b", GIB, &[])).await.unwrap().into_inner().volume.unwrap();
        assert_eq!(again.accessible_topology, vec![topology(&crate::placement_label("pv-1"), "true")]);
        assert_eq!(store.get("pv-1").unwrap().data_node(), "a");
        assert_eq!(store.labelled("pv-1"), BTreeSet::from(["a".to_string()]));
        assert_eq!(store.volumes.lock().unwrap().len(), 1);
        let error = service.create_volume(create("pv-1", "a", 2 * GIB, &[])).await.unwrap_err();
        assert_eq!(error.code(), Code::AlreadyExists);
    }

    #[tokio::test(start_paused = true)]
    async fn create_asks_for_a_retry_while_the_agent_has_not_made_the_directory() {
        let store = Arc::new(memory::MemoryStore::default());
        store.add_pool("a", "default", 100 * GIB);
        let service = ControllerService::new(store.clone());
        let error = service.create_volume(create("pv-1", "a", GIB, &[])).await.unwrap_err();
        assert_eq!(error.code(), Code::Aborted);
        // The `LocalPathVolume` stays, with its node: the retry continues from it.
        assert_eq!(store.get("pv-1").unwrap().status.unwrap().node.as_deref(), Some("a"));
    }

    #[tokio::test]
    async fn volume_is_not_created_where_it_does_not_fit() {
        let (service, store) = service();
        store.add_pool_in_state("c", "default", 100 * GIB, api::PoolState::NoQuota);
        service.create_volume(create("pv-1", "a", 60 * GIB, &[])).await.unwrap();
        for (name, node, pool) in
            [("pv-2", "a", "default"), ("pv-3", "c", "default"), ("pv-4", "a", "fast"), ("pv-5", "nowhere", "default")]
        {
            let error = service.create_volume(create(name, node, 60 * GIB, &[("pool", pool)])).await.unwrap_err();
            assert_eq!(error.code(), Code::ResourceExhausted, "{name}: {}", error.message());
            assert!(store.get(name).is_none());
        }
        // The same size fits on a node whose pool is empty.
        service.create_volume(create("pv-2", "b", 60 * GIB, &[])).await.unwrap();
    }

    #[tokio::test]
    async fn node_whose_agent_stopped_reporting_takes_nothing_new() {
        let (service, store) = service();
        service.create_volume(create("pv-1", "a", 10 * GIB, &[])).await.unwrap();
        for silence in [Some(121), None] {
            store.age_report("a", silence);
            assert_eq!(free(&service, "a").await, 0, "{silence:?}");
            let error = service.create_volume(create("pv-2", "a", GIB, &[])).await.unwrap_err();
            assert_eq!(error.code(), Code::ResourceExhausted);
            assert!(error.message().contains("has not reported"), "{}", error.message());
            assert!(store.get("pv-2").is_none());
            // The agent applies the size in the spec, so the size is not raised when no agent can
            // apply it. The resizer keeps retrying after UNAVAILABLE. FAILED_PRECONDITION would
            // tell it that the volume must be expanded offline.
            let error = service.controller_expand_volume(expand("pv-1", 20 * GIB)).await.unwrap_err();
            assert_eq!(error.code(), Code::Unavailable);
            assert!(error.message().contains("has not reported"), "{}", error.message());
            assert_eq!(store.get("pv-1").unwrap().spec.size_bytes, 10 * GIB);
        }
        // A report within the timeout means a live agent. A silent agent on node a does not affect
        // other nodes.
        store.age_report("a", Some(121));
        assert_eq!(free(&service, "b").await, 100 * GIB);
        store.age_report("a", Some(100));
        assert_eq!(free(&service, "a").await, 90 * GIB);
        service.controller_expand_volume(expand("pv-1", 20 * GIB)).await.unwrap();
    }

    #[tokio::test]
    async fn agent_timeout_is_configurable() {
        let (service, store) = service();
        let service = service.with_agent_timeout(Duration::from_secs(30));
        store.age_report("a", Some(31));
        assert_eq!(free(&service, "a").await, 0);
        store.age_report("a", Some(29));
        assert_eq!(free(&service, "a").await, 100 * GIB);
    }

    #[tokio::test]
    async fn capacity_is_what_volume_sizes_leave_of_the_pool() {
        let (service, store) = service();
        store.add_pool_in_state("c", "default", 100 * GIB, api::PoolState::NotMountpoint);
        service.create_volume(create("pv-1", "a", 30 * GIB, &[])).await.unwrap();
        service.create_volume(create("pv-2", "a", 20 * GIB, &[])).await.unwrap();
        assert_eq!(free(&service, "a").await, 50 * GIB);
        assert_eq!(free(&service, "b").await, 100 * GIB);
        assert_eq!(free(&service, "c").await, 0);
        assert_eq!(free(&service, "nowhere").await, 0);
        service
            .delete_volume(Request::new(csi::DeleteVolumeRequest { volume_id: "pv-1".into(), ..Default::default() }))
            .await
            .unwrap();
        assert_eq!(free(&service, "a").await, 80 * GIB);
    }

    #[tokio::test]
    async fn expansion_grows_the_volume_within_the_pool_and_never_shrinks_it() {
        let (service, store) = service();
        service.create_volume(create("pv-1", "a", 10 * GIB, &[])).await.unwrap();
        let grown = service.controller_expand_volume(expand("pv-1", 40 * GIB)).await.unwrap().into_inner();
        assert_eq!(grown.capacity_bytes as u64, 40 * GIB);
        assert!(!grown.node_expansion_required);
        assert_eq!(free(&service, "a").await, 60 * GIB);

        let smaller = service.controller_expand_volume(expand("pv-1", 5 * GIB)).await.unwrap().into_inner();
        assert_eq!(smaller.capacity_bytes as u64, 40 * GIB);

        let error = service.controller_expand_volume(expand("pv-1", 101 * GIB)).await.unwrap_err();
        assert_eq!(error.code(), Code::OutOfRange);
        assert_eq!(store.get("pv-1").unwrap().spec.size_bytes, 40 * GIB);
        // Growing to exactly the size of the pool is allowed.
        service.controller_expand_volume(expand("pv-1", 100 * GIB)).await.unwrap();
    }

    #[tokio::test]
    async fn expansion_that_comes_after_a_larger_one_does_not_shrink_the_volume() {
        let (service, store) = service();
        service.create_volume(create("pv-1", "a", 10 * GIB, &[])).await.unwrap();
        // A request for 12 GiB has read the size of the volume. Before it writes, a request for 20
        // GiB completes.
        *store.meanwhile.lock().unwrap() = Some(Box::new(|store: &memory::MemoryStore| {
            store.change("pv-1", |v| v.spec.size_bytes = 20 * GIB);
        }));
        let grown = service.controller_expand_volume(expand("pv-1", 12 * GIB)).await.unwrap().into_inner();
        assert_eq!(store.get("pv-1").unwrap().spec.size_bytes, 20 * GIB);
        assert_eq!(grown.capacity_bytes as u64, 20 * GIB, "the answer is the size the volume has");
    }

    #[tokio::test]
    async fn expansion_goes_through_when_the_volume_changes_in_something_else() {
        let (service, store) = service();
        service.create_volume(create("pv-1", "a", 10 * GIB, &[])).await.unwrap();
        // The agent reports the usage between the read and the write.
        *store.meanwhile.lock().unwrap() = Some(Box::new(|store: &memory::MemoryStore| {
            store.change("pv-1", |v| v.status.as_mut().unwrap().used_bytes = Some(GIB));
        }));
        let grown = service.controller_expand_volume(expand("pv-1", 40 * GIB)).await.unwrap().into_inner();
        assert_eq!(grown.capacity_bytes as u64, 40 * GIB);
        assert_eq!(store.get("pv-1").unwrap().status.unwrap().used_bytes, Some(GIB));
    }

    #[tokio::test]
    async fn volume_is_published_on_its_node_and_never_on_two() {
        let (service, store) = service();
        service.create_volume(create("pv-1", "a", GIB, &[("mobility", "Floating")])).await.unwrap();
        service.controller_publish_volume(publish("pv-1", "a")).await.unwrap();
        service.controller_publish_volume(publish("pv-1", "a")).await.unwrap();
        assert_eq!(store.get("pv-1").unwrap().status.unwrap().attached_node.as_deref(), Some("a"));
        let error = service.controller_publish_volume(publish("pv-1", "b")).await.unwrap_err();
        assert_eq!(error.code(), Code::FailedPrecondition);

        // Unpublishing from a node that the volume is not published to changes nothing.
        service.controller_unpublish_volume(unpublish("pv-1", "b")).await.unwrap();
        assert_eq!(store.get("pv-1").unwrap().status.unwrap().attached_node.as_deref(), Some("a"));
        service.controller_unpublish_volume(unpublish("pv-1", "a")).await.unwrap();
        assert_eq!(store.get("pv-1").unwrap().status.unwrap().attached_node, None);
    }

    #[tokio::test]
    async fn unpublish_that_comes_late_does_not_take_away_what_was_published_since() {
        let (service, store) = service();
        service.create_volume(create("pv-1", "a", GIB, &[("mobility", "Floating")])).await.unwrap();
        service.controller_publish_volume(publish("pv-1", "a")).await.unwrap();
        // A repeated call for node a has read the volume. Before it writes, the original call
        // completes and the volume is published to node b.
        *store.meanwhile.lock().unwrap() = Some(Box::new(|store: &memory::MemoryStore| {
            store.change("pv-1", |v| v.status.as_mut().unwrap().attached_node = Some("b".into()));
        }));
        service.controller_unpublish_volume(unpublish("pv-1", "a")).await.unwrap();
        assert_eq!(store.get("pv-1").unwrap().status.unwrap().attached_node.as_deref(), Some("b"));
    }

    #[tokio::test]
    async fn unpublish_goes_through_when_the_volume_changes_in_something_else() {
        let (service, store) = service();
        service.create_volume(create("pv-1", "a", GIB, &[])).await.unwrap();
        service.controller_publish_volume(publish("pv-1", "a")).await.unwrap();
        // The agent reports the usage between the read and the write.
        *store.meanwhile.lock().unwrap() = Some(Box::new(|store: &memory::MemoryStore| {
            store.change("pv-1", |v| v.status.as_mut().unwrap().used_bytes = Some(GIB / 2));
        }));
        service.controller_unpublish_volume(unpublish("pv-1", "a")).await.unwrap();
        let status = store.get("pv-1").unwrap().status.unwrap();
        assert_eq!((status.attached_node, status.used_bytes), (None, Some(GIB / 2)));
    }

    #[tokio::test]
    async fn volume_that_was_brought_back_is_given_to_no_pod_until_it_is_approved() {
        let (service, store) = service();
        service.create_volume(create("pv-1", "a", GIB, &[])).await.unwrap();
        // An agent recreated the volume from a directory. Only that agent claims that the data
        // belongs to this volume.
        let mark = |volume: &mut api::LocalPathVolume| {
            volume.metadata.labels = Some([(crate::restore_label().to_string(), "true".to_string())].into());
            volume.status.as_mut().unwrap().phase = Some(api::Phase::Orphaned);
        };
        store.change("pv-1", mark);
        let refused = service.controller_publish_volume(publish("pv-1", "a")).await.unwrap_err();
        assert_eq!(refused.code(), Code::FailedPrecondition);
        // The message tells the person who inspects the waiting pod what to do.
        assert!(refused.message().contains(&format!("{}=true", crate::restore_approval())), "{}", refused.message());
        assert_eq!(store.get("pv-1").unwrap().status.unwrap().attached_node, None);

        // Approved: the controller removes the restore label. The agent writes `Ready` after that,
        // and a pod may ask for the volume before the agent has done so.
        store.change("pv-1", |volume| volume.metadata.labels = None);
        service.controller_publish_volume(publish("pv-1", "a")).await.unwrap();
        assert_eq!(store.get("pv-1").unwrap().status.unwrap().attached_node.as_deref(), Some("a"));
    }

    #[tokio::test]
    async fn publish_of_an_unknown_volume_is_not_found() {
        let (service, _) = service();
        assert_eq!(service.controller_publish_volume(publish("pv-9", "a")).await.unwrap_err().code(), Code::NotFound);
        // Unpublish of a deleted volume has nothing to do and succeeds.
        service.controller_unpublish_volume(unpublish("pv-9", "a")).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn delete_returns_when_the_agent_has_removed_the_data() {
        let (service, store) = service();
        let delete =
            |name: &str| Request::new(csi::DeleteVolumeRequest { volume_id: name.into(), ..Default::default() });
        service.create_volume(create("pv-1", "a", GIB, &[])).await.unwrap();
        service.delete_volume(delete("pv-1")).await.unwrap();
        assert!(store.get("pv-1").is_none());
        // Deleting a volume that does not exist succeeds, because the sidecar retries deletes.
        service.delete_volume(delete("pv-1")).await.unwrap();

        // Without an agent the volume stays, marked for deletion, and the call returns an error
        // that makes the sidecar retry.
        let store = Arc::new(memory::MemoryStore::default());
        store.add_pool("a", "default", 100 * GIB);
        store.create_volume("pv-2", store_spec()).await.unwrap();
        let service = ControllerService::new(store.clone());
        assert_eq!(service.delete_volume(delete("pv-2")).await.unwrap_err().code(), Code::Aborted);
        assert!(store.get("pv-2").unwrap().metadata.deletion_timestamp.is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn volume_of_a_node_that_left_the_cluster_is_deleted_without_its_agent() {
        let store = Arc::new(memory::MemoryStore::default());
        store.add_pool("a", "default", 100 * GIB);
        store.create_volume("pv-1", store_spec()).await.unwrap();
        store.cluster_nodes.lock().unwrap().remove("a");
        let service = ControllerService::new(store.clone());
        service
            .delete_volume(Request::new(csi::DeleteVolumeRequest { volume_id: "pv-1".into(), ..Default::default() }))
            .await
            .unwrap();
        assert!(store.get("pv-1").is_none());
    }

    #[tokio::test]
    async fn claim_for_a_single_pod_is_recorded_as_such() {
        let (service, store) = service();
        let mut request = create("pv-1", "a", GIB, &[]).into_inner();
        request.volume_capabilities = vec![capability(access_mode::Mode::SingleNodeSingleWriter)];
        service.create_volume(Request::new(request)).await.unwrap();
        assert_eq!(store.get("pv-1").unwrap().spec.access_mode, api::AccessMode::ReadWriteOncePod);
        service.create_volume(create("pv-2", "a", GIB, &[])).await.unwrap();
        assert_eq!(store.get("pv-2").unwrap().spec.access_mode, api::AccessMode::ReadWriteOnce);
    }

    #[tokio::test]
    async fn controller_tells_the_sidecars_that_it_tells_one_writer_from_many() {
        // Without this capability the sidecars send ReadWriteOnce and ReadWriteOncePod as one mode,
        // SINGLE_NODE_WRITER, and the controller cannot recognize a claim for a single pod.
        let (service, _) = service();
        let request = Request::new(csi::ControllerGetCapabilitiesRequest {});
        let capabilities = service.controller_get_capabilities(request).await.unwrap().into_inner().capabilities;
        assert!(capabilities.contains(&super::capability(rpc::Type::SingleNodeMultiWriter)), "{capabilities:?}");
    }

    #[tokio::test]
    async fn claim_for_many_pods_of_a_node_is_recorded_as_read_write_once() {
        // This is what the sidecars send for ReadWriteOnce when the capability is declared.
        let (service, store) = service();
        let mut request = create("pv-1", "a", GIB, &[]).into_inner();
        request.volume_capabilities = vec![capability(access_mode::Mode::SingleNodeMultiWriter)];
        service.create_volume(Request::new(request)).await.unwrap();
        assert_eq!(store.get("pv-1").unwrap().spec.access_mode, api::AccessMode::ReadWriteOnce);
    }

    #[test]
    fn durations_are_seconds_minutes_hours_or_days() {
        for (text, seconds) in
            [("0", Some(0)), ("90s", Some(90)), ("30m", Some(1800)), ("24h", Some(86400)), ("7d", Some(604800))]
        {
            assert_eq!(crate::parse_duration(text), seconds, "{text}");
        }
        for text in ["", "24", "h", "-1h", "+1h", "1.5h", "1w"] {
            assert_eq!(crate::parse_duration(text), None, "{text}");
        }
    }

    fn store_spec() -> api::LocalPathVolumeSpec {
        api::LocalPathVolumeSpec {
            pool: "default".into(),
            size_bytes: GIB,
            mobility: api::Mobility::Pinned,
            node: "a".into(),
            inodes_per_gib: 0,
            dir_mode: "0770".into(),
            delete_grace_seconds: 0,
            access_mode: api::AccessMode::ReadWriteOnce,
            storage_class: None,
            claim: None,
            fs_type: None,
            volume_mode: Default::default(),
            mount_options: Vec::new(),
        }
    }

    /// Returns what the target node of a volume reports about the copy of the volume in its current
    /// generation.
    fn reported(store: &memory::MemoryStore, name: &str) -> Option<api::TransferState> {
        let volume = store.get(name)?;
        let operations = store.operations.lock().unwrap();
        operations.values().find(|operation| operation.syncs(&volume)).and_then(|operation| operation.state())
    }

    /// Returns a service and its store: nodes a and b with 100 GiB pools and no agents (the test
    /// acts as the agents). A floating volume of `size` is ready on node a.
    async fn floating_at_rest(size: u64) -> (Arc<ControllerService<memory::MemoryStore>>, Arc<memory::MemoryStore>) {
        let store = Arc::new(memory::MemoryStore::default());
        store.add_pool("a", "default", 100 * GIB);
        store.add_pool("b", "default", 100 * GIB);
        let spec = api::LocalPathVolumeSpec { mobility: api::Mobility::Floating, size_bytes: size, ..store_spec() };
        store.create_volume("pv-1", spec).await.unwrap();
        store.set_data_node("pv-1", "a").await.unwrap();
        store.report_ready("pv-1", "a");
        let mut service = ControllerService::new(store.clone());
        (service.poll, service.attachment_check) = (Duration::from_millis(2), Duration::from_millis(2));
        (Arc::new(service), store)
    }

    type Publishing = tokio::task::JoinHandle<Result<Response<csi::ControllerPublishVolumeResponse>, Status>>;

    fn publishing(service: &Arc<ControllerService<memory::MemoryStore>>, node: &'static str) -> Publishing {
        let service = service.clone();
        tokio::spawn(async move { service.controller_publish_volume(publish("pv-1", node)).await })
    }

    /// Waits until the volume matches `expected`. The tests that wait run with the clock of the
    /// runtime paused. The clock advances only when every task waits for it, so a sleep gives the
    /// controller a fixed number of turns and does not depend on the speed of the machine.
    async fn until(store: &memory::MemoryStore, what: &str, expected: impl Fn(&api::LocalPathVolume) -> bool) {
        for _ in 0..500 {
            if expected(&store.get("pv-1").unwrap()) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        panic!("never happened: {what}; the volume: {:?}", store.get("pv-1"));
    }

    #[tokio::test]
    async fn floating_volume_follows_its_pod_to_another_node() {
        let (service, store) = service();
        service.create_volume(create("pv-1", "a", GIB, &[("mobility", "Floating")])).await.unwrap();
        service.controller_publish_volume(publish("pv-1", "a")).await.unwrap();
        service.controller_unpublish_volume(unpublish("pv-1", "a")).await.unwrap();

        service.controller_publish_volume(publish("pv-1", "b")).await.unwrap();
        let volume = store.get("pv-1").unwrap();
        let status = volume.status.clone().unwrap();
        assert_eq!((volume.spec.node.as_str(), status.node.as_deref()), ("b", Some("b")));
        assert_eq!(status.attached_node.as_deref(), Some("b"));
        assert_eq!(status.moves, 1);
        assert_eq!(volume.destination(), None, "the volume is at rest again");
        // The node that the volume left has its space back, and the node that holds it now has
        // less.
        assert_eq!((free(&service, "a").await, free(&service, "b").await), (100 * GIB, 99 * GIB));
    }

    /// Returns a floating volume in the state that an older version of the driver left it in, after
    /// the volume was restored from a directory on node a and approved: ready, without
    /// `status.node`.
    async fn floating_with_no_node_on_record() -> (Arc<ControllerService<memory::MemoryStore>>, Arc<memory::MemoryStore>)
    {
        let store = Arc::new(memory::MemoryStore::default());
        store.add_pool("a", "default", 100 * GIB);
        store.add_pool("b", "default", 100 * GIB);
        let spec = api::LocalPathVolumeSpec { mobility: api::Mobility::Floating, size_bytes: GIB, ..store_spec() };
        store.create_volume("pv-1", spec).await.unwrap();
        store.report_ready("pv-1", "a");
        assert_eq!(store.get("pv-1").unwrap().status.unwrap().node, None);
        let mut service = ControllerService::new(store.clone());
        (service.poll, service.attachment_check) = (Duration::from_millis(2), Duration::from_millis(2));
        (Arc::new(service), store)
    }

    #[tokio::test(start_paused = true)]
    async fn volume_with_no_node_on_record_is_copied_before_it_is_given_to_a_pod_elsewhere() {
        let (service, store) = floating_with_no_node_on_record().await;
        let call = publishing(&service, "b");
        until(&store, "the volume is sent to node b", |v| v.spec.node == "b").await;
        let volume = store.get("pv-1").unwrap();
        let status = volume.status.clone().unwrap();
        assert_eq!(status.node.as_deref(), Some("a"), "the data is on node a, and now the volume says so");
        assert_eq!(volume.destination(), Some("b"), "node b is where the volume goes, not where it is");

        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!call.is_finished(), "nothing was copied: the pod must not start yet");
        let status = store.get("pv-1").unwrap().status.unwrap();
        assert_eq!((status.attached_node, status.moves), (None, 0));

        store.report_transfer("pv-1", api::TransferState::Copied, None);
        until(&store, "the volume is handed over to node b", |v| v.data_node() == "b").await;
        assert_eq!(store.get("pv-1").unwrap().moves(), 1);
        store.report_ready("pv-1", "b");
        call.await.unwrap().unwrap();
        assert_eq!(store.get("pv-1").unwrap().status.unwrap().attached_node.as_deref(), Some("b"));
    }

    #[tokio::test(start_paused = true)]
    async fn volume_that_changes_while_its_node_is_put_on_record_is_not_sent_anywhere() {
        let (service, store) = floating_with_no_node_on_record().await;
        // The agent reports the usage between the read and the write of the call.
        *store.meanwhile.lock().unwrap() = Some(Box::new(|store: &memory::MemoryStore| {
            store.change("pv-1", |v| v.status.as_mut().unwrap().used_bytes = Some(GIB));
        }));
        let error = service.controller_publish_volume(publish("pv-1", "b")).await.unwrap_err();
        assert_eq!(error.code(), Code::Aborted);
        let volume = store.get("pv-1").unwrap();
        assert_eq!(volume.spec.node, "a", "decided on a volume that has changed, the move does not start");
        assert_eq!(volume.status.unwrap().node, None);

        // The repeated call starts the move.
        let call = publishing(&service, "b");
        until(&store, "the volume is sent to node b", |v| v.spec.node == "b").await;
        assert_eq!(store.get("pv-1").unwrap().status.unwrap().node.as_deref(), Some("a"));
        call.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn lost_volume_with_no_node_on_record_gets_none_from_a_guess() {
        let (service, store) = floating_with_no_node_on_record().await;
        // An older version of the driver had set `spec.node` to node a without moving the data, and
        // the agent there found no directory. The data is on another node, and nobody knows which
        // one.
        store.change("pv-1", |v| v.status.as_mut().unwrap().phase = Some(api::Phase::Lost));
        let call = publishing(&service, "b");
        until(&store, "the volume is sent to node b", |v| v.spec.node == "b").await;
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(store.get("pv-1").unwrap().status.unwrap().node, None, "node a is not written down as its holder");
        assert!(!call.is_finished(), "no agent has said that the volume is in place");

        // Node b is the node that has the directory: its agent reports the volume as ready, and the
        // pod starts.
        store.report_ready("pv-1", "b");
        call.await.unwrap().unwrap();
        assert_eq!(store.get("pv-1").unwrap().status.unwrap().attached_node.as_deref(), Some("b"));
    }

    #[tokio::test]
    async fn pinned_volume_is_never_moved() {
        let (service, store) = service();
        service.create_volume(create("pv-1", "a", GIB, &[])).await.unwrap();
        let error = service.controller_publish_volume(publish("pv-1", "b")).await.unwrap_err();
        assert_eq!(error.code(), Code::FailedPrecondition);
        assert!(error.message().contains("pinned to node a"), "{}", error.message());
        let volume = store.get("pv-1").unwrap();
        assert_eq!((volume.spec.node.as_str(), volume.data_node()), ("a", "a"));
    }

    #[tokio::test]
    async fn volume_does_not_move_to_a_node_without_room_or_without_an_agent() {
        let (service, store) = service();
        service.create_volume(create("pv-1", "a", 60 * GIB, &[("mobility", "Floating")])).await.unwrap();
        service.create_volume(create("pv-2", "b", 60 * GIB, &[])).await.unwrap();
        let error = service.controller_publish_volume(publish("pv-1", "b")).await.unwrap_err();
        assert_eq!(error.code(), Code::ResourceExhausted);
        assert_eq!(store.get("pv-1").unwrap().spec.node, "a", "the volume is not sent anywhere");

        service
            .delete_volume(Request::new(csi::DeleteVolumeRequest { volume_id: "pv-2".into(), ..Default::default() }))
            .await
            .unwrap();
        store.age_report("b", Some(600));
        let error = service.controller_publish_volume(publish("pv-1", "b")).await.unwrap_err();
        assert_eq!(error.code(), Code::ResourceExhausted);
        assert!(error.message().contains("has not reported"), "{}", error.message());
        assert_eq!(store.get("pv-1").unwrap().spec.node, "a");
    }

    #[tokio::test(start_paused = true)]
    async fn volume_is_handed_over_when_its_copy_is_complete_and_published_when_the_node_has_it() {
        let (service, store) = floating_at_rest(60 * GIB).await;
        let call = publishing(&service, "b");
        until(&store, "the volume is sent to node b", |v| v.spec.node == "b").await;
        // While it moves, the volume takes space on both nodes.
        assert_eq!((free(&service, "a").await, free(&service, "b").await), (40 * GIB, 40 * GIB));

        for state in [api::TransferState::Queued, api::TransferState::Copying, api::TransferState::Failed] {
            store.report_transfer("pv-1", state, Some("details"));
            tokio::time::sleep(Duration::from_millis(30)).await;
            let volume = store.get("pv-1").unwrap();
            assert_eq!(volume.data_node(), "a", "{state:?}: the data is still on node a");
            assert!(!call.is_finished(), "{state:?}: the pod must not start yet");
        }

        store.report_transfer("pv-1", api::TransferState::Copied, None);
        until(&store, "the volume is handed over to node b", |v| v.data_node() == "b").await;
        let status = store.get("pv-1").unwrap().status.unwrap();
        assert_eq!((status.moves, status.phase), (1, Some(api::Phase::Pending)));
        assert_eq!(reported(&store, "pv-1"), None, "the copy is the volume now");
        assert_eq!(free(&service, "a").await, 100 * GIB, "node a has its room back");

        // The agent of the previous node writes its last report late: the report must not count.
        store.report_ready("pv-1", "a");
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!call.is_finished(), "node b has not made the copy the volume yet");
        assert_eq!(store.get("pv-1").unwrap().status.unwrap().attached_node, None);

        store.report_ready("pv-1", "b");
        call.await.unwrap().unwrap();
        assert_eq!(store.get("pv-1").unwrap().status.unwrap().attached_node.as_deref(), Some("b"));
    }

    #[tokio::test(start_paused = true)]
    async fn move_is_cancelled_when_nothing_waits_for_the_volume_on_the_node() {
        let (service, store) = floating_at_rest(GIB).await;
        let call = publishing(&service, "b");
        until(&store, "the volume is sent to node b", |v| v.spec.node == "b").await;
        // The pod was deleted, so Kubernetes no longer wants the attachment.
        store.unwanted.lock().unwrap().insert(("pv-1".into(), "b".into()));
        assert_eq!(call.await.unwrap().unwrap_err().code(), Code::Aborted);
        let volume = store.get("pv-1").unwrap();
        assert_eq!((volume.spec.node.as_str(), volume.data_node()), ("a", "a"), "the volume stays on node a");
        assert_eq!(volume.moves(), 0);
        assert_eq!(free(&service, "b").await, 100 * GIB, "node b keeps no room for it");
    }

    #[tokio::test]
    async fn volume_does_not_set_out_for_a_node_where_nothing_waits_for_it() {
        // Kubernetes keeps asking for the attachment of a pod that is already deleted.
        let (service, store) = floating_at_rest(GIB).await;
        store.unwanted.lock().unwrap().insert(("pv-1".into(), "b".into()));
        let before = store.get("pv-1").unwrap().metadata.resource_version;
        let error = service.controller_publish_volume(publish("pv-1", "b")).await.unwrap_err();
        assert_eq!(error.code(), Code::Aborted);
        let volume = store.get("pv-1").unwrap();
        assert_eq!(volume.spec.node, "a");
        assert_eq!(volume.metadata.resource_version, before, "nothing is written to the volume");
    }

    #[tokio::test]
    async fn pod_that_comes_back_before_the_volume_left_gets_it_where_it_is() {
        let (service, store) = floating_at_rest(GIB).await;
        store.set_target(&store.get("pv-1").unwrap(), "b").await.unwrap();
        store.report_transfer("pv-1", api::TransferState::Copying, None);

        service.controller_publish_volume(publish("pv-1", "a")).await.unwrap();
        let volume = store.get("pv-1").unwrap();
        assert_eq!((volume.spec.node.as_str(), volume.data_node()), ("a", "a"));
        assert_eq!(volume.status.as_ref().unwrap().attached_node.as_deref(), Some("a"));
        assert_eq!(volume.moves(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn volume_sent_to_one_node_goes_to_another_when_the_pod_does() {
        let (service, store) = floating_at_rest(GIB).await;
        store.add_pool("c", "default", 100 * GIB);
        let to_b = publishing(&service, "b");
        until(&store, "the volume is sent to node b", |v| v.spec.node == "b").await;
        let to_c = publishing(&service, "c");
        until(&store, "the volume is sent to node c", |v| v.spec.node == "c").await;
        assert_eq!(to_b.await.unwrap().unwrap_err().code(), Code::Aborted, "the call for node b gives up");

        // The report of node b was about a copy that nobody waits for any more.
        assert_eq!(reported(&store, "pv-1"), None);
        assert_eq!(store.get("pv-1").unwrap().data_node(), "a");
        store.report_transfer("pv-1", api::TransferState::Copied, None);
        until(&store, "the volume is handed over to node c", |v| v.data_node() == "c").await;
        store.report_ready("pv-1", "c");
        to_c.await.unwrap().unwrap();
        assert_eq!(store.get("pv-1").unwrap().status.unwrap().attached_node.as_deref(), Some("c"));
    }

    #[tokio::test(start_paused = true)]
    async fn report_about_a_cancelled_move_does_not_hand_the_volume_over() {
        let (service, store) = floating_at_rest(GIB).await;
        // The copy on node b was complete when its pod was deleted, and no call was waiting to see
        // it.
        store.set_target(&store.get("pv-1").unwrap(), "b").await.unwrap();
        store.report_transfer("pv-1", api::TransferState::Copied, None);
        service.controller_unpublish_volume(unpublish("pv-1", "b")).await.unwrap();
        assert_eq!(store.get("pv-1").unwrap().spec.node, "a");
        assert_eq!(reported(&store, "pv-1"), None);

        // The pod returns to node b. The old copy is not a copy of the volume in its current
        // generation.
        let call = publishing(&service, "b");
        until(&store, "the volume is sent to node b again", |v| v.spec.node == "b").await;
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(store.get("pv-1").unwrap().data_node(), "a", "the report of the cancelled move must not count");
        assert!(!call.is_finished());

        store.report_transfer("pv-1", api::TransferState::Copied, None);
        until(&store, "the volume is handed over to node b", |v| v.data_node() == "b").await;
        store.report_ready("pv-1", "b");
        call.await.unwrap().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn volume_on_its_way_grows_by_what_both_nodes_have() {
        let (service, store) = floating_at_rest(10 * GIB).await;
        let neighbour = api::LocalPathVolumeSpec { node: "b".into(), size_bytes: 85 * GIB, ..store_spec() };
        store.create_volume("pv-2", neighbour).await.unwrap();
        store.set_target(&store.get("pv-1").unwrap(), "b").await.unwrap();
        // Node a, which holds the data, has 90 GiB free. Node b, the target node, has 5 GiB free.
        assert_eq!((free(&service, "a").await, free(&service, "b").await), (90 * GIB, 5 * GIB));

        let error = service.controller_expand_volume(expand("pv-1", 20 * GIB)).await.unwrap_err();
        assert_eq!(error.code(), Code::OutOfRange, "{}", error.message());
        assert!(error.message().contains("node b"), "{}", error.message());
        assert_eq!(store.get("pv-1").unwrap().spec.size_bytes, 10 * GIB);

        // A size that fits on both nodes is accepted. No agent is there to apply it, so the call
        // returns an error that asks for a retry.
        let error = service.controller_expand_volume(expand("pv-1", 15 * GIB)).await.unwrap_err();
        assert_eq!(error.code(), Code::Aborted, "{}", error.message());
        assert_eq!(store.get("pv-1").unwrap().spec.size_bytes, 15 * GIB);
        assert_eq!((free(&service, "a").await, free(&service, "b").await), (85 * GIB, 0));
    }

    #[tokio::test]
    async fn unpublish_from_the_node_a_volume_was_sent_to_keeps_it_where_it_is() {
        let (service, store) = floating_at_rest(GIB).await;
        store.set_target(&store.get("pv-1").unwrap(), "b").await.unwrap();
        service.controller_unpublish_volume(unpublish("pv-1", "b")).await.unwrap();
        let volume = store.get("pv-1").unwrap();
        assert_eq!((volume.spec.node.as_str(), volume.data_node()), ("a", "a"));
    }

    #[tokio::test]
    async fn volume_being_deleted_is_not_moved() {
        let (service, store) = floating_at_rest(GIB).await;
        store.delete_volume("pv-1").await.unwrap();
        let error = service.controller_publish_volume(publish("pv-1", "b")).await.unwrap_err();
        assert_eq!(error.code(), Code::FailedPrecondition);
        assert_eq!(store.get("pv-1").unwrap().spec.node, "a");
    }

    /// Returns the bytes that the volumes take in pool `default` on `node`.
    fn taken(store: &memory::MemoryStore, node: &str) -> u64 {
        let volumes: Vec<api::LocalPathVolume> = store.volumes.lock().unwrap().values().cloned().collect();
        allocated_in_pool(&volumes, node, "default")
    }

    #[tokio::test]
    async fn volumes_created_at_the_same_time_do_not_take_the_same_room() {
        let (service, store) = service();
        let (one, two) = tokio::join!(
            service.create_volume(create("pv-1", "a", 60 * GIB, &[])),
            service.create_volume(create("pv-2", "a", 60 * GIB, &[])),
        );
        let refused: Vec<Code> = [one, two].into_iter().filter_map(Result::err).map(|e| e.code()).collect();
        assert_eq!(refused, [Code::ResourceExhausted], "one of the two fits, the other does not");
        assert_eq!(taken(&store, "a"), 60 * GIB);
    }

    #[tokio::test]
    async fn volume_created_while_another_grows_does_not_take_the_same_room() {
        let (service, store) = service();
        service.create_volume(create("pv-1", "a", 10 * GIB, &[])).await.unwrap();
        let (grown, created) = tokio::join!(
            service.controller_expand_volume(expand("pv-1", 60 * GIB)),
            service.create_volume(create("pv-2", "a", 60 * GIB, &[])),
        );
        assert!(grown.is_ok() != created.is_ok(), "one of the two fits: {grown:?}, {created:?}");
        assert!(taken(&store, "a") <= 100 * GIB, "{} bytes are taken of a pool of 100 GiB", taken(&store, "a"));
    }

    #[tokio::test]
    async fn volume_created_while_another_arrives_does_not_take_the_same_room() {
        let (service, store) = service();
        service.create_volume(create("pv-1", "a", 60 * GIB, &[("mobility", "Floating")])).await.unwrap();
        let (moved, created) = tokio::join!(
            service.controller_publish_volume(publish("pv-1", "b")),
            service.create_volume(create("pv-2", "b", 60 * GIB, &[])),
        );
        assert!(moved.is_ok() != created.is_ok(), "one of the two fits: {moved:?}, {created:?}");
        assert!(taken(&store, "b") <= 100 * GIB, "{} bytes are taken of a pool of 100 GiB", taken(&store, "b"));
    }

    #[test]
    fn progress_of_a_move_is_told_in_words() {
        let mut volume =
            api::LocalPathVolume::new("pv-1", api::LocalPathVolumeSpec { node: "b".into(), ..store_spec() });
        volume.metadata.generation = Some(3);
        volume.status = Some(crate::api::LocalPathVolumeStatus {
            node: Some("a".into()),
            used_bytes: Some(3 * GIB),
            ..Default::default()
        });
        let asked = crate::controller::sync_operation(&volume).unwrap();
        let transfer = |state, received_bytes, message: Option<&str>| {
            let mut operation = asked.clone();
            operation.status = Some(crate::api::LocalCSIAgentOperationStatus {
                state: Some(state),
                received_bytes,
                message: message.map(str::to_string),
                ..Default::default()
            });
            operation
        };
        let told = |operation: Option<crate::api::LocalCSIAgentOperation>| {
            relocation::progress(&volume, "b", operation.as_ref())
        };
        assert_eq!(
            told(None),
            events::Notice::normal("VolumeMoving", "waiting for the agent of node b to start copying from node a")
        );
        assert_eq!(
            told(Some(transfer(api::TransferState::Copying, Some(GIB + GIB / 2), None))),
            events::Notice::normal("VolumeMoving", "copying from node a to node b: 1.5 GiB of about 3.0 GiB")
        );
        assert_eq!(
            told(Some(transfer(api::TransferState::Copying, None, None))),
            events::Notice::normal("VolumeMoving", "copying from node a to node b")
        );
        assert_eq!(
            told(Some(transfer(api::TransferState::Queued, None, Some("node b is receiving other volumes")))),
            events::Notice::normal("VolumeMoving", "waiting for its turn: node b is receiving other volumes")
        );
        assert_eq!(
            told(Some(transfer(api::TransferState::Failed, None, Some("node a: volume pv-1 is still mounted")))),
            events::Notice::warning("VolumeMoveFailed", "node a: volume pv-1 is still mounted; node b tries again")
        );
        // A report about a copy from another node is not about this move.
        let mut other = transfer(api::TransferState::Copied, None, None);
        other.spec.sync.as_mut().unwrap().source_node = "c".into();
        assert_eq!(told(Some(other)).note, "waiting for the agent of node b to start copying from node a");
        // A report about a copy that was made before the move was cancelled and started again is
        // not about this move either.
        let mut earlier = transfer(api::TransferState::Copied, None, None);
        earlier.spec.volume_generation = 2;
        assert_eq!(told(Some(earlier)).note, "waiting for the agent of node b to start copying from node a");
    }

    #[test]
    fn sizes_are_told_in_binary_units() {
        assert_eq!(relocation::human(0), "0 B");
        assert_eq!(relocation::human(1023), "1023 B");
        assert_eq!(relocation::human(1024), "1.0 KiB");
        assert_eq!(relocation::human(1536 * 1024), "1.5 MiB");
        assert_eq!(relocation::human(100 * GIB), "100.0 GiB");
        assert_eq!(relocation::human(5000 * GIB), "4.9 TiB");
    }

    /// Starts the `relocate` loop of a controller that is the leader, or is not. Returns the task
    /// of the loop and the sender that changes who leads.
    fn relocating(
        service: &Arc<ControllerService<memory::MemoryStore>>,
        leads: bool,
    ) -> (tokio::task::JoinHandle<()>, tokio::sync::watch::Sender<bool>) {
        let (leader, leading) = tokio::sync::watch::channel(leads);
        (tokio::spawn(service.clone().relocate(leading)), leader)
    }

    /// The controller was restarted while a volume was moving, or the attacher waits between two
    /// attempts. No call is waiting, and the move must not depend on a call.
    #[tokio::test(start_paused = true)]
    async fn volume_is_handed_over_with_no_call_waiting_for_it() {
        let (service, store) = floating_at_rest(GIB).await;
        store.set_target(&store.get("pv-1").unwrap(), "b").await.unwrap();
        let _reconciler = relocating(&service, true);
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(store.get("pv-1").unwrap().data_node(), "a", "the copy is not complete yet");

        store.report_transfer("pv-1", api::TransferState::Copied, None);
        until(&store, "the volume is handed over to node b", |v| v.data_node() == "b").await;
        let status = store.get("pv-1").unwrap().status.unwrap();
        assert_eq!((status.moves, status.phase, status.attached_node), (1, Some(api::Phase::Pending), None));
    }

    #[tokio::test(start_paused = true)]
    async fn move_is_called_off_with_no_call_waiting_for_it() {
        let (service, store) = floating_at_rest(GIB).await;
        store.set_target(&store.get("pv-1").unwrap(), "b").await.unwrap();
        store.report_transfer("pv-1", api::TransferState::Copying, None);
        // The pod is deleted, and the call that started the move no longer exists.
        store.unwanted.lock().unwrap().insert(("pv-1".into(), "b".into()));
        let _reconciler = relocating(&service, true);
        until(&store, "the volume stays on node a", |v| v.spec.node == "a").await;
        let volume = store.get("pv-1").unwrap();
        assert_eq!((volume.data_node(), volume.moves()), ("a", 0));
        assert_eq!(free(&service, "b").await, 100 * GIB, "node b keeps no room for it");
    }

    #[tokio::test(start_paused = true)]
    async fn replica_that_does_not_lead_moves_nothing_until_it_does() {
        let (service, store) = floating_at_rest(GIB).await;
        store.set_target(&store.get("pv-1").unwrap(), "b").await.unwrap();
        store.report_transfer("pv-1", api::TransferState::Copied, None);
        let before = store.get("pv-1").unwrap().metadata.resource_version;
        let (_reconciler, leader) = relocating(&service, false);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(store.get("pv-1").unwrap().metadata.resource_version, before, "nothing is written to the volume");

        leader.send_replace(true);
        until(&store, "the volume is handed over to node b", |v| v.data_node() == "b").await;
    }

    #[tokio::test(start_paused = true)]
    async fn call_and_reconciler_hand_a_volume_over_once() {
        let (service, store) = floating_at_rest(GIB).await;
        let _reconciler = relocating(&service, true);
        let call = publishing(&service, "b");
        until(&store, "the volume is sent to node b", |v| v.spec.node == "b").await;
        store.report_transfer("pv-1", api::TransferState::Copied, None);
        until(&store, "the volume is handed over to node b", |v| v.data_node() == "b").await;
        store.report_ready("pv-1", "b");
        call.await.unwrap().unwrap();
        let status = store.get("pv-1").unwrap().status.unwrap();
        assert_eq!((status.moves, status.attached_node.as_deref()), (1, Some("b")));
    }

    /// The volume was handed over, and the call that waited for it was lost together with its
    /// controller. The next call finds the data already on the node, but the agent of that node
    /// still has to turn the copy into the volume.
    #[tokio::test(start_paused = true)]
    async fn volume_that_was_handed_over_is_published_when_its_node_has_made_it_the_volume() {
        let (service, store) = floating_at_rest(GIB).await;
        store.set_target(&store.get("pv-1").unwrap(), "b").await.unwrap();
        store.report_transfer("pv-1", api::TransferState::Copied, None);
        store.commit_move(&store.get("pv-1").unwrap(), "b").await.unwrap();

        let call = publishing(&service, "b");
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!call.is_finished(), "node b has not made the copy the volume yet");
        assert_eq!(store.get("pv-1").unwrap().status.unwrap().attached_node, None);
        // The agent of the previous node writes its last report late: the report must not count.
        store.report_ready("pv-1", "a");
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!call.is_finished());

        store.report_ready("pv-1", "b");
        call.await.unwrap().unwrap();
        assert_eq!(store.get("pv-1").unwrap().status.unwrap().attached_node.as_deref(), Some("b"));
    }

    /// A server that is told to stop waits for its open calls, and a call that waits for a volume
    /// to arrive may take hours.
    #[tokio::test(start_paused = true)]
    async fn call_that_waits_for_a_move_is_answered_when_the_controller_stops() {
        let store = Arc::new(memory::MemoryStore::default());
        store.add_pool("a", "default", 100 * GIB);
        store.add_pool("b", "default", 100 * GIB);
        let spec = api::LocalPathVolumeSpec { mobility: api::Mobility::Floating, size_bytes: GIB, ..store_spec() };
        store.create_volume("pv-1", spec).await.unwrap();
        store.set_data_node("pv-1", "a").await.unwrap();
        store.report_ready("pv-1", "a");
        let (stop, stopping) = tokio::sync::watch::channel(false);
        let mut service = ControllerService::new(store.clone()).with_stopping(stopping);
        (service.poll, service.attachment_check) = (Duration::from_millis(2), Duration::from_millis(2));
        let service = Arc::new(service);

        let call = publishing(&service, "b");
        until(&store, "the volume is sent to node b", |v| v.spec.node == "b").await;
        stop.send_replace(true);
        let refusal = tokio::time::timeout(Duration::from_secs(1), call).await.expect("the call is answered");
        assert_eq!(refusal.unwrap().unwrap_err().code(), Code::Unavailable);
        assert_eq!(store.get("pv-1").unwrap().spec.node, "b", "the volume goes on: the next call finds it on its way");
    }

    #[tokio::test(start_paused = true)]
    async fn call_that_waits_for_an_agent_is_answered_when_the_controller_stops() {
        // There is no agent, so the directory of a new volume is never created.
        let store = Arc::new(memory::MemoryStore::default());
        store.add_pool("a", "default", 100 * GIB);
        let (stop, stopping) = tokio::sync::watch::channel(false);
        let service = Arc::new(ControllerService::new(store.clone()).with_stopping(stopping));
        let call = tokio::spawn({
            let service = service.clone();
            async move { service.create_volume(create("pv-1", "a", GIB, &[])).await }
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!call.is_finished());
        stop.send_replace(true);
        let refusal = tokio::time::timeout(Duration::from_secs(1), call).await.expect("the call is answered");
        assert_eq!(refusal.unwrap().unwrap_err().code(), Code::Unavailable);
    }

    /// Returns a service with a 10 GiB volume that its agent has reported as ready. The store has
    /// no agent: the test writes what the agent would write.
    async fn reported_ready() -> (ControllerService<memory::MemoryStore>, Arc<memory::MemoryStore>) {
        let store = Arc::new(memory::MemoryStore::default());
        store.add_pool("a", "default", 100 * GIB);
        store.create_volume("pv-1", api::LocalPathVolumeSpec { size_bytes: 10 * GIB, ..store_spec() }).await.unwrap();
        store.set_data_node("pv-1", "a").await.unwrap();
        store.report_ready("pv-1", "a");
        let mut service = ControllerService::new(store.clone());
        (service.wait, service.poll) = (Duration::from_millis(50), Duration::from_millis(2));
        (service, store)
    }

    /// A report of an agent is valid for the spec that the volume had at that time. An applied size
    /// that is large enough proves only that the size is applied.
    #[tokio::test]
    async fn volume_is_ready_when_its_agent_says_so_of_the_spec_it_has_now() {
        let (_, store) = reported_ready().await;
        store.report_condition("pv-1", "True", "Provisioned", 0);
        assert!(provision::ready(store.get("pv-1").as_ref()).unwrap());

        store.report_condition("pv-1", "True", "Provisioned", 1);
        assert!(!provision::ready(store.get("pv-1").as_ref()).unwrap(), "said of the spec before the last change");
        let status = store.get("pv-1").unwrap().status.unwrap();
        assert_eq!(
            (status.phase, status.capacity_bytes),
            (Some(api::Phase::Ready), Some(10 * GIB)),
            "by these it would be"
        );
    }

    #[tokio::test]
    async fn condition_of_the_agent_tells_a_volume_that_is_not_ready_from_one_that_is_lost() {
        let (_, store) = reported_ready().await;
        for (status, reason) in [("False", "PoolNotReady"), ("False", "InvalidDirMode"), ("Unknown", "PoolNotReady")] {
            store.report_condition("pv-1", status, reason, 0);
            assert!(!provision::ready(store.get("pv-1").as_ref()).unwrap(), "{status} {reason}");
        }
        store.report_condition("pv-1", "False", "DirectoryLost", 0);
        let lost = provision::ready(store.get("pv-1").as_ref()).unwrap_err();
        assert_eq!((lost.code(), lost.message()), (Code::DataLoss, "DirectoryLost in words"));

        // Restored and waiting for approval: the volume counts as ready, as before.
        store.report_condition("pv-1", "False", "AwaitingApproval", 0);
        assert!(provision::ready(store.get("pv-1").as_ref()).unwrap());
        store.report_condition("pv-1", "False", "AwaitingApproval", 1);
        assert!(!provision::ready(store.get("pv-1").as_ref()).unwrap());
    }

    #[tokio::test]
    async fn expansion_waits_for_the_agent_to_say_that_it_has_applied_the_new_size() {
        let (service, store) = reported_ready().await;
        store.report_condition("pv-1", "True", "Provisioned", 0);
        // Nobody acts as the agent: the new size is written, and the condition of the agent is
        // still about the old size.
        let refusal = service.controller_expand_volume(expand("pv-1", 20 * GIB)).await.unwrap_err();
        assert_eq!(refusal.code(), Code::Aborted, "{}", refusal.message());
        assert_eq!(store.get("pv-1").unwrap().spec.size_bytes, 20 * GIB);

        store.report_ready("pv-1", "a");
        store.report_condition("pv-1", "True", "Provisioned", 0);
        service.controller_expand_volume(expand("pv-1", 20 * GIB)).await.unwrap();
    }

    #[tokio::test]
    async fn handover_takes_back_what_the_former_node_said_of_the_volume() {
        let (_, store) = floating_at_rest(GIB).await;
        store.report_condition("pv-1", "True", "Provisioned", 0);
        store.set_target(&store.get("pv-1").unwrap(), "b").await.unwrap();
        store.commit_move(&store.get("pv-1").unwrap(), "b").await.unwrap();
        let volume = store.get("pv-1").unwrap();
        assert_eq!(volume.condition("Ready"), None);
        assert!(!provision::ready(Some(&volume)).unwrap());
    }

    #[test]
    fn failure_of_the_store_is_answered_by_what_the_sidecar_is_to_do_about_it() {
        let refused = |code: StatusCode| {
            let message = "leases is forbidden".to_string();
            Status::from(store::StoreError::Refused { code, reason: "Reason".into(), message })
        };
        // Another writer was first, the object already exists, or it is deleted: repeat and read
        // again.
        assert_eq!(refused(StatusCode::CONFLICT).code(), Code::Aborted);
        assert_eq!(refused(StatusCode::NOT_FOUND).code(), Code::Aborted);
        // The permissions of the service account: a retry does not help.
        assert_eq!(refused(StatusCode::FORBIDDEN).code(), Code::PermissionDenied);
        assert_eq!(refused(StatusCode::UNAUTHORIZED).code(), Code::PermissionDenied);
        // What the driver wrote is not valid.
        assert_eq!(refused(StatusCode::UNPROCESSABLE_ENTITY).code(), Code::Internal);
        assert_eq!(refused(StatusCode::BAD_REQUEST).code(), Code::Internal);
        // A server that is busy or failing.
        for code in [
            StatusCode::TOO_MANY_REQUESTS,
            StatusCode::INTERNAL_SERVER_ERROR,
            StatusCode::SERVICE_UNAVAILABLE,
            StatusCode::GATEWAY_TIMEOUT,
        ] {
            assert_eq!(refused(code).code(), Code::Unavailable, "{code}");
        }
        let forbidden = refused(StatusCode::FORBIDDEN);
        assert!(forbidden.message().contains("leases is forbidden"), "{}", forbidden.message());

        let behind = store::StoreError::NotShown { volume: "pv-1".into(), waited: Duration::from_secs(5) };
        assert_eq!(Status::from(behind).code(), Code::Unavailable);
        let unversioned = store::StoreError::Unversioned { volume: "pv-1".into() };
        assert_eq!(Status::from(unversioned).code(), Code::Internal);
    }

    #[tokio::test]
    async fn volume_that_is_there_already_is_answered_with_a_call_to_repeat() {
        let (_, store) = reported_ready().await;
        // This is what a second replica gets when the first replica has created the volume and the
        // watch of the second replica has not shown it yet.
        let spec = store.get("pv-1").unwrap().spec;
        let refusal: Status = store.create_volume("pv-1", spec).await.unwrap_err().into();
        assert_eq!(refusal.code(), Code::Aborted, "{}", refusal.message());
    }

    #[tokio::test]
    async fn pool_that_takes_no_volumes_says_which_of_the_reasons_it_is() {
        let (_, store) = service();
        let node = store.node("a").await.unwrap();
        let now = crate::unix_now();
        let free = |node: Option<&crate::api::LocalPathNode>, name: &str, pool: &str, now: u64| {
            free_in_pool(node, &[], name, pool, now, 120)
        };
        assert_eq!(free(node.as_ref(), "a", "default", now), Ok(100 * GIB));
        assert_eq!(free(None, "z", "default", now), Err(Closed::NoAgent { node: "z".into() }));
        let no_pool = Closed::NoPool { node: "a".into(), pool: "fast".into() };
        assert_eq!(free(node.as_ref(), "a", "fast", now), Err(no_pool));
        let silent = free(node.as_ref(), "a", "default", now + 500).unwrap_err();
        assert!(matches!(&silent, Closed::Silent { node, age } if node == "a" && *age >= 500), "{silent:?}");
        assert!(silent.to_string().starts_with("the agent on node a has not reported for 50"), "{silent}");

        store.age_report("a", None);
        let node = store.node("a").await.unwrap();
        assert_eq!(free(node.as_ref(), "a", "default", now), Err(Closed::NeverReported { node: "a".into() }));
    }

    #[tokio::test(start_paused = true)]
    async fn volume_copied_to_a_node_takes_its_room_there_until_the_copy_is_cancelled() {
        use crate::api;
        use crate::api::testing;
        let (service, store) = floating_at_rest(10 * GIB).await;
        let neighbour = api::LocalPathVolumeSpec { node: "b".into(), size_bytes: 85 * GIB, ..store_spec() };
        store.create_volume("pv-2", neighbour).await.unwrap();
        assert_eq!(free(&service, "b").await, 15 * GIB);

        let generation = store.get("pv-1").unwrap().metadata.generation.unwrap_or(0);
        let copy = testing::operation("pv-1-copy", api::OperationType::Copy, "b", "m-1", "pv-1", generation, "a");
        store.operations.lock().unwrap().insert("pv-1-copy".into(), copy);
        // Node b reserves the full size of the volume for its copy, not the bytes that the copy
        // holds.
        assert_eq!((free(&service, "a").await, free(&service, "b").await), (90 * GIB, 5 * GIB));
        let error = service.controller_expand_volume(expand("pv-1", 20 * GIB)).await.unwrap_err();
        assert_eq!(error.code(), Code::OutOfRange, "{}", error.message());
        assert!(error.message().contains("node b"), "{}", error.message());

        let cancel = testing::operation("pv-1-cancel", api::OperationType::Cancel, "b", "m-1", "pv-1", generation, "");
        store.operations.lock().unwrap().insert("pv-1-cancel".into(), cancel.clone());
        assert_eq!(free(&service, "b").await, 5 * GIB, "until the cancel is done");
        let done = testing::reported(cancel, api::TransferState::Completed, None);
        store.operations.lock().unwrap().insert("pv-1-cancel".into(), done);
        assert_eq!(free(&service, "b").await, 15 * GIB);
    }

    /// A migration has set `spec.node` to node b, and its last pass is copied. A pod that asks for
    /// the volume on a third node does not change the target: the volume still belongs to the
    /// migration. After the hand over the volume follows the pod as any floating volume does.
    #[tokio::test(start_paused = true)]
    async fn volume_a_migration_has_sent_away_is_not_sent_on_to_a_third_node() {
        use crate::api;
        use crate::api::testing;
        let (service, store) = floating_at_rest(GIB).await;
        store.add_pool("c", "default", 100 * GIB);
        let before = store.get("pv-1").unwrap().metadata.generation.unwrap_or(0);
        let copy = testing::operation("pv-1-copy", api::OperationType::Copy, "b", "m-1", "pv-1", before, "a");
        store
            .operations
            .lock()
            .unwrap()
            .insert("pv-1-copy".into(), testing::reported(copy, api::TransferState::Copied, Some(0)));
        store.set_target(&store.get("pv-1").unwrap(), "b").await.unwrap();
        let sent = store.get("pv-1").unwrap().metadata.generation.unwrap_or(0);
        let sync =
            testing::operation(&format!("pv-1-sync-{sent}"), api::OperationType::Sync, "b", "m-1", "pv-1", sent, "a");
        store
            .operations
            .lock()
            .unwrap()
            .insert("pv-1-sync".into(), testing::reported(sync, api::TransferState::Copied, Some(0)));

        // If the call were not refused, it would wait for the volume to arrive, and would wait
        // forever.
        let answer = tokio::time::timeout(Duration::from_secs(60), service.publish("pv-1", "c")).await;
        let error = answer.expect("the call is answered, not left to wait").unwrap_err();
        assert_eq!(error.code(), Code::FailedPrecondition, "{}", error.message());
        assert!(error.message().contains("being migrated to node b"), "{}", error.message());
        let volume = store.get("pv-1").unwrap();
        assert_eq!((volume.spec.node.as_str(), volume.data_node()), ("b", "a"), "the volume goes where it was sent");
        assert_eq!(volume.metadata.generation.unwrap_or(0), sent, "and is the volume the last pass has copied");
        assert!(volume.migration(store.operations.lock().unwrap().values()).is_some(), "the migration has it still");

        // The migration hands the volume over. After that the volume follows the pod on node c as
        // any floating volume does.
        assert!(store.commit_move(&volume, "b").await.unwrap());
        store.report_ready("pv-1", "b");
        let _publishing = publishing(&service, "c");
        until(&store, "the volume sets out for the pod", |v| v.spec.node == "c").await;
        assert_eq!(store.get("pv-1").unwrap().data_node(), "b");
    }

    /// A migration has set `spec.node` to node b after its warm copy. The migration controls the
    /// move: no pod cancels it, nothing else copies the volume or hands it over, and the volume
    /// cannot be deleted meanwhile. After the migration is cancelled, the move is an ordinary one
    /// again.
    #[tokio::test(start_paused = true)]
    async fn volume_a_migration_sends_away_goes_whatever_its_pods_do() {
        use crate::api;
        use crate::api::testing;
        let (service, store) = floating_at_rest(GIB).await;
        let before = store.get("pv-1").unwrap().metadata.generation.unwrap_or(0);
        let copy = testing::operation("pv-1-copy", api::OperationType::Copy, "b", "m-1", "pv-1", before, "a");
        store
            .operations
            .lock()
            .unwrap()
            .insert("pv-1-copy".into(), testing::reported(copy, api::TransferState::Copied, Some(0)));
        store.set_target(&store.get("pv-1").unwrap(), "b").await.unwrap();
        let sent = store.get("pv-1").unwrap().metadata.generation.unwrap_or(0);
        // No pod waits for the volume on node b.
        store.unwanted.lock().unwrap().insert(("pv-1".into(), "b".into()));
        let _reconciler = relocating(&service, true);
        tokio::time::sleep(Duration::from_millis(100)).await;
        let volume = store.get("pv-1").unwrap();
        assert_eq!((volume.spec.node.as_str(), volume.data_node()), ("b", "a"), "the move goes on");
        assert_eq!(store.operations.lock().unwrap().len(), 1, "the migration asks for its own sync");

        let error = service.publish("pv-1", "a").await.unwrap_err();
        assert_eq!(error.code(), Code::FailedPrecondition, "{}", error.message());
        assert!(error.message().contains("being migrated to node b"), "{}", error.message());
        service.unpublish("pv-1", "b").await.unwrap();
        let error = service.delete("pv-1").await.unwrap_err();
        assert_eq!(error.code(), Code::FailedPrecondition, "{}", error.message());
        assert_eq!(store.get("pv-1").unwrap().spec.node, "b", "neither a pod back on node a nor one gone from b");

        let sync =
            testing::operation(&format!("pv-1-sync-{sent}"), api::OperationType::Sync, "b", "m-1", "pv-1", sent, "a");
        store
            .operations
            .lock()
            .unwrap()
            .insert("pv-1-sync".into(), testing::reported(sync, api::TransferState::Copied, Some(0)));
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(store.get("pv-1").unwrap().data_node(), "a", "the migration hands its volumes over");

        let cancel = testing::operation("pv-1-cancel", api::OperationType::Cancel, "b", "m-1", "pv-1", sent, "");
        store
            .operations
            .lock()
            .unwrap()
            .insert("pv-1-cancel".into(), testing::reported(cancel, api::TransferState::Completed, None));
        until(&store, "the move nobody waits for is called back", |v| v.spec.node == "a").await;
        assert_eq!(store.get("pv-1").unwrap().data_node(), "a");
    }

    /// A migration has set `spec.node` to node b, its last pass is copied, and the volume is not
    /// handed over yet. A new size would be a new generation of the volume. The pass would then be
    /// a copy of an older generation, and the migration would look finished. The `Sync` that the
    /// pod on node b then asks for would get the name of the `Sync` that the migration waits for.
    #[tokio::test(start_paused = true)]
    async fn volume_a_migration_has_sent_away_does_not_grow_until_it_is_handed_over() {
        use crate::api;
        use crate::api::testing;
        let (service, store) = floating_at_rest(GIB).await;
        let before = store.get("pv-1").unwrap().metadata.generation.unwrap_or(0);
        let copy = testing::operation("pv-1-copy", api::OperationType::Copy, "b", "m-1", "pv-1", before, "a");
        store
            .operations
            .lock()
            .unwrap()
            .insert("pv-1-copy".into(), testing::reported(copy, api::TransferState::Copied, Some(0)));
        store.set_target(&store.get("pv-1").unwrap(), "b").await.unwrap();
        let sent = store.get("pv-1").unwrap().metadata.generation.unwrap_or(0);
        let name = format!("pv-1-sync-{sent}");
        let sync = testing::operation(&name, api::OperationType::Sync, "b", "m-1", "pv-1", sent, "a");
        store
            .operations
            .lock()
            .unwrap()
            .insert(name.clone(), testing::reported(sync, api::TransferState::Copied, Some(0)));
        // A pod waits for the volume on node b the whole time.
        let _reconciler = relocating(&service, true);

        let error = service.controller_expand_volume(expand("pv-1", 2 * GIB)).await.unwrap_err();
        // Not FAILED_PRECONDITION: that code tells the resizer to stop retrying while a pod uses
        // the volume.
        assert_eq!(error.code(), Code::Unavailable, "{}", error.message());
        assert!(error.message().contains("being migrated to node b"), "{}", error.message());
        tokio::time::sleep(Duration::from_millis(100)).await;
        let volume = store.get("pv-1").unwrap();
        assert_eq!(volume.spec.size_bytes, GIB);
        assert_eq!(volume.metadata.generation.unwrap_or(0), sent, "the volume is the one the pass copied");
        assert_eq!((volume.spec.node.as_str(), volume.data_node()), ("b", "a"), "and the migration's to hand over");
        let names: Vec<String> = store.operations.lock().unwrap().keys().cloned().collect();
        assert_eq!(names.len(), 2, "no pass is asked for the volume itself: {names:?}");

        // After the hand over the volume grows as any other volume.
        assert!(store.commit_move(&volume, "b").await.unwrap());
        let growing = {
            let service = service.clone();
            tokio::spawn(async move { service.controller_expand_volume(expand("pv-1", 2 * GIB)).await })
        };
        until(&store, "the new size is on record", |v| v.spec.size_bytes == 2 * GIB).await;
        store.report_ready("pv-1", "b");
        let grown = growing.await.unwrap().unwrap().into_inner();
        assert_eq!(grown.capacity_bytes as u64, 2 * GIB);
    }

    #[tokio::test]
    async fn volume_whose_name_cannot_be_a_part_of_a_node_label_is_refused() {
        let (service, store) = service();
        for name in ["pv".repeat(32), "pv-1-".to_string(), "pv 1".to_string()] {
            let error = service.create_volume(create(&name, "a", GIB, &[])).await.unwrap_err();
            assert_eq!(error.code(), Code::InvalidArgument, "{name}");
            assert!(error.message().contains("cannot be a part of a node label"), "{}", error.message());
        }
        assert!(store.volumes.lock().unwrap().is_empty());
        // The longest name that a label accepts.
        let longest = format!("p{}", "v".repeat(62));
        service.create_volume(create(&longest, "a", GIB, &[])).await.unwrap();
    }

    #[tokio::test]
    async fn labels_of_the_nodes_follow_the_volumes() {
        let (service, store) = service();
        service.create_volume(create("pv-f", "a", GIB, &[("mobility", "Floating")])).await.unwrap();
        service.create_volume(create("pv-p", "a", GIB, &[])).await.unwrap();
        let nodes = |names: &[&str]| names.iter().map(|name| name.to_string()).collect::<BTreeSet<_>>();

        // The node is closed for scheduling: the `Floating` volume may leave it.
        store.cordoned.lock().unwrap().insert("a".into());
        service.place_once().await.unwrap();
        assert_eq!(store.labelled("pv-f"), nodes(&["a", "b"]));
        assert_eq!(store.labelled("pv-p"), nodes(&["a"]));

        // The node is opened again before any pod left.
        store.cordoned.lock().unwrap().clear();
        service.place_once().await.unwrap();
        assert_eq!(store.labelled("pv-f"), nodes(&["a"]));

        // A label that somebody removed is added again, and a label of a deleted volume is removed.
        store.labels.lock().unwrap().clear();
        store.labels.lock().unwrap().entry("b".into()).or_default().insert("pv-gone".into());
        service.place_once().await.unwrap();
        assert_eq!(store.labelled("pv-f"), nodes(&["a"]));
        assert_eq!(store.labelled("pv-p"), nodes(&["a"]));
        assert_eq!(store.labelled("pv-gone"), nodes(&[]));

        service
            .delete_volume(Request::new(csi::DeleteVolumeRequest { volume_id: "pv-f".into(), ..Default::default() }))
            .await
            .unwrap();
        service.place_once().await.unwrap();
        assert_eq!(store.labelled("pv-f"), nodes(&[]), "the label goes with the volume");
    }
}
