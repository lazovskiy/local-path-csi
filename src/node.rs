//! CSI Node service: makes a volume appear at the path the kubelet hands to the pod.

use std::collections::HashMap;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use tonic::{Request, Response, Status};

use crate::csi::node_server;
use crate::csi::node_service_capability;
use crate::csi::node_service_capability::rpc;
use crate::csi::volume_usage;
use crate::{api, backend, config, controller, csi, mount, pool};

pub struct NodeService {
    node_name: String,
    pools: backend::Pools,
    /// Where the volumes are read from before one is published; `None` publishes whatever
    /// volume the pool has, without asking where it belongs.
    records: Option<kube::Api<api::LocalPathVolume>>,
}

impl NodeService {
    pub fn new(node_name: String, config: Arc<config::Config>) -> Self {
        Self { node_name, pools: backend::Pools::new(&config), records: None }
    }

    /// Publishes a volume only where the cluster says it is and has to be: see [`fence`].
    pub fn fenced(self, records: kube::Api<api::LocalPathVolume>) -> Self {
        Self { records: Some(records), ..self }
    }
}

/// The pool of the volume `name` when this node, `node`, may give it to a pod: the data of the
/// volume is here, and the volume is not sent to another node. `record` is the volume as the API
/// server has it now.
///
/// The cache of the agent is not asked: a volume that has just been sent elsewhere must not be
/// mounted here while its last copy is read, or the copy would miss what the pod writes. A pod
/// that comes back to a node the volume has left does not start, whatever placed it there.
pub fn fence<'a>(record: Option<&'a api::LocalPathVolume>, name: &str, node: &str) -> Result<&'a str, Status> {
    let Some(volume) = record else {
        return Err(Status::not_found(format!("volume {name} does not exist")));
    };
    let holder = volume.data_node();
    if holder != node {
        return Err(Status::failed_precondition(format!("volume {name} is on node {holder}, not on {node}")));
    }
    if volume.changing().is_some() {
        return Err(Status::failed_precondition(format!(
            "volume {name} is being made a volume of another StorageClass"
        )));
    }
    if let Some(destination) = volume.destination() {
        return Err(Status::failed_precondition(format!("volume {name} is being moved to node {destination}")));
    }
    Ok(&volume.spec.pool)
}

/// Makes `capability`, what a request asks of the mount of a volume, ask for the mount options
/// of `record`, when the volume has a filesystem of the driver. A pool of directories mounts
/// nothing of its own, and a block volume has no mount.
fn as_recorded(record: Option<&api::LocalPathVolume>, capability: Option<&mut csi::VolumeCapability>) {
    let kept = record.filter(|volume| volume.spec.fs_type.is_some());
    let asked = capability.and_then(|capability| capability.access_type.as_mut());
    if let (Some(volume), Some(csi::volume_capability::AccessType::Mount(mount))) = (kept, asked) {
        mount.mount_flags = volume.spec.mount_options.clone();
    }
}

fn internal(what: &str, path: &str, error: std::io::Error) -> Status {
    Status::internal(format!("{what} {path}: {error}"))
}

/// What it takes for `target` to show a volume.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Publish {
    /// Nothing is mounted there: the volume is to be mounted, as a bind mount of its directory
    /// or as a mount of its device.
    Bind,
    /// The volume is mounted there as asked.
    Nothing,
    /// The volume is mounted there, writable when it has to be read-only or the other way round.
    SetReadOnly(bool),
}

/// Something else is mounted where a volume has to appear.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{} is mounted and does not show {}", .target.display(), .volume.display())]
struct Occupied {
    target: PathBuf,
    /// The directory of the volume, or its device.
    volume: PathBuf,
}

/// Decides what to do about `target`, where the volume that a pod is given as `source` has to
/// appear; `shown_at` is where the volume is mounted now. The kubelet repeats its call after a
/// restart of the agent, and a mount made by an earlier call is still there; but a path that is
/// mounted is not yet a path that shows the volume, the way it was asked for. `Err` when
/// something else is mounted there: that is not touched.
fn plan_for(
    mountinfo: &str,
    shown_at: &[PathBuf],
    source: &Path,
    target: &Path,
    read_only: bool,
) -> Result<Publish, Occupied> {
    let Some(mount) = pool::find_mount(mountinfo, target) else { return Ok(Publish::Bind) };
    if !shown_at.iter().any(|at| at == target) {
        return Err(Occupied { target: target.to_path_buf(), volume: source.to_path_buf() });
    }
    Ok(if mount.read_only == read_only { Publish::Nothing } else { Publish::SetReadOnly(read_only) })
}

/// [`plan_for`] a volume that is the directory `source`: it is mounted where its directory is
/// bound, which is what a pool of directories answers for its volumes.
#[cfg(test)]
fn publish_plan(mountinfo: &str, source: &Path, target: &Path, read_only: bool) -> Result<Publish, Occupied> {
    plan_for(mountinfo, &pool::binds_of(mountinfo, source), source, target, read_only)
}

/// Whether `path` shows volume `volume` of this node: the volume of one of the pools is mounted
/// there.
fn published_at(pools: impl Into<backend::Pools>, mountinfo: &str, volume: &str, path: &Path) -> bool {
    let shows = |pool: &std::sync::Arc<dyn crate::backend::Backend>| {
        pool.valid_name(volume) && pool.mounted_at(mountinfo, volume).iter().any(|at| at == path)
    };
    pools.into().iter().any(shows)
}

/// The statistics of the filesystem at the path of `request`, which is the volume as its pod
/// sees it. A path the volume is not mounted at - it was unpublished, or never was there - is a
/// plain directory, and its statistics would be the ones of the disk of the node, given out
/// for the volume.
fn statistics(pools: &backend::Pools, request: &csi::NodeGetVolumeStatsRequest) -> Result<pool::Stats, Status> {
    let missing = |what: &'static str| {
        move |e: std::io::Error| match e.kind() {
            ErrorKind::NotFound => Status::not_found(format!("{} does not exist", request.volume_path)),
            _ => internal(what, &request.volume_path, e),
        }
    };
    // The path as the kernel names it: mountinfo has no symbolic links in it.
    let path = std::fs::canonicalize(&request.volume_path).map_err(missing("resolve"))?;
    let mountinfo = std::fs::read_to_string("/proc/self/mountinfo").map_err(|e| internal("read", "mountinfo", e))?;
    if !published_at(pools.clone(), &mountinfo, &request.volume_id, &path) {
        return Err(Status::not_found(format!(
            "volume {} is not published at {}",
            request.volume_id, request.volume_path
        )));
    }
    pool::stats(&path).map_err(missing("statfs"))
}

/// The size of the device at `path`, when `path` is a block device: a volume that is given to
/// its pod as one has no filesystem to ask.
fn device_size(path: &Path) -> std::io::Result<Option<u64>> {
    use std::io::Seek;
    use std::os::unix::fs::FileTypeExt;
    if !std::fs::metadata(path)?.file_type().is_block_device() {
        return Ok(None);
    }
    std::fs::File::open(path)?.seek(std::io::SeekFrom::End(0)).map(Some)
}

/// Makes the volume of `request` appear at its target path. Everything here waits for a disk.
/// Whether what a pool has as a volume is not the volume any more: its record has been handed
/// over since (`moves` are those of the record), and the complete copy that is the volume now
/// lies next to it (`arrived`), where the agent has not put it in its place yet. That happens
/// only to a volume that changes its StorageClass inside one pool. A pod given the data of
/// before would write what the volume is never to have, and keep the agent from the exchange.
fn superseded(arrived: bool, passport: Option<&api::Passport>, moves: u64) -> bool {
    arrived && crate::agent::age(passport, moves) == crate::agent::Standing::Older
}

fn publish(
    pools: &backend::Pools,
    node_name: &str,
    pool_name: &str,
    request: &csi::NodePublishVolumeRequest,
    moves: Option<u64>,
) -> Result<(), Status> {
    let volume = &request.volume_id;
    // Before anything is looked for on the disk: only a pool of devices has a volume to give
    // as one.
    let block = request.volume_capability.as_ref().is_some_and(controller::is_block);
    if block && !pools.get(pool_name).is_some_and(|pool| pool.blocks().is_some()) {
        return Err(Status::invalid_argument(format!(
            "volumeMode Block is not supported: pool {pool_name:?} on node {node_name} has no volumes that are devices"
        )));
    }
    let absent =
        || Status::not_found(format!("volume {volume} has no directory in pool {pool_name:?} on node {node_name}"));
    let pool = pools.get(pool_name).filter(|pool| pool.valid_name(volume)).ok_or_else(absent)?;
    let source = pool.source(volume).map_err(|e| internal("look for", volume, e))?.ok_or_else(absent)?;
    if let Some(moves) = moves {
        let passport = || pool.passport(volume).ok().and_then(|json| api::Passport::parse(&json));
        let arrived = pool.arrived(volume).map_err(|e| internal("look for the copy of", volume, e))?;
        if superseded(arrived, passport().as_ref(), moves) {
            // The kubelet asks again, and by then the agent has made the copy the volume.
            return Err(Status::failed_precondition(format!(
                "volume {volume} in pool {pool_name:?} on node {node_name} is the data of before its last hand over: its copy is not put in its place yet"
            )));
        }
    }
    // What is asked of the mount: for a filesystem of the driver the options of the record,
    // put into the request above, otherwise those of the PersistentVolume. A pool of directories
    // mounts nothing of its own, and does not look at it.
    let options: &[String] = match request.volume_capability.as_ref().and_then(|c| c.access_type.as_ref()) {
        Some(csi::volume_capability::AccessType::Mount(mount)) => &mount.mount_flags,
        _ => &[],
    };
    let read_only = pool.read_only(request.readonly, options);
    let target = Path::new(&request.target_path);
    let place = if block { device_place(target) } else { std::fs::create_dir_all(target) };
    place.map_err(|e| internal("create", &request.target_path, e))?;
    let mountinfo = std::fs::read_to_string("/proc/self/mountinfo").map_err(|e| internal("read", "mountinfo", e))?;
    let plan = plan_for(&mountinfo, &pool.mounted_at(&mountinfo, volume), &source, target, read_only)
        .map_err(|occupied| Status::failed_precondition(occupied.to_string()))?;
    let refused = |what: &str, error: std::io::Error| match error.kind() {
        ErrorKind::InvalidInput => Status::invalid_argument(error.to_string()),
        _ => internal(what, &request.target_path, error),
    };
    match plan {
        Publish::Nothing => {}
        Publish::Bind if block => {
            pool.attach(volume, target, read_only).map_err(|e| refused("bind the device at", e))?;
            tracing::info!(volume = %request.volume_id, target = %request.target_path, "published as a device");
        }
        Publish::Bind => {
            let access = backend::Access { read_only, options };
            pool.mount(volume, &source, target, &access).map_err(|e| refused("mount", e))?;
            tracing::info!(volume = %request.volume_id, target = %request.target_path, "published");
        }
        Publish::SetReadOnly(read_only) => {
            let access = backend::Access { read_only, options };
            pool.remount(target, &access).map_err(|e| refused("remount", e))?;
            tracing::info!(volume = %request.volume_id, target = %request.target_path, read_only, "the mount is brought in line with the request");
        }
    }
    Ok(())
}

/// Makes the file a device is bound at, when it is not there: the kubelet makes the directory
/// above it at most.
fn device_place(target: &Path) -> std::io::Result<()> {
    if let Some(above) = target.parent() {
        std::fs::create_dir_all(above)?;
    }
    std::fs::OpenOptions::new().create(true).append(true).open(target).map(drop)
}

/// Removes what a volume was shown at, once nothing is mounted there: a directory, or the file
/// a device was bound at. The kernel removes neither while something is still mounted at it.
fn remove_place(target: &Path) -> std::io::Result<()> {
    let is_file = std::fs::symlink_metadata(target).is_ok_and(|found| found.file_type().is_file());
    // remove_dir, not remove_dir_all: if the unmount silently left the volume in place, its
    // data must survive.
    match if is_file { std::fs::remove_file(target) } else { std::fs::remove_dir(target) } {
        Err(e) if e.kind() != ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// Takes the volume away from the target path of `request`, and the path with it.
fn unpublish(request: &csi::NodeUnpublishVolumeRequest) -> Result<(), Status> {
    let target = Path::new(&request.target_path);
    mount::unmount(target).map_err(|e| internal("unmount", &request.target_path, e))?;
    remove_place(target).map_err(|e| internal("remove", &request.target_path, e))?;
    tracing::info!(volume = %request.volume_id, target = %request.target_path, "unpublished");
    Ok(())
}

#[tonic::async_trait]
impl node_server::Node for NodeService {
    async fn node_get_info(
        &self,
        _: Request<csi::NodeGetInfoRequest>,
    ) -> Result<Response<csi::NodeGetInfoResponse>, Status> {
        Ok(Response::new(csi::NodeGetInfoResponse {
            node_id: self.node_name.clone(),
            max_volumes_per_node: 0,
            accessible_topology: Some(csi::Topology {
                segments: HashMap::from([
                    (crate::topology_node().to_string(), self.node_name.clone()),
                    (crate::topology_storage().to_string(), "true".to_string()),
                ]),
            }),
        }))
    }

    async fn node_get_capabilities(
        &self,
        _: Request<csi::NodeGetCapabilitiesRequest>,
    ) -> Result<Response<csi::NodeGetCapabilitiesResponse>, Status> {
        let capability = |kind: rpc::Type| csi::NodeServiceCapability {
            r#type: Some(node_service_capability::Type::Rpc(node_service_capability::Rpc { r#type: kind.into() })),
        };
        // The second one is what the controller declares too: the kubelet asks the node how to
        // name the access mode of a ReadWriteOncePod claim.
        let capabilities = vec![capability(rpc::Type::GetVolumeStats), capability(rpc::Type::SingleNodeMultiWriter)];
        Ok(Response::new(csi::NodeGetCapabilitiesResponse { capabilities }))
    }

    async fn node_publish_volume(
        &self,
        request: Request<csi::NodePublishVolumeRequest>,
    ) -> Result<Response<csi::NodePublishVolumeResponse>, Status> {
        let mut request = request.into_inner();
        if request.volume_id.is_empty() || request.target_path.is_empty() {
            return Err(Status::invalid_argument("volume id and target path are required"));
        }
        // The mount options of a PersistentVolume are not looked at here: a volume made before
        // they were refused at its creation was published without them and still is.
        let context = request.volume_context.get(controller::CONTEXT_POOL).cloned().unwrap_or_default();
        // From before the volume is read until it is mounted: the node that is sent the volume
        // reads its last copy under the same lock, and so either sees this mount or is seen here.
        let _giving_out_waits = crate::locks::volume(&request.volume_id).await;
        let (pool, moves) = match &self.records {
            None => (context, None),
            Some(records) => {
                // An API server that cannot be asked gives no permission: the kubelet asks again.
                let read = records.get_opt(&request.volume_id).await;
                let record = read.map_err(|e| Status::unavailable(format!("Kubernetes API: {e}")))?;
                let pool = fence(record.as_ref(), &request.volume_id, &self.node_name)?.to_string();
                // A filesystem of the driver is mounted with the options of the record. Those of
                // the request are of the PersistentVolume, which never changes, and the volume
                // may be of another StorageClass than the one it was made for.
                as_recorded(record.as_ref(), request.volume_capability.as_mut());
                (pool, record.as_ref().map(api::LocalPathVolume::moves))
            }
        };
        let (pools, node_name) = (self.pools.clone(), self.node_name.clone());
        crate::blocking(move || publish(&pools, &node_name, &pool, &request, moves)).await?;
        Ok(Response::new(csi::NodePublishVolumeResponse {}))
    }

    async fn node_unpublish_volume(
        &self,
        request: Request<csi::NodeUnpublishVolumeRequest>,
    ) -> Result<Response<csi::NodeUnpublishVolumeResponse>, Status> {
        let request = request.into_inner();
        if request.target_path.is_empty() {
            return Err(Status::invalid_argument("target path is required"));
        }
        crate::blocking(move || unpublish(&request)).await?;
        Ok(Response::new(csi::NodeUnpublishVolumeResponse {}))
    }

    async fn node_get_volume_stats(
        &self,
        request: Request<csi::NodeGetVolumeStatsRequest>,
    ) -> Result<Response<csi::NodeGetVolumeStatsResponse>, Status> {
        let request = request.into_inner();
        if request.volume_id.is_empty() || request.volume_path.is_empty() {
            return Err(Status::invalid_argument("volume id and volume path are required"));
        }
        let pools = self.pools.clone();
        let usage = |unit: volume_usage::Unit, total: u64, available: u64, used: u64| csi::VolumeUsage {
            unit: unit.into(),
            total: total as i64,
            available: available as i64,
            used: used as i64,
        };
        let measured = crate::blocking(move || {
            // After the path is known to show the volume: what the filesystem of `/dev` has
            // is not what a device has.
            let stats = statistics(&pools, &request)?;
            let size = device_size(Path::new(&request.volume_path));
            Ok::<_, Status>((stats, size.map_err(|e| internal("measure", &request.volume_path, e))?))
        });
        let usage = match measured.await? {
            // A device says how large it is, and nothing of what is written on it.
            (_, Some(size)) => vec![csi::VolumeUsage {
                unit: volume_usage::Unit::Bytes.into(),
                total: size as i64,
                ..Default::default()
            }],
            (stats, None) => vec![
                usage(volume_usage::Unit::Bytes, stats.total_bytes, stats.available_bytes, stats.used_bytes),
                usage(volume_usage::Unit::Inodes, stats.total_inodes, stats.free_inodes, stats.used_inodes),
            ],
        };
        Ok(Response::new(csi::NodeGetVolumeStatsResponse { usage, volume_condition: None }))
    }

    async fn node_stage_volume(
        &self,
        _: Request<csi::NodeStageVolumeRequest>,
    ) -> Result<Response<csi::NodeStageVolumeResponse>, Status> {
        Err(Status::unimplemented("NodeStageVolume"))
    }

    async fn node_unstage_volume(
        &self,
        _: Request<csi::NodeUnstageVolumeRequest>,
    ) -> Result<Response<csi::NodeUnstageVolumeResponse>, Status> {
        Err(Status::unimplemented("NodeUnstageVolume"))
    }

    async fn node_expand_volume(
        &self,
        _: Request<csi::NodeExpandVolumeRequest>,
    ) -> Result<Response<csi::NodeExpandVolumeResponse>, Status> {
        Err(Status::unimplemented("NodeExpandVolume"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::csi::node_server::Node as _;
    use crate::csi::volume_capability;

    #[test]
    fn filesystem_of_the_driver_is_mounted_with_the_options_of_the_record() {
        let mount = |flags: &[&str]| csi::VolumeCapability {
            access_mode: None,
            access_type: Some(volume_capability::AccessType::Mount(volume_capability::MountVolume {
                mount_flags: flags.iter().map(|flag| flag.to_string()).collect(),
                ..Default::default()
            })),
        };
        let volume = |spec: serde_json::Value| {
            let mut all = serde_json::json!({"pool": "thin", "sizeBytes": 1 << 30, "node": "a", "dirMode": "0770"});
            json_patch::merge(&mut all, &spec);
            api::LocalPathVolume::new("pv-1", serde_json::from_value(all).unwrap())
        };
        let flags = |capability: &csi::VolumeCapability| match &capability.access_type {
            Some(volume_capability::AccessType::Mount(mount)) => mount.mount_flags.clone(),
            _ => Vec::new(),
        };
        // The PersistentVolume names the options of the StorageClass the volume was made for.
        let mut asked = mount(&["noatime"]);
        as_recorded(Some(&volume(serde_json::json!({"fsType": "ext4", "mountOptions": ["nodev"]}))), Some(&mut asked));
        assert_eq!(flags(&asked), ["nodev"]);
        let mut asked = mount(&["noatime"]);
        as_recorded(Some(&volume(serde_json::json!({"fsType": "ext4"}))), Some(&mut asked));
        assert!(flags(&asked).is_empty());
        // A directory is not mounted by the driver: what is asked is left to be refused or not.
        let mut asked = mount(&["noatime"]);
        as_recorded(Some(&volume(serde_json::json!({}))), Some(&mut asked));
        assert_eq!(flags(&asked), ["noatime"]);
        // A block volume has no mount.
        let mut asked = csi::VolumeCapability {
            access_mode: None,
            access_type: Some(volume_capability::AccessType::Block(volume_capability::BlockVolume {})),
        };
        as_recorded(Some(&volume(serde_json::json!({"volumeMode": "Block"}))), Some(&mut asked));
        assert!(matches!(asked.access_type, Some(volume_capability::AccessType::Block(_))));
        as_recorded(None, None);
    }

    fn service() -> NodeService {
        let config = config::Config {
            pools: Vec::new(),
            project_id_base: 1000,
            transfer: Default::default(),
            thin_pools: Vec::new(),
        };
        NodeService::new("a".into(), Arc::new(config))
    }

    #[test]
    fn path_that_is_mounted_is_checked_for_what_it_shows_and_how() {
        let mountinfo = "\
22 1 259:2 / / rw,relatime shared:1 - ext4 /dev/mapper/main-root rw
901 22 253:3 / /mnt/pool rw,relatime shared:40 - xfs /dev/mapper/nvme-pool rw,prjquota
950 22 253:3 /volumes/pv-1/data /pods/uid-1/mount rw,relatime - xfs /dev/mapper/nvme-pool rw,prjquota
951 22 253:3 /volumes/pv-1/data /pods/uid-2/mount ro,relatime - xfs /dev/mapper/nvme-pool rw,prjquota
952 22 253:3 /volumes/pv-2/data /pods/uid-3/mount rw,relatime - xfs /dev/mapper/nvme-pool rw,prjquota
953 22 259:2 /var/lib/other /pods/uid-4/mount rw,relatime - ext4 /dev/mapper/main-root rw";
        let source = Path::new("/mnt/pool/volumes/pv-1/data");
        let plan = |target: &str, read_only| publish_plan(mountinfo, source, Path::new(target), read_only);
        assert_eq!(plan("/pods/uid-9/mount", false), Ok(Publish::Bind));
        assert_eq!(plan("/pods/uid-9/mount", true), Ok(Publish::Bind));
        // The call is repeated: the mount of the first one is there.
        assert_eq!(plan("/pods/uid-1/mount", false), Ok(Publish::Nothing));
        assert_eq!(plan("/pods/uid-2/mount", true), Ok(Publish::Nothing));
        // A mount that was to be read-only and was left writable: the agent died between the
        // two calls a read-only bind takes.
        assert_eq!(plan("/pods/uid-1/mount", true), Ok(Publish::SetReadOnly(true)));
        assert_eq!(plan("/pods/uid-2/mount", false), Ok(Publish::SetReadOnly(false)));
        // Another volume, and something that is no volume at all.
        for target in ["/pods/uid-3/mount", "/pods/uid-4/mount"] {
            let refusal = plan(target, false).unwrap_err().to_string();
            assert!(refusal.contains("does not show /mnt/pool/volumes/pv-1/data"), "{refusal}");
        }
    }

    #[test]
    fn path_that_shows_a_device_is_checked_as_one_that_shows_a_directory() {
        // A volume that is a device is mounted with its filesystem at every path, and where it
        // is shown is told by the numbers of the device.
        let mountinfo = "\
22 1 259:2 / / rw,relatime shared:1 - ext4 /dev/mapper/main-root rw
950 22 252:4 / /pods/uid-1/mount rw,relatime - ext4 /dev/mapper/vg-vol.pv--1 rw,discard
951 22 252:4 / /pods/uid-2/mount ro,relatime - ext4 /dev/mapper/vg-vol.pv--1 rw,discard
952 22 252:5 / /pods/uid-3/mount rw,relatime - ext4 /dev/mapper/vg-vol.pv--2 rw,discard";
        let source = Path::new("/dev/mapper/vg-vol.pv--1");
        let shown_at = pool::mounts_of_device(mountinfo, (252, 4));
        let plan = |target: &str, read_only| plan_for(mountinfo, &shown_at, source, Path::new(target), read_only);
        assert_eq!(plan("/pods/uid-9/mount", true), Ok(Publish::Bind));
        assert_eq!(plan("/pods/uid-1/mount", false), Ok(Publish::Nothing));
        assert_eq!(plan("/pods/uid-2/mount", true), Ok(Publish::Nothing));
        assert_eq!(plan("/pods/uid-1/mount", true), Ok(Publish::SetReadOnly(true)));
        // The device of another volume is there.
        let refusal = plan("/pods/uid-3/mount", false).unwrap_err().to_string();
        assert!(refusal.contains("does not show /dev/mapper/vg-vol.pv--1"), "{refusal}");
    }

    /// A path nothing is at, different for every test.
    fn nowhere(test: &str) -> String {
        std::env::temp_dir()
            .join(format!("local-path-csi-node-{}-{test}/missing", std::process::id()))
            .display()
            .to_string()
    }

    #[test]
    fn data_of_before_a_hand_over_is_not_given_to_a_pod_while_its_copy_waits_next_to_it() {
        let passport = |moves| {
            api::Passport::parse(&format!(
                r#"{{"name":"pv-1","spec":{{"node":"a","pool":"thin","sizeBytes":1,"dirMode":"0750"}},"moves":{moves}}}"#
            ))
        };
        assert!(passport(1).is_some(), "the passport of the test is one");
        // Handed over, and the copy lies next to the data of before: the kubelet waits.
        assert!(superseded(true, passport(1).as_ref(), 2));
        // The copy has been put in its place: the data says the moves of the record.
        assert!(!superseded(false, passport(2).as_ref(), 2));
        // A copy of a change that was called back lies next to the volume, which is the volume.
        assert!(!superseded(true, passport(2).as_ref(), 2));
        // No copy waits: data that says fewer moves is all there is, and it is given.
        assert!(!superseded(false, passport(1).as_ref(), 2));
        // A passport that cannot be read puts nothing away, and keeps no pod waiting.
        assert!(!superseded(true, None, 2));
    }

    #[tokio::test]
    async fn volume_without_a_directory_on_the_node_is_not_published() {
        let request = csi::NodePublishVolumeRequest {
            volume_id: "pv-1".into(),
            target_path: nowhere("publish"),
            volume_context: HashMap::from([(controller::CONTEXT_POOL.to_string(), "default".to_string())]),
            ..Default::default()
        };
        let target = request.target_path.clone();
        let error = service().node_publish_volume(Request::new(request)).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::NotFound, "{}", error.message());
        assert!(!Path::new(&target).exists(), "nothing is made for a volume that is not there");
    }

    #[tokio::test]
    async fn statistics_of_a_path_that_is_not_there_are_not_found() {
        let request = csi::NodeGetVolumeStatsRequest {
            volume_id: "pv-1".into(),
            volume_path: nowhere("stats"),
            ..Default::default()
        };
        let error = service().node_get_volume_stats(Request::new(request)).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::NotFound, "{}", error.message());
    }

    #[test]
    fn statistics_are_given_for_a_path_that_shows_the_volume() {
        let pool = |name: &str, path: &str| config::Pool {
            name: name.into(),
            path: path.into(),
            quota: true,
            require_mountpoint: true,
            overcommit: 1.0,
        };
        let config = config::Config {
            pools: vec![pool("default", "/mnt/pool"), pool("fast", "/mnt/fast")],
            project_id_base: 1000,
            transfer: Default::default(),
            thin_pools: Vec::new(),
        };
        let mountinfo = "\
22 1 259:2 / / rw,relatime shared:1 - ext4 /dev/mapper/main-root rw
901 22 253:3 / /mnt/pool rw,relatime shared:40 - xfs /dev/mapper/nvme-pool rw,prjquota
902 22 253:4 / /mnt/fast rw,relatime shared:41 - xfs /dev/mapper/nvme-fast rw,prjquota
950 22 253:3 /volumes/pv-1/data /pods/uid-1/mount rw,relatime - xfs /dev/mapper/nvme-pool rw,prjquota
951 22 253:3 /volumes/pv-2/data /pods/uid-2/mount rw,relatime - xfs /dev/mapper/nvme-pool rw,prjquota
952 22 253:4 /volumes/pv-3/data /pods/uid-3/mount rw,relatime - xfs /dev/mapper/nvme-fast rw,prjquota";
        let published = |volume: &str, path: &str| published_at(&config, mountinfo, volume, Path::new(path));
        assert!(published("pv-1", "/pods/uid-1/mount"));
        assert!(published("pv-3", "/pods/uid-3/mount"), "a volume of another pool");
        // A path where the volume was and is no more is a directory of the root filesystem:
        // its statistics would be the ones of the disk of the node.
        assert!(!published("pv-1", "/pods/uid-9/mount"));
        assert!(!published("pv-1", "/pods/uid-2/mount"), "the path shows another volume");
        assert!(!published("pv-1", "/mnt/pool"), "the pool itself is no volume");
        assert!(!published("pv-9", "/pods/uid-1/mount"));
        assert!(!published("../pv-1", "/pods/uid-1/mount"));
    }

    #[tokio::test]
    async fn block_volume_is_refused_before_anything_is_looked_for_on_the_disk() {
        use volume_capability::{AccessType, BlockVolume};
        let request = csi::NodePublishVolumeRequest {
            volume_id: "pv-1".into(),
            target_path: "/nonexistent/local-path-csi/target".into(),
            volume_capability: Some(csi::VolumeCapability {
                access_type: Some(AccessType::Block(BlockVolume {})),
                access_mode: None,
            }),
            ..Default::default()
        };
        let error = service().node_publish_volume(Request::new(request)).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument, "{}", error.message());
        assert!(error.message().contains("Block"), "{}", error.message());
    }

    #[test]
    fn place_of_a_device_is_a_file_and_goes_with_the_volume() {
        let scratch = std::env::temp_dir().join(format!("local-path-csi-device-place-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&scratch);
        // The kubelet makes the directories above the target path at most.
        let target = scratch.join("publish/pv-1/uid-1");
        device_place(&target).unwrap();
        assert!(target.is_file());
        // A second call finds it there, and leaves what is in it.
        std::fs::write(&target, "kept").unwrap();
        device_place(&target).unwrap();
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "kept");
        // A file is no device, and has no size to give for one.
        assert_eq!(device_size(&target).unwrap(), None);

        remove_place(&target).unwrap();
        assert!(!target.exists());
        // And again, as the kubelet repeats its call; a directory goes the same way.
        remove_place(&target).unwrap();
        remove_place(&scratch.join("publish/pv-1")).unwrap();
        assert!(!scratch.join("publish/pv-1").exists());
        std::fs::remove_dir_all(&scratch).unwrap();
    }

    /// A volume of pool `fast` whose data is on `holder` and that has to be on `node`.
    fn record(holder: Option<&str>, node: &str) -> api::LocalPathVolume {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "v1alpha1", "kind": "LocalPathVolume",
            "metadata": {"name": "pv-1"},
            "spec": {"pool": "fast", "sizeBytes": 1, "mobility": "Floating", "node": node, "dirMode": "0777"},
            "status": {"node": holder},
        }))
        .unwrap()
    }

    #[test]
    fn volume_is_given_to_a_pod_only_where_its_data_is_and_stays() {
        let allowed = |record: &api::LocalPathVolume| {
            fence(Some(record), "pv-1", "a").map(str::to_string).map_err(|e| e.to_string())
        };
        assert_eq!(allowed(&record(Some("a"), "a")), Ok("fast".to_string()), "the pool comes from the record");
        // Created, and not handed over anywhere yet: the data is where the volume has to be.
        assert_eq!(allowed(&record(None, "a")), Ok("fast".to_string()));

        let refused = |record: Option<&api::LocalPathVolume>| fence(record, "pv-1", "a").unwrap_err();
        let sent = refused(Some(&record(Some("a"), "b")));
        assert_eq!(sent.code(), tonic::Code::FailedPrecondition);
        assert!(sent.message().contains("moved to node b"), "{}", sent.message());
        let gone = refused(Some(&record(Some("b"), "b")));
        assert_eq!(gone.code(), tonic::Code::FailedPrecondition);
        assert!(gone.message().contains("is on node b"), "{}", gone.message());
        // On its way back here: the data is still on the other node.
        assert_eq!(refused(Some(&record(Some("b"), "a"))).code(), tonic::Code::FailedPrecondition);
        assert_eq!(refused(None).code(), tonic::Code::NotFound);
    }

    #[tokio::test]
    async fn node_tells_the_kubelet_that_it_tells_one_writer_from_many() {
        // The kubelet asks the node, not the controller: without the capability it publishes a
        // volume of a ReadWriteOncePod claim as SINGLE_NODE_WRITER.
        let request = Request::new(csi::NodeGetCapabilitiesRequest {});
        let capabilities = service().node_get_capabilities(request).await.unwrap().into_inner().capabilities;
        let declared: Vec<rpc::Type> = capabilities
            .iter()
            .filter_map(|c| c.r#type.as_ref().map(|node_service_capability::Type::Rpc(rpc)| rpc.r#type()))
            .collect();
        assert!(declared.contains(&rpc::Type::SingleNodeMultiWriter), "{declared:?}");
        assert!(declared.contains(&rpc::Type::GetVolumeStats), "{declared:?}");
    }
}
