//! What a request may ask for: the capabilities of a volume, its size, its node and the parameters
//! of its StorageClass.

use std::collections::HashMap;

use tonic::Status;

use crate::backend::thin_lvm;
use crate::csi::volume_capability;
use crate::csi::volume_capability::access_mode;
use crate::{api, csi, tools};

/// StorageClass parameters.
pub(super) const PARAM_POOL: &str = "pool";
const PARAM_MOBILITY: &str = "mobility";
const PARAM_DIR_MODE: &str = "dirMode";
const PARAM_INODES_PER_GIB: &str = "inodesPerGiB";
const PARAM_DELETE_GRACE_PERIOD: &str = "deleteGracePeriod";
/// Parameters the provisioner adds on its own, among them the claim the volume is created for.
const PROVISIONER_PREFIX: &str = "csi.storage.k8s.io/";
pub(super) const PARAM_CLAIM_NAME: &str = "csi.storage.k8s.io/pvc/name";
pub(super) const PARAM_CLAIM_NAMESPACE: &str = "csi.storage.k8s.io/pvc/namespace";

const DEFAULT_DIR_MODE: &str = "0770";

/// Key of the volume context that tells the agent which pool the volume is in.
pub const CONTEXT_POOL: &str = "pool";

/// Whether the capability asks for the volume as a block device. One that does not say how the
/// volume is used is taken for a mount.
pub(crate) fn is_block(capability: &csi::VolumeCapability) -> bool {
    matches!(capability.access_type, Some(volume_capability::AccessType::Block(_)))
}

/// A volume that is a directory cannot be handed to a pod as a block device.
fn check_access_type(capability: &csi::VolumeCapability) -> Result<(), Status> {
    if is_block(capability) {
        return Err(Status::invalid_argument(
            "volumeMode Block is not supported: a volume is a directory, use volumeMode Filesystem",
        ));
    }
    Ok(())
}

/// The volume mode the capabilities ask for: all of them the same one.
fn volume_mode(capabilities: &[csi::VolumeCapability]) -> Result<api::VolumeMode, Status> {
    match capabilities.iter().filter(|capability| is_block(capability)).count() {
        0 => Ok(api::VolumeMode::Filesystem),
        all if all == capabilities.len() => Ok(api::VolumeMode::Block),
        _ => Err(Status::invalid_argument(
            "a volume is a block device or a filesystem, and the capabilities ask for both",
        )),
    }
}

/// What a volume of any pool may be asked to do: to be given to pods of one node.
pub(super) fn check_access(capabilities: &[csi::VolumeCapability]) -> Result<(), Status> {
    if capabilities.is_empty() {
        return Err(Status::invalid_argument("volume capabilities are required"));
    }
    for capability in capabilities {
        // A volume on one node cannot be mounted on several nodes at once.
        let mode = capability.access_mode.as_ref().map(|m| m.mode()).unwrap_or(access_mode::Mode::Unknown);
        match mode {
            access_mode::Mode::SingleNodeWriter
            | access_mode::Mode::SingleNodeSingleWriter
            | access_mode::Mode::SingleNodeMultiWriter => {}
            other => {
                return Err(Status::invalid_argument(format!(
                    "access mode {} is not supported: a volume lives on one node, use ReadWriteOnce or ReadWriteOncePod",
                    other.as_str_name()
                )));
            }
        }
    }
    Ok(())
}

/// The mount options the capabilities ask for, each once, in the order they come.
fn mount_flags(capabilities: &[csi::VolumeCapability]) -> Vec<String> {
    let mut flags: Vec<String> = Vec::new();
    for capability in capabilities {
        if let Some(volume_capability::AccessType::Mount(mount)) = &capability.access_type {
            flags.extend(mount.mount_flags.iter().filter(|flag| !flags.contains(flag)).cloned().collect::<Vec<_>>());
        }
    }
    flags
}

/// What a volume that is a directory may be asked to do: to be bind-mounted as it is, on one
/// node.
pub(super) fn check_capabilities(capabilities: &[csi::VolumeCapability]) -> Result<(), Status> {
    capabilities.iter().try_for_each(check_access_type)?;
    check_access(capabilities)?;
    // The options of a mount are those of the filesystem of the pool, which the driver does
    // not mount: taking them and applying none would be a silent lie.
    let flags = mount_flags(capabilities);
    if !flags.is_empty() {
        return Err(Status::invalid_argument(format!(
            "mount options {} are not supported: a volume is a directory of a filesystem that is mounted already, remove mountOptions from the StorageClass",
            flags.join(",")
        )));
    }
    Ok(())
}

/// The mount options a volume of a thin pool may be mounted with.
fn check_mount_options(options: &[String]) -> Result<(), Status> {
    let sorted = thin_lvm::mount_options(options).map_err(|refusal| Status::invalid_argument(refusal.to_string()))?;
    // Every pod gets a mount of its own, and one of them cannot make the filesystem read-only
    // for the others.
    if sorted.read_only {
        return Err(Status::invalid_argument(
            "mount option ro is not supported: a pod gets a volume read-only with readOnly of its volume mount",
        ));
    }
    if thin_lvm::options_tag(options).len() > thin_lvm::TAG {
        return Err(Status::invalid_argument(format!(
            "mount options {} are too long to be kept with the volume",
            options.join(",")
        )));
    }
    Ok(())
}

/// What the capabilities ask of a volume that is there.
pub(super) fn check_capabilities_of(
    volume: &api::LocalPathVolume,
    capabilities: &[csi::VolumeCapability],
) -> Result<(), Status> {
    if !volume.spec.is_device() {
        return check_capabilities(capabilities);
    }
    check_access(capabilities)?;
    let (asked, is) = (volume_mode(capabilities)?, volume.spec.volume_mode);
    if asked != is {
        return Err(Status::invalid_argument(format!(
            "the volume was made with volumeMode {is:?}, and volumeMode {asked:?} is asked for"
        )));
    }
    check_mount_options(&mount_flags(capabilities))
}

/// Makes `spec` the spec of a volume of a pool that keeps its volumes the way `pool` says, or
/// refuses what such a pool cannot give. `pool` is the pool on the node of the volume as its
/// agent reports it; a pool nobody has reported is taken for one of directories, and the
/// volume waits for it as any other.
pub(super) fn fit(
    spec: &mut api::LocalPathVolumeSpec,
    name: &str,
    pool: Option<&api::PoolStatus>,
    capabilities: &[csi::VolumeCapability],
) -> Result<(), Status> {
    let invalid = |problem: String| Status::invalid_argument(problem);
    match pool.map(|pool| pool.backend).unwrap_or_default() {
        api::PoolBackend::Directory => check_capabilities(capabilities),
        api::PoolBackend::ThinLvm => {
            let pool_name = &spec.pool;
            // `<group>/<thin pool>`: the name of the volume becomes a part of names in the group.
            let group = pool.and_then(|pool| pool.path.split_once('/')).map(|(group, _)| group).unwrap_or_default();
            if !thin_lvm::valid_name(group, name) {
                return Err(invalid(format!(
                    "volume name {name:?} cannot be the name of a logical volume in volume group {group}: letters, digits, '+', '_', '.' and '-', and short enough for a device name"
                )));
            }
            if spec.inodes_per_gib != 0 {
                return Err(invalid(format!(
                    "parameter {PARAM_INODES_PER_GIB}: pool {pool_name} makes a filesystem for every volume, which has its own number of inodes; remove the parameter"
                )));
            }
            if volume_mode(capabilities)? == api::VolumeMode::Block {
                // A device as it is: no filesystem of the driver, and so nothing to mount.
                spec.volume_mode = api::VolumeMode::Block;
                return Ok(());
            }
            let asked = capabilities.iter().find_map(|capability| match &capability.access_type {
                Some(volume_capability::AccessType::Mount(mount)) if !mount.fs_type.is_empty() => Some(&mount.fs_type),
                _ => None,
            });
            let filesystem = asked.map(String::as_str).unwrap_or(thin_lvm::DEFAULT_FILESYSTEM);
            if !tools::FILESYSTEMS.contains(&filesystem) {
                return Err(invalid(format!(
                    "filesystem {filesystem} is not supported: use {} in {PROVISIONER_PREFIX}fstype of the StorageClass",
                    tools::FILESYSTEMS.join(" or ")
                )));
            }
            if let Some(smallest) =
                tools::smallest_filesystem(filesystem).filter(|smallest| spec.size_bytes < *smallest)
            {
                return Err(invalid(format!(
                    "a volume with {filesystem} is at least {} MiB large, and {} bytes are asked for",
                    smallest >> 20,
                    spec.size_bytes
                )));
            }
            let options = mount_flags(capabilities);
            check_mount_options(&options)?;
            spec.fs_type = Some(filesystem.to_string());
            spec.mount_options = options;
            Ok(())
        }
        api::PoolBackend::Unknown => Err(Status::failed_precondition(format!(
            "pool {} on node {} keeps its volumes in a way this controller does not know: the agent of the node is newer",
            spec.pool, spec.node
        ))),
    }
}

/// A claim for one pod only is recorded as such: a volume brought back from its directory gets
/// a PersistentVolume with the same access mode.
pub(super) fn access_mode(capabilities: &[csi::VolumeCapability]) -> api::AccessMode {
    let single_pod = |c: &csi::VolumeCapability| {
        c.access_mode.as_ref().is_some_and(|m| m.mode() == access_mode::Mode::SingleNodeSingleWriter)
    };
    if capabilities.iter().any(single_pod) { api::AccessMode::ReadWriteOncePod } else { api::AccessMode::ReadWriteOnce }
}

/// The node the scheduler selected for the first consumer comes first in `preferred`.
pub(super) fn selected_node(requirement: Option<&csi::TopologyRequirement>) -> Result<String, Status> {
    let key = crate::topology_node();
    requirement
        .into_iter()
        .flat_map(|r| r.preferred.iter().chain(r.requisite.iter()))
        .find_map(|t| t.segments.get(key).cloned())
        .ok_or_else(|| {
            Status::invalid_argument(format!(
                "no {key} in accessibility requirements: the StorageClass must use WaitForFirstConsumer"
            ))
        })
}

pub(super) fn requested_size(range: Option<&csi::CapacityRange>) -> Result<u64, Status> {
    let (required, limit) = range.map(|r| (r.required_bytes, r.limit_bytes)).unwrap_or((0, 0));
    if required < 0 || limit < 0 || (limit > 0 && required > limit) {
        return Err(Status::invalid_argument("capacity range is inconsistent"));
    }
    match if required > 0 { required } else { limit } {
        0 => Err(Status::invalid_argument("a volume size is required")),
        size => Ok(size as u64),
    }
}

pub(super) fn parse_spec(
    parameters: &HashMap<String, String>,
    node: String,
    size_bytes: u64,
    access_mode: api::AccessMode,
) -> Result<api::LocalPathVolumeSpec, Status> {
    let invalid = |name: &str, problem: String| Status::invalid_argument(format!("parameter {name}: {problem}"));
    for name in parameters.keys().filter(|n| !n.starts_with(PROVISIONER_PREFIX)) {
        if ![PARAM_POOL, PARAM_MOBILITY, PARAM_DIR_MODE, PARAM_INODES_PER_GIB, PARAM_DELETE_GRACE_PERIOD]
            .contains(&name.as_str())
        {
            return Err(invalid(name, "unknown parameter".into()));
        }
    }
    let pool = parameters.get(PARAM_POOL).filter(|p| !p.is_empty()).cloned();
    let pool = pool.ok_or_else(|| invalid(PARAM_POOL, "the pool of the StorageClass is required".into()))?;
    let mobility = match parameters.get(PARAM_MOBILITY).map(String::as_str) {
        None | Some("Pinned") => api::Mobility::Pinned,
        Some("Floating") => api::Mobility::Floating,
        Some(other) => {
            return Err(invalid(PARAM_MOBILITY, format!("unknown value {other:?}, expected Pinned or Floating")));
        }
    };
    let inodes_per_gib = match parameters.get(PARAM_INODES_PER_GIB) {
        None => 0,
        Some(value) => {
            value.parse().map_err(|_| invalid(PARAM_INODES_PER_GIB, format!("{value:?} is not a number")))?
        }
    };
    let delete_grace_seconds = match parameters.get(PARAM_DELETE_GRACE_PERIOD) {
        None => 0,
        Some(value) => crate::parse_duration(value).ok_or_else(|| {
            invalid(PARAM_DELETE_GRACE_PERIOD, format!("{value:?} is not a duration like 0, 30m, 24h or 7d"))
        })?,
    };
    let claim = match (parameters.get(PARAM_CLAIM_NAMESPACE), parameters.get(PARAM_CLAIM_NAME)) {
        (Some(namespace), Some(name)) => Some(api::Claim { namespace: namespace.clone(), name: name.clone() }),
        _ => None,
    };
    let dir_mode = parameters.get(PARAM_DIR_MODE).cloned().unwrap_or_else(|| DEFAULT_DIR_MODE.to_string());
    let spec = api::LocalPathVolumeSpec {
        pool,
        size_bytes,
        mobility,
        node,
        inodes_per_gib,
        dir_mode,
        delete_grace_seconds,
        access_mode,
        storage_class: None,
        claim,
        fs_type: None,
        volume_mode: api::VolumeMode::Filesystem,
        mount_options: Vec::new(),
    };
    if spec.mode().is_none() {
        return Err(invalid(PARAM_DIR_MODE, format!("{:?} is not an octal mode like 0770", spec.dir_mode)));
    }
    Ok(spec)
}

/// The volume as its PersistentVolume is to be. Whatever its mobility, its pods go to a node
/// that carries its label: which nodes do is decided as the volume lives, the PersistentVolume
/// never changes.
pub(super) fn csi_volume(name: &str, volume: &api::LocalPathVolume) -> csi::Volume {
    let segments = HashMap::from([(crate::placement_label(name), crate::PLACEMENT_VALUE.to_string())]);
    csi::Volume {
        volume_id: name.to_string(),
        capacity_bytes: volume.spec.size_bytes as i64,
        volume_context: HashMap::from([(CONTEXT_POOL.to_string(), volume.spec.pool.clone())]),
        accessible_topology: vec![csi::Topology { segments }],
        ..Default::default()
    }
}
