//! local-path-csi: a CSI driver for node-local directory volumes.

// Unsafe code is allowed only in `quota` and `tools`. They make the kernel calls that have no safe
// wrapper: `quota` for quotas, `tools` to grow a filesystem and to discard the blocks of a device.
#![deny(unsafe_code)]

pub mod agent;
pub mod api;
pub mod backend;
pub mod blocks;
pub mod compression;
pub mod config;
pub mod controller;
pub mod events;
#[cfg(feature = "heap-profiling")]
pub mod heap;
pub mod http;
pub mod identity;
pub mod init;
pub mod leader;
pub mod locks;
pub mod metrics;
pub mod mount;
pub mod moving;
pub mod node;
pub mod objects;
pub mod pool;
#[allow(unsafe_code)]
pub mod quota;
pub mod restore;
pub mod server;
pub mod sightings;
pub mod store;
pub mod tls;
#[allow(unsafe_code)]
pub mod tools;
pub mod transfer;
pub mod tree;
pub mod volumes;

/// CSI gRPC bindings generated from `proto/csi.proto`.
#[allow(clippy::all, clippy::pedantic, rustdoc::all)]
pub mod csi {
    tonic::include_proto!("csi.v1");
}

/// API group of `LocalPathVolume` and `LocalPathNode` when `--api-group` is not given.
pub const DEFAULT_API_GROUP: &str = "local-path-csi.domik.fi";

/// The name that the driver reports to the kubelet and writes into every PersistentVolume when
/// `--driver-name` is not given. A cluster must keep the name it was installed with: every
/// PersistentVolume stores the name of its driver, and nothing rewrites it.
pub const DEFAULT_DRIVER_NAME: &str = "local-path.csi.domik.fi";

/// Why the process cannot use the API group and the driver name that it was given.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum NameError {
    #[error("{what} {name:?} is not a DNS name of at most {max} characters")]
    NotDns { what: &'static str, name: String, max: usize },
    #[error("the api group and the driver name are already set")]
    AlreadySet,
}

/// The API group, the driver name and the strings built from them. They are set once, before
/// anything reads them.
struct Names {
    api_group: String,
    driver_name: String,
    topology_node: String,
    topology_storage: String,
    placement_prefix: String,
    finalizer: String,
    restore_label: String,
    restore_approval: String,
    recreate_request: String,
    class_label: String,
    pool_label: String,
    volume_label: String,
    client_label: String,
}

impl Names {
    /// Checks that `api_group` and `driver_name` are DNS names and builds the strings from them.
    /// The driver name is at most 63 characters, because it is the name of the CSIDriver object.
    fn build(api_group: &str, driver_name: &str) -> Result<Self, NameError> {
        check_dns("api group", api_group, 253)?;
        check_dns("driver name", driver_name, 63)?;
        // The prefix of a label key must be a DNS name too.
        let placement = format!("volume.{api_group}");
        check_dns("api group", &placement, 253).map_err(|_| NameError::NotDns {
            what: "api group",
            name: api_group.to_string(),
            max: 253 - "volume.".len(),
        })?;
        Ok(Self {
            api_group: api_group.to_string(),
            driver_name: driver_name.to_string(),
            topology_node: format!("{driver_name}/node"),
            topology_storage: format!("{driver_name}/storage"),
            placement_prefix: format!("{placement}/"),
            finalizer: format!("{api_group}/data"),
            restore_label: format!("{api_group}/restore-pv"),
            restore_approval: format!("{api_group}/restore-approved"),
            recreate_request: format!("{api_group}/recreate-pv"),
            class_label: format!("{api_group}/storage-class"),
            pool_label: format!("{api_group}/pool"),
            volume_label: format!("{api_group}/volume"),
            client_label: format!("{api_group}/client"),
        })
    }
}

static NAMES: std::sync::OnceLock<Names> = std::sync::OnceLock::new();

fn names() -> &'static Names {
    NAMES.get_or_init(|| {
        Names::build(DEFAULT_API_GROUP, DEFAULT_DRIVER_NAME).expect("the compiled defaults are valid DNS names")
    })
}

/// Stores the API group and the driver name for this process. Fails with `AlreadySet` on a second
/// call, and on a call made after something has already read the defaults.
pub fn configure(api_group: &str, driver_name: &str) -> Result<(), NameError> {
    let names = Names::build(api_group, driver_name)?;
    NAMES.set(names).map_err(|_| NameError::AlreadySet)
}

fn check_dns(what: &'static str, name: &str, max: usize) -> Result<(), NameError> {
    let labels_ok = !name.is_empty()
        && name.split('.').all(|label| {
            let bytes = label.as_bytes();
            !bytes.is_empty()
                && bytes.len() <= 63
                && bytes.iter().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
                && bytes[0].is_ascii_alphanumeric()
                && bytes[bytes.len() - 1].is_ascii_alphanumeric()
        });
    if name.len() <= max && labels_ok { Ok(()) } else { Err(NameError::NotDns { what, name: name.to_string(), max }) }
}

/// The API group that the process uses.
pub fn api_group() -> &'static str {
    &names().api_group
}

/// The name that the driver reports and writes into every PersistentVolume.
pub fn driver_name() -> &'static str {
    &names().driver_name
}

/// The topology key whose value is the node name. It pins a `Pinned` volume to its node.
pub fn topology_node() -> &'static str {
    &names().topology_node
}

/// The topology key that every node with an agent has. A `Floating` volume is reachable from all
/// these nodes.
pub fn topology_storage() -> &'static str {
    &names().topology_storage
}

/// The prefix of the keys of the node labels of volumes. Only the driver writes labels with this
/// prefix.
pub fn placement_prefix() -> &'static str {
    &names().placement_prefix
}

/// The value of the node label of a volume.
pub const PLACEMENT_VALUE: &str = "true";

/// Returns the key of the node label of the volume `name`. A node has this label while a pod of the
/// volume may be scheduled there. The PersistentVolume of the volume requires this label on its
/// node and never names a node itself. To change where the volume may be used, the controller moves
/// the label.
pub fn placement_label(name: &str) -> String {
    format!("{}{name}", placement_prefix())
}

/// Returns whether `name` can be the name part of a label key, and so the name of a volume: at most
/// 63 characters, only letters, digits, `-`, `_` and `.`, and a letter or a digit at both ends.
pub fn placement_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    let inner = |b: &u8| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.');
    !bytes.is_empty()
        && bytes.len() <= 63
        && bytes.iter().all(inner)
        && bytes[0].is_ascii_alphanumeric()
        && bytes[bytes.len() - 1].is_ascii_alphanumeric()
}

/// The finalizer of a `LocalPathVolume`. The agent removes it after it has deleted the data from
/// the node.
pub fn finalizer() -> &'static str {
    &names().finalizer
}

/// The label of a `LocalPathVolume` that an agent recreated from a directory whose object was lost.
/// No pod gets such a volume. The controller removes the label after an administrator has approved
/// the volume.
pub fn restore_label() -> &'static str {
    &names().restore_label
}

/// A label of an operation. Its value is the volume that the operation is about.
pub fn volume_label() -> &'static str {
    &names().volume_label
}

/// A label of an operation. Its value is the uid of the object that the operation is done for.
pub fn client_label() -> &'static str {
    &names().client_label
}

/// The annotation with which an administrator approves a volume that has [`restore_label`]. The
/// value `true` confirms that the directory is the volume it claims to be. After that pods can get
/// the volume again. If the volume has lost its PersistentVolume, the controller creates it again
/// and reserves it for the claim that the directory names. An agent is not allowed to write this
/// annotation.
pub fn restore_approval() -> &'static str {
    &names().restore_approval
}

/// The annotation that, with the value `true`, asks the controller to create the PersistentVolume
/// of a volume that has none. It is for a volume whose StorageClass has changed: its claim and its
/// PersistentVolume are deleted and then created again around the same data. An agent is not
/// allowed to write this annotation.
pub fn recreate_request() -> &'static str {
    &names().recreate_request
}

/// A label on the claim and on the PersistentVolume of a volume that has another StorageClass than
/// the one these objects name. Its value is the StorageClass that the volume has.
pub fn class_label() -> &'static str {
    &names().class_label
}

/// The label that goes together with [`class_label`]. Its value is the pool of the volume.
pub fn pool_label() -> &'static str {
    &names().pool_label
}

/// Runs `work` on a blocking thread, not on the threads that serve requests and drive the tasks,
/// and returns its result. Everything that touches a disk must go through this function. A disk
/// that hangs, or a slow unmount, would otherwise block the thread it is called on. With enough
/// blocked threads the gRPC server and everything else in the process would stop.
pub async fn blocking<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    match tokio::task::spawn_blocking(work).await {
        Ok(result) => result,
        // Nothing cancels the task, so it ends without a result only when `work` panicked.
        Err(failed) => std::panic::resume_unwind(failed.into_panic()),
    }
}

/// Seconds since the Unix epoch.
pub fn unix_now() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
}

/// Parses `0`, `90s`, `30m`, `24h` or `7d` into seconds.
pub fn parse_duration(text: &str) -> Option<u64> {
    if text == "0" {
        return Some(0);
    }
    let unit = match text.chars().last()? {
        's' => 1,
        'm' => 60,
        'h' => 3600,
        'd' => 86400,
        _ => return None,
    };
    let number = &text[..text.len() - 1];
    if number.is_empty() || !number.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    number.parse::<u64>().ok()?.checked_mul(unit)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn work_on_a_disk_is_done_off_the_thread_that_serves() {
        // The runtime of a test has one thread. Work that ran on it would block everything else.
        let serving = std::thread::current().id();
        let working = blocking(|| std::thread::current().id()).await;
        assert_ne!(working, serving);
    }

    #[test]
    fn approval_of_a_restore_is_named_after_the_group() {
        let names = Names::build("example.com", "path.csi.example.com").unwrap();
        assert_eq!(names.restore_approval, "example.com/restore-approved");
    }

    #[test]
    fn names_follow_the_group_and_the_driver() {
        let names = Names::build("example.com", "path.csi.example.com").unwrap();
        assert_eq!(names.finalizer, "example.com/data");
        assert_eq!(names.restore_label, "example.com/restore-pv");
        assert_eq!(names.topology_node, "path.csi.example.com/node");
        assert_eq!(names.topology_storage, "path.csi.example.com/storage");
        assert!(Names::build("", DEFAULT_DRIVER_NAME).is_err());
        assert!(Names::build("Example.com", DEFAULT_DRIVER_NAME).is_err());
        assert!(Names::build(DEFAULT_API_GROUP, &"a".repeat(64)).is_err());
        assert!(Names::build(DEFAULT_API_GROUP, "path.csi.example.com").is_ok());
    }
}
