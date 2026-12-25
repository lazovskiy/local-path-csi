//! Custom resources of the driver. The controller and the agents communicate only through these
//! resources.

use std::borrow::Cow;

use k8s_openapi::apiextensions_apiserver::pkg::apis::apiextensions::v1::CustomResourceDefinition;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{Condition, ObjectMeta, Time};
use k8s_openapi::jiff::Timestamp;
use kube::{CustomResourceExt, Resource};
use schemars::JsonSchema;
use serde::ser::SerializeStruct;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

pub use compiled::{LocalCSIAgentOperationSpec, LocalPathNodeSpec, LocalPathVolumeSpec, LocalVolumeMigrationSpec};

/// Access mode of the PersistentVolumeClaim that the volume was created for.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq, JsonSchema)]
pub enum AccessMode {
    #[default]
    ReadWriteOnce,
    ReadWriteOncePod,
}

/// Whether a volume stays on its node or moves to the node of its pod.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq, JsonSchema)]
pub enum Mobility {
    /// The PersistentVolume is bound to one node. A pod that uses the volume can run only on that
    /// node, and waits until the node is available.
    #[default]
    Pinned,
    /// Every storage node can use the PersistentVolume. When the pod starts on another node, the
    /// driver moves the data to that node.
    Floating,
}

/// The resource types that `kube` uses to generate the CustomResourceDefinitions.
///
/// `kube` generates a definition only from a type whose API group is fixed in the `#[kube]`
/// attribute. The API group of the driver is chosen when the process starts, so the driver cannot
/// use these types to read and write objects. These types stay in this module and only produce
/// the definitions. The driver works with the types that the `resource!` macro declares below.
mod compiled {
    use kube::CustomResource;
    use schemars::JsonSchema;
    use serde::{Deserialize, Serialize};

    use super::{
        AccessMode, Claim, ClientRef, CopySpec, LocalCSIAgentOperationStatus, LocalPathNodeStatus,
        LocalPathVolumeStatus, LocalVolumeMigrationStatus, Mobility, OperationType, SyncSpec, VolumeMode,
    };

    /// A volume: a directory in a pool on one node. The object has the name of its
    /// PersistentVolume.
    #[derive(CustomResource, Serialize, Deserialize, Clone, Debug, PartialEq, Eq, JsonSchema)]
    #[kube(group = "local-path-csi.domik.fi", version = "v1alpha1", kind = "LocalPathVolume")]
    #[kube(status = "LocalPathVolumeStatus", shortname = "lpv")]
    #[kube(doc = "A volume of the driver in a pool on one node. It has the name of its PersistentVolume.")]
    #[kube(printcolumn = r#"{"name":"Pool","type":"string","jsonPath":".spec.pool"}"#)]
    #[kube(printcolumn = r#"{"name":"Node","type":"string","jsonPath":".status.node"}"#)]
    #[kube(printcolumn = r#"{"name":"Size","type":"integer","jsonPath":".spec.sizeBytes"}"#)]
    #[kube(printcolumn = r#"{"name":"Used","type":"integer","jsonPath":".status.usedBytes"}"#)]
    #[kube(printcolumn = r#"{"name":"Mobility","type":"string","jsonPath":".spec.mobility"}"#)]
    #[kube(printcolumn = r#"{"name":"Phase","type":"string","jsonPath":".status.phase"}"#)]
    #[kube(printcolumn = r#"{"name":"Attached","type":"string","jsonPath":".status.attachedNode","priority":1}"#)]
    #[serde(rename_all = "camelCase")]
    pub struct LocalPathVolumeSpec {
        /// Name of the pool that holds the volume, for example `default`.
        pub pool: String,
        /// Size of the volume in bytes. In a pool with quota it is the quota limit of the volume.
        /// In a pool without quota it is the space that the driver reserves for the volume.
        pub size_bytes: u64,
        /// `Pinned`: the volume stays on its node. `Floating`: the volume moves to the node of its
        /// pod. Default: `Pinned`.
        #[serde(default)]
        pub mobility: Mobility,
        /// Node that the volume must be on. While the volume moves to this node, `status.node`
        /// still names the node that holds the data.
        pub node: String,
        /// Maximum number of files and directories per GiB of the volume size. `0` means no limit.
        /// Default: `0`.
        #[serde(default, rename = "inodesPerGiB")]
        pub inodes_per_gib: u64,
        /// Permissions of the root directory of the volume, as an octal string, for example `0770`.
        pub dir_mode: String,
        /// How many seconds the driver keeps a deleted volume in the trash of its pool before it
        /// removes the data. Default: `0`.
        #[serde(default)]
        pub delete_grace_seconds: u64,
        /// Access mode of the PersistentVolumeClaim: `ReadWriteOnce` or `ReadWriteOncePod`.
        /// Default: `ReadWriteOnce`.
        #[serde(default)]
        pub access_mode: AccessMode,
        /// Name of the StorageClass of the PersistentVolumeClaim.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub storage_class: Option<String>,
        /// The PersistentVolumeClaim that the volume was created for.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub claim: Option<Claim>,
        /// Filesystem of the volume, for example `ext4`. Set only in a pool that creates a separate
        /// filesystem for every volume.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub fs_type: Option<String>,
        /// What a pod gets: a mounted filesystem (`Filesystem`) or a raw block device (`Block`).
        /// Default: `Filesystem`.
        #[serde(default, skip_serializing_if = "VolumeMode::is_filesystem")]
        pub volume_mode: VolumeMode,
        /// Mount options of the PersistentVolume, for example `["noatime"]`. Used only in a pool
        /// that mounts a separate filesystem for every volume.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        pub mount_options: Vec<String>,
    }

    /// The storage of one node. The agent of the node reports it in the status. The object has the
    /// name of the node.
    #[derive(CustomResource, Serialize, Deserialize, Clone, Debug, Default, PartialEq, JsonSchema)]
    #[kube(group = "local-path-csi.domik.fi", version = "v1alpha1", kind = "LocalPathNode")]
    #[kube(status = "LocalPathNodeStatus", shortname = "lpn")]
    #[kube(doc = "The storage of one node, as its agent reports it. It has the name of the node.")]
    #[kube(printcolumn = r#"{"name":"Pools","type":"string","jsonPath":".status.pools[*].name"}"#)]
    #[kube(printcolumn = r#"{"name":"State","type":"string","jsonPath":".status.pools[*].state"}"#)]
    #[kube(printcolumn = r#"{"name":"Allocatable","type":"string","jsonPath":".status.pools[*].allocatableBytes"}"#)]
    #[kube(printcolumn = r#"{"name":"Reported","type":"date","jsonPath":".status.reportedAt"}"#)]
    pub struct LocalPathNodeSpec {}

    /// One task for the agent of one node. The controller creates the object. The agent does the
    /// task once and reports the result in the status. The spec cannot be changed.
    #[derive(CustomResource, Serialize, Deserialize, Clone, Debug, PartialEq, JsonSchema)]
    #[kube(group = "local-path-csi.domik.fi", version = "v1alpha1", kind = "LocalCSIAgentOperation")]
    #[kube(status = "LocalCSIAgentOperationStatus", shortname = "agentop")]
    #[kube(doc = "One task for the agent of one node. The controller creates it.")]
    #[kube(printcolumn = r#"{"name":"Type","type":"string","jsonPath":".spec.type"}"#)]
    #[kube(printcolumn = r#"{"name":"Volume","type":"string","jsonPath":".spec.volume"}"#)]
    #[kube(printcolumn = r#"{"name":"Node","type":"string","jsonPath":".spec.node"}"#)]
    #[kube(printcolumn = r#"{"name":"State","type":"string","jsonPath":".status.state"}"#)]
    #[kube(printcolumn = r#"{"name":"Age","type":"date","jsonPath":".metadata.creationTimestamp"}"#)]
    #[serde(rename_all = "camelCase")]
    pub struct LocalCSIAgentOperationSpec {
        /// What the agent does: `Sync`, `Copy` or `Cancel`.
        #[serde(rename = "type")]
        pub kind: OperationType,
        /// Node whose agent does the task.
        pub node: String,
        /// The object that the task is done for: a `LocalVolumeMigration`, or the `LocalPathVolume`
        /// itself when the volume moves to the node of its pod.
        pub client_ref: ClientRef,
        /// Name of the `LocalPathVolume` that the task works on.
        pub volume: String,
        /// `metadata.generation` of the volume at the moment the task was created. If the spec of
        /// the volume has changed since then, the task no longer applies to the volume.
        pub volume_generation: i64,
        /// Parameters of the copy. Set when `type` is `Sync`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub sync: Option<SyncSpec>,
        /// Parameters of the copy. Set when `type` is `Copy`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub copy: Option<CopySpec>,
        /// How many parts of the volume are copied at the same time, from 1 to 64. Set only when
        /// the creator of the task asked for a value. Default: the value that the agent is
        /// configured with.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[schemars(range(min = 1, max = 64))]
        pub parallelism: Option<u32>,
    }

    /// A request to move volumes, together with the pods that use them, to another node, or to
    /// change the StorageClass of volumes and leave them on their node. The spec cannot be changed.
    /// If the object is deleted before the volumes are handed over, the migration is cancelled.
    #[derive(CustomResource, Serialize, Deserialize, Clone, Debug, PartialEq, JsonSchema)]
    #[kube(group = "local-path-csi.domik.fi", version = "v1alpha1", kind = "LocalVolumeMigration")]
    #[kube(namespaced, status = "LocalVolumeMigrationStatus", shortname = "lvmig")]
    #[kube(
        doc = "A request to move volumes, and the pods that use them, to another node, or to give the volumes another StorageClass on the node where they are."
    )]
    #[kube(printcolumn = r#"{"name":"Target","type":"string","jsonPath":".spec['targetNode','targetStorageClass']"}"#)]
    #[kube(printcolumn = r#"{"name":"Phase","type":"string","jsonPath":".status.phase"}"#)]
    #[kube(printcolumn = r#"{"name":"Downtime","type":"integer","jsonPath":".status.downtimeSeconds"}"#)]
    #[kube(printcolumn = r#"{"name":"Message","type":"string","jsonPath":".status.message","priority":1}"#)]
    #[kube(printcolumn = r#"{"name":"Age","type":"date","jsonPath":".metadata.creationTimestamp"}"#)]
    #[serde(rename_all = "camelCase")]
    pub struct LocalVolumeMigrationSpec {
        /// Names of the PersistentVolumeClaims to migrate, in the namespace of the migration, for
        /// example `["data-db-0"]`. For a move to another node, list every claim of this driver
        /// that the pods of these claims use: all volumes of a pod move together. Set `claims` or
        /// `podSelector`, not both.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        pub claims: Vec<String>,
        /// Selects pods in the namespace of the migration, for example `matchLabels: {app: db}`.
        /// All claims of this driver that these pods use are migrated. The selected pods must run
        /// on one node. Set `claims` or `podSelector`, not both.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[schemars(schema_with = "super::label_selector_schema")]
        pub pod_selector: Option<k8s_openapi::apimachinery::pkg::apis::meta::v1::LabelSelector>,
        /// The node to move the volumes to. Set `targetNode` or `targetStorageClass`, not both.
        #[serde(default, skip_serializing_if = "String::is_empty")]
        pub target_node: String,
        /// The StorageClass of this driver that the volumes get. The volumes stay on their node.
        /// Set `targetNode` or `targetStorageClass`, not both.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub target_storage_class: Option<String>,
        /// How long the pods may take to stop using the volumes after they are evicted, for example
        /// `30s`, `30m`, `1h`. If the pods still use the volumes after this time, the migration is
        /// cancelled. Default: `30m`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub cutover_timeout: Option<String>,
        /// How many parts of one volume are copied at the same time, from 1 to 64. Default: the
        /// value that the agents are configured with (`transfer.parallelism`).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[schemars(range(min = 1, max = 64))]
        pub parallelism: Option<u32>,
    }
}

/// Declares a resource type that the driver uses to read and write objects. The type has the same
/// name, kind and version as the type in `compiled`, but its API group is the group of this
/// process.
macro_rules! resource {
    ($(#[$attribute:meta])* $name:ident, $spec:ident, $status:ident) => {
        $(#[$attribute])*
        #[derive(Deserialize, Clone, Debug, PartialEq)]
        pub struct $name {
            pub metadata: ObjectMeta,
            pub spec: $spec,
            #[serde(default)]
            pub status: Option<$status>,
        }

        impl $name {
            /// Creates an object with the given name and spec, and without a status.
            pub fn new(name: &str, spec: $spec) -> Self {
                let metadata = ObjectMeta { name: Some(name.to_string()), ..ObjectMeta::default() };
                Self { metadata, spec, status: None }
            }
        }

        impl Resource for $name {
            type DynamicType = ();
            type Scope = <compiled::$name as Resource>::Scope;

            fn group(_: &()) -> Cow<'_, str> {
                Cow::Borrowed(crate::api_group())
            }

            fn kind(_: &()) -> Cow<'_, str> {
                <compiled::$name as Resource>::kind(&())
            }

            fn version(_: &()) -> Cow<'_, str> {
                <compiled::$name as Resource>::version(&())
            }

            fn plural(_: &()) -> Cow<'_, str> {
                <compiled::$name as Resource>::plural(&())
            }

            fn meta(&self) -> &ObjectMeta {
                &self.metadata
            }

            fn meta_mut(&mut self) -> &mut ObjectMeta {
                &mut self.metadata
            }
        }

        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                let mut obj = serializer.serialize_struct(stringify!($name), 4 + usize::from(self.status.is_some()))?;
                obj.serialize_field("apiVersion", &Self::api_version(&()))?;
                obj.serialize_field("kind", &Self::kind(&()))?;
                obj.serialize_field("metadata", &self.metadata)?;
                obj.serialize_field("spec", &self.spec)?;
                if let Some(status) = &self.status {
                    obj.serialize_field("status", status)?;
                }
                obj.end()
            }
        }
    };
}

resource!(
    /// A volume: a directory in a pool on one node. The object has the name of its
    /// PersistentVolume.
    LocalPathVolume,
    LocalPathVolumeSpec,
    LocalPathVolumeStatus
);

resource!(
    /// The storage of one node, reported by the agent of the node. The object has the name of the
    /// node.
    #[derive(Default)]
    LocalPathNode,
    LocalPathNodeSpec,
    LocalPathNodeStatus
);

resource!(
    /// One task for the agent of one node. The controller creates the object.
    LocalCSIAgentOperation,
    LocalCSIAgentOperationSpec,
    LocalCSIAgentOperationStatus
);

resource!(
    /// A request to move volumes and the pods that use them to another node, or to change the
    /// StorageClass of volumes.
    LocalVolumeMigration,
    LocalVolumeMigrationSpec,
    LocalVolumeMigrationStatus
);

/// The current step of a migration. The controller writes a phase before it starts the work of
/// that phase.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, JsonSchema)]
pub enum MigrationPhase {
    /// The target node copies the volumes while the pods are still running.
    Precopying,
    /// The old node stops mounting the volumes, and the controller evicts the pods. Then the last
    /// pass of the copy runs.
    CuttingOver,
    /// The volumes are handed over to the target. The controller makes sure that the pods start
    /// there. The migration can no longer be cancelled.
    Finishing,
    /// The migration is done.
    Succeeded,
    /// The migration is being cancelled. The volumes stay on their nodes.
    RollingBack,
    /// The migration was refused or cancelled.
    Failed,
    /// A phase that a newer version of the controller writes.
    #[serde(other)]
    Unknown,
}

impl MigrationPhase {
    /// Returns true when the migration has ended: its phase is `Succeeded` or `Failed`.
    pub fn finished(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed)
    }
}

/// One volume of a migration, as it was when the controller accepted the migration.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct MigratedVolume {
    /// Name of the PersistentVolumeClaim.
    pub claim: String,
    /// Name of the `LocalPathVolume`.
    pub volume: String,
    /// UID of the `LocalPathVolume`.
    #[serde(rename = "volumeUID")]
    pub volume_uid: String,
    /// The node that held the data when the migration was accepted.
    pub source_node: String,
}

/// The state of a migration, reported by the controller.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct LocalVolumeMigrationStatus {
    /// The current step of the migration. Empty while the controller checks the request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase: Option<MigrationPhase>,
    /// The volumes of the migration. The controller fixes this list when it accepts the migration.
    /// A volume that is already on the target is not in the list.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub volumes: Vec<MigratedVolume>,
    /// What the migration is waiting for, or why it failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// When the controller started to process the migration, RFC 3339.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "readable_time")]
    #[schemars(schema_with = "time_schema")]
    pub started_at: Option<Time>,
    /// When the cutover started, RFC 3339: the old node stopped mounting the volumes, and the
    /// controller began to evict the pods.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "readable_time")]
    #[schemars(schema_with = "time_schema")]
    pub cutover_started_at: Option<Time>,
    /// When the migration ended as `Succeeded` or `Failed`, RFC 3339.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "readable_time")]
    #[schemars(schema_with = "time_schema")]
    pub completed_at: Option<Time>,
    /// Seconds between the start of the cutover and the hand over of the volumes. During this
    /// time no node could mount the volumes. The pods need some more time to start again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub downtime_seconds: Option<u64>,
    /// How many times the controller evicted pods of these volumes after the hand over, because
    /// the pods started on a node other than the target.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub evictions: u32,
}

fn is_zero(n: &u32) -> bool {
    *n == 0
}

/// Returns the OpenAPI schema of `metav1.LabelSelector`.
fn label_selector_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
    schemars::json_schema!({
        "type": "object",
        "properties": {
            "matchLabels": {"type": "object", "additionalProperties": {"type": "string"}},
            "matchExpressions": {
                "type": "array",
                "items": {
                    "type": "object",
                    "properties": {
                        "key": {"type": "string"},
                        "operator": {"type": "string"},
                        "values": {"type": "array", "items": {"type": "string"}},
                    },
                    "required": ["key", "operator"],
                },
            },
        },
    })
}

/// What an operation does.
///
/// The operations that are done for one client, on one volume, on one node form a chain. See
/// [`LocalCSIAgentOperation::chain_open`].
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, JsonSchema)]
pub enum OperationType {
    /// The final copy. The agent copies the volume from the node that holds the data, while
    /// nothing on that node has the volume mounted. Then the agent marks the copy as complete, and
    /// the controller can hand the volume over. If an earlier `Copy` left a copy on the node, the
    /// `Sync` starts from that copy.
    Sync,
    /// The first copy, made while pods still write to the volume. The agent copies the volume
    /// from the node that holds the data, in two passes. The agent does not mark this copy as
    /// complete. It keeps the copy for `copy.retainForSeconds`, so that a `Sync` can start from
    /// it. The `Sync` then copies what the pods have changed in the meantime.
    Copy,
    /// Stops the work of its chain on the node and removes the copy that the chain made.
    Cancel,
    /// A type that a newer version of the controller writes. This agent ignores such an
    /// operation.
    #[serde(other)]
    Unknown,
}

/// The object that an operation is done for, as it was when the operation was created.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ClientRef {
    pub api_version: String,
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    pub name: String,
    pub uid: String,
}

/// The source of the copy that a `Sync` makes.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SyncSpec {
    /// Node that holds the data.
    pub source_node: String,
    /// Name of the pool of the volume. The pool has this name on both nodes.
    pub pool: String,
    /// How the agent decides that a file differs from the file on the source node: `QuickCheck`
    /// or `Checksum`. Default: `QuickCheck`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verify: Option<Verify>,
}

/// How the agent decides that a file of the copy differs from the file on the source node.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq, JsonSchema)]
pub enum Verify {
    /// The agent compares the size and the modification time of the files. This is enough when
    /// nobody writes to the volume during the copy.
    #[default]
    QuickCheck,
    /// The agent compares the contents of every file. A file that is written through a memory
    /// mapping (`mmap`) can change without a new modification time, so a copy that was made while
    /// a pod was writing can miss such a change. For this reason the final copy after such a copy
    /// reads the whole volume on both nodes.
    Checksum,
    /// A value that a newer version of the controller writes. This agent then compares the
    /// contents of every file, as with `Checksum`.
    #[serde(other)]
    Unknown,
}

/// The source of the copy that a `Copy` makes while the volume is in use, and how long the agent
/// keeps that copy.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct CopySpec {
    /// Node that holds the data.
    pub source_node: String,
    /// Name of the pool of the volume. The pool has this name on both nodes.
    pub pool: String,
    /// How many seconds the agent keeps the copy after it is complete, while the copy waits for
    /// the `Sync` of its chain. The space for the volume stays reserved on the node until the
    /// chain is closed.
    pub retain_for_seconds: u64,
    /// The spec that the volume will have after the change. Set only when the volume changes its
    /// StorageClass and the copy is made on the node that already holds the data. The agent
    /// creates the copy according to this spec, in the pool that this spec names.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<LocalPathVolumeSpec>,
}

/// The result of an operation, reported by the agent that does it.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct LocalCSIAgentOperationStatus {
    /// State of the operation: `Queued`, `Copying`, `Copied`, `Failed` or `Completed`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<TransferState>,
    /// Bytes that the copy takes on disk so far. Reported only when the pool counts the usage of
    /// the copy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub received_bytes: Option<u64>,
    /// When the agent started to work on the operation, RFC 3339.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "readable_time")]
    #[schemars(schema_with = "time_schema")]
    pub started_at: Option<Time>,
    /// When the copy became complete, RFC 3339.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "readable_time")]
    #[schemars(schema_with = "time_schema")]
    pub completed_at: Option<Time>,
    /// Why the agent is not copying now, or why the last attempt failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// A one-word code for the failure of the last attempt, for example `NoRoom` or `NoFiles`.
    /// Set only for the failures that the controller reacts to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Set only for a volume that is copied block by block. The UUID of the snapshot on the source
    /// node that the copy is identical to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    /// Set only for a volume that is copied block by block. When the agent compared the whole
    /// copy with that snapshot, RFC 3339.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "readable_time")]
    #[schemars(schema_with = "time_schema")]
    pub verified_at: Option<Time>,
}

/// The `status.reason` of an operation whose copy does not fit in its destination: the data is
/// larger than the size of the volume that the copy will become.
pub const REASON_NO_ROOM: &str = "NoRoom";
/// The `status.reason` of an operation whose copy does not fit in its destination because of the
/// number of files: the filesystem of the copy cannot hold more files.
pub const REASON_NO_FILES: &str = "NoFiles";

/// A capability that an agent declares in `status.capabilities` of its `LocalPathNode`: the agent
/// does `LocalCSIAgentOperation`s.
pub const CAPABILITY_OPERATIONS: &str = "operations";

/// A capability of an agent: the agent plans a pass over a volume and serves the volume in parts,
/// over several connections.
pub const CAPABILITY_PARTS: &str = "parts";
/// A capability of an agent: the agent handles a volume whose spec has changed. It applies a
/// `dirMode` that differs from the one the volume was created with, and it mounts the filesystem
/// with the mount options of the `LocalPathVolume`.
pub const CAPABILITY_CLASSES: &str = "classes";

impl LocalCSIAgentOperation {
    /// Returns true when the last attempt of the copy failed because the data does not fit in the
    /// destination: it has too many bytes or too many files.
    pub fn lacks_room(&self) -> bool {
        self.failed_for(REASON_NO_ROOM) || self.out_of_files()
    }

    /// Returns true when the last attempt of the copy failed because the copy cannot hold more
    /// files.
    pub fn out_of_files(&self) -> bool {
        self.failed_for(REASON_NO_FILES)
    }

    fn failed_for(&self, reason: &str) -> bool {
        let status = self.status.as_ref();
        status.is_some_and(|status| {
            status.state == Some(TransferState::Failed) && status.reason.as_deref() == Some(reason)
        })
    }

    /// Returns the name of the `Sync` operation for `volume` at `generation`. Everyone who
    /// creates this operation uses the same name, so one generation of a volume has one `Sync`:
    /// a second attempt to create it finds that it already exists.
    pub fn sync_name(volume: &str, generation: i64) -> String {
        format!("{volume}-sync-{generation}")
    }

    /// Returns true when this operation is the `Sync` that copies `volume` to its current
    /// destination. The operation must name this volume, its current generation, its destination
    /// node and the node that holds its data. This means that the volume has not changed since
    /// the `Sync` was created.
    pub fn syncs(&self, volume: &LocalPathVolume) -> bool {
        let spec = &self.spec;
        let source = spec.sync.as_ref().map(|sync| sync.source_node.as_str());
        spec.kind == OperationType::Sync
            && Some(spec.volume.as_str()) == volume.metadata.name.as_deref()
            && Some(spec.volume_generation) == volume.metadata.generation
            && Some(spec.node.as_str()) == volume.destination()
            && source == Some(volume.data_node())
    }

    /// Returns true when the operation is done for a migration of `volume`: its client is not the
    /// volume itself. The volume is its own client only when it moves to the node of its pod.
    pub fn for_migration(&self, volume: &LocalPathVolume) -> bool {
        let client = &self.spec.client_ref;
        client.kind != LocalPathVolume::kind(&()) || Some(client.name.as_str()) != volume.metadata.name.as_deref()
    }

    /// Returns true when the client of the operation is a `LocalVolumeMigration`.
    pub fn of_a_migration(&self) -> bool {
        self.spec.client_ref.kind == LocalVolumeMigration::kind(&())
    }

    /// Returns the state that the agent last reported for this operation, or `None` when the
    /// agent has not reported a state yet.
    pub fn state(&self) -> Option<TransferState> {
        self.status.as_ref()?.state
    }

    /// Returns the node that a `Copy` or a `Sync` copies the data from. Returns `None` for other
    /// types of operations.
    pub fn source_node(&self) -> Option<&str> {
        match self.spec.kind {
            OperationType::Copy => self.spec.copy.as_ref().map(|copy| copy.source_node.as_str()),
            OperationType::Sync => self.spec.sync.as_ref().map(|sync| sync.source_node.as_str()),
            OperationType::Cancel | OperationType::Unknown => None,
        }
    }

    /// Returns the spec that the volume will have after the change. It is `Some` only for a
    /// `Copy` that is made for a volume that changes its StorageClass.
    pub fn description(&self) -> Option<&LocalPathVolumeSpec> {
        self.spec.copy.as_ref().filter(|_| self.spec.kind == OperationType::Copy)?.description.as_ref()
    }

    /// Returns true when the operation copies the volume on the node that already holds the
    /// data. This happens when the volume changes its StorageClass: the data stays on its node.
    pub fn in_place(&self) -> bool {
        self.source_node() == Some(self.spec.node.as_str())
    }

    /// Returns true when this is a `Copy` of `volume` in its current state: the volume has not
    /// changed and has not moved since the `Copy` was created, and it is not being deleted. A
    /// `Copy` onto the node that holds the data counts only when it carries a `description`, that
    /// is, when the volume changes its StorageClass.
    pub fn copies(&self, volume: &LocalPathVolume) -> bool {
        let spec = &self.spec;
        spec.kind == OperationType::Copy
            && Some(spec.volume.as_str()) == volume.metadata.name.as_deref()
            && Some(spec.volume_generation) == volume.metadata.generation
            && self.source_node() == Some(volume.data_node())
            && (spec.node != volume.data_node() || self.description().is_some())
            && volume.metadata.deletion_timestamp.is_none()
    }

    /// Returns true when `other` belongs to the same chain: it has the same client, the same
    /// volume and the same node.
    pub fn same_chain(&self, other: &LocalCSIAgentOperation) -> bool {
        self.spec.client_ref.uid == other.spec.client_ref.uid
            && self.spec.volume == other.spec.volume
            && self.spec.node == other.spec.node
    }

    /// Returns true when the chain of this operation was told to stop: `all` contains a `Cancel`
    /// of the same chain.
    pub fn cancelled<'a>(&self, all: impl IntoIterator<Item = &'a LocalCSIAgentOperation>) -> bool {
        all.into_iter().any(|other| other.spec.kind == OperationType::Cancel && self.same_chain(other))
    }

    /// Returns true when the chain of this operation is open.
    ///
    /// Two things close a chain: a `Sync` in state `Copied`, or a `Cancel` in state `Completed`.
    /// After such a `Sync` the space of the volume on that node is counted through the volume
    /// itself (its `spec.node` or `status.node`), not through the chain. While the chain is open,
    /// the volume is on its way to the node, and space for it stays reserved there, whether the
    /// copy still exists or not.
    pub fn chain_open<'a>(&self, all: impl IntoIterator<Item = &'a LocalCSIAgentOperation>) -> bool {
        let closes = |other: &LocalCSIAgentOperation| match other.spec.kind {
            OperationType::Sync => other.state() == Some(TransferState::Copied),
            OperationType::Cancel => other.state() == Some(TransferState::Completed),
            OperationType::Copy | OperationType::Unknown => false,
        };
        !all.into_iter().any(|other| self.same_chain(other) && closes(other))
    }

    /// Returns true when this operation reserves space for `volume` on its node: it is a `Copy`
    /// of the volume, and its chain is open.
    pub fn reserves<'a>(&self, volume: &str, all: impl IntoIterator<Item = &'a LocalCSIAgentOperation>) -> bool {
        self.spec.kind == OperationType::Copy && self.spec.volume == volume && self.chain_open(all)
    }

    /// Returns true when the agent still keeps the copy of this `Copy` at `unix_now`: the copy is
    /// not complete yet, or it became complete less than `retainForSeconds` ago. Returns false
    /// for an operation that is not a `Copy`.
    pub fn retained(&self, unix_now: u64) -> bool {
        let Some(copy) = self.spec.copy.as_ref().filter(|_| self.spec.kind == OperationType::Copy) else {
            return false;
        };
        let completed = self.status.as_ref().and_then(|s| s.completed_at.as_ref());
        let completed = completed.and_then(|t| u64::try_from(t.0.as_second()).ok());
        match (self.state(), completed) {
            (Some(TransferState::Copied), Some(at)) => unix_now < at.saturating_add(copy.retain_for_seconds),
            (Some(TransferState::Copied), None) => false,
            _ => true,
        }
    }
}

/// The passport: the description of a volume that is stored on disk next to its data. It holds
/// enough to restore the volume when its `LocalPathVolume` and PersistentVolume are deleted.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Passport {
    pub name: String,
    pub spec: LocalPathVolumeSpec,
    /// How many times the volume had moved to another node when this passport was written. If
    /// two copies of one volume exist, the copy with the larger number is the newer one.
    #[serde(default)]
    pub moves: u64,
}

impl Passport {
    pub fn of(volume: &LocalPathVolume) -> Option<Self> {
        Some(Self { name: volume.metadata.name.clone()?, spec: volume.spec.clone(), moves: volume.moves() })
    }

    pub fn to_json(&self) -> String {
        let mut text = serde_json::to_string_pretty(self).expect("passport serializes");
        text.push('\n');
        text
    }

    pub fn parse(json: &str) -> Option<Self> {
        serde_json::from_str(json).ok()
    }
}

/// The part of the spec of a volume that says where and how its data is stored. These are the
/// fields that a StorageClass defines.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Described {
    pub pool: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_class: Option<String>,
    #[serde(default)]
    pub mobility: Mobility,
    pub dir_mode: String,
    #[serde(default, rename = "inodesPerGiB")]
    pub inodes_per_gib: u64,
    #[serde(default)]
    pub delete_grace_seconds: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fs_type: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mount_options: Vec<String>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Claim {
    pub namespace: String,
    pub name: String,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, JsonSchema)]
pub enum Phase {
    /// The agent has not created the directory of the volume yet.
    Pending,
    /// The directory exists and has the requested limits.
    Ready,
    /// The directory existed before and is now missing. The agent does not create a new empty
    /// directory in its place.
    Lost,
    /// The directory exists and has its limits, but nothing in the cluster confirms that the
    /// volume is valid: an agent restored the volume from its directory. No pod gets the volume
    /// until an administrator approves it.
    Orphaned,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct LocalPathVolumeStatus {
    /// Node that holds the data. Only the controller writes this field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<String>,
    /// Node that the volume is published to. Only the controller writes this field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attached_node: Option<String>,
    /// State of the volume on its node: `Pending`, `Ready`, `Lost` or `Orphaned`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase: Option<Phase>,
    /// Size in bytes that the agent has applied to the volume.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capacity_bytes: Option<u64>,
    /// Bytes that the data of the volume takes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub used_bytes: Option<u64>,
    /// Number of files and directories in the volume. Reported only in a pool that counts them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub used_inodes: Option<u64>,
    /// Why the volume is not ready.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// Node whose agent wrote `phase`, `capacityBytes` and `usedBytes`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reported_by: Option<String>,
    /// How many times the volume has moved to another node. The controller writes it when it
    /// hands the volume over. An agent writes it when it restores a volume from its directory.
    #[serde(default)]
    pub moves: u64,
    /// Conditions of the volume. `observedGeneration` of a condition is the generation of the
    /// volume that the condition describes. The agent of the node that holds the data writes the
    /// `Ready` condition together with `phase`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(schema_with = "conditions_schema")]
    pub conditions: Vec<Condition>,
    /// Set while the volume changes its StorageClass: the spec already describes the volume with
    /// the new StorageClass, but the data is still stored in the old way. `from` describes how
    /// the data is stored now: the values that the spec had before the change. Only the
    /// controller writes this field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<Described>,
}

/// The type of the condition that tells whether the directory of a volume exists and has the
/// limits of its spec. The constants below are the reasons of this condition.
pub const READY: &str = "Ready";
/// The directory exists and has the limits of the generation in `observedGeneration`.
pub const REASON_PROVISIONED: &str = "Provisioned";
/// The pool of the volume does not exist or has failed its checks, so the agent does not look at
/// the volumes in it.
pub const REASON_POOL_NOT_READY: &str = "PoolNotReady";
/// `spec.dirMode` of the volume is not a valid octal mode.
pub const REASON_INVALID_DIR_MODE: &str = "InvalidDirMode";
/// The volume was handed over to a node whose copy of the volume was not complete.
pub const REASON_COPY_INCOMPLETE: &str = "CopyIncomplete";
/// The directory existed before and is now missing.
pub const REASON_DIRECTORY_LOST: &str = "DirectoryLost";
/// An agent restored the volume from its directory, and an administrator has not approved it yet.
pub const REASON_AWAITING_APPROVAL: &str = "AwaitingApproval";

/// Returns the schema of a list of `metav1.Condition` that is a map with the key `type`.
/// `kubectl wait` and server-side apply expect conditions in this form. With server-side apply,
/// each writer then owns the conditions of its own types.
fn conditions_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
    let schema = serde_json::json!({
        "type": "array",
        "x-kubernetes-list-type": "map",
        "x-kubernetes-list-map-keys": ["type"],
        "items": {
            "type": "object",
            "properties": {
                "type": {"type": "string"},
                "status": {"type": "string", "enum": ["True", "False", "Unknown"]},
                "reason": {"type": "string"},
                "message": {"type": "string"},
                "observedGeneration": {"type": "integer", "format": "int64"},
                "lastTransitionTime": {"type": "string", "format": "date-time"},
            },
            "required": ["type", "status", "reason", "message", "lastTransitionTime"],
        },
    });
    serde_json::from_value(schema).expect("the schema of conditions is a schema")
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, JsonSchema)]
pub enum TransferState {
    /// The node is receiving other volumes and has not started this one yet.
    Queued,
    /// The agent is copying the volume.
    Copying,
    /// The copy is complete and verified. The controller can hand the volume over.
    Copied,
    /// The last attempt failed. The agent tries again.
    Failed,
    /// The operation is done. An operation that copies nothing, such as a `Cancel`, ends in this
    /// state.
    Completed,
    /// A state that a newer version of the agent reports. The controller makes no decision based
    /// on it.
    #[serde(other)]
    Unknown,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct LocalPathNodeStatus {
    /// The pools of the node.
    #[serde(default)]
    pub pools: Vec<PoolStatus>,
    /// When the agent wrote this report, RFC 3339. The controller does not place volumes on a
    /// node whose report is old, because the agent of that node is not running.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "readable_time")]
    #[schemars(schema_with = "time_schema")]
    pub reported_at: Option<Time>,
    /// Address where the agent serves volumes to the agents of other nodes, as `host:port`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transfer_address: Option<String>,
    /// Certificate of the agent in PEM format. The agents of two nodes authenticate each other
    /// with the certificates in their `LocalPathNode` objects.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transfer_certificate: Option<String>,
    /// What the agent can do, for example `["operations", "parts", "classes"]`. The controller
    /// does not ask an agent for something that the agent has not declared here.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub capabilities: Vec<String>,
}

impl LocalPathNodeStatus {
    /// Returns the seconds since the agent last reported, measured by the clock of the caller.
    /// Returns `None` when the node has never reported or the time cannot be read.
    pub fn report_age(&self, unix_now: u64) -> Option<u64> {
        let reported = self.reported_at.as_ref()?.0.as_second();
        // The clocks of the nodes can differ. A report with a time in the future has age 0.
        Some(unix_now.saturating_sub(u64::try_from(reported).ok()?))
    }
}

/// Converts a Unix time in seconds to the `Time` type of Kubernetes objects.
pub fn time(unix_seconds: u64) -> Time {
    let seconds = i64::try_from(unix_seconds).unwrap_or(i64::MAX);
    Time(Timestamp::from_second(seconds).unwrap_or(Timestamp::UNIX_EPOCH))
}

/// Returns a Unix time in RFC 3339 form. `kubectl` shows a time in this form as an age.
pub fn timestamp(unix_seconds: u64) -> String {
    time(unix_seconds).0.to_string()
}

/// Reads a time field of a status. A value that is not a valid time is read as `None`.
/// Otherwise one field that somebody edited by hand to a wrong value would make the whole object
/// unreadable, and every watch that receives the object would fail.
fn readable_time<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Time>, D::Error> {
    let written = Option::<String>::deserialize(deserializer)?;
    Ok(written.and_then(|written| written.parse::<Timestamp>().ok()).map(Time))
}

fn time_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
    schemars::json_schema!({"type": "string", "format": "date-time", "nullable": true})
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, JsonSchema)]
pub enum PoolState {
    /// The pool can hold volumes.
    Ready,
    /// The path of the pool, or its volume group or thin pool, does not exist on the node.
    Missing,
    /// The path is not the root of a mounted filesystem.
    NotMountpoint,
    /// The filesystem is mounted without project quota.
    NoQuota,
    /// The pool exists but cannot hold volumes. `message` says why.
    Unusable,
    /// A state that a newer version of the agent reports. No volumes are placed in such a pool.
    #[serde(other)]
    Unknown,
}

/// How a pool stores its volumes.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq, JsonSchema)]
pub enum PoolBackend {
    /// As directories of one filesystem, limited by project quota.
    #[default]
    Directory,
    /// As thin logical volumes of LVM. Each volume has its own filesystem.
    ThinLvm,
    /// A backend that a newer version of the agent reports.
    #[serde(other)]
    Unknown,
}

impl PoolBackend {
    pub fn is_directory(&self) -> bool {
        *self == Self::Directory
    }
}

/// What a pod gets from a volume: a mounted filesystem or a block device.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq, JsonSchema)]
pub enum VolumeMode {
    #[default]
    Filesystem,
    Block,
    /// A mode that a newer version of the controller writes.
    #[serde(other)]
    Unknown,
}

impl VolumeMode {
    pub fn is_filesystem(&self) -> bool {
        *self == Self::Filesystem
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PoolStatus {
    pub name: String,
    pub path: String,
    pub state: PoolState,
    /// Whether project quota limits the volumes of the pool.
    pub quota: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fs_type: Option<String>,
    /// Size of the filesystem of the pool, in bytes.
    pub capacity_bytes: u64,
    /// The maximum sum of the sizes of the volumes in the pool, in bytes: the size of the
    /// filesystem multiplied by the overcommit ratio. `0` for a thin pool of LVM that is full:
    /// such a pool accepts no new volumes.
    pub allocatable_bytes: u64,
    /// Free space of the filesystem at the time of the report, in bytes.
    pub available_bytes: u64,
    /// How the pool stores its volumes: `Directory` or `ThinLvm`. The field is omitted for a
    /// directory pool.
    #[serde(default, skip_serializing_if = "PoolBackend::is_directory")]
    pub backend: PoolBackend,
    /// Why the pool is not `Ready`, when `state` alone does not explain it. Also why a `Ready`
    /// pool accepts no new volumes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

impl LocalPathVolumeSpec {
    /// Returns the maximum number of files and directories of the volume. Zero means no limit.
    pub fn inode_limit(&self) -> u64 {
        const GIB: u64 = 1 << 30;
        self.size_bytes.div_ceil(GIB).saturating_mul(self.inodes_per_gib)
    }

    /// Returns the permissions of the volume directory, or `None` when `dir_mode` is not a valid
    /// octal mode.
    pub fn mode(&self) -> Option<u32> {
        u32::from_str_radix(&self.dir_mode, 8).ok().filter(|mode| *mode <= 0o7777)
    }

    /// Returns true when the volume is a separate block device, not a directory. Such a volume
    /// is in a pool that creates a device for every volume. The device either has its own
    /// filesystem (`fs_type`) or is given to the pod as a raw block device.
    pub fn is_device(&self) -> bool {
        self.fs_type.is_some() || self.volume_mode != VolumeMode::Filesystem
    }

    /// Returns the part of the spec that a StorageClass defines. See [`Described`].
    pub fn described(&self) -> Described {
        Described {
            pool: self.pool.clone(),
            storage_class: self.storage_class.clone(),
            mobility: self.mobility,
            dir_mode: self.dir_mode.clone(),
            inodes_per_gib: self.inodes_per_gib,
            delete_grace_seconds: self.delete_grace_seconds,
            fs_type: self.fs_type.clone(),
            mount_options: self.mount_options.clone(),
        }
    }

    /// Returns a copy of this spec in which the fields that a StorageClass defines are taken
    /// from `described`.
    pub fn with(&self, described: &Described) -> Self {
        Self {
            pool: described.pool.clone(),
            storage_class: described.storage_class.clone(),
            mobility: described.mobility,
            dir_mode: described.dir_mode.clone(),
            inodes_per_gib: described.inodes_per_gib,
            delete_grace_seconds: described.delete_grace_seconds,
            fs_type: described.fs_type.clone(),
            mount_options: described.mount_options.clone(),
            ..self.clone()
        }
    }
}

impl LocalPathVolume {
    /// Returns the node that holds the data. The controller records it in `status.node`. Until
    /// then, this is the requested node, `spec.node`.
    pub fn data_node(&self) -> &str {
        self.status.as_ref().and_then(|s| s.node.as_deref()).unwrap_or(&self.spec.node)
    }

    /// Returns the condition of type `kind`, or `None` when nobody has written it.
    pub fn condition(&self, kind: &str) -> Option<&Condition> {
        self.status.as_ref()?.conditions.iter().find(|condition| condition.type_ == kind)
    }

    pub fn phase(&self) -> Option<Phase> {
        self.status.as_ref().and_then(|s| s.phase)
    }

    /// Returns true when an agent restored the volume from a directory and the controller has
    /// not created a PersistentVolume for it yet.
    pub fn brought_back(&self) -> bool {
        self.metadata.labels.as_ref().is_some_and(|labels| labels.contains_key(crate::restore_label()))
    }

    /// Returns how many times the volume has moved to another node.
    pub fn moves(&self) -> u64 {
        self.status.as_ref().map(|s| s.moves).unwrap_or(0)
    }

    /// Returns how the data of the volume is stored now, while the volume changes its
    /// StorageClass: the values that the spec had before the change (`status.from`). Returns
    /// `None` when the data is stored as the spec says.
    pub fn changing(&self) -> Option<&Described> {
        let from = self.status.as_ref()?.from.as_ref()?;
        (*from != self.spec.described()).then_some(from)
    }

    /// Returns the pool that holds the data. While the volume changes its StorageClass, this is
    /// the old pool, from `status.from`.
    pub fn data_pool(&self) -> &str {
        self.changing().map_or(self.spec.pool.as_str(), |from| from.pool.as_str())
    }

    /// Returns the volume as the agent of its node must handle it. While the data is not stored
    /// as the spec says, the spec of the result has the values of `status.from`.
    pub fn as_kept(&self) -> Cow<'_, Self> {
        match self.changing() {
            Some(from) => Cow::Owned(Self { spec: self.spec.with(from), ..self.clone() }),
            None => Cow::Borrowed(self),
        }
    }

    /// Returns the node that the volume is moving to, or `None` when the volume is not moving. A
    /// volume is moving when `spec.node` differs from the node that holds the data, or when the
    /// volume changes its StorageClass. In the second case the result is the node that holds the
    /// data.
    pub fn destination(&self) -> Option<&str> {
        Some(self.spec.node.as_str()).filter(|node| *node != self.data_node() || self.changing().is_some())
    }

    /// Returns an operation of the migration that currently moves the volume to its destination,
    /// or `None` when no such migration is in progress.
    ///
    /// A migration is a client other than the volume itself. While its chain on the destination
    /// node is in progress, that chain controls the move, not the pods of the volume. The chain
    /// has ended when its `Cancel` is `Completed`, or when its `Sync` is `Copied` for an earlier
    /// generation of the volume: the spec of the volume has changed since then, so the volume
    /// has got a new destination.
    pub fn migration<'a, I>(&self, all: I) -> Option<&'a LocalCSIAgentOperation>
    where
        I: IntoIterator<Item = &'a LocalCSIAgentOperation> + Clone,
    {
        let (name, node) = (self.metadata.name.as_deref()?, self.destination()?);
        if self.metadata.deletion_timestamp.is_some() {
            return None;
        }
        let ours =
            |op: &LocalCSIAgentOperation| op.spec.volume == name && op.spec.node == node && op.for_migration(self);
        let over = |op: &LocalCSIAgentOperation| match op.spec.kind {
            OperationType::Cancel => op.state() == Some(TransferState::Completed),
            OperationType::Sync => {
                op.state() == Some(TransferState::Copied) && self.metadata.generation != Some(op.spec.volume_generation)
            }
            OperationType::Copy | OperationType::Unknown => false,
        };
        let ended =
            |op: &LocalCSIAgentOperation| all.clone().into_iter().any(|other| other.same_chain(op) && over(other));
        let moving = |op: &LocalCSIAgentOperation| matches!(op.spec.kind, OperationType::Copy | OperationType::Sync);
        all.clone().into_iter().find(|op| ours(op) && moving(op) && !ended(op))
    }

    /// Returns the patch that removes the finalizer of the driver from the volume, so that the
    /// API server can delete the volume. Returns `None` when the volume does not have the
    /// finalizer.
    ///
    /// The patch is a JSON patch. It addresses the finalizer by its index in the list, and it
    /// first tests that this index still holds the finalizer. Writing the whole list back would
    /// drop a finalizer that somebody added between the read and the write. This patch changes
    /// only one entry. If the list has changed and the index holds something else, the patch
    /// fails, and the caller reads the volume again.
    pub fn without_finalizer(&self) -> Option<json_patch::Patch> {
        let place = self.metadata.finalizers.iter().flatten().position(|f| f == crate::finalizer())?;
        let path = format!("/metadata/finalizers/{place}");
        let operations = serde_json::json!([
            {"op": "test", "path": path, "value": crate::finalizer()},
            {"op": "remove", "path": path},
        ]);
        Some(serde_json::from_value(operations).expect("the operations are a JSON patch"))
    }
}

/// Returns the CustomResourceDefinitions of the driver in the API group of this process, as pairs
/// of `(file name, JSON document)`. JSON is valid YAML, so `kubectl apply` accepts the files as
/// they are. The chart renders the files in its `files/crds/` with the API group from its values.
pub fn crds() -> Vec<(String, String)> {
    let group = crate::api_group();
    [volume_crd(group), node_crd(group), operation_crd(group), migration_crd(group)]
        .into_iter()
        .map(|crd| (format!("{}.yaml", crd.metadata.name.as_deref().unwrap_or_default()), render(crd)))
        .collect()
}

fn render(crd: CustomResourceDefinition) -> String {
    let mut text = serde_json::to_string_pretty(&crd).expect("CRD serializes");
    text.push('\n');
    text
}

/// Moves a definition that `kube` generated to the API group `group`.
fn in_group(mut crd: CustomResourceDefinition, group: &str) -> CustomResourceDefinition {
    crd.metadata.name = Some(format!("{}.{group}", crd.spec.names.plural));
    crd.spec.group = group.to_string();
    // The chart ships the definitions as templates, and helm deletes everything that a release
    // created. Without this annotation, `helm uninstall` would delete the definitions and, with
    // them, every LocalPathVolume. An agent removes the data of a deleted volume, so the data
    // would be lost.
    crd.metadata.annotations = Some([("helm.sh/resource-policy".to_string(), "keep".to_string())].into());
    crd
}

fn volume_crd(group: &str) -> CustomResourceDefinition {
    in_group(compiled::LocalPathVolume::crd(), group)
}

fn node_crd(group: &str) -> CustomResourceDefinition {
    in_group(compiled::LocalPathNode::crd(), group)
}

/// Returns the definition of operations, with a rule that forbids changes of the spec.
fn operation_crd(group: &str) -> CustomResourceDefinition {
    let mut crd = in_group(compiled::LocalCSIAgentOperation::crd(), group);
    for version in &mut crd.spec.versions {
        let schema = version.schema.as_mut().and_then(|s| s.open_api_v3_schema.as_mut());
        let spec = schema.and_then(|s| s.properties.as_mut()).and_then(|p| p.get_mut("spec"));
        if let Some(spec) = spec {
            spec.x_kubernetes_validations =
                Some(vec![k8s_openapi::apiextensions_apiserver::pkg::apis::apiextensions::v1::ValidationRule {
                    rule: "self == oldSelf".into(),
                    message: Some("the spec of an operation cannot be changed".into()),
                    ..Default::default()
                }]);
        }
    }
    crd
}

/// Returns the definition of migrations, with two rules: the spec cannot be changed, and it must
/// set either `claims` or `podSelector`.
fn migration_crd(group: &str) -> CustomResourceDefinition {
    use k8s_openapi::apiextensions_apiserver::pkg::apis::apiextensions::v1::ValidationRule;
    let mut crd = in_group(compiled::LocalVolumeMigration::crd(), group);
    for version in &mut crd.spec.versions {
        let schema = version.schema.as_mut().and_then(|s| s.open_api_v3_schema.as_mut());
        let spec = schema.and_then(|s| s.properties.as_mut()).and_then(|p| p.get_mut("spec"));
        if let Some(spec) = spec {
            let rule = |rule: &str, message: &str| ValidationRule {
                rule: rule.into(),
                message: Some(message.into()),
                ..Default::default()
            };
            spec.x_kubernetes_validations = Some(vec![
                rule("self == oldSelf", "the spec of a migration cannot be changed: delete it and create another"),
                rule(
                    "(has(self.claims) && size(self.claims) > 0) != has(self.podSelector)",
                    "name either claims or a podSelector",
                ),
            ]);
        }
    }
    crd
}

/// Builders of operations as a controller would write them. The tests of every module use them.
#[cfg(test)]
pub(crate) mod testing {
    use super::*;

    /// Returns an operation named `name` of type `kind` for the agent of `node`. Its client has
    /// the UID `client_uid`. It works on `volume` at `generation` and copies from `source`.
    pub fn operation(
        name: &str,
        kind: OperationType,
        node: &str,
        client_uid: &str,
        volume: &str,
        generation: i64,
        source: &str,
    ) -> LocalCSIAgentOperation {
        let spec = serde_json::json!({
            "type": kind,
            "node": node,
            "clientRef": {"apiVersion": "example.com/v1", "kind": "Client", "name": "client", "uid": client_uid},
            "volume": volume,
            "volumeGeneration": generation,
        });
        let mut spec: LocalCSIAgentOperationSpec = serde_json::from_value(spec).unwrap();
        match kind {
            OperationType::Copy => {
                spec.copy = Some(CopySpec {
                    source_node: source.into(),
                    pool: "default".into(),
                    retain_for_seconds: 600,
                    description: None,
                })
            }
            OperationType::Sync => {
                spec.sync = Some(SyncSpec { source_node: source.into(), pool: "default".into(), verify: None })
            }
            OperationType::Cancel | OperationType::Unknown => {}
        }
        LocalCSIAgentOperation::new(name, spec)
    }

    /// Returns `operation` with the status that its agent would report: `state`, and
    /// `completed_at` as the time of completion.
    pub fn reported(
        mut operation: LocalCSIAgentOperation,
        state: TransferState,
        completed_at: Option<u64>,
    ) -> LocalCSIAgentOperation {
        let status = LocalCSIAgentOperationStatus {
            state: Some(state),
            completed_at: completed_at.map(time),
            ..Default::default()
        };
        operation.status = Some(status);
        operation
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `kubectl wait --for=condition=...` and server-side apply depend on this: the conditions
    /// are a list that is a map with the key `type`, and each item has the shape of
    /// `metav1.Condition`.
    #[test]
    fn conditions_of_a_volume_are_a_map_by_type_in_the_definition() {
        let definition = serde_json::to_value(volume_crd("example.com")).unwrap();
        let status = &definition["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["status"];
        let conditions = &status["properties"]["conditions"];
        assert_eq!(conditions["type"], "array");
        assert_eq!(conditions["x-kubernetes-list-type"], "map");
        assert_eq!(conditions["x-kubernetes-list-map-keys"], serde_json::json!(["type"]));
        let condition = &conditions["items"];
        for field in ["type", "status", "reason", "message", "lastTransitionTime"] {
            assert!(condition["required"].as_array().unwrap().iter().any(|required| required == field), "{field}");
            assert_eq!(condition["properties"][field]["type"], "string", "{field}");
        }
        assert_eq!(condition["properties"]["observedGeneration"]["type"], "integer");
        assert!(
            !status["required"].as_array().is_some_and(|r| r.iter().any(|f| f == "conditions")),
            "old objects have none"
        );
    }

    #[test]
    fn time_of_a_report_is_written_as_the_agents_before_wrote_it() {
        let status = LocalPathNodeStatus { reported_at: Some(time(1_795_000_000)), ..Default::default() };
        let written = serde_json::to_value(&status).unwrap();
        assert_eq!(written["reportedAt"], "2026-11-18T11:06:40Z");
        let read: LocalPathNodeStatus = serde_json::from_value(written).unwrap();
        assert_eq!(read, status);
        // The field is `null`: this is what a merge patch that clears the field leaves in the
        // object.
        let read: LocalCSIAgentOperationStatus = serde_json::from_value(serde_json::json!({
            "state": "Copying", "startedAt": null,
        }))
        .unwrap();
        assert_eq!(read.started_at, None);
        let read: LocalCSIAgentOperationStatus = serde_json::from_value(serde_json::json!({
            "state": "Copying", "startedAt": "2026-11-18T11:06:40Z",
        }))
        .unwrap();
        assert_eq!(read.started_at, Some(time(1_795_000_000)));
    }

    #[test]
    fn times_of_a_status_are_dates_to_the_api_server() {
        let node = serde_json::to_value(node_crd("example.com")).unwrap();
        let reported = &node["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["status"]["properties"]
            ["reportedAt"];
        assert_eq!(
            (&reported["type"], &reported["format"], &reported["nullable"]),
            (&"string".into(), &"date-time".into(), &true.into())
        );
        assert!(reported["description"].as_str().is_some_and(|text| text.contains("RFC 3339")));
    }

    #[test]
    fn volume_without_conditions_is_read_and_written_as_before() {
        let read: LocalPathVolumeStatus = serde_json::from_value(serde_json::json!({"phase": "Ready"})).unwrap();
        assert!(read.conditions.is_empty());
        assert_eq!(serde_json::to_value(&read).unwrap(), serde_json::json!({"phase": "Ready", "moves": 0}));
    }

    #[test]
    fn report_age_is_measured_from_the_time_the_agent_wrote() {
        assert_eq!(timestamp(1_795_000_000), "2026-11-18T11:06:40Z");
        let status =
            LocalPathNodeStatus { pools: Vec::new(), reported_at: Some(time(1_795_000_000)), ..Default::default() };
        assert_eq!(status.report_age(1_795_000_090), Some(90));
        assert_eq!(status.report_age(1_794_999_000), Some(0));
        assert_eq!(LocalPathNodeStatus::default().report_age(1_795_000_000), None);
        // A value that is not a valid time cannot be kept: it is read as `None`.
        let garbled: LocalPathNodeStatus =
            serde_json::from_value(serde_json::json!({"reportedAt": "yesterday"})).unwrap();
        assert_eq!(garbled.report_age(1_795_000_000), None);
    }

    #[test]
    fn finalizer_is_taken_off_by_its_place_and_the_others_are_not_named() {
        let spec = serde_json::json!({"pool": "default", "sizeBytes": 1, "node": "a", "dirMode": "0770"});
        let mut volume = LocalPathVolume::new("pv-1", serde_json::from_value(spec).unwrap());
        let ours = crate::finalizer().to_string();
        let mut patch = |finalizers: Option<Vec<&str>>| {
            volume.metadata.finalizers = finalizers.map(|list| list.into_iter().map(str::to_string).collect());
            volume.without_finalizer().map(|patch| serde_json::to_value(patch).unwrap())
        };
        assert_eq!(
            patch(Some(vec!["example.com/backup", &ours, "example.com/audit"])),
            Some(serde_json::json!([
                {"op": "test", "path": "/metadata/finalizers/1", "value": ours},
                {"op": "remove", "path": "/metadata/finalizers/1"},
            ]))
        );
        assert_eq!(
            patch(Some(vec![&ours])),
            Some(serde_json::json!([
                {"op": "test", "path": "/metadata/finalizers/0", "value": ours},
                {"op": "remove", "path": "/metadata/finalizers/0"},
            ]))
        );
        // The volume does not have the finalizer of the driver: there is no patch to send.
        assert_eq!(patch(Some(vec!["example.com/backup"])), None);
        assert_eq!(patch(Some(vec![])), None);
        assert_eq!(patch(None), None);
    }

    #[test]
    fn report_of_a_copy_counts_only_for_the_move_it_was_made_for() {
        let spec = LocalPathVolumeSpec {
            pool: "default".into(),
            size_bytes: 1 << 30,
            mobility: Mobility::Floating,
            node: "b".into(),
            inodes_per_gib: 0,
            dir_mode: "0770".into(),
            delete_grace_seconds: 0,
            access_mode: AccessMode::ReadWriteOnce,
            storage_class: None,
            claim: None,
            fs_type: None,
            volume_mode: Default::default(),
            mount_options: Vec::new(),
        };
        let asked = |volume_generation, source: &str, node: &str| {
            let spec = LocalCSIAgentOperationSpec {
                kind: OperationType::Sync,
                node: node.into(),
                client_ref: ClientRef {
                    api_version: "v1alpha1".into(),
                    kind: "LocalPathVolume".into(),
                    namespace: None,
                    name: "pv-1".into(),
                    uid: "u".into(),
                },
                volume: "pv-1".into(),
                volume_generation,
                sync: Some(SyncSpec { source_node: source.into(), pool: "default".into(), verify: None }),
                copy: None,
                parallelism: None,
            };
            LocalCSIAgentOperation::new("pv-1-sync", spec)
        };
        let mut volume = LocalPathVolume::new("pv-1", spec);
        volume.metadata.generation = Some(4);
        let mut reported = |operation: LocalCSIAgentOperation, generation: i64| {
            volume.metadata.generation = Some(generation);
            volume.status = Some(LocalPathVolumeStatus { node: Some("a".into()), ..Default::default() });
            operation.syncs(&volume)
        };
        assert!(reported(asked(4, "a", "b"), 4));
        // The volume was moved to node b, the move was cancelled, and the volume was moved to
        // node b again: the spec has changed twice, so the generation is 6.
        assert!(!reported(asked(4, "a", "b"), 6));
        assert!(!reported(asked(4, "c", "b"), 4));
        assert!(!reported(asked(4, "a", "c"), 4));
    }

    #[test]
    fn passport_carries_the_whole_volume_through_the_disk() {
        let spec = LocalPathVolumeSpec {
            pool: "default".into(),
            size_bytes: 10 << 30,
            mobility: Mobility::Floating,
            node: "a".into(),
            inodes_per_gib: 1000,
            dir_mode: "0750".into(),
            delete_grace_seconds: 3600,
            access_mode: AccessMode::ReadWriteOncePod,
            storage_class: Some("local".into()),
            claim: Some(Claim { namespace: "infra".into(), name: "data".into() }),
            fs_type: None,
            volume_mode: Default::default(),
            mount_options: Vec::new(),
        };
        let passport = Passport::of(&LocalPathVolume::new("pvc-1", spec.clone())).unwrap();
        assert_eq!(Passport::parse(&passport.to_json()), Some(Passport { name: "pvc-1".into(), spec, moves: 0 }));
        assert_eq!(Passport::parse("{}"), None);
        assert_eq!(Passport::parse("not json"), None);
    }

    #[test]
    fn a_crd_takes_the_group_it_is_asked_for() {
        let crd = volume_crd("example.com");
        assert_eq!(crd.spec.group, "example.com");
        assert_eq!(crd.metadata.name.as_deref(), Some("localpathvolumes.example.com"));
        assert_eq!(crd.spec.names.plural, "localpathvolumes");
        assert_eq!(crd.spec.names.kind, "LocalPathVolume");
        let node = node_crd("example.com");
        assert_eq!(node.spec.names.plural, "localpathnodes");
        assert_eq!(node.metadata.name.as_deref(), Some("localpathnodes.example.com"));
    }

    #[test]
    fn a_definition_outlives_the_release_that_made_it() {
        for crd in [volume_crd("example.com"), node_crd("example.com")] {
            let annotations = crd.metadata.annotations.unwrap_or_default();
            assert_eq!(annotations.get("helm.sh/resource-policy").map(String::as_str), Some("keep"));
        }
    }

    #[test]
    fn the_chart_carries_the_definitions_of_this_build() {
        let directory = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("chart/files/crds");
        let generated = crds();
        for (file, text) in &generated {
            let path = directory.join(file);
            let kept = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
            assert_eq!(&kept, text, "{} is stale: cargo run -- crds --out chart/files/crds", path.display());
        }
        assert_eq!(std::fs::read_dir(&directory).unwrap().count(), generated.len());
    }

    #[test]
    fn an_object_is_written_with_the_api_version_of_this_process() {
        let spec = LocalPathVolumeSpec {
            pool: "default".into(),
            size_bytes: 1,
            mobility: Mobility::Pinned,
            node: "a".into(),
            inodes_per_gib: 0,
            dir_mode: "0770".into(),
            delete_grace_seconds: 0,
            access_mode: AccessMode::ReadWriteOnce,
            storage_class: None,
            claim: None,
            fs_type: None,
            volume_mode: Default::default(),
            mount_options: Vec::new(),
        };
        let text = serde_json::to_value(LocalPathVolume::new("pv-1", spec)).unwrap();
        assert_eq!(text["apiVersion"], "local-path-csi.domik.fi/v1alpha1");
        assert_eq!(text["kind"], "LocalPathVolume");
    }

    mod chains {
        use super::super::testing;
        use super::*;
        use OperationType::{Cancel, Copy, Sync};

        /// Returns volume `pv-1` at generation 3, with its data on node `a`.
        fn volume() -> LocalPathVolume {
            let spec = serde_json::json!({"pool": "default", "sizeBytes": 1, "node": "a", "dirMode": "0770"});
            let mut volume = LocalPathVolume::new("pv-1", serde_json::from_value(spec).unwrap());
            volume.metadata.generation = Some(3);
            volume.status = Some(LocalPathVolumeStatus { node: Some("a".into()), ..Default::default() });
            volume
        }

        #[test]
        fn volume_is_migrated_while_a_chain_of_another_client_to_where_it_is_sent_is_under_way() {
            // The migration has set `spec.node` to node b: the generation is now 4.
            let mut sent = volume();
            sent.spec.node = "b".into();
            sent.metadata.generation = Some(4);
            let copy = testing::reported(
                testing::operation("c", Copy, "b", "m-1", "pv-1", 3, "a"),
                TransferState::Copied,
                Some(0),
            );
            let name = |all: &[LocalCSIAgentOperation]| {
                sent.migration(all).and_then(|operation| operation.metadata.name.clone())
            };

            assert_eq!(name(std::slice::from_ref(&copy)), Some("c".into()), "after the warm copy, before the sync");
            assert_eq!(volume().migration(std::slice::from_ref(&copy)), None, "a volume at rest goes nowhere");
            let elsewhere = testing::operation("c", Copy, "c", "m-1", "pv-1", 3, "a");
            assert_eq!(sent.migration(std::slice::from_ref(&elsewhere)), None, "a chain to another node");
            let mut deleted = sent.clone();
            deleted.metadata.deletion_timestamp = Some(time(1));
            assert_eq!(deleted.migration(std::slice::from_ref(&copy)), None, "a volume that is being deleted");

            let sync = testing::operation("s", Sync, "b", "m-1", "pv-1", 4, "a");
            let copied = testing::reported(sync.clone(), TransferState::Copied, Some(0));
            assert!(name(&[copy.clone(), sync]).is_some());
            assert!(name(&[copy.clone(), copied.clone()]).is_some(), "copied, and waiting to be handed over");
            let mut later = sent.clone();
            later.metadata.generation = Some(5);
            assert_eq!(later.migration(&[copy.clone(), copied]), None, "the volume was sent again since");

            let cancel = testing::operation("x", Cancel, "b", "m-1", "pv-1", 4, "");
            assert!(name(&[copy.clone(), cancel.clone()]).is_some(), "being cancelled");
            let cancelled = testing::reported(cancel, TransferState::Completed, Some(0));
            assert_eq!(name(&[copy.clone(), cancelled.clone()]), None, "cancelled");
            let again = testing::operation("c2", Copy, "b", "m-2", "pv-1", 4, "a");
            assert_eq!(name(&[copy, cancelled, again]), Some("c2".into()), "another migration after it");

            let mut follows = testing::operation("s", Sync, "b", "pv-uid", "pv-1", 4, "a");
            follows.spec.client_ref.kind = LocalPathVolume::kind(&()).into_owned();
            follows.spec.client_ref.name = "pv-1".into();
            assert!(!follows.for_migration(&sent));
            assert_eq!(sent.migration(&[follows]), None, "the volume follows its pod");
        }

        /// Returns the volume of the tests while it changes to pool `fast` on its node. The volume
        /// is fenced: the spec already names the new pool, and `status.from` describes the data,
        /// which is still stored as before.
        fn changing() -> LocalPathVolume {
            let mut volume = volume();
            volume.spec.node = "a".into();
            let was = volume.spec.described();
            volume.spec.pool = "fast".into();
            volume.spec.storage_class = Some("fast".into());
            volume.status.get_or_insert_with(Default::default).from = Some(was);
            volume
        }

        #[test]
        fn volume_that_changes_its_storage_class_is_kept_as_its_data_is() {
            let volume = changing();
            let was = volume.changing().expect("the description of the data is not the one of the spec");
            assert_eq!(was.pool, "default");
            assert_eq!((volume.spec.pool.as_str(), volume.data_pool()), ("fast", "default"));
            assert_eq!(volume.destination(), Some("a"), "on its way, to the node it is on");
            let kept = volume.as_kept();
            assert_eq!((kept.spec.pool.as_str(), kept.spec.storage_class.as_deref()), ("default", None));
            assert_eq!((kept.spec.node.as_str(), kept.spec.size_bytes), ("a", volume.spec.size_bytes));
            assert_eq!(kept.metadata, volume.metadata);

            // After the hand over `status.from` is removed. After a cancel the spec is restored and
            // equals `status.from`. In both cases the volume no longer changes.
            let mut over = volume.clone();
            over.status.as_mut().unwrap().from = None;
            assert_eq!((over.changing(), over.data_pool(), over.destination()), (None, "fast", None));
            assert_eq!(over.as_kept().spec, over.spec);
            let mut back = volume.clone();
            back.spec = back.spec.with(&was.clone());
            assert_eq!((back.changing(), back.data_pool(), back.destination()), (None, "default", None));
        }

        #[test]
        fn description_of_a_volume_goes_into_a_spec_and_comes_back() {
            let volume = changing();
            let (was, is) = (volume.changing().cloned().unwrap(), volume.spec.described());
            assert_ne!(was, is);
            let back = volume.spec.with(&was);
            assert_eq!(back.described(), was);
            assert_eq!(
                (back.node, back.size_bytes, back.claim),
                (volume.spec.node, volume.spec.size_bytes, volume.spec.claim)
            );
            let status = serde_json::to_value(volume.status.as_ref().unwrap()).unwrap();
            assert_eq!(status["from"]["pool"], "default");
            let plain = serde_json::to_value(LocalPathVolumeStatus::default()).unwrap();
            assert!(plain.get("from").is_none(), "a volume that does not change says nothing of before");
        }

        #[test]
        fn copy_inside_a_node_is_one_that_carries_the_description_the_volume_is_to_have() {
            let mut volume = volume();
            volume.spec.node = "a".into();
            let generation = volume.metadata.generation.unwrap();
            let mut copy = testing::operation("c", OperationType::Copy, "a", "m-1", "pv-1", generation, "a");
            assert!(copy.in_place());
            assert!(!copy.copies(&volume), "a node does not copy a volume from itself as it is");
            let becomes = LocalPathVolumeSpec { pool: "fast".into(), ..volume.spec.clone() };
            copy.spec.copy.as_mut().unwrap().description = Some(becomes.clone());
            assert_eq!(copy.description(), Some(&becomes));
            assert!(copy.copies(&volume));
            let between = testing::operation("c", OperationType::Copy, "b", "m-1", "pv-1", generation, "a");
            assert!(!between.in_place() && between.description().is_none() && between.copies(&volume));

            // The volume is fenced. The `Sync` (the last pass) on its own node makes it belong to
            // the migration.
            let volume = changing();
            let generation = volume.metadata.generation.unwrap();
            let pass = testing::operation("s", OperationType::Sync, "a", "m-1", "pv-1", generation, "a");
            assert!(volume.migration([&copy, &pass]).is_some());
            let done = testing::reported(pass.clone(), TransferState::Copied, None);
            assert!(volume.migration([&copy, &done]).is_some(), "until it is handed over");
            let cancel = testing::reported(
                testing::operation("x", OperationType::Cancel, "a", "m-1", "pv-1", generation, ""),
                TransferState::Completed,
                None,
            );
            assert!(volume.migration([&copy, &pass, &cancel]).is_none());
        }

        #[test]
        fn copy_is_of_the_volume_only_as_it_was_asked_for() {
            let copy = testing::operation("c", Copy, "b", "m-1", "pv-1", 3, "a");
            assert!(copy.copies(&volume()));
            assert_eq!(copy.source_node(), Some("a"));
            assert!(!testing::operation("c", Copy, "b", "m-1", "pv-1", 2, "a").copies(&volume()), "resized since");
            assert!(!testing::operation("c", Copy, "b", "m-1", "pv-1", 3, "c").copies(&volume()), "moved since");
            assert!(!testing::operation("c", Copy, "a", "m-1", "pv-1", 3, "a").copies(&volume()), "onto its own node");
            assert!(!testing::operation("c", Copy, "b", "m-1", "pv-2", 3, "a").copies(&volume()), "another volume");
            assert!(!testing::operation("s", Sync, "b", "m-1", "pv-1", 3, "a").copies(&volume()), "a sync");
            let mut deleted = volume();
            deleted.metadata.deletion_timestamp = Some(time(1));
            assert!(!copy.copies(&deleted));
        }

        #[test]
        fn chain_is_closed_by_a_sync_that_copied_or_a_cancel_that_is_done() {
            let copy = testing::operation("c", Copy, "b", "m-1", "pv-1", 3, "a");
            let open = |others: Vec<LocalCSIAgentOperation>| {
                let all: Vec<_> = [copy.clone()].into_iter().chain(others).collect();
                copy.chain_open(&all)
            };
            assert!(open(vec![]));
            assert!(
                open(vec![testing::reported(copy.clone(), TransferState::Copied, Some(10))]),
                "a complete copy stays open"
            );
            let sync = testing::operation("s", Sync, "b", "m-1", "pv-1", 3, "a");
            assert!(open(vec![testing::reported(sync.clone(), TransferState::Copying, None)]));
            assert!(!open(vec![testing::reported(sync, TransferState::Copied, Some(10))]));
            let cancel = testing::operation("x", Cancel, "b", "m-1", "pv-1", 3, "");
            assert!(open(vec![cancel.clone()]), "a cancel not done yet");
            assert!(copy.cancelled(std::slice::from_ref(&cancel)));
            assert!(!open(vec![testing::reported(cancel, TransferState::Completed, Some(10))]));
            // A completed `Cancel` of another chain (another client, another volume or another
            // node) does not close this chain.
            for (client, volume, node) in [("m-2", "pv-1", "b"), ("m-1", "pv-2", "b"), ("m-1", "pv-1", "c")] {
                let other = testing::reported(
                    testing::operation("x", Cancel, node, client, volume, 3, ""),
                    TransferState::Completed,
                    None,
                );
                assert!(open(vec![other.clone()]), "{client} {volume} {node}");
                assert!(!copy.cancelled(&[other]));
            }
        }

        #[test]
        fn room_is_reserved_by_a_copy_of_an_open_chain() {
            let copy = testing::operation("c", Copy, "b", "m-1", "pv-1", 3, "a");
            assert!(copy.reserves("pv-1", [&copy]));
            assert!(!copy.reserves("pv-2", [&copy]));
            let sync = testing::operation("s", Sync, "b", "m-1", "pv-1", 3, "a");
            assert!(!sync.reserves("pv-1", [&sync]), "a sync goes by where the volume is sent");
            let done = testing::reported(
                testing::operation("x", Cancel, "b", "m-1", "pv-1", 3, ""),
                TransferState::Completed,
                None,
            );
            assert!(!copy.reserves("pv-1", [&copy, &done]));
        }

        #[test]
        fn copy_is_kept_until_it_has_waited_its_time_after_it_was_complete() {
            let copy = testing::operation("c", Copy, "b", "m-1", "pv-1", 3, "a");
            assert!(copy.retained(1_000_000), "not started");
            assert!(testing::reported(copy.clone(), TransferState::Copying, None).retained(1_000_000));
            assert!(testing::reported(copy.clone(), TransferState::Failed, None).retained(1_000_000), "tried again");
            let complete = testing::reported(copy, TransferState::Copied, Some(1_000));
            assert!(complete.retained(1_599));
            assert!(!complete.retained(1_600), "600 seconds after");
            let sync = testing::operation("s", Sync, "b", "m-1", "pv-1", 3, "a");
            assert!(!sync.retained(0), "only a copy is kept");
        }

        #[test]
        fn verify_that_a_newer_controller_asks_for_is_read() {
            let read: SyncSpec =
                serde_json::from_value(serde_json::json!({"sourceNode": "a", "pool": "p", "verify": "Blocks"}))
                    .unwrap();
            assert_eq!(read.verify, Some(Verify::Unknown));
            let read: SyncSpec = serde_json::from_value(serde_json::json!({"sourceNode": "a", "pool": "p"})).unwrap();
            assert_eq!(read.verify, None);
        }
    }
}
