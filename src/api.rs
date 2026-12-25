//! Custom resources of the driver: the controller and the agents talk only through them.

use std::borrow::Cow;

use k8s_openapi::apiextensions_apiserver::pkg::apis::apiextensions::v1::CustomResourceDefinition;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{Condition, ObjectMeta, Time};
use k8s_openapi::jiff::Timestamp;
use kube::{CustomResourceExt, Resource};
use schemars::JsonSchema;
use serde::ser::SerializeStruct;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

pub use compiled::{LocalCSIAgentOperationSpec, LocalPathNodeSpec, LocalPathVolumeSpec, LocalVolumeMigrationSpec};

/// Access mode of the claim a volume was created for.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq, JsonSchema)]
pub enum AccessMode {
    #[default]
    ReadWriteOnce,
    ReadWriteOncePod,
}

/// Whether a volume stays on its node or follows its pod.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq, JsonSchema)]
pub enum Mobility {
    /// The PersistentVolume is bound to the node: a pod waits for that node.
    #[default]
    Pinned,
    /// The PersistentVolume is reachable from every storage node: the data moves after the pod.
    Floating,
}

/// The resources as `kube` describes them to the API server. It builds a definition only together
/// with a type bound to the group written in the attribute, and the group of the driver is a flag:
/// those types stay in this module, and the driver works with the ones declared below it.
mod compiled {
    use kube::CustomResource;
    use schemars::JsonSchema;
    use serde::{Deserialize, Serialize};

    use super::{
        AccessMode, Claim, ClientRef, CopySpec, LocalCSIAgentOperationStatus, LocalPathNodeStatus,
        LocalPathVolumeStatus, LocalVolumeMigrationStatus, Mobility, OperationType, SyncSpec, VolumeMode,
    };

    /// A volume: a directory in a pool on one node. Named after its PersistentVolume.
    #[derive(CustomResource, Serialize, Deserialize, Clone, Debug, PartialEq, Eq, JsonSchema)]
    #[kube(group = "local-path-csi.domik.fi", version = "v1alpha1", kind = "LocalPathVolume")]
    #[kube(status = "LocalPathVolumeStatus", shortname = "lpv")]
    #[kube(doc = "A directory in a pool on one node, named after its PersistentVolume.")]
    #[kube(printcolumn = r#"{"name":"Pool","type":"string","jsonPath":".spec.pool"}"#)]
    #[kube(printcolumn = r#"{"name":"Node","type":"string","jsonPath":".status.node"}"#)]
    #[kube(printcolumn = r#"{"name":"Size","type":"integer","jsonPath":".spec.sizeBytes"}"#)]
    #[kube(printcolumn = r#"{"name":"Used","type":"integer","jsonPath":".status.usedBytes"}"#)]
    #[kube(printcolumn = r#"{"name":"Mobility","type":"string","jsonPath":".spec.mobility"}"#)]
    #[kube(printcolumn = r#"{"name":"Phase","type":"string","jsonPath":".status.phase"}"#)]
    #[kube(printcolumn = r#"{"name":"Attached","type":"string","jsonPath":".status.attachedNode","priority":1}"#)]
    #[serde(rename_all = "camelCase")]
    pub struct LocalPathVolumeSpec {
        /// Pool that holds the volume.
        pub pool: String,
        /// Size of the volume: the quota limit, or the reservation in a pool without quota.
        pub size_bytes: u64,
        #[serde(default)]
        pub mobility: Mobility,
        /// Node the volume has to be on.
        pub node: String,
        /// Files and directories allowed per GiB of size; zero means unlimited.
        #[serde(default, rename = "inodesPerGiB")]
        pub inodes_per_gib: u64,
        /// Permissions of the volume directory, octal, for example `0770`.
        pub dir_mode: String,
        /// Seconds a deleted volume is kept in the trash of its pool before its data is removed.
        #[serde(default)]
        pub delete_grace_seconds: u64,
        #[serde(default)]
        pub access_mode: AccessMode,
        /// StorageClass of the claim.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub storage_class: Option<String>,
        /// The PersistentVolumeClaim the volume was created for.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub claim: Option<Claim>,
        /// Filesystem of the volume, in a pool that makes one for every volume.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub fs_type: Option<String>,
        /// What a pod is given: a filesystem or a block device.
        #[serde(default, skip_serializing_if = "VolumeMode::is_filesystem")]
        pub volume_mode: VolumeMode,
        /// Mount options of the PersistentVolume, in a pool that mounts a filesystem for every
        /// volume.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        pub mount_options: Vec<String>,
    }

    /// Storage of one node, reported by its agent. Named after the node.
    #[derive(CustomResource, Serialize, Deserialize, Clone, Debug, Default, PartialEq, JsonSchema)]
    #[kube(group = "local-path-csi.domik.fi", version = "v1alpha1", kind = "LocalPathNode")]
    #[kube(status = "LocalPathNodeStatus", shortname = "lpn")]
    #[kube(doc = "Storage of one node, reported by its agent. Named after the node.")]
    #[kube(printcolumn = r#"{"name":"Pools","type":"string","jsonPath":".status.pools[*].name"}"#)]
    #[kube(printcolumn = r#"{"name":"State","type":"string","jsonPath":".status.pools[*].state"}"#)]
    #[kube(printcolumn = r#"{"name":"Allocatable","type":"string","jsonPath":".status.pools[*].allocatableBytes"}"#)]
    #[kube(printcolumn = r#"{"name":"Reported","type":"date","jsonPath":".status.reportedAt"}"#)]
    pub struct LocalPathNodeSpec {}

    /// One step of work for the agent of one node: the controller creates it, the agent does it
    /// once and reports in the status. The spec does not change.
    #[derive(CustomResource, Serialize, Deserialize, Clone, Debug, PartialEq, JsonSchema)]
    #[kube(group = "local-path-csi.domik.fi", version = "v1alpha1", kind = "LocalCSIAgentOperation")]
    #[kube(status = "LocalCSIAgentOperationStatus", shortname = "agentop")]
    #[kube(doc = "One step of work for the agent of one node, created by the controller.")]
    #[kube(printcolumn = r#"{"name":"Type","type":"string","jsonPath":".spec.type"}"#)]
    #[kube(printcolumn = r#"{"name":"Volume","type":"string","jsonPath":".spec.volume"}"#)]
    #[kube(printcolumn = r#"{"name":"Node","type":"string","jsonPath":".spec.node"}"#)]
    #[kube(printcolumn = r#"{"name":"State","type":"string","jsonPath":".status.state"}"#)]
    #[kube(printcolumn = r#"{"name":"Age","type":"date","jsonPath":".metadata.creationTimestamp"}"#)]
    #[serde(rename_all = "camelCase")]
    pub struct LocalCSIAgentOperationSpec {
        #[serde(rename = "type")]
        pub kind: OperationType,
        /// Node whose agent does the work.
        pub node: String,
        /// The object the work is done for.
        pub client_ref: ClientRef,
        /// The LocalPathVolume the work is about.
        pub volume: String,
        /// `metadata.generation` of the volume the work is for: a volume whose spec has changed
        /// since is not the one the work was asked for.
        pub volume_generation: i64,
        /// What `type: Sync` copies.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub sync: Option<SyncSpec>,
        /// What `type: Copy` copies.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub copy: Option<CopySpec>,
        /// How many parts of the volume travel at a time, when who asked for the work said so;
        /// what the agent is configured with when not given.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[schemars(range(min = 1, max = 64))]
        pub parallelism: Option<u32>,
    }

    /// A request to move volumes and the pods that use them to another node, or to make the
    /// volumes volumes of another StorageClass where they are. The spec does not change;
    /// deleting the object before the volumes are handed over calls the move back.
    #[derive(CustomResource, Serialize, Deserialize, Clone, Debug, PartialEq, JsonSchema)]
    #[kube(group = "local-path-csi.domik.fi", version = "v1alpha1", kind = "LocalVolumeMigration")]
    #[kube(namespaced, status = "LocalVolumeMigrationStatus", shortname = "lvmig")]
    #[kube(
        doc = "A request to move volumes and the pods that use them to another node, or to make the volumes volumes of another StorageClass where they are."
    )]
    #[kube(printcolumn = r#"{"name":"Target","type":"string","jsonPath":".spec['targetNode','targetStorageClass']"}"#)]
    #[kube(printcolumn = r#"{"name":"Phase","type":"string","jsonPath":".status.phase"}"#)]
    #[kube(printcolumn = r#"{"name":"Downtime","type":"integer","jsonPath":".status.downtimeSeconds"}"#)]
    #[kube(printcolumn = r#"{"name":"Message","type":"string","jsonPath":".status.message","priority":1}"#)]
    #[kube(printcolumn = r#"{"name":"Age","type":"date","jsonPath":".metadata.creationTimestamp"}"#)]
    #[serde(rename_all = "camelCase")]
    pub struct LocalVolumeMigrationSpec {
        /// Claims of the namespace to move, or to make claims of another StorageClass. For a move
        /// to a node every claim of this driver that their pods use has to be among them: the
        /// volumes of a pod move together.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        pub claims: Vec<String>,
        /// Pods of the namespace whose claims of this driver to move, instead of `claims`. They
        /// have to run on one node.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[schemars(schema_with = "super::label_selector_schema")]
        pub pod_selector: Option<k8s_openapi::apimachinery::pkg::apis::meta::v1::LabelSelector>,
        /// The node to move the volumes to. This or `targetStorageClass`, one of the two.
        #[serde(default, skip_serializing_if = "String::is_empty")]
        pub target_node: String,
        /// The StorageClass of this driver the volumes are to be of, on the node they are on.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub target_storage_class: Option<String>,
        /// How long the pods may take to let the volumes go once they are evicted: `30s`, `30m`,
        /// `1h`. When they have not, the move is called back. `30m` when not given.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub cutover_timeout: Option<String>,
        /// How many parts of a volume are copied at a time, from 1 to 64. What the agents are
        /// configured with (`transfer.parallelism`) when not given.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[schemars(range(min = 1, max = 64))]
        pub parallelism: Option<u32>,
    }
}

/// Declares a resource as the driver reads and writes it: the one `compiled` describes under the
/// same name, in the API group of the process.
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
            /// Spec based constructor.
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
    /// A volume: a directory in a pool on one node. Named after its PersistentVolume.
    LocalPathVolume,
    LocalPathVolumeSpec,
    LocalPathVolumeStatus
);

resource!(
    /// Storage of one node, reported by its agent. Named after the node.
    #[derive(Default)]
    LocalPathNode,
    LocalPathNodeSpec,
    LocalPathNodeStatus
);

resource!(
    /// One step of work for the agent of one node, created by the controller.
    LocalCSIAgentOperation,
    LocalCSIAgentOperationSpec,
    LocalCSIAgentOperationStatus
);

resource!(
    /// A request to move volumes and the pods that use them to another node.
    LocalVolumeMigration,
    LocalVolumeMigrationSpec,
    LocalVolumeMigrationStatus
);

/// Where a migration is. Each phase is written before what it stands for is done.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, JsonSchema)]
pub enum MigrationPhase {
    /// The target copies the volumes while the pods still run.
    Precopying,
    /// The volumes are sent to the target, their pods are evicted and the last pass runs.
    CuttingOver,
    /// The volumes are handed over; the pods are brought to the target. There is no way back.
    Finishing,
    Succeeded,
    /// The move is called back: the volumes stay on their nodes.
    RollingBack,
    /// Refused, or called back.
    Failed,
    /// A phase a newer controller writes.
    #[serde(other)]
    Unknown,
}

impl MigrationPhase {
    /// Whether the migration is over.
    pub fn finished(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed)
    }
}

/// A volume of a migration, as it was when the migration was admitted.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct MigratedVolume {
    pub claim: String,
    /// The LocalPathVolume.
    pub volume: String,
    #[serde(rename = "volumeUID")]
    pub volume_uid: String,
    /// The node that held the data.
    pub source_node: String,
}

/// What the controller reports about a migration.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct LocalVolumeMigrationStatus {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase: Option<MigrationPhase>,
    /// The volumes, fixed when the migration is admitted. One that is on the target already is
    /// not among them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub volumes: Vec<MigratedVolume>,
    /// What the migration waits for, or why it failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "readable_time")]
    #[schemars(schema_with = "time_schema")]
    pub started_at: Option<Time>,
    /// When the volumes were sent to the target and their pods evicted.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "readable_time")]
    #[schemars(schema_with = "time_schema")]
    pub cutover_started_at: Option<Time>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "readable_time")]
    #[schemars(schema_with = "time_schema")]
    pub completed_at: Option<Time>,
    /// Seconds from the cutover to the handover: how long no node could mount the volumes. The
    /// pods take longer to start again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub downtime_seconds: Option<u64>,
    /// How many times pods of the volumes that came up on another node than the target were
    /// evicted after the handover.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub evictions: u32,
}

fn is_zero(n: &u32) -> bool {
    *n == 0
}

/// The schema of `metav1.LabelSelector`.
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
/// The operations done for one client on one volume at one node are a chain: see
/// [`LocalCSIAgentOperation::chain_open`].
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, JsonSchema)]
pub enum OperationType {
    /// Copies the volume from the node that holds it while nothing there has it mounted, and
    /// seals the copy: the controller may then hand the volume over. A copy an earlier `Copy`
    /// left on the node is where it starts from.
    Sync,
    /// Copies the volume from the node that holds it while pods there go on writing: two
    /// passes, and the copy is kept unsealed for `copy.retainForSeconds` as the start of a
    /// `Sync`. What a pod changes meanwhile the `Sync` brings over.
    Copy,
    /// Stops what the chain it belongs to is doing on the node and removes the copy it made.
    Cancel,
    /// A type a newer controller knows of: this agent leaves the operation alone.
    #[serde(other)]
    Unknown,
}

/// The object an operation is done for, as it was when the operation was created.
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

/// Where a copy comes from.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SyncSpec {
    /// Node that holds the data.
    pub source_node: String,
    /// Pool of the volume on both nodes.
    pub pool: String,
    /// How the copy tells a file that differs; `QuickCheck` when not given.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verify: Option<Verify>,
}

/// How a copy tells a file that differs from the one at the source.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq, JsonSchema)]
pub enum Verify {
    /// By size and time of change: what a copy of a volume nobody writes to needs.
    #[default]
    QuickCheck,
    /// By the contents of every file. A file written through a mapping of it into memory may
    /// change without a new time of change, and a copy taken while a pod wrote may have missed
    /// that: the final copy after such one reads the whole volume on both nodes.
    Checksum,
    /// A way a newer controller knows of: this agent goes by contents.
    #[serde(other)]
    Unknown,
}

/// Where a copy made while the volume is in use comes from, and how long it is kept.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct CopySpec {
    /// Node that holds the data.
    pub source_node: String,
    /// Pool of the volume on both nodes.
    pub pool: String,
    /// How long the copy is kept after it is complete, waiting for the `Sync` of its chain.
    /// The room it takes stays reserved until the chain is closed.
    pub retain_for_seconds: u64,
    /// Of a copy that is made on the node of the data, for a volume that changes its
    /// StorageClass: the volume as it is to be. The copy is made by it, in its pool.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<LocalPathVolumeSpec>,
}

/// What the agent that does an operation reports.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct LocalCSIAgentOperationStatus {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<TransferState>,
    /// Bytes the copy occupies so far, when the pool accounts them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub received_bytes: Option<u64>,
    /// When the agent started on the operation, RFC 3339.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "readable_time")]
    #[schemars(schema_with = "time_schema")]
    pub started_at: Option<Time>,
    /// When the copy was complete, RFC 3339.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "readable_time")]
    #[schemars(schema_with = "time_schema")]
    pub completed_at: Option<Time>,
    /// Why the copy is not being made, or why the last attempt failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// Why the last attempt failed, in a word, where the controller acts on it: see the
    /// `REASON_` constants of an operation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Of a copy that is made as blocks: the snapshot on the node with the data that the copy
    /// equals, its uuid.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    /// Of a copy that is made as blocks: when the whole of it was compared with that snapshot,
    /// RFC 3339.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "readable_time")]
    #[schemars(schema_with = "time_schema")]
    pub verified_at: Option<Time>,
}

/// The reason of an operation whose copy does not fit where it is made: the data is more than
/// the volume it is to be takes.
pub const REASON_NO_ROOM: &str = "NoRoom";
/// The reason of an operation whose copy does not fit where it is made by the number of its
/// files: the filesystem of the copy can hold no more of them.
pub const REASON_NO_FILES: &str = "NoFiles";

/// What an agent can do, as it declares in the report of its node.
pub const CAPABILITY_OPERATIONS: &str = "operations";

/// The agent plans a pass over a volume and gives it out in parts, over several connections.
pub const CAPABILITY_PARTS: &str = "parts";
/// The agent keeps a volume whose description has changed: it follows a `dirMode` that is not
/// the one the volume was made with, and mounts a filesystem with the options of the record.
pub const CAPABILITY_CLASSES: &str = "classes";

impl LocalCSIAgentOperation {
    /// Whether the last attempt at the copy failed because the data does not fit where the copy
    /// is made, by its bytes or by the number of its files.
    pub fn lacks_room(&self) -> bool {
        self.failed_for(REASON_NO_ROOM) || self.out_of_files()
    }

    /// Whether the last attempt at the copy failed because the copy can hold no more files.
    pub fn out_of_files(&self) -> bool {
        self.failed_for(REASON_NO_FILES)
    }

    fn failed_for(&self, reason: &str) -> bool {
        let status = self.status.as_ref();
        status.is_some_and(|status| {
            status.state == Some(TransferState::Failed) && status.reason.as_deref() == Some(reason)
        })
    }

    /// The name of the operation that syncs `volume` at `generation` to `node`. One move of a
    /// volume, and one generation of it, has one: whoever creates it second finds it there.
    pub fn sync_name(volume: &str, generation: i64) -> String {
        format!("{volume}-sync-{generation}")
    }

    /// Whether this is the sync that takes `volume` where it is sent now: the volume has not
    /// changed since the sync was asked for.
    pub fn syncs(&self, volume: &LocalPathVolume) -> bool {
        let spec = &self.spec;
        let source = spec.sync.as_ref().map(|sync| sync.source_node.as_str());
        spec.kind == OperationType::Sync
            && Some(spec.volume.as_str()) == volume.metadata.name.as_deref()
            && Some(spec.volume_generation) == volume.metadata.generation
            && Some(spec.node.as_str()) == volume.destination()
            && source == Some(volume.data_node())
    }

    /// Whether the operation is done for a migration of `volume`: for a client other than the
    /// volume itself, which is the client of the move of a volume that follows its pod.
    pub fn for_migration(&self, volume: &LocalPathVolume) -> bool {
        let client = &self.spec.client_ref;
        client.kind != LocalPathVolume::kind(&()) || Some(client.name.as_str()) != volume.metadata.name.as_deref()
    }

    /// Whether the operation is done for a `LocalVolumeMigration`.
    pub fn of_a_migration(&self) -> bool {
        self.spec.client_ref.kind == LocalVolumeMigration::kind(&())
    }

    /// What the agent last reported, when it was about this operation.
    pub fn state(&self) -> Option<TransferState> {
        self.status.as_ref()?.state
    }

    /// The node the data is copied from: of a `Copy` or a `Sync`.
    pub fn source_node(&self) -> Option<&str> {
        match self.spec.kind {
            OperationType::Copy => self.spec.copy.as_ref().map(|copy| copy.source_node.as_str()),
            OperationType::Sync => self.spec.sync.as_ref().map(|sync| sync.source_node.as_str()),
            OperationType::Cancel | OperationType::Unknown => None,
        }
    }

    /// The volume as it is to be, of a `Copy` made for a volume that changes its StorageClass.
    pub fn description(&self) -> Option<&LocalPathVolumeSpec> {
        self.spec.copy.as_ref().filter(|_| self.spec.kind == OperationType::Copy)?.description.as_ref()
    }

    /// Whether the operation copies a volume on the node that holds it: the data does not leave
    /// its node, the volume changes its StorageClass.
    pub fn in_place(&self) -> bool {
        self.source_node() == Some(self.spec.node.as_str())
    }

    /// Whether this is a `Copy` of `volume` as it is now: the volume has neither changed nor
    /// moved since the copy was asked for, and is not being deleted. A copy on the node of the
    /// data is one only for a volume that changes its StorageClass.
    pub fn copies(&self, volume: &LocalPathVolume) -> bool {
        let spec = &self.spec;
        spec.kind == OperationType::Copy
            && Some(spec.volume.as_str()) == volume.metadata.name.as_deref()
            && Some(spec.volume_generation) == volume.metadata.generation
            && self.source_node() == Some(volume.data_node())
            && (spec.node != volume.data_node() || self.description().is_some())
            && volume.metadata.deletion_timestamp.is_none()
    }

    /// Whether `other` belongs to the same chain: done for the same client, on the same volume,
    /// by the agent of the same node.
    pub fn same_chain(&self, other: &LocalCSIAgentOperation) -> bool {
        self.spec.client_ref.uid == other.spec.client_ref.uid
            && self.spec.volume == other.spec.volume
            && self.spec.node == other.spec.node
    }

    /// Whether the chain of this operation has been told to stop: it has a `Cancel`.
    pub fn cancelled<'a>(&self, all: impl IntoIterator<Item = &'a LocalCSIAgentOperation>) -> bool {
        all.into_iter().any(|other| other.spec.kind == OperationType::Cancel && self.same_chain(other))
    }

    /// Whether the chain of this operation is open. It is closed by a `Sync` that has copied the
    /// volume - from then on the volume counts on that node as sent there or as its own - or by
    /// a `Cancel` that is done. While it is open, the volume is on its way to the node: room for
    /// it is reserved there, whatever has become of the copy.
    pub fn chain_open<'a>(&self, all: impl IntoIterator<Item = &'a LocalCSIAgentOperation>) -> bool {
        let closes = |other: &LocalCSIAgentOperation| match other.spec.kind {
            OperationType::Sync => other.state() == Some(TransferState::Copied),
            OperationType::Cancel => other.state() == Some(TransferState::Completed),
            OperationType::Copy | OperationType::Unknown => false,
        };
        !all.into_iter().any(|other| self.same_chain(other) && closes(other))
    }

    /// Whether this operation reserves room for `volume` on its node: a `Copy` of the volume
    /// whose chain is open.
    pub fn reserves<'a>(&self, volume: &str, all: impl IntoIterator<Item = &'a LocalCSIAgentOperation>) -> bool {
        self.spec.kind == OperationType::Copy && self.spec.volume == volume && self.chain_open(all)
    }

    /// Whether the copy a `Copy` made is still kept at `unix_now`: it is not complete yet, or
    /// was completed less than `retainForSeconds` ago.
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

/// What is written next to the data of a volume: enough to bring the volume back when its
/// LocalPathVolume and PersistentVolume are gone.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Passport {
    pub name: String,
    pub spec: LocalPathVolumeSpec,
    /// How many times the volume had changed its node when this copy was written: of two copies
    /// of one volume the one with the larger number is the newer.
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

/// What of the description of a volume says where and how its data is kept, and what a
/// StorageClass gives a volume.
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
    /// The agent has not created the directory yet.
    Pending,
    /// The directory exists and carries the requested limits.
    Ready,
    /// The directory was there and is gone: the agent does not recreate an empty one.
    Lost,
    /// The directory is there, with its limits, and nothing in the cluster vouches for it: an
    /// agent brought the volume back from the directory, and no pod is given it until an
    /// administrator approves it.
    Orphaned,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct LocalPathVolumeStatus {
    /// Node that holds the data. Written by the controller only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<String>,
    /// Node the volume is published to. Written by the controller only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attached_node: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase: Option<Phase>,
    /// Size the agent has applied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capacity_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub used_bytes: Option<u64>,
    /// Files and directories of the volume, in a pool that counts them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub used_inodes: Option<u64>,
    /// Why the volume is not ready.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// Node whose agent wrote `phase`, `capacityBytes` and `usedBytes`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reported_by: Option<String>,
    /// How many times the volume has changed its node. Written by the controller when it hands
    /// the volume over, and by an agent that brings a volume back from its directory.
    #[serde(default)]
    pub moves: u64,
    /// What is known of the volume, each condition with the generation of the volume it was
    /// seen at. `Ready` is written by the agent of the node that holds the data, with `phase`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(schema_with = "conditions_schema")]
    pub conditions: Vec<Condition>,
    /// The volume as its data is, while that is not what the spec says: the volume changes its
    /// StorageClass, and its data is still kept as before. Written by the controller only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<Described>,
}

/// The condition that tells whether the directory of a volume is there with the limits of its
/// spec. Its reasons are below.
pub const READY: &str = "Ready";
/// The directory is there with the limits of the generation the condition names.
pub const REASON_PROVISIONED: &str = "Provisioned";
/// The pool of the volume is not there or has failed its checks: nothing in it is looked at.
pub const REASON_POOL_NOT_READY: &str = "PoolNotReady";
pub const REASON_INVALID_DIR_MODE: &str = "InvalidDirMode";
/// The volume was handed over to a node whose copy of it was not completed.
pub const REASON_COPY_INCOMPLETE: &str = "CopyIncomplete";
/// The directory was there and is gone.
pub const REASON_DIRECTORY_LOST: &str = "DirectoryLost";
/// An agent brought the volume back from its directory, and no administrator has approved it.
pub const REASON_AWAITING_APPROVAL: &str = "AwaitingApproval";

/// The schema of `metav1.Condition` in a list that is a map by `type`: what `kubectl wait` and
/// server-side apply expect of conditions, and each writer owns the conditions of its types.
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
    /// The node receives other volumes and has not started this one.
    Queued,
    Copying,
    /// The copy is complete and verified: the controller may hand the volume over.
    Copied,
    /// The last attempt failed; the agent tries again.
    Failed,
    /// An operation that copies nothing is done.
    Completed,
    /// A state a newer agent reports: nothing is decided on it.
    #[serde(other)]
    Unknown,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct LocalPathNodeStatus {
    #[serde(default)]
    pub pools: Vec<PoolStatus>,
    /// When the agent wrote this report, RFC 3339. The controller places nothing on a node whose
    /// report is old: its agent is not running.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "readable_time")]
    #[schemars(schema_with = "time_schema")]
    pub reported_at: Option<Time>,
    /// Where the agent serves volumes to the agents of other nodes, `host:port`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transfer_address: Option<String>,
    /// Certificate of the agent, PEM: the agents of two nodes recognise each other by what
    /// their LocalPathNodes say.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transfer_certificate: Option<String>,
    /// What the agent can do: see the `CAPABILITY_` constants. A controller asks nothing of an
    /// agent that has not said it can.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub capabilities: Vec<String>,
}

impl LocalPathNodeStatus {
    /// Seconds since the agent reported, by the clock of the caller; `None` when the node has
    /// never reported or the time is unreadable.
    pub fn report_age(&self, unix_now: u64) -> Option<u64> {
        let reported = self.reported_at.as_ref()?.0.as_second();
        // A report from the future (clocks differ) is as fresh as it gets.
        Some(unix_now.saturating_sub(u64::try_from(reported).ok()?))
    }
}

/// A Unix time as the objects of Kubernetes carry one.
pub fn time(unix_seconds: u64) -> Time {
    let seconds = i64::try_from(unix_seconds).unwrap_or(i64::MAX);
    Time(Timestamp::from_second(seconds).unwrap_or(Timestamp::UNIX_EPOCH))
}

/// RFC 3339 form of a Unix time, the one `kubectl` shows as an age.
pub fn timestamp(unix_seconds: u64) -> String {
    time(unix_seconds).0.to_string()
}

/// Reads a time of a status. One that is no time is read as none: an object with one field
/// spoiled by hand must not become unreadable as a whole, to every watch that carries it.
fn readable_time<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Time>, D::Error> {
    let written = Option::<String>::deserialize(deserializer)?;
    Ok(written.and_then(|written| written.parse::<Timestamp>().ok()).map(Time))
}

fn time_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
    schemars::json_schema!({"type": "string", "format": "date-time", "nullable": true})
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, JsonSchema)]
pub enum PoolState {
    Ready,
    /// The path, or the volume group or its thin pool, does not exist on the node.
    Missing,
    /// The path is not the root of a mounted filesystem.
    NotMountpoint,
    /// The filesystem is mounted without project quota.
    NoQuota,
    /// The pool is there and cannot hold volumes: `message` says why.
    Unusable,
    /// A state a newer agent reports: the pool takes no volumes.
    #[serde(other)]
    Unknown,
}

/// How a pool keeps its volumes.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq, JsonSchema)]
pub enum PoolBackend {
    /// Directories of a filesystem, limited by project quota.
    #[default]
    Directory,
    /// Thin logical volumes of LVM, each with a filesystem of its own.
    ThinLvm,
    /// A way a newer agent knows of.
    #[serde(other)]
    Unknown,
}

impl PoolBackend {
    pub fn is_directory(&self) -> bool {
        *self == Self::Directory
    }
}

/// What a pod is given of a volume.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq, JsonSchema)]
pub enum VolumeMode {
    #[default]
    Filesystem,
    Block,
    /// A mode a newer controller writes.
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
    /// Volumes of the pool are limited by project quota.
    pub quota: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fs_type: Option<String>,
    /// Size of the filesystem.
    pub capacity_bytes: u64,
    /// What volume sizes may add up to: the size of the filesystem times the overcommit ratio.
    /// Zero for a thin pool of LVM that is full: it takes no more volumes.
    pub allocatable_bytes: u64,
    /// Free space of the filesystem right now.
    pub available_bytes: u64,
    /// How the pool keeps its volumes; not written for a pool of directories.
    #[serde(default, skip_serializing_if = "PoolBackend::is_directory")]
    pub backend: PoolBackend,
    /// Why the pool is not `Ready`, when the state does not say it all, or why a pool that is
    /// `Ready` takes no more volumes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

impl LocalPathVolumeSpec {
    /// Limit on the number of files and directories of the volume; zero means unlimited.
    pub fn inode_limit(&self) -> u64 {
        const GIB: u64 = 1 << 30;
        self.size_bytes.div_ceil(GIB).saturating_mul(self.inodes_per_gib)
    }

    /// Permissions of the volume directory, or `None` when `dir_mode` is not an octal mode.
    pub fn mode(&self) -> Option<u32> {
        u32::from_str_radix(&self.dir_mode, 8).ok().filter(|mode| *mode <= 0o7777)
    }

    /// Whether the volume is a block device of its own, with a filesystem of its own or given
    /// to a pod as it is: a volume of a pool that makes one for every volume, not a directory.
    pub fn is_device(&self) -> bool {
        self.fs_type.is_some() || self.volume_mode != VolumeMode::Filesystem
    }

    /// The part of the description a StorageClass gives: see [`Described`].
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

    /// This description with what a StorageClass gives taken from `described`.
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
    /// Node that holds the data: decided by the controller, the requested node until then.
    pub fn data_node(&self) -> &str {
        self.status.as_ref().and_then(|s| s.node.as_deref()).unwrap_or(&self.spec.node)
    }

    /// The condition of this type, when somebody has written one.
    pub fn condition(&self, kind: &str) -> Option<&Condition> {
        self.status.as_ref()?.conditions.iter().find(|condition| condition.type_ == kind)
    }

    pub fn phase(&self) -> Option<Phase> {
        self.status.as_ref().and_then(|s| s.phase)
    }

    /// Whether an agent brought the volume back from a directory and the controller has not
    /// given it a PersistentVolume yet.
    pub fn brought_back(&self) -> bool {
        self.metadata.labels.as_ref().is_some_and(|labels| labels.contains_key(crate::restore_label()))
    }

    /// How many times the volume has changed its node.
    pub fn moves(&self) -> u64 {
        self.status.as_ref().map(|s| s.moves).unwrap_or(0)
    }

    /// The volume as its data is, while the volume changes its StorageClass: what the spec was
    /// before. `None` for a volume whose data is as its spec says.
    pub fn changing(&self) -> Option<&Described> {
        let from = self.status.as_ref()?.from.as_ref()?;
        (*from != self.spec.described()).then_some(from)
    }

    /// The pool that has the data: the one of before while the volume changes its StorageClass.
    pub fn data_pool(&self) -> &str {
        self.changing().map_or(self.spec.pool.as_str(), |from| from.pool.as_str())
    }

    /// The volume as the agent of its node keeps it: with the description its data has, while
    /// that is not the one of the spec.
    pub fn as_kept(&self) -> Cow<'_, Self> {
        match self.changing() {
            Some(from) => Cow::Owned(Self { spec: self.spec.with(from), ..self.clone() }),
            None => Cow::Borrowed(self),
        }
    }

    /// The node the volume is on its way to, when it is not where or what it has to be: sent to
    /// another node than the one of its data, or to another StorageClass on that node.
    pub fn destination(&self) -> Option<&str> {
        Some(self.spec.node.as_str()).filter(|node| *node != self.data_node() || self.changing().is_some())
    }

    /// An operation of the migration that takes the volume where it is sent now, while that
    /// migration is under way. A migration is a client other than the volume itself: its chain on
    /// the node the volume is sent to decides the move, not the pods. It is over when its
    /// `Cancel` is done, or when its `Sync` has copied an earlier generation of the volume: the
    /// volume has been sent somewhere since.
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

    /// The patch that takes the finalizer of the driver off the volume and lets it go; `None`
    /// when the volume does not carry it.
    ///
    /// A JSON patch that names the finalizer by its place in the list and holds only while that
    /// place has it. A list written back as a whole would drop a finalizer somebody added
    /// between the read and the write; this patch fails instead, and whoever sent it reads the
    /// volume again.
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

/// The CustomResourceDefinitions of the driver in the API group of this process, as
/// `(file name, JSON document)`. JSON is YAML: `kubectl apply` takes the files as they are, and the
/// chart renders the ones in its `files/crds/` with the group of its values.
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

/// A definition `kube` built, moved to `group`.
fn in_group(mut crd: CustomResourceDefinition, group: &str) -> CustomResourceDefinition {
    crd.metadata.name = Some(format!("{}.{group}", crd.spec.names.plural));
    crd.spec.group = group.to_string();
    // The chart carries the definitions as templates, and helm deletes what a release made:
    // without this an uninstall would take every LocalPathVolume with the definition, and an
    // agent removes the data of a volume that is deleted.
    crd.metadata.annotations = Some([("helm.sh/resource-policy".to_string(), "keep".to_string())].into());
    crd
}

fn volume_crd(group: &str) -> CustomResourceDefinition {
    in_group(compiled::LocalPathVolume::crd(), group)
}

fn node_crd(group: &str) -> CustomResourceDefinition {
    in_group(compiled::LocalPathNode::crd(), group)
}

/// The definition of operations: their spec cannot be changed once written.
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

/// The definition of migrations: their spec cannot be changed once written, and names either
/// claims or pods.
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

/// Operations as a controller would write them, for the tests of every module.
#[cfg(test)]
pub(crate) mod testing {
    use super::*;

    /// An operation `name` of `kind`, done by `node` for the client with `client_uid` on
    /// `volume` at `generation`, copying from `source`.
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

    /// `operation` as its agent reported it: in `state`, completed at `completed_at`.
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

    /// `kubectl wait --for=condition=...` and server-side apply go by this: a list that is a map
    /// by `type`, of conditions in the shape of `metav1.Condition`.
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
        // Null, as a merge patch leaves a field that is taken back.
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
        // A time that is none cannot be held any more: it is lost when the object is read.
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
        // Released already: nothing to send.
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
        // Sent to node b, called back and sent to node b again: the spec has changed twice.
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

        /// Volume `pv-1` at generation 3, with its data on node `a`.
        fn volume() -> LocalPathVolume {
            let spec = serde_json::json!({"pool": "default", "sizeBytes": 1, "node": "a", "dirMode": "0770"});
            let mut volume = LocalPathVolume::new("pv-1", serde_json::from_value(spec).unwrap());
            volume.metadata.generation = Some(3);
            volume.status = Some(LocalPathVolumeStatus { node: Some("a".into()), ..Default::default() });
            volume
        }

        #[test]
        fn volume_is_migrated_while_a_chain_of_another_client_to_where_it_is_sent_is_under_way() {
            // Sent to node b by the migration: generation 4.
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

        /// The volume of the tests, sent to pool `fast` of its node: fenced, its data as before.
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

            // Handed over or called back: the record of before is gone, or says what the spec says.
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

            // Fenced, the volume is the migration's by the last pass on its own node.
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
            // Of other chains: another client, another volume, another node.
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
