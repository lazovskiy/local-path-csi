//! The store where the controller keeps volumes: custom resources in the cluster, a map in memory
//! in tests.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::hash::Hash;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{StreamExt, TryStreamExt};
use http::StatusCode;
use k8s_openapi::api::core::v1::{Node, PersistentVolume, Pod};
use k8s_openapi::api::storage::v1::VolumeAttachment;
use kube::Resource;
use kube::api::{Api, DeleteParams, ListParams, Patch, PatchParams, PostParams};
use kube::runtime::reflector::store::Writer;
use kube::runtime::reflector::{self, ObjectRef, reflector};
use kube::runtime::{WatchStreamExt, watcher};
use serde::de::DeserializeOwned;
use serde_json::json;
use tokio::time::Instant;

use crate::{api, sightings};

/// Why the store could not do what it was asked. The caller reacts differently to each kind: see
/// `From<StoreError>` for the answer to a CSI call.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// The API server answered with a refusal. `code` is the HTTP status of the answer.
    #[error("{reason} ({}): {message}", .code.as_u16())]
    Refused { code: StatusCode, reason: String, message: String },
    /// The request did not reach the API server, or its answer could not be read.
    #[error(transparent)]
    Client(kube::Error),
    /// The write succeeded, but the watch did not show it in time. The next read may return data
    /// that is older than the write.
    #[error("volume {volume} is written, but the watch has not shown that for {waited:?}")]
    NotShown { volume: String, waited: Duration },
    /// A conditional write was asked for a volume that has no resource version to use as the
    /// condition.
    #[error("volume {volume} was read without a resource version")]
    Unversioned { volume: String },
    #[error("volume without a name")]
    Unnamed,
}

impl From<kube::Error> for StoreError {
    fn from(error: kube::Error) -> Self {
        match error {
            kube::Error::Api(status) => match StatusCode::from_u16(status.code) {
                Ok(code) => Self::Refused { code, reason: status.reason.clone(), message: status.message.clone() },
                // The code is not an HTTP status: the answer cannot be read.
                Err(_) => Self::Client(kube::Error::Api(status)),
            },
            other => Self::Client(other),
        }
    }
}

/// Read access to the volumes and the nodes. Every reader needs it, and the metrics page needs
/// nothing else.
pub trait Inventory: Send + Sync + 'static {
    fn volume(&self, name: &str) -> impl Future<Output = Result<Option<api::LocalPathVolume>, StoreError>> + Send;
    fn volumes(&self) -> impl Future<Output = Result<Vec<api::LocalPathVolume>, StoreError>> + Send;
    fn node(&self, name: &str) -> impl Future<Output = Result<Option<api::LocalPathNode>, StoreError>> + Send;
    fn nodes(&self) -> impl Future<Output = Result<Vec<api::LocalPathNode>, StoreError>> + Send;
}

/// The decisions of the controller about a volume.
pub trait Volumes: Send + Sync + 'static {
    /// Creates the volume with the data finalizer. The agent of `spec.node` then creates its data.
    /// If a volume with this name already exists, it is left as it is and the call fails.
    fn create_volume(
        &self,
        name: &str,
        spec: api::LocalPathVolumeSpec,
    ) -> impl Future<Output = Result<(), StoreError>> + Send;
    /// Records the node that holds the data of the volume, in `status.node`.
    fn set_data_node(&self, name: &str, node: &str) -> impl Future<Output = Result<(), StoreError>> + Send;
    /// Requests the deletion of the volume. Succeeds when the volume does not exist.
    fn delete_volume(&self, name: &str) -> impl Future<Output = Result<(), StoreError>> + Send;
    /// Removes the finalizer from a volume that is marked for deletion, so that it is deleted
    /// although no agent has removed its data.
    fn release_volume(&self, name: &str) -> impl Future<Output = Result<(), StoreError>> + Send;
    /// Sets the size that the volume must have, in `spec.sizeBytes`. Like the methods below, it
    /// changes the volume only if nothing has changed it since `volume` was read, and returns
    /// `false` otherwise. This way two calls that decide about one volume cannot undo each other.
    fn set_size(
        &self,
        volume: &api::LocalPathVolume,
        size_bytes: u64,
    ) -> impl Future<Output = Result<bool, StoreError>> + Send;
    /// Sets `spec.node` to `node`: the volume starts to move there, and the agent of `node` starts
    /// to copy its data.
    fn set_target(
        &self,
        volume: &api::LocalPathVolume,
        node: &str,
    ) -> impl Future<Output = Result<bool, StoreError>> + Send;
    /// Replaces the whole spec of the volume with `spec`. A field that the volume has and `spec`
    /// does not have is removed.
    fn set_description(
        &self,
        volume: &api::LocalPathVolume,
        spec: &api::LocalPathVolumeSpec,
    ) -> impl Future<Output = Result<bool, StoreError>> + Send;
    /// Sets `status.from`: how the data of the volume is kept, for the time when that differs from
    /// its spec. `None` clears the field.
    fn set_from(
        &self,
        volume: &api::LocalPathVolume,
        from: Option<&api::Described>,
    ) -> impl Future<Output = Result<bool, StoreError>> + Send;
    /// Hands the volume over to `node`, which has a complete copy. From now on the data is on
    /// `node` and is kept as the spec says.
    fn commit_move(
        &self,
        volume: &api::LocalPathVolume,
        node: &str,
    ) -> impl Future<Output = Result<bool, StoreError>> + Send;
    /// Records that the volume is published to `node`, in `status.attachedNode`.
    fn attach(
        &self,
        volume: &api::LocalPathVolume,
        node: &str,
    ) -> impl Future<Output = Result<bool, StoreError>> + Send;
    /// Records that the volume is published to no node.
    fn detach(&self, volume: &api::LocalPathVolume) -> impl Future<Output = Result<bool, StoreError>> + Send;
    /// Records the node that holds the data of a volume that is not new. Unlike `set_data_node`, it
    /// is conditional: it must not undo a hand over that happened after `volume` was read.
    fn record_data_node(
        &self,
        volume: &api::LocalPathVolume,
        node: &str,
    ) -> impl Future<Output = Result<bool, StoreError>> + Send;
}

/// What the rest of the cluster knows: its Nodes, its claims, and whether something waits for a
/// volume.
pub trait Cluster: Send + Sync + 'static {
    /// Returns whether something waits for the volume on `node`: the cluster wants the volume
    /// attached there, and a pod that uses its claim is bound to `node` and is alive. The pods are
    /// checked too, because Kubernetes removes an attachment only after the running attach call has
    /// timed out, minutes after its pod is deleted. The pods show the change immediately.
    fn attachment_wanted(&self, volume: &str, node: &str) -> impl Future<Output = Result<bool, StoreError>> + Send;
    /// Returns whether the cluster has a Node with this name.
    fn node_exists(&self, name: &str) -> impl Future<Output = Result<bool, StoreError>> + Send;
    /// Returns the StorageClass of a PersistentVolumeClaim. `None` when the claim does not exist or
    /// names no StorageClass.
    fn claim_storage_class(
        &self,
        namespace: &str,
        name: &str,
    ) -> impl Future<Output = Result<Option<String>, StoreError>> + Send;
    /// Returns the name of the PersistentVolume that a PersistentVolumeClaim is bound to.
    fn claim_volume(
        &self,
        namespace: &str,
        name: &str,
    ) -> impl Future<Output = Result<Option<String>, StoreError>> + Send;
}

/// The work that the controller gives to the agents.
pub trait Operations: Send + Sync + 'static {
    /// Returns all operations.
    fn operations(&self) -> impl Future<Output = Result<Vec<api::LocalCSIAgentOperation>, StoreError>> + Send;
    /// Creates the operation. If an operation with this name already exists, the call succeeds: the
    /// name says what the operation is for. Returns when the next read shows the operation.
    fn create_operation(
        &self,
        operation: &api::LocalCSIAgentOperation,
    ) -> impl Future<Output = Result<(), StoreError>> + Send;
    /// Deletes the operation. Succeeds when the operation does not exist.
    fn delete_operation(&self, name: &str) -> impl Future<Output = Result<(), StoreError>> + Send;
}

/// The result of an eviction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Eviction {
    /// The pod is being deleted, or it did not exist.
    Evicted,
    /// The API server refused the eviction for now, in most cases because of a PodDisruptionBudget.
    /// The string is the message of the API server.
    Refused(String),
}

/// Migrations and the pods that they move. The migration loop works with this.
pub trait Migrations: Send + Sync + 'static {
    /// Returns all migrations.
    fn migrations(&self) -> impl Future<Output = Result<Vec<api::LocalVolumeMigration>, StoreError>> + Send;
    /// Writes the status of the migration, unless the migration has changed since it was read.
    /// Returns `true` when the next read shows the write, and `false` when another write came
    /// first.
    fn set_migration_status(
        &self,
        migration: &api::LocalVolumeMigration,
        status: &api::LocalVolumeMigrationStatus,
    ) -> impl Future<Output = Result<bool, StoreError>> + Send;
    /// Returns the pods of a namespace.
    fn pods(
        &self,
        namespace: &str,
    ) -> impl Future<Output = Result<Vec<k8s_openapi::api::core::v1::Pod>, StoreError>> + Send;
    /// Evicts the pod through the Eviction API, which respects PodDisruptionBudgets. With `dry_run`
    /// it only asks whether the eviction would be allowed.
    fn evict(
        &self,
        namespace: &str,
        pod: &str,
        dry_run: bool,
    ) -> impl Future<Output = Result<Eviction, StoreError>> + Send;
    /// Returns whether the cluster has the Node and pods can be scheduled to it.
    fn schedulable(&self, node: &str) -> impl Future<Output = Result<bool, StoreError>> + Send;
    /// Returns the PersistentVolume of this driver with this name, from the cache of the watch.
    fn persistent_volume(
        &self,
        name: &str,
    ) -> impl Future<Output = Result<Option<PersistentVolume>, StoreError>> + Send;
    /// Returns the StorageClass with this name, whatever its provisioner is.
    fn storage_class(&self, name: &str) -> impl Future<Output = Result<Option<StorageClass>, StoreError>> + Send;
}

/// The fields of a StorageClass that describe a volume.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StorageClass {
    pub provisioner: String,
    pub parameters: BTreeMap<String, String>,
    pub mount_options: Vec<String>,
}

/// Returns the merge patch that changes the spec of a volume from `old` to `new`. It sets every
/// field of `new`, and sets to `null` the fields that `old` has and `new` leaves out, which removes
/// them.
fn description_patch(old: &api::LocalPathVolumeSpec, new: &api::LocalPathVolumeSpec) -> serde_json::Value {
    let (old, mut new) = (json!(old), json!(new));
    if let (Some(old), Some(new)) = (old.as_object(), new.as_object_mut()) {
        for field in old.keys() {
            new.entry(field.clone()).or_insert(serde_json::Value::Null);
        }
    }
    json!({"spec": new})
}

/// The fields of a Node of the cluster that the placement of volumes uses.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClusterNode {
    pub name: String,
    /// Pods cannot be scheduled to the node: `spec.unschedulable`.
    pub closed: bool,
    /// The volumes whose label the node has.
    pub volumes: BTreeSet<String>,
    /// The volumes whose label key the node has with a value that no PersistentVolume requires.
    pub mislabelled: BTreeSet<String>,
}

/// A pod that mounts volumes of this driver and has not finished: the fields that the placement of
/// the volumes uses.
#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Claimant {
    pub namespace: String,
    pub name: String,
    /// The node the pod is bound to.
    pub node: Option<String>,
    /// The scheduler found no node for the pod.
    pub unschedulable: bool,
    /// The volumes that its claims are bound to.
    pub volumes: Vec<String>,
}

/// Where the pods of the volumes may be scheduled: the node labels of volumes, and the data that
/// decides them.
pub trait Placement: Send + Sync + 'static {
    /// Returns the Nodes of the cluster with the volume labels that they have, from the cache of
    /// the watch.
    fn cluster_nodes(&self) -> impl Future<Output = Result<Vec<ClusterNode>, StoreError>> + Send;
    /// Adds the labels of the volumes in `add` to `node` and removes the labels of the volumes in
    /// `remove`. Succeeds when the node does not exist.
    fn label_node(
        &self,
        node: &str,
        add: &[String],
        remove: &[String],
    ) -> impl Future<Output = Result<(), StoreError>> + Send;
    /// Returns the attachments of this driver that the cluster wants, as `(volume, node)`.
    fn attachments(&self) -> impl Future<Output = Result<Vec<(String, String)>, StoreError>> + Send;
    /// Returns the pods that mount volumes of this driver and have not finished, from the cache of
    /// the watch, sorted by namespace and name.
    fn claimants(&self) -> impl Future<Output = Result<Vec<Claimant>, StoreError>> + Send;
    /// Returns whether the API server has the volume now. It does not use the cache, because
    /// another replica may have created the volume a moment ago.
    fn volume_exists(&self, name: &str) -> impl Future<Output = Result<bool, StoreError>> + Send;
    /// Returns when something that placement depends on has changed since the last call.
    fn placement_changed(&self) -> impl Future<Output = ()> + Send;
}

/// `Inventory`, `Volumes`, `Cluster`, `Operations` and `Placement` together: what the CSI
/// controller works with.
pub trait Store: Inventory + Volumes + Cluster + Operations + Placement {}

impl<T: Inventory + Volumes + Cluster + Operations + Placement> Store for T {}

/// Returns the names of the claims of its namespace that a pod mounts: the claims it names, and the
/// claims that are created for it from a template.
pub fn pod_claims(pod: &Pod) -> Vec<String> {
    let pod_name = pod.metadata.name.as_deref().unwrap_or_default();
    let volumes = pod.spec.iter().flat_map(|spec| spec.volumes.iter().flatten());
    volumes
        .filter_map(|volume| match (&volume.persistent_volume_claim, &volume.ephemeral) {
            (Some(source), _) => Some(source.claim_name.clone()),
            // The claim of a generic ephemeral volume has the name `<pod>-<volume>`.
            (None, Some(_)) => Some(format!("{pod_name}-{}", volume.name)),
            _ => None,
        })
        .collect()
}

/// Returns whether the pod runs or is going to run: it has not finished and is not being deleted.
fn pod_alive(pod: &Pod) -> bool {
    let phase = pod.status.as_ref().and_then(|status| status.phase.as_deref());
    pod.metadata.deletion_timestamp.is_none() && !matches!(phase, Some("Succeeded" | "Failed"))
}

/// Returns whether `pod` is alive and mounts the claim `claim` of its namespace.
pub fn pod_waits_for(pod: &Pod, claim: &str) -> bool {
    pod_alive(pod) && pod_claims(pod).iter().any(|mounted| mounted == claim)
}

/// Returns the fields of `pod` that placement uses. Returns `None` for a pod that is not alive or
/// mounts no volume of this driver. `bound` returns the volume that a claim, given by namespace and
/// name, is bound to.
pub fn claimant(pod: &Pod, bound: impl Fn(&str, &str) -> Option<String>) -> Option<Claimant> {
    let namespace = pod.metadata.namespace.as_deref().unwrap_or_default();
    let volumes: Vec<String> = pod_claims(pod).iter().filter_map(|claim| bound(namespace, claim)).collect();
    if volumes.is_empty() || !pod_alive(pod) {
        return None;
    }
    let node = pod.spec.as_ref().and_then(|spec| spec.node_name.clone()).filter(|node| !node.is_empty());
    let conditions = pod.status.iter().flat_map(|status| status.conditions.iter().flatten());
    let refused = conditions.into_iter().any(|condition| {
        condition.type_ == POD_SCHEDULED
            && condition.status == "False"
            && condition.reason.as_deref() == Some("Unschedulable")
    });
    Some(Claimant {
        namespace: namespace.to_string(),
        name: pod.metadata.name.clone().unwrap_or_default(),
        unschedulable: node.is_none() && refused,
        node,
        volumes,
    })
}

/// The pod condition that the scheduler writes: whether it has found a node for the pod.
const POD_SCHEDULED: &str = "PodScheduled";

/// The data that the watches of the controller have received. Every read of a volume or a node
/// reads from here and sends no request.
pub struct Caches {
    pub volumes: reflector::Store<api::LocalPathVolume>,
    pub nodes: reflector::Store<api::LocalPathNode>,
    /// Only the attachments of this driver.
    pub attachments: reflector::Store<VolumeAttachment>,
    pub operations: reflector::Store<api::LocalCSIAgentOperation>,
    pub migrations: reflector::Store<api::LocalVolumeMigration>,
    /// Only the PersistentVolumes of this driver.
    pub persistent_volumes: reflector::Store<PersistentVolume>,
    /// The Nodes of the cluster. Each is reduced to its name, whether pods can be scheduled to it,
    /// and the node labels of volumes.
    pub cluster_nodes: reflector::Store<Node>,
    /// The pods of the cluster that mount claims. Each is reduced to its name, its claims, its node
    /// and what the scheduler says about it.
    pub pods: reflector::Store<Pod>,
    /// When the agent of each node was last seen to report.
    sightings: Arc<sightings::Sightings>,
    /// Notified when a watch that placement depends on has received something.
    changed: Arc<tokio::sync::Notify>,
}

/// The writers that fill the caches. The watches of `KubeStore::start` use them, or a test does.
pub struct Feeds {
    pub volumes: Writer<api::LocalPathVolume>,
    pub nodes: Writer<api::LocalPathNode>,
    pub attachments: Writer<VolumeAttachment>,
    pub operations: Writer<api::LocalCSIAgentOperation>,
    pub migrations: Writer<api::LocalVolumeMigration>,
    pub persistent_volumes: Writer<PersistentVolume>,
    pub cluster_nodes: Writer<Node>,
    pub pods: Writer<Pod>,
    /// Is told about every `LocalPathNode` before the node is put into the cache.
    pub sightings: Arc<sightings::Sightings>,
    /// Must be notified about every change that placement depends on.
    pub changed: Arc<tokio::sync::Notify>,
}

pub fn caches() -> (Caches, Feeds) {
    let (volumes, volume_feed) = reflector::store();
    let (nodes, node_feed) = reflector::store();
    let (attachments, attachment_feed) = reflector::store();
    let (operations, operation_feed) = reflector::store();
    let (migrations, migration_feed) = reflector::store();
    let (persistent_volumes, persistent_volume_feed) = reflector::store();
    let (cluster_nodes, cluster_node_feed) = reflector::store();
    let (pods, pod_feed) = reflector::store();
    let sightings = Arc::new(sightings::Sightings::default());
    let changed = Arc::new(tokio::sync::Notify::new());
    let feeds = Feeds {
        volumes: volume_feed,
        nodes: node_feed,
        attachments: attachment_feed,
        operations: operation_feed,
        migrations: migration_feed,
        persistent_volumes: persistent_volume_feed,
        cluster_nodes: cluster_node_feed,
        pods: pod_feed,
        sightings: sightings.clone(),
        changed: changed.clone(),
    };
    let caches = Caches {
        volumes,
        nodes,
        attachments,
        operations,
        migrations,
        persistent_volumes,
        cluster_nodes,
        pods,
        sightings,
        changed,
    };
    (caches, feeds)
}

/// Reduces a Node to the fields that placement uses: its name, whether pods can be scheduled to it,
/// and the node labels of volumes. The rest of a Node, such as its images and its conditions, is
/// most of the object and changes all the time.
pub fn trimmed(node: &mut Node) {
    let prefix = crate::placement_prefix();
    let labels = node.metadata.labels.take().unwrap_or_default();
    let ours = labels.into_iter().filter(|(key, _)| key.starts_with(prefix)).collect();
    let unschedulable = node.spec.as_ref().and_then(|spec| spec.unschedulable);
    let metadata = std::mem::take(&mut node.metadata);
    *node = Node::default();
    node.metadata.name = metadata.name;
    node.metadata.uid = metadata.uid;
    node.metadata.resource_version = metadata.resource_version;
    node.metadata.labels = Some(ours);
    node.spec = Some(k8s_openapi::api::core::v1::NodeSpec { unschedulable, ..Default::default() });
}

/// Reduces a Pod to the fields that placement uses: its name, the claims it mounts, the node it is
/// bound to, whether it has finished or is being deleted, and whether the scheduler has found a
/// node for it. The rest of a Pod, such as its containers and their state, is most of the object.
pub fn trimmed_pod(pod: &mut Pod) {
    use k8s_openapi::api::core::v1::{PodCondition, PodSpec, PodStatus, Volume};
    let metadata = std::mem::take(&mut pod.metadata);
    let spec = pod.spec.take().unwrap_or_default();
    let status = pod.status.take().unwrap_or_default();
    let claims = spec.volumes.into_iter().flatten().filter_map(|volume| {
        let ephemeral = volume.ephemeral.map(|_| Default::default());
        let claim = volume.persistent_volume_claim;
        let mounts = claim.is_some() || ephemeral.is_some();
        mounts.then(|| Volume { name: volume.name, persistent_volume_claim: claim, ephemeral, ..Default::default() })
    });
    let scheduled = status.conditions.into_iter().flatten().filter(|condition| condition.type_ == POD_SCHEDULED);
    let scheduled = scheduled.map(|condition| PodCondition {
        type_: condition.type_,
        status: condition.status,
        reason: condition.reason,
        ..Default::default()
    });
    *pod = Pod::default();
    pod.metadata.name = metadata.name;
    pod.metadata.namespace = metadata.namespace;
    pod.metadata.uid = metadata.uid;
    pod.metadata.resource_version = metadata.resource_version;
    pod.metadata.deletion_timestamp = metadata.deletion_timestamp;
    pod.spec = Some(PodSpec { node_name: spec.node_name, volumes: Some(claims.collect()), ..Default::default() });
    pod.status = Some(PodStatus { phase: status.phase, conditions: Some(scheduled.collect()), ..Default::default() });
}

/// Starts a task that watches the objects of `api` that `config` selects and writes them into the
/// cache behind `feed`, until the process stops. `trim` reduces each object first. Only the objects
/// that `kept` accepts are stored. `seen` is called with each event before the cache has it.
fn follow<K>(
    api: Api<K>,
    config: watcher::Config,
    feed: Writer<K>,
    what: &'static str,
    trim: fn(&mut K),
    kept: fn(&K) -> bool,
    seen: impl Fn(&watcher::Event<K>) + Send + 'static,
) where
    K: Resource + Clone + DeserializeOwned + fmt::Debug + Send + Sync + 'static,
    K::DynamicType: Eq + Hash + Clone + Default + Send + Sync,
{
    tokio::spawn(async move {
        let events = watcher(api, config).default_backoff();
        // `managedFields`, the record of who wrote which field, is a large part of an object, and
        // nothing here reads it.
        let events = events.modify(move |object| {
            object.meta_mut().managed_fields = None;
            trim(object);
        });
        let events = events.try_filter(move |event| {
            std::future::ready(match event {
                watcher::Event::Apply(object) | watcher::Event::InitApply(object) | watcher::Event::Delete(object) => {
                    kept(object)
                }
                watcher::Event::Init | watcher::Event::InitDone => true,
            })
        });
        let events = events.inspect_ok(seen);
        let mut events = std::pin::pin!(reflector(feed, events));
        while let Some(event) = events.next().await {
            if let Err(e) = event {
                tracing::warn!(error = %e, "watch of {what} failed, retrying");
            }
        }
    });
}

/// Returns whether a cache that holds a volume at resource version `cached` has caught up with a
/// write that left the volume at version `written`. Versions grow with every change in the cluster.
/// A version that is not a number can only be compared for equality.
fn caught_up(cached: Option<&str>, written: Option<&str>) -> bool {
    match (cached, written) {
        (Some(cached), Some(written)) => match (cached.parse::<u64>(), written.parse::<u64>()) {
            (Ok(cached), Ok(written)) => cached >= written,
            _ => cached == written,
        },
        _ => false,
    }
}

/// Volumes and nodes as custom resources. Reads come from the caches of the watches, and writes go
/// to the API server.
///
/// A call reads, decides and writes, and the next call must read what the previous call wrote: for
/// example, the free space of a pool is counted from the volumes that are read. So a write returns
/// only when the cache shows it.
pub struct KubeStore {
    client: kube::Client,
    volumes: Api<api::LocalPathVolume>,
    caches: Caches,
    /// How long a write waits until the watch shows it.
    shown_within: Duration,
    /// How long a write that lost to another write waits until the watch shows that other write.
    moved_within: Duration,
    /// Notified about every change of a volume, a PersistentVolume or a migration.
    objects: Arc<tokio::sync::Notify>,
}

/// The data that `objects` needs to keep the claims and the PersistentVolumes consistent with the
/// volumes: the caches, and `changed`, which is notified when one of them has changed.
pub struct Watched {
    pub volumes: reflector::Store<api::LocalPathVolume>,
    /// Only the PersistentVolumes of this driver.
    pub persistent_volumes: reflector::Store<PersistentVolume>,
    pub migrations: reflector::Store<api::LocalVolumeMigration>,
    pub changed: Arc<tokio::sync::Notify>,
}

impl KubeStore {
    pub fn new(client: kube::Client, caches: Caches) -> Self {
        Self {
            volumes: Api::all(client.clone()),
            client,
            caches,
            shown_within: Duration::from_secs(5),
            moved_within: Duration::from_secs(1),
            objects: Arc::default(),
        }
    }

    pub fn watched(&self) -> Watched {
        Watched {
            volumes: self.caches.volumes.clone(),
            persistent_volumes: self.caches.persistent_volumes.clone(),
            migrations: self.caches.migrations.clone(),
            changed: self.objects.clone(),
        }
    }

    pub fn with_patience(mut self, shown_within: Duration, moved_within: Duration) -> Self {
        (self.shown_within, self.moved_within) = (shown_within, moved_within);
        self
    }

    /// Starts the watches and returns when each of them has listed the objects that exist.
    pub async fn start(client: kube::Client) -> Self {
        let (caches, feeds) = caches();
        let all = watcher::Config::default;
        // Placement depends on most of the watched objects: it runs again when any of them has
        // changed.
        let changed = feeds.changed;
        fn tells<K>(changed: &Arc<tokio::sync::Notify>) -> impl Fn(&watcher::Event<K>) + Send + 'static {
            let changed = changed.clone();
            move |_| changed.notify_one()
        }
        // The labels and the requested PersistentVolumes, see `objects`, depend on fewer of them.
        let objects = Arc::new(tokio::sync::Notify::new());
        fn and<K>(
            first: impl Fn(&watcher::Event<K>) + Send + 'static,
            objects: &Arc<tokio::sync::Notify>,
        ) -> impl Fn(&watcher::Event<K>) + Send + 'static {
            let objects = objects.clone();
            move |event| {
                first(event);
                objects.notify_one();
            }
        }
        let volumes = Api::<api::LocalPathVolume>::all(client.clone());
        follow(volumes, all(), feeds.volumes, "LocalPathVolumes", |_| {}, |_| true, and(tells(&changed), &objects));
        let sightings = feeds.sightings;
        let report = move |event: &watcher::Event<api::LocalPathNode>| match event {
            watcher::Event::Apply(node) | watcher::Event::InitApply(node) => {
                sightings.observe(node, Instant::now().into_std(), crate::unix_now());
            }
            watcher::Event::Delete(node) => sightings.forget(node.metadata.name.as_deref().unwrap_or_default()),
            watcher::Event::Init | watcher::Event::InitDone => {}
        };
        let nodes = Api::<api::LocalPathNode>::all(client.clone());
        follow(nodes, all(), feeds.nodes, "LocalPathNodes", |_| {}, |_| true, report);
        // The watch returns the attachments of every driver of the cluster. Only the ones of this
        // driver are kept.
        let own = |attachment: &VolumeAttachment| attachment.spec.attacher == crate::driver_name();
        let attachments = Api::<VolumeAttachment>::all(client.clone());
        follow(attachments, all(), feeds.attachments, "VolumeAttachments", |_| {}, own, tells(&changed));
        let operations = Api::<api::LocalCSIAgentOperation>::all(client.clone());
        follow(operations, all(), feeds.operations, "LocalCSIAgentOperations", |_| {}, |_| true, tells(&changed));
        let migrations = Api::<api::LocalVolumeMigration>::all(client.clone());
        follow(migrations, all(), feeds.migrations, "LocalVolumeMigrations", |_| {}, |_| true, and(|_| {}, &objects));
        let ours = |volume: &PersistentVolume| {
            let csi = volume.spec.as_ref().and_then(|spec| spec.csi.as_ref());
            csi.is_some_and(|csi| csi.driver == crate::driver_name())
        };
        let persistent_volumes = Api::<PersistentVolume>::all(client.clone());
        follow(
            persistent_volumes,
            all(),
            feeds.persistent_volumes,
            "PersistentVolumes",
            |_| {},
            ours,
            and(tells(&changed), &objects),
        );
        let cluster_nodes = Api::<Node>::all(client.clone());
        follow(cluster_nodes, all(), feeds.cluster_nodes, "Nodes", trimmed, |_| true, tells(&changed));
        // The watch covers the pods of every namespace, and the pods that mount claims are kept.
        // Which of them mount volumes of this driver is found from their claims later. A pod never
        // changes the claims it mounts.
        let mounts = |pod: &Pod| !pod_claims(pod).is_empty();
        let pods = Api::<Pod>::all(client.clone());
        follow(pods, all(), feeds.pods, "Pods", trimmed_pod, mounts, tells(&changed));
        // The writers live in tasks that never end, so these waits do not fail.
        let _ = caches.volumes.wait_until_ready().await;
        let _ = caches.nodes.wait_until_ready().await;
        let _ = caches.attachments.wait_until_ready().await;
        let _ = caches.operations.wait_until_ready().await;
        let _ = caches.migrations.wait_until_ready().await;
        let _ = caches.persistent_volumes.wait_until_ready().await;
        let _ = caches.cluster_nodes.wait_until_ready().await;
        let _ = caches.pods.wait_until_ready().await;
        Self { objects, ..Self::new(client, caches) }
    }

    /// Returns the node with the time of its report replaced by the time when this process saw the
    /// report change, by the clock of this process. The agent wrote the time by the clock of its
    /// node, and code that asks how old a report is must not compare the two clocks.
    fn as_seen(&self, node: &api::LocalPathNode) -> api::LocalPathNode {
        let mut node = node.clone();
        let name = node.metadata.name.as_deref().unwrap_or_default();
        let age = self.caches.sightings.age(name, Instant::now().into_std());
        if let Some(status) = node.status.as_mut() {
            status.reported_at = age.map(|age| crate::api::time(crate::unix_now().saturating_sub(age)));
        }
        node
    }

    fn cached(&self, name: &str) -> Option<Arc<api::LocalPathVolume>> {
        self.caches.volumes.get(&ObjectRef::new(name))
    }

    /// Waits until the cache holds a volume that `seen` accepts, for at most `within`. Returns
    /// whether that happened in time.
    async fn until_cached(
        &self,
        name: &str,
        within: Duration,
        seen: impl Fn(Option<&api::LocalPathVolume>) -> bool,
    ) -> bool {
        let deadline = Instant::now() + within;
        loop {
            if seen(self.cached(name).as_deref()) {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Returns when the cache shows the write that left the volume as `written`. Fails with
    /// `NotShown` when that takes longer than `shown_within`.
    async fn shown(&self, written: &api::LocalPathVolume, write: Write) -> Result<(), StoreError> {
        let name = written.metadata.name.as_deref().unwrap_or_default();
        let version = written.metadata.resource_version.as_deref();
        let seen = |cached: Option<&api::LocalPathVolume>| match cached {
            Some(cached) => caught_up(cached.metadata.resource_version.as_deref(), version),
            // The volume existed before the write and is not in the cache now: it was deleted after
            // the write, so the cache is past the write.
            None => matches!(write, Write::Change),
        };
        if self.until_cached(name, self.shown_within, seen).await {
            return Ok(());
        }
        Err(StoreError::NotShown { volume: name.to_string(), waited: self.shown_within })
    }
}

/// The kind of a write to a volume.
#[derive(Clone, Copy)]
enum Write {
    Create,
    Change,
}

/// The part of a volume that a patch changes. The status is written through a request of its own.
#[derive(Clone, Copy)]
enum Part {
    Spec,
    Status,
}

fn not_found(error: &kube::Error) -> bool {
    matches!(error, kube::Error::Api(status) if status.is_not_found())
}

/// Adds a condition to a merge patch: the volume must still be as `volume` was read. The API server
/// takes the resource version in a patch as this condition. Fails with `Unversioned` for a volume
/// without a resource version: `null` in its place is no condition at all, and the patch would be
/// applied whatever has happened to the volume.
fn unless_changed(
    volume: &api::LocalPathVolume,
    mut patch: serde_json::Value,
) -> Result<serde_json::Value, StoreError> {
    let name = volume.metadata.name.as_deref().unwrap_or_default();
    let version = volume.metadata.resource_version.as_deref().filter(|version| !version.is_empty());
    let version = version.ok_or_else(|| StoreError::Unversioned { volume: name.to_string() })?;
    patch["metadata"] = json!({"resourceVersion": version});
    Ok(patch)
}

impl KubeStore {
    /// Applies a merge patch to the volume or to its status, unless the volume has changed since
    /// `volume` was read. Returns `false` when it has changed or was deleted.
    async fn patch_unchanged(
        &self,
        volume: &api::LocalPathVolume,
        part: Part,
        patch: serde_json::Value,
    ) -> Result<bool, StoreError> {
        let name = volume.metadata.name.as_deref().ok_or(StoreError::Unnamed)?;
        let patch = unless_changed(volume, patch)?;
        let (params, patch) = (PatchParams::default(), Patch::Merge(&patch));
        let written = match part {
            Part::Status => self.volumes.patch_status(name, &params, &patch).await,
            Part::Spec => self.volumes.patch(name, &params, &patch).await,
        };
        match written {
            Ok(written) => self.shown(&written, Write::Change).await.map(|()| true),
            Err(kube::Error::Api(status)) if status.is_conflict() || status.is_not_found() => {
                // The caller will read the volume again and decide again. Wait a moment until the
                // cache has another version of the volume: when the watch is slow, the caller would
                // read the same old volume and lose again.
                let read = volume.metadata.resource_version.as_deref();
                let moved = |cached: Option<&api::LocalPathVolume>| {
                    cached.is_none_or(|cached| cached.metadata.resource_version.as_deref() != read)
                };
                self.until_cached(name, self.moved_within, moved).await;
                Ok(false)
            }
            Err(e) => Err(e.into()),
        }
    }
}

impl Inventory for KubeStore {
    async fn volume(&self, name: &str) -> Result<Option<api::LocalPathVolume>, StoreError> {
        Ok(self.cached(name).map(|volume| volume.as_ref().clone()))
    }

    async fn volumes(&self) -> Result<Vec<api::LocalPathVolume>, StoreError> {
        Ok(self.caches.volumes.state().iter().map(|volume| volume.as_ref().clone()).collect())
    }

    async fn node(&self, name: &str) -> Result<Option<api::LocalPathNode>, StoreError> {
        Ok(self.caches.nodes.get(&ObjectRef::new(name)).map(|node| self.as_seen(&node)))
    }

    async fn nodes(&self) -> Result<Vec<api::LocalPathNode>, StoreError> {
        Ok(self.caches.nodes.state().iter().map(|node| self.as_seen(node)).collect())
    }
}

impl Operations for KubeStore {
    async fn operations(&self) -> Result<Vec<api::LocalCSIAgentOperation>, StoreError> {
        Ok(self.caches.operations.state().iter().map(|operation| operation.as_ref().clone()).collect())
    }

    async fn create_operation(&self, operation: &api::LocalCSIAgentOperation) -> Result<(), StoreError> {
        let name = operation.metadata.name.as_deref().ok_or(StoreError::Unnamed)?;
        let api = Api::<api::LocalCSIAgentOperation>::all(self.client.clone());
        match api.create(&PostParams::default(), operation).await {
            Ok(_) => {}
            Err(kube::Error::Api(status)) if status.is_already_exists() => {}
            Err(e) => return Err(e.into()),
        }
        let deadline = Instant::now() + self.shown_within;
        while self.caches.operations.get(&ObjectRef::new(name)).is_none() {
            if Instant::now() >= deadline {
                return Err(StoreError::NotShown { volume: name.to_string(), waited: self.shown_within });
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        Ok(())
    }

    async fn delete_operation(&self, name: &str) -> Result<(), StoreError> {
        let api = Api::<api::LocalCSIAgentOperation>::all(self.client.clone());
        match api.delete(name, &DeleteParams::default()).await {
            Ok(_) => Ok(()),
            Err(e) if not_found(&e) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }
}

impl Volumes for KubeStore {
    async fn create_volume(&self, name: &str, spec: api::LocalPathVolumeSpec) -> Result<(), StoreError> {
        let mut volume = api::LocalPathVolume::new(name, spec);
        volume.metadata.finalizers = Some(vec![crate::finalizer().to_string()]);
        let created = self.volumes.create(&PostParams::default(), &volume).await?;
        self.shown(&created, Write::Create).await
    }

    async fn set_data_node(&self, name: &str, node: &str) -> Result<(), StoreError> {
        let patch = json!({"status": {"node": node}});
        let written = self.volumes.patch_status(name, &PatchParams::default(), &Patch::Merge(&patch)).await?;
        self.shown(&written, Write::Change).await
    }

    async fn delete_volume(&self, name: &str) -> Result<(), StoreError> {
        match self.volumes.delete(name, &DeleteParams::default()).await {
            Ok(_) => Ok(()),
            Err(e) if not_found(&e) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    async fn release_volume(&self, name: &str) -> Result<(), StoreError> {
        let Some(volume) = self.volumes.get_opt(name).await? else { return Ok(()) };
        // The patch fails when the finalizers have changed since the read. The sidecar then repeats
        // the call.
        let Some(patch) = volume.without_finalizer() else { return Ok(()) };
        match self.volumes.patch(name, &PatchParams::default(), &Patch::Json::<()>(patch)).await {
            Ok(_) => Ok(()),
            Err(e) if not_found(&e) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    async fn set_size(&self, volume: &api::LocalPathVolume, size_bytes: u64) -> Result<bool, StoreError> {
        self.patch_unchanged(volume, Part::Spec, json!({"spec": {"sizeBytes": size_bytes}})).await
    }

    async fn set_target(&self, volume: &api::LocalPathVolume, node: &str) -> Result<bool, StoreError> {
        self.patch_unchanged(volume, Part::Spec, json!({"spec": {"node": node}})).await
    }

    async fn set_description(
        &self,
        volume: &api::LocalPathVolume,
        spec: &api::LocalPathVolumeSpec,
    ) -> Result<bool, StoreError> {
        self.patch_unchanged(volume, Part::Spec, description_patch(&volume.spec, spec)).await
    }

    async fn commit_move(&self, volume: &api::LocalPathVolume, node: &str) -> Result<bool, StoreError> {
        // The status that the agent of the old node reported is cleared: it does not describe the
        // copy on the new node. `transfer` is the field where agents of earlier versions reported a
        // copy.
        let status = json!({
            "node": node, "moves": volume.moves() + 1, "transfer": null,
            "phase": "Pending", "capacityBytes": null, "usedBytes": null, "message": null, "reportedBy": null,
            "conditions": null, "from": null,
        });
        self.patch_unchanged(volume, Part::Status, json!({"status": status})).await
    }

    async fn set_from(&self, volume: &api::LocalPathVolume, from: Option<&api::Described>) -> Result<bool, StoreError> {
        self.patch_unchanged(volume, Part::Status, json!({"status": {"from": from}})).await
    }

    async fn attach(&self, volume: &api::LocalPathVolume, node: &str) -> Result<bool, StoreError> {
        self.patch_unchanged(volume, Part::Status, json!({"status": {"attachedNode": node}})).await
    }

    async fn detach(&self, volume: &api::LocalPathVolume) -> Result<bool, StoreError> {
        self.patch_unchanged(volume, Part::Status, json!({"status": {"attachedNode": null}})).await
    }

    async fn record_data_node(&self, volume: &api::LocalPathVolume, node: &str) -> Result<bool, StoreError> {
        self.patch_unchanged(volume, Part::Status, json!({"status": {"node": node}})).await
    }
}

impl Cluster for KubeStore {
    async fn attachment_wanted(&self, volume: &str, node: &str) -> Result<bool, StoreError> {
        let wanted = |a: &VolumeAttachment| {
            a.metadata.deletion_timestamp.is_none()
                && a.spec.attacher == crate::driver_name()
                && a.spec.node_name == node
                && a.spec.source.persistent_volume_name.as_deref() == Some(volume)
        };
        if self.caches.attachments.find(|a| wanted(a)).is_none() {
            // The attacher makes its call for an attachment that it has seen, and this watch may be
            // behind the watch of the attacher. So the API server is asked before a move is given
            // up because the attachment is missing.
            let attachments: Api<VolumeAttachment> = Api::all(self.client.clone());
            if !attachments.list(&ListParams::default()).await?.items.iter().any(wanted) {
                return Ok(false);
            }
        }
        // The claim is read from the PersistentVolume as it is now: the volume may have been bound
        // to another claim.
        let volumes: Api<k8s_openapi::api::core::v1::PersistentVolume> = Api::all(self.client.clone());
        let claim = volumes.get_opt(volume).await?.and_then(|pv| pv.spec).and_then(|spec| spec.claim_ref);
        let Some((namespace, claim)) = claim.and_then(|c| Some((c.namespace?, c.name?))) else { return Ok(true) };
        let pods: Api<k8s_openapi::api::core::v1::Pod> = Api::namespaced(self.client.clone(), &namespace);
        let on_node = ListParams::default().fields(&format!("spec.nodeName={node}"));
        Ok(pods.list(&on_node).await?.items.iter().any(|pod| pod_waits_for(pod, &claim)))
    }

    async fn node_exists(&self, name: &str) -> Result<bool, StoreError> {
        let nodes: Api<k8s_openapi::api::core::v1::Node> = Api::all(self.client.clone());
        Ok(nodes.get_opt(name).await?.is_some())
    }

    async fn claim_storage_class(&self, namespace: &str, name: &str) -> Result<Option<String>, StoreError> {
        let claims: Api<k8s_openapi::api::core::v1::PersistentVolumeClaim> =
            Api::namespaced(self.client.clone(), namespace);
        Ok(claims.get_opt(name).await?.and_then(|claim| claim.spec).and_then(|spec| spec.storage_class_name))
    }

    async fn claim_volume(&self, namespace: &str, name: &str) -> Result<Option<String>, StoreError> {
        let claims: Api<k8s_openapi::api::core::v1::PersistentVolumeClaim> =
            Api::namespaced(self.client.clone(), namespace);
        Ok(claims.get_opt(name).await?.and_then(|claim| claim.spec).and_then(|spec| spec.volume_name))
    }
}

impl Migrations for KubeStore {
    async fn migrations(&self) -> Result<Vec<api::LocalVolumeMigration>, StoreError> {
        Ok(self.caches.migrations.state().iter().map(|migration| migration.as_ref().clone()).collect())
    }

    async fn set_migration_status(
        &self,
        migration: &api::LocalVolumeMigration,
        status: &api::LocalVolumeMigrationStatus,
    ) -> Result<bool, StoreError> {
        let name = migration.metadata.name.as_deref().ok_or(StoreError::Unnamed)?;
        let namespace = migration.metadata.namespace.as_deref().unwrap_or_default();
        if migration.metadata.resource_version.as_deref().is_none_or(str::is_empty) {
            return Err(StoreError::Unversioned { volume: name.to_string() });
        }
        let api = Api::<api::LocalVolumeMigration>::namespaced(self.client.clone(), namespace);
        // The whole object is sent with the resource version it was read at. The API server accepts
        // it only while the migration still has that version.
        let mut written = migration.clone();
        written.status = Some(status.clone());
        let written = match api.replace_status(name, &PostParams::default(), &written).await {
            Ok(written) => written,
            Err(kube::Error::Api(status)) if status.is_conflict() || status.is_not_found() => return Ok(false),
            Err(e) => return Err(e.into()),
        };
        let reference = ObjectRef::new(name).within(namespace);
        let version = written.metadata.resource_version.as_deref();
        let deadline = Instant::now() + self.shown_within;
        loop {
            let cached = self.caches.migrations.get(&reference);
            // The migration is not in the cache: it was deleted after the write, so the cache is
            // past the write.
            if cached.as_ref().is_none_or(|cached| caught_up(cached.metadata.resource_version.as_deref(), version)) {
                return Ok(true);
            }
            if Instant::now() >= deadline {
                return Err(StoreError::NotShown { volume: name.to_string(), waited: self.shown_within });
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    async fn pods(&self, namespace: &str) -> Result<Vec<k8s_openapi::api::core::v1::Pod>, StoreError> {
        let pods: Api<k8s_openapi::api::core::v1::Pod> = Api::namespaced(self.client.clone(), namespace);
        Ok(pods.list(&ListParams::default()).await?.items)
    }

    async fn evict(&self, namespace: &str, pod: &str, dry_run: bool) -> Result<Eviction, StoreError> {
        let pods: Api<k8s_openapi::api::core::v1::Pod> = Api::namespaced(self.client.clone(), namespace);
        let params = kube::api::EvictParams {
            delete_options: None,
            post_options: PostParams { dry_run, ..PostParams::default() },
        };
        match pods.evict(pod, &params).await {
            Ok(_) => Ok(Eviction::Evicted),
            Err(e) if not_found(&e) => Ok(Eviction::Evicted),
            // A PodDisruptionBudget does not allow the eviction now. When several budgets cover the
            // pod, the API server answers with an internal error.
            Err(kube::Error::Api(status))
                if status.code == StatusCode::TOO_MANY_REQUESTS || status.code == StatusCode::INTERNAL_SERVER_ERROR =>
            {
                Ok(Eviction::Refused(status.message.clone()))
            }
            Err(e) => Err(e.into()),
        }
    }

    async fn schedulable(&self, node: &str) -> Result<bool, StoreError> {
        let nodes: Api<k8s_openapi::api::core::v1::Node> = Api::all(self.client.clone());
        let node = nodes.get_opt(node).await?;
        Ok(node.is_some_and(|node| !node.spec.and_then(|spec| spec.unschedulable).unwrap_or(false)))
    }

    async fn persistent_volume(&self, name: &str) -> Result<Option<PersistentVolume>, StoreError> {
        Ok(self.caches.persistent_volumes.get(&ObjectRef::new(name)).map(|volume| volume.as_ref().clone()))
    }

    async fn storage_class(&self, name: &str) -> Result<Option<StorageClass>, StoreError> {
        let classes: Api<k8s_openapi::api::storage::v1::StorageClass> = Api::all(self.client.clone());
        Ok(classes.get_opt(name).await?.map(|class| StorageClass {
            provisioner: class.provisioner,
            parameters: class.parameters.unwrap_or_default(),
            mount_options: class.mount_options.unwrap_or_default(),
        }))
    }
}

impl Placement for KubeStore {
    async fn cluster_nodes(&self) -> Result<Vec<ClusterNode>, StoreError> {
        let prefix = crate::placement_prefix();
        let seen = |node: &Arc<Node>| {
            let labels = node.metadata.labels.iter().flatten();
            let ours = labels.filter_map(|(key, value)| Some((key.strip_prefix(prefix)?.to_string(), value)));
            let (volumes, mislabelled): (Vec<_>, Vec<_>) =
                ours.partition(|(_, value)| *value == crate::PLACEMENT_VALUE);
            ClusterNode {
                name: node.metadata.name.clone().unwrap_or_default(),
                closed: node.spec.as_ref().and_then(|spec| spec.unschedulable).unwrap_or(false),
                volumes: volumes.into_iter().map(|(volume, _)| volume).collect(),
                mislabelled: mislabelled.into_iter().map(|(volume, _)| volume).collect(),
            }
        };
        Ok(self.caches.cluster_nodes.state().iter().map(seen).collect())
    }

    async fn label_node(&self, node: &str, add: &[String], remove: &[String]) -> Result<(), StoreError> {
        let mut labels = serde_json::Map::new();
        // In a merge patch `null` removes a key.
        for volume in remove {
            labels.insert(crate::placement_label(volume), serde_json::Value::Null);
        }
        for volume in add {
            labels.insert(crate::placement_label(volume), json!(crate::PLACEMENT_VALUE));
        }
        if labels.is_empty() {
            return Ok(());
        }
        let nodes: Api<Node> = Api::all(self.client.clone());
        let patch = json!({"metadata": {"labels": labels}});
        match nodes.patch(node, &PatchParams::default(), &Patch::Merge(&patch)).await {
            Ok(_) => Ok(()),
            Err(e) if not_found(&e) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    async fn attachments(&self) -> Result<Vec<(String, String)>, StoreError> {
        let wanted = |a: &Arc<VolumeAttachment>| {
            let live = a.metadata.deletion_timestamp.is_none() && a.spec.attacher == crate::driver_name();
            let volume = a.spec.source.persistent_volume_name.clone().filter(|_| live)?;
            Some((volume, a.spec.node_name.clone()))
        };
        Ok(self.caches.attachments.state().iter().filter_map(wanted).collect())
    }

    async fn claimants(&self) -> Result<Vec<Claimant>, StoreError> {
        // The claim that a PersistentVolume is bound to now is used: the volume may have been bound
        // to another claim.
        let binding = |volume: &Arc<PersistentVolume>| {
            let bound = volume.status.as_ref().and_then(|status| status.phase.as_deref()) == Some("Bound");
            let spec = volume.spec.as_ref().filter(|_| bound)?;
            let claim = spec.claim_ref.as_ref()?;
            Some(((claim.namespace.clone()?, claim.name.clone()?), spec.csi.as_ref()?.volume_handle.clone()))
        };
        let bound: BTreeMap<(String, String), String> =
            self.caches.persistent_volumes.state().iter().filter_map(binding).collect();
        let volume = |namespace: &str, claim: &str| bound.get(&(namespace.to_string(), claim.to_string())).cloned();
        let mut pods: Vec<Claimant> = self.caches.pods.state().iter().filter_map(|pod| claimant(pod, volume)).collect();
        pods.sort();
        Ok(pods)
    }

    async fn volume_exists(&self, name: &str) -> Result<bool, StoreError> {
        Ok(self.volumes.get_opt(name).await?.is_some())
    }

    async fn placement_changed(&self) {
        self.caches.changed.notified().await;
    }
}

#[cfg(test)]
mod tests {
    use k8s_openapi::api::core::v1::Pod;
    use serde_json::json;

    use super::{pod_waits_for, unless_changed};
    use crate::api;

    fn pod(extra: serde_json::Value) -> Pod {
        let mut pod = json!({
            "metadata": {"name": "app-0"},
            "spec": {"containers": [], "volumes": [
                {"name": "data", "persistentVolumeClaim": {"claimName": "data"}},
                {"name": "scratch", "ephemeral": {"volumeClaimTemplate": {"spec": {}}}},
                {"name": "config", "configMap": {"name": "data"}},
            ]},
        });
        for (key, value) in extra.as_object().unwrap() {
            pod[key.as_str()] = value.clone();
        }
        serde_json::from_value(pod).unwrap()
    }

    #[test]
    fn patch_with_a_condition_is_not_sent_without_one() {
        let spec = serde_json::from_value(json!({"pool": "default", "sizeBytes": 1, "node": "a", "dirMode": "0770"}));
        let mut volume = api::LocalPathVolume::new("pv-1", spec.unwrap());
        let patch = || json!({"status": {"attachedNode": "b"}});
        // An object that did not come from the API server, or came without its resource version.
        for missing in [None, Some(String::new())] {
            volume.metadata.resource_version = missing;
            let refusal = unless_changed(&volume, patch()).unwrap_err();
            assert!(
                refusal.to_string().contains("pv-1") && refusal.to_string().contains("resource version"),
                "{refusal}"
            );
        }
        volume.metadata.resource_version = Some("41".into());
        assert_eq!(
            unless_changed(&volume, patch()).unwrap(),
            json!({"status": {"attachedNode": "b"}, "metadata": {"resourceVersion": "41"}})
        );
    }

    #[test]
    fn pod_waits_for_the_claims_it_mounts_while_it_is_alive() {
        let alive = pod(json!({}));
        assert!(pod_waits_for(&alive, "data"));
        assert!(pod_waits_for(&alive, "app-0-scratch"), "the claim of a generic ephemeral volume");
        assert!(!pod_waits_for(&alive, "other"));
        assert!(!pod_waits_for(&alive, "scratch"));
        assert!(!pod_waits_for(&alive, "app-0-config"), "a ConfigMap is not a claim");

        let pending = pod(json!({"status": {"phase": "Pending"}}));
        assert!(pod_waits_for(&pending, "data"));
        for phase in ["Succeeded", "Failed"] {
            assert!(!pod_waits_for(&pod(json!({"status": {"phase": phase}})), "data"), "{phase}");
        }
        let leaving = pod(json!({"metadata": {"name": "app-0", "deletionTimestamp": "2026-11-23T20:00:00Z"}}));
        assert!(!pod_waits_for(&leaving, "data"), "a pod that is being deleted waits for nothing");
    }

    #[test]
    fn node_is_kept_as_its_name_its_volume_labels_and_whether_it_is_closed() {
        let label = crate::placement_label("pvc-1");
        let mut node: k8s_openapi::api::core::v1::Node = serde_json::from_value(json!({
            "metadata": {
                "name": "a", "uid": "uid-a", "resourceVersion": "7",
                "labels": {"kubernetes.io/hostname": "a", label.as_str(): "true"},
                "annotations": {"node.alpha.kubernetes.io/ttl": "0"},
            },
            "spec": {"unschedulable": true, "podCIDR": "10.0.0.0/24", "taints": [{"key": "k", "effect": "NoSchedule"}]},
            "status": {"images": [{"names": ["busybox:1.37"], "sizeBytes": 1}]},
        }))
        .unwrap();
        super::trimmed(&mut node);
        // `apiVersion` and `kind` are always written with the object.
        let kept = json!({
            "apiVersion": "v1", "kind": "Node",
            "metadata": {"name": "a", "uid": "uid-a", "resourceVersion": "7", "labels": {label.as_str(): "true"}},
            "spec": {"unschedulable": true},
        });
        assert_eq!(serde_json::to_value(&node).unwrap(), kept);
    }

    #[test]
    fn pod_is_kept_as_its_claims_its_node_and_what_the_scheduler_says_of_it() {
        let mut pod: Pod = serde_json::from_value(json!({
            "metadata": {
                "name": "db-0", "namespace": "shop", "uid": "7c1e", "resourceVersion": "9",
                "labels": {"app": "db"}, "ownerReferences": [],
            },
            "spec": {
                "containers": [{"name": "db", "image": "postgres", "env": [{"name": "PASSWORD", "value": "secret"}]}],
                "volumes": [
                    {"name": "data", "persistentVolumeClaim": {"claimName": "data-db-0"}},
                    {"name": "scratch", "ephemeral": {"volumeClaimTemplate": {"spec": {"accessModes": ["ReadWriteOnce"]}}}},
                    {"name": "config", "configMap": {"name": "db"}},
                ],
            },
            "status": {
                "phase": "Pending",
                "conditions": [{
                    "type": "PodScheduled", "status": "False", "reason": "Unschedulable",
                    "message": "0/4 nodes are available: 1 Insufficient cpu.",
                    "lastTransitionTime": "2026-11-23T20:00:00Z",
                }],
            },
        }))
        .unwrap();
        super::trimmed_pod(&mut pod);
        let kept = json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "db-0", "namespace": "shop", "uid": "7c1e", "resourceVersion": "9"},
            "spec": {"containers": [], "volumes": [
                {"name": "data", "persistentVolumeClaim": {"claimName": "data-db-0"}},
                {"name": "scratch", "ephemeral": {}},
            ]},
            "status": {
                "phase": "Pending",
                "conditions": [{"type": "PodScheduled", "status": "False", "reason": "Unschedulable"}],
            },
        });
        assert_eq!(serde_json::to_value(&pod).unwrap(), kept);
    }

    #[test]
    fn pod_counts_for_placement_while_it_is_alive_and_mounts_volumes_of_the_driver() {
        // The claim `data` is bound to pvc-1. The claim that is created for the pod from a template
        // is bound to pvc-2.
        let bound = |namespace: &str, claim: &str| match (namespace, claim) {
            ("shop", "data") => Some("pvc-1".to_string()),
            ("shop", "app-0-scratch") => Some("pvc-2".to_string()),
            _ => None,
        };
        let pod = |extra: serde_json::Value| {
            let mut pod = pod(extra);
            pod.metadata.namespace = Some("shop".into());
            pod
        };
        let refused = json!({"conditions": [{"type": "PodScheduled", "status": "False", "reason": "Unschedulable"}]});
        let waiting = super::claimant(&pod(json!({"status": refused})), bound).unwrap();
        let expected = super::Claimant {
            namespace: "shop".into(),
            name: "app-0".into(),
            node: None,
            unschedulable: true,
            volumes: vec!["pvc-1".into(), "pvc-2".into()],
        };
        assert_eq!(waiting, expected);

        let gated = json!({"conditions": [{"type": "PodScheduled", "status": "False", "reason": "SchedulingGated"}]});
        let held = super::claimant(&pod(json!({"status": gated})), bound).unwrap();
        assert!(!held.unschedulable, "the scheduler has not looked for a node yet");
        assert!(!super::claimant(&pod(json!({})), bound).unwrap().unschedulable, "nothing is said of the pod yet");

        let mut placed = pod(json!({"status": refused}));
        placed.spec.as_mut().unwrap().node_name = Some("b".into());
        let placed = super::claimant(&placed, bound).unwrap();
        assert_eq!((placed.node.as_deref(), placed.unschedulable), (Some("b"), false), "what was said before is old");

        assert_eq!(super::claimant(&pod(json!({"status": {"phase": "Succeeded"}})), bound), None, "it has finished");
        let leaving = pod(json!({"metadata": {"name": "app-0", "deletionTimestamp": "2026-11-23T20:00:00Z"}}));
        assert_eq!(super::claimant(&leaving, bound), None, "it is being deleted");
        assert_eq!(super::claimant(&pod(json!({})), |_, _| None), None, "its claims are of another driver");
    }
}

/// A store in memory. With `agent` set it also acts as the agents of all nodes, and they do
/// everything immediately: a created volume becomes ready, a resized volume gets its new size, a
/// deleted volume disappears, and a volume that is moved to another node is copied there and
/// becomes ready there after the hand over.
#[cfg(test)]
pub mod memory {
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::Mutex;

    use super::*;

    /// Builds a refusal in the form that the API server returns.
    fn refusal(code: StatusCode, reason: &str, message: String) -> StoreError {
        StoreError::Refused { code, reason: reason.to_string(), message }
    }

    #[derive(Default)]
    pub struct MemoryStore {
        pub agent: bool,
        pub volumes: Mutex<BTreeMap<String, api::LocalPathVolume>>,
        pub nodes: Mutex<BTreeMap<String, api::LocalPathNode>>,
        /// Names of the Node objects of the cluster.
        pub cluster_nodes: Mutex<BTreeSet<String>>,
        /// The StorageClass of each claim, by (namespace, name).
        pub claims: Mutex<BTreeMap<(String, String), String>>,
        /// The PersistentVolume of each bound claim, by (namespace, name).
        pub bound: Mutex<BTreeMap<(String, String), String>>,
        /// The StorageClasses of the cluster, by name.
        pub classes: Mutex<BTreeMap<String, StorageClass>>,
        /// Attachments that the cluster no longer wants, as (volume, node).
        pub unwanted: Mutex<BTreeSet<(String, String)>>,
        pub operations: Mutex<BTreeMap<String, api::LocalCSIAgentOperation>>,
        /// A counter of changes. Every change gives the volume a new resource version.
        pub version: Mutex<u64>,
        /// What another writer does between the read of a call and the write that follows it. It
        /// runs once, right before the next write.
        pub meanwhile: Mutex<Option<Interference>>,
        /// Migrations by (namespace, name).
        pub migrations: Mutex<BTreeMap<(String, String), api::LocalVolumeMigration>>,
        /// Pods by (namespace, name).
        pub pods: Mutex<BTreeMap<(String, String), k8s_openapi::api::core::v1::Pod>>,
        /// The evicted pods, in order, as (namespace, name).
        pub evicted: Mutex<Vec<(String, String)>>,
        /// Pods that a PodDisruptionBudget protects from eviction.
        pub guarded: Mutex<BTreeSet<(String, String)>>,
        /// Pods that are slow to stop: after an eviction they stay, with a deletion timestamp.
        pub lingering: Mutex<BTreeSet<(String, String)>>,
        /// Nodes that pods cannot be scheduled to.
        pub cordoned: Mutex<BTreeSet<String>>,
        /// PersistentVolumes by name.
        pub persistent_volumes: Mutex<BTreeMap<String, PersistentVolume>>,
        /// The volumes whose label a node has, by node.
        pub labels: Mutex<BTreeMap<String, BTreeSet<String>>>,
        /// Attachments that the cluster wants, as (volume, node).
        pub attachments: Mutex<BTreeSet<(String, String)>>,
    }

    pub type Interference = Box<dyn FnOnce(&MemoryStore) + Send>;

    impl MemoryStore {
        pub fn with_agent() -> Self {
            Self { agent: true, ..Default::default() }
        }

        /// Adds a node with one ready pool of `allocatable_bytes`.
        pub fn add_pool(&self, node: &str, pool: &str, allocatable_bytes: u64) {
            self.add_pool_in_state(node, pool, allocatable_bytes, api::PoolState::Ready);
        }

        pub fn add_pool_in_state(&self, node: &str, pool: &str, allocatable_bytes: u64, state: api::PoolState) {
            self.cluster_nodes.lock().unwrap().insert(node.to_string());
            let mut nodes = self.nodes.lock().unwrap();
            let entry =
                nodes.entry(node.to_string()).or_insert_with(|| api::LocalPathNode::new(node, Default::default()));
            let status = entry.status.get_or_insert_with(api::LocalPathNodeStatus::default);
            status.reported_at = Some(crate::api::time(crate::unix_now()));
            status.capabilities = vec![api::CAPABILITY_OPERATIONS.to_string()];
            status.pools.push(api::PoolStatus {
                name: pool.to_string(),
                path: format!("/mnt/{pool}"),
                state,
                quota: true,
                fs_type: Some("xfs".into()),
                capacity_bytes: allocatable_bytes,
                allocatable_bytes,
                available_bytes: allocatable_bytes,
                backend: Default::default(),
                message: None,
            });
        }

        /// Adds a node with one ready pool of `allocatable_bytes` that is an LVM thin pool. `lvm`
        /// is `<volume group>/<thin pool>` on the node.
        pub fn add_thin_pool(&self, node: &str, pool: &str, lvm: &str, allocatable_bytes: u64) {
            self.add_pool(node, pool, allocatable_bytes);
            let mut nodes = self.nodes.lock().unwrap();
            let status = nodes.get_mut(node).and_then(|n| n.status.as_mut()).expect("the node that was added");
            let added = status.pools.last_mut().expect("the pool that was added");
            added.backend = api::PoolBackend::ThinLvm;
            added.path = lvm.to_string();
            added.fs_type = None;
        }

        /// Sets the age of the last report of the agent of `node` to `seconds`. `None` removes the
        /// report.
        pub fn age_report(&self, node: &str, seconds: Option<u64>) {
            let mut nodes = self.nodes.lock().unwrap();
            let status = nodes.get_mut(node).and_then(|n| n.status.as_mut()).expect("node with a report");
            status.reported_at = seconds.map(|s| crate::api::time(crate::unix_now() - s));
        }

        pub fn get(&self, name: &str) -> Option<api::LocalPathVolume> {
            self.volumes.lock().unwrap().get(name).cloned()
        }

        /// Changes a volume as another writer would: the volume gets a new resource version.
        pub fn change(&self, name: &str, change: impl FnOnce(&mut api::LocalPathVolume)) {
            self.update(name, change).expect("the volume");
        }

        /// Runs `meanwhile` once, when it is set.
        fn interfere(&self) {
            let meanwhile = self.meanwhile.lock().unwrap().take();
            if let Some(meanwhile) = meanwhile {
                meanwhile(self);
            }
        }

        fn update(&self, name: &str, change: impl FnOnce(&mut api::LocalPathVolume)) -> Result<(), StoreError> {
            self.update_held(&mut self.volumes.lock().unwrap(), name, change)
        }

        /// Does what `update` does, for a caller that already holds the lock of `volumes`.
        fn update_held(
            &self,
            volumes: &mut BTreeMap<String, api::LocalPathVolume>,
            name: &str,
            change: impl FnOnce(&mut api::LocalPathVolume),
        ) -> Result<(), StoreError> {
            let volume = volumes.get_mut(name).ok_or_else(|| {
                refusal(StatusCode::NOT_FOUND, "NotFound", format!("localpathvolumes {name:?} not found"))
            })?;
            let spec = volume.spec.clone();
            change(volume);
            if volume.spec != spec {
                // Like the API server: every change of the spec gives the volume a new generation.
                volume.metadata.generation = Some(volume.metadata.generation.unwrap_or(0) + 1);
            }
            if self.agent {
                let (size, holder) = (volume.spec.size_bytes, volume.data_node().to_string());
                let status = volume.status.get_or_insert_with(api::LocalPathVolumeStatus::default);
                status.phase = Some(api::Phase::Ready);
                status.capacity_bytes = Some(size);
                status.reported_by = Some(holder);
            }
            self.stamp(volume);
            Ok(())
        }

        fn stamp(&self, volume: &mut api::LocalPathVolume) {
            let mut version = self.version.lock().unwrap();
            *version += 1;
            volume.metadata.resource_version = Some(version.to_string());
        }

        /// Does what `update` does, unless the volume has changed since `read` was read. Returns
        /// `false` in that case.
        fn update_unchanged(
            &self,
            read: &api::LocalPathVolume,
            change: impl FnOnce(&mut api::LocalPathVolume),
        ) -> Result<bool, StoreError> {
            let name = read.metadata.name.as_deref().unwrap_or_default();
            // Like the API server: the version is compared and the volume is written in one step.
            let mut volumes = self.volumes.lock().unwrap();
            let current = volumes.get(name).map(|v| v.metadata.resource_version.clone());
            if current != Some(read.metadata.resource_version.clone()) {
                return Ok(false);
            }
            self.update_held(&mut volumes, name, change).map(|()| true)
        }

        /// Sets what the agent of the target node reports about its copy. The report goes into the
        /// operation that asks for the copy of the volume as it is now.
        pub fn report_transfer(&self, name: &str, state: api::TransferState, message: Option<&str>) {
            let volume = self.get(name).expect("the volume");
            let asked = crate::controller::sync_operation(&volume).expect("the volume is on its way");
            let mut operations = self.operations.lock().unwrap();
            let key = asked.metadata.name.clone().unwrap_or_default();
            let operation = operations.entry(key).or_insert(asked);
            let message = message.map(str::to_string);
            operation.status =
                Some(api::LocalCSIAgentOperationStatus { state: Some(state), message, ..Default::default() });
        }

        /// Writes what a current agent writes together with the phase: the condition `Ready`, for
        /// the generation of the volume minus `behind`.
        pub fn report_condition(&self, name: &str, status: &str, reason: &str, behind: i64) {
            let mut volumes = self.volumes.lock().unwrap();
            let volume = volumes.get_mut(name).expect("the volume");
            let observed_generation = volume.metadata.generation.map(|generation| generation - behind);
            let condition = k8s_openapi::apimachinery::pkg::apis::meta::v1::Condition {
                type_: crate::api::READY.to_string(),
                status: status.to_string(),
                reason: reason.to_string(),
                message: format!("{reason} in words"),
                observed_generation,
                last_transition_time: k8s_openapi::apimachinery::pkg::apis::meta::v1::Time(
                    k8s_openapi::jiff::Timestamp::UNIX_EPOCH,
                ),
            };
            volume.status.get_or_insert_with(api::LocalPathVolumeStatus::default).conditions = vec![condition];
            self.stamp(volume);
        }

        /// Does what the agent of `node` does after the volume is handed over to it: reports the
        /// volume as ready.
        pub fn report_ready(&self, name: &str, node: &str) {
            let mut volumes = self.volumes.lock().unwrap();
            let volume = volumes.get_mut(name).expect("the volume");
            let size = volume.spec.size_bytes;
            let status = volume.status.get_or_insert_with(api::LocalPathVolumeStatus::default);
            (status.phase, status.capacity_bytes, status.reported_by) =
                (Some(api::Phase::Ready), Some(size), Some(node.to_string()));
            self.stamp(volume);
        }
    }

    /// Yields once, as a round trip to the API server does. Other calls run during a real round
    /// trip. Without this, two calls that a test makes at the same time would run one after the
    /// other.
    async fn round_trip() {
        tokio::task::yield_now().await;
    }

    impl Inventory for MemoryStore {
        async fn volume(&self, name: &str) -> Result<Option<api::LocalPathVolume>, StoreError> {
            round_trip().await;
            Ok(self.get(name))
        }

        async fn volumes(&self) -> Result<Vec<api::LocalPathVolume>, StoreError> {
            round_trip().await;
            Ok(self.volumes.lock().unwrap().values().cloned().collect())
        }

        async fn node(&self, name: &str) -> Result<Option<api::LocalPathNode>, StoreError> {
            round_trip().await;
            Ok(self.nodes.lock().unwrap().get(name).cloned())
        }

        async fn nodes(&self) -> Result<Vec<api::LocalPathNode>, StoreError> {
            round_trip().await;
            Ok(self.nodes.lock().unwrap().values().cloned().collect())
        }
    }

    impl Volumes for MemoryStore {
        async fn create_volume(&self, name: &str, spec: api::LocalPathVolumeSpec) -> Result<(), StoreError> {
            round_trip().await;
            self.interfere();
            let mut volumes = self.volumes.lock().unwrap();
            // Like the API server: 409 AlreadyExists, and the volume stays as it was.
            if volumes.contains_key(name) {
                return Err(refusal(
                    StatusCode::CONFLICT,
                    "AlreadyExists",
                    format!("localpathvolumes {name:?} already exists"),
                ));
            }
            let mut volume = api::LocalPathVolume::new(name, spec);
            volume.metadata.finalizers = Some(vec![crate::finalizer().to_string()]);
            volume.metadata.generation = Some(1);
            self.stamp(&mut volume);
            volumes.insert(name.to_string(), volume);
            Ok(())
        }

        async fn set_data_node(&self, name: &str, node: &str) -> Result<(), StoreError> {
            round_trip().await;
            self.interfere();
            self.update(name, |v| {
                v.status.get_or_insert_with(api::LocalPathVolumeStatus::default).node = Some(node.to_string())
            })
        }

        async fn delete_volume(&self, name: &str) -> Result<(), StoreError> {
            round_trip().await;
            self.interfere();
            let mut volumes = self.volumes.lock().unwrap();
            if self.agent {
                volumes.remove(name);
            } else if let Some(volume) = volumes.get_mut(name) {
                // Without an agent the finalizer keeps the object: it is only marked for deletion.
                let epoch = k8s_openapi::jiff::Timestamp::UNIX_EPOCH;
                volume.metadata.deletion_timestamp = Some(k8s_openapi::apimachinery::pkg::apis::meta::v1::Time(epoch));
            }
            Ok(())
        }

        async fn release_volume(&self, name: &str) -> Result<(), StoreError> {
            round_trip().await;
            self.interfere();
            let mut volumes = self.volumes.lock().unwrap();
            if volumes.get(name).is_some_and(|v| v.metadata.deletion_timestamp.is_some()) {
                volumes.remove(name);
            }
            Ok(())
        }

        async fn set_size(&self, volume: &api::LocalPathVolume, size_bytes: u64) -> Result<bool, StoreError> {
            round_trip().await;
            self.interfere();
            self.update_unchanged(volume, |v| v.spec.size_bytes = size_bytes)
        }

        async fn set_target(&self, volume: &api::LocalPathVolume, node: &str) -> Result<bool, StoreError> {
            round_trip().await;
            self.interfere();
            self.update_unchanged(volume, |v| v.spec.node = node.to_string())
        }

        async fn set_description(
            &self,
            volume: &api::LocalPathVolume,
            spec: &api::LocalPathVolumeSpec,
        ) -> Result<bool, StoreError> {
            round_trip().await;
            self.interfere();
            // The same patch that the API server gets is applied here, so a field that the API
            // server would keep is kept here too.
            let patch = description_patch(&volume.spec, spec);
            let mut merged = json!(volume.spec);
            json_patch::merge(&mut merged, &patch["spec"]);
            let merged: api::LocalPathVolumeSpec = serde_json::from_value(merged).expect("a spec, patched with one");
            self.update_unchanged(volume, |v| v.spec = merged)
        }

        async fn commit_move(&self, volume: &api::LocalPathVolume, node: &str) -> Result<bool, StoreError> {
            round_trip().await;
            self.interfere();
            self.update_unchanged(volume, |v| {
                let status = v.status.get_or_insert_with(api::LocalPathVolumeStatus::default);
                *status = api::LocalPathVolumeStatus {
                    node: Some(node.to_string()),
                    attached_node: status.attached_node.clone(),
                    phase: Some(api::Phase::Pending),
                    moves: status.moves + 1,
                    ..Default::default()
                };
            })
        }

        async fn set_from(
            &self,
            volume: &api::LocalPathVolume,
            from: Option<&api::Described>,
        ) -> Result<bool, StoreError> {
            round_trip().await;
            self.interfere();
            let from = from.cloned();
            self.update_unchanged(volume, |v| {
                v.status.get_or_insert_with(api::LocalPathVolumeStatus::default).from = from
            })
        }

        async fn attach(&self, volume: &api::LocalPathVolume, node: &str) -> Result<bool, StoreError> {
            round_trip().await;
            self.interfere();
            let node = Some(node.to_string());
            self.update_unchanged(volume, |v| {
                v.status.get_or_insert_with(api::LocalPathVolumeStatus::default).attached_node = node
            })
        }

        async fn detach(&self, volume: &api::LocalPathVolume) -> Result<bool, StoreError> {
            round_trip().await;
            self.interfere();
            self.update_unchanged(volume, |v| {
                v.status.get_or_insert_with(api::LocalPathVolumeStatus::default).attached_node = None
            })
        }

        async fn record_data_node(&self, volume: &api::LocalPathVolume, node: &str) -> Result<bool, StoreError> {
            round_trip().await;
            self.interfere();
            let node = Some(node.to_string());
            self.update_unchanged(volume, |v| {
                v.status.get_or_insert_with(api::LocalPathVolumeStatus::default).node = node
            })
        }
    }

    impl Operations for MemoryStore {
        async fn operations(&self) -> Result<Vec<api::LocalCSIAgentOperation>, StoreError> {
            round_trip().await;
            Ok(self.operations.lock().unwrap().values().cloned().collect())
        }

        async fn create_operation(&self, operation: &api::LocalCSIAgentOperation) -> Result<(), StoreError> {
            round_trip().await;
            let mut operation = operation.clone();
            if self.agent {
                // The agent of the node finishes the copy immediately.
                let state = Some(api::TransferState::Copied);
                operation.status = Some(api::LocalCSIAgentOperationStatus { state, ..Default::default() });
            }
            let name = operation.metadata.name.clone().ok_or(StoreError::Unnamed)?;
            self.operations.lock().unwrap().entry(name).or_insert(operation);
            Ok(())
        }

        async fn delete_operation(&self, name: &str) -> Result<(), StoreError> {
            round_trip().await;
            self.operations.lock().unwrap().remove(name);
            Ok(())
        }
    }

    impl Cluster for MemoryStore {
        async fn attachment_wanted(&self, volume: &str, node: &str) -> Result<bool, StoreError> {
            round_trip().await;
            Ok(!self.unwanted.lock().unwrap().contains(&(volume.to_string(), node.to_string())))
        }

        async fn node_exists(&self, name: &str) -> Result<bool, StoreError> {
            round_trip().await;
            Ok(self.cluster_nodes.lock().unwrap().contains(name))
        }

        async fn claim_storage_class(&self, namespace: &str, name: &str) -> Result<Option<String>, StoreError> {
            round_trip().await;
            Ok(self.claims.lock().unwrap().get(&(namespace.to_string(), name.to_string())).cloned())
        }

        async fn claim_volume(&self, namespace: &str, name: &str) -> Result<Option<String>, StoreError> {
            round_trip().await;
            Ok(self.bound.lock().unwrap().get(&(namespace.to_string(), name.to_string())).cloned())
        }
    }

    impl MemoryStore {
        /// Adds a migration as a user creates it: with a uid and a resource version.
        pub fn add_migration(&self, mut migration: api::LocalVolumeMigration) {
            let namespace = migration.metadata.namespace.get_or_insert_with(|| "default".into()).clone();
            let name = migration.metadata.name.clone().unwrap_or_default();
            migration.metadata.uid.get_or_insert_with(|| format!("uid-of-{name}"));
            migration.metadata.resource_version = Some(self.next_version());
            self.migrations.lock().unwrap().insert((namespace, name), migration);
        }

        pub fn migration(&self, namespace: &str, name: &str) -> Option<api::LocalVolumeMigration> {
            self.migrations.lock().unwrap().get(&(namespace.to_string(), name.to_string())).cloned()
        }

        pub fn add_pod(&self, namespace: &str, pod: k8s_openapi::api::core::v1::Pod) {
            let name = pod.metadata.name.clone().unwrap_or_default();
            self.pods.lock().unwrap().insert((namespace.to_string(), name), pod);
        }

        pub fn pod(&self, namespace: &str, name: &str) -> Option<k8s_openapi::api::core::v1::Pod> {
            self.pods.lock().unwrap().get(&(namespace.to_string(), name.to_string())).cloned()
        }

        pub fn add_persistent_volume(&self, mut volume: PersistentVolume) {
            let name = volume.metadata.name.clone().unwrap_or_default();
            volume.metadata.uid.get_or_insert_with(|| format!("uid-{}", self.next_version()));
            self.persistent_volumes.lock().unwrap().insert(name, volume);
        }

        pub fn persistent_volume_named(&self, name: &str) -> Option<PersistentVolume> {
            self.persistent_volumes.lock().unwrap().get(name).cloned()
        }

        /// Returns the nodes that have the label of the volume.
        pub fn labelled(&self, volume: &str) -> BTreeSet<String> {
            let labels = self.labels.lock().unwrap();
            labels.iter().filter(|(_, volumes)| volumes.contains(volume)).map(|(node, _)| node.clone()).collect()
        }

        fn next_version(&self) -> String {
            let mut version = self.version.lock().unwrap();
            *version += 1;
            version.to_string()
        }
    }

    impl Migrations for MemoryStore {
        async fn migrations(&self) -> Result<Vec<api::LocalVolumeMigration>, StoreError> {
            round_trip().await;
            Ok(self.migrations.lock().unwrap().values().cloned().collect())
        }

        async fn set_migration_status(
            &self,
            migration: &api::LocalVolumeMigration,
            status: &api::LocalVolumeMigrationStatus,
        ) -> Result<bool, StoreError> {
            round_trip().await;
            let key = (
                migration.metadata.namespace.clone().unwrap_or_default(),
                migration.metadata.name.clone().unwrap_or_default(),
            );
            let version = self.next_version();
            let mut migrations = self.migrations.lock().unwrap();
            let Some(current) = migrations.get_mut(&key) else { return Ok(false) };
            if current.metadata.resource_version != migration.metadata.resource_version {
                return Ok(false);
            }
            current.status = Some(status.clone());
            current.metadata.resource_version = Some(version);
            Ok(true)
        }

        async fn pods(&self, namespace: &str) -> Result<Vec<k8s_openapi::api::core::v1::Pod>, StoreError> {
            round_trip().await;
            let pods = self.pods.lock().unwrap();
            Ok(pods.iter().filter(|((ns, _), _)| ns == namespace).map(|(_, pod)| pod.clone()).collect())
        }

        async fn evict(&self, namespace: &str, pod: &str, dry_run: bool) -> Result<Eviction, StoreError> {
            round_trip().await;
            let key = (namespace.to_string(), pod.to_string());
            if self.guarded.lock().unwrap().contains(&key) {
                return Ok(Eviction::Refused(format!(
                    "Cannot evict pod {pod} as it would violate the pod's disruption budget."
                )));
            }
            if dry_run {
                return Ok(Eviction::Evicted);
            }
            let mut pods = self.pods.lock().unwrap();
            if !pods.contains_key(&key) {
                return Ok(Eviction::Evicted);
            }
            self.evicted.lock().unwrap().push(key.clone());
            if self.lingering.lock().unwrap().contains(&key) {
                let epoch = k8s_openapi::jiff::Timestamp::UNIX_EPOCH;
                let time = k8s_openapi::apimachinery::pkg::apis::meta::v1::Time(epoch);
                pods.get_mut(&key).expect("the pod").metadata.deletion_timestamp = Some(time);
            } else {
                pods.remove(&key);
            }
            Ok(Eviction::Evicted)
        }

        async fn schedulable(&self, node: &str) -> Result<bool, StoreError> {
            round_trip().await;
            Ok(self.cluster_nodes.lock().unwrap().contains(node) && !self.cordoned.lock().unwrap().contains(node))
        }

        async fn persistent_volume(&self, name: &str) -> Result<Option<PersistentVolume>, StoreError> {
            round_trip().await;
            Ok(self.persistent_volume_named(name))
        }

        async fn storage_class(&self, name: &str) -> Result<Option<StorageClass>, StoreError> {
            round_trip().await;
            Ok(self.classes.lock().unwrap().get(name).cloned())
        }
    }

    impl Placement for MemoryStore {
        async fn cluster_nodes(&self) -> Result<Vec<ClusterNode>, StoreError> {
            round_trip().await;
            let (labels, cordoned) = (self.labels.lock().unwrap(), self.cordoned.lock().unwrap());
            let seen = |name: &String| ClusterNode {
                name: name.clone(),
                closed: cordoned.contains(name),
                volumes: labels.get(name).cloned().unwrap_or_default(),
                mislabelled: BTreeSet::new(),
            };
            Ok(self.cluster_nodes.lock().unwrap().iter().map(seen).collect())
        }

        async fn label_node(&self, node: &str, add: &[String], remove: &[String]) -> Result<(), StoreError> {
            round_trip().await;
            if !self.cluster_nodes.lock().unwrap().contains(node) {
                return Ok(());
            }
            let mut labels = self.labels.lock().unwrap();
            let carried = labels.entry(node.to_string()).or_default();
            carried.retain(|volume| !remove.contains(volume));
            carried.extend(add.iter().cloned());
            Ok(())
        }

        async fn attachments(&self) -> Result<Vec<(String, String)>, StoreError> {
            round_trip().await;
            Ok(self.attachments.lock().unwrap().iter().cloned().collect())
        }

        async fn claimants(&self) -> Result<Vec<Claimant>, StoreError> {
            round_trip().await;
            let bound = self.bound.lock().unwrap();
            let volume = |namespace: &str, claim: &str| bound.get(&(namespace.to_string(), claim.to_string())).cloned();
            Ok(self.pods.lock().unwrap().values().filter_map(|pod| claimant(pod, volume)).collect())
        }

        async fn volume_exists(&self, name: &str) -> Result<bool, StoreError> {
            round_trip().await;
            Ok(self.volumes.lock().unwrap().contains_key(name))
        }

        /// Never returns: nothing notifies in this store, and a caller that waits runs again on its
        /// own timer.
        async fn placement_changed(&self) {
            std::future::pending().await
        }
    }

    #[cfg(test)]
    mod tests {
        use std::sync::Barrier;

        use super::*;

        fn spec(size_bytes: u64) -> api::LocalPathVolumeSpec {
            let spec = serde_json::json!({"pool": "default", "sizeBytes": size_bytes, "node": "a", "dirMode": "0770"});
            serde_json::from_value(spec).unwrap()
        }

        /// Like the API server: the answer is 409 AlreadyExists, and the object stays as it was.
        #[tokio::test]
        async fn volume_that_exists_is_not_created_again() {
            let store = MemoryStore::default();
            store.create_volume("pv-1", spec(1)).await.unwrap();
            let first = store.get("pv-1").unwrap();
            let refusal = store.create_volume("pv-1", spec(2)).await.unwrap_err();
            assert!(
                refusal.to_string().contains("pv-1") && refusal.to_string().contains("already exists"),
                "{refusal}"
            );
            assert_eq!(store.get("pv-1").unwrap(), first, "the volume is as the first call made it");
        }

        /// The API server compares the version and writes in one step. So of several writes that
        /// were decided on one read, exactly one succeeds.
        #[test]
        fn of_the_writes_based_on_one_read_one_goes_through() {
            const WRITERS: usize = 8;
            let store = MemoryStore::default();
            let mut volume = api::LocalPathVolume::new("pv-1", spec(0));
            store.stamp(&mut volume);
            store.volumes.lock().unwrap().insert("pv-1".into(), volume);
            for round in 0..2000 {
                let read = store.get("pv-1").unwrap();
                let start = Barrier::new(WRITERS);
                let written = std::thread::scope(|scope| {
                    let writers: Vec<_> = (0..WRITERS)
                        .map(|_| {
                            scope.spawn(|| {
                                start.wait();
                                store.update_unchanged(&read, |v| v.spec.size_bytes += 1).unwrap()
                            })
                        })
                        .collect();
                    writers.into_iter().map(|w| w.join().unwrap()).filter(|w| *w).count()
                });
                assert_eq!(written, 1, "round {round}");
                assert_eq!(store.get("pv-1").unwrap().spec.size_bytes, round + 1, "round {round}");
            }
        }
    }
}
