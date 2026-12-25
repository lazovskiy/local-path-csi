//! Migrations to another node. The target node copies the volumes of a `LocalVolumeMigration` while
//! their pods are running. Then the controller evicts the pods, the last pass of the copy runs, and
//! all volumes are handed over to the target node together.
//!
//! Only the controller that is the leader runs migrations. It moves every migration one step at a
//! time. A step reads the current state, decides what to do, writes the decision to the status of
//! the migration, and then does it. If another writer changes the migration first, the write fails
//! and the next pass repeats the step.
//!
//! The operations of a migration record what the migration did on the nodes. So when a migration is
//! deleted half way, the controller finishes the work from the operations alone: it cancels the
//! move, or, if one of the volumes is already handed over, it completes the move.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use k8s_openapi::api::core::v1::Pod;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::OwnerReference;
use kube::Resource;
use kube::core::{Selector, SelectorExt};
use tokio::sync::watch;
use tonic::Status;

use super::ControllerService;
use crate::store::pod_claims;
use crate::{api, events, store};

/// How long the pods may take to stop and release the volumes when the migration sets no
/// `cutoverTimeout`.
pub const DEFAULT_CUTOVER_TIMEOUT: Duration = Duration::from_secs(30 * 60);
/// How much longer than `cutoverTimeout` the agent keeps a finished warm copy. The margin is needed
/// because the migration can wait for the target node before it starts the cutover.
pub(super) const RETAIN_MARGIN: Duration = Duration::from_secs(15 * 60);
/// How many times the controller evicts the pods of the volumes that start on a node other than the
/// target node after the hand over.
const STRAY_EVICTIONS: u32 = 5;

/// Returns the `cutoverTimeout` of `migration` in seconds, or the default when the spec sets none.
/// Returns `None` when the value in the spec is not a positive duration.
pub(super) fn cutover_timeout(migration: &api::LocalVolumeMigration) -> Option<u64> {
    match migration.spec.cutover_timeout.as_deref() {
        None => Some(DEFAULT_CUTOVER_TIMEOUT.as_secs()),
        Some(text) => crate::parse_duration(text).filter(|seconds| *seconds > 0),
    }
}

/// Returns the first 8 characters of a uid. This is enough to tell apart the operations of two
/// migrations of one volume.
fn short(uid: &str) -> &str {
    uid.get(..8).unwrap_or(uid)
}

/// Builds the `clientRef` that the operations of `migration` carry.
pub(super) fn client_ref(migration: &api::LocalVolumeMigration) -> api::ClientRef {
    api::ClientRef {
        api_version: api::LocalVolumeMigration::api_version(&()).into_owned(),
        kind: api::LocalVolumeMigration::kind(&()).into_owned(),
        namespace: migration.metadata.namespace.clone(),
        name: migration.metadata.name.clone().unwrap_or_default(),
        uid: migration.metadata.uid.clone().unwrap_or_default(),
    }
}

/// Returns the name of the operation of `kind` that a migration creates for `volume`. A `Sync` gets
/// its name from `sync_name`, which depends only on the volume and its generation: there is one
/// `Sync` per volume and generation, and the agent reports the copy in it.
pub(super) fn operation_name(
    kind: api::OperationType,
    volume: &api::LocalPathVolume,
    client: &api::ClientRef,
) -> String {
    let name = volume.metadata.name.as_deref().unwrap_or_default();
    match kind {
        api::OperationType::Sync => {
            api::LocalCSIAgentOperation::sync_name(name, volume.metadata.generation.unwrap_or(0))
        }
        api::OperationType::Copy => format!("{name}-copy-{}", short(&client.uid)),
        api::OperationType::Cancel | api::OperationType::Unknown => format!("{name}-cancel-{}", short(&client.uid)),
    }
}

/// Builds the operation of `kind` that `client` asks the agent of `node` to run for `volume` in its
/// current state. `retain` is how many seconds the agent keeps a `Copy` after it completes.
pub(super) fn operation(
    client: &api::ClientRef,
    kind: api::OperationType,
    volume: &api::LocalPathVolume,
    node: &str,
    retain: u64,
) -> api::LocalCSIAgentOperation {
    let name = volume.metadata.name.clone().unwrap_or_default();
    let (source, pool) = (volume.data_node().to_string(), volume.spec.pool.clone());
    let spec = api::LocalCSIAgentOperationSpec {
        kind,
        node: node.to_string(),
        client_ref: client.clone(),
        volume: name.clone(),
        volume_generation: volume.metadata.generation.unwrap_or(0),
        sync: (kind == api::OperationType::Sync).then(|| api::SyncSpec {
            source_node: source.clone(),
            pool: pool.clone(),
            verify: Some(api::Verify::Checksum),
        }),
        copy: (kind == api::OperationType::Copy).then(|| api::CopySpec {
            source_node: source.clone(),
            pool: pool.clone(),
            retain_for_seconds: retain,
            description: None,
        }),
        parallelism: None,
    };
    let mut operation = api::LocalCSIAgentOperation::new(&operation_name(kind, volume, client), spec);
    operation.metadata.labels = Some(
        [(crate::volume_label().to_string(), name.clone()), (crate::client_label().to_string(), client.uid.clone())]
            .into(),
    );
    // The volume owns the operation, so the operation is deleted together with the volume. The
    // migration cannot be the owner: a namespaced object cannot own a cluster-scoped one.
    if let Some(uid) = volume.metadata.uid.clone() {
        operation.metadata.owner_references = Some(vec![OwnerReference {
            api_version: api::LocalPathVolume::api_version(&()).into_owned(),
            kind: api::LocalPathVolume::kind(&()).into_owned(),
            name,
            uid,
            controller: None,
            block_owner_deletion: None,
        }]);
    }
    operation
}

/// Sets how many parts of the volume the operation copies at the same time. `parallelism` is the
/// value from the spec of the migration, or the value of the previous operation in the same chain.
fn in_parts(mut operation: api::LocalCSIAgentOperation, parallelism: Option<u32>) -> api::LocalCSIAgentOperation {
    operation.spec.parallelism = parallelism;
    operation
}

/// Builds the `Copy` that `client` asks the agent of the node of `volume` to run for a change of
/// StorageClass. The agent makes the copy on the same node, in the pool of `description`, as a
/// volume that `description` describes.
pub(super) fn copy_in_place(
    client: &api::ClientRef,
    volume: &api::LocalPathVolume,
    description: &api::LocalPathVolumeSpec,
    retain: u64,
) -> api::LocalCSIAgentOperation {
    let mut copy = operation(client, api::OperationType::Copy, volume, volume.data_node(), retain);
    if let Some(spec) = copy.spec.copy.as_mut() {
        spec.description = Some(description.clone());
    }
    copy
}

/// Builds the `Sync` (the last pass of the copy) of `volume` to `node` for `client`.
pub(super) fn last_pass(
    client: &api::ClientRef,
    volume: &api::LocalPathVolume,
    node: &str,
) -> api::LocalCSIAgentOperation {
    operation(client, api::OperationType::Sync, volume, node, 0)
}

/// Returns the migration, other than the one with `uid`, that holds the volume with `volume_uid`:
/// it lists the volume in `status.volumes` and has not ended. A migration that changes a
/// StorageClass without a copy creates no operation, so `status.volumes` is the only place that
/// shows that the volume is taken.
pub(crate) fn holder<'a>(
    migrations: &'a [api::LocalVolumeMigration],
    uid: &str,
    volume_uid: &str,
) -> Option<&'a api::LocalVolumeMigration> {
    migrations.iter().find(|other| {
        let Some(status) = other.status.as_ref() else { return false };
        other.metadata.uid.as_deref().unwrap_or_default() != uid
            && !matches!(status.phase, None | Some(api::MigrationPhase::Succeeded | api::MigrationPhase::Failed))
            && status.volumes.iter().any(|volume| volume.volume_uid == volume_uid)
    })
}

/// Builds the reason why another migration cannot take a volume that migration `other` holds.
pub(super) fn held_by(other: &api::LocalVolumeMigration) -> String {
    let of = other.metadata.namespace.as_deref().map(|ns| format!("{ns}/")).unwrap_or_default();
    format!("is being migrated by LocalVolumeMigration {of}{}", other.metadata.name.as_deref().unwrap_or_default())
}

/// Returns `true` when the pod has not finished: it is running or is going to run.
pub(super) fn alive(pod: &Pod) -> bool {
    let phase = pod.status.as_ref().and_then(|status| status.phase.as_deref());
    !matches!(phase, Some("Succeeded" | "Failed"))
}

pub(super) fn terminating(pod: &Pod) -> bool {
    pod.metadata.deletion_timestamp.is_some()
}

pub(super) fn pod_name(pod: &Pod) -> &str {
    pod.metadata.name.as_deref().unwrap_or_default()
}

/// Returns the node that the pod is bound to, if any.
fn node_of(pod: &Pod) -> Option<&str> {
    pod.spec.as_ref()?.node_name.as_deref().filter(|node| !node.is_empty())
}

pub(super) fn created(pod: &Pod) -> Option<u64> {
    u64::try_from(pod.metadata.creation_timestamp.as_ref()?.0.as_second()).ok()
}

pub(super) fn seconds(time: Option<&k8s_openapi::apimachinery::pkg::apis::meta::v1::Time>) -> Option<u64> {
    u64::try_from(time?.0.as_second()).ok()
}

/// Says why the pod cannot be moved by an eviction. Returns `None` when it can: the pod has a
/// controller that starts it again, and the controller is not a Job or a DaemonSet.
pub(super) fn unmovable(pod: &Pod) -> Option<String> {
    let name = pod_name(pod);
    let owners = pod.metadata.owner_references.iter().flatten();
    let Some(owner) = owners.into_iter().find(|owner| owner.controller == Some(true)) else {
        return Some(format!("pod {name} has no controller that would start it again once it is evicted"));
    };
    match owner.kind.as_str() {
        "Job" => {
            Some(format!("pod {name} belongs to Job {}: an evicted pod of a Job does not start again", owner.name))
        }
        "DaemonSet" => {
            Some(format!("pod {name} belongs to DaemonSet {}, which keeps its pods on their nodes", owner.name))
        }
        _ => None,
    }
}

/// Formats a list for a message: `a, b and c`.
pub(super) fn listed<T: AsRef<str>>(items: &[T]) -> String {
    match items {
        [] => String::new(),
        [one] => one.as_ref().to_string(),
        [rest @ .., last] => {
            format!("{} and {}", rest.iter().map(AsRef::as_ref).collect::<Vec<_>>().join(", "), last.as_ref())
        }
    }
}

/// The volumes of a migration: each entry of `status.volumes`, written at admission, with the
/// `LocalPathVolume` as it is now.
pub(super) type Current = Vec<(api::MigratedVolume, api::LocalPathVolume)>;

impl<S: store::Store + store::Migrations> ControllerService<S> {
    /// Runs one step of every migration, in a loop. The loop works only while this controller is
    /// the leader, and ends when the process is told to stop.
    pub async fn migrate(self: Arc<Self>, mut leading: watch::Receiver<bool>) {
        loop {
            if leading.wait_for(|leads| *leads).await.is_err() {
                return;
            }
            self.migrate_once(crate::unix_now()).await;
            if self.pause(self.attachment_check).await.is_err() {
                return;
            }
        }
    }

    /// Runs one step of every migration at time `now`, then cleans up what deleted migrations left
    /// on the nodes.
    pub(super) async fn migrate_once(&self, now: u64) {
        let migrations = match self.store.migrations().await {
            Ok(migrations) => migrations,
            Err(e) => {
                tracing::warn!(error = %e, "cannot read the migrations");
                return;
            }
        };
        for migration in &migrations {
            if let Err(e) = self.step(migration, now).await {
                let name = migration.metadata.name.as_deref().unwrap_or_default();
                tracing::warn!(migration = %name, error = %e.message(), "cannot take the migration further");
            }
        }
        if let Err(e) = self.tidy(&migrations).await {
            tracing::warn!(error = %e.message(), "cannot settle what deleted migrations left");
        }
    }

    async fn step(&self, migration: &api::LocalVolumeMigration, now: u64) -> Result<(), Status> {
        if migration.metadata.deletion_timestamp.is_some() {
            return Ok(());
        }
        if let Some(class) = migration.spec.target_storage_class.as_deref() {
            return self.change_class(migration, class, now).await;
        }
        match migration.status.as_ref().and_then(|status| status.phase) {
            None => self.admit(migration, now).await,
            Some(api::MigrationPhase::Precopying) => self.precopy(migration, now).await,
            Some(api::MigrationPhase::CuttingOver) => self.cut_over(migration, now).await,
            Some(api::MigrationPhase::Finishing) => self.finish(migration, now).await,
            Some(api::MigrationPhase::RollingBack) => self.roll_back(migration, now).await,
            Some(api::MigrationPhase::Succeeded | api::MigrationPhase::Failed | api::MigrationPhase::Unknown) => Ok(()),
        }
    }

    /// Writes the status of the migration. Returns `false` when the migration changed in the
    /// meantime; the next pass repeats the step.
    pub(super) async fn write(
        &self,
        migration: &api::LocalVolumeMigration,
        status: api::LocalVolumeMigrationStatus,
    ) -> Result<bool, Status> {
        Ok(self.store.set_migration_status(migration, &status).await?)
    }

    /// Writes the phase and the message to the status; `change` can set other fields of the status.
    /// When the write succeeds, it also logs the message and sends the event `notice`. Returns
    /// `false` when the migration changed in the meantime.
    pub(super) async fn enter(
        &self,
        migration: &api::LocalVolumeMigration,
        phase: api::MigrationPhase,
        notice: events::Notice,
        change: impl FnOnce(&mut api::LocalVolumeMigrationStatus),
    ) -> Result<bool, Status> {
        let mut status = migration.status.clone().unwrap_or_default();
        status.phase = Some(phase);
        status.message = Some(notice.note.clone());
        change(&mut status);
        let written = self.write(migration, status).await?;
        if written {
            let (namespace, name) = (migration.metadata.namespace.as_deref(), migration.metadata.name.as_deref());
            tracing::info!(
                namespace = namespace.unwrap_or_default(),
                migration = name.unwrap_or_default(),
                ?phase,
                "{}",
                notice.note
            );
            self.announce(migration, &notice).await;
        }
        Ok(written)
    }

    pub(super) async fn announce(&self, migration: &api::LocalVolumeMigration, notice: &events::Notice) {
        if let Some(events) = &self.events {
            events.migration(migration, notice).await;
        }
    }

    /// Writes `message` to `status.message`, to say what the migration waits for. Does nothing when
    /// the status already has this message.
    pub(super) async fn note(&self, migration: &api::LocalVolumeMigration, message: String) -> Result<(), Status> {
        let mut status = migration.status.clone().unwrap_or_default();
        if status.message.as_deref() != Some(message.as_str()) {
            status.message = Some(message);
            self.write(migration, status).await?;
        }
        Ok(())
    }

    /// Cancels the move for `reason`: moves the migration to `RollingBack`.
    async fn give_up(&self, migration: &api::LocalVolumeMigration, reason: String) -> Result<(), Status> {
        let notice = events::Notice::warning("MigrationRollingBack", format!("the move is called back: {reason}"));
        self.enter(migration, api::MigrationPhase::RollingBack, notice, |_| {}).await.map(|_| ())
    }

    /// Returns the pods in `namespace` that have not finished and use one of `claims`.
    pub(super) async fn users(&self, namespace: &str, claims: &[String]) -> Result<Vec<Pod>, Status> {
        let pods = self.store.pods(namespace).await?;
        Ok(pods.into_iter().filter(|pod| alive(pod) && pod_claims(pod).iter().any(|c| claims.contains(c))).collect())
    }

    /// Returns the `LocalPathVolume` that the claim is bound to, or `None` when the claim is not
    /// bound to a volume of this driver.
    async fn volume_of_claim(&self, namespace: &str, claim: &str) -> Result<Option<api::LocalPathVolume>, Status> {
        let Some(name) = self.store.claim_volume(namespace, claim).await? else { return Ok(None) };
        Ok(self.store.volume(&name).await?)
    }

    /// Says why the agent of `node` cannot take part in a migration. Returns `None` when it can.
    async fn unable(&self, node: &str) -> Result<Option<String>, Status> {
        let local_node = self.store.node(node).await?;
        let status = local_node.as_ref().and_then(|node| node.status.as_ref());
        let capable = status.is_some_and(|status| status.capabilities.iter().any(|c| c == api::CAPABILITY_OPERATIONS));
        if !capable {
            return Ok(Some(format!(
                "the agent of node {node} cannot be asked for copies: it is not running, or runs an older version"
            )));
        }
        self.silent(node).await
    }

    /// Says for how long the agent of `node` has not reported, when this is longer than the agent
    /// timeout: the controller then treats the agent as down. Returns `None` when the agent reports
    /// in time.
    pub(super) async fn silent(&self, node: &str) -> Result<Option<String>, Status> {
        let local_node = self.store.node(node).await?;
        let age =
            local_node.as_ref().and_then(|node| node.status.as_ref()).and_then(|s| s.report_age(crate::unix_now()));
        Ok(match age {
            Some(age) if age <= self.agent_timeout.as_secs() => None,
            Some(age) => Some(format!("the agent of node {node} has not reported for {age} seconds")),
            None => Some(format!("the agent of node {node} has never reported")),
        })
    }

    /// Returns the claims of the migration with their volumes: the claims in `spec.claims`, or the
    /// claims of this driver used by the pods that match `spec.podSelector`. The inner `Err` says
    /// why the migration cannot be done. `pods` are the pods of the namespace that have not
    /// finished.
    pub(super) async fn chosen(
        &self,
        migration: &api::LocalVolumeMigration,
        pods: &[Pod],
    ) -> Result<Result<Vec<(String, api::LocalPathVolume)>, String>, Status> {
        let namespace = migration.metadata.namespace.as_deref().unwrap_or_default();
        if cutover_timeout(migration).is_none() {
            let given = migration.spec.cutover_timeout.as_deref().unwrap_or_default();
            return Ok(Err(format!("cutoverTimeout {given:?} is not a duration such as 30s, 30m or 1h")));
        }
        let most = crate::transfer::MOST_PARTS;
        if let Some(given) = migration.spec.parallelism.filter(|parts| !(1..=most).contains(parts)) {
            return Ok(Err(format!("parallelism {given} is not from 1 to {most}")));
        }

        let mut claims: Vec<String> = Vec::new();
        if let Some(selector) = &migration.spec.pod_selector {
            let selector = match Selector::try_from(selector.clone()) {
                Ok(selector) => selector,
                Err(e) => return Ok(Err(format!("podSelector: {e}"))),
            };
            let chosen: Vec<&Pod> = pods
                .iter()
                .filter(|pod| selector.matches(pod.metadata.labels.as_ref().unwrap_or(&BTreeMap::new())))
                .collect();
            if chosen.is_empty() {
                return Ok(Err(format!("no pod of namespace {namespace} matches the podSelector")));
            }
            for claim in chosen.iter().flat_map(|pod| pod_claims(pod)) {
                if !claims.contains(&claim) && self.volume_of_claim(namespace, &claim).await?.is_some() {
                    claims.push(claim);
                }
            }
            if claims.is_empty() {
                return Ok(Err("the pods of the podSelector use no claim of this driver".into()));
            }
        } else {
            for claim in &migration.spec.claims {
                if !claims.contains(claim) {
                    claims.push(claim.clone());
                }
            }
        }

        let mut found = Vec::new();
        for claim in &claims {
            let Some(name) = self.store.claim_volume(namespace, claim).await? else {
                return Ok(Err(format!("claim {claim} does not exist or is not bound")));
            };
            let Some(volume) = self.store.volume(&name).await? else {
                return Ok(Err(format!("claim {claim} is not a volume of this driver")));
            };
            found.push((claim.clone(), volume));
        }
        Ok(Ok(found))
    }

    /// Returns the volumes that the migration must move to `targetNode`; the volumes that are
    /// already there are left out. The inner `Err` says why the migration cannot be done.
    async fn resolve(
        &self,
        migration: &api::LocalVolumeMigration,
    ) -> Result<Result<Vec<api::MigratedVolume>, String>, Status> {
        let namespace = migration.metadata.namespace.as_deref().unwrap_or_default();
        let target = migration.spec.target_node.as_str();
        if target.is_empty() {
            return Ok(Err("the spec names neither targetNode nor targetStorageClass".into()));
        }
        let pods: Vec<Pod> = self.store.pods(namespace).await?.into_iter().filter(alive).collect();
        let found = match self.chosen(migration, &pods).await? {
            Ok(found) => found,
            Err(why) => return Ok(Err(why)),
        };
        let claims: Vec<String> = found.iter().map(|(claim, _)| claim.clone()).collect();

        let users: Vec<&Pod> = pods.iter().filter(|pod| pod_claims(pod).iter().any(|c| claims.contains(c))).collect();
        for pod in &users {
            for claim in pod_claims(pod) {
                if !claims.contains(&claim) && self.volume_of_claim(namespace, &claim).await?.is_some() {
                    return Ok(Err(format!(
                        "pod {} also uses claim {claim}: the volumes of a pod move together, name that claim as well",
                        pod_name(pod)
                    )));
                }
            }
            if let Some(why) = unmovable(pod) {
                return Ok(Err(why));
            }
        }
        let nodes: BTreeSet<&str> = users.iter().filter_map(|pod| node_of(pod)).collect();
        if nodes.len() > 1 {
            let nodes: Vec<&str> = nodes.into_iter().collect();
            return Ok(Err(format!(
                "the pods run on nodes {}: a migration moves the pods of one node",
                listed(&nodes)
            )));
        }

        if !self.store.node_exists(target).await? {
            return Ok(Err(format!("node {target} does not exist")));
        }
        if let Some(why) = self.unable(target).await? {
            return Ok(Err(why));
        }
        let operations = self.store.operations().await?;
        let migrations = self.store.migrations().await?;
        let uid = migration.metadata.uid.as_deref().unwrap_or_default();
        let mut admitted = Vec::new();
        let mut needed: BTreeMap<String, u64> = BTreeMap::new();
        for (claim, volume) in found {
            let name = volume.metadata.name.clone().unwrap_or_default();
            let refuse = |why: &str| Ok(Err(format!("the volume of claim {claim} {why}")));
            if volume.metadata.deletion_timestamp.is_some() {
                return refuse("is being deleted");
            }
            if volume.brought_back() {
                return refuse("was brought back from its directory and waits for the approval of an administrator");
            }
            if volume.phase() != Some(api::Phase::Ready) {
                return refuse("is not ready");
            }
            if let Some(node) = volume.destination() {
                return refuse(&format!("is on its way to node {node}"));
            }
            let other = operations.iter().find(|op| {
                op.spec.volume == name
                    && op.of_a_migration()
                    && op.spec.client_ref.uid != uid
                    && matches!(op.spec.kind, api::OperationType::Copy | api::OperationType::Sync)
                    && op.chain_open(&operations)
            });
            if let Some(other) = other {
                let client = &other.spec.client_ref;
                let of = client.namespace.as_deref().map(|ns| format!("{ns}/")).unwrap_or_default();
                return refuse(&format!("is being migrated by {} {of}{}", client.kind, client.name));
            }
            if let Some(other) = holder(&migrations, uid, volume.metadata.uid.as_deref().unwrap_or_default()) {
                return refuse(&held_by(other));
            }
            // The scheduler puts the pods on the target node because of the node label of the
            // volume. A PersistentVolume created by an earlier version does not require this label,
            // so its pods would not follow the volume.
            let persistent_volume = self.store.persistent_volume(&name).await?;
            if persistent_volume.is_some_and(|pv| !super::placement::follows_label(&pv)) {
                return refuse(&format!(
                    "has PersistentVolume {name} with the node affinity of an earlier version: convert it with hack/convert-pv.sh"
                ));
            }
            if volume.data_node() == target {
                continue;
            }
            let source = volume.data_node().to_string();
            if let Some(why) = self.unable(&source).await? {
                return Ok(Err(why));
            }
            match self.room_for(target, &volume).await? {
                Err(closed) => return Ok(Err(closed.to_string())),
                Ok(free) => {
                    let pool = volume.spec.pool.as_str();
                    let total = needed.entry(pool.to_string()).or_default();
                    *total += volume.spec.size_bytes;
                    if free < *total {
                        return Ok(Err(format!("pool {pool} on node {target} has {free} bytes left, {total} needed")));
                    }
                }
            }
            let volume_uid = volume.metadata.uid.clone().unwrap_or_default();
            admitted.push(api::MigratedVolume { claim, volume: name, volume_uid, source_node: source });
        }
        Ok(Ok(admitted))
    }

    async fn admit(&self, migration: &api::LocalVolumeMigration, now: u64) -> Result<(), Status> {
        let target = migration.spec.target_node.clone();
        let started = Some(api::time(now));
        match self.resolve(migration).await? {
            Err(why) => {
                let notice = events::Notice::warning("MigrationRefused", why);
                self.enter(migration, api::MigrationPhase::Failed, notice, |status| {
                    (status.started_at, status.completed_at) = (started.clone(), started.clone());
                })
                .await?;
            }
            Ok(volumes) if volumes.is_empty() => {
                let notice =
                    events::Notice::normal("MigrationSucceeded", format!("the volumes are on node {target} already"));
                self.enter(migration, api::MigrationPhase::Succeeded, notice, |status| {
                    (status.started_at, status.completed_at) = (started.clone(), started.clone());
                    status.downtime_seconds = Some(0);
                })
                .await?;
            }
            Ok(volumes) => {
                let claims: Vec<&str> = volumes.iter().map(|v| v.claim.as_str()).collect();
                let note = format!("claims {} are copied to node {target} while their pods run", listed(&claims));
                self.enter(
                    migration,
                    api::MigrationPhase::Precopying,
                    events::Notice::normal("MigrationStarted", note),
                    |status| {
                        status.volumes = volumes;
                        status.started_at = started;
                    },
                )
                .await?;
            }
        }
        Ok(())
    }

    /// Returns the volumes of the migration as they are now. The inner `Err` says why the migration
    /// cannot continue: a volume or a claim was deleted.
    pub(super) async fn current(
        &self,
        migration: &api::LocalVolumeMigration,
    ) -> Result<Result<Current, String>, Status> {
        let namespace = migration.metadata.namespace.as_deref().unwrap_or_default();
        let listed = migration.status.as_ref().map(|status| status.volumes.clone()).unwrap_or_default();
        let mut current = Vec::new();
        for entry in listed {
            let volume = self.store.volume(&entry.volume).await?;
            let volume = volume.filter(|v| v.metadata.uid.as_deref().unwrap_or_default() == entry.volume_uid);
            let Some(volume) = volume.filter(|v| v.metadata.deletion_timestamp.is_none()) else {
                return Ok(Err(format!("the volume of claim {} is being deleted or gone", entry.claim)));
            };
            if self.store.claim_volume(namespace, &entry.claim).await?.as_deref() != Some(entry.volume.as_str()) {
                return Ok(Err(format!("claim {} is gone", entry.claim)));
            }
            current.push((entry, volume));
        }
        Ok(Ok(current))
    }

    /// Returns the pods that use the volumes of the migration, have not finished, and are bound to
    /// a node other than the target node or to no node yet.
    async fn away(&self, migration: &api::LocalVolumeMigration, current: &Current) -> Result<Vec<Pod>, Status> {
        let namespace = migration.metadata.namespace.as_deref().unwrap_or_default();
        let claims: Vec<String> = current.iter().map(|(entry, _)| entry.claim.clone()).collect();
        let target = migration.spec.target_node.as_str();
        Ok(self.users(namespace, &claims).await?.into_iter().filter(|pod| node_of(pod) != Some(target)).collect())
    }

    /// Copies the volumes to the target node while the pods are running. When all copies are done,
    /// it checks that the cutover can start and starts it.
    async fn precopy(&self, migration: &api::LocalVolumeMigration, now: u64) -> Result<(), Status> {
        let current = match self.current(migration).await? {
            Ok(current) => current,
            Err(why) => return self.give_up(migration, why).await,
        };
        let target = migration.spec.target_node.as_str();
        if let Some(why) = self.silent(target).await? {
            return self.give_up(migration, why).await;
        }
        let client = client_ref(migration);
        let retain = cutover_timeout(migration).unwrap_or_default() + RETAIN_MARGIN.as_secs();
        let operations = self.store.operations().await?;
        let has = |volume: &api::LocalPathVolume| {
            let name = operation_name(api::OperationType::Copy, volume, &client);
            operations.iter().find(|op| op.metadata.name.as_deref() == Some(name.as_str())).cloned()
        };
        let missing: Vec<&api::LocalPathVolume> = current.iter().map(|(_, v)| v).filter(|v| has(v).is_none()).collect();
        if !missing.is_empty() {
            // Hold the placement lock while the free space is checked and the operations are
            // created, so that no other placement takes the same space in between.
            let _placing = self.placing.lock().await;
            let mut pools: BTreeMap<&str, u64> = BTreeMap::new();
            for volume in &missing {
                *pools.entry(volume.spec.pool.as_str()).or_default() += volume.spec.size_bytes;
            }
            for (pool, needed) in pools {
                match self.free_bytes(target, pool).await? {
                    Err(closed) => return self.give_up(migration, closed.to_string()).await,
                    Ok(free) if free < needed => {
                        let why = format!("pool {pool} on node {target} has {free} bytes left, {needed} needed");
                        return self.give_up(migration, why).await;
                    }
                    Ok(_) => {}
                }
            }
            for volume in missing {
                let copy = operation(&client, api::OperationType::Copy, volume, target, retain);
                self.store.create_operation(&in_parts(copy, migration.spec.parallelism)).await?;
            }
            return Ok(());
        }
        let copied =
            current.iter().filter(|(_, v)| has(v).is_some_and(|op| op.state() == Some(api::TransferState::Copied)));
        let copied = copied.count();
        if copied < current.len() {
            let note = format!(
                "copying the volumes to node {target} while their pods run: {copied} of {} copied",
                current.len()
            );
            return self.note(migration, note).await;
        }

        // Run these checks before the fence: if something blocks the cutover now, the pods keep
        // running.
        let travelling = current.iter().find_map(|(entry, v)| Some((&entry.claim, v.destination()?)));
        if let Some((claim, node)) = travelling {
            let note = format!("the volume of claim {claim} is on its way to node {node}, after a pod: waiting");
            return self.note(migration, note).await;
        }
        if !self.store.schedulable(target).await? {
            return self
                .note(migration, format!("node {target} is closed for scheduling: waiting until it opens"))
                .await;
        }
        let namespace = migration.metadata.namespace.as_deref().unwrap_or_default();
        for pod in self.away(migration, &current).await? {
            if let store::Eviction::Refused(why) = self.store.evict(namespace, pod_name(&pod), true).await? {
                let note = format!("pod {} cannot be evicted now ({why}): waiting", pod_name(&pod));
                return self.note(migration, note).await;
            }
        }
        let note = format!("the volumes are sent to node {target}, their pods are evicted");
        let notice = events::Notice::normal("MigrationCutover", note);
        self.enter(migration, api::MigrationPhase::CuttingOver, notice, |status| {
            status.cutover_started_at = Some(api::time(now));
        })
        .await
        .map(|_| ())
    }

    /// Sets `spec.node` of the volumes to the target node, evicts their pods, runs the last pass,
    /// and then hands over all volumes at once.
    async fn cut_over(&self, migration: &api::LocalVolumeMigration, now: u64) -> Result<(), Status> {
        let current = match self.current(migration).await? {
            Ok(current) => current,
            Err(why) => return self.give_up(migration, why).await,
        };
        let target = migration.spec.target_node.as_str();
        if let Some(why) = self.silent(target).await? {
            return self.give_up(migration, why).await;
        }
        let status = migration.status.clone().unwrap_or_default();
        let started = seconds(status.cutover_started_at.as_ref()).unwrap_or(now);
        let timeout = cutover_timeout(migration).unwrap_or_default();
        if now >= started.saturating_add(timeout) {
            let why = format!(
                "the volumes were not let go within {}",
                migration.spec.cutover_timeout.as_deref().unwrap_or("30m")
            );
            return self.give_up(migration, why).await;
        }

        // The fence: set `spec.node` to the target node. After that the node that holds the data
        // does not mount the volumes any more.
        let mut fenced = true;
        for (entry, volume) in &current {
            if volume.spec.node == target {
                continue;
            }
            if volume.data_node() != entry.source_node {
                let why =
                    format!("the volume of claim {} has moved to node {} meanwhile", entry.claim, volume.data_node());
                return self.give_up(migration, why).await;
            }
            self.store.set_target(volume, target).await?;
            fenced = false;
        }
        if !fenced {
            return Ok(());
        }
        // Move the node labels of the volumes to the target node before any pod is evicted: the
        // scheduler puts the replacement pod on the node that has the labels.
        let names: Vec<&str> = current.iter().map(|(entry, _)| entry.volume.as_str()).collect();
        self.settle(&names).await?;

        // Only the pods created before the cutover started can have the volumes mounted. Pods
        // created later cannot mount them, so they are not evicted.
        let namespace = migration.metadata.namespace.as_deref().unwrap_or_default();
        let before: Vec<Pod> = self
            .away(migration, &current)
            .await?
            .into_iter()
            .filter(|pod| created(pod).is_none_or(|created| created < started))
            .collect();
        for pod in before.iter().filter(|pod| !terminating(pod)) {
            match self.store.evict(namespace, pod_name(pod), false).await? {
                store::Eviction::Evicted => {
                    let note = format!("pod {} is evicted: its volumes move to node {target}", pod_name(pod));
                    self.announce(migration, &events::Notice::normal("PodEvicted", note)).await;
                }
                store::Eviction::Refused(why) => {
                    let note = format!("pod {} cannot be evicted now ({why}): trying again", pod_name(pod));
                    return self.note(migration, note).await;
                }
            }
        }
        if !before.is_empty() {
            let names: Vec<&str> = before.iter().map(pod_name).collect();
            return self.note(migration, format!("waiting for pods {} to stop", listed(&names))).await;
        }

        // No pod has the volumes mounted now. Create the last pass (`Sync`) for every volume and
        // wait until all of them are copied.
        let client = client_ref(migration);
        let operations = self.store.operations().await?;
        let mut copied = 0;
        for (_, volume) in &current {
            let sync = operations.iter().find(|op| op.syncs(volume) && op.spec.client_ref.uid == client.uid);
            match sync {
                None => {
                    let pass = in_parts(last_pass(&client, volume, target), migration.spec.parallelism);
                    self.store.create_operation(&pass).await?
                }
                Some(sync) if sync.state() == Some(api::TransferState::Copied) => copied += 1,
                Some(_) => {}
            }
        }
        if copied < current.len() {
            let note =
                format!("the last pass copies the volumes to node {target}: {copied} of {} copied", current.len());
            return self.note(migration, note).await;
        }

        // The point of no return. Write the `Finishing` phase first, then hand over the volumes. If
        // the controller stops in between, `finish` completes the hand over.
        let note = format!("the volumes are handed over to node {target}");
        let downtime = now.saturating_sub(started);
        let notice = events::Notice::normal("VolumesHandedOver", note);
        if self
            .enter(migration, api::MigrationPhase::Finishing, notice, |s| s.downtime_seconds = Some(downtime))
            .await?
        {
            for (_, volume) in &current {
                self.hand_over(volume, target).await?;
            }
        }
        Ok(())
    }

    /// Hands over the volumes that are not handed over yet, and evicts the pods that started on
    /// another node. Marks the migration `Succeeded` when the agent of the target node has reported
    /// the volumes `Ready`.
    async fn finish(&self, migration: &api::LocalVolumeMigration, now: u64) -> Result<(), Status> {
        let target = migration.spec.target_node.as_str();
        let client = client_ref(migration);
        let status = migration.status.clone().unwrap_or_default();
        let operations = self.store.operations().await?;
        let mut current: Current = Vec::new();
        let mut over = true;
        for entry in &status.volumes {
            let volume = self.store.volume(&entry.volume).await?;
            let volume = volume.filter(|v| v.metadata.uid.as_deref().unwrap_or_default() == entry.volume_uid);
            // Skip a volume that was deleted in the meantime: there is nothing to move.
            let Some(volume) = volume.filter(|v| v.metadata.deletion_timestamp.is_none()) else { continue };
            if volume.data_node() != target {
                over = false;
                if volume.spec.node != target {
                    self.store.set_target(&volume, target).await?;
                } else {
                    let sync = operations.iter().find(|op| op.syncs(&volume) && op.spec.client_ref.uid == client.uid);
                    match sync {
                        Some(sync) if sync.state() == Some(api::TransferState::Copied) => {
                            self.hand_over(&volume, target).await?
                        }
                        Some(_) => {}
                        // No `Sync` matches the volume: the volume changed after the last pass.
                        // Create one more pass.
                        None => {
                            let pass = in_parts(last_pass(&client, &volume, target), migration.spec.parallelism);
                            self.store.create_operation(&pass).await?
                        }
                    }
                }
            }
            current.push((entry.clone(), volume));
        }
        if !over {
            return self.note(migration, format!("handing the volumes over to node {target}")).await;
        }

        // Evict only the pods that are bound to another node. A pod that is not bound to a node yet
        // will be scheduled to the node that has the labels of the volumes.
        let namespace = migration.metadata.namespace.as_deref().unwrap_or_default();
        let strays: Vec<Pod> = self
            .away(migration, &current)
            .await?
            .into_iter()
            .filter(|pod| !terminating(pod) && node_of(pod).is_some())
            .collect();
        let names: Vec<&str> = strays.iter().map(pod_name).collect();
        if !strays.is_empty() && status.evictions < STRAY_EVICTIONS {
            let mut next = status.clone();
            next.evictions += 1;
            next.message = Some(format!("pods {} are on another node than {target}: they are evicted", listed(&names)));
            if self.write(migration, next).await? {
                for pod in &strays {
                    self.store.evict(namespace, pod_name(pod), false).await?;
                }
            }
            return Ok(());
        }
        let taken = |v: &api::LocalPathVolume| {
            v.phase() == Some(api::Phase::Ready)
                && v.status.as_ref().and_then(|s| s.reported_by.as_deref()) == Some(target)
        };
        if !current.iter().all(|(_, volume)| taken(volume)) {
            return self.note(migration, format!("waiting for the agent of node {target} to take the volumes")).await;
        }
        let note = if strays.is_empty() {
            format!("the volumes and their pods are on node {target}")
        } else {
            format!("the volumes are on node {target}; pods {} keep starting on other nodes", listed(&names))
        };
        let notice = events::Notice::normal("MigrationSucceeded", note);
        self.enter(migration, api::MigrationPhase::Succeeded, notice, |s| s.completed_at = Some(api::time(now)))
            .await
            .map(|_| ())
    }

    /// Cancels the move of every volume, and evicts the pods that were scheduled to the target node
    /// to wait for the volumes. When nothing is left to undo, marks the migration `Failed`.
    async fn roll_back(&self, migration: &api::LocalVolumeMigration, now: u64) -> Result<(), Status> {
        let target = migration.spec.target_node.as_str();
        let client = client_ref(migration);
        let status = migration.status.clone().unwrap_or_default();
        let operations = self.store.operations().await?;
        let mut done = true;
        for entry in &status.volumes {
            let Some(volume) = self.store.volume(&entry.volume).await? else { continue };
            done &= self.call_back(&volume, target, &client, &operations).await?;
        }
        let namespace = migration.metadata.namespace.as_deref().unwrap_or_default();
        let volumes: Vec<&str> = status.volumes.iter().map(|entry| entry.volume.as_str()).collect();
        let claims: Vec<String> = status.volumes.iter().map(|entry| entry.claim.clone()).collect();
        done &= self.release_pods(namespace, &volumes, &claims, target).await?;
        if done {
            let note = status.message.clone().unwrap_or_else(|| "the move is called back".into());
            let notice = events::Notice::warning("MigrationFailed", note);
            self.enter(migration, api::MigrationPhase::Failed, notice, |s| s.completed_at = Some(api::time(now)))
                .await?;
        } else if self.silent(target).await?.is_some() {
            // The agent of the target node does not report. The space on the target node stays
            // reserved until this agent removes the copies, so the message says what the migration
            // waits for.
            let reason = status.message.clone().unwrap_or_default();
            let waiting = format!("the copies on node {target} are removed when its agent is back");
            if !reason.contains(&waiting) {
                self.note(migration, format!("{reason}; {waiting}")).await?;
            }
        }
        Ok(())
    }

    /// Takes one step to undo what `client` started with `volume` on `node`: creates a `Cancel` for
    /// the chain of operations on that node, and sets `spec.node` back to the node that holds the
    /// data. Returns `true` when nothing is left to do.
    async fn call_back(
        &self,
        volume: &api::LocalPathVolume,
        node: &str,
        client: &api::ClientRef,
        operations: &[api::LocalCSIAgentOperation],
    ) -> Result<bool, Status> {
        if volume.metadata.deletion_timestamp.is_some() {
            return Ok(true);
        }
        // When `node` is the node that holds the data, the volume was not moving to another node:
        // it was changing its StorageClass. Undo that change instead.
        if volume.data_node() == node {
            return self.call_back_in_place(volume, client, operations).await;
        }
        let mut done = true;
        let name = operation_name(api::OperationType::Cancel, volume, client);
        match operations.iter().find(|op| op.metadata.name.as_deref() == Some(name.as_str())) {
            None => {
                self.store.create_operation(&operation(client, api::OperationType::Cancel, volume, node, 0)).await?;
                done = false;
            }
            Some(cancel) => done &= cancel.state() == Some(api::TransferState::Completed),
        }
        if volume.spec.node == node {
            let source = volume.data_node().to_string();
            if self.store.set_target(volume, &source).await? {
                let volume_name = volume.metadata.name.as_deref().unwrap_or_default();
                tracing::info!(volume = %volume_name, to = %node, "the move of a migration is called back");
            }
            done = false;
        }
        Ok(done)
    }

    /// Evicts the pods of `claims` that were scheduled to `target` to wait for the volumes of a
    /// cancelled migration. The volumes will not arrive there, so these pods would never start.
    /// First it moves the node labels of the volumes back, so that the replacement pods are
    /// scheduled to the node that holds the data. Returns `true` when no such pod is left.
    async fn release_pods(
        &self,
        namespace: &str,
        volumes: &[&str],
        claims: &[String],
        target: &str,
    ) -> Result<bool, Status> {
        self.settle(volumes).await?;
        let pods = self.users(namespace, claims).await?;
        let there: Vec<&Pod> = pods.iter().filter(|pod| !terminating(pod) && node_of(pod) == Some(target)).collect();
        for pod in &there {
            self.store.evict(namespace, pod_name(pod), false).await?;
        }
        Ok(there.is_empty())
    }

    /// Cleans up what deleted migrations left on the nodes. The operations of one deleted migration
    /// form a group. If one volume of the group is already handed over, the controller completes
    /// the group, because the volumes of a group must never be split between two nodes. Otherwise
    /// it cancels the group.
    async fn tidy(&self, migrations: &[api::LocalVolumeMigration]) -> Result<(), Status> {
        let live: BTreeSet<&str> = migrations.iter().filter_map(|m| m.metadata.uid.as_deref()).collect();
        let operations = self.store.operations().await?;
        let volumes = self.store.volumes().await?;
        let mut groups: BTreeMap<&str, Vec<&api::LocalCSIAgentOperation>> = BTreeMap::new();
        for op in operations.iter().filter(|op| op.of_a_migration() && !live.contains(op.spec.client_ref.uid.as_str()))
        {
            groups.entry(op.spec.client_ref.uid.as_str()).or_default().push(op);
        }
        for (uid, group) in groups {
            let named = |volume: &api::LocalPathVolume, op: &api::LocalCSIAgentOperation| {
                volume.metadata.name.as_deref() == Some(op.spec.volume.as_str())
            };
            // A volume that changes its StorageClass never leaves its node, so the node of its
            // `Sync` does not show whether it is handed over. Such a volume is handed over when
            // `status.from` is not set and its spec keeps the data where the description of the
            // `Copy` keeps it.
            let changed = |volume: &api::LocalPathVolume, op: &api::LocalCSIAgentOperation| {
                let copy = group.iter().find(|other| other.same_chain(op) && other.description().is_some());
                let becomes = copy.and_then(|copy| copy.description());
                volume.status.as_ref().is_none_or(|status| status.from.is_none())
                    && becomes.is_some_and(|becomes| !super::class::moves_data(&volume.spec, becomes))
            };
            let handed = group.iter().any(|op| {
                op.spec.kind == api::OperationType::Sync
                    && op.state() == Some(api::TransferState::Copied)
                    && volumes
                        .iter()
                        .any(|v| named(v, op) && v.data_node() == op.spec.node && (!op.in_place() || changed(v, op)))
            });
            let mut called_back = false;
            for volume in &volumes {
                let fenced = volume.migration(operations.iter()).filter(|op| op.spec.client_ref.uid == uid);
                let open = group.iter().find(|op| {
                    named(volume, op)
                        && matches!(op.spec.kind, api::OperationType::Copy | api::OperationType::Sync)
                        && op.chain_open(&operations)
                        && !op.cancelled(operations.iter())
                });
                let Some(op) = fenced.or(open.copied()) else { continue };
                let client = op.spec.client_ref.clone();
                let node = op.spec.node.clone();
                if handed && fenced.is_some() {
                    let sync = operations.iter().find(|o| o.syncs(volume) && o.spec.client_ref.uid == uid);
                    match sync {
                        Some(sync) if sync.state() == Some(api::TransferState::Copied) => {
                            self.hand_over(volume, &node).await?
                        }
                        Some(_) => {}
                        None => {
                            let pass = in_parts(last_pass(&client, volume, &node), op.spec.parallelism);
                            self.store.create_operation(&pass).await?
                        }
                    }
                } else {
                    self.call_back(volume, &node, &client, &operations).await?;
                    called_back = true;
                }
                // Evict the waiting pods only after a cancelled move to another node. The pods of a
                // volume that stays on its node (a change of StorageClass) are already on the right
                // node.
                if let Some((namespace, claim)) = client.namespace.as_deref().zip(volume.spec.claim.as_ref())
                    && called_back
                    && !op.in_place()
                {
                    let name = volume.metadata.name.as_deref().unwrap_or_default();
                    self.release_pods(namespace, &[name], std::slice::from_ref(&claim.name), &node).await?;
                }
            }
        }
        // A volume still has `status.from`, but no migration holds it and no chain of operations
        // works on it. This is a cancellation that was not finished: finish it here.
        for volume in &volumes {
            let uid = volume.metadata.uid.as_deref().unwrap_or_default();
            if volume.status.as_ref().is_none_or(|status| status.from.is_none())
                || volume.metadata.deletion_timestamp.is_some()
                || holder(migrations, "", uid).is_some()
                || volume.migration(operations.iter()).is_some()
            {
                continue;
            }
            self.set_back(volume).await?;
        }
        Ok(())
    }
}

impl<S: store::Migrations> ControllerService<S> {
    /// Returns the part of the metrics page about migrations, or an empty string when the
    /// migrations cannot be read.
    pub async fn migration_metrics(&self) -> String {
        match self.store.migrations().await {
            Ok(migrations) => crate::metrics::migrations(&migrations),
            Err(e) => {
                tracing::warn!(error = %e, "cannot read the migrations for the metrics");
                String::new()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::Volumes as _;
    use crate::store::memory;

    const GIB: u64 = 1 << 30;
    /// The creation time of the pods in the tests.
    const CREATED: u64 = 1_000;
    const NOW: u64 = 2_000;

    fn pod(name: &str, node: &str, claims: &[&str], owner: Option<&str>) -> Pod {
        let volumes: Vec<_> = claims
            .iter()
            .map(|claim| serde_json::json!({"name": claim, "persistentVolumeClaim": {"claimName": claim}}))
            .collect();
        let owners: Vec<_> = owner
            .map(|kind| serde_json::json!({"apiVersion": "apps/v1", "kind": kind, "name": "app", "uid": "u", "controller": true}))
            .into_iter()
            .collect();
        serde_json::from_value(serde_json::json!({
            "metadata": {"name": name, "namespace": "default", "labels": {"app": "db"}, "ownerReferences": owners,
                         "creationTimestamp": crate::api::timestamp(CREATED)},
            "spec": {"nodeName": node, "containers": [], "volumes": volumes},
            "status": {"phase": "Running"},
        }))
        .unwrap()
    }

    /// Builds the test cluster: nodes a and b with agents that can run copy operations; a ready
    /// `Floating` volume on node a for each of `claims`; pod app-0 of a ReplicaSet that uses them
    /// on node a.
    async fn cluster(claims: &[&str]) -> (Arc<ControllerService<memory::MemoryStore>>, Arc<memory::MemoryStore>) {
        let store = Arc::new(memory::MemoryStore::default());
        store.add_pool("a", "default", 100 * GIB);
        store.add_pool("b", "default", 100 * GIB);
        for claim in claims {
            add_volume(&store, claim, api::Mobility::Floating).await;
        }
        store.add_pod("default", pod("app-0", "a", claims, Some("ReplicaSet")));
        (Arc::new(ControllerService::new(store.clone())), store)
    }

    /// Adds a ready volume `pv-<claim>` on node a, bound to claim `claim` in namespace default.
    async fn add_volume(store: &memory::MemoryStore, claim: &str, mobility: api::Mobility) {
        let name = format!("pv-{claim}");
        let spec = serde_json::json!({"pool": "default", "sizeBytes": GIB, "node": "a", "dirMode": "0770"});
        let spec = api::LocalPathVolumeSpec { mobility, ..serde_json::from_value(spec).unwrap() };
        store.create_volume(&name, spec).await.unwrap();
        store.set_data_node(&name, "a").await.unwrap();
        store.report_ready(&name, "a");
        store.change(&name, |v| v.metadata.uid = Some(format!("uid-{name}")));
        store.bound.lock().unwrap().insert(("default".into(), claim.into()), name);
    }

    fn migration(claims: &[&str], timeout: Option<&str>) -> api::LocalVolumeMigration {
        let spec = api::LocalVolumeMigrationSpec {
            claims: claims.iter().map(|c| c.to_string()).collect(),
            pod_selector: None,
            target_node: "b".into(),
            target_storage_class: None,
            cutover_timeout: timeout.map(str::to_string),
            parallelism: None,
        };
        let mut migration = api::LocalVolumeMigration::new("move", spec);
        migration.metadata.namespace = Some("default".into());
        migration
    }

    fn status(store: &memory::MemoryStore) -> api::LocalVolumeMigrationStatus {
        store.migration("default", "move").and_then(|m| m.status).unwrap_or_default()
    }

    fn phase(store: &memory::MemoryStore) -> Option<api::MigrationPhase> {
        status(store).phase
    }

    /// Makes the agents complete every operation immediately.
    fn agents(store: &memory::MemoryStore) {
        for operation in store.operations.lock().unwrap().values_mut() {
            let state = match operation.spec.kind {
                api::OperationType::Cancel => api::TransferState::Completed,
                _ => api::TransferState::Copied,
            };
            operation.status.get_or_insert_with(Default::default).state = Some(state);
        }
    }

    fn operation_named(store: &memory::MemoryStore, name: &str) -> Option<api::LocalCSIAgentOperation> {
        store.operations.lock().unwrap().get(name).cloned()
    }

    /// Runs passes of the migration loop at `now` until the migration is in phase `expected`. When
    /// `helped` is set, the agents complete their operations after each pass. Panics after 20
    /// passes.
    async fn until_phase(
        service: &ControllerService<memory::MemoryStore>,
        store: &memory::MemoryStore,
        now: u64,
        helped: bool,
        expected: api::MigrationPhase,
    ) {
        for _ in 0..20 {
            if phase(store) == Some(expected) {
                return;
            }
            service.migrate_once(now).await;
            if helped {
                agents(store);
            }
        }
        panic!("never got to {expected:?}: {:?}", status(store));
    }

    #[tokio::test]
    async fn volumes_and_their_pod_move_together_after_a_warm_copy() {
        let (service, store) = cluster(&["data", "wal"]).await;
        store.add_migration(migration(&["data", "wal"], None));

        service.migrate_once(NOW).await;
        assert_eq!(phase(&store), Some(api::MigrationPhase::Precopying), "{:?}", status(&store));
        let listed: Vec<String> =
            status(&store).volumes.iter().map(|v| format!("{}/{}", v.claim, v.source_node)).collect();
        assert_eq!(listed, ["data/a", "wal/a"]);

        service.migrate_once(NOW).await;
        let copy = operation_named(&store, "pv-data-copy-uid-of-m").expect("a warm copy is asked for");
        assert_eq!((copy.spec.kind, copy.spec.node.as_str()), (api::OperationType::Copy, "b"));
        assert_eq!(copy.spec.client_ref.kind, "LocalVolumeMigration");
        assert!(copy.spec.copy.unwrap().retain_for_seconds > DEFAULT_CUTOVER_TIMEOUT.as_secs());
        assert!(operation_named(&store, "pv-wal-copy-uid-of-m").is_some());
        service.migrate_once(NOW).await;
        assert_eq!(store.get("pv-data").unwrap().spec.node, "a", "nothing is fenced while the copy is warm");
        assert!(store.pod("default", "app-0").is_some(), "and the pod runs on");

        agents(&store);
        service.migrate_once(NOW).await;
        assert_eq!(phase(&store), Some(api::MigrationPhase::CuttingOver));
        service.migrate_once(NOW).await;
        for volume in ["pv-data", "pv-wal"] {
            assert_eq!(store.get(volume).unwrap().spec.node, "b", "{volume} is fenced");
            assert_eq!(store.get(volume).unwrap().data_node(), "a");
        }
        service.migrate_once(NOW).await;
        assert_eq!(*store.evicted.lock().unwrap(), [("default".into(), "app-0".into())]);
        // The ReplicaSet creates a new pod in the meantime. The scheduler puts it on the target
        // node, the only node with the labels of the volumes.
        let mut replacement = pod("app-1", "b", &["data", "wal"], Some("ReplicaSet"));
        replacement.metadata.creation_timestamp = Some(api::time(NOW + 1));
        store.add_pod("default", replacement);

        service.migrate_once(NOW + 5).await;
        let generation = store.get("pv-data").unwrap().metadata.generation.unwrap();
        let sync = operation_named(&store, &format!("pv-data-sync-{generation}")).expect("the last pass");
        assert_eq!(sync.spec.sync.as_ref().unwrap().verify, Some(api::Verify::Checksum));
        assert!(sync.for_migration(&store.get("pv-data").unwrap()));
        assert_eq!(store.get("pv-data").unwrap().data_node(), "a", "not handed over before every pass is done");

        agents(&store);
        service.migrate_once(NOW + 7).await;
        assert_eq!(phase(&store), Some(api::MigrationPhase::Finishing));
        assert_eq!(status(&store).downtime_seconds, Some(7));
        for volume in ["pv-data", "pv-wal"] {
            assert_eq!(store.get(volume).unwrap().data_node(), "b", "{volume} is handed over");
        }
        service.migrate_once(NOW + 8).await;
        assert_eq!(phase(&store), Some(api::MigrationPhase::Finishing), "until the target has the volumes");
        store.report_ready("pv-data", "b");
        store.report_ready("pv-wal", "b");
        service.migrate_once(NOW + 9).await;
        assert_eq!(phase(&store), Some(api::MigrationPhase::Succeeded), "{:?}", status(&store));
        assert_eq!(status(&store).completed_at, Some(api::time(NOW + 9)));
        assert_eq!(store.evicted.lock().unwrap().len(), 1, "the pod on the target is left alone");
    }

    #[tokio::test]
    async fn migration_that_cannot_be_done_is_refused_and_touches_nothing() {
        async fn refused(
            prepare: impl AsyncFnOnce(&memory::MemoryStore),
            migration: api::LocalVolumeMigration,
            why: &str,
        ) {
            let (service, store) = cluster(&["data"]).await;
            prepare(&store).await;
            store.add_migration(migration);
            service.migrate_once(NOW).await;
            let status = status(&store);
            assert_eq!(status.phase, Some(api::MigrationPhase::Failed), "{why}: {status:?}");
            let message = status.message.unwrap_or_default();
            assert!(message.contains(why), "{message:?} does not say {why:?}");
            assert!(store.operations.lock().unwrap().is_empty(), "{why}");
            assert_eq!(store.get("pv-data").unwrap().spec.node, "a");
        }
        let plain = || migration(&["data"], None);
        refused(async |s| s.add_pod("default", pod("app-0", "a", &["data"], None)), plain(), "has no controller").await;
        refused(async |s| s.add_pod("default", pod("app-0", "a", &["data"], Some("Job"))), plain(), "Job").await;
        refused(async |s| s.add_pod("default", pod("app-0", "a", &["data"], Some("DaemonSet"))), plain(), "DaemonSet")
            .await;
        refused(
            async |s| {
                add_volume(s, "wal", api::Mobility::Floating).await;
                s.add_pod("default", pod("app-0", "a", &["data", "wal"], Some("ReplicaSet")));
            },
            plain(),
            "also uses claim wal",
        )
        .await;
        refused(async |_| {}, migration(&["data"], Some("soon")), "is not a duration").await;
        refused(async |_| {}, migration(&["other"], None), "claim other does not exist").await;
        refused(
            async |s| s.nodes.lock().unwrap().get_mut("b").unwrap().status.as_mut().unwrap().capabilities.clear(),
            plain(),
            "the agent of node b cannot be asked for copies",
        )
        .await;
        let mut selected = plain();
        selected.spec.claims.clear();
        selected.spec.pod_selector =
            Some(serde_json::from_value(serde_json::json!({"matchLabels": {"app": "db"}})).unwrap());
        refused(
            async |s| {
                add_volume(s, "other", api::Mobility::Floating).await;
                s.add_pod("default", pod("app-1", "b", &["other"], Some("ReplicaSet")));
            },
            selected,
            "the pods run on nodes a and b",
        )
        .await;
    }

    #[tokio::test]
    async fn volume_on_the_target_already_needs_no_move() {
        let (service, store) = cluster(&["data"]).await;
        let mut there = migration(&["data"], None);
        there.spec.target_node = "a".into();
        store.add_migration(there);
        service.migrate_once(NOW).await;
        assert_eq!(phase(&store), Some(api::MigrationPhase::Succeeded));
        assert!(store.operations.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn pods_are_not_stopped_while_a_disruption_budget_forbids_it() {
        let (service, store) = cluster(&["data"]).await;
        store.guarded.lock().unwrap().insert(("default".into(), "app-0".into()));
        store.add_migration(migration(&["data"], None));
        for _ in 0..5 {
            service.migrate_once(NOW).await;
            agents(&store);
        }
        assert_eq!(phase(&store), Some(api::MigrationPhase::Precopying));
        assert!(status(&store).message.unwrap().contains("pod app-0 cannot be evicted now"));
        assert_eq!(store.get("pv-data").unwrap().spec.node, "a", "the volume is not fenced");
        assert!(store.evicted.lock().unwrap().is_empty());

        store.guarded.lock().unwrap().clear();
        until_phase(&service, &store, NOW, true, api::MigrationPhase::Finishing).await;
    }

    #[tokio::test]
    async fn cutover_waits_while_a_volume_follows_a_pod_elsewhere() {
        let (service, store) = cluster(&["data"]).await;
        store.add_pool("c", "default", 100 * GIB);
        store.add_migration(migration(&["data"], None));
        service.migrate_once(NOW).await;
        service.migrate_once(NOW).await;
        agents(&store);
        // The pod moved to node c, and its volume follows it.
        store.change("pv-data", |v| v.spec.node = "c".into());
        service.migrate_once(NOW).await;
        assert_eq!(phase(&store), Some(api::MigrationPhase::Precopying));
        assert!(status(&store).message.unwrap().contains("is on its way to node c"));
        assert_eq!(store.get("pv-data").unwrap().spec.node, "c", "the move after the pod is left alone");
        assert!(store.evicted.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn move_whose_pods_do_not_let_go_in_time_is_called_back() {
        let (service, store) = cluster(&["data"]).await;
        store.lingering.lock().unwrap().insert(("default".into(), "app-0".into()));
        store.add_migration(migration(&["data"], Some("10m")));
        until_phase(&service, &store, NOW, true, api::MigrationPhase::CuttingOver).await;
        for _ in 0..3 {
            service.migrate_once(NOW).await;
        }
        assert_eq!(store.get("pv-data").unwrap().spec.node, "b");
        assert!(status(&store).message.unwrap().contains("waiting for pods app-0 to stop"));
        // In the meantime a pod was scheduled to the target node, because the label of the volume
        // is there.
        store.add_pod("default", pod("app-1", "b", &["data"], Some("ReplicaSet")));

        service.migrate_once(NOW + 600).await;
        assert_eq!(phase(&store), Some(api::MigrationPhase::RollingBack));
        assert!(status(&store).message.unwrap().contains("not let go within 10m"));
        service.migrate_once(NOW + 601).await;
        let cancel = operation_named(&store, "pv-data-cancel-uid-of-m").expect("the copy on b is cancelled");
        assert_eq!((cancel.spec.kind, cancel.spec.node.as_str()), (api::OperationType::Cancel, "b"));
        assert_eq!(store.get("pv-data").unwrap().spec.node, "a", "the volume is sent back");
        assert!(store.pod("default", "app-1").is_none(), "the pod that waits on b is evicted");
        assert_eq!(phase(&store), Some(api::MigrationPhase::RollingBack), "until the cancel is done");
        agents(&store);
        service.migrate_once(NOW + 602).await;
        assert_eq!(phase(&store), Some(api::MigrationPhase::Failed));
        assert_eq!(store.get("pv-data").unwrap().data_node(), "a");
    }

    #[tokio::test]
    async fn target_without_room_fails_the_migration_before_anything_is_copied() {
        let (service, store) = cluster(&["data", "wal"]).await;
        let pools = |store: &memory::MemoryStore, bytes: u64| {
            store.nodes.lock().unwrap().get_mut("b").unwrap().status.as_mut().unwrap().pools[0].allocatable_bytes =
                bytes;
        };
        pools(&store, GIB + GIB / 2);
        store.add_migration(migration(&["data", "wal"], None));
        service.migrate_once(NOW).await;
        assert_eq!(phase(&store), Some(api::MigrationPhase::Failed), "refused: the two do not fit together");
        assert!(status(&store).message.unwrap().contains("has 1610612736 bytes left, 2147483648 needed"));

        // The space is taken between the admission and the creation of the copies.
        let (service, store) = cluster(&["data"]).await;
        store.add_migration(migration(&["data"], None));
        service.migrate_once(NOW).await;
        pools(&store, GIB / 2);
        until_phase(&service, &store, NOW, true, api::MigrationPhase::Failed).await;
        assert!(status(&store).message.unwrap().contains("pool default on node b has"), "{:?}", status(&store));
        let copies =
            store.operations.lock().unwrap().values().filter(|op| op.spec.kind == api::OperationType::Copy).count();
        assert_eq!(copies, 0);
    }

    #[tokio::test]
    async fn migration_deleted_before_the_handover_is_called_back() {
        let (service, store) = cluster(&["data"]).await;
        store.lingering.lock().unwrap().insert(("default".into(), "app-0".into()));
        store.add_migration(migration(&["data"], None));
        until_phase(&service, &store, NOW, true, api::MigrationPhase::CuttingOver).await;
        service.migrate_once(NOW).await;
        assert_eq!(store.get("pv-data").unwrap().spec.node, "b");

        store.migrations.lock().unwrap().clear();
        service.migrate_once(NOW).await;
        assert!(operation_named(&store, "pv-data-cancel-uid-of-m").is_some());
        assert_eq!(store.get("pv-data").unwrap().spec.node, "a");
        agents(&store);
        service.migrate_once(NOW).await;
        let volume = store.get("pv-data").unwrap();
        let operations: Vec<_> = store.operations.lock().unwrap().values().cloned().collect();
        assert!(volume.migration(operations.iter()).is_none());
        let count = operations.len();
        service.migrate_once(NOW).await;
        assert_eq!(store.operations.lock().unwrap().len(), count, "nothing more is asked for");
    }

    #[tokio::test]
    async fn migration_deleted_before_a_copy_is_complete_gives_its_room_back() {
        let (service, store) = cluster(&["data"]).await;
        store.add_migration(migration(&["data"], None));
        service.migrate_once(NOW).await;
        service.migrate_once(NOW).await;
        assert!(operation_named(&store, "pv-data-copy-uid-of-m").is_some());
        store.migrations.lock().unwrap().clear();
        service.migrate_once(NOW).await;
        assert!(operation_named(&store, "pv-data-cancel-uid-of-m").is_some(), "the copy is cancelled");
        assert_eq!(store.get("pv-data").unwrap().spec.node, "a");
    }

    #[tokio::test]
    async fn group_deleted_after_one_volume_is_handed_over_is_completed() {
        let (service, store) = cluster(&["data", "wal"]).await;
        store.add_migration(migration(&["data", "wal"], None));
        until_phase(&service, &store, NOW, true, api::MigrationPhase::CuttingOver).await;
        // Three passes: the fence, the eviction, the last passes.
        for _ in 0..3 {
            service.migrate_once(NOW).await;
            agents(&store);
        }
        assert_eq!(
            phase(&store),
            Some(api::MigrationPhase::CuttingOver),
            "both last passes are done: {:?}",
            status(&store)
        );
        // The controller stopped after the first hand over, and then the migration was deleted.
        service.hand_over(&store.get("pv-data").unwrap(), "b").await.unwrap();
        store.migrations.lock().unwrap().clear();
        service.migrate_once(NOW).await;
        assert_eq!(store.get("pv-wal").unwrap().data_node(), "b", "the other volume follows");
        assert!(operation_named(&store, "pv-wal-cancel-uid-of-m").is_none());
    }

    /// Builds nodes a and b; a `Pinned` volume `pv-data` of claim data on node a, with its
    /// PersistentVolume as csi-provisioner created it; pod app-0 of a ReplicaSet that uses the
    /// volume on node a.
    async fn pinned() -> (Arc<ControllerService<memory::MemoryStore>>, Arc<memory::MemoryStore>) {
        let (service, store) = cluster(&[]).await;
        add_volume(&store, "data", api::Mobility::Pinned).await;
        store.change("pv-data", |v| {
            v.spec.claim =
                Some(serde_json::from_value(serde_json::json!({"namespace": "default", "name": "data"})).unwrap())
        });
        store.add_pod("default", pod("app-0", "a", &["data"], Some("ReplicaSet")));
        let persistent_volume = serde_json::json!({
            "metadata": {
                "name": "pv-data", "uid": "uid-pv-data", "resourceVersion": "7",
                "annotations": {"pv.kubernetes.io/provisioned-by": crate::driver_name()},
                "finalizers": ["kubernetes.io/pv-protection", "external-provisioner.volume.kubernetes.io/finalizer",
                               "external-attacher/local-path-csi"],
            },
            "spec": {
                "capacity": {"storage": "100Mi"},
                "accessModes": ["ReadWriteOnce"],
                "persistentVolumeReclaimPolicy": "Delete",
                "storageClassName": "local",
                "claimRef": {"kind": "PersistentVolumeClaim", "namespace": "default", "name": "data", "uid": "uid-claim", "resourceVersion": "3"},
                "csi": {"driver": crate::driver_name(), "volumeHandle": "pv-data"},
                "nodeAffinity": {"required": {"nodeSelectorTerms": [{"matchExpressions": [
                    {"key": crate::topology_node(), "operator": "In", "values": ["a"]}]}]}},
            },
            "status": {"phase": "Bound"},
        });
        store.add_persistent_volume(serde_json::from_value(persistent_volume).unwrap());
        (service, store)
    }

    /// Runs the migration of the pinned volume up to the hand over. The pod on node a is evicted,
    /// and the pod that its ReplicaSet created in the meantime is not bound to a node yet.
    async fn handed_over(service: &ControllerService<memory::MemoryStore>, store: &memory::MemoryStore) {
        store.add_migration(migration(&["data"], None));
        until_phase(service, store, NOW, true, api::MigrationPhase::CuttingOver).await;
        for _ in 0..4 {
            service.migrate_once(NOW).await;
            if store.pod("default", "app-1").is_none() && store.pod("default", "app-0").is_none() {
                let mut waiting = pod("app-1", "", &["data"], Some("ReplicaSet"));
                waiting.spec.as_mut().unwrap().node_name = None;
                waiting.metadata.creation_timestamp = Some(api::time(NOW + 1));
                store.add_pod("default", waiting);
            }
            agents(store);
        }
        until_phase(service, store, NOW + 5, true, api::MigrationPhase::Finishing).await;
        assert_eq!(store.get("pv-data").unwrap().data_node(), "b");
    }

    fn nodes(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|name| name.to_string()).collect()
    }

    /// Gives the PersistentVolume of `pv-data` the node affinity that this version sets: it
    /// requires a node with the label of the volume.
    fn follow_label(store: &memory::MemoryStore) {
        let mut persistent_volume = store.persistent_volume_named("pv-data").expect("the PersistentVolume");
        persistent_volume.spec.as_mut().unwrap().node_affinity = Some(crate::controller::node_affinity("pv-data"));
        store.add_persistent_volume(persistent_volume);
    }

    #[tokio::test]
    async fn label_of_the_volume_is_on_the_target_when_its_pods_are_stopped() {
        let (service, store) = cluster(&["data"]).await;
        store.lingering.lock().unwrap().insert(("default".into(), "app-0".into()));
        service.place_once().await.unwrap();
        store.add_migration(migration(&["data"], None));
        until_phase(&service, &store, NOW, true, api::MigrationPhase::CuttingOver).await;
        assert_eq!(store.labelled("pv-data"), nodes(&["a"]), "the pods run on a while the copy is warm");
        assert!(store.evicted.lock().unwrap().is_empty());

        // Two passes: the fence, then the eviction.
        for _ in 0..2 {
            service.migrate_once(NOW).await;
        }
        assert_eq!(store.evicted.lock().unwrap().len(), 1, "the pod is told to stop");
        assert!(store.pod("default", "app-0").is_some(), "and has not stopped yet");
        assert_eq!(store.labelled("pv-data"), nodes(&["b"]), "a pod created in its place goes to the target");
        // The loop that places the labels (`place_once`) leaves the label on the target node.
        service.place_once().await.unwrap();
        assert_eq!(store.labelled("pv-data"), nodes(&["b"]));
    }

    #[tokio::test]
    async fn label_of_the_volume_comes_back_when_the_move_is_called_back() {
        let (service, store) = cluster(&["data"]).await;
        store.lingering.lock().unwrap().insert(("default".into(), "app-0".into()));
        service.place_once().await.unwrap();
        store.add_migration(migration(&["data"], Some("10m")));
        until_phase(&service, &store, NOW, true, api::MigrationPhase::CuttingOver).await;
        for _ in 0..2 {
            service.migrate_once(NOW).await;
        }
        assert_eq!(store.labelled("pv-data"), nodes(&["b"]));
        // A pod of the claim was scheduled to the target node, because the label of the volume is
        // there. A pod of another claim runs there too.
        store.add_pod("default", pod("app-1", "b", &["data"], Some("ReplicaSet")));
        store.add_pod("default", pod("other-0", "b", &["other"], Some("ReplicaSet")));

        service.migrate_once(NOW + 600).await;
        assert_eq!(phase(&store), Some(api::MigrationPhase::RollingBack));
        service.migrate_once(NOW + 601).await;
        assert_eq!(store.labelled("pv-data"), nodes(&["a"]), "the pods go to the data again");
        assert!(store.pod("default", "app-1").is_none(), "the pod that waits on the target is evicted");
        assert!(store.pod("default", "other-0").is_some(), "a pod of another claim is left alone");
    }

    #[tokio::test]
    async fn pinned_volume_moves_and_its_persistent_volume_stays_as_it_is() {
        let (service, store) = pinned().await;
        follow_label(&store);
        let before = store.persistent_volume_named("pv-data").unwrap();
        service.place_once().await.unwrap();
        handed_over(&service, &store).await;
        store.report_ready("pv-data", "b");
        until_phase(&service, &store, NOW + 10, false, api::MigrationPhase::Succeeded).await;
        assert_eq!(store.get("pv-data").unwrap().data_node(), "b");
        assert_eq!(store.persistent_volume_named("pv-data").unwrap(), before, "the same object, untouched");
        service.place_once().await.unwrap();
        assert_eq!(store.labelled("pv-data"), nodes(&["b"]));
        assert!(store.pod("default", "app-1").is_some(), "the pod waiting for the volume is not evicted");
    }

    /// Makes pool `default` on `nodes` a thin pool, and makes the volume of claim data a thin
    /// logical volume with ext4.
    fn thin(store: &memory::MemoryStore, nodes: &[&str]) {
        for node in nodes {
            let mut reported = store.nodes.lock().unwrap();
            let pool = &mut reported.get_mut(*node).unwrap().status.as_mut().unwrap().pools[0];
            (pool.backend, pool.fs_type) = (api::PoolBackend::ThinLvm, None);
        }
        store.change("pv-data", |volume| volume.spec.fs_type = Some("ext4".into()));
    }

    #[tokio::test]
    async fn thin_logical_volume_moves_between_two_thin_pools() {
        let (service, store) = cluster(&["data"]).await;
        thin(&store, &["a", "b"]);
        store.add_migration(migration(&["data"], None));
        until_phase(&service, &store, NOW, true, api::MigrationPhase::Finishing).await;
        assert!(operation_named(&store, "pv-data-copy-uid-of-m").is_some(), "after a warm copy");
        assert_eq!(store.get("pv-data").unwrap().data_node(), "b");
        store.report_ready("pv-data", "b");
        until_phase(&service, &store, NOW, true, api::MigrationPhase::Succeeded).await;
    }

    #[tokio::test]
    async fn volume_is_refused_a_target_whose_pool_is_of_another_kind() {
        // A thin logical volume does not move to a directory pool.
        let (service, store) = cluster(&["data"]).await;
        thin(&store, &["a"]);
        store.add_migration(migration(&["data"], None));
        service.migrate_once(NOW).await;
        let status_now = status(&store);
        assert_eq!(status_now.phase, Some(api::MigrationPhase::Failed), "{status_now:?}");
        let message = status_now.message.unwrap_or_default();
        let expected =
            "pool default on node b keeps its volumes as directories, and the volume is a thin logical volume";
        assert!(message.contains(expected), "{message}");
        assert!(store.operations.lock().unwrap().is_empty());
        assert_eq!(store.get("pv-data").unwrap().spec.node, "a");

        // A directory volume does not move to a thin pool.
        let (service, store) = cluster(&["data"]).await;
        store.nodes.lock().unwrap().get_mut("b").unwrap().status.as_mut().unwrap().pools[0].backend =
            api::PoolBackend::ThinLvm;
        store.add_migration(migration(&["data"], None));
        service.migrate_once(NOW).await;
        let status_now = status(&store);
        assert_eq!(status_now.phase, Some(api::MigrationPhase::Failed), "{status_now:?}");
        let message = status_now.message.unwrap_or_default();
        let expected =
            "pool default on node b keeps its volumes as thin logical volumes, and the volume is a directory";
        assert!(message.contains(expected), "{message}");
        assert!(store.operations.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn volume_with_a_persistent_volume_of_an_earlier_version_is_refused() {
        let (service, store) = pinned().await;
        store.add_migration(migration(&["data"], None));
        service.migrate_once(NOW).await;
        let status = status(&store);
        assert_eq!(status.phase, Some(api::MigrationPhase::Failed), "{status:?}");
        let message = status.message.unwrap_or_default();
        assert!(message.contains("node affinity of an earlier version"), "{message}");
        assert!(message.contains("hack/convert-pv.sh"), "{message}");
        assert!(store.operations.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn parts_a_migration_asks_for_go_with_every_operation_it_makes() {
        let (service, store) = cluster(&["data"]).await;
        let mut wide = migration(&["data"], None);
        wide.spec.parallelism = Some(4);
        store.add_migration(wide);

        service.migrate_once(NOW).await;
        service.migrate_once(NOW).await;
        let copy = operation_named(&store, "pv-data-copy-uid-of-m").expect("a warm copy is asked for");
        assert_eq!(copy.spec.parallelism, Some(4), "the warm copy");

        agents(&store);
        until_phase(&service, &store, NOW, false, api::MigrationPhase::CuttingOver).await;
        service.migrate_once(NOW).await;
        service.migrate_once(NOW).await;
        let mut replacement = pod("app-1", "b", &["data"], Some("ReplicaSet"));
        replacement.metadata.creation_timestamp = Some(api::time(NOW + 1));
        store.add_pod("default", replacement);
        service.migrate_once(NOW + 5).await;
        let generation = store.get("pv-data").unwrap().metadata.generation.unwrap();
        let sync = operation_named(&store, &format!("pv-data-sync-{generation}")).expect("the last pass");
        assert_eq!(sync.spec.parallelism, Some(4), "the last pass");
    }

    #[tokio::test]
    async fn migration_that_does_not_say_its_parts_leaves_them_to_the_agents() {
        let (service, store) = cluster(&["data"]).await;
        store.add_migration(migration(&["data"], None));
        service.migrate_once(NOW).await;
        service.migrate_once(NOW).await;
        let copy = operation_named(&store, "pv-data-copy-uid-of-m").expect("a warm copy is asked for");
        assert_eq!(copy.spec.parallelism, None);
        let written = serde_json::to_value(&copy.spec).unwrap();
        assert!(written.get("parallelism").is_none(), "an agent is not told what nobody asked for: {written}");
    }

    #[tokio::test]
    async fn migration_with_parts_out_of_range_is_refused_and_touches_nothing() {
        for (given, why) in [(0, "parallelism 0 is not from 1 to 64"), (65, "parallelism 65 is not from 1 to 64")] {
            let (service, store) = cluster(&["data"]).await;
            let mut asked = migration(&["data"], None);
            asked.spec.parallelism = Some(given);
            store.add_migration(asked);
            service.migrate_once(NOW).await;
            let status = status(&store);
            assert_eq!(status.phase, Some(api::MigrationPhase::Failed), "{given}: {status:?}");
            assert_eq!(status.message.as_deref(), Some(why));
            assert!(store.operations.lock().unwrap().is_empty(), "{given}");
        }
    }

    #[tokio::test]
    async fn pass_made_after_the_migration_is_gone_goes_in_the_parts_of_the_one_before_it() {
        let (service, store) = cluster(&["data", "wal"]).await;
        let mut wide = migration(&["data", "wal"], None);
        wide.spec.parallelism = Some(4);
        store.add_migration(wide);
        until_phase(&service, &store, NOW, true, api::MigrationPhase::CuttingOver).await;
        // Three passes: the fence, the eviction, the last passes.
        for _ in 0..3 {
            service.migrate_once(NOW).await;
            agents(&store);
        }
        // One volume is handed over, the last pass of the other volume is missing, and the
        // migration was deleted. The controller completes the group without the migration.
        service.hand_over(&store.get("pv-data").unwrap(), "b").await.unwrap();
        let generation = store.get("pv-wal").unwrap().metadata.generation.unwrap();
        let last = format!("pv-wal-sync-{generation}");
        assert!(store.operations.lock().unwrap().remove(&last).is_some(), "the last pass was asked for");
        store.migrations.lock().unwrap().clear();
        service.migrate_once(NOW).await;
        let pass = operation_named(&store, &last).expect("the pass is asked for again");
        assert_eq!(pass.spec.parallelism, Some(4), "as the warm copy of the volume was");
    }

    #[tokio::test]
    async fn pass_asked_for_again_while_the_migration_finishes_goes_in_its_parts() {
        let (service, store) = cluster(&["data", "wal"]).await;
        let mut wide = migration(&["data", "wal"], None);
        wide.spec.parallelism = Some(4);
        store.add_migration(wide);
        until_phase(&service, &store, NOW, true, api::MigrationPhase::CuttingOver).await;
        // Three passes: the fence, the eviction, the last passes.
        for _ in 0..3 {
            service.migrate_once(NOW).await;
            agents(&store);
        }
        // The controller stopped after it started the hand over: one volume is on the target node,
        // and the last pass of the other volume does not exist any more.
        service.hand_over(&store.get("pv-data").unwrap(), "b").await.unwrap();
        for migration in store.migrations.lock().unwrap().values_mut() {
            migration.status.get_or_insert_with(Default::default).phase = Some(api::MigrationPhase::Finishing);
        }
        let generation = store.get("pv-wal").unwrap().metadata.generation.unwrap();
        let last = format!("pv-wal-sync-{generation}");
        assert!(store.operations.lock().unwrap().remove(&last).is_some(), "the last pass was asked for");
        service.migrate_once(NOW).await;
        let pass = operation_named(&store, &last).expect("the pass is asked for again");
        assert_eq!(pass.spec.parallelism, Some(4));
    }
}
