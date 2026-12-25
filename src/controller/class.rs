//! Migrations that set `targetStorageClass`: the volumes stay on their nodes and get another
//! StorageClass.
//!
//! The controller builds the new description (the spec) of the volume the same way `CreateVolume`
//! builds the spec of a new volume of that StorageClass. The data stays where it is when the pool
//! is the same and, in a pool that makes a filesystem for every volume, the filesystem is the same.
//! In this case the change is one write of the `LocalPathVolume`, and no pod is stopped.
//!
//! Otherwise the agent copies the data into the pool of the new description, on the node of the
//! volume. The steps are the same as in a move to another node:
//!
//! 1. A warm `Copy` operation that carries the new description, while the pods are running.
//! 2. The fence, in two writes: the controller saves the current description in `status.from`, then
//!    it writes the new description to `spec`. While `status.from` is set, the agent treats the
//!    volume as `status.from` describes it.
//! 3. The eviction of the pods.
//! 4. The last pass of the copy (a `Sync` operation).
//! 5. The hand over: one write of the status that removes `status.from`. From this moment the copy
//!    is the volume.
//!
//! When the change is cancelled, the controller writes `status.from` back to `spec`.

use std::collections::{BTreeMap, HashMap};

use k8s_openapi::api::core::v1::Pod;
use tonic::Status;

use super::migration::{
    RETAIN_MARGIN, alive, client_ref, copy_in_place, created, cutover_timeout, held_by, holder, last_pass, listed,
    operation, operation_name, pod_name, seconds, terminating, unmovable,
};
use super::{ControllerService, request};
use crate::csi::volume_capability;
use crate::csi::volume_capability::access_mode;
use crate::store::pod_claims;
use crate::{api, csi, events, store};

/// The StorageClass parameter that names the filesystem of the volumes. The external provisioner
/// (csi-provisioner) reads it.
const PARAM_FSTYPE: &str = "csi.storage.k8s.io/fstype";

/// Builds the volume capability that a claim of StorageClass `class` would request. The access mode
/// and the volume mode come from `volume`, because a change of StorageClass does not change them.
fn capability(class: &store::StorageClass, volume: &api::LocalPathVolume) -> csi::VolumeCapability {
    let mode = match volume.spec.access_mode {
        api::AccessMode::ReadWriteOncePod => access_mode::Mode::SingleNodeSingleWriter,
        _ => access_mode::Mode::SingleNodeWriter,
    };
    let access_type = match volume.spec.volume_mode {
        api::VolumeMode::Block => volume_capability::AccessType::Block(volume_capability::BlockVolume {}),
        _ => volume_capability::AccessType::Mount(volume_capability::MountVolume {
            fs_type: class.parameters.get(PARAM_FSTYPE).cloned().unwrap_or_default(),
            mount_flags: class.mount_options.clone(),
            ..Default::default()
        }),
    };
    csi::VolumeCapability {
        access_mode: Some(volume_capability::AccessMode { mode: mode.into() }),
        access_type: Some(access_type),
    }
}

/// Builds the spec that `volume` gets as a volume of StorageClass `name`. `pool` is the pool of
/// that StorageClass on the node of the volume. The result is what `CreateVolume` would write for a
/// claim of that StorageClass with the size, the access mode and the volume mode of the volume. The
/// claim reference of the volume (`spec.claim`) is kept. Returns an error when `CreateVolume` would
/// refuse such a volume.
pub(super) fn description(
    name: &str,
    class: &store::StorageClass,
    volume: &api::LocalPathVolume,
    pool: Option<&api::PoolStatus>,
) -> Result<api::LocalPathVolumeSpec, Status> {
    let parameters: HashMap<String, String> = class.parameters.clone().into_iter().collect();
    let mut spec =
        request::parse_spec(&parameters, volume.spec.node.clone(), volume.spec.size_bytes, volume.spec.access_mode)?;
    let volume_name = volume.metadata.name.as_deref().unwrap_or_default();
    request::fit(&mut spec, volume_name, pool, &[capability(class, volume)])?;
    spec.claim = volume.spec.claim.clone();
    spec.storage_class = Some(name.to_string());
    Ok(spec)
}

/// Returns `true` when the data must be copied to change the spec of a volume from `old` to `new`:
/// the pool is different, or the filesystem of the volume is different. A filesystem that is named
/// explicitly equals the same filesystem used by default.
pub(super) fn moves_data(old: &api::LocalPathVolumeSpec, new: &api::LocalPathVolumeSpec) -> bool {
    old.pool != new.pool || filesystem_of(old) != filesystem_of(new)
}

/// Builds the message for a volume whose copy, made by `operation`, cannot hold the data of the
/// volume: the copy has no space left, or it cannot hold more files.
fn no_room(
    class: &str,
    entry: &api::MigratedVolume,
    volume: &api::LocalPathVolume,
    operation: &api::LocalCSIAgentOperation,
) -> String {
    let pool = operation.description().map_or(volume.spec.pool.as_str(), |becomes| becomes.pool.as_str());
    if operation.out_of_files() {
        let files = match volume.status.as_ref().and_then(|status| status.used_inodes) {
            Some(files) => format!("{files} files are in it, and "),
            None => String::new(),
        };
        return format!(
            "the volume of claim {} does not fit into its copy in pool {pool} of StorageClass {class}: {files}the copy of {} bytes takes no more files",
            entry.claim, volume.spec.size_bytes
        );
    }
    let written = match volume.status.as_ref().and_then(|status| status.used_bytes) {
        Some(used) => format!("{used} bytes are written in it, and "),
        None => String::new(),
    };
    format!(
        "the volume of claim {} does not fit into its copy in pool {pool} of StorageClass {class}: {written}the copy of {} bytes is full",
        entry.claim, volume.spec.size_bytes
    )
}

/// Returns `true` when the agent has reported the volume `Ready` for the current generation of its
/// `LocalPathVolume`.
fn kept_as_recorded(volume: &api::LocalPathVolume) -> bool {
    volume.phase() == Some(api::Phase::Ready)
        && volume
            .condition(api::READY)
            .is_some_and(|ready| ready.status == "True" && ready.observed_generation == volume.metadata.generation)
}

/// Returns the filesystem of a volume with this spec in a thin pool: `spec.fsType`, or the default
/// filesystem when the spec names none. Returns `None` for a block volume (`volumeMode: Block`):
/// the driver makes no filesystem for it.
fn filesystem_of(spec: &api::LocalPathVolumeSpec) -> Option<&str> {
    let made = spec.volume_mode == api::VolumeMode::Filesystem;
    made.then(|| spec.fs_type.as_deref().unwrap_or(crate::backend::thin_lvm::DEFAULT_FILESYSTEM))
}

/// Returns the backend and the path of pool `name` from the node report `status`, or `None` when
/// the node does not report this pool.
fn backend_of(status: Option<&api::LocalPathNodeStatus>, name: &str) -> Option<(api::PoolBackend, String)> {
    let pool = status?.pools.iter().find(|pool| pool.name == name)?;
    Some((pool.backend, pool.path.clone()))
}

impl<S: store::Store + store::Migrations> ControllerService<S> {
    /// Runs one step of a migration that sets `targetStorageClass` to `class`.
    pub(super) async fn change_class(
        &self,
        migration: &api::LocalVolumeMigration,
        class: &str,
        now: u64,
    ) -> Result<(), Status> {
        match migration.status.as_ref().and_then(|status| status.phase) {
            None => self.admit_class(migration, class, now).await,
            Some(api::MigrationPhase::Precopying) => self.precopy_class(migration, class, now).await,
            Some(api::MigrationPhase::CuttingOver) => self.cut_over_class(migration, class, now).await,
            Some(api::MigrationPhase::Finishing) => self.finish_class(migration, class, now).await,
            Some(api::MigrationPhase::RollingBack) => self.roll_back_class(migration, now).await,
            Some(_) => Ok(()),
        }
    }

    /// Builds the spec that `volume` gets as a volume of StorageClass `name`. The inner `Err` says
    /// why the volume cannot get this StorageClass now. Every call reads the StorageClass, the node
    /// report and the pool from the store again.
    async fn described(
        &self,
        name: &str,
        volume: &api::LocalPathVolume,
    ) -> Result<Result<api::LocalPathVolumeSpec, String>, Status> {
        let Some(class) = self.store.storage_class(name).await? else {
            return Ok(Err(format!("StorageClass {name} does not exist")));
        };
        if class.provisioner != crate::driver_name() {
            return Ok(Err(format!(
                "StorageClass {name} is of provisioner {}, not of {}",
                class.provisioner,
                crate::driver_name()
            )));
        }
        if !crate::placement_name(name) {
            return Ok(Err(format!("the name of StorageClass {name} cannot be the value of a label")));
        }
        let node = volume.data_node();
        let reported = self.store.node(node).await?;
        let status = reported.as_ref().and_then(|node| node.status.as_ref());
        if !status.is_some_and(|status| status.capabilities.iter().any(|c| c == api::CAPABILITY_CLASSES)) {
            return Ok(Err(format!(
                "the agent of node {node} cannot keep a volume whose StorageClass has changed: it is not running, or runs an older version"
            )));
        }
        if let Some(why) = self.silent(node).await? {
            return Ok(Err(why));
        }
        let pool_name = class.parameters.get(request::PARAM_POOL).cloned().unwrap_or_default();
        let pool = status.and_then(|status| status.pools.iter().find(|pool| pool.name == pool_name));
        if !pool_name.is_empty() {
            if !crate::placement_name(&pool_name) {
                return Ok(Err(format!(
                    "the name of pool {pool_name} of StorageClass {name} cannot be the value of a label"
                )));
            }
            if !pool.is_some_and(|pool| pool.state == api::PoolState::Ready) {
                return Ok(Err(format!("pool {pool_name} of StorageClass {name} is not ready on node {node}")));
            }
        }
        let spec = match description(name, &class, volume, pool) {
            Ok(spec) => spec,
            Err(refusal) => return Ok(Err(format!("it cannot be of StorageClass {name}: {}", refusal.message()))),
        };
        // Refuse a volume that already has more files than the new limit. Skip the check when the
        // pool does not report the number of files (`used_inodes` is `None`) or when the new spec
        // has no limit (0).
        let files = volume.status.as_ref().and_then(|status| status.used_inodes);
        let limit = spec.inode_limit();
        if let Some(files) = files.filter(|files| limit != 0 && *files > limit) {
            return Ok(Err(format!(
                "it has {files} files and directories, and StorageClass {name} lets a volume of its size have {limit}"
            )));
        }
        Ok(Ok(spec))
    }

    /// Says why the agent cannot copy the data of `volume`, on its node, into a volume described by
    /// `spec`. Returns `None` when it can. Every call reads the node report from the store again.
    async fn uncopied(
        &self,
        class: &str,
        volume: &api::LocalPathVolume,
        spec: &api::LocalPathVolumeSpec,
    ) -> Result<Option<String>, Status> {
        let node = volume.data_node();
        let reported = self.store.node(node).await?;
        let status = reported.as_ref().and_then(|node| node.status.as_ref());
        if !status.is_some_and(|status| status.capabilities.iter().any(|c| c == api::CAPABILITY_OPERATIONS)) {
            return Ok(Some(format!(
                "the agent of node {node} cannot be asked for copies: it is not running, or runs an older version"
            )));
        }
        let (old, new) = (backend_of(status, &volume.spec.pool), backend_of(status, &spec.pool));
        let (Some((old, old_path)), Some((new, new_path))) = (old, new) else {
            return Ok(Some(format!(
                "it would have its data copied, from pool {} to pool {} of StorageClass {class}, and node {node} does not report both",
                volume.spec.pool, spec.pool
            )));
        };
        let thin = |backend: api::PoolBackend| backend == api::PoolBackend::ThinLvm;
        // Between two thin pools the agent copies the blocks of the volume when the filesystem
        // stays the same, or when the volume is a block volume before and after. In every other
        // case the agent copies the files, and both sides must have a tree of files. A block volume
        // has no files that the driver knows.
        let as_blocks = thin(old) && thin(new) && filesystem_of(&volume.spec) == filesystem_of(spec);
        let has_tree = |backend: api::PoolBackend, spec: &api::LocalPathVolumeSpec| match thin(backend) {
            true => filesystem_of(spec).is_some(),
            false => !spec.is_device(),
        };
        if !as_blocks && !(has_tree(old, &volume.spec) && has_tree(new, spec)) {
            return Ok(Some(format!(
                "it would have its data copied, from pool {} to pool {} of StorageClass {class}, and a device is copied only between two thin pools: it has no files the driver knows",
                volume.spec.pool, spec.pool
            )));
        }
        // A copy inside one pool is allowed: it gives a thin volume another filesystem. But two
        // pools with different names and the same path are one place on the node, and there is
        // nothing to copy between them.
        if volume.spec.pool != spec.pool && old_path == new_path {
            let one = if thin(old) { "thin pool" } else { "directory" };
            return Ok(Some(format!(
                "pool {} and pool {} of StorageClass {class} are one {one} on node {node}",
                volume.spec.pool, spec.pool
            )));
        }
        // A directory pool without quotas lets a volume grow larger than `spec.sizeBytes`. Such a
        // tree of files does not fit into a copy of that size.
        let used = volume.status.as_ref().and_then(|status| status.used_bytes);
        if let Some(used) = used.filter(|used| !as_blocks && *used > volume.spec.size_bytes) {
            return Ok(Some(format!(
                "it has {used} bytes written, more than its size of {} bytes: a copy of that size in pool {} of StorageClass {class} would not hold them",
                volume.spec.size_bytes, spec.pool
            )));
        }
        Ok(None)
    }

    /// Says why `volume` cannot get another description now. Returns `None` when it can.
    fn unfit(volume: &api::LocalPathVolume) -> Option<String> {
        if volume.metadata.deletion_timestamp.is_some() {
            return Some("is being deleted".into());
        }
        if volume.brought_back() {
            return Some("was brought back from its directory and waits for the approval of an administrator".into());
        }
        if volume.phase() != Some(api::Phase::Ready) {
            return Some("is not ready".into());
        }
        if volume.changing().is_some() {
            return Some("is being made a volume of another StorageClass".into());
        }
        volume.destination().map(|node| format!("is on its way to node {node}"))
    }

    async fn admit_class(&self, migration: &api::LocalVolumeMigration, class: &str, now: u64) -> Result<(), Status> {
        let started = Some(api::time(now));
        let refused = |why: String| {
            let at = started.clone();
            async move {
                let notice = events::Notice::warning("MigrationRefused", why);
                self.enter(migration, api::MigrationPhase::Failed, notice, |status| {
                    (status.started_at, status.completed_at) = (at.clone(), at);
                })
                .await
                .map(|_| ())
            }
        };
        if !migration.spec.target_node.is_empty() {
            return refused(
                "the spec names targetNode and targetStorageClass: a migration takes one of the two".into(),
            )
            .await;
        }
        let namespace = migration.metadata.namespace.as_deref().unwrap_or_default();
        let pods: Vec<Pod> = self.store.pods(namespace).await?.into_iter().filter(alive).collect();
        let found = match self.chosen(migration, &pods).await? {
            Ok(found) => found,
            Err(why) => return refused(why).await,
        };
        let operations = self.store.operations().await?;
        let migrations = self.store.migrations().await?;
        let uid = migration.metadata.uid.as_deref().unwrap_or_default();
        let mut admitted = Vec::new();
        // `copied`: the claims whose volumes need a copy. `needed`: the bytes that the copies need,
        // per node and pool.
        let mut copied: Vec<String> = Vec::new();
        let mut needed: BTreeMap<(String, String), u64> = BTreeMap::new();
        for (claim, volume) in found {
            // Check this first. While another migration works on the volume, the other checks would
            // read a state that is about to change.
            if let Some(other) = holder(&migrations, uid, volume.metadata.uid.as_deref().unwrap_or_default()) {
                return refused(format!("the volume of claim {claim} {}", held_by(other))).await;
            }
            if volume.spec.storage_class.as_deref() == Some(class) && volume.destination().is_none() {
                continue;
            }
            let name = volume.metadata.name.clone().unwrap_or_default();
            if let Some(why) = Self::unfit(&volume) {
                return refused(format!("the volume of claim {claim} {why}")).await;
            }
            let other = operations.iter().find(|op| {
                op.spec.volume == name
                    && op.of_a_migration()
                    && matches!(op.spec.kind, api::OperationType::Copy | api::OperationType::Sync)
                    && op.chain_open(&operations)
            });
            if let Some(other) = other {
                let client = &other.spec.client_ref;
                let of = client.namespace.as_deref().map(|ns| format!("{ns}/")).unwrap_or_default();
                let why = format!("is being migrated by {} {of}{}", client.kind, client.name);
                return refused(format!("the volume of claim {claim} {why}")).await;
            }
            let spec = match self.described(class, &volume).await? {
                Ok(spec) => spec,
                Err(why) => return refused(format!("the volume of claim {claim}: {why}")).await,
            };
            if moves_data(&volume.spec, &spec) {
                if let Some(why) = self.uncopied(class, &volume, &spec).await? {
                    return refused(format!("the volume of claim {claim}: {why}")).await;
                }
                let node = volume.data_node().to_string();
                let total = needed.entry((node.clone(), spec.pool.clone())).or_default();
                *total += volume.spec.size_bytes;
                match self.free_bytes(&node, &spec.pool).await? {
                    Err(closed) => return refused(closed.to_string()).await,
                    Ok(free) if free < *total => {
                        let why = format!("pool {} on node {node} has {free} bytes left, {total} needed", spec.pool);
                        return refused(why).await;
                    }
                    Ok(_) => {}
                }
                copied.push(claim.clone());
            }
            let (volume_uid, source_node) =
                (volume.metadata.uid.clone().unwrap_or_default(), volume.data_node().to_string());
            admitted.push(api::MigratedVolume { claim, volume: name, volume_uid, source_node });
        }
        if admitted.is_empty() {
            let note = format!("the volumes are of StorageClass {class} already");
            let notice = events::Notice::normal("MigrationSucceeded", note);
            self.enter(migration, api::MigrationPhase::Succeeded, notice, |status| {
                (status.started_at, status.completed_at) = (started.clone(), started.clone());
                status.downtime_seconds = Some(0);
            })
            .await?;
            return Ok(());
        }
        let claims: Vec<&str> = admitted.iter().map(|volume| volume.claim.as_str()).collect();
        if copied.is_empty() {
            let note = format!(
                "the volumes of claims {} become volumes of StorageClass {class}: their data stays as it is, and no pod is stopped",
                listed(&claims)
            );
            let notice = events::Notice::normal("MigrationStarted", note);
            return self
                .enter(migration, api::MigrationPhase::Finishing, notice, |status| {
                    status.volumes = admitted;
                    status.started_at = started;
                    status.downtime_seconds = Some(0);
                })
                .await
                .map(|_| ());
        }
        // The migration stops the pods of the copied volumes for the last pass, so a controller
        // must be able to start these pods again.
        for pod in pods.iter().filter(|pod| pod_claims(pod).iter().any(|claim| copied.contains(claim))) {
            if let Some(why) = unmovable(pod) {
                return refused(why).await;
            }
        }
        let note = format!(
            "the volumes of claims {} become volumes of StorageClass {class}: the data of claims {} is copied on its node while the pods run",
            listed(&claims),
            listed(&copied)
        );
        let notice = events::Notice::normal("MigrationStarted", note);
        self.enter(migration, api::MigrationPhase::Precopying, notice, |status| {
            status.volumes = admitted;
            status.started_at = started;
        })
        .await
        .map(|_| ())
    }

    /// Cancels the change for `reason`: moves the migration to `RollingBack`.
    async fn give_up_class(&self, migration: &api::LocalVolumeMigration, reason: String) -> Result<(), Status> {
        let notice = events::Notice::warning("MigrationRollingBack", format!("the change is called back: {reason}"));
        self.enter(migration, api::MigrationPhase::RollingBack, notice, |_| {}).await.map(|_| ())
    }

    /// Returns the `Copy` operation that this migration created for `volume`, if it exists.
    fn copy_of<'a>(
        operations: &'a [api::LocalCSIAgentOperation],
        client: &api::ClientRef,
        volume: &api::LocalPathVolume,
    ) -> Option<&'a api::LocalCSIAgentOperation> {
        let name = operation_name(api::OperationType::Copy, volume, client);
        operations.iter().find(|op| op.metadata.name.as_deref() == Some(name.as_str()) && op.description().is_some())
    }

    /// Returns the pods in the namespace of `migration` that have not finished and use one of
    /// `claims`.
    async fn users_of(&self, migration: &api::LocalVolumeMigration, claims: &[String]) -> Result<Vec<Pod>, Status> {
        self.users(migration.metadata.namespace.as_deref().unwrap_or_default(), claims).await
    }

    /// Copies the volumes that need a copy while their pods are running. When all copies are done,
    /// it checks that the pods can be evicted and starts the cutover.
    async fn precopy_class(&self, migration: &api::LocalVolumeMigration, class: &str, now: u64) -> Result<(), Status> {
        let current = match self.current(migration).await? {
            Ok(current) => current,
            Err(why) => return self.give_up_class(migration, why).await,
        };
        let client = client_ref(migration);
        let retain = cutover_timeout(migration).unwrap_or_default() + RETAIN_MARGIN.as_secs();
        let operations = self.store.operations().await?;
        // `copies`: every volume that needs a copy, with its `Copy` operation when the operation
        // exists. `missing`: the volumes that have no `Copy` operation yet, with the new spec built
        // now.
        let mut copies: Vec<(&api::MigratedVolume, &api::LocalPathVolume, Option<&api::LocalCSIAgentOperation>)> =
            Vec::new();
        let mut missing: Vec<(&api::LocalPathVolume, api::LocalPathVolumeSpec)> = Vec::new();
        for (entry, volume) in &current {
            if let Some(why) = self.silent(volume.data_node()).await? {
                return self.give_up_class(migration, why).await;
            }
            if let Some(copy) = Self::copy_of(&operations, &client, volume) {
                copies.push((entry, volume, Some(copy)));
                continue;
            }
            if volume.spec.storage_class.as_deref() == Some(class) {
                continue;
            }
            let kept = |why: String| format!("the volume of claim {}: {why}", entry.claim);
            if let Some(why) = Self::unfit(volume) {
                return self.give_up_class(migration, kept(format!("it {why}"))).await;
            }
            let spec = match self.described(class, volume).await? {
                Ok(spec) => spec,
                Err(why) => return self.give_up_class(migration, kept(why)).await,
            };
            if !moves_data(&volume.spec, &spec) {
                continue;
            }
            if let Some(why) = self.uncopied(class, volume, &spec).await? {
                return self.give_up_class(migration, kept(why)).await;
            }
            copies.push((entry, volume, None));
            missing.push((volume, spec));
        }
        if !missing.is_empty() {
            // Hold the placement lock while the free space is checked and the operations are
            // created, so that no other placement takes the same space in between.
            let _placing = self.placing.lock().await;
            let mut pools: BTreeMap<(&str, &str), u64> = BTreeMap::new();
            for (volume, spec) in &missing {
                *pools.entry((volume.data_node(), spec.pool.as_str())).or_default() += volume.spec.size_bytes;
            }
            for ((node, pool), needed) in pools {
                match self.free_bytes(node, pool).await? {
                    Err(closed) => return self.give_up_class(migration, closed.to_string()).await,
                    Ok(free) if free < needed => {
                        let why = format!("pool {pool} on node {node} has {free} bytes left, {needed} needed");
                        return self.give_up_class(migration, why).await;
                    }
                    Ok(_) => {}
                }
            }
            for (volume, spec) in &missing {
                self.store.create_operation(&copy_in_place(&client, volume, spec, retain)).await?;
            }
            return Ok(());
        }
        // A copy that does not fit will not fit on a retry either, so cancel the change. The pods
        // are still running: nothing was stopped.
        for (entry, volume, copy) in &copies {
            if let Some(copy) = copy.filter(|copy| copy.lacks_room()) {
                return self.give_up_class(migration, no_room(class, entry, volume, copy)).await;
            }
        }
        // A `Floating` volume can follow its pod to another node during the warm copy. Then the
        // copy was made on the old node, and the agent there does not continue it. Cancel the
        // change.
        for (entry, volume, _) in &copies {
            if volume.data_node() != entry.source_node {
                let why =
                    format!("the volume of claim {} has moved to node {} meanwhile", entry.claim, volume.data_node());
                return self.give_up_class(migration, why).await;
            }
        }
        let done = |copy: &Option<&api::LocalCSIAgentOperation>| {
            copy.is_some_and(|copy| copy.state() == Some(api::TransferState::Copied))
        };
        let copied = copies.iter().filter(|(_, _, copy)| done(copy)).count();
        if copied < copies.len() {
            let note =
                format!("copying the volumes on their nodes while their pods run: {copied} of {} copied", copies.len());
            return self.note(migration, note).await;
        }

        // Run these checks before the fence: if something blocks the cutover now, the pods keep
        // running.
        for (entry, volume, _) in &copies {
            if let Some(node) = volume.destination() {
                let note =
                    format!("the volume of claim {} is on its way to node {node}, after a pod: waiting", entry.claim);
                return self.note(migration, note).await;
            }
            // After the eviction the pods start again on the node of the volume, so this node must
            // be schedulable.
            if !self.store.schedulable(volume.data_node()).await? {
                let note = format!("node {} is closed for scheduling: waiting until it opens", volume.data_node());
                return self.note(migration, note).await;
            }
        }
        let namespace = migration.metadata.namespace.as_deref().unwrap_or_default();
        let claims: Vec<String> = copies.iter().map(|(entry, _, _)| entry.claim.clone()).collect();
        for pod in self.users_of(migration, &claims).await? {
            if let store::Eviction::Refused(why) = self.store.evict(namespace, pod_name(&pod), true).await? {
                let note = format!("pod {} cannot be evicted now ({why}): waiting", pod_name(&pod));
                return self.note(migration, note).await;
            }
        }
        let note = format!(
            "the volumes of claims {} are given to no pod until they are handed over, their pods are evicted",
            listed(&claims)
        );
        let notice = events::Notice::normal("MigrationCutover", note);
        self.enter(migration, api::MigrationPhase::CuttingOver, notice, |status| {
            status.cutover_started_at = Some(api::time(now));
        })
        .await
        .map(|_| ())
    }

    /// Fences the volumes that are copied, evicts their pods, runs the last pass, and then hands
    /// over all volumes at once.
    async fn cut_over_class(&self, migration: &api::LocalVolumeMigration, class: &str, now: u64) -> Result<(), Status> {
        let current = match self.current(migration).await? {
            Ok(current) => current,
            Err(why) => return self.give_up_class(migration, why).await,
        };
        let status = migration.status.clone().unwrap_or_default();
        let started = seconds(status.cutover_started_at.as_ref()).unwrap_or(now);
        let timeout = cutover_timeout(migration).unwrap_or_default();
        if now >= started.saturating_add(timeout) {
            let why = format!(
                "the volumes were not let go within {}",
                migration.spec.cutover_timeout.as_deref().unwrap_or("30m")
            );
            return self.give_up_class(migration, why).await;
        }
        let client = client_ref(migration);
        let operations = self.store.operations().await?;
        let copies: Vec<(&api::MigratedVolume, &api::LocalPathVolume, &api::LocalPathVolumeSpec)> = current
            .iter()
            .filter_map(|(entry, volume)| {
                Some((entry, volume, Self::copy_of(&operations, &client, volume)?.description()?))
            })
            .collect();

        // The fence, in two writes. First save the current description of the volume in
        // `status.from`. Then write the new description to `spec`. After that the node does not
        // give the volume to any pod.
        let mut fenced = true;
        for (entry, volume, becomes) in &copies {
            if let Some(why) = self.silent(volume.data_node()).await? {
                return self.give_up_class(migration, why).await;
            }
            if volume.changing().is_some() {
                continue;
            }
            fenced = false;
            if volume.data_node() != entry.source_node || volume.spec.node != entry.source_node {
                let why = format!("the volume of claim {} was sent to another node meanwhile", entry.claim);
                return self.give_up_class(migration, why).await;
            }
            let mut read = (*volume).clone();
            if read.status.as_ref().is_none_or(|status| status.from.is_none()) {
                if !self.store.set_from(&read, Some(&read.spec.described())).await? {
                    continue;
                }
                let name = read.metadata.name.clone().unwrap_or_default();
                let Some(written) = self.store.volume(&name).await? else { continue };
                read = written;
            }
            // Write the new spec only if `status.from` still equals the current spec: nothing
            // changed the volume after the first write. Keep the node, the size and the claim that
            // the volume has now.
            if read.status.as_ref().and_then(|status| status.from.as_ref()) != Some(&read.spec.described()) {
                continue;
            }
            let becomes = api::LocalPathVolumeSpec {
                node: read.spec.node.clone(),
                size_bytes: read.spec.size_bytes,
                claim: read.spec.claim.clone(),
                ..(*becomes).clone()
            };
            if self.store.set_description(&read, &becomes).await? {
                tracing::info!(volume = %entry.volume, class, "the volume is fenced: it is sent to another StorageClass");
            }
        }
        if !fenced {
            return Ok(());
        }

        // Only the pods created before the cutover started can have the volumes mounted. Pods
        // created later cannot mount them, so they are not evicted.
        let namespace = migration.metadata.namespace.as_deref().unwrap_or_default();
        let claims: Vec<String> = copies.iter().map(|(entry, _, _)| entry.claim.clone()).collect();
        let before: Vec<Pod> = self
            .users_of(migration, &claims)
            .await?
            .into_iter()
            .filter(|pod| created(pod).is_none_or(|created| created < started))
            .collect();
        for pod in before.iter().filter(|pod| !terminating(pod)) {
            match self.store.evict(namespace, pod_name(pod), false).await? {
                store::Eviction::Evicted => {
                    let note =
                        format!("pod {} is evicted: its volumes become volumes of StorageClass {class}", pod_name(pod));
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
        let mut copied = 0;
        for (entry, volume, _) in &copies {
            let sync = operations.iter().find(|op| op.syncs(volume) && op.spec.client_ref.uid == client.uid);
            match sync {
                None => self.store.create_operation(&last_pass(&client, volume, volume.data_node())).await?,
                Some(sync) if sync.state() == Some(api::TransferState::Copied) => copied += 1,
                // The data written after the warm copy does not fit into the copy. Cancel now: the
                // pods are stopped, and waiting for `cutoverTimeout` would only make the downtime
                // longer.
                Some(sync) if sync.lacks_room() => {
                    return self.give_up_class(migration, no_room(class, entry, volume, sync)).await;
                }
                Some(_) => {}
            }
        }
        if copied < copies.len() {
            let note = format!("the last pass copies the volumes: {copied} of {} copied", copies.len());
            return self.note(migration, note).await;
        }

        // The point of no return. Write the `Finishing` phase first, then hand over the volumes. If
        // the controller stops in between, `finish_class` completes the hand over.
        let note = format!("the volumes of claims {} are handed over to their copies", listed(&claims));
        let downtime = now.saturating_sub(started);
        let notice = events::Notice::normal("VolumesHandedOver", note);
        if self
            .enter(migration, api::MigrationPhase::Finishing, notice, |s| s.downtime_seconds = Some(downtime))
            .await?
        {
            for (_, volume, _) in &copies {
                self.hand_over(volume, volume.data_node()).await?;
            }
        }
        Ok(())
    }

    /// Hands over the volumes that are not handed over yet, and writes the new description to every
    /// volume that needs no copy. Marks the migration `Succeeded` when the agents have reported
    /// every volume `Ready` with its new description.
    async fn finish_class(&self, migration: &api::LocalVolumeMigration, class: &str, now: u64) -> Result<(), Status> {
        let status = migration.status.clone().unwrap_or_default();
        let client = client_ref(migration);
        let operations = self.store.operations().await?;
        let mut waiting: Vec<&str> = Vec::new();
        for entry in &status.volumes {
            let volume = self.store.volume(&entry.volume).await?;
            let volume = volume.filter(|v| v.metadata.uid.as_deref().unwrap_or_default() == entry.volume_uid);
            // Skip a volume that was deleted in the meantime: there is nothing to change.
            let Some(volume) = volume.filter(|v| v.metadata.deletion_timestamp.is_none()) else { continue };
            if volume.changing().is_some() {
                // The volume is fenced but not handed over yet. Hand it over when its last pass is
                // copied. If no `Sync` matches the volume, the volume changed after the last pass:
                // create one more pass.
                waiting.push(&entry.claim);
                let sync = operations.iter().find(|op| op.syncs(&volume) && op.spec.client_ref.uid == client.uid);
                match sync {
                    Some(sync) if sync.state() == Some(api::TransferState::Copied) => {
                        self.hand_over(&volume, volume.data_node()).await?
                    }
                    Some(_) => {}
                    None => self.store.create_operation(&last_pass(&client, &volume, volume.data_node())).await?,
                }
                continue;
            }
            if volume.spec.storage_class.as_deref() == Some(class) {
                if !kept_as_recorded(&volume) {
                    waiting.push(&entry.claim);
                }
                continue;
            }
            waiting.push(&entry.claim);
            // Run the checks again on the volume that was just read: the write below goes over
            // exactly this version of the `LocalPathVolume`.
            let kept = |why: String| format!("the volume of claim {} is not changed yet: {why}", entry.claim);
            if let Some(why) = Self::unfit(&volume) {
                return self.note(migration, kept(format!("it {why}"))).await;
            }
            let spec = match self.described(class, &volume).await? {
                Ok(spec) => spec,
                Err(why) => return self.note(migration, kept(why)).await,
            };
            if moves_data(&volume.spec, &spec) {
                let why = format!("StorageClass {class} has changed, and its data would have to be copied");
                return self.note(migration, kept(why)).await;
            }
            if self.store.set_description(&volume, &spec).await? {
                tracing::info!(volume = %entry.volume, class, "the volume is a volume of another StorageClass");
                let was = volume.spec.storage_class.as_deref().unwrap_or("none on record");
                let note =
                    format!("the volume of claim {} is of StorageClass {class} now; it was of {was}", entry.claim);
                self.announce(migration, &events::Notice::normal("StorageClassChanged", note)).await;
            }
        }
        if !waiting.is_empty() {
            let note =
                format!("waiting for the agents to keep the volumes of claims {} as the record says", listed(&waiting));
            return self.note(migration, note).await;
        }
        let note = format!("the volumes are of StorageClass {class}");
        let notice = events::Notice::normal("MigrationSucceeded", note);
        self.enter(migration, api::MigrationPhase::Succeeded, notice, |s| s.completed_at = Some(api::time(now)))
            .await
            .map(|_| ())
    }

    /// Cancels the change of every volume. When nothing is left to undo, marks the migration
    /// `Failed`.
    async fn roll_back_class(&self, migration: &api::LocalVolumeMigration, now: u64) -> Result<(), Status> {
        let client = client_ref(migration);
        let status = migration.status.clone().unwrap_or_default();
        let operations = self.store.operations().await?;
        let mut done = true;
        for entry in &status.volumes {
            let volume = self.store.volume(&entry.volume).await?;
            let Some(volume) = volume.filter(|v| v.metadata.uid.as_deref().unwrap_or_default() == entry.volume_uid)
            else {
                continue;
            };
            if volume.metadata.deletion_timestamp.is_none() {
                done &= self.call_back_in_place(&volume, &client, &operations).await?;
            }
        }
        if done {
            let note = status.message.clone().unwrap_or_else(|| "the change is called back".into());
            let notice = events::Notice::warning("MigrationFailed", note);
            self.enter(migration, api::MigrationPhase::Failed, notice, |s| s.completed_at = Some(api::time(now)))
                .await?;
        }
        Ok(())
    }
}

impl<S: store::Store> ControllerService<S> {
    /// Takes one step to undo what `client` started on a volume that stays on its node. The steps
    /// are: create a `Cancel` for the chain of operations, which makes the agent remove the copy;
    /// write the description from `status.from` back to `spec`; clear `status.from`. Returns `true`
    /// when nothing is left to do.
    pub(super) async fn call_back_in_place(
        &self,
        volume: &api::LocalPathVolume,
        client: &api::ClientRef,
        operations: &[api::LocalCSIAgentOperation],
    ) -> Result<bool, Status> {
        let name = volume.metadata.name.as_deref().unwrap_or_default();
        // Send the `Cancel` to the node of the `Copy` operation, not to the current node of the
        // volume: the volume may have moved to another node since.
        let copy = operations
            .iter()
            .find(|op| op.spec.volume == name && op.spec.client_ref.uid == client.uid && op.description().is_some());
        let recorded = volume.status.as_ref().is_some_and(|status| status.from.is_some());
        if copy.is_none() && !recorded {
            return Ok(true);
        }
        let mut done = true;
        if let Some(copy) = copy {
            let cancel = operation_name(api::OperationType::Cancel, volume, client);
            match operations.iter().find(|op| op.metadata.name.as_deref() == Some(cancel.as_str())) {
                None => {
                    let cancel = operation(client, api::OperationType::Cancel, volume, &copy.spec.node, 0);
                    self.store.create_operation(&cancel).await?;
                    done = false;
                }
                Some(cancel) => done &= cancel.state() == Some(api::TransferState::Completed),
            }
        }
        if recorded {
            self.set_back(volume).await?;
            done = false;
        }
        Ok(done)
    }

    /// Takes one step to restore a volume that has `status.from`. The first call writes the
    /// description from `status.from` back to `spec`. The next call clears `status.from`.
    pub(super) async fn set_back(&self, volume: &api::LocalPathVolume) -> Result<(), Status> {
        let name = volume.metadata.name.as_deref().unwrap_or_default();
        match volume.changing() {
            Some(from) => {
                if self.store.set_description(volume, &volume.spec.with(from)).await? {
                    let class = from.storage_class.as_deref().unwrap_or("none on record");
                    tracing::info!(volume = %name, class, "the change of StorageClass is called back");
                }
            }
            None => {
                self.store.set_from(volume, None).await?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use k8s_openapi::apimachinery::pkg::apis::meta::v1::Condition;
    use tonic::Code;

    use super::*;
    use crate::store::Volumes as _;
    use crate::store::memory;

    const GIB: u64 = 1 << 30;
    const NOW: u64 = 2_000;

    fn class(parameters: &[(&str, &str)], mount_options: &[&str]) -> store::StorageClass {
        store::StorageClass {
            provisioner: crate::driver_name().to_string(),
            parameters: parameters.iter().map(|(key, value)| (key.to_string(), value.to_string())).collect(),
            mount_options: mount_options.iter().map(|option| option.to_string()).collect(),
        }
    }

    fn pod(name: &str, claims: &[&str]) -> Pod {
        let volumes: Vec<_> = claims
            .iter()
            .map(|claim| serde_json::json!({"name": claim, "persistentVolumeClaim": {"claimName": claim}}))
            .collect();
        serde_json::from_value(serde_json::json!({
            "metadata": {"name": name, "namespace": "default"},
            "spec": {"nodeName": "a", "containers": [], "volumes": volumes},
            "status": {"phase": "Running"},
        }))
        .unwrap()
    }

    /// Makes the agent of the node report the volume `Ready` for the current generation of its
    /// `LocalPathVolume`.
    fn kept(store: &memory::MemoryStore, name: &str) {
        store.change(name, |volume| {
            let ready = Condition {
                type_: api::READY.into(),
                status: "True".into(),
                reason: api::REASON_PROVISIONED.into(),
                message: String::new(),
                observed_generation: volume.metadata.generation,
                last_transition_time: api::time(NOW),
            };
            let status = volume.status.get_or_insert_with(Default::default);
            status.phase = Some(api::Phase::Ready);
            status.conditions = vec![ready];
        });
    }

    /// Adds a ready volume `pv-<claim>` on node a, bound to claim `claim` in namespace default. Its
    /// spec is the default spec of a volume of StorageClass `local`, with the fields of `spec`
    /// merged over it.
    async fn add_volume(store: &memory::MemoryStore, claim: &str, spec: serde_json::Value) {
        let name = format!("pv-{claim}");
        let mut all = serde_json::json!({
            "pool": "default", "sizeBytes": 10 * GIB, "node": "a", "dirMode": "0770", "storageClass": "local",
            "claim": {"namespace": "default", "name": claim},
        });
        json_patch::merge(&mut all, &spec);
        store.create_volume(&name, serde_json::from_value(all).unwrap()).await.unwrap();
        store.set_data_node(&name, "a").await.unwrap();
        store.change(&name, |v| v.metadata.uid = Some(format!("uid-{name}")));
        kept(store, &name);
        store.bound.lock().unwrap().insert(("default".into(), claim.into()), name);
    }

    /// Builds the test cluster: node a with an agent of this version, directory pools `default` and
    /// `fast`, thin pool `thin`; the StorageClasses of the tests; a ready volume `pv-data` with
    /// StorageClass `local`, used by pod app-0.
    async fn cluster() -> (Arc<ControllerService<memory::MemoryStore>>, Arc<memory::MemoryStore>) {
        let store = Arc::new(memory::MemoryStore::default());
        store.add_pool("a", "default", 100 * GIB);
        store.add_pool("a", "fast", 100 * GIB);
        store.add_thin_pool("a", "thin", "vg/pool", 100 * GIB);
        capable(&store, true);
        let classes = [
            ("local", class(&[("pool", "default")], &[])),
            ("local-floating", class(&[("pool", "default"), ("mobility", "Floating")], &[])),
            ("fast", class(&[("pool", "fast")], &[])),
            ("thin", class(&[("pool", "thin")], &[])),
            ("thin-noatime", class(&[("pool", "thin")], &["noatime"])),
            ("thin-xfs", class(&[("pool", "thin"), (PARAM_FSTYPE, "xfs")], &[])),
        ];
        store.classes.lock().unwrap().extend(classes.map(|(name, class)| (name.to_string(), class)));
        add_volume(&store, "data", serde_json::json!({})).await;
        store.add_pod("default", pod("app-0", &["data"]));
        (Arc::new(ControllerService::new(store.clone())), store)
    }

    /// Sets whether the agent of node a reports that it can keep a volume whose StorageClass has
    /// changed (`CAPABILITY_CLASSES`).
    fn capable(store: &memory::MemoryStore, capable: bool) {
        let mut nodes = store.nodes.lock().unwrap();
        let status = nodes.get_mut("a").and_then(|node| node.status.as_mut()).unwrap();
        status.capabilities.retain(|capability| capability != api::CAPABILITY_CLASSES);
        if capable {
            status.capabilities.push(api::CAPABILITY_CLASSES.to_string());
        }
    }

    fn migration(claims: &[&str], class: &str) -> api::LocalVolumeMigration {
        let spec = api::LocalVolumeMigrationSpec {
            claims: claims.iter().map(|claim| claim.to_string()).collect(),
            pod_selector: None,
            target_node: String::new(),
            target_storage_class: Some(class.to_string()),
            cutover_timeout: None,
            parallelism: None,
        };
        let mut migration = api::LocalVolumeMigration::new("change", spec);
        migration.metadata.namespace = Some("default".into());
        migration
    }

    fn status(store: &memory::MemoryStore) -> api::LocalVolumeMigrationStatus {
        store.migration("default", "change").and_then(|m| m.status).unwrap_or_default()
    }

    /// Adds a migration of claim `data` to `class`, runs one step, checks that the migration is
    /// refused, and returns its message.
    async fn refusal(
        service: &ControllerService<memory::MemoryStore>,
        store: &memory::MemoryStore,
        class: &str,
    ) -> String {
        store.add_migration(migration(&["data"], class));
        service.migrate_once(NOW).await;
        let status = status(store);
        assert_eq!(status.phase, Some(api::MigrationPhase::Failed), "{:?}", status.message);
        assert_eq!(status.started_at, status.completed_at);
        assert!(store.evicted.lock().unwrap().is_empty(), "no pod is stopped for a migration that is refused");
        status.message.unwrap_or_default()
    }

    #[test]
    fn volume_is_described_as_a_new_volume_of_the_storage_class_would_be() {
        let pool = |backend| api::PoolStatus {
            name: "p".into(),
            path: "vg/pool".into(),
            state: api::PoolState::Ready,
            quota: true,
            fs_type: None,
            capacity_bytes: 0,
            allocatable_bytes: 0,
            available_bytes: 0,
            backend,
            message: None,
        };
        let recorded: api::LocalPathVolumeSpec = serde_json::from_value(serde_json::json!({
            "pool": "default", "sizeBytes": 10 * GIB, "node": "a", "dirMode": "0770", "storageClass": "local",
            "accessMode": "ReadWriteOncePod", "claim": {"namespace": "prod", "name": "data"},
        }))
        .unwrap();
        let volume = api::LocalPathVolume::new("pv-1", recorded);

        // A StorageClass of a directory pool with every parameter set.
        let parameters = [
            ("pool", "p"),
            ("mobility", "Floating"),
            ("dirMode", "0750"),
            ("inodesPerGiB", "1000"),
            ("deleteGracePeriod", "24h"),
            // The external provisioner reads this parameter. A directory pool ignores it.
            (PARAM_FSTYPE, "xfs"),
        ];
        let directory = pool(api::PoolBackend::Directory);
        let spec = description("other", &class(&parameters, &[]), &volume, Some(&directory)).unwrap();
        let expected: api::LocalPathVolumeSpec = serde_json::from_value(serde_json::json!({
            "pool": "p", "sizeBytes": 10 * GIB, "node": "a", "mobility": "Floating", "dirMode": "0750",
            "inodesPerGiB": 1000, "deleteGraceSeconds": 86_400, "storageClass": "other",
            "accessMode": "ReadWriteOncePod", "claim": {"namespace": "prod", "name": "data"},
        }))
        .unwrap();
        assert_eq!(spec, expected);

        // A StorageClass of a thin pool: such a pool makes a filesystem for every volume.
        let thin = pool(api::PoolBackend::ThinLvm);
        let parameters = [("pool", "p"), (PARAM_FSTYPE, "xfs")];
        let spec = description("other", &class(&parameters, &["noatime", "nodev"]), &volume, Some(&thin)).unwrap();
        let expected: api::LocalPathVolumeSpec = serde_json::from_value(serde_json::json!({
            "pool": "p", "sizeBytes": 10 * GIB, "node": "a", "dirMode": "0770", "storageClass": "other",
            "accessMode": "ReadWriteOncePod", "claim": {"namespace": "prod", "name": "data"},
            "fsType": "xfs", "mountOptions": ["noatime", "nodev"],
        }))
        .unwrap();
        assert_eq!(spec, expected);
        // When the StorageClass names no filesystem, the volume gets the default filesystem of the
        // driver.
        let spec = description("other", &class(&[("pool", "p")], &[]), &volume, Some(&thin)).unwrap();
        assert_eq!(spec.fs_type.as_deref(), Some("ext4"));

        // A block volume stays a block volume and gets no filesystem from the driver.
        let mut device = volume.clone();
        device.spec.volume_mode = api::VolumeMode::Block;
        let spec = description("other", &class(&parameters, &["noatime"]), &device, Some(&thin)).unwrap();
        assert_eq!((spec.volume_mode, spec.fs_type, spec.mount_options.len()), (api::VolumeMode::Block, None, 0));

        // What `CreateVolume` refuses is refused here too, with the same message.
        let refused = |class: store::StorageClass, volume: &api::LocalPathVolume, pool: &api::PoolStatus| {
            let refusal = description("other", &class, volume, Some(pool)).unwrap_err();
            assert_eq!(refusal.code(), Code::InvalidArgument);
            refusal.message().to_string()
        };
        assert!(refused(class(&[("pool", "p")], &[]), &device, &directory).contains("volumeMode Block"));
        assert!(refused(class(&[("pool", "p")], &["noatime"]), &volume, &directory).contains("mount options"));
        assert!(refused(class(&[("pool", "p"), ("inodesPerGiB", "5")], &[]), &volume, &thin).contains("inodesPerGiB"));
        assert!(refused(class(&[("pool", "p"), (PARAM_FSTYPE, "btrfs")], &[]), &volume, &thin).contains("btrfs"));
        assert!(refused(class(&[("pool", "p"), ("replicas", "3")], &[]), &volume, &directory).contains("replicas"));
        assert!(refused(class(&[], &[]), &volume, &directory).contains("pool"));
    }

    #[tokio::test]
    async fn change_that_moves_no_data_is_one_write_and_stops_no_pod() {
        let (service, store) = cluster().await;
        let before = store.get("pv-data").unwrap();
        store.add_migration(migration(&["data"], "local-floating"));

        service.migrate_once(NOW).await;
        let admitted = status(&store);
        assert_eq!(admitted.phase, Some(api::MigrationPhase::Finishing), "{:?}", admitted.message);
        assert_eq!(admitted.volumes.len(), 1);
        assert_eq!((admitted.volumes[0].claim.as_str(), admitted.volumes[0].volume.as_str()), ("data", "pv-data"));
        assert_eq!(store.get("pv-data").unwrap().spec, before.spec, "admitted, the volume is as it was");

        service.migrate_once(NOW).await;
        let written = store.get("pv-data").unwrap();
        let expected = api::LocalPathVolumeSpec {
            mobility: api::Mobility::Floating,
            storage_class: Some("local-floating".into()),
            ..before.spec.clone()
        };
        assert_eq!(written.spec, expected);
        assert_eq!(written.metadata.generation, before.metadata.generation.map(|generation| generation + 1));
        assert_eq!(written.status, before.status, "the status is not written");
        // The agent has not reported the volume `Ready` with the new spec yet, so the migration
        // waits.
        service.migrate_once(NOW).await;
        assert_eq!(status(&store).phase, Some(api::MigrationPhase::Finishing));
        assert_eq!(store.get("pv-data").unwrap().metadata.generation, written.metadata.generation, "written once");

        kept(&store, "pv-data");
        service.migrate_once(NOW + 5).await;
        let done = status(&store);
        assert_eq!(done.phase, Some(api::MigrationPhase::Succeeded), "{:?}", done.message);
        assert_eq!(done.downtime_seconds, Some(0));
        assert_eq!(done.completed_at, Some(api::time(NOW + 5)));
        assert!(store.evicted.lock().unwrap().is_empty(), "no pod is stopped");
        assert!(store.operations.lock().unwrap().is_empty(), "nothing is asked of an agent");
    }

    #[tokio::test]
    async fn fields_of_the_old_description_that_the_new_one_has_not_are_gone() {
        let (service, store) = cluster().await;
        let options = serde_json::json!({
            "pool": "thin", "fsType": "ext4", "mountOptions": ["noatime"], "storageClass": "thin-noatime",
            "inodesPerGiB": 0, "deleteGraceSeconds": 3600,
        });
        add_volume(&store, "db", options).await;
        store.add_migration(migration(&["db"], "thin"));
        service.migrate_once(NOW).await;
        service.migrate_once(NOW).await;
        let written = store.get("pv-db").unwrap().spec;
        assert_eq!(written.storage_class.as_deref(), Some("thin"));
        assert!(written.mount_options.is_empty(), "{:?}", written.mount_options);
        assert_eq!(written.delete_grace_seconds, 0);
        assert_eq!((written.pool.as_str(), written.fs_type.as_deref()), ("thin", Some("ext4")));
    }

    #[tokio::test]
    async fn description_is_written_only_over_the_record_it_was_made_of() {
        let (_, store) = cluster().await;
        let read = store.get("pv-data").unwrap();
        let wanted = api::LocalPathVolumeSpec { mobility: api::Mobility::Floating, ..read.spec.clone() };
        // Another writer makes the volume larger in the meantime.
        store.change("pv-data", |volume| volume.spec.size_bytes = 20 * GIB);
        assert!(!store.set_description(&read, &wanted).await.unwrap());
        let kept = store.get("pv-data").unwrap().spec;
        assert_eq!((kept.size_bytes, kept.mobility), (20 * GIB, api::Mobility::Pinned));
    }

    #[tokio::test]
    async fn volume_of_the_storage_class_already_has_nothing_to_do() {
        let (service, store) = cluster().await;
        let before = store.get("pv-data").unwrap();
        store.add_migration(migration(&["data"], "local"));
        service.migrate_once(NOW).await;
        let done = status(&store);
        assert_eq!(done.phase, Some(api::MigrationPhase::Succeeded), "{:?}", done.message);
        assert_eq!((done.downtime_seconds, done.volumes.len()), (Some(0), 0));
        assert_eq!(store.get("pv-data").unwrap(), before);
    }

    #[tokio::test]
    async fn claim_of_the_pods_that_is_not_named_stays_as_it_is() {
        let (service, store) = cluster().await;
        add_volume(&store, "logs", serde_json::json!({})).await;
        store.add_pod("default", pod("app-0", &["data", "logs"]));
        store.add_migration(migration(&["data"], "local-floating"));
        service.migrate_once(NOW).await;
        service.migrate_once(NOW).await;
        assert_eq!(status(&store).phase, Some(api::MigrationPhase::Finishing), "{:?}", status(&store).message);
        assert_eq!(store.get("pv-data").unwrap().spec.storage_class.as_deref(), Some("local-floating"));
        assert_eq!(store.get("pv-logs").unwrap().spec.storage_class.as_deref(), Some("local"));
    }

    #[tokio::test]
    async fn volume_that_is_sent_to_a_node_meanwhile_waits_and_is_not_written() {
        let (service, store) = cluster().await;
        store.add_pool("b", "default", 100 * GIB);
        store.add_migration(migration(&["data"], "local-floating"));
        service.migrate_once(NOW).await;
        store.change("pv-data", |volume| volume.spec.node = "b".into());
        service.migrate_once(NOW).await;
        let waiting = status(&store);
        assert_eq!(waiting.phase, Some(api::MigrationPhase::Finishing));
        let message = waiting.message.unwrap_or_default();
        assert!(message.contains("claim data") && message.contains("on its way to node b"), "{message}");
        assert_eq!(store.get("pv-data").unwrap().spec.storage_class.as_deref(), Some("local"));
        // When `spec.node` is node a again, the migration changes the volume.
        store.change("pv-data", |volume| volume.spec.node = "a".into());
        kept(&store, "pv-data");
        service.migrate_once(NOW).await;
        assert_eq!(store.get("pv-data").unwrap().spec.storage_class.as_deref(), Some("local-floating"));
    }

    #[tokio::test]
    async fn volume_one_migration_has_is_not_taken_by_another() {
        let phase = |store: &memory::MemoryStore, name: &str| {
            let status = store.migration("default", name).and_then(|m| m.status).unwrap_or_default();
            (status.phase, status.message.unwrap_or_default())
        };
        let other = |name: &str, node: &str, class: Option<&str>| {
            let mut other = migration(&["data"], "");
            other.metadata.name = Some(name.into());
            other.spec.target_node = node.into();
            other.spec.target_storage_class = class.map(str::to_string);
            other
        };

        // The first migration has admitted the volume but has not written the new spec yet. The
        // volume already belongs to this migration. The names of the other migrations sort before
        // `change`, so the controller processes them first in every pass.
        let (service, store) = cluster().await;
        store.add_pool("b", "default", 100 * GIB);
        // A pod that a migration to another node can move: it has a controller.
        let mut owned = pod("app-0", &["data"]);
        owned.metadata.owner_references = Some(vec![
            serde_json::from_value(serde_json::json!({
                "apiVersion": "apps/v1", "kind": "StatefulSet", "name": "app", "uid": "uid-app", "controller": true,
            }))
            .unwrap(),
        ]);
        store.add_pod("default", owned);
        store.add_migration(migration(&["data"], "local-floating"));
        service.migrate_once(NOW).await;
        assert_eq!(status(&store).phase, Some(api::MigrationPhase::Finishing));
        assert_eq!(store.get("pv-data").unwrap().spec.storage_class.as_deref(), Some("local"));
        store.add_migration(other("a-class", "", Some("local")));
        store.add_migration(other("a-node", "b", None));
        for _ in 0..4 {
            service.migrate_once(NOW).await;
            kept(&store, "pv-data");
        }
        for name in ["a-class", "a-node"] {
            let (phase, message) = phase(&store, name);
            assert_eq!(phase, Some(api::MigrationPhase::Failed), "{name}: {message}");
            assert!(message.contains("is being migrated by LocalVolumeMigration default/change"), "{message}");
        }
        assert!(store.operations.lock().unwrap().is_empty(), "nothing is copied for a migration that is refused");
        assert!(store.evicted.lock().unwrap().is_empty());
        // The first migration succeeds, and it wrote the volume once.
        assert_eq!(status(&store).phase, Some(api::MigrationPhase::Succeeded));
        let volume = store.get("pv-data").unwrap();
        assert_eq!(volume.spec.storage_class.as_deref(), Some("local-floating"));
        assert_eq!(volume.metadata.generation, Some(2));

        // A migration to another node holds the volume: a migration that sets a StorageClass does
        // not take it.
        let (service, store) = cluster().await;
        store.add_pool("b", "default", 100 * GIB);
        let mut moving = other("a-node", "b", None);
        moving.metadata.uid = Some("uid-a-node".into());
        moving.status = Some(api::LocalVolumeMigrationStatus {
            phase: Some(api::MigrationPhase::Finishing),
            volumes: vec![api::MigratedVolume {
                claim: "data".into(),
                volume: "pv-data".into(),
                volume_uid: "uid-pv-data".into(),
                source_node: "a".into(),
            }],
            ..Default::default()
        });
        store.add_migration(moving);
        let message = refusal(&service, &store, "local-floating").await;
        assert!(message.contains("is being migrated by LocalVolumeMigration default/a-node"), "{message}");
        assert_eq!(store.get("pv-data").unwrap().spec.storage_class.as_deref(), Some("local"));
    }

    #[tokio::test]
    async fn migration_is_refused_with_its_reason() {
        // A StorageClass whose name cannot be a label value.
        let (service, store) = cluster().await;
        store.classes.lock().unwrap().insert("not a label".into(), class(&[("pool", "default")], &[]));
        let message = refusal(&service, &store, "not a label").await;
        assert!(message.contains("cannot be the value of a label"), "{message}");

        // A StorageClass that does not exist.
        let (service, store) = cluster().await;
        let message = refusal(&service, &store, "none").await;
        assert!(message.contains("StorageClass none does not exist"), "{message}");

        // A StorageClass of another provisioner.
        let (service, store) = cluster().await;
        let foreign =
            store::StorageClass { provisioner: "ebs.csi.aws.com".into(), ..class(&[("pool", "default")], &[]) };
        store.classes.lock().unwrap().insert("gp3".into(), foreign);
        let message = refusal(&service, &store, "gp3").await;
        assert!(message.contains("provisioner ebs.csi.aws.com"), "{message}");

        // A StorageClass that `CreateVolume` would refuse for such a volume.
        let (service, store) = cluster().await;
        store.classes.lock().unwrap().insert("odd".into(), class(&[("pool", "default"), ("dirMode", "rwx")], &[]));
        let message = refusal(&service, &store, "odd").await;
        assert!(message.contains("claim data") && message.contains("dirMode"), "{message}");

        // A pool that the node does not have, and a pool that is not ready.
        let (service, store) = cluster().await;
        store.classes.lock().unwrap().insert("elsewhere".into(), class(&[("pool", "elsewhere")], &[]));
        let message = refusal(&service, &store, "elsewhere").await;
        assert!(message.contains("pool elsewhere") && message.contains("not ready on node a"), "{message}");
        let (service, store) = cluster().await;
        store.add_pool_in_state("a", "broken", 100 * GIB, api::PoolState::Unusable);
        capable(&store, true);
        store.classes.lock().unwrap().insert("broken".into(), class(&[("pool", "broken")], &[]));
        let message = refusal(&service, &store, "broken").await;
        assert!(message.contains("pool broken") && message.contains("not ready on node a"), "{message}");

        // More files than the StorageClass allows for a volume of this size.
        let (service, store) = cluster().await;
        store.classes.lock().unwrap().insert("few".into(), class(&[("pool", "default"), ("inodesPerGiB", "100")], &[]));
        store.change("pv-data", |volume| volume.status.as_mut().unwrap().used_inodes = Some(1001));
        let message = refusal(&service, &store, "few").await;
        assert!(message.contains("1001 files") && message.contains("1000"), "{message}");

        // An agent that does not report that it can keep such a volume, and an agent that has not
        // reported for too long.
        let (service, store) = cluster().await;
        capable(&store, false);
        let message = refusal(&service, &store, "local-floating").await;
        assert!(message.contains("agent of node a") && message.contains("older version"), "{message}");
        let (service, store) = cluster().await;
        store.age_report("a", Some(3600));
        let message = refusal(&service, &store, "local-floating").await;
        assert!(message.contains("has not reported"), "{message}");

        // A volume that is not ready.
        let (service, store) = cluster().await;
        store.change("pv-data", |volume| volume.status.as_mut().unwrap().phase = Some(api::Phase::Lost));
        let message = refusal(&service, &store, "local-floating").await;
        assert!(message.contains("claim data is not ready"), "{message}");

        // A migration that sets both a node and a StorageClass.
        let (service, store) = cluster().await;
        let mut both = migration(&["data"], "local-floating");
        both.spec.target_node = "b".into();
        store.add_migration(both);
        service.migrate_once(NOW).await;
        let refused = status(&store);
        assert_eq!(refused.phase, Some(api::MigrationPhase::Failed));
        assert!(refused.message.unwrap_or_default().contains("one of the two"));

        // A migration that sets neither.
        let (service, store) = cluster().await;
        let mut neither = migration(&["data"], "local-floating");
        neither.spec.target_storage_class = None;
        store.add_migration(neither);
        service.migrate_once(NOW).await;
        let refused = status(&store);
        assert_eq!(refused.phase, Some(api::MigrationPhase::Failed));
        assert!(refused.message.unwrap_or_default().contains("neither targetNode nor targetStorageClass"));
    }

    /// Builds pod `name` of a StatefulSet, created at `created`, that uses `claims` on node a.
    fn owned(name: &str, created: u64, claims: &[&str]) -> Pod {
        let mut pod = pod(name, claims);
        pod.metadata.creation_timestamp = Some(api::time(created));
        let owner = serde_json::json!({
            "apiVersion": "apps/v1", "kind": "StatefulSet", "name": "app", "uid": "u", "controller": true,
        });
        pod.metadata.owner_references = Some(vec![serde_json::from_value(owner).unwrap()]);
        pod
    }

    /// Builds the test cluster where pod app-0 belongs to a StatefulSet, so a controller starts it
    /// again after an eviction.
    async fn restartable() -> (Arc<ControllerService<memory::MemoryStore>>, Arc<memory::MemoryStore>) {
        let (service, store) = cluster().await;
        store.add_pod("default", owned("app-0", 1_000, &["data"]));
        (service, store)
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

    fn asked(store: &memory::MemoryStore, kind: api::OperationType) -> Vec<api::LocalCSIAgentOperation> {
        store.operations.lock().unwrap().values().filter(|operation| operation.spec.kind == kind).cloned().collect()
    }

    /// Runs passes of the migration loop at `now` until `reached` returns `true`. After each pass
    /// the agents complete their operations. Panics after 20 passes; `what` names the awaited state
    /// in the panic message.
    async fn until(
        service: &ControllerService<memory::MemoryStore>,
        store: &memory::MemoryStore,
        now: u64,
        what: &str,
        reached: impl Fn(&memory::MemoryStore) -> bool,
    ) {
        for _ in 0..20 {
            if reached(store) {
                return;
            }
            service.migrate_once(now).await;
            agents(store);
        }
        panic!("never got to where {what}: {:?}", status(store));
    }

    fn phase_is(phase: api::MigrationPhase) -> impl Fn(&memory::MemoryStore) -> bool {
        move |store| status(store).phase == Some(phase)
    }

    /// Adds a migration of claim `data` to StorageClass `fast` and runs it until the volume is
    /// fenced: `spec` describes the volume with the new StorageClass, and the data is still where
    /// it was.
    async fn fenced() -> (Arc<ControllerService<memory::MemoryStore>>, Arc<memory::MemoryStore>) {
        let (service, store) = restartable().await;
        let mut change = migration(&["data"], "fast");
        change.spec.cutover_timeout = Some("30s".into());
        store.add_migration(change);
        until(&service, &store, NOW, "the volume is fenced", |store| {
            store.get("pv-data").unwrap().changing().is_some()
        })
        .await;
        (service, store)
    }

    #[tokio::test]
    async fn volume_is_copied_into_the_pool_of_its_new_storage_class_and_then_handed_over() {
        let (service, store) = restartable().await;
        store.add_migration(migration(&["data"], "fast"));
        let was = store.get("pv-data").unwrap();

        service.migrate_once(NOW).await;
        assert_eq!(status(&store).phase, Some(api::MigrationPhase::Precopying), "{:?}", status(&store));
        service.migrate_once(NOW).await;
        let copies = asked(&store, api::OperationType::Copy);
        let [copy] = copies.as_slice() else { panic!("one warm copy is asked for: {copies:?}") };
        assert_eq!((copy.spec.node.as_str(), copy.source_node()), ("a", Some("a")), "on the node of the volume");
        let becomes = copy.description().expect("the copy is made by the description the volume is to have");
        assert_eq!((becomes.pool.as_str(), becomes.storage_class.as_deref()), ("fast", Some("fast")));
        service.migrate_once(NOW).await;
        assert_eq!(store.get("pv-data").unwrap(), was, "the record is as it was while the copy is warm");
        assert!(store.evicted.lock().unwrap().is_empty(), "and the pod runs on");

        agents(&store);
        until(&service, &store, NOW, "the pods are being stopped", phase_is(api::MigrationPhase::CuttingOver)).await;
        until(&service, &store, NOW, "the volume is fenced", |store| {
            store.get("pv-data").unwrap().changing().is_some()
        })
        .await;
        let fenced = store.get("pv-data").unwrap();
        assert_eq!((fenced.spec.pool.as_str(), fenced.spec.storage_class.as_deref()), ("fast", Some("fast")));
        assert_eq!(fenced.changing(), Some(&was.spec.described()), "what the volume was is on record");
        assert_eq!(fenced.data_pool(), "default", "and its data is where it was");
        assert_eq!((fenced.spec.node.as_str(), fenced.data_node(), fenced.moves()), ("a", "a", 0));
        assert_eq!(fenced.spec.size_bytes, was.spec.size_bytes);
        assert!(asked(&store, api::OperationType::Sync).is_empty(), "no last pass while the pod has the volume");

        until(&service, &store, NOW, "the pod is stopped", |store| !store.evicted.lock().unwrap().is_empty()).await;
        assert_eq!(*store.evicted.lock().unwrap(), [("default".into(), "app-0".into())]);
        until(&service, &store, NOW + 5, "the last pass is asked for", |store| {
            !asked(store, api::OperationType::Sync).is_empty()
        })
        .await;
        let passes = asked(&store, api::OperationType::Sync);
        let [pass] = passes.as_slice() else { panic!("one last pass: {passes:?}") };
        assert_eq!((pass.spec.node.as_str(), pass.source_node()), ("a", Some("a")));
        assert_eq!(pass.spec.sync.as_ref().unwrap().verify, Some(api::Verify::Checksum));

        until(&service, &store, NOW + 7, "the volume is handed over", phase_is(api::MigrationPhase::Finishing)).await;
        let handed = store.get("pv-data").unwrap();
        assert_eq!(handed.status.as_ref().unwrap().from, None, "the copy is the volume now");
        assert_eq!((handed.data_pool(), handed.data_node(), handed.moves()), ("fast", "a", 1));
        assert_eq!(handed.status.as_ref().unwrap().phase, Some(api::Phase::Pending), "until its agent has it");
        assert_eq!(handed.metadata.generation, fenced.metadata.generation, "the hand over is one write of the status");
        assert_eq!(status(&store).downtime_seconds, Some(7));

        service.migrate_once(NOW + 8).await;
        assert_eq!(status(&store).phase, Some(api::MigrationPhase::Finishing), "until the agent keeps the volume");
        kept(&store, "pv-data");
        until(&service, &store, NOW + 9, "the migration is done", phase_is(api::MigrationPhase::Succeeded)).await;
        assert_eq!(store.evicted.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn what_a_volume_was_is_written_before_what_it_is_to_be() {
        let (service, store) = restartable().await;
        store.add_migration(migration(&["data"], "fast"));
        let was = store.get("pv-data").unwrap().spec.described();
        until(&service, &store, NOW, "the pods are being stopped", phase_is(api::MigrationPhase::CuttingOver)).await;
        // Another writer changes the volume before every second pass, so a write of the fence
        // fails. Whichever write fails, `spec` must never have the new description unless
        // `status.from` holds the old one.
        for pass in 0..12 {
            if pass % 2 == 0 {
                let touch = |store: &memory::MemoryStore| {
                    store.change("pv-data", |volume| {
                        volume
                            .metadata
                            .labels
                            .get_or_insert_with(Default::default)
                            .insert("touched".into(), "yes".into());
                    })
                };
                *store.meanwhile.lock().unwrap() = Some(Box::new(touch));
            }
            service.migrate_once(NOW).await;
            let volume = store.get("pv-data").unwrap();
            let recorded = volume.status.as_ref().and_then(|status| status.from.as_ref());
            assert!(
                volume.spec.pool == "default" || recorded == Some(&was),
                "{:?} with {recorded:?}",
                volume.spec.pool
            );
        }
        assert_eq!(store.get("pv-data").unwrap().changing(), Some(&was), "and it gets there all the same");
    }

    #[tokio::test]
    async fn change_whose_pods_do_not_let_go_in_time_is_called_back() {
        let (service, store) = fenced().await;
        let was = store.get("pv-data").unwrap().changing().cloned().unwrap();
        store.lingering.lock().unwrap().insert(("default".into(), "app-0".into()));
        service.migrate_once(NOW + 10).await;

        until(&service, &store, NOW + 3600, "the migration has failed", phase_is(api::MigrationPhase::Failed)).await;
        let back = store.get("pv-data").unwrap();
        assert_eq!(back.spec.described(), was, "the record describes the volume as its data is");
        assert_eq!(back.status.as_ref().unwrap().from, None);
        assert_eq!((back.data_pool(), back.moves()), ("default", 0));
        assert_eq!(asked(&store, api::OperationType::Cancel).len(), 1, "the copy is given up");
        assert!(status(&store).message.unwrap_or_default().contains("called back"), "{:?}", status(&store));
    }

    #[tokio::test]
    async fn change_deleted_before_the_hand_over_is_called_back() {
        // The migration is deleted during the warm copy: the controller cancels the copy, and the
        // `LocalPathVolume` was never changed.
        let (service, store) = restartable().await;
        store.add_migration(migration(&["data"], "fast"));
        let was = store.get("pv-data").unwrap();
        until(&service, &store, NOW, "a copy is asked for", |store| !asked(store, api::OperationType::Copy).is_empty())
            .await;
        store.migrations.lock().unwrap().clear();
        service.migrate_once(NOW).await;
        assert_eq!(asked(&store, api::OperationType::Cancel).len(), 1, "the copy is given up");
        agents(&store);
        service.migrate_once(NOW).await;
        assert_eq!(store.get("pv-data").unwrap(), was);
        let operations: Vec<_> = store.operations.lock().unwrap().values().cloned().collect();
        assert!(store.get("pv-data").unwrap().migration(operations.iter()).is_none());

        // The migration is deleted when the volume is fenced: the controller restores the old
        // description.
        let (service, store) = fenced().await;
        let was = store.get("pv-data").unwrap().changing().cloned().unwrap();
        store.migrations.lock().unwrap().clear();
        for _ in 0..4 {
            service.migrate_once(NOW).await;
            agents(&store);
        }
        let back = store.get("pv-data").unwrap();
        assert_eq!(back.spec.described(), was);
        assert_eq!(back.status.as_ref().unwrap().from, None);
        assert_eq!(back.moves(), 0);
    }

    #[tokio::test]
    async fn change_deleted_after_the_hand_over_stays_done() {
        let (service, store) = restartable().await;
        store.add_migration(migration(&["data"], "fast"));
        until(&service, &store, NOW, "the volume is handed over", phase_is(api::MigrationPhase::Finishing)).await;
        store.migrations.lock().unwrap().clear();
        for _ in 0..4 {
            service.migrate_once(NOW).await;
            agents(&store);
        }
        let volume = store.get("pv-data").unwrap();
        assert_eq!((volume.spec.pool.as_str(), volume.data_pool(), volume.moves()), ("fast", "fast", 1));
        assert_eq!(volume.status.as_ref().unwrap().from, None);
    }

    #[tokio::test]
    async fn volume_that_changes_its_storage_class_is_neither_grown_nor_deleted_nor_published_elsewhere() {
        use crate::csi::controller_server::Controller as _;
        let (service, store) = fenced().await;
        let before = store.get("pv-data").unwrap();

        let grow = csi::ControllerExpandVolumeRequest {
            volume_id: "pv-data".into(),
            capacity_range: Some(csi::CapacityRange { required_bytes: (20 * GIB) as i64, limit_bytes: 0 }),
            ..Default::default()
        };
        let refused = service.controller_expand_volume(tonic::Request::new(grow)).await.unwrap_err();
        assert_eq!(refused.code(), Code::Unavailable, "{refused:?}");
        assert!(refused.message().contains("StorageClass"), "{refused:?}");

        let delete = csi::DeleteVolumeRequest { volume_id: "pv-data".into(), ..Default::default() };
        let refused = service.delete_volume(tonic::Request::new(delete)).await.unwrap_err();
        assert!(refused.message().contains("StorageClass"), "{refused:?}");

        store.add_pool("b", "fast", 100 * GIB);
        let publish = csi::ControllerPublishVolumeRequest {
            volume_id: "pv-data".into(),
            node_id: "b".into(),
            ..Default::default()
        };
        let refused = service.controller_publish_volume(tonic::Request::new(publish)).await.unwrap_err();
        assert!(refused.message().contains("StorageClass"), "{refused:?}");

        let after = store.get("pv-data").unwrap();
        assert_eq!((after.spec, after.status.unwrap().from), (before.spec, before.status.unwrap().from));
    }

    #[tokio::test]
    async fn copy_is_refused_where_it_cannot_be_made() {
        // The pool of the new StorageClass does not have enough space for the copy.
        let (service, store) = restartable().await;
        store.add_pool("a", "small", 5 * GIB);
        capable(&store, true);
        store.classes.lock().unwrap().insert("small".into(), class(&[("pool", "small")], &[]));
        let message = refusal(&service, &store, "small").await;
        assert!(message.contains("pool small on node a") && message.contains("needed"), "{message}");

        // A pod that no controller would start again.
        let (service, store) = cluster().await;
        let message = refusal(&service, &store, "fast").await;
        assert!(message.contains("pod app-0 has no controller"), "{message}");

        // An agent that cannot make copies: it does not report `CAPABILITY_OPERATIONS`.
        let (service, store) = restartable().await;
        {
            let mut nodes = store.nodes.lock().unwrap();
            let status = nodes.get_mut("a").and_then(|node| node.status.as_mut()).unwrap();
            status.capabilities.retain(|capability| capability != api::CAPABILITY_OPERATIONS);
        }
        let message = refusal(&service, &store, "fast").await;
        assert!(message.contains("agent of node a"), "{message}");

        // Two pools that are the same directory.
        let (service, store) = restartable().await;
        store.add_pool("a", "alias", 100 * GIB);
        capable(&store, true);
        {
            let mut nodes = store.nodes.lock().unwrap();
            let status = nodes.get_mut("a").and_then(|node| node.status.as_mut()).unwrap();
            status.pools.last_mut().unwrap().path = "/mnt/default".into();
        }
        store.classes.lock().unwrap().insert("alias".into(), class(&[("pool", "alias")], &[]));
        let message = refusal(&service, &store, "alias").await;
        assert!(message.contains("pool default and pool alias") && message.contains("one directory"), "{message}");
    }

    #[tokio::test]
    async fn room_of_a_volume_that_changes_is_taken_in_both_pools() {
        use crate::csi::controller_server::Controller as _;
        let free = |service: Arc<ControllerService<memory::MemoryStore>>, pool: &'static str| async move {
            let request = csi::GetCapacityRequest {
                parameters: HashMap::from([(request::PARAM_POOL.to_string(), pool.to_string())]),
                accessible_topology: Some(csi::Topology {
                    segments: HashMap::from([(crate::topology_node().to_string(), "a".to_string())]),
                }),
                ..Default::default()
            };
            service.get_capacity(tonic::Request::new(request)).await.unwrap().into_inner().available_capacity as u64
        };
        let (service, store) = restartable().await;
        assert_eq!(
            (free(service.clone(), "default").await, free(service.clone(), "fast").await),
            (90 * GIB, 100 * GIB)
        );
        store.add_migration(migration(&["data"], "fast"));
        until(&service, &store, NOW, "a copy is asked for", |store| !asked(store, api::OperationType::Copy).is_empty())
            .await;
        assert_eq!((free(service.clone(), "default").await, free(service.clone(), "fast").await), (90 * GIB, 90 * GIB));
        until(&service, &store, NOW, "the volume is fenced", |store| {
            store.get("pv-data").unwrap().changing().is_some()
        })
        .await;
        assert_eq!((free(service.clone(), "default").await, free(service.clone(), "fast").await), (90 * GIB, 90 * GIB));
        until(&service, &store, NOW, "the volume is handed over", phase_is(api::MigrationPhase::Finishing)).await;
        assert_eq!(free(service.clone(), "fast").await, 90 * GIB);
    }

    #[tokio::test]
    async fn change_of_a_volume_that_follows_its_pod_away_meanwhile_is_called_back_where_the_copy_was_asked() {
        let (service, store) = restartable().await;
        store.add_pool("b", "default", 100 * GIB);
        store.add_migration(migration(&["data"], "fast"));
        until(&service, &store, NOW, "a copy is asked for", |store| !asked(store, api::OperationType::Copy).is_empty())
            .await;
        // The volume follows a pod and is handed over to node b before the copy is done.
        store.operations.lock().unwrap().values_mut().for_each(|operation| operation.status = None);
        store.change("pv-data", |volume| {
            volume.spec.node = "b".into();
            volume.status.as_mut().unwrap().node = Some("b".into());
        });
        service.migrate_once(NOW).await;
        service.migrate_once(NOW).await;
        let cancels = asked(&store, api::OperationType::Cancel);
        let [cancel] = cancels.as_slice() else { panic!("the copy is called off: {cancels:?}") };
        assert_eq!(cancel.spec.node, "a", "on the node that was asked for it");
        until(&service, &store, NOW, "the migration has failed", phase_is(api::MigrationPhase::Failed)).await;
        assert!(status(&store).message.unwrap_or_default().contains("has moved to node b"), "{:?}", status(&store));
        let operations: Vec<_> = store.operations.lock().unwrap().values().cloned().collect();
        let copy = operations.iter().find(|operation| operation.description().is_some()).unwrap();
        assert!(!copy.chain_open(&operations), "nothing holds the volume for the change any more");
    }

    /// Builds the test cluster with a second thin pool `thin2` on node a and a ready volume `pv-db`
    /// with StorageClass `thin` and ext4, used by pod app-0 of a StatefulSet.
    async fn thin_cluster() -> (Arc<ControllerService<memory::MemoryStore>>, Arc<memory::MemoryStore>) {
        let (service, store) = cluster().await;
        store.add_thin_pool("a", "thin2", "vg/pool2", 100 * GIB);
        capable(&store, true);
        let classes = [
            ("thin2", class(&[("pool", "thin2")], &[])),
            ("thin2-xfs", class(&[("pool", "thin2"), (PARAM_FSTYPE, "xfs")], &[])),
        ];
        store.classes.lock().unwrap().extend(classes.map(|(name, class)| (name.to_string(), class)));
        let thin = serde_json::json!({"pool": "thin", "fsType": "ext4", "storageClass": "thin"});
        add_volume(&store, "db", thin).await;
        store.add_pod("default", owned("app-0", 1_000, &["db"]));
        (service, store)
    }

    #[tokio::test]
    async fn volume_of_a_thin_pool_is_copied_into_another_thin_pool_when_its_filesystem_stays() {
        let (service, store) = thin_cluster().await;
        store.add_migration(migration(&["db"], "thin2"));
        until(&service, &store, NOW, "a copy is asked for", |store| !asked(store, api::OperationType::Copy).is_empty())
            .await;
        let copies = asked(&store, api::OperationType::Copy);
        let [copy] = copies.as_slice() else { panic!("one warm copy is asked for: {copies:?}") };
        assert_eq!((copy.spec.volume.as_str(), copy.spec.node.as_str(), copy.source_node()), ("pv-db", "a", Some("a")));
        let becomes = copy.description().unwrap();
        assert_eq!((becomes.pool.as_str(), becomes.storage_class.as_deref()), ("thin2", Some("thin2")));
        until(&service, &store, NOW, "the volume is handed over", phase_is(api::MigrationPhase::Finishing)).await;
        let handed = store.get("pv-db").unwrap();
        assert_eq!((handed.data_pool(), handed.moves()), ("thin2", 1));
        assert_eq!(handed.status.unwrap().from, None);
    }

    #[tokio::test]
    async fn two_names_of_one_thin_pool_give_nothing_to_copy_between() {
        // Two pools of the configuration that are the same thin pool on the node.
        let (service, store) = thin_cluster().await;
        store.add_thin_pool("a", "same", "vg/pool", 100 * GIB);
        capable(&store, true);
        store.classes.lock().unwrap().insert("same".into(), class(&[("pool", "same")], &[]));
        store.add_migration(migration(&["db"], "same"));
        service.migrate_once(NOW).await;
        let message = status(&store).message.unwrap_or_default();
        assert_eq!(status(&store).phase, Some(api::MigrationPhase::Failed), "{message}");
        assert!(message.contains("pool thin and pool same") && message.contains("one thin pool"), "{message}");
    }

    #[tokio::test]
    async fn block_volume_of_a_thin_pool_is_copied_into_another_thin_pool() {
        let (service, store) = thin_cluster().await;
        let raw = serde_json::json!({"pool": "thin", "volumeMode": "Block", "storageClass": "thin"});
        add_volume(&store, "raw", raw).await;
        store.add_pod("default", owned("app-0", 1_000, &["raw"]));
        // The filesystem that the StorageClass names does not matter: the driver makes no
        // filesystem for a block volume.
        for target in ["thin2", "thin2-xfs"] {
            store.migrations.lock().unwrap().clear();
            store.operations.lock().unwrap().clear();
            store.add_migration(migration(&["raw"], target));
            until(&service, &store, NOW, "a copy is asked for", |store| {
                !asked(store, api::OperationType::Copy).is_empty()
            })
            .await;
            let copies = asked(&store, api::OperationType::Copy);
            let becomes = copies[0].description().unwrap();
            assert_eq!((becomes.pool.as_str(), becomes.volume_mode), ("thin2", api::VolumeMode::Block), "{target}");
        }
    }

    /// Makes the agent report, for every operation of `kind`, that the copy has no space for the
    /// data of the volume.
    fn out_of_room(store: &memory::MemoryStore, kind: api::OperationType) {
        for operation in store.operations.lock().unwrap().values_mut().filter(|op| op.spec.kind == kind) {
            let status = operation.status.get_or_insert_with(Default::default);
            status.state = Some(api::TransferState::Failed);
            status.reason = Some(api::REASON_NO_ROOM.to_string());
        }
    }

    #[tokio::test]
    async fn volume_goes_between_a_pool_of_directories_and_a_thin_pool_as_a_tree() {
        // From a directory pool into a thin pool.
        let (service, store) = restartable().await;
        store.add_migration(migration(&["data"], "thin"));
        until(&service, &store, NOW, "a copy is asked for", |store| !asked(store, api::OperationType::Copy).is_empty())
            .await;
        let copies = asked(&store, api::OperationType::Copy);
        let [copy] = copies.as_slice() else { panic!("one warm copy is asked for: {copies:?}") };
        assert_eq!((copy.spec.node.as_str(), copy.source_node()), ("a", Some("a")));
        assert_eq!(copy.description().unwrap().pool, "thin");
        until(&service, &store, NOW, "the volume is handed over", phase_is(api::MigrationPhase::Finishing)).await;
        let handed = store.get("pv-data").unwrap();
        assert_eq!((handed.data_pool(), handed.moves(), handed.changing()), ("thin", 1, None));

        // From a thin pool into a directory pool.
        let (service, store) = thin_cluster().await;
        store.add_migration(migration(&["db"], "fast"));
        until(&service, &store, NOW, "the volume is handed over", phase_is(api::MigrationPhase::Finishing)).await;
        let handed = store.get("pv-db").unwrap();
        assert_eq!((handed.data_pool(), handed.moves()), ("fast", 1));
        assert_eq!(handed.spec.fs_type, None, "a directory has no filesystem of its own");
    }

    #[tokio::test]
    async fn thin_volume_gets_another_filesystem_in_its_pool_and_in_another() {
        for (target, pool) in [("thin-xfs", "thin"), ("thin2-xfs", "thin2")] {
            let (service, store) = thin_cluster().await;
            store.add_migration(migration(&["db"], target));
            until(&service, &store, NOW, "a copy is asked for", |store| {
                !asked(store, api::OperationType::Copy).is_empty()
            })
            .await;
            let copies = asked(&store, api::OperationType::Copy);
            let becomes = copies[0].description().unwrap();
            assert_eq!((becomes.pool.as_str(), becomes.fs_type.as_deref()), (pool, Some("xfs")), "{target}");
            assert_eq!(store.get("pv-db").unwrap().spec.fs_type.as_deref(), Some("ext4"), "{target}: not yet");
            until(&service, &store, NOW, "the volume is handed over", phase_is(api::MigrationPhase::Finishing)).await;
            let handed = store.get("pv-db").unwrap();
            assert_eq!((handed.data_pool(), handed.spec.fs_type.as_deref(), handed.moves()), (pool, Some("xfs"), 1));
        }
    }

    #[tokio::test]
    async fn filesystem_that_is_named_is_the_one_taken_by_default_and_nothing_is_copied_for_it() {
        let (service, store) = cluster().await;
        let named = class(&[("pool", "thin"), (PARAM_FSTYPE, "ext4")], &[]);
        store.classes.lock().unwrap().insert("thin-ext4".into(), named);
        // A StorageClass that names no filesystem made the volume, so the volume has ext4.
        add_volume(&store, "db", serde_json::json!({"pool": "thin", "storageClass": "thin"})).await;
        store.add_migration(migration(&["db"], "thin-ext4"));
        until(&service, &store, NOW, "the volume is described anew", |store| {
            store.get("pv-db").unwrap().spec.storage_class.as_deref() == Some("thin-ext4")
        })
        .await;
        assert!(asked(&store, api::OperationType::Copy).is_empty());
        let volume = store.get("pv-db").unwrap();
        assert_eq!((volume.spec.fs_type.as_deref(), volume.changing(), volume.moves()), (Some("ext4"), None, 0));
        assert!(store.evicted.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn device_is_not_copied_into_a_pool_of_directories() {
        let (service, store) = thin_cluster().await;
        let raw = serde_json::json!({"pool": "thin", "volumeMode": "Block", "storageClass": "thin"});
        add_volume(&store, "raw", raw).await;
        let before = store.get("pv-raw").unwrap();
        store.add_migration(migration(&["raw"], "fast"));
        service.migrate_once(NOW).await;
        let refused = status(&store);
        assert_eq!(refused.phase, Some(api::MigrationPhase::Failed), "{:?}", refused.message);
        let message = refused.message.unwrap_or_default();
        assert!(message.contains("volumeMode Block is not supported"), "{message}");
        assert_eq!(store.get("pv-raw").unwrap(), before);
        assert!(asked(&store, api::OperationType::Copy).is_empty());
    }

    #[tokio::test]
    async fn tree_that_has_outgrown_the_size_of_its_volume_is_refused_before_anything_is_done() {
        let (service, store) = restartable().await;
        store.change("pv-data", |volume| volume.status.as_mut().unwrap().used_bytes = Some(11 * GIB));
        let before = store.get("pv-data").unwrap();
        let message = refusal(&service, &store, "thin").await;
        assert!(message.contains(&format!("{} bytes written", 11 * GIB)), "{message}");
        assert!(message.contains(&format!("its size of {} bytes", 10 * GIB)), "{message}");
        assert_eq!(store.get("pv-data").unwrap(), before);
        assert!(asked(&store, api::OperationType::Copy).is_empty());
        assert!(store.evicted.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn warm_copy_that_does_not_fit_fails_the_migration_and_its_pods_run_on() {
        let (service, store) = restartable().await;
        store.change("pv-data", |volume| volume.status.as_mut().unwrap().used_bytes = Some(9 * GIB));
        store.add_migration(migration(&["data"], "thin"));
        let was = store.get("pv-data").unwrap();
        until(&service, &store, NOW, "a copy is asked for", |store| !asked(store, api::OperationType::Copy).is_empty())
            .await;
        out_of_room(&store, api::OperationType::Copy);
        service.migrate_once(NOW).await;
        assert_eq!(status(&store).phase, Some(api::MigrationPhase::RollingBack), "{:?}", status(&store));
        // The agent keeps retrying the copy, and removes the copy when it gets the `Cancel`.
        for _ in 0..4 {
            out_of_room(&store, api::OperationType::Copy);
            service.migrate_once(NOW).await;
            let mut operations = store.operations.lock().unwrap();
            for cancel in operations.values_mut().filter(|op| op.spec.kind == api::OperationType::Cancel) {
                cancel.status.get_or_insert_with(Default::default).state = Some(api::TransferState::Completed);
            }
        }
        let failed = status(&store);
        assert_eq!(failed.phase, Some(api::MigrationPhase::Failed), "{:?}", failed.message);
        let message = failed.message.unwrap_or_default();
        assert!(message.contains("claim data does not fit into its copy in pool thin"), "{message}");
        assert!(message.contains(&format!("{} bytes are written", 9 * GIB)), "{message}");
        assert!(message.contains(&format!("the copy of {} bytes is full", 10 * GIB)), "{message}");
        assert_eq!(store.get("pv-data").unwrap(), was, "the record was never touched");
        assert!(store.evicted.lock().unwrap().is_empty(), "no pod was stopped");
        assert_eq!(asked(&store, api::OperationType::Cancel).len(), 1, "the copy is given up");
    }

    #[tokio::test]
    async fn warm_copy_that_takes_no_more_files_fails_the_migration_with_their_number() {
        let (service, store) = restartable().await;
        store.change("pv-data", |volume| volume.status.as_mut().unwrap().used_inodes = Some(70_000));
        store.add_migration(migration(&["data"], "thin"));
        let was = store.get("pv-data").unwrap();
        until(&service, &store, NOW, "a copy is asked for", |store| !asked(store, api::OperationType::Copy).is_empty())
            .await;
        // The agent reports this with a separate reason (`REASON_NO_FILES`): the bytes of the
        // volume may fit even when the files do not.
        let out_of_files = |store: &memory::MemoryStore| {
            for operation in store.operations.lock().unwrap().values_mut() {
                if operation.spec.kind == api::OperationType::Copy {
                    let status = operation.status.get_or_insert_with(Default::default);
                    status.state = Some(api::TransferState::Failed);
                    status.reason = Some(api::REASON_NO_FILES.to_string());
                }
            }
        };
        out_of_files(&store);
        service.migrate_once(NOW).await;
        assert_eq!(status(&store).phase, Some(api::MigrationPhase::RollingBack), "{:?}", status(&store));
        for _ in 0..4 {
            out_of_files(&store);
            service.migrate_once(NOW).await;
            let mut operations = store.operations.lock().unwrap();
            for cancel in operations.values_mut().filter(|op| op.spec.kind == api::OperationType::Cancel) {
                cancel.status.get_or_insert_with(Default::default).state = Some(api::TransferState::Completed);
            }
        }
        let failed = status(&store);
        assert_eq!(failed.phase, Some(api::MigrationPhase::Failed), "{:?}", failed.message);
        let message = failed.message.unwrap_or_default();
        assert!(message.contains("claim data does not fit into its copy in pool thin"), "{message}");
        assert!(message.contains("70000 files are in it"), "{message}");
        assert!(message.contains(&format!("the copy of {} bytes takes no more files", 10 * GIB)), "{message}");
        assert!(!message.contains("is full"), "{message}");
        assert_eq!(store.get("pv-data").unwrap(), was, "the record was never touched");
        assert!(store.evicted.lock().unwrap().is_empty(), "no pod was stopped");
    }

    #[tokio::test]
    async fn last_pass_that_does_not_fit_calls_the_volume_back_without_waiting_for_the_timeout() {
        let (service, store) = fenced().await;
        let was = store.get("pv-data").unwrap().changing().cloned().unwrap();
        until(&service, &store, NOW + 5, "the last pass is asked for", |store| {
            !asked(store, api::OperationType::Sync).is_empty()
        })
        .await;
        out_of_room(&store, api::OperationType::Sync);
        // Long before the end of the 30 seconds that the pods have to stop (`cutoverTimeout`).
        service.migrate_once(NOW + 6).await;
        assert_eq!(status(&store).phase, Some(api::MigrationPhase::RollingBack), "{:?}", status(&store));
        assert!(status(&store).message.unwrap_or_default().contains("does not fit"), "{:?}", status(&store));
        for _ in 0..6 {
            service.migrate_once(NOW + 6).await;
            let mut operations = store.operations.lock().unwrap();
            for cancel in operations.values_mut().filter(|op| op.spec.kind == api::OperationType::Cancel) {
                cancel.status.get_or_insert_with(Default::default).state = Some(api::TransferState::Completed);
            }
        }
        assert_eq!(status(&store).phase, Some(api::MigrationPhase::Failed), "{:?}", status(&store));
        let back = store.get("pv-data").unwrap();
        assert_eq!(back.spec.described(), was, "the record describes the volume as its data is");
        assert_eq!((back.changing(), back.data_pool(), back.moves()), (None, "default", 0));
    }
}
