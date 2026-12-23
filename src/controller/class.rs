//! Migrations that name a StorageClass: the volumes stay on their nodes and become volumes of
//! that StorageClass.
//!
//! A volume becomes what a new volume of the StorageClass would be: its description is made with
//! what `CreateVolume` makes one with. When the new description keeps the data where it is - the
//! same pool, and in a pool that makes filesystems the same filesystem - the change is one write
//! of the record, and no pod is stopped.

use std::collections::HashMap;

use k8s_openapi::api::core::v1::Pod;
use tonic::Status;

use super::migration::{alive, held_by, holder, listed};
use super::{ControllerService, request};
use crate::csi::volume_capability;
use crate::csi::volume_capability::access_mode;
use crate::{api, csi, events, store};

/// The parameter of a StorageClass the provisioner reads for the filesystem of its volumes.
const PARAM_FSTYPE: &str = "csi.storage.k8s.io/fstype";

/// What a claim of `class` would ask of the volume, for a volume with the access mode and the
/// volume mode of `volume`: a claim changes neither.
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

/// The description `volume` has as a volume of StorageClass `name`, whose pool on the node of
/// the volume is `pool`: what `CreateVolume` would record for a claim of that StorageClass with
/// the size, the access mode and the volume mode of the volume. The claim on record is kept.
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

/// Whether a volume described by `old` has its data elsewhere, or in another form, than one
/// described by `new`: in another pool, or with another filesystem of its own.
pub(super) fn moves_data(old: &api::LocalPathVolumeSpec, new: &api::LocalPathVolumeSpec) -> bool {
    old.pool != new.pool || old.fs_type != new.fs_type
}

/// Whether the agent of the node of `volume` keeps it as the record says now.
fn kept_as_recorded(volume: &api::LocalPathVolume) -> bool {
    volume.phase() == Some(api::Phase::Ready)
        && volume
            .condition(api::READY)
            .is_some_and(|ready| ready.status == "True" && ready.observed_generation == volume.metadata.generation)
}

impl<S: store::Store + store::Migrations> ControllerService<S> {
    /// One step of a migration that names StorageClass `class`.
    pub(super) async fn change_class(
        &self,
        migration: &api::LocalVolumeMigration,
        class: &str,
        now: u64,
    ) -> Result<(), Status> {
        match migration.status.as_ref().and_then(|status| status.phase) {
            None => self.admit_class(migration, class, now).await,
            Some(api::MigrationPhase::Finishing) => self.finish_class(migration, class, now).await,
            Some(_) => Ok(()),
        }
    }

    /// The description `volume` gets as a volume of StorageClass `name`, or why it cannot be
    /// one now. Everything is read anew: the StorageClass, the pool, the agent.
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
        // What is known not to fit. A pool that counts no files says nothing, and limits none.
        let files = volume.status.as_ref().and_then(|status| status.used_inodes);
        let limit = spec.inode_limit();
        if let Some(files) = files.filter(|files| limit != 0 && *files > limit) {
            return Ok(Err(format!(
                "it has {files} files and directories, and StorageClass {name} lets a volume of its size have {limit}"
            )));
        }
        Ok(Ok(spec))
    }

    /// Why `volume` cannot be given another description now; `None` when it can.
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
        for (claim, volume) in found {
            // Before anything else: what the volume is now says little while another changes it.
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
                let why = format!(
                    "the volume of claim {claim} would have its data copied, from pool {} to pool {} of StorageClass {class}, and this version changes a StorageClass only where the data stays as it is",
                    volume.spec.pool, spec.pool
                );
                return refused(why).await;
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
        let note = format!(
            "the volumes of claims {} become volumes of StorageClass {class}: their data stays as it is, and no pod is stopped",
            listed(&claims)
        );
        let notice = events::Notice::normal("MigrationStarted", note);
        self.enter(migration, api::MigrationPhase::Finishing, notice, |status| {
            status.volumes = admitted;
            status.started_at = started;
            status.downtime_seconds = Some(0);
        })
        .await
        .map(|_| ())
    }

    /// Gives every volume that has not got it yet its new description, and ends the migration
    /// once the agents keep the volumes by it.
    async fn finish_class(&self, migration: &api::LocalVolumeMigration, class: &str, now: u64) -> Result<(), Status> {
        let status = migration.status.clone().unwrap_or_default();
        let mut waiting: Vec<&str> = Vec::new();
        for entry in &status.volumes {
            let volume = self.store.volume(&entry.volume).await?;
            let volume = volume.filter(|v| v.metadata.uid.as_deref().unwrap_or_default() == entry.volume_uid);
            // A volume deleted meanwhile has nothing to become.
            let Some(volume) = volume.filter(|v| v.metadata.deletion_timestamp.is_none()) else { continue };
            if volume.spec.storage_class.as_deref() == Some(class) {
                if !kept_as_recorded(&volume) {
                    waiting.push(&entry.claim);
                }
                continue;
            }
            waiting.push(&entry.claim);
            // The checks are made of the record that is written: of this one, read just now.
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

    /// The agent of the node of the volume says that it keeps the volume as the record says now.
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

    /// A ready volume `pv-<claim>` on node a with `spec` over the defaults of a volume of
    /// StorageClass `local`, bound to claim `claim` of namespace default.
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

    /// Node a with an agent of this version, directory pools `default` and `fast` and thin pool
    /// `thin`; the StorageClasses of the tests; a ready volume `pv-data` of StorageClass `local`
    /// that pod app-0 uses.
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

    /// Whether the agent of node a says that it keeps a volume whose StorageClass has changed.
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

    /// The migration of claim `data` to `class`, taken one step: what it says when it is refused.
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

        // Every parameter of a StorageClass of directories.
        let parameters = [
            ("pool", "p"),
            ("mobility", "Floating"),
            ("dirMode", "0750"),
            ("inodesPerGiB", "1000"),
            ("deleteGracePeriod", "24h"),
            // What the provisioner reads, and a pool of directories has no use for.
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

        // A StorageClass of a pool that makes a filesystem for every volume.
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
        // The filesystem of the driver when the StorageClass names none.
        let spec = description("other", &class(&[("pool", "p")], &[]), &volume, Some(&thin)).unwrap();
        assert_eq!(spec.fs_type.as_deref(), Some("ext4"));

        // A block volume stays one, and has no filesystem of the driver.
        let mut device = volume.clone();
        device.spec.volume_mode = api::VolumeMode::Block;
        let spec = description("other", &class(&parameters, &["noatime"]), &device, Some(&thin)).unwrap();
        assert_eq!((spec.volume_mode, spec.fs_type, spec.mount_options.len()), (api::VolumeMode::Block, None, 0));

        // What CreateVolume refuses is refused here, in its words.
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
        // The agent has not said yet that it keeps the volume by the new record.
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
        // The volume grows meanwhile.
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
        // Back where it was, it is changed.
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

        // Admitted and not written yet: the volume is of the first migration already. The names
        // put the others before it in a pass.
        let (service, store) = cluster().await;
        store.add_pool("b", "default", 100 * GIB);
        // A pod a migration to a node would move: one with a controller.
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
        // The first one ends, and the volume was written once.
        assert_eq!(status(&store).phase, Some(api::MigrationPhase::Succeeded));
        let volume = store.get("pv-data").unwrap();
        assert_eq!(volume.spec.storage_class.as_deref(), Some("local-floating"));
        assert_eq!(volume.metadata.generation, Some(2));

        // A migration to a node has the volume: one that names a StorageClass does not take it.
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
        // A StorageClass whose name cannot be the value of a label.
        let (service, store) = cluster().await;
        store.classes.lock().unwrap().insert("not a label".into(), class(&[("pool", "default")], &[]));
        let message = refusal(&service, &store, "not a label").await;
        assert!(message.contains("cannot be the value of a label"), "{message}");

        // A StorageClass there is none of.
        let (service, store) = cluster().await;
        let message = refusal(&service, &store, "none").await;
        assert!(message.contains("StorageClass none does not exist"), "{message}");

        // One of another provisioner.
        let (service, store) = cluster().await;
        let foreign =
            store::StorageClass { provisioner: "ebs.csi.aws.com".into(), ..class(&[("pool", "default")], &[]) };
        store.classes.lock().unwrap().insert("gp3".into(), foreign);
        let message = refusal(&service, &store, "gp3").await;
        assert!(message.contains("provisioner ebs.csi.aws.com"), "{message}");

        // One CreateVolume would refuse for a volume like this.
        let (service, store) = cluster().await;
        store.classes.lock().unwrap().insert("odd".into(), class(&[("pool", "default"), ("dirMode", "rwx")], &[]));
        let message = refusal(&service, &store, "odd").await;
        assert!(message.contains("claim data") && message.contains("dirMode"), "{message}");

        // A pool the node has not, and one that is not ready.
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

        // More files than the StorageClass lets a volume of this size have.
        let (service, store) = cluster().await;
        store.classes.lock().unwrap().insert("few".into(), class(&[("pool", "default"), ("inodesPerGiB", "100")], &[]));
        store.change("pv-data", |volume| volume.status.as_mut().unwrap().used_inodes = Some(1001));
        let message = refusal(&service, &store, "few").await;
        assert!(message.contains("1001 files") && message.contains("1000"), "{message}");

        // An agent that does not say it keeps such a volume, and one that is silent.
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

        // A node and a StorageClass in one migration.
        let (service, store) = cluster().await;
        let mut both = migration(&["data"], "local-floating");
        both.spec.target_node = "b".into();
        store.add_migration(both);
        service.migrate_once(NOW).await;
        let refused = status(&store);
        assert_eq!(refused.phase, Some(api::MigrationPhase::Failed));
        assert!(refused.message.unwrap_or_default().contains("one of the two"));

        // Neither.
        let (service, store) = cluster().await;
        let mut neither = migration(&["data"], "local-floating");
        neither.spec.target_storage_class = None;
        store.add_migration(neither);
        service.migrate_once(NOW).await;
        let refused = status(&store);
        assert_eq!(refused.phase, Some(api::MigrationPhase::Failed));
        assert!(refused.message.unwrap_or_default().contains("neither targetNode nor targetStorageClass"));
    }

    #[tokio::test]
    async fn change_that_takes_a_copy_is_refused_before_anything_is_done() {
        for (target, pools) in [("fast", "from pool default to pool fast"), ("thin", "from pool default to pool thin")]
        {
            let (service, store) = cluster().await;
            let before = store.get("pv-data").unwrap();
            let message = refusal(&service, &store, target).await;
            assert!(message.contains(pools), "{message}");
            assert_eq!(store.get("pv-data").unwrap(), before);
        }
        // Another filesystem in the same pool is a copy too.
        let (service, store) = cluster().await;
        let thin = serde_json::json!({"pool": "thin", "fsType": "ext4", "storageClass": "thin"});
        add_volume(&store, "db", thin).await;
        store.add_migration(migration(&["db"], "thin-xfs"));
        service.migrate_once(NOW).await;
        assert_eq!(status(&store).phase, Some(api::MigrationPhase::Failed));
        assert_eq!(store.get("pv-db").unwrap().spec.fs_type.as_deref(), Some("ext4"));
    }
}
