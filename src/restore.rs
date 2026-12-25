//! Handles the volumes that an agent recreated from their directories. Such a volume waits until an
//! administrator approves it, see [`step`]. After the approval the controller records the node of
//! the directory as the node that holds the data, in `status.node`. If the volume has lost its
//! PersistentVolume, the controller creates it again.
//!
//! That PersistentVolume has the reclaim policy `Retain`: its data is kept when its claim is
//! deleted. It is reserved for the claim that the volume was created for: only a claim with that
//! name and namespace can bind to it.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use k8s_openapi::api::core::v1::{CSIPersistentVolumeSource, ObjectReference, PersistentVolume, PersistentVolumeSpec};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use kube::api::{Api, ListParams, Patch, PatchParams, PostParams};
use serde_json::json;
use tokio::sync::watch;

use crate::{api, controller, events};

const INTERVAL: Duration = Duration::from_secs(10);

/// Builds the PersistentVolume of a volume that was restored from its directory. Returns `None`
/// when the volume has no name.
pub fn persistent_volume(volume: &api::LocalPathVolume) -> Option<PersistentVolume> {
    let name = volume.metadata.name.clone()?;
    let spec = &volume.spec;
    let access_mode = match spec.access_mode {
        api::AccessMode::ReadWriteOnce => "ReadWriteOnce",
        api::AccessMode::ReadWriteOncePod => "ReadWriteOncePod",
    };
    let mut persistent_volume = PersistentVolume::default();
    persistent_volume.metadata.name = Some(name.clone());
    persistent_volume.spec = Some(PersistentVolumeSpec {
        capacity: Some(BTreeMap::from([("storage".to_string(), Quantity(spec.size_bytes.to_string()))])),
        access_modes: Some(vec![access_mode.to_string()]),
        // Always `Retain`, whatever the StorageClass says. The data has survived the loss of its
        // objects and must not be removed because a claim was deleted.
        persistent_volume_reclaim_policy: Some("Retain".into()),
        storage_class_name: spec.storage_class.clone(),
        volume_mode: Some(if spec.volume_mode == api::VolumeMode::Block { "Block" } else { "Filesystem" }.into()),
        mount_options: Some(spec.mount_options.clone()).filter(|options| !options.is_empty()),
        claim_ref: spec.claim.as_ref().map(|claim| ObjectReference {
            api_version: Some("v1".into()),
            kind: Some("PersistentVolumeClaim".into()),
            namespace: Some(claim.namespace.clone()),
            name: Some(claim.name.clone()),
            ..Default::default()
        }),
        csi: Some(CSIPersistentVolumeSource {
            driver: crate::driver_name().into(),
            volume_handle: name.clone(),
            volume_attributes: Some(BTreeMap::from([(controller::CONTEXT_POOL.to_string(), spec.pool.clone())])),
            fs_type: spec.fs_type.clone(),
            ..Default::default()
        }),
        // The same node affinity as a newly created volume has: it requires the node label of the
        // volume. That label is on the node that has the data, wherever the directory was found.
        node_affinity: Some(controller::node_affinity(&name)),
        ..Default::default()
    });
    Some(persistent_volume)
}

/// Returns the patch that records where the data of the restored `volume` is: `status.node` is set
/// to `spec.node`, the node whose agent found the directory. Returns `None` when `status.node` is
/// already set.
///
/// An agent is not allowed to write `status.node`, so a restored volume arrives without it. Without
/// `status.node` the driver takes `spec.node` for the node of the data. If it stayed so, the first
/// node that the volume is moved to for a pod would be taken for the node that holds its data.
pub fn data_node_patch(volume: &api::LocalPathVolume) -> Option<serde_json::Value> {
    let on_record = volume.status.as_ref().is_some_and(|status| status.node.is_some());
    (!on_record).then(|| json!({"status": {"node": volume.spec.node}}))
}

/// What the controller does with a volume that an agent restored from a directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    /// Nobody has approved the volume. It stays as it is, and no pod gets it.
    Wait,
    /// The volume is approved and has no PersistentVolume. The controller creates one, and the
    /// volume becomes an ordinary volume.
    Restore,
    /// The volume is approved and its PersistentVolume still exists. The volume becomes an ordinary
    /// volume again.
    Admit,
}

/// Returns whether an administrator has approved the volume: it has the [`crate::restore_approval`]
/// annotation with the value `true`.
pub fn approved(volume: &api::LocalPathVolume) -> bool {
    let annotations = volume.metadata.annotations.as_ref();
    annotations.and_then(|all| all.get(crate::restore_approval())).is_some_and(|value| value == "true")
}

/// Decides what to do with `volume`, which an agent restored from a directory.
///
/// Only the agent of the node says that the directory is the volume with that name, and which claim
/// the volume belonged to. A compromised agent can say anything. It can create a directory of its
/// own with the name of a volume whose object was lost, or name any claim of the cluster as the
/// owner of the data. Nothing in the cluster can check this. So nothing in the cluster decides: not
/// the claim that still names the volume, and not the PersistentVolume that still exists. An
/// administrator decides, and an agent is not allowed to write the annotation. Until then the
/// volume is counted and measured and can be deleted, but no pod gets it.
pub fn step(volume: &api::LocalPathVolume, has_persistent_volume: bool) -> Step {
    match (approved(volume), has_persistent_volume) {
        (false, _) => Step::Wait,
        (true, false) => Step::Restore,
        (true, true) => Step::Admit,
    }
}

/// Runs until the process stops, and works only in the leading replica. If two replicas run it for
/// a moment, nothing breaks: creating a PersistentVolume that already exists, or removing a label
/// that is already removed, changes nothing.
pub async fn run(client: kube::Client, events: Arc<events::Events>, mut leading: watch::Receiver<bool>) {
    let volumes: Api<api::LocalPathVolume> = Api::all(client.clone());
    let restored = ListParams::default().labels(crate::restore_label());
    loop {
        if leading.wait_for(|leads| *leads).await.is_err() {
            return;
        }
        match volumes.list(&restored).await {
            Ok(list) => {
                // Only volumes in the phase `Orphaned`: the agent sets this phase when the
                // directory is in place with its limits. Nothing is done with the volume before
                // that.
                for volume in list.items.iter().filter(|v| v.phase() == Some(api::Phase::Orphaned)) {
                    if let Err(e) = restore(&client, &events, volume).await {
                        let name = volume.metadata.name.as_deref().unwrap_or_default();
                        tracing::warn!(volume = name, error = %e, "cannot bring back the PersistentVolume");
                    }
                }
            }
            Err(e) => tracing::warn!(error = %e, "cannot list LocalPathVolumes"),
        }
        tokio::time::sleep(INTERVAL).await;
    }
}

async fn restore(
    client: &kube::Client,
    events: &events::Events,
    volume: &api::LocalPathVolume,
) -> Result<(), kube::Error> {
    let volumes: Api<api::LocalPathVolume> = Api::all(client.clone());
    let persistent_volumes: Api<PersistentVolume> = Api::all(client.clone());
    let Some(name) = volume.metadata.name.clone() else { return Ok(()) };
    let existing = persistent_volumes.get_opt(&name).await?;
    match step(volume, existing.is_some()) {
        // Nobody has approved the volume yet. It waits as it is, and its status says what it waits
        // for.
        Step::Wait => return Ok(()),
        Step::Admit => {
            tracing::info!(volume = %name, node = %volume.data_node(), "approved: its PersistentVolume is still there");
        }
        Step::Restore => {
            let Some(persistent_volume) = persistent_volume(volume) else { return Ok(()) };
            match persistent_volumes.create(&PostParams::default(), &persistent_volume).await {
                Ok(_) => {
                    tracing::info!(volume = %name, node = %volume.data_node(), "approved: PersistentVolume brought back");
                    let reserved = match &volume.spec.claim {
                        Some(claim) => format!("reserved for a claim {}/{}", claim.namespace, claim.name),
                        None => "reserved for no claim".to_string(),
                    };
                    let note = format!(
                        "PersistentVolume {name} is brought back with reclaimPolicy Retain, {reserved}, as approved on the LocalPathVolume"
                    );
                    events.volume(volume, &events::Notice::normal("PersistentVolumeRestored", &note)).await;
                }
                Err(kube::Error::Api(status)) if status.is_already_exists() => {}
                Err(e) => return Err(e),
            }
        }
    }
    // Record the node of the data before the restore label is removed. No pod gets the volume while
    // it has the label, and after the label is removed this loop does not look at the volume again.
    if let Some(patch) = data_node_patch(volume) {
        volumes.patch_status(&name, &PatchParams::default(), &Patch::Merge(&patch)).await?;
    }
    let patch = json!({"metadata": {"labels": {crate::restore_label(): null}}});
    volumes.patch(&name, &PatchParams::default(), &Patch::Merge(&patch)).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn volume(mobility: api::Mobility, access_mode: api::AccessMode) -> api::LocalPathVolume {
        let spec = api::LocalPathVolumeSpec {
            pool: "default".into(),
            size_bytes: 50 << 30,
            mobility,
            node: "a".into(),
            inodes_per_gib: 0,
            dir_mode: "0770".into(),
            delete_grace_seconds: 0,
            access_mode,
            storage_class: Some("local".into()),
            claim: Some(api::Claim { namespace: "infra".into(), name: "storage-postgres-0".into() }),
            fs_type: None,
            volume_mode: Default::default(),
            mount_options: Vec::new(),
        };
        let mut volume = api::LocalPathVolume::new("pvc-1", spec);
        volume.status = Some(api::LocalPathVolumeStatus { phase: Some(api::Phase::Ready), ..Default::default() });
        volume
    }

    #[test]
    fn restored_volume_keeps_its_data_and_waits_for_its_former_claim() {
        let persistent_volume =
            persistent_volume(&volume(api::Mobility::Pinned, api::AccessMode::ReadWriteOnce)).unwrap();
        assert_eq!(persistent_volume.metadata.name.as_deref(), Some("pvc-1"));
        let spec = persistent_volume.spec.unwrap();
        assert_eq!(spec.persistent_volume_reclaim_policy.as_deref(), Some("Retain"));
        assert_eq!(spec.storage_class_name.as_deref(), Some("local"));
        assert_eq!(spec.capacity.unwrap()["storage"], Quantity("53687091200".into()));
        assert_eq!(spec.access_modes.unwrap(), ["ReadWriteOnce"]);
        let claim = spec.claim_ref.unwrap();
        assert_eq!((claim.namespace.as_deref(), claim.name.as_deref()), (Some("infra"), Some("storage-postgres-0")));
        // No uid: the claim that will bind is a new object with the old name.
        assert_eq!(claim.uid, None);
        let csi = spec.csi.unwrap();
        assert_eq!((csi.driver.as_str(), csi.volume_handle.as_str()), (crate::driver_name(), "pvc-1"));
        assert_eq!(csi.volume_attributes.unwrap()[controller::CONTEXT_POOL], "default");
    }

    #[test]
    fn restored_volume_of_a_thin_pool_is_mounted_the_way_it_was() {
        // The kubelet passes the filesystem and the mount options of the PersistentVolume to the
        // node.
        let mut thin = volume(api::Mobility::Pinned, api::AccessMode::ReadWriteOnce);
        thin.spec.fs_type = Some("xfs".into());
        thin.spec.mount_options = vec!["noatime".into(), "inode64".into()];
        let spec = persistent_volume(&thin).unwrap().spec.unwrap();
        assert_eq!(spec.volume_mode.as_deref(), Some("Filesystem"));
        assert_eq!(spec.mount_options.unwrap(), ["noatime", "inode64"]);
        assert_eq!(spec.csi.unwrap().fs_type.as_deref(), Some("xfs"));

        // A volume of a directory pool has neither.
        let directory = volume(api::Mobility::Pinned, api::AccessMode::ReadWriteOnce);
        let spec = persistent_volume(&directory).unwrap().spec.unwrap();
        assert_eq!(spec.mount_options, None);
        assert_eq!(spec.csi.unwrap().fs_type, None);
    }

    #[test]
    fn restored_block_volume_is_given_as_a_device_again() {
        let mut block = volume(api::Mobility::Pinned, api::AccessMode::ReadWriteOnce);
        block.spec.volume_mode = api::VolumeMode::Block;
        let spec = persistent_volume(&block).unwrap().spec.unwrap();
        assert_eq!(spec.volume_mode.as_deref(), Some("Block"));
        assert_eq!(spec.mount_options, None);
        assert_eq!(spec.csi.unwrap().fs_type, None);
    }

    fn affinity(persistent_volume: PersistentVolume) -> (String, Vec<String>) {
        let terms = persistent_volume.spec.unwrap().node_affinity.unwrap().required.unwrap().node_selector_terms;
        let requirement = terms[0].match_expressions.clone().unwrap().remove(0);
        (requirement.key, requirement.values.unwrap())
    }

    #[test]
    fn restored_volume_is_reachable_from_the_nodes_with_its_label() {
        let label = (crate::placement_label("pvc-1"), vec!["true".to_string()]);
        let pinned = persistent_volume(&volume(api::Mobility::Pinned, api::AccessMode::ReadWriteOnce)).unwrap();
        assert_eq!(affinity(pinned), label);
        let floating = persistent_volume(&volume(api::Mobility::Floating, api::AccessMode::ReadWriteOnce)).unwrap();
        assert_eq!(affinity(floating), label);
    }

    #[test]
    fn restored_volume_keeps_the_access_mode_of_its_claim() {
        let single_pod = persistent_volume(&volume(api::Mobility::Pinned, api::AccessMode::ReadWriteOncePod)).unwrap();
        assert_eq!(single_pod.spec.unwrap().access_modes.unwrap(), ["ReadWriteOncePod"]);
    }

    /// Returns `volume` with the approval annotation set to `value`.
    fn approved(mut volume: api::LocalPathVolume, value: &str) -> api::LocalPathVolume {
        volume.metadata.annotations = Some([(crate::restore_approval().to_string(), value.to_string())].into());
        volume
    }

    fn reserved_for(persistent_volume: PersistentVolume) -> Option<(String, String, Option<String>)> {
        let claim = persistent_volume.spec.unwrap().claim_ref?;
        Some((claim.namespace.unwrap(), claim.name.unwrap(), claim.uid))
    }

    #[test]
    fn what_a_directory_says_of_its_claim_is_not_enough_for_a_persistent_volume() {
        // The directory, and so the agent of its node, names the claim. Anybody who controls the
        // node could name any claim of the cluster there.
        let volume = volume(api::Mobility::Pinned, api::AccessMode::ReadWriteOnce);
        assert_eq!(step(&volume, false), Step::Wait);
    }

    #[test]
    fn persistent_volume_that_is_still_there_does_not_speak_for_the_volume() {
        // Only the LocalPathVolume was lost. Still only an agent says which directory is the volume
        // with that name, and the pods of its claim would get whatever is in that directory.
        let volume = volume(api::Mobility::Pinned, api::AccessMode::ReadWriteOnce);
        assert_eq!(step(&volume, true), Step::Wait);
        // Once it is approved, it needs nothing else.
        assert_eq!(step(&approved(volume, "true"), true), Step::Admit);
    }

    #[test]
    fn administrator_approves_a_volume_for_the_claim_its_directory_names() {
        let volume = approved(volume(api::Mobility::Pinned, api::AccessMode::ReadWriteOnce), "true");
        assert_eq!(step(&volume, false), Step::Restore);
        // Reserved by name, for a claim that does not exist yet.
        let persistent_volume = persistent_volume(&volume).unwrap();
        assert_eq!(reserved_for(persistent_volume), Some(("infra".into(), "storage-postgres-0".into(), None)));
        // Only the value `true` is an approval.
        for value in ["", "false", "yes", "True"] {
            let volume = approved(self::volume(api::Mobility::Pinned, api::AccessMode::ReadWriteOnce), value);
            for has_persistent_volume in [false, true] {
                assert_eq!(step(&volume, has_persistent_volume), Step::Wait, "{value:?} was taken for an approval");
            }
        }
    }

    #[test]
    fn approved_volume_has_the_node_of_its_directory_put_on_record() {
        // The volume as the agent of node `a` creates it: the agent is not allowed to write
        // `status.node`.
        let mut brought_back = volume(api::Mobility::Floating, api::AccessMode::ReadWriteOnce);
        brought_back.status =
            Some(api::LocalPathVolumeStatus { phase: Some(api::Phase::Orphaned), ..Default::default() });
        assert_eq!(data_node_patch(&brought_back), Some(json!({"status": {"node": "a"}})));
        // A volume without a status is handled the same way.
        brought_back.status = None;
        assert_eq!(data_node_patch(&brought_back), Some(json!({"status": {"node": "a"}})));
    }

    #[test]
    fn node_on_record_is_left_as_it_is() {
        let mut moved = volume(api::Mobility::Floating, api::AccessMode::ReadWriteOnce);
        moved.status.as_mut().unwrap().node = Some("b".into());
        assert_eq!(data_node_patch(&moved), None);
    }

    #[test]
    fn volume_without_a_claim_on_record_comes_back_only_when_approved() {
        let mut nameless = volume(api::Mobility::Pinned, api::AccessMode::ReadWriteOnce);
        nameless.spec.claim = None;
        assert_eq!(step(&nameless, false), Step::Wait);
        let nameless = approved(nameless, "true");
        assert_eq!(step(&nameless, false), Step::Restore);
        assert_eq!(reserved_for(persistent_volume(&nameless).unwrap()), None);
    }
}
