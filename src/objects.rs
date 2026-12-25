//! Keeps the Kubernetes objects of a volume, its claim and its PersistentVolume, consistent with
//! its `LocalPathVolume`.
//!
//! A claim cannot change its `storageClassName`, and a PersistentVolume cannot change its
//! `volumeAttributes`. So after a change of StorageClass both objects still name the old
//! StorageClass. The controller puts labels on both objects that say which StorageClass and pool
//! the volume has now, see [`labels`].
//!
//! Some clusters need objects that name the new StorageClass. For them the controller creates the
//! PersistentVolume of a volume that has none, when it is asked to, see [`recreate`]: the claim and
//! the PersistentVolume are deleted, and then created again around the same data.
//!
//! The driver makes every decision from the `LocalPathVolume`, never from these labels.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use k8s_openapi::api::core::v1::{PersistentVolume, PersistentVolumeClaim};
use kube::api::{Api, Patch, PatchParams, PostParams};
use kube::runtime::reflector::{self, ObjectRef, reflector};
use kube::runtime::{WatchStreamExt, watcher};
use serde_json::json;
use tokio::sync::{Notify, watch};

use crate::{api, controller, events, restore, store};

/// How long the loop waits after a pass before it starts the next one. Many changes that arrive
/// together are handled in one pass.
const PAUSE: Duration = Duration::from_secs(1);
/// How long the loop waits before it repeats a pass that could not do everything.
const RETRY: Duration = Duration::from_secs(10);

/// Returns the labels that an object must have for `volume`. `named` is the StorageClass that the
/// object names.
///
/// - `Some(Some((class, pool)))`: the volume has another StorageClass than the object names. The
///   object must have the labels with the StorageClass and the pool of the volume.
/// - `Some(None)`: the two agree, or `spec.storageClass` of the volume is not set. The object must
///   have no labels.
/// - `None`: the volume is being moved to another node or is changing its StorageClass. Its labels
///   stay as they are until that is finished.
pub fn labels(volume: &api::LocalPathVolume, named: Option<&str>) -> Option<Option<(String, String)>> {
    if volume.destination().is_some() {
        return None;
    }
    let class = volume.spec.storage_class.as_deref().filter(|class| Some(*class) != named);
    Some(class.map(|class| (class.to_string(), volume.spec.pool.clone())))
}

/// Returns the merge patch that changes the labels `current` of an object to `wanted`: the
/// StorageClass and the pool, or neither of them. Returns `None` when the labels are already as
/// wanted. The patch touches no other label.
pub fn label_patch(
    current: Option<&BTreeMap<String, String>>,
    wanted: Option<&(String, String)>,
) -> Option<serde_json::Value> {
    let now = |key: &str| current.and_then(|labels| labels.get(key));
    let (class, pool) = (wanted.map(|wanted| &wanted.0), wanted.map(|wanted| &wanted.1));
    if now(crate::class_label()) == class && now(crate::pool_label()) == pool {
        return None;
    }
    Some(json!({"metadata": {"labels": {crate::class_label(): class, crate::pool_label(): pool}}}))
}

/// Returns whether the PersistentVolume of the volume is requested: the volume has the
/// [`crate::recreate_request`] annotation with the value `true`.
pub fn asked(volume: &api::LocalPathVolume) -> bool {
    let annotations = volume.metadata.annotations.as_ref();
    annotations.and_then(|all| all.get(crate::recreate_request())).is_some_and(|value| value == "true")
}

/// What the controller does with a volume whose PersistentVolume is requested.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Recreate {
    /// Create the PersistentVolume and remove the request.
    Make,
    /// The volume has a PersistentVolume. Create nothing and remove the request.
    Has,
    /// Do nothing now. The string says why. The request stays.
    Wait(String),
}

/// Decides what to do with `volume`, whose PersistentVolume is requested. `migrated` says whether a
/// migration that has not ended owns the volume.
pub fn recreate(volume: &api::LocalPathVolume, has_persistent_volume: bool, migrated: bool) -> Recreate {
    if has_persistent_volume {
        return Recreate::Has;
    }
    let wait = |why: &str| Recreate::Wait(why.to_string());
    if volume.metadata.deletion_timestamp.is_some() {
        return wait("the volume is being deleted");
    }
    if volume.brought_back() {
        return wait("the volume was brought back from its directory and waits for the approval of an administrator");
    }
    if volume.phase() != Some(api::Phase::Ready) {
        return wait("the volume is not ready");
    }
    if migrated || volume.destination().is_some() {
        return wait("the volume is being migrated");
    }
    if volume.spec.claim.is_none() {
        // A PersistentVolume that is reserved for no claim could be bound by any claim that fits.
        return wait("the volume has no claim on record: its PersistentVolume would be anybody's, make it by hand");
    }
    Recreate::Make
}

/// The claims that have the StorageClass label, kept up to date by a watch. There are few of them,
/// and the watch reports a claim that loses the label as deleted.
type Labelled = reflector::Store<PersistentVolumeClaim>;

/// The PersistentVolumes whose claim the controller has already fetched, because the claim was not
/// among the labelled ones, and found nothing to do: there is no bound claim, or the claim needs no
/// labels. The key is the name of the PersistentVolume. The value is its resource version and the
/// labels that were wanted for it. While both are the same, the controller does not fetch the claim
/// again: a claim cannot change the StorageClass that it names.
type Settled = HashMap<String, (Option<String>, (String, String))>;

/// Runs until the process stops, and works only in the leading replica. If two replicas run it for
/// a moment, nothing breaks: setting a label that is already set, or creating a PersistentVolume
/// that already exists, changes nothing.
///
/// A pass sends no request to the API server to find out what to do. It reads the volumes, the
/// PersistentVolumes and the migrations from the caches of the controller, and the labelled claims
/// from a watch of its own. A change in any of them starts a pass.
pub async fn run(
    client: kube::Client,
    watched: store::Watched,
    events: Arc<events::Events>,
    mut leading: watch::Receiver<bool>,
) {
    let labelled = follow_labelled(client.clone(), watched.changed.clone());
    let _ = labelled.wait_until_ready().await;
    // The reason that was last reported for each request that waits, by the uid of its volume. A
    // reason is reported once.
    let mut waiting: HashMap<String, String> = HashMap::new();
    let mut settled = Settled::new();
    loop {
        if leading.wait_for(|leads| *leads).await.is_err() {
            return;
        }
        if pass(&client, &watched, &labelled, &events, &mut waiting, &mut settled).await {
            // The pass did everything. The watches notify `changed` about every change that can
            // create new work, so wait for that.
            watched.changed.notified().await;
            tokio::time::sleep(PAUSE).await;
        } else {
            tokio::time::sleep(RETRY).await;
        }
    }
}

/// Watches the claims of the cluster that have the StorageClass label, and returns the cache of
/// them. Notifies `changed` when such a claim appears, changes or disappears.
fn follow_labelled(client: kube::Client, changed: Arc<Notify>) -> Labelled {
    let (labelled, feed) = reflector::store();
    let claims = Api::<PersistentVolumeClaim>::all(client);
    let config = watcher::Config::default().labels(crate::class_label());
    tokio::spawn(async move {
        let events = watcher(claims, config).default_backoff().modify(|claim| claim.metadata.managed_fields = None);
        let mut events = std::pin::pin!(reflector(feed, events));
        while let Some(event) = events.next().await {
            match event {
                Ok(_) => changed.notify_one(),
                Err(e) => tracing::warn!(error = %e, "watch of the labelled PersistentVolumeClaims failed, retrying"),
            }
        }
    });
    labelled
}

/// Makes one pass over every volume. Returns `true` when everything was done. After `false` the
/// caller repeats the pass later, without waiting for a change.
async fn pass(
    client: &kube::Client,
    watched: &store::Watched,
    labelled: &Labelled,
    events: &events::Events,
    waiting: &mut HashMap<String, String>,
    settled: &mut Settled,
) -> bool {
    let volumes = watched.volumes.state();
    let migrations: Vec<api::LocalVolumeMigration> =
        watched.migrations.state().iter().map(|migration| (**migration).clone()).collect();
    waiting.retain(|uid, _| volumes.iter().any(|v| v.metadata.uid.as_deref() == Some(uid) && asked(v)));
    settled.retain(|name, _| watched.persistent_volumes.get(&ObjectRef::new(name)).is_some());
    let mut done = true;
    for volume in &volumes {
        let Some(name) = volume.metadata.name.as_deref() else { continue };
        let persistent_volume = watched.persistent_volumes.get(&ObjectRef::new(name));
        if let Some(persistent_volume) = &persistent_volume
            && let Err(e) = mark(client, labelled, events, volume, persistent_volume, settled).await
        {
            tracing::warn!(volume = name, error = %e, "cannot label the claim and the PersistentVolume");
            done = false;
        }
        if asked(volume) {
            let uid = volume.metadata.uid.as_deref().unwrap_or_default();
            let migrated = controller::holder(&migrations, "", uid).is_some();
            if let Err(e) = answer(client, events, volume, persistent_volume.is_some(), migrated, waiting).await {
                tracing::warn!(volume = name, error = %e, "cannot make the PersistentVolume that is asked for");
                done = false;
            }
        }
    }
    done
}

/// Sets or removes the labels of the PersistentVolume of `volume` and of the claim that is bound to
/// it, so that they match the volume.
async fn mark(
    client: &kube::Client,
    labelled: &Labelled,
    events: &events::Events,
    volume: &api::LocalPathVolume,
    persistent_volume: &PersistentVolume,
    settled: &mut Settled,
) -> Result<(), kube::Error> {
    let Some(name) = volume.metadata.name.as_deref() else { return Ok(()) };
    let spec = persistent_volume.spec.as_ref();
    let Some(wanted) = labels(volume, spec.and_then(|spec| spec.storage_class_name.as_deref())) else {
        return Ok(());
    };
    let patch = label_patch(persistent_volume.metadata.labels.as_ref(), wanted.as_ref());
    // Accept only the claim that is bound to this PersistentVolume, not another claim with the same
    // name.
    let bound =
        |claim: &PersistentVolumeClaim| claim.spec.as_ref().and_then(|spec| spec.volume_name.as_deref()) == Some(name);
    let reference = spec.and_then(|spec| spec.claim_ref.as_ref());
    let reference = reference.and_then(|claim| Some((claim.namespace.as_deref()?, claim.name.as_deref()?)));
    let seen = reference
        .and_then(|(namespace, claim)| labelled.get(&ObjectRef::new(claim).within(namespace)))
        .filter(|claim| bound(claim));
    // No object has the labels, and no object needs them.
    if wanted.is_none() && patch.is_none() && seen.is_none() {
        settled.remove(name);
        return Ok(());
    }
    let put = |patch: &serde_json::Value| {
        let persistent_volumes: Api<PersistentVolume> = Api::all(client.clone());
        let patch = Patch::Merge(patch.clone());
        async move { persistent_volumes.patch(name, &PatchParams::default(), &patch).await.map(|_| ()) }
    };
    // The PersistentVolume gets the labels before the claim and loses them after the claim.
    if let (Some(patch), Some(_)) = (&patch, &wanted) {
        put(patch).await?;
    }
    if let Some((namespace, claim_name)) = reference {
        let claims: Api<PersistentVolumeClaim> = Api::namespaced(client.clone(), namespace);
        let version = persistent_volume.metadata.resource_version.clone();
        let looked = wanted.clone().map(|wanted| (version, wanted));
        let claim = match seen {
            Some(claim) => Some(claim),
            // The claim was fetched before, and neither the PersistentVolume nor the wanted labels
            // have changed since.
            None if looked.is_some() && settled.get(name) == looked.as_ref() => None,
            None => claims.get_opt(claim_name).await?.filter(|claim| bound(claim)).map(Arc::new),
        };
        let named = claim.as_ref().and_then(|claim| claim.spec.as_ref()?.storage_class_name.as_deref());
        let of_claim = claim.as_ref().and_then(|_| labels(volume, named).flatten());
        match (&of_claim, looked) {
            (None, Some(looked)) => settled.insert(name.to_string(), looked),
            _ => settled.remove(name),
        };
        if let Some(claim) = &claim
            && let Some(patch) = label_patch(claim.metadata.labels.as_ref(), of_claim.as_ref())
        {
            claims.patch(claim_name, &PatchParams::default(), &Patch::Merge(&patch)).await?;
            if let Some((class, pool)) = &of_claim {
                tracing::info!(volume = name, class, pool, "the claim and the PersistentVolume are labelled");
                let note = format!(
                    "the volume is of StorageClass {class}, in pool {pool}; its claim and its PersistentVolume name StorageClass {}, which cannot be changed, and say the one the volume is of in the label {}",
                    named.unwrap_or("none"),
                    crate::class_label()
                );
                events.volume(volume, &events::Notice::normal("StorageClassLabelled", note)).await;
            }
        }
    }
    if let (Some(patch), None) = (&patch, &wanted) {
        put(patch).await?;
    }
    Ok(())
}

/// Handles the request for the PersistentVolume of `volume`: creates the PersistentVolume and
/// removes the request, or reports why the request waits.
async fn answer(
    client: &kube::Client,
    events: &events::Events,
    volume: &api::LocalPathVolume,
    has_persistent_volume: bool,
    migrated: bool,
    waiting: &mut HashMap<String, String>,
) -> Result<(), kube::Error> {
    let Some(name) = volume.metadata.name.as_deref() else { return Ok(()) };
    let uid = volume.metadata.uid.clone().unwrap_or_default();
    let made = match recreate(volume, has_persistent_volume, migrated) {
        Recreate::Wait(why) => {
            if waiting.get(&uid) != Some(&why) {
                let note = format!("PersistentVolume {name} is not made yet: {why}");
                events.volume(volume, &events::Notice::warning("PersistentVolumeNotRecreated", note)).await;
                waiting.insert(uid, why);
            }
            return Ok(());
        }
        Recreate::Has => false,
        Recreate::Make => {
            let Some(persistent_volume) = restore::persistent_volume(volume) else { return Ok(()) };
            let persistent_volumes: Api<PersistentVolume> = Api::all(client.clone());
            match persistent_volumes.create(&PostParams::default(), &persistent_volume).await {
                Ok(_) => true,
                // A PersistentVolume with this name exists after all: it was created in the
                // meantime, or it belongs to another driver.
                Err(kube::Error::Api(status)) if status.is_already_exists() => false,
                Err(e) => return Err(e),
            }
        }
    };
    let notice = if made {
        tracing::info!(volume = name, "PersistentVolume made again, as asked on the LocalPathVolume");
        let reserved = volume.spec.claim.as_ref().map(|c| format!("{}/{}", c.namespace, c.name)).unwrap_or_default();
        let note = format!(
            "PersistentVolume {name} is made again with StorageClass {} and reclaimPolicy Retain, reserved for a claim {reserved}, as asked on the LocalPathVolume",
            volume.spec.storage_class.as_deref().unwrap_or("none")
        );
        events::Notice::normal("PersistentVolumeRecreated", note)
    } else {
        events::Notice::normal("PersistentVolumeExists", format!("PersistentVolume {name} exists: nothing is made"))
    };
    let volumes: Api<api::LocalPathVolume> = Api::all(client.clone());
    let patch = json!({"metadata": {"annotations": {crate::recreate_request(): null}}});
    volumes.patch(name, &PatchParams::default(), &Patch::Merge(&patch)).await?;
    events.volume(volume, &notice).await;
    waiting.remove(&uid);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A ready volume with StorageClass `class` in the pool `default`. Its data is on node `a`, and
    /// its spec names a claim.
    fn volume(class: Option<&str>) -> api::LocalPathVolume {
        let spec = json!({
            "pool": "default", "sizeBytes": 1 << 30, "node": "a", "dirMode": "0770", "storageClass": class,
            "claim": {"namespace": "prod", "name": "data-db-0"},
        });
        let mut volume = api::LocalPathVolume::new("pv-1", serde_json::from_value(spec).unwrap());
        volume.status = Some(api::LocalPathVolumeStatus {
            phase: Some(api::Phase::Ready),
            node: Some("a".into()),
            ..Default::default()
        });
        volume
    }

    fn both(class: &str, pool: &str) -> Option<Option<(String, String)>> {
        Some(Some((class.to_string(), pool.to_string())))
    }

    #[test]
    fn volume_that_is_of_the_storage_class_its_objects_name_has_no_labels() {
        // A volume whose StorageClass never changed.
        assert_eq!(labels(&volume(Some("local")), Some("local")), Some(None));
        // A volume that was created when its claim was not known has no StorageClass in its spec.
        assert_eq!(labels(&volume(None), Some("local")), Some(None));
        assert_eq!(labels(&volume(None), None), Some(None));
    }

    #[test]
    fn volume_of_another_storage_class_than_its_objects_name_has_the_labels() {
        let mut changed = volume(Some("local-thin-pinned"));
        changed.spec.pool = "thin".into();
        assert_eq!(labels(&changed, Some("local-path-floating")), both("local-thin-pinned", "thin"));
        // An object that names no StorageClass does not name the StorageClass of the volume.
        assert_eq!(labels(&changed, None), both("local-thin-pinned", "thin"));
        // Objects that were created again for the volume name the StorageClass it has.
        assert_eq!(labels(&changed, Some("local-thin-pinned")), Some(None));
    }

    #[test]
    fn labels_of_a_volume_that_is_sent_somewhere_are_left_as_they_are() {
        let mut sent = volume(Some("other"));
        sent.spec.node = "b".into();
        assert_eq!(labels(&sent, Some("local")), None);
        assert_eq!(labels(&sent, Some("other")), None);
    }

    #[test]
    fn labels_are_put_kept_and_removed_and_no_other_label_is_touched() {
        let (class, pool) = (crate::class_label(), crate::pool_label());
        let wanted = ("fast".to_string(), "ssd".to_string());
        let labelled = |class_value: &str, pool_value: &str| -> BTreeMap<String, String> {
            [(class, class_value), (pool, pool_value), ("app", "db")]
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .into()
        };
        let put = json!({"metadata": {"labels": {class: "fast", pool: "ssd"}}});
        // Set on an object that has no labels, and on an object from which somebody removed one of
        // them.
        assert_eq!(label_patch(None, Some(&wanted)), Some(put.clone()));
        let one: BTreeMap<String, String> = [(class.to_string(), "fast".to_string())].into();
        assert_eq!(label_patch(Some(&one), Some(&wanted)), Some(put.clone()));
        // Changed to the StorageClass and the pool that the volume has now.
        assert_eq!(label_patch(Some(&labelled("slow", "hdd")), Some(&wanted)), Some(put));
        // Left as they are.
        assert_eq!(label_patch(Some(&labelled("fast", "ssd")), Some(&wanted)), None);
        // Removed when the object names the StorageClass of the volume: the two keys, and nothing
        // else.
        let removed = json!({"metadata": {"labels": {class: null, pool: null}}});
        assert_eq!(label_patch(Some(&labelled("fast", "ssd")), None), Some(removed));
        let others: BTreeMap<String, String> = [("app".to_string(), "db".to_string())].into();
        assert_eq!(label_patch(Some(&others), None), None);
        assert_eq!(label_patch(None, None), None);
    }

    fn asked_with(mut volume: api::LocalPathVolume, value: &str) -> api::LocalPathVolume {
        volume.metadata.annotations = Some([(crate::recreate_request().to_string(), value.to_string())].into());
        volume
    }

    #[test]
    fn only_true_asks_for_the_persistent_volume() {
        assert!(asked(&asked_with(volume(Some("local")), "true")));
        for value in ["", "false", "yes", "True"] {
            assert!(!asked(&asked_with(volume(Some("local")), value)), "{value:?} was taken for a request");
        }
        assert!(!asked(&volume(Some("local"))));
    }

    #[test]
    fn ready_volume_with_a_claim_on_record_and_no_persistent_volume_gets_one() {
        let volume = volume(Some("local-thin-pinned"));
        assert_eq!(recreate(&volume, false, false), Recreate::Make);
        // The same PersistentVolume that a restored volume gets: it has the StorageClass of the
        // volume and the reclaim policy `Retain`, and it is reserved by name for the claim in the
        // spec.
        let spec = restore::persistent_volume(&volume).unwrap().spec.unwrap();
        assert_eq!(spec.storage_class_name.as_deref(), Some("local-thin-pinned"));
        assert_eq!(spec.persistent_volume_reclaim_policy.as_deref(), Some("Retain"));
        let claim = spec.claim_ref.unwrap();
        assert_eq!(
            (claim.namespace.as_deref(), claim.name.as_deref(), claim.uid),
            (Some("prod"), Some("data-db-0"), None)
        );
    }

    #[test]
    fn volume_that_has_a_persistent_volume_gets_no_other() {
        // Whatever else is true for the volume, the request is removed.
        let mut lost = volume(Some("local"));
        lost.status.as_mut().unwrap().phase = Some(api::Phase::Lost);
        for volume in [volume(Some("local")), lost] {
            assert_eq!(recreate(&volume, true, false), Recreate::Has);
            assert_eq!(recreate(&volume, true, true), Recreate::Has);
        }
    }

    #[test]
    fn request_waits_with_its_reason_while_the_volume_is_not_one_to_make_objects_for() {
        let waits = |volume: &api::LocalPathVolume, migrated: bool, why: &str| match recreate(volume, false, migrated) {
            Recreate::Wait(said) => assert!(said.contains(why), "{said}"),
            other => panic!("{other:?} instead of a wait for {why:?}"),
        };
        let mut nameless = volume(Some("local"));
        nameless.spec.claim = None;
        waits(&nameless, false, "no claim on record");

        for phase in [api::Phase::Orphaned, api::Phase::Lost, api::Phase::Pending] {
            let mut volume = volume(Some("local"));
            volume.status.as_mut().unwrap().phase = Some(phase);
            waits(&volume, false, "not ready");
        }
        let mut brought_back = volume(Some("local"));
        brought_back.metadata.labels = Some([(crate::restore_label().to_string(), "true".to_string())].into());
        waits(&brought_back, false, "brought back");

        let mut deleted = volume(Some("local"));
        deleted.metadata.deletion_timestamp = Some(api::time(1));
        waits(&deleted, false, "being deleted");

        // A migration owns the volume, or the volume is being moved to a node.
        waits(&volume(Some("local")), true, "being migrated");
        let mut sent = volume(Some("local"));
        sent.spec.node = "b".into();
        waits(&sent, false, "being migrated");
    }
}
