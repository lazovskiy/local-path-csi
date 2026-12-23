//! What Kubernetes says of a volume, kept in line with its record.
//!
//! A claim cannot change its `storageClassName`, and a PersistentVolume cannot change its
//! `volumeAttributes`: after a change of StorageClass both name the one of before. Labels on both
//! say what the volume is of, see [`labels`]. And for a cluster whose objects have to name it,
//! the PersistentVolume of a volume that has none is made on request, see [`recreate`]: the
//! claim and the PersistentVolume are removed, and made again around the data.
//!
//! Everything the driver decides goes by the record of the volume, never by the labels.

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

/// How long after a look the next one waits: many changes at once are one look.
const PAUSE: Duration = Duration::from_secs(1);
/// How long a look that could not do everything waits to be made again.
const RETRY: Duration = Duration::from_secs(10);

/// The labels an object that names StorageClass `named` has to have for `volume`: the
/// StorageClass and the pool of the volume, when the volume is of another StorageClass than the
/// object says; none when the two agree, or the record names no StorageClass.
///
/// `None` while the volume is sent somewhere: its labels stay as they are until it is there.
pub fn labels(volume: &api::LocalPathVolume, named: Option<&str>) -> Option<Option<(String, String)>> {
    if volume.destination().is_some() {
        return None;
    }
    let class = volume.spec.storage_class.as_deref().filter(|class| Some(*class) != named);
    Some(class.map(|class| (class.to_string(), volume.spec.pool.clone())))
}

/// The patch that brings the labels of an object, `current`, to `wanted`: the StorageClass and
/// the pool, or neither. `None` when they are so already. No other label is touched.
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

/// Whether the PersistentVolume of the volume is asked for: the annotation, with the value `true`.
pub fn asked(volume: &api::LocalPathVolume) -> bool {
    let annotations = volume.metadata.annotations.as_ref();
    annotations.and_then(|all| all.get(crate::recreate_request())).is_some_and(|value| value == "true")
}

/// What is done about a volume whose PersistentVolume is asked for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Recreate {
    /// It gets the PersistentVolume, and the request is taken off.
    Make,
    /// It has a PersistentVolume: nothing is made, and the request is taken off.
    Has,
    /// Not now, and why. The request stays.
    Wait(String),
}

/// What is done about `volume`, whose PersistentVolume is asked for. `migrated` is whether a
/// migration that has not ended has the volume.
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
        // Reserved for no claim, it would be bound by any claim that fits.
        return wait("the volume has no claim on record: its PersistentVolume would be anybody's, make it by hand");
    }
    Recreate::Make
}

/// The claims that have the label of a StorageClass, as a watch of them shows: few, and a claim
/// that loses the label is seen to leave.
type Labelled = reflector::Store<PersistentVolumeClaim>;

/// What a look at a claim that is not among the labelled ones has found for a PersistentVolume:
/// no claim, or one that needs no labels. Kept by the name of the PersistentVolume with its
/// version and the labels that were asked about, and not looked at again while both stand: a
/// claim does not change the StorageClass it names.
type Settled = HashMap<String, (Option<String>, (String, String))>;

/// Runs until the process is stopped, in the replica that leads. Should two replicas run it for
/// a moment, nothing is lost: a label that is there and a PersistentVolume that exists change
/// nothing.
///
/// Nothing is asked of the API server to find what to do: the volumes, the PersistentVolumes and
/// the migrations are the caches of the controller, the labelled claims a watch of its own, and
/// a change of any of them is what starts a look.
pub async fn run(
    client: kube::Client,
    watched: store::Watched,
    events: Arc<events::Events>,
    mut leading: watch::Receiver<bool>,
) {
    let labelled = follow_labelled(client.clone(), watched.changed.clone());
    let _ = labelled.wait_until_ready().await;
    // What was said last of each request that waits, by the uid of its volume: said once.
    let mut waiting: HashMap<String, String> = HashMap::new();
    let mut settled = Settled::new();
    loop {
        if leading.wait_for(|leads| *leads).await.is_err() {
            return;
        }
        if pass(&client, &watched, &labelled, &events, &mut waiting, &mut settled).await {
            // The watches have told of everything that changes what there is to do.
            watched.changed.notified().await;
            tokio::time::sleep(PAUSE).await;
        } else {
            tokio::time::sleep(RETRY).await;
        }
    }
}

/// Watches the claims of the cluster that have the label of a StorageClass, and tells `changed`
/// of each that comes, changes or leaves.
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

/// One look at every volume. Whether all of it was done: what was not is done again later,
/// with no change to wait for.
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

/// Brings the labels of the PersistentVolume of `volume` and of the claim bound to it in line.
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
    // The claim that is bound to this PersistentVolume, not one of its name that is not.
    let bound =
        |claim: &PersistentVolumeClaim| claim.spec.as_ref().and_then(|spec| spec.volume_name.as_deref()) == Some(name);
    let reference = spec.and_then(|spec| spec.claim_ref.as_ref());
    let reference = reference.and_then(|claim| Some((claim.namespace.as_deref()?, claim.name.as_deref()?)));
    let seen = reference
        .and_then(|(namespace, claim)| labelled.get(&ObjectRef::new(claim).within(namespace)))
        .filter(|claim| bound(claim));
    // Nothing has, and nothing is to have, the labels.
    if wanted.is_none() && patch.is_none() && seen.is_none() {
        settled.remove(name);
        return Ok(());
    }
    let put = |patch: &serde_json::Value| {
        let persistent_volumes: Api<PersistentVolume> = Api::all(client.clone());
        let patch = Patch::Merge(patch.clone());
        async move { persistent_volumes.patch(name, &PatchParams::default(), &patch).await.map(|_| ()) }
    };
    // The PersistentVolume gets the labels first and loses them last.
    if let (Some(patch), Some(_)) = (&patch, &wanted) {
        put(patch).await?;
    }
    if let Some((namespace, claim_name)) = reference {
        let claims: Api<PersistentVolumeClaim> = Api::namespaced(client.clone(), namespace);
        let version = persistent_volume.metadata.resource_version.clone();
        let looked = wanted.clone().map(|wanted| (version, wanted));
        let claim = match seen {
            Some(claim) => Some(claim),
            // Looked at before, and neither the PersistentVolume nor the volume has changed.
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

/// Answers the request for the PersistentVolume of `volume`.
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
                // One of the name is there after all: made meanwhile, or of another driver.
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

    /// A ready volume of StorageClass `class` in pool `default`, on node a with its data, with a
    /// claim on record.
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
        // A volume that never changed.
        assert_eq!(labels(&volume(Some("local")), Some("local")), Some(None));
        // One whose claim was not known when it was made says nothing of a StorageClass.
        assert_eq!(labels(&volume(None), Some("local")), Some(None));
        assert_eq!(labels(&volume(None), None), Some(None));
    }

    #[test]
    fn volume_of_another_storage_class_than_its_objects_name_has_the_labels() {
        let mut changed = volume(Some("local-thin-pinned"));
        changed.spec.pool = "thin".into();
        assert_eq!(labels(&changed, Some("local-path-floating")), both("local-thin-pinned", "thin"));
        // An object that names no StorageClass does not name this one.
        assert_eq!(labels(&changed, None), both("local-thin-pinned", "thin"));
        // Made again for the volume, the objects name what it is of.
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
        // Put on an object that has none, and on one somebody took one off.
        assert_eq!(label_patch(None, Some(&wanted)), Some(put.clone()));
        let one: BTreeMap<String, String> = [(class.to_string(), "fast".to_string())].into();
        assert_eq!(label_patch(Some(&one), Some(&wanted)), Some(put.clone()));
        // Brought to what the volume is of now.
        assert_eq!(label_patch(Some(&labelled("slow", "hdd")), Some(&wanted)), Some(put));
        // Kept.
        assert_eq!(label_patch(Some(&labelled("fast", "ssd")), Some(&wanted)), None);
        // Removed when the names agree: the two keys, and nothing else.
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
        // The one a volume brought back gets: of the StorageClass the volume is of, kept when
        // released, reserved for the claim on record by its name.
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
        // Whatever else is true of it: the request is taken off.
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

        // A migration has it, or it is on its way to a node.
        waits(&volume(Some("local")), true, "being migrated");
        let mut sent = volume(Some("local"));
        sent.spec.node = "b".into();
        waits(&sent, false, "being migrated");
    }
}
