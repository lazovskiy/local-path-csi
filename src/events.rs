//! Kubernetes Events. They record what happened to a volume or a node, and `kubectl describe` shows
//! them.

use k8s_openapi::api::core::v1::{ObjectReference, PersistentVolumeClaim, Pod};
use kube::api::{Api, ListParams};
pub use kube::runtime::events::EventType;
use kube::runtime::events::{Event, Recorder, Reporter};
use kube::{Resource, ResourceExt};

use crate::{api, store};

/// The content of an event: its type (`Normal` or `Warning`), a one-word reason and the text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Notice {
    pub kind: EventType,
    pub reason: &'static str,
    pub note: String,
    /// Distinguishes this event from other events with the same reason about the same object.
    /// Events that differ in nothing else are counted as one event, which keeps the text of the
    /// first.
    pub action: Option<&'static str>,
}

impl Notice {
    pub fn normal(reason: &'static str, note: impl Into<String>) -> Self {
        Self { kind: EventType::Normal, reason, note: note.into(), action: None }
    }

    pub fn warning(reason: &'static str, note: impl Into<String>) -> Self {
        Self { kind: EventType::Warning, reason, note: note.into(), action: None }
    }

    /// Returns the same notice with `action` set, so that it is not counted together with the
    /// events of the same reason that have another `action`.
    pub fn acting(self, action: &'static str) -> Self {
        Self { action: Some(action), ..self }
    }

    pub fn is_warning(&self) -> bool {
        self.kind == EventType::Warning
    }
}

pub struct Events {
    client: kube::Client,
    recorder: Recorder,
}

impl Events {
    /// `component` is `local-path-csi-controller` or `local-path-csi-agent`. `instance`
    /// distinguishes replicas and nodes.
    pub fn new(client: kube::Client, component: &str, instance: Option<String>) -> Self {
        let recorder = Recorder::new(client.clone(), Reporter { controller: component.into(), instance });
        Self { client, recorder }
    }

    async fn publish(&self, object: &ObjectReference, notice: &Notice) {
        let event = Event {
            type_: notice.kind,
            reason: notice.reason.into(),
            note: Some(notice.note.chars().take(1000).collect()),
            action: notice.action.unwrap_or(notice.reason).into(),
            secondary: None,
        };
        // An event is only a notice: a failure to write it must not fail the work that it
        // describes.
        if let Err(e) = self.recorder.publish(&event, object).await {
            tracing::debug!(error = %e, reason = notice.reason, "cannot publish the event");
        }
    }

    /// Reads the claim of the volume as it is now. `kubectl describe` shows an event only when the
    /// event names the object with its uid, so a claim that was deleted gets no event.
    async fn claim(&self, volume: &api::LocalPathVolume) -> Option<PersistentVolumeClaim> {
        let claim = volume.spec.claim.as_ref()?;
        let claims: Api<PersistentVolumeClaim> = Api::namespaced(self.client.clone(), &claim.namespace);
        claims.get_opt(&claim.name).await.ok().flatten()
    }

    /// Publishes an event of a volume: on its LocalPathVolume and, when the volume has a claim, on
    /// the claim.
    pub async fn volume(&self, volume: &api::LocalPathVolume, notice: &Notice) {
        self.publish(&volume.object_ref(&()), notice).await;
        if let Some(claim) = self.claim(volume).await {
            self.publish(&claim.object_ref(&()), notice).await;
        }
    }

    /// Publishes an event of a volume that also concerns the pods that wait for the volume on
    /// `node`: on the LocalPathVolume, on its claim and on those pods.
    pub async fn volume_and_pods(&self, volume: &api::LocalPathVolume, node: &str, notice: &Notice) {
        self.volume(volume, notice).await;
        let Some(claim) = &volume.spec.claim else { return };
        let pods: Api<Pod> = Api::namespaced(self.client.clone(), &claim.namespace);
        let on_node = ListParams::default().fields(&format!("spec.nodeName={node}"));
        let Ok(pods) = pods.list(&on_node).await else { return };
        for pod in pods.items.iter().filter(|pod| store::pod_waits_for(pod, &claim.name)) {
            tracing::debug!(pod = %pod.name_any(), reason = notice.reason, "event for the pod of the volume");
            self.publish(&pod.object_ref(&()), notice).await;
        }
    }

    /// Publishes an event of a migration on its LocalVolumeMigration.
    pub async fn migration(&self, migration: &api::LocalVolumeMigration, notice: &Notice) {
        self.publish(&migration.object_ref(&()), notice).await;
    }

    /// Publishes an event about the storage of a node on its LocalPathNode.
    pub async fn node(&self, node: &str, notice: &Notice) {
        let nodes: Api<api::LocalPathNode> = Api::all(self.client.clone());
        // The LocalPathNode is read for its uid. When it cannot be read, the event is still
        // published by name.
        let object = nodes
            .get_opt(node)
            .await
            .ok()
            .flatten()
            .unwrap_or_else(|| api::LocalPathNode::new(node, Default::default()));
        self.publish(&object.object_ref(&()), notice).await;
    }
}
