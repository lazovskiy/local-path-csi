//! The pod webhook: tells the scheduler what the driver knows about the volumes of a new pod.
//!
//! A volume that follows its pod is reachable from every storage node, so the scheduler sees no
//! difference between the node that holds the data and a node the data would have to be copied
//! to, nor does it know whether the volume fits there. The webhook adds both to the affinity of
//! the pod: a preference for the node with the data, and a ban on the nodes without room.
//!
//! It is an optimisation, never a gate: a pod it has not seen starts all the same, only its
//! volume may have to travel, and a volume that does not fit is refused when it is attached.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum_server::tls_rustls::{RustlsAcceptor, RustlsConfig};
use k8s_openapi::ByteString;
use k8s_openapi::api::admissionregistration::v1::MutatingWebhookConfiguration;
use k8s_openapi::api::core::v1::{
    Affinity, NodeAffinity, NodeSelector, NodeSelectorRequirement, NodeSelectorTerm, Pod, PreferredSchedulingTerm,
    Secret,
};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use kube::ResourceExt;
use kube::api::{Api, Patch, PatchParams, PostParams};
use kube::core::admission;
use rustls::pki_types::UnixTime;
use serde_json::json;

use crate::{api, controller, store, tls};

/// What the scheduler is asked for on behalf of one volume.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Advice {
    /// The node that holds the data: a pod placed there starts at once.
    pub prefer: String,
    /// Storage nodes the volume cannot move to: no room, pool not ready, agent not reporting.
    pub avoid: Vec<String>,
}

/// What to ask for `volume`; `None` for a volume the scheduler needs no help with. What
/// `operations` copy to a node takes room there.
pub fn advice(
    volume: &api::LocalPathVolume,
    nodes: &[api::LocalPathNode],
    volumes: &[api::LocalPathVolume],
    operations: &[api::LocalCSIAgentOperation],
    unix_now: u64,
    agent_timeout_seconds: u64,
) -> Option<Advice> {
    if volume.spec.mobility != api::Mobility::Floating || volume.metadata.deletion_timestamp.is_some() {
        return None;
    }
    let holder = volume.data_node();
    // The volume itself must not count against the node it may already be on its way to, or
    // be copied to.
    let others: Vec<api::LocalPathVolume> =
        volumes.iter().filter(|v| v.metadata.name != volume.metadata.name).cloned().collect();
    let operations: Vec<api::LocalCSIAgentOperation> = operations
        .iter()
        .filter(|o| volume.metadata.name.as_deref() != Some(o.spec.volume.as_str()))
        .cloned()
        .collect();
    let fits = |node: &api::LocalPathNode, name: &str| {
        let pool = &volume.spec.pool;
        let free =
            controller::room_in_pool(Some(node), &others, &operations, name, pool, unix_now, agent_timeout_seconds);
        free.is_ok_and(|free| free >= volume.spec.size_bytes)
    };
    let avoid: BTreeSet<String> = nodes
        .iter()
        .filter_map(|node| Some((node, node.metadata.name.as_deref()?)))
        .filter(|(node, name)| *name != holder && !fits(node, name))
        .map(|(_, name)| name.to_string())
        .collect();
    Some(Advice { prefer: holder.to_string(), avoid: avoid.into_iter().collect() })
}

/// A requirement on the name of a node. The API takes one value per requirement of a field.
fn node_name(operator: &str, node: &str) -> NodeSelectorRequirement {
    NodeSelectorRequirement {
        key: "metadata.name".into(),
        operator: operator.into(),
        values: Some(vec![node.to_string()]),
    }
}

/// Adds `advice` to the affinity of a pod; `None` when there is nothing to add.
pub fn with_advice(affinity: Option<&Affinity>, advice: &[Advice]) -> Option<Affinity> {
    let original = affinity.cloned().unwrap_or_default();
    let mut result = original.clone();
    let node_affinity = result.node_affinity.get_or_insert_with(NodeAffinity::default);

    let preferred = node_affinity.preferred_during_scheduling_ignored_during_execution.get_or_insert_with(Vec::new);
    for node in advice.iter().map(|a| &a.prefer).collect::<BTreeSet<_>>() {
        let term = PreferredSchedulingTerm {
            weight: 100,
            preference: NodeSelectorTerm { match_fields: Some(vec![node_name("In", node)]), match_expressions: None },
        };
        if !preferred.contains(&term) {
            preferred.push(term);
        }
    }
    if preferred.is_empty() {
        node_affinity.preferred_during_scheduling_ignored_during_execution = None;
    }

    let avoid: BTreeSet<&String> = advice.iter().flat_map(|a| a.avoid.iter()).collect();
    if !avoid.is_empty() {
        let required = node_affinity
            .required_during_scheduling_ignored_during_execution
            .get_or_insert_with(|| NodeSelector { node_selector_terms: Vec::new() });
        // The terms are alternatives: each of them has to keep the pod off the nodes.
        if required.node_selector_terms.is_empty() {
            required.node_selector_terms.push(NodeSelectorTerm::default());
        }
        for term in &mut required.node_selector_terms {
            let fields = term.match_fields.get_or_insert_with(Vec::new);
            for node in &avoid {
                let requirement = node_name("NotIn", node);
                if !fields.contains(&requirement) {
                    fields.push(requirement);
                }
            }
        }
    }
    if node_affinity == &NodeAffinity::default() {
        result.node_affinity = None;
    }
    (result != original).then_some(result)
}

/// Claims a pod mounts: the ones that exist already. A claim made for the pod from a template
/// gets a new volume, and where that fits the scheduler knows from the capacity objects.
fn claims(pod: &Pod) -> Vec<&str> {
    let volumes = pod.spec.iter().flat_map(|spec| spec.volumes.iter().flatten());
    volumes.filter_map(|v| Some(v.persistent_volume_claim.as_ref()?.claim_name.as_str())).collect()
}

/// Requires the node `node` of every term of the required affinity: what the webhook asks of a
/// pod whose volumes a migration has sent there.
pub fn with_target(affinity: Option<&Affinity>, node: &str) -> Affinity {
    let mut result = affinity.cloned().unwrap_or_default();
    let node_affinity = result.node_affinity.get_or_insert_with(NodeAffinity::default);
    let required = node_affinity
        .required_during_scheduling_ignored_during_execution
        .get_or_insert_with(|| NodeSelector { node_selector_terms: Vec::new() });
    if required.node_selector_terms.is_empty() {
        required.node_selector_terms.push(NodeSelectorTerm::default());
    }
    let requirement = node_name("In", node);
    for term in &mut required.node_selector_terms {
        let fields = term.match_fields.get_or_insert_with(Vec::new);
        if !fields.contains(&requirement) {
            fields.push(requirement.clone());
        }
    }
    result
}

/// What the webhook does to a new pod.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Admission {
    /// The affinity to give the pod, when it changes.
    pub affinity: Option<Affinity>,
    /// The uid of the migration that has sent a volume of the pod to another node: the pod is
    /// bound to that node and marked with the migration.
    pub migration: Option<String>,
}

/// Why a request to the webhook got no review for an answer.
#[derive(Debug, thiserror::Error)]
pub enum ReviewError {
    #[error("not an admission review: {0}")]
    NotAReview(#[source] serde_json::Error),
    #[error("an admission review with no request in it")]
    NoRequest,
    #[error(transparent)]
    Answer(#[from] serde_json::Error),
}

/// Admission reviews are small; a pod with everything in it stays far below this.
const BODY_LIMIT: usize = 8 << 20;

/// The webhook of new pods: steers a pod to the data of its volumes.
pub struct Webhook<S> {
    store: Arc<S>,
    /// A node whose agent has not reported for this long is one a volume cannot move to.
    agent_timeout: Duration,
}

impl<S: store::Inventory + store::Cluster + store::Operations> Webhook<S> {
    pub fn new(store: Arc<S>) -> Self {
        Self { store, agent_timeout: controller::DEFAULT_AGENT_TIMEOUT }
    }

    pub fn with_agent_timeout(mut self, agent_timeout: Duration) -> Self {
        self.agent_timeout = agent_timeout;
        self
    }

    /// The affinity to give a pod created in `namespace`, or `None` to leave it as it is.
    pub async fn affinity(&self, namespace: &str, pod: &Pod) -> Result<Option<Affinity>, store::StoreError> {
        Ok(self.admission(namespace, pod).await?.affinity)
    }

    /// What to do to a pod created in `namespace`. A volume being migrated binds the pod to the
    /// target of the migration: on any other node the pod would not get the volume. Any other
    /// `Floating` volume draws it to its data.
    pub async fn admission(&self, namespace: &str, pod: &Pod) -> Result<Admission, store::StoreError> {
        let store = self.store.as_ref();
        let spec = pod.spec.as_ref();
        // A pod that names its node is not placed by the scheduler.
        if spec.is_none_or(|spec| spec.node_name.as_ref().is_some_and(|node| !node.is_empty())) {
            return Ok(Admission::default());
        }
        let mut volumes_of_pod = Vec::new();
        for claim in claims(pod) {
            let Some(name) = store.claim_volume(namespace, claim).await? else { continue };
            if let Some(volume) = store.volume(&name).await? {
                volumes_of_pod.push(volume);
            }
        }
        if volumes_of_pod.is_empty() {
            return Ok(Admission::default());
        }
        let operations = store.operations().await?;
        // Bound for a LocalVolumeMigration only: when one is called back, it evicts the pods it
        // bound. A pod of a `Pinned` volume waits until the PersistentVolume names the target too.
        let migrated: Vec<(String, String)> = volumes_of_pod
            .iter()
            .filter_map(|volume| volume.migration(operations.iter()))
            .filter(|op| op.of_a_migration())
            .map(|op| (op.spec.node.clone(), op.spec.client_ref.uid.clone()))
            .collect();
        let floating: Vec<&api::LocalPathVolume> = volumes_of_pod
            .iter()
            .filter(|v| v.spec.mobility == api::Mobility::Floating && v.migration(operations.iter()).is_none())
            .collect();
        let original = spec.and_then(|spec| spec.affinity.as_ref());
        let mut affinity = None;
        if !floating.is_empty() {
            let (nodes, volumes) = (store.nodes().await?, store.volumes().await?);
            let now = crate::unix_now();
            let advise = |volume: &&api::LocalPathVolume| {
                advice(volume, &nodes, &volumes, &operations, now, self.agent_timeout.as_secs())
            };
            let advice: Vec<Advice> = floating.iter().filter_map(advise).collect();
            affinity = with_advice(original, &advice);
        }
        // The volumes of a pod move together: one migration, one target.
        let Some((target, uid)) = migrated.into_iter().next() else {
            return Ok(Admission { affinity, migration: None });
        };
        let pinned = with_target(affinity.as_ref().or(original), &target);
        let affinity = (Some(&pinned) != original).then_some(pinned);
        Ok(Admission { affinity, migration: Some(uid) })
    }

    /// Answers an admission review of a pod. Whatever goes wrong, the pod is let through unchanged.
    pub async fn review(&self, body: &[u8]) -> Result<Vec<u8>, ReviewError> {
        let review: admission::AdmissionReview<Pod> = serde_json::from_slice(body).map_err(ReviewError::NotAReview)?;
        let request: admission::AdmissionRequest<Pod> = review.try_into().map_err(|_| ReviewError::NoRequest)?;
        let (namespace, name) = (request.namespace.as_deref().unwrap_or_default(), &request.name);
        let mut response = json!({"uid": request.uid, "allowed": true});
        if let Some(pod) = &request.object {
            match self.admission(namespace, pod).await {
                Ok(Admission { affinity: None, migration: None }) => {}
                Ok(Admission { affinity, migration }) => {
                    // `add` replaces a member that exists.
                    let mut patch = Vec::new();
                    if let Some(affinity) = affinity {
                        patch.push(json!({"op": "add", "path": "/spec/affinity", "value": affinity}));
                    }
                    if let Some(uid) = &migration {
                        let key = crate::migration_annotation();
                        if pod.metadata.annotations.is_none() {
                            patch.push(json!({"op": "add", "path": "/metadata/annotations", "value": {key: uid}}));
                        } else {
                            let path = format!("/metadata/annotations/{}", key.replace('~', "~0").replace('/', "~1"));
                            patch.push(json!({"op": "add", "path": path, "value": uid}));
                        }
                    }
                    let patch = serde_json::to_vec(&patch)?;
                    response["patchType"] = json!("JSONPatch");
                    // Bytes travel base64-encoded. `admission::AdmissionResponse` writes them as an
                    // array of numbers, so the answer is not built from it.
                    response["patch"] = json!(ByteString(patch));
                    if migration.is_some() {
                        tracing::info!(%namespace, pod = %name, "the pod is bound to the node a migration takes its volumes to");
                    } else {
                        tracing::info!(%namespace, pod = %name, "the pod is steered to the data of its volumes");
                    }
                }
                Err(e) => tracing::warn!(%namespace, pod = %name, error = %e, "the pod is let through as it is"),
            }
        }
        let review = json!({"apiVersion": "admission.k8s.io/v1", "kind": "AdmissionReview", "response": response});
        Ok(serde_json::to_vec(&review)?)
    }

    async fn mutate(State(webhook): State<Arc<Self>>, body: Bytes) -> Response {
        match webhook.review(&body).await {
            Ok(answer) => ([(header::CONTENT_TYPE, "application/json")], answer).into_response(),
            Err(e) => (StatusCode::BAD_REQUEST, format!("{e}\n")).into_response(),
        }
    }

    /// `POST /mutate`, the admission reviews of new pods.
    pub fn router(self) -> Router {
        Router::new()
            .route("/mutate", post(Self::mutate))
            .fallback(crate::http::not_found)
            .layer(DefaultBodyLimit::max(BODY_LIMIT))
            .with_state(Arc::new(self))
    }

    /// Serves the webhook over TLS until the process is stopped.
    pub async fn serve(self, address: SocketAddr, tls: Arc<rustls::ServerConfig>) -> std::io::Result<()> {
        tracing::info!(%address, "serving the pod webhook");
        let tls = RustlsAcceptor::new(RustlsConfig::from_config(tls)).handshake_timeout(Duration::from_secs(10));
        let server = crate::http::server(axum_server::bind(address).acceptor(tls));
        server.serve(self.router().into_make_service()).await
    }
}

/// Where the certificate of the webhook lives and who has to trust it.
pub struct Registration {
    pub client: kube::Client,
    pub namespace: String,
    /// Secret that keeps the certificate: all replicas of the controller serve the same one.
    pub secret: String,
    /// Service the API server calls the webhook through.
    pub service: String,
    /// MutatingWebhookConfiguration that is told the authority of the certificate.
    pub configuration: String,
}

const KEY_AUTHORITY: &str = "ca.crt";
const KEY_CERTIFICATE: &str = "tls.crt";
const KEY_KEY: &str = "tls.key";

/// The label of a Secret the controller made: such a Secret is made anew when its certificate
/// is of no use. A Secret without it was put there by somebody else and is never written.
const MANAGED_BY: &str = "app.kubernetes.io/managed-by";
/// The value of that label, and the name the controller applies its fields under.
const MANAGER: &str = "local-path-csi-controller";

type Error = Box<dyn std::error::Error + Send + Sync>;

impl Registration {
    /// Gets the webhook its certificate and tells the API server to trust it. Done once, when
    /// the controller starts: whatever fails here, the controller does not start.
    pub async fn register(&self) -> Result<Arc<rustls::ServerConfig>, Error> {
        let certificate = self.certificate().await?;
        let tls = certificate.server_config()?;
        self.trust(&certificate.authority).await?;
        Ok(tls)
    }

    /// The name the API server calls the webhook by, and looks for in its certificate.
    fn host(&self) -> String {
        format!("{}.{}.svc", self.service, self.namespace)
    }

    /// The certificate of the webhook. The one in the Secret, when it can be served. One that
    /// cannot is made anew in a Secret the controller made, and is an error in any other. With
    /// no Secret there, a certificate is made and stored.
    pub async fn certificate(&self) -> Result<tls::ServerCertificate, Error> {
        let secrets: Api<Secret> = Api::namespaced(self.client.clone(), &self.namespace);
        let stale = match secrets.get_opt(&self.secret).await? {
            None => None,
            Some(secret) => match self.stored(&secret) {
                Ok(certificate) => return Ok(certificate),
                Err(why) if secret.labels().get(MANAGED_BY).map(String::as_str) != Some(MANAGER) => {
                    let name = &self.secret;
                    return Err(format!("Secret {name} was not made by the controller, and {why}").into());
                }
                Err(why) => {
                    tracing::warn!(secret = %self.secret, %why, "the certificate of the webhook is made anew");
                    Some(secret)
                }
            },
        };
        let host = self.host();
        let issued = tls::ServerCertificate::generate(&[host.clone(), format!("{host}.cluster.local")])?;
        let secret = Secret {
            metadata: ObjectMeta {
                name: Some(self.secret.clone()),
                namespace: Some(self.namespace.clone()),
                labels: Some(BTreeMap::from([(MANAGED_BY.into(), MANAGER.into())])),
                // The Secret is replaced as it was read: one that has changed since is not.
                resource_version: stale.as_ref().and_then(|stale| stale.metadata.resource_version.clone()),
                ..ObjectMeta::default()
            },
            type_: Some("kubernetes.io/tls".into()),
            string_data: Some(BTreeMap::from([
                (KEY_AUTHORITY.into(), issued.authority.clone()),
                (KEY_CERTIFICATE.into(), issued.certificate.clone()),
                (KEY_KEY.into(), issued.key.clone()),
            ])),
            ..Secret::default()
        };
        let written = match stale {
            Some(_) => secrets.replace(&self.secret, &PostParams::default(), &secret).await,
            None => secrets.create(&PostParams::default(), &secret).await,
        };
        match written {
            Ok(_) => {
                tracing::info!(secret = %self.secret, "made a certificate for the webhook");
                Ok(issued)
            }
            // Another replica wrote it first: all replicas serve the certificate it made.
            Err(kube::Error::Api(status)) if status.is_already_exists() || status.is_conflict() => {
                let secret = secrets.get(&self.secret).await?;
                self.stored(&secret)
                    .map_err(|why| format!("Secret {} was written meanwhile, and {why}", self.secret).into())
            }
            Err(e) => Err(e.into()),
        }
    }

    /// The certificate kept in `secret`, when the webhook can serve it now.
    fn stored(&self, secret: &Secret) -> Result<tls::ServerCertificate, Error> {
        let text = |key: &str| {
            let value = secret.data.as_ref().and_then(|data| data.get(key));
            let value = value.ok_or_else(|| format!("it has no {key}"))?;
            String::from_utf8(value.0.clone()).map_err(|_| format!("its {key} is not text"))
        };
        let certificate = tls::ServerCertificate {
            authority: text(KEY_AUTHORITY)?,
            certificate: text(KEY_CERTIFICATE)?,
            key: text(KEY_KEY)?,
        };
        let host = self.host();
        certificate
            .verify(&host, UnixTime::now())
            .map_err(|e| format!("its certificate is not one the API server takes for {host}: {e}"))?;
        certificate.server_config().map_err(|e| format!("its certificate cannot be served: {e}"))?;
        Ok(certificate)
    }

    /// Tells the API server the authority of the certificate. The webhook configuration is the
    /// chart's: the controller applies the one field of each webhook it owns there.
    pub async fn trust(&self, authority: &str) -> Result<(), Error> {
        let configurations: Api<MutatingWebhookConfiguration> = Api::all(self.client.clone());
        let name = &self.configuration;
        let current = configurations.get_opt(name).await?;
        let current = current.ok_or_else(|| format!("MutatingWebhookConfiguration {name} does not exist"))?;
        let bundle = ByteString(authority.as_bytes().to_vec());
        // Not the typed object: every field of it that is not optional would be applied too.
        let webhooks: Vec<_> = current
            .webhooks
            .unwrap_or_default()
            .iter()
            .map(|webhook| json!({"name": webhook.name, "clientConfig": {"caBundle": bundle}}))
            .collect();
        if webhooks.is_empty() {
            return Err(format!("MutatingWebhookConfiguration {name} has no webhooks").into());
        }
        let applied = json!({
            "apiVersion": "admissionregistration.k8s.io/v1",
            "kind": "MutatingWebhookConfiguration",
            "metadata": {"name": name},
            "webhooks": webhooks,
        });
        configurations.patch(name, &PatchParams::apply(MANAGER).force(), &Patch::Apply(&applied)).await?;
        tracing::info!(configuration = %name, "the API server is told the certificate of the webhook");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::memory;

    const GIB: u64 = 1 << 30;

    fn volume(name: &str, mobility: api::Mobility, node: &str, size: u64) -> api::LocalPathVolume {
        let spec = api::LocalPathVolumeSpec {
            pool: "default".into(),
            size_bytes: size,
            mobility,
            node: node.into(),
            inodes_per_gib: 0,
            dir_mode: "0770".into(),
            delete_grace_seconds: 0,
            access_mode: Default::default(),
            storage_class: None,
            claim: None,
        };
        let mut volume = api::LocalPathVolume::new(name, spec);
        volume.status = Some(api::LocalPathVolumeStatus { node: Some(node.into()), ..Default::default() });
        volume
    }

    /// Nodes a, b and c with 100 GiB pools; `volumes` are in the store, claims named like them.
    fn cluster(volumes: &[api::LocalPathVolume]) -> Arc<memory::MemoryStore> {
        let store = memory::MemoryStore::default();
        for node in ["a", "b", "c"] {
            store.add_pool(node, "default", 100 * GIB);
        }
        for volume in volumes {
            let name = volume.metadata.name.clone().unwrap();
            store.bound.lock().unwrap().insert(("apps".into(), name.clone()), name.clone());
            store.volumes.lock().unwrap().insert(name, volume.clone());
        }
        Arc::new(store)
    }

    /// The webhook over `store`; an agent that has not reported for two minutes is gone.
    fn webhook(store: &Arc<memory::MemoryStore>) -> Webhook<memory::MemoryStore> {
        Webhook::new(store.clone()).with_agent_timeout(Duration::from_secs(120))
    }

    fn pod(claims: &[&str]) -> Pod {
        let volumes: Vec<_> =
            claims.iter().map(|c| json!({"name": c, "persistentVolumeClaim": {"claimName": c}})).collect();
        serde_json::from_value(json!({"metadata": {"name": "app"}, "spec": {"containers": [], "volumes": volumes}}))
            .unwrap()
    }

    fn as_json(affinity: &Affinity) -> serde_json::Value {
        serde_json::to_value(affinity).unwrap()
    }

    fn prefer(node: &str) -> serde_json::Value {
        json!({"weight": 100, "preference": {"matchFields": [{"key": "metadata.name", "operator": "In", "values": [node]}]}})
    }

    fn not(node: &str) -> serde_json::Value {
        json!({"key": "metadata.name", "operator": "NotIn", "values": [node]})
    }

    #[tokio::test]
    async fn pod_is_drawn_to_the_node_that_holds_its_floating_volume() {
        let store = cluster(&[volume("data", api::Mobility::Floating, "b", GIB)]);
        let affinity = webhook(&store).affinity("apps", &pod(&["data"])).await.unwrap().unwrap();
        assert_eq!(
            as_json(&affinity),
            json!({"nodeAffinity": {"preferredDuringSchedulingIgnoredDuringExecution": [prefer("b")]}})
        );
    }

    #[tokio::test]
    async fn pod_is_kept_off_the_nodes_its_volume_cannot_move_to() {
        let store = cluster(&[
            volume("data", api::Mobility::Floating, "a", 60 * GIB),
            // Node b is nearly full; node c has room but its agent is silent.
            volume("other", api::Mobility::Pinned, "b", 70 * GIB),
        ]);
        store.age_report("c", Some(600));
        let affinity = webhook(&store).affinity("apps", &pod(&["data"])).await.unwrap().unwrap();
        assert_eq!(
            as_json(&affinity),
            json!({"nodeAffinity": {
                "preferredDuringSchedulingIgnoredDuringExecution": [prefer("a")],
                "requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": [{"matchFields": [not("b"), not("c")]}]},
            }})
        );
    }

    #[tokio::test]
    async fn node_that_holds_the_data_is_never_avoided() {
        // The pool of node a is overbooked (it shrank): the volume is there all the same.
        let store = cluster(&[
            volume("data", api::Mobility::Floating, "a", 80 * GIB),
            volume("other", api::Mobility::Pinned, "a", 80 * GIB),
        ]);
        let affinity = webhook(&store).affinity("apps", &pod(&["data"])).await.unwrap().unwrap();
        assert_eq!(
            as_json(&affinity),
            json!({"nodeAffinity": {"preferredDuringSchedulingIgnoredDuringExecution": [prefer("a")]}})
        );
    }

    #[tokio::test]
    async fn volume_on_its_way_to_a_node_fits_there() {
        // 60 of the 100 GiB of node b are spoken for by this very volume.
        let mut moving = volume("data", api::Mobility::Floating, "a", 60 * GIB);
        moving.spec.node = "b".into();
        let store = cluster(&[moving]);
        let affinity = webhook(&store).affinity("apps", &pod(&["data"])).await.unwrap().unwrap();
        assert_eq!(
            as_json(&affinity),
            json!({"nodeAffinity": {"preferredDuringSchedulingIgnoredDuringExecution": [prefer("a")]}})
        );
    }

    #[tokio::test]
    async fn pods_the_webhook_has_nothing_to_say_about_are_left_alone() {
        let store = cluster(&[
            volume("pinned", api::Mobility::Pinned, "a", GIB),
            volume("data", api::Mobility::Floating, "a", GIB),
        ]);
        // No volumes, a pinned volume, a claim that is not bound, a claim of another driver.
        for claims in [&[][..], &["pinned"], &["unbound"]] {
            assert_eq!(webhook(&store).affinity("apps", &pod(claims)).await.unwrap(), None, "{claims:?}");
        }
        store.bound.lock().unwrap().insert(("apps".into(), "foreign".into()), "pv-of-another-driver".into());
        assert_eq!(webhook(&store).affinity("apps", &pod(&["foreign"])).await.unwrap(), None);
        // The same claim name in another namespace is another claim.
        assert_eq!(webhook(&store).affinity("other", &pod(&["data"])).await.unwrap(), None);
        // A pod that names its node is not scheduled at all.
        let mut placed = pod(&["data"]);
        placed.spec.as_mut().unwrap().node_name = Some("c".into());
        assert_eq!(webhook(&store).affinity("apps", &placed).await.unwrap(), None);
    }

    #[test]
    fn affinity_of_the_pod_is_extended_not_replaced() {
        let own: Affinity = serde_json::from_value(json!({
            "podAntiAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": [{"topologyKey": "kubernetes.io/hostname"}]},
            "nodeAffinity": {
                "preferredDuringSchedulingIgnoredDuringExecution": [
                    {"weight": 10, "preference": {"matchExpressions": [{"key": "disk", "operator": "In", "values": ["ssd"]}]}},
                ],
                "requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": [
                    {"matchExpressions": [{"key": "zone", "operator": "In", "values": ["x"]}]},
                    {"matchFields": [{"key": "metadata.name", "operator": "In", "values": ["c"]}]},
                ]},
            },
        }))
        .unwrap();
        let advice = [
            Advice { prefer: "a".into(), avoid: vec!["b".into()] },
            Advice { prefer: "a".into(), avoid: vec!["b".into(), "d".into()] },
        ];
        let result = with_advice(Some(&own), &advice).unwrap();
        assert_eq!(
            as_json(&result),
            json!({
                "podAntiAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": [{"topologyKey": "kubernetes.io/hostname"}]},
                "nodeAffinity": {
                    "preferredDuringSchedulingIgnoredDuringExecution": [
                        {"weight": 10, "preference": {"matchExpressions": [{"key": "disk", "operator": "In", "values": ["ssd"]}]}},
                        prefer("a"),
                    ],
                    // The terms are alternatives: the ban goes into each of them.
                    "requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": [
                        {"matchExpressions": [{"key": "zone", "operator": "In", "values": ["x"]}], "matchFields": [not("b"), not("d")]},
                        {"matchFields": [{"key": "metadata.name", "operator": "In", "values": ["c"]}, not("b"), not("d")]},
                    ]},
                },
            })
        );
        // Asked again about its own answer, the webhook adds nothing.
        assert_eq!(with_advice(Some(&result), &advice), None);
        assert_eq!(with_advice(Some(&own), &[]), None);
        assert_eq!(with_advice(None, &[]), None);
    }

    #[tokio::test]
    async fn review_answers_with_a_patch_of_the_affinity_and_lets_everything_else_through() {
        let store = cluster(&[volume("data", api::Mobility::Floating, "b", GIB)]);
        let ask = |pod: &Pod| {
            serde_json::to_vec(&json!({
                "apiVersion": "admission.k8s.io/v1",
                "kind": "AdmissionReview",
                "request": {
                    "uid": "705ab4f5-6393-11e8-b7cc-42010a800002",
                    "kind": {"group": "", "version": "v1", "kind": "Pod"},
                    "resource": {"group": "", "version": "v1", "resource": "pods"},
                    "name": "app",
                    "namespace": "apps",
                    "operation": "CREATE",
                    "userInfo": {},
                    "object": pod,
                },
            }))
            .unwrap()
        };
        let answer = |body: Vec<u8>| -> serde_json::Value { serde_json::from_slice(&body).unwrap() };

        let steered = answer(webhook(&store).review(&ask(&pod(&["data"]))).await.unwrap());
        let response = &steered["response"];
        assert_eq!(response["uid"], "705ab4f5-6393-11e8-b7cc-42010a800002");
        assert_eq!(response["allowed"], true);
        assert_eq!(response["patchType"], "JSONPatch");
        let patch: ByteString = serde_json::from_value(response["patch"].clone()).unwrap();
        let patch: serde_json::Value = serde_json::from_slice(&patch.0).unwrap();
        let expected = json!({"nodeAffinity": {"preferredDuringSchedulingIgnoredDuringExecution": [prefer("b")]}});
        assert_eq!(patch, json!([{"op": "add", "path": "/spec/affinity", "value": expected}]));

        let untouched = answer(webhook(&store).review(&ask(&pod(&[]))).await.unwrap());
        assert_eq!(untouched["response"]["allowed"], true);
        assert!(untouched["response"].get("patch").is_none(), "{untouched}");
        assert!(webhook(&store).review(b"not a review").await.is_err());
    }

    #[test]
    fn webhook_certificate_is_issued_for_the_service_by_an_authority_of_its_own() {
        let names = ["local-path-csi-webhook.local-path-csi.svc".to_string()];
        let issued = tls::ServerCertificate::generate(&names).unwrap();
        assert!(issued.server_config().is_ok());
        assert_ne!(issued.authority, issued.certificate);
        for pem in [&issued.authority, &issued.certificate] {
            assert!(pem.starts_with("-----BEGIN CERTIFICATE-----"), "{pem}");
        }
        assert!(issued.key.contains("PRIVATE KEY"));
    }

    #[tokio::test]
    async fn pod_is_kept_off_a_node_another_volume_is_copied_to_but_not_off_one_its_own_is() {
        use crate::api::testing;
        let store = cluster(&[
            volume("data", api::Mobility::Floating, "a", 60 * GIB),
            // Node b has room for one of the two, and is where `big` is copied.
            volume("big", api::Mobility::Pinned, "c", 50 * GIB),
        ]);
        let copy =
            |name: &str, volume: &str| testing::operation(name, api::OperationType::Copy, "b", "m-1", volume, 1, "c");
        store.operations.lock().unwrap().insert("big-copy".into(), copy("big-copy", "big"));
        let affinity = webhook(&store).affinity("apps", &pod(&["data"])).await.unwrap().unwrap();
        assert_eq!(
            as_json(&affinity),
            json!({"nodeAffinity": {
                "preferredDuringSchedulingIgnoredDuringExecution": [prefer("a")],
                "requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": [{"matchFields": [not("b"), not("c")]}]},
            }})
        );

        store.operations.lock().unwrap().clear();
        store.operations.lock().unwrap().insert("data-copy".into(), copy("data-copy", "data"));
        let affinity = webhook(&store).affinity("apps", &pod(&["data"])).await.unwrap().unwrap();
        assert_eq!(
            as_json(&affinity),
            json!({"nodeAffinity": {
                "preferredDuringSchedulingIgnoredDuringExecution": [prefer("a")],
                "requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": [{"matchFields": [not("c")]}]},
            }}),
            "its own copy is room it takes anyway"
        );
    }
}
