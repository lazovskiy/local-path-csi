//! The registration of the webhook against an API server played by the test: which certificate
//! the webhook serves, what is written to its Secret, and what the API server is told to trust.

use std::sync::{Arc, Mutex};

use local_path_csi as app;

use app::tls;
use app::webhook;
use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{Method, StatusCode, Uri, header};
use axum::response::IntoResponse;
use k8s_openapi::ByteString;
use serde_json::{Value, json};
use tokio::net::TcpListener;

const SECRETS: &str = "/api/v1/namespaces/local-path-csi/secrets";
const SECRET: &str = "/api/v1/namespaces/local-path-csi/secrets/local-path-csi-webhook";
const CONFIGURATION: &str = "/apis/admissionregistration.k8s.io/v1/mutatingwebhookconfigurations/local-path-csi";
/// The name the API server calls the webhook by.
const HOST: &str = "local-path-csi-webhook.local-path-csi.svc";
const MANAGED_BY: &str = "app.kubernetes.io/managed-by";

#[derive(Default)]
struct Server {
    /// The Secret of the webhook, when there is one.
    secret: Mutex<Option<Value>>,
    /// What another replica writes into the Secret just before this one does.
    rival: Mutex<Option<Value>>,
    /// The webhook configuration, when there is one.
    configuration: Mutex<Option<Value>>,
    /// The apply of the webhook configuration is refused: 403.
    forbidden: Mutex<bool>,
    /// `(method, path, body)` of every request that writes.
    written: Mutex<Vec<(Method, String, Value)>>,
    /// The query of every apply.
    applied_with: Mutex<Vec<String>>,
}

fn failure(code: u16, reason: &str) -> (StatusCode, Value) {
    let status = json!({"kind": "Status", "apiVersion": "v1", "metadata": {}, "status": "Failure", "reason": reason, "code": code});
    (StatusCode::from_u16(code).unwrap(), status)
}

impl Server {
    /// What the API server makes of a Secret it is sent: the texts are kept as bytes.
    fn kept(mut secret: Value, version: &str) -> Value {
        let texts = secret.as_object_mut().unwrap().remove("stringData").unwrap_or(json!({}));
        let data: serde_json::Map<String, Value> = texts
            .as_object()
            .unwrap()
            .iter()
            .map(|(key, text)| (key.clone(), json!(ByteString(text.as_str().unwrap().as_bytes().to_vec()))))
            .collect();
        secret["data"] = Value::Object(data);
        secret["metadata"]["resourceVersion"] = json!(version);
        secret
    }

    fn answer(&self, method: &Method, path: &str, body: &[u8]) -> (StatusCode, Value) {
        let mut secret = self.secret.lock().unwrap();
        match (method, path) {
            (&Method::GET, SECRET) => match secret.clone() {
                Some(secret) => (StatusCode::OK, secret),
                None => failure(404, "NotFound"),
            },
            // The rival is first, whichever way this replica writes.
            (&Method::POST, SECRETS) | (&Method::PUT, SECRET) if self.rival.lock().unwrap().is_some() => {
                *secret = self.rival.lock().unwrap().take();
                if method == Method::POST { failure(409, "AlreadyExists") } else { failure(409, "Conflict") }
            }
            (&Method::POST, SECRETS) => {
                let created = Self::kept(serde_json::from_slice(body).unwrap(), "1");
                *secret = Some(created.clone());
                (StatusCode::CREATED, created)
            }
            (&Method::PUT, SECRET) => {
                let sent: Value = serde_json::from_slice(body).unwrap();
                let current = secret.as_ref().map(|secret| secret["metadata"]["resourceVersion"].clone());
                if Some(&sent["metadata"]["resourceVersion"]) != current.as_ref() {
                    return failure(409, "Conflict");
                }
                let replaced = Self::kept(sent, "2");
                *secret = Some(replaced.clone());
                (StatusCode::OK, replaced)
            }
            (&Method::GET, CONFIGURATION) => match self.configuration.lock().unwrap().clone() {
                Some(configuration) => (StatusCode::OK, configuration),
                None => failure(404, "NotFound"),
            },
            (&Method::PATCH, CONFIGURATION) if *self.forbidden.lock().unwrap() => failure(403, "Forbidden"),
            (&Method::PATCH, CONFIGURATION) => (StatusCode::OK, self.configuration.lock().unwrap().clone().unwrap()),
            _ => failure(404, "NotFound"),
        }
    }

    /// The requests that wrote something, in their order.
    fn written(&self) -> Vec<(Method, String, Value)> {
        self.written.lock().unwrap().clone()
    }

    /// The authority the API server was told to trust for the webhook `pods.example.com`.
    fn trusted(&self) -> Option<String> {
        let written = self.written();
        let (_, _, applied) = written.iter().find(|(method, ..)| method == Method::PATCH)?;
        assert_eq!(applied["webhooks"].as_array().unwrap().len(), 1, "{applied}");
        assert_eq!(applied["webhooks"][0]["name"], "pods.example.com");
        let bundle: ByteString =
            serde_json::from_value(applied["webhooks"][0]["clientConfig"]["caBundle"].clone()).unwrap();
        Some(String::from_utf8(bundle.0).unwrap())
    }
}

async fn answer(
    State(server): State<Arc<Server>>,
    method: Method,
    uri: Uri,
    headers: axum::http::HeaderMap,
    body: Bytes,
) -> impl IntoResponse {
    let (status, value) = server.answer(&method, uri.path(), &body);
    if method != Method::GET {
        let sent = serde_json::from_slice(&body).unwrap();
        if method == Method::PATCH {
            assert_eq!(headers[header::CONTENT_TYPE], "application/apply-patch+yaml", "a server-side apply");
            server.applied_with.lock().unwrap().push(uri.query().unwrap_or_default().to_string());
        }
        server.written.lock().unwrap().push((method, uri.path().to_string(), sent));
    }
    (status, [(header::CONTENT_TYPE, "application/json")], value.to_string())
}

/// A registration against `server`, the way the chart names things.
async fn registration(server: Arc<Server>) -> webhook::Registration {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let router = Router::new().fallback(answer).with_state(server);
    tokio::spawn(async move { axum::serve(listener, router).await });
    webhook::Registration {
        client: kube::Client::try_from(kube::Config::new(format!("http://{address}").parse().unwrap())).unwrap(),
        namespace: "local-path-csi".into(),
        secret: "local-path-csi-webhook".into(),
        service: "local-path-csi-webhook".into(),
        configuration: "local-path-csi".into(),
    }
}

/// A server with the webhook configuration the chart installs, and `secret` in place.
fn server(secret: Option<Value>) -> Arc<Server> {
    let configuration = json!({
        "apiVersion": "admissionregistration.k8s.io/v1", "kind": "MutatingWebhookConfiguration",
        "metadata": {"name": "local-path-csi", "resourceVersion": "5"},
        "webhooks": [{
            "name": "pods.example.com", "admissionReviewVersions": ["v1"], "sideEffects": "None",
            "clientConfig": {"service": {"name": "local-path-csi-webhook", "namespace": "local-path-csi"}},
        }],
    });
    Arc::new(Server { secret: Mutex::new(secret), configuration: Mutex::new(Some(configuration)), ..Server::default() })
}

/// A Secret with a certificate issued for `host`; `made_here` marks it as made by the controller.
fn secret(host: &str, made_here: bool) -> (Value, tls::ServerCertificate) {
    let issued = tls::ServerCertificate::generate(&[host.to_string()]).unwrap();
    let labels = if made_here { json!({MANAGED_BY: "local-path-csi-controller"}) } else { json!({}) };
    let secret = json!({
        "apiVersion": "v1", "kind": "Secret", "type": "kubernetes.io/tls",
        "metadata": {"name": "local-path-csi-webhook", "namespace": "local-path-csi", "resourceVersion": "4", "labels": labels},
        "stringData": {"ca.crt": issued.authority, "tls.crt": issued.certificate, "tls.key": issued.key},
    });
    (Server::kept(secret, "4"), issued)
}

fn methods(server: &Server) -> Vec<Method> {
    server.written().into_iter().map(|(method, ..)| method).collect()
}

#[tokio::test]
async fn certificate_is_made_and_stored_when_there_is_no_secret() {
    let server = server(None);
    registration(server.clone()).await.register().await.unwrap();

    let written = server.written();
    assert_eq!(methods(&server), [Method::POST, Method::PATCH], "the Secret, then the configuration");
    let (_, path, created) = &written[0];
    assert_eq!(path, SECRETS);
    assert_eq!(created["metadata"]["name"], "local-path-csi-webhook");
    assert_eq!(created["type"], "kubernetes.io/tls");
    assert_eq!(created["metadata"]["labels"][MANAGED_BY], "local-path-csi-controller");
    let text = |key: &str| created["stringData"][key].as_str().unwrap().to_string();
    let made = tls::ServerCertificate { authority: text("ca.crt"), certificate: text("tls.crt"), key: text("tls.key") };
    made.verify(HOST, rustls::pki_types::UnixTime::now()).expect("the API server takes it for the webhook");
    made.server_config().expect("the key is the one of the certificate");
    assert_eq!(server.trusted().as_deref(), Some(made.authority.as_str()));
}

#[tokio::test]
async fn configuration_is_applied_as_the_controller_and_only_in_the_field_it_owns() {
    let server = server(None);
    registration(server.clone()).await.register().await.unwrap();
    let written = server.written();
    let (_, path, applied) = written.last().unwrap();
    assert_eq!(path, CONFIGURATION);
    let query = server.applied_with.lock().unwrap()[0].clone();
    assert!(query.contains("fieldManager=local-path-csi-controller"), "{query}");
    assert!(query.contains("force=true"), "{query}");
    let webhook = applied["webhooks"][0].as_object().unwrap();
    assert_eq!(webhook.keys().collect::<Vec<_>>(), ["clientConfig", "name"], "{applied}");
    assert_eq!(webhook["clientConfig"].as_object().unwrap().keys().collect::<Vec<_>>(), ["caBundle"]);
}

#[tokio::test]
async fn secret_of_somebody_else_is_served_as_it_is_when_its_certificate_is_good() {
    let (theirs, issued) = secret(HOST, false);
    let server = server(Some(theirs));
    let registration = registration(server.clone()).await;
    registration.register().await.unwrap();
    assert_eq!(methods(&server), [Method::PATCH], "the Secret is not written");
    assert_eq!(server.trusted(), Some(issued.authority));
    assert_eq!(registration.certificate().await.unwrap().certificate, issued.certificate);
}

#[tokio::test]
async fn secret_of_somebody_else_with_a_certificate_of_no_use_stops_the_controller() {
    // Issued for another name.
    let (other_name, _) = secret("another.local-path-csi.svc", false);
    // No authority to tell the API server about.
    let (mut no_authority, _) = secret(HOST, false);
    no_authority["data"].as_object_mut().unwrap().remove("ca.crt");
    // The key of another certificate.
    let (mut other_key, _) = secret(HOST, false);
    other_key["data"]["tls.key"] = secret(HOST, false).0["data"]["tls.key"].clone();
    for theirs in [other_name, no_authority, other_key] {
        let server = server(Some(theirs.clone()));
        let error = registration(server.clone()).await.register().await.expect_err("no registration");
        assert!(error.to_string().contains("was not made by the controller"), "{error}");
        assert!(server.written().is_empty(), "nothing is written: {:?}", server.written());
        assert_eq!(*server.secret.lock().unwrap(), Some(theirs));
    }
}

#[tokio::test]
async fn secret_the_controller_made_is_kept_while_its_certificate_is_good() {
    let (ours, issued) = secret(HOST, true);
    let server = server(Some(ours));
    registration(server.clone()).await.register().await.unwrap();
    assert_eq!(methods(&server), [Method::PATCH], "the Secret is not written");
    assert_eq!(server.trusted(), Some(issued.authority));
}

#[tokio::test]
async fn secret_the_controller_made_gets_a_new_certificate_when_the_old_one_is_of_no_use() {
    let (ours, old) = secret("another.local-path-csi.svc", true);
    let server = server(Some(ours));
    let registration = registration(server.clone()).await;
    registration.register().await.unwrap();

    let written = server.written();
    assert_eq!(methods(&server), [Method::PUT, Method::PATCH]);
    let (_, path, replaced) = &written[0];
    assert_eq!(path, SECRET);
    assert_eq!(replaced["metadata"]["resourceVersion"], "4", "replaced as it was read");
    assert_eq!(replaced["metadata"]["labels"][MANAGED_BY], "local-path-csi-controller");
    let new = registration.certificate().await.unwrap();
    assert_ne!(new.certificate, old.certificate);
    new.verify(HOST, rustls::pki_types::UnixTime::now()).unwrap();
    assert_eq!(server.trusted(), Some(new.authority));
}

#[tokio::test]
async fn replica_that_loses_the_race_for_the_secret_serves_what_the_winner_wrote() {
    // The race to create it, and the race to replace one of no use.
    for stale in [None, Some(secret("another.local-path-csi.svc", true).0)] {
        let (winner, issued) = secret(HOST, true);
        let server = server(stale);
        *server.rival.lock().unwrap() = Some(winner);
        let registration = registration(server.clone()).await;
        registration.register().await.unwrap();
        assert_eq!(server.trusted(), Some(issued.authority.clone()), "all replicas serve one certificate");
        assert_eq!(registration.certificate().await.unwrap().certificate, issued.certificate);
        assert_eq!(server.written().len(), 2, "one write of the Secret, lost, and the apply: {:?}", methods(&server));
    }
}

#[tokio::test]
async fn replica_that_loses_the_race_to_a_certificate_of_no_use_stops() {
    let (winner, _) = secret("another.local-path-csi.svc", true);
    let server = server(None);
    *server.rival.lock().unwrap() = Some(winner);
    let error = registration(server.clone()).await.register().await.expect_err("no registration");
    assert!(error.to_string().contains("was written meanwhile"), "{error}");
    assert_eq!(methods(&server), [Method::POST], "one write, and no other try");
}

#[tokio::test]
async fn configuration_that_cannot_be_told_the_authority_stops_the_controller() {
    // The chart has not installed it.
    let missing = server(None);
    *missing.configuration.lock().unwrap() = None;
    let error = registration(missing.clone()).await.register().await.expect_err("no registration");
    assert!(error.to_string().contains("does not exist"), "{error}");

    // The API server refuses the apply.
    let refusing = server(None);
    *refusing.forbidden.lock().unwrap() = true;
    assert!(registration(refusing.clone()).await.register().await.is_err());
    assert_eq!(methods(&refusing), [Method::POST, Method::PATCH], "one apply, and no other try");
}

#[tokio::test]
async fn webhook_that_cannot_listen_says_so_instead_of_waiting() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = taken.local_addr().unwrap();
    let registration = registration(server(None)).await;
    let store = Arc::new(app::store::KubeStore::new(registration.client.clone(), app::store::caches().0));
    let tls = tls::ServerCertificate::generate(&[HOST.to_string()]).unwrap().server_config().unwrap();
    let served = webhook::Webhook::new(store).serve(address, tls);
    let served = tokio::time::timeout(std::time::Duration::from_secs(5), served).await.expect("an answer at once");
    assert_eq!(served.unwrap_err().kind(), std::io::ErrorKind::AddrInUse);
}
