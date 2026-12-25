//! Tests of leader election against a mock API server that serves one Lease. The cases: the Lease
//! does not exist; another holder keeps renewing it; the Lease has expired; the leader loses
//! leadership and gets it back; the candidate loses a race for the Lease; the leader stops.
//!
//! The expected behaviour is the behaviour of the `leaderelection` package of client-go. The
//! timings are the defaults of that package, scaled down (the defaults: lease duration 15 s, renew
//! deadline 10 s, retry period 2 s).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{Method, StatusCode, Uri, header};
use axum::response::IntoResponse;
use local_path_csi as app;

use app::leader;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::watch;

/// The path of the Lease collection (for POST) and the path of the named Lease (for GET and PUT).
const LEASES_PATH: &str = "/apis/coordination.k8s.io/v1/namespaces/ns/leases";
const LEASE_PATH: &str = "/apis/coordination.k8s.io/v1/namespaces/ns/leases/local-path-csi-controller";

fn timings() -> leader::Timings {
    leader::Timings {
        lease_duration: Duration::from_secs(1),
        renew_deadline: Duration::from_millis(600),
        retry_period: Duration::from_millis(100),
    }
}

fn lease_ref(identity: &str) -> leader::LeaseRef {
    leader::LeaseRef { name: "local-path-csi-controller".into(), namespace: "ns".into(), identity: identity.into() }
}

/// One Lease that is kept in memory. GET, POST and PUT behave as they do in the API server.
#[derive(Default)]
struct MockLease {
    lease: Mutex<Option<Value>>,
    rv: AtomicU64,
    /// The `(method, status)` of every request.
    log: Mutex<Vec<(Method, StatusCode)>>,
    /// While this is set, every PUT fails with this status.
    fail_put: Mutex<Option<StatusCode>>,
    /// When true, the next PUT gets 409 Conflict, whatever its resourceVersion is.
    conflict_once: Mutex<bool>,
}

impl MockLease {
    /// Writes the Lease as another process would write it through the API server, so the
    /// resourceVersion increases.
    fn set(&self, holder: &str, renew_time: &str, lease_duration: i64, transitions: i64) {
        let rv = self.rv.fetch_add(1, Ordering::SeqCst) + 1;
        *self.lease.lock().unwrap() = Some(json!({
            "apiVersion": "coordination.k8s.io/v1", "kind": "Lease",
            "metadata": {"name": "local-path-csi-controller", "namespace": "ns", "resourceVersion": rv.to_string()},
            "spec": {"holderIdentity": holder, "leaseDurationSeconds": lease_duration, "acquireTime": renew_time,
                     "renewTime": renew_time, "leaseTransitions": transitions}
        }));
    }

    fn spec(&self) -> Value {
        self.lease.lock().unwrap().as_ref().map(|l| l["spec"].clone()).unwrap_or(Value::Null)
    }

    fn writes(&self) -> Vec<(Method, StatusCode)> {
        self.log.lock().unwrap().iter().filter(|(m, _)| *m != Method::GET).cloned().collect()
    }

    fn status(code: u16, reason: &str) -> (StatusCode, Value) {
        (
            StatusCode::from_u16(code).unwrap(),
            json!({"kind": "Status", "apiVersion": "v1", "metadata": {}, "status": "Failure", "reason": reason, "code": code}),
        )
    }

    fn handle(&self, method: &Method, body: &[u8]) -> (StatusCode, Value) {
        let mut lease = self.lease.lock().unwrap();
        match *method {
            Method::GET => match lease.as_ref() {
                Some(l) => (StatusCode::OK, l.clone()),
                None => Self::status(404, "NotFound"),
            },
            Method::POST => {
                if lease.is_some() {
                    return Self::status(409, "AlreadyExists");
                }
                let mut obj: Value = serde_json::from_slice(body).unwrap();
                let rv = self.rv.fetch_add(1, Ordering::SeqCst) + 1;
                obj["metadata"]["resourceVersion"] = Value::String(rv.to_string());
                *lease = Some(obj.clone());
                (StatusCode::CREATED, obj)
            }
            Method::PUT => {
                if let Some(code) = *self.fail_put.lock().unwrap() {
                    return Self::status(code.as_u16(), "InternalError");
                }
                if std::mem::take(&mut *self.conflict_once.lock().unwrap()) {
                    return Self::status(409, "Conflict");
                }
                let Some(cur) = lease.as_ref() else { return Self::status(404, "NotFound") };
                let mut obj: Value = serde_json::from_slice(body).unwrap();
                if obj["metadata"]["resourceVersion"] != cur["metadata"]["resourceVersion"] {
                    return Self::status(409, "Conflict");
                }
                let rv = self.rv.fetch_add(1, Ordering::SeqCst) + 1;
                obj["metadata"]["resourceVersion"] = Value::String(rv.to_string());
                *lease = Some(obj.clone());
                (StatusCode::OK, obj)
            }
            _ => Self::status(405, "MethodNotAllowed"),
        }
    }
}

async fn answer(State(mock): State<Arc<MockLease>>, method: Method, uri: Uri, body: Bytes) -> impl IntoResponse {
    let path = uri.path();
    let routed = (method == Method::POST && path == LEASES_PATH) || (method != Method::POST && path == LEASE_PATH);
    let (status, value) = if routed { mock.handle(&method, &body) } else { MockLease::status(404, "NotFound") };
    mock.log.lock().unwrap().push((method, status));
    (status, [(header::CONTENT_TYPE, "application/json")], value.to_string())
}

async fn serve(mock: Arc<MockLease>) -> kube::Client {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = Router::new().fallback(answer).with_state(mock);
    tokio::spawn(async move { axum::serve(listener, router).await });
    kube::Client::try_from(kube::Config::new(format!("http://{addr}").parse().unwrap())).unwrap()
}

fn now_micro() -> String {
    k8s_openapi::jiff::fmt::strtime::format("%Y-%m-%dT%H:%M:%S%.6fZ", k8s_openapi::jiff::Timestamp::now()).unwrap()
}

/// Polls `cond` until it returns true or `timeout` passes. Returns the last result of `cond`.
async fn wait_for(timeout: Duration, mut cond: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if cond() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    cond()
}

/// Starts a candidate that never gets the signal to stop.
fn candidate(client: kube::Client, identity: &str, timings: leader::Timings, leading: watch::Sender<bool>) {
    tokio::spawn(leader::run(client, lease_ref(identity), timings, leading, std::future::pending()));
}

async fn leads(leading: &mut watch::Receiver<bool>) {
    tokio::time::timeout(Duration::from_secs(5), leading.wait_for(|leads| *leads))
        .await
        .expect("became leader")
        .unwrap();
}

// The Lease does not exist. The candidate creates it with itself as the holder, with the current
// time as acquireTime and with zero transitions, and becomes the leader immediately.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn creates_missing_lease_and_leads() {
    let mock = Arc::new(MockLease::default());
    let client = serve(mock.clone()).await;
    let (tx, mut rx) = watch::channel(false);
    candidate(client, "a", timings(), tx);

    leads(&mut rx).await;
    let spec = mock.spec();
    assert_eq!(spec["holderIdentity"], "a");
    assert_eq!(spec["leaseDurationSeconds"], 1);
    assert_eq!(spec["leaseTransitions"], 0);
    assert_eq!(spec["acquireTime"], spec["renewTime"]);
    assert_eq!(mock.writes()[0], (Method::POST, StatusCode::CREATED));
    // The leader keeps renewing the Lease: renewTime changes, acquireTime and leaseTransitions do
    // not.
    let acquired = spec["acquireTime"].clone();
    let renew = spec["renewTime"].clone();
    assert!(wait_for(Duration::from_secs(2), || mock.spec()["renewTime"] != renew).await, "no renewal");
    assert_eq!(mock.spec()["acquireTime"], acquired);
    assert_eq!(mock.spec()["leaseTransitions"], 0);
    assert!(*rx.borrow());
}

// Another holder keeps renewing its Lease. The candidate waits and never writes the Lease.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_lease_of_another_holder_is_respected() {
    let mock = Arc::new(MockLease::default());
    mock.set("b", &now_micro(), 1, 3);
    let client = serve(mock.clone()).await;
    let (tx, rx) = watch::channel(false);
    candidate(client, "a", timings(), tx);
    // The other holder renews every 300 ms, well within its lease duration of 1 s.
    let renewer = mock.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(300)).await;
            renewer.set("b", &now_micro(), 1, 3);
        }
    });

    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(!*rx.borrow());
    assert_eq!(mock.spec()["holderIdentity"], "b");
    assert!(mock.writes().is_empty(), "the candidate wrote the lease: {:?}", mock.writes());
    assert!(mock.log.lock().unwrap().len() >= 10, "the candidate keeps polling");
}

// The holder has stopped renewing its Lease. The candidate takes the Lease over only after one
// lease duration has passed on its own clock since it first saw the record, even when renewTime is
// very old. The takeover sets acquireTime and increases leaseTransitions.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expired_lease_is_taken_over_after_local_observation() {
    let mock = Arc::new(MockLease::default());
    mock.set("b", "2020-01-01T00:00:00.000000Z", 1, 3);
    let client = serve(mock.clone()).await;
    let (tx, mut rx) = watch::channel(false);
    let started = Instant::now();
    candidate(client, "a", timings(), tx);

    leads(&mut rx).await;
    assert!(
        started.elapsed() >= Duration::from_secs(1),
        "took over before the lease duration: {:?}",
        started.elapsed()
    );
    let spec = mock.spec();
    assert_eq!(spec["holderIdentity"], "a");
    assert_eq!(spec["leaseTransitions"], 4);
    assert_ne!(spec["acquireTime"], "2020-01-01T00:00:00.000000Z");
    assert_eq!(spec["acquireTime"], spec["renewTime"]);
    assert_eq!(mock.writes()[0], (Method::PUT, StatusCode::OK));
}

// Every PUT fails, so the leader cannot renew the Lease. When the renew deadline has passed, the
// leader reports that it no longer leads: not before the deadline and not much after it. The
// process keeps running, because it also serves CSI calls, and it becomes the leader again when the
// Lease can be written.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn leadership_that_cannot_be_renewed_is_lost_and_won_back() {
    let mock = Arc::new(MockLease::default());
    let client = serve(mock.clone()).await;
    let (tx, mut rx) = watch::channel(false);
    let t = timings();
    candidate(client, "a", t.clone(), tx);
    leads(&mut rx).await;

    *mock.fail_put.lock().unwrap() = Some(StatusCode::INTERNAL_SERVER_ERROR);
    let failing_since = Instant::now();
    tokio::time::timeout(Duration::from_secs(5), rx.wait_for(|leads| !*leads)).await.expect("lost").unwrap();
    let took = failing_since.elapsed();
    assert!(took >= t.renew_deadline - t.retry_period, "gave up too early: {took:?}");
    assert!(took <= t.renew_deadline + 2 * t.retry_period + Duration::from_millis(100), "gave up too late: {took:?}");
    assert!(mock.writes().contains(&(Method::PUT, StatusCode::INTERNAL_SERVER_ERROR)));

    *mock.fail_put.lock().unwrap() = None;
    leads(&mut rx).await;
    assert_eq!(mock.spec()["holderIdentity"], "a");
}

// The candidate loses a race: the PUT of the takeover gets 409. The candidate is not the leader
// after that attempt, and it tries again on the next one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn conflict_is_retried_on_the_next_attempt() {
    let mock = Arc::new(MockLease::default());
    mock.set("", "2020-01-01T00:00:00.000000Z", 1, 0);
    *mock.conflict_once.lock().unwrap() = true;
    let client = serve(mock.clone()).await;
    let (tx, mut rx) = watch::channel(false);
    candidate(client, "a", timings(), tx);

    leads(&mut rx).await;
    let writes = mock.writes();
    assert_eq!(writes[0], (Method::PUT, StatusCode::CONFLICT));
    assert_eq!(writes[1], (Method::PUT, StatusCode::OK));
    assert_eq!(mock.spec()["holderIdentity"], "a");
    assert_eq!(mock.spec()["leaseTransitions"], 1);
}

// A leader that gets the signal to stop releases the Lease. The next candidate gets the Lease
// immediately. It does not wait for the lease duration, as it has to for a holder that stopped
// renewing without a release.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn leader_that_stops_hands_the_lease_to_the_next_at_once() {
    let mock = Arc::new(MockLease::default());
    let client = serve(mock.clone()).await;
    let long = leader::Timings { lease_duration: Duration::from_secs(5), ..timings() };
    let (tx, mut rx) = watch::channel(false);
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let leader = tokio::spawn(leader::run(client.clone(), lease_ref("a"), long.clone(), tx, async move {
        let _ = stopped.await;
    }));
    leads(&mut rx).await;

    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), leader).await.expect("the leader has stopped").unwrap();
    assert!(!*rx.borrow());
    assert_eq!(mock.spec()["holderIdentity"], "", "the lease names no holder");

    let (tx, mut next) = watch::channel(false);
    let released = Instant::now();
    candidate(client, "b", long, tx);
    leads(&mut next).await;
    assert!(released.elapsed() < Duration::from_secs(2), "waited for the lease to expire: {:?}", released.elapsed());
    assert_eq!(mock.spec()["holderIdentity"], "b");
    assert_eq!(mock.spec()["leaseTransitions"], 1);
}

// A candidate that gets the signal to stop before it becomes the leader does not change the Lease
// of the other holder.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn candidate_that_stops_does_not_touch_the_lease_of_another() {
    let mock = Arc::new(MockLease::default());
    mock.set("b", &now_micro(), 5, 3);
    let client = serve(mock.clone()).await;
    let (tx, _rx) = watch::channel(false);
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let standby = tokio::spawn(leader::run(client, lease_ref("a"), timings(), tx, async move {
        let _ = stopped.await;
    }));
    tokio::time::sleep(Duration::from_millis(400)).await;
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), standby).await.expect("the candidate has stopped").unwrap();
    assert_eq!(mock.spec()["holderIdentity"], "b");
    assert!(mock.writes().is_empty(), "{:?}", mock.writes());
}
