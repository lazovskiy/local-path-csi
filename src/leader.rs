//! Leader election through a `coordination.k8s.io` Lease. It follows the `leaderelection` package
//! of client-go:
//!
//! - The candidates poll the Lease every retry period.
//! - A candidate may take over a Lease whose holder has not renewed it for its lease duration. The
//!   duration is measured by the local clock, from the moment the candidate last saw the record
//!   change.
//! - A leader that fails to renew the Lease within the renew deadline gives up leadership.
//!
//! Unlike client-go there is no optimistic fast path. Every attempt reads the Lease and writes it
//! with the `resourceVersion` that it read, so a lost race ends in 409 and is retried on the next
//! tick.
//!
//! Every write of the leader carries a condition. So two replicas that both consider themselves the
//! leader for a moment do not undo each other's work. That is why a leader that has lost the Lease
//! tries to get it again and does not end the process: the process serves CSI calls as well.

use std::future::Future;
use std::time::{Duration, Instant};

use k8s_openapi::api::coordination::v1::{Lease, LeaseSpec};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{MicroTime, ObjectMeta};
use k8s_openapi::jiff::Timestamp;
use kube::Client;
use kube::api::{Api, PostParams};
use tokio::sync::watch;

/// The timings of the election. The defaults are those of client-go, as the Kubernetes controllers
/// use them.
#[derive(Clone, Debug)]
pub struct Timings {
    /// How long a candidate waits after the last change of the Lease that it has seen, before it
    /// takes the Lease over. It is written to the Lease as `leaseDurationSeconds` (whole seconds).
    pub lease_duration: Duration,
    /// How long the leader keeps trying to renew before it gives up leadership.
    pub renew_deadline: Duration,
    /// Interval between attempts.
    pub retry_period: Duration,
}

impl Default for Timings {
    fn default() -> Self {
        Timings {
            lease_duration: Duration::from_secs(15),
            renew_deadline: Duration::from_secs(10),
            retry_period: Duration::from_secs(2),
        }
    }
}

#[derive(Clone, Debug)]
pub struct LeaseRef {
    pub name: String,
    pub namespace: String,
    /// `holderIdentity` of this process.
    pub identity: String,
}

pub struct Elector {
    api: Api<Lease>,
    lease: LeaseRef,
    timings: Timings,
    /// The last Lease spec that this process has seen. `observed_at` is the moment when the process
    /// first saw the spec in this form.
    observed: Option<LeaseSpec>,
    observed_at: Instant,
}

impl Elector {
    pub fn new(client: Client, lease: LeaseRef, timings: Timings) -> Self {
        let api = Api::namespaced(client, &lease.namespace);
        Elector { api, lease, timings, observed: None, observed_at: Instant::now() }
    }

    /// Returns whether the last observed record names this process as the holder.
    pub fn is_leader(&self) -> bool {
        self.observed.as_ref().and_then(|s| s.holder_identity.as_deref()) == Some(self.lease.identity.as_str())
    }

    /// `isLeaseValid` of client-go. Returns whether the observed record has not expired by the
    /// local clock. The duration is the one that its holder wrote.
    fn observed_lease_valid(&self, now: Instant) -> bool {
        let secs = self.observed.as_ref().and_then(|s| s.lease_duration_seconds).unwrap_or(0).max(0) as u64;
        self.observed_at + Duration::from_secs(secs) > now
    }

    /// Stores a record that was read from the API server. The observation time changes only when
    /// the record has changed.
    fn observe_remote(&mut self, spec: LeaseSpec) {
        if self.observed.as_ref() != Some(&spec) {
            self.observed = Some(spec);
            self.observed_at = Instant::now();
        }
    }

    /// Stores a record that this process has just written.
    fn observe_own(&mut self, spec: LeaseSpec) {
        self.observed = Some(spec);
        self.observed_at = Instant::now();
    }

    fn lease(&self, resource_version: Option<String>, spec: LeaseSpec) -> Lease {
        Lease {
            metadata: ObjectMeta {
                name: Some(self.lease.name.clone()),
                namespace: Some(self.lease.namespace.clone()),
                resource_version,
                ..Default::default()
            },
            spec: Some(spec),
        }
    }

    /// `tryAcquireOrRenew` of client-go. Makes one attempt and returns `true` when this process
    /// holds the Lease after it.
    pub async fn try_acquire_or_renew(&mut self) -> bool {
        let name = self.lease.name.clone();
        let now = MicroTime(Timestamp::now());
        let mut desired = LeaseSpec {
            holder_identity: Some(self.lease.identity.clone()),
            lease_duration_seconds: Some(self.timings.lease_duration.as_secs().min(i32::MAX as u64) as i32),
            acquire_time: Some(now.clone()),
            renew_time: Some(now),
            lease_transitions: Some(0),
            ..Default::default()
        };
        let current = match self.api.get(&name).await {
            Ok(lease) => lease,
            Err(kube::Error::Api(status)) if status.is_not_found() => {
                return match self.api.create(&PostParams::default(), &self.lease(None, desired.clone())).await {
                    Ok(_) => {
                        self.observe_own(desired);
                        true
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, "creating the lease failed");
                        false
                    }
                };
            }
            Err(e) => {
                tracing::warn!(error = %e, "reading the lease failed");
                return false;
            }
        };
        let spec = current.spec.unwrap_or_default();
        self.observe_remote(spec.clone());
        let held = spec.holder_identity.as_deref().is_some_and(|holder| !holder.is_empty());
        if held && !self.is_leader() && self.observed_lease_valid(Instant::now()) {
            let holder = spec.holder_identity.as_deref().unwrap_or_default();
            tracing::debug!(holder, "lease is held and has not expired");
            return false;
        }
        if self.is_leader() {
            desired.acquire_time = spec.acquire_time;
            desired.lease_transitions = spec.lease_transitions;
        } else {
            desired.lease_transitions = Some(spec.lease_transitions.unwrap_or(0).saturating_add(1));
        }
        let lease = self.lease(current.metadata.resource_version, desired.clone());
        match self.api.replace(&name, &PostParams::default(), &lease).await {
            Ok(_) => {
                self.observe_own(desired);
                true
            }
            Err(e) => {
                tracing::warn!(error = %e, "updating the lease failed");
                false
            }
        }
    }

    /// `release` of client-go. A leader that stops writes the Lease without a holder. The next
    /// candidate then gets the Lease at its next attempt, and not a lease duration later. A Lease
    /// that names another holder by now is not changed.
    pub async fn release(&mut self) {
        if !self.is_leader() {
            return;
        }
        let name = self.lease.name.clone();
        let current = match self.api.get(&name).await {
            Ok(lease) => lease,
            Err(e) => {
                tracing::warn!(error = %e, "reading the lease to give it up failed");
                return;
            }
        };
        let spec = current.spec.unwrap_or_default();
        if spec.holder_identity.as_deref() != Some(self.lease.identity.as_str()) {
            return;
        }
        let now = MicroTime(Timestamp::now());
        let released = LeaseSpec {
            holder_identity: Some(String::new()),
            lease_duration_seconds: Some(1),
            acquire_time: Some(now.clone()),
            renew_time: Some(now),
            lease_transitions: spec.lease_transitions,
            ..Default::default()
        };
        let lease = self.lease(current.metadata.resource_version, released.clone());
        match self.api.replace(&name, &PostParams::default(), &lease).await {
            Ok(_) => self.observe_own(released),
            Err(e) => tracing::warn!(error = %e, "giving the lease up failed"),
        }
    }
}

/// Tries to get and keep the Lease until `stopping` completes. `leading` is `true` while this
/// process holds the Lease: from the attempt that got it until an attempt that comes a renew
/// deadline after the last successful renewal. A leader that is told to stop releases the Lease
/// before this function returns.
pub async fn run(
    client: Client,
    lease: LeaseRef,
    timings: Timings,
    leading: watch::Sender<bool>,
    stopping: impl Future<Output = ()>,
) {
    let mut elector = Elector::new(client, lease.clone(), timings.clone());
    let mut tick = tokio::time::interval(timings.retry_period);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut stopping = std::pin::pin!(stopping);
    loop {
        loop {
            tokio::select! {
                _ = &mut stopping => return,
                _ = tick.tick() => {}
            }
            let attempt = tokio::time::timeout(timings.renew_deadline, elector.try_acquire_or_renew());
            if matches!(attempt.await, Ok(true)) {
                break;
            }
        }
        tracing::info!(lease = %lease.name, namespace = %lease.namespace, identity = %lease.identity, "became leader");
        leading.send_replace(true);
        let mut renewed = Instant::now();
        loop {
            tokio::select! {
                _ = &mut stopping => {
                    leading.send_replace(false);
                    elector.release().await;
                    return;
                }
                _ = tick.tick() => {}
            }
            // While the deadline has not passed, one attempt may take the rest of it, and no
            // longer.
            let remaining = timings.renew_deadline.saturating_sub(renewed.elapsed());
            if !remaining.is_zero()
                && matches!(tokio::time::timeout(remaining, elector.try_acquire_or_renew()).await, Ok(true))
            {
                renewed = Instant::now();
                continue;
            }
            if renewed.elapsed() >= timings.renew_deadline {
                tracing::error!(lease = %lease.name, identity = %lease.identity, "failed to renew the lease within the renew deadline: standing for it again");
                leading.send_replace(false);
                break;
            }
        }
    }
}
