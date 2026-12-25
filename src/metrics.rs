//! Metrics of the driver, in the Prometheus text format. Nothing is cached: every scrape builds the
//! page from the disk (agent) or from the custom resources (controller).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::{api, compression, controller, quota};

type Labels = Vec<(&'static str, String)>;

#[derive(Default)]
struct Page(String);

impl Page {
    fn family(&mut self, name: &str, kind: &str, help: &str, samples: impl IntoIterator<Item = (Labels, u64)>) {
        let _ = writeln!(self.0, "# HELP {name} {help}\n# TYPE {name} {kind}");
        for (labels, value) in samples {
            let _ = write!(self.0, "{name}");
            for (i, (label, text)) in labels.iter().enumerate() {
                let escaped = text.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n");
                let _ = write!(self.0, "{}{label}=\"{escaped}\"", if i == 0 { '{' } else { ',' });
            }
            let _ = writeln!(self.0, "{} {value}", if labels.is_empty() { "" } else { "}" });
        }
    }
}

/// A volume directory as the agent finds it on the disk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeSample {
    pub pool: String,
    pub volume: String,
    /// The claim of the volume (namespace and name), from its passport.
    pub claim: Option<(String, String)>,
    pub size_bytes: u64,
    pub inode_limit: u64,
    /// `None` in a pool without quota.
    pub usage: Option<quota::Usage>,
}

/// The trash of a pool.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrashSample {
    pub pool: String,
    pub volumes: u64,
    /// `None` in a pool without quota.
    pub bytes: Option<u64>,
}

/// A pool that reports how full its metadata is: a thin pool of LVM.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FillSample {
    pub pool: String,
    pub metadata_bytes: u64,
    pub metadata_available_bytes: u64,
    /// How many volumes have snapshots. The agent makes snapshots for copies to other nodes. `None`
    /// when the pool could not be asked.
    pub snapshotted_volumes: Option<u64>,
}

/// The moment when the agent last finished a pass over its volumes. Until the first pass finishes,
/// it is the moment when the agent started.
pub struct LastPass(Mutex<Instant>);

impl Default for LastPass {
    fn default() -> Self {
        Self(Mutex::new(Instant::now()))
    }
}

impl LastPass {
    /// Records that a pass has just finished.
    pub fn mark(&self) {
        self.set(Instant::now());
    }

    pub fn set(&self, at: Instant) {
        *self.0.lock().unwrap() = at;
    }

    /// Returns how long ago the last pass finished, by a monotonic clock. A wall-clock time would
    /// have to be compared with the clock of whoever reads the metric.
    pub fn ago(&self) -> Duration {
        self.0.lock().unwrap().elapsed()
    }
}

/// Counters of what the agent has done since it started.
#[derive(Default)]
pub struct AgentCounters {
    pub last_pass: LastPass,
    pub reconcile_errors: AtomicU64,
    pub report_errors: AtomicU64,
    pub removed: AtomicU64,
    pub trashed: AtomicU64,
    pub purged: AtomicU64,
    pub restored: AtomicU64,
    /// Copies that became volumes of this node.
    pub accepted: AtomicU64,
    /// Volumes that are being received right now, including the ones that wait for their turn.
    pub transfers_running: AtomicU64,
    pub transfers_completed: AtomicU64,
    /// Failed attempts. Each one is retried.
    pub transfers_failed: AtomicU64,
    /// Sum of the seconds between the moment a volume started to move to this node and the moment
    /// its copy was complete.
    pub transfer_seconds: AtomicU64,
    /// Sum of the bytes of the complete copies. Pools without quota add nothing.
    pub transfer_bytes: AtomicU64,
    /// The bytes that came through the network for each volume that this node has fetched.
    transfer_traffic: Mutex<BTreeMap<String, Arc<compression::Traffic>>>,
}

impl AgentCounters {
    /// Returns the traffic counters of `volume`. Every attempt to fetch the volume adds to the same
    /// counters.
    pub fn traffic(&self, volume: &str) -> Arc<compression::Traffic> {
        self.transfer_traffic.lock().unwrap().entry(volume.to_string()).or_default().clone()
    }

    /// Drops the traffic counters of the volumes for which `keep` returns `false`. A volume that
    /// was deleted or has moved on to another node must not stay on the metrics page for the whole
    /// life of the agent.
    pub fn retain_traffic(&self, keep: impl Fn(&str) -> bool) {
        self.transfer_traffic.lock().unwrap().retain(|volume, _| keep(volume));
    }
}

pub fn count(counter: &AtomicU64) {
    counter.fetch_add(1, Ordering::Relaxed);
}

fn state_name(state: api::PoolState) -> &'static str {
    match state {
        api::PoolState::Ready => "Ready",
        api::PoolState::Missing => "Missing",
        api::PoolState::NotMountpoint => "NotMountpoint",
        api::PoolState::NoQuota => "NoQuota",
        api::PoolState::Unusable => "Unusable",
        api::PoolState::Unknown => "Unknown",
    }
}

/// Builds the metrics page of an agent.
pub fn agent(
    node: &str,
    pools: &[api::PoolStatus],
    volumes: &[VolumeSample],
    trash: &[TrashSample],
    counters: &AgentCounters,
) -> String {
    let mut page = Page::default();
    let pool = |p: &api::PoolStatus| -> Labels { vec![("node", node.to_string()), ("pool", p.name.clone())] };
    page.family(
        "local_path_csi_pool_ready",
        "gauge",
        "1 when the pool passed its checks and holds volumes; the label state names the reason otherwise.",
        pools.iter().map(|p| {
            let mut labels = pool(p);
            labels.push(("state", state_name(p.state).to_string()));
            (labels, u64::from(p.state == api::PoolState::Ready))
        }),
    );
    page.family(
        "local_path_csi_pool_capacity_bytes",
        "gauge",
        "Size of the filesystem of the pool.",
        pools.iter().map(|p| (pool(p), p.capacity_bytes)),
    );
    page.family(
        "local_path_csi_pool_allocatable_bytes",
        "gauge",
        "What volume sizes may add up to: the size of the filesystem times the overcommit ratio; 0 for a thin pool of LVM that is full.",
        pools.iter().map(|p| (pool(p), p.allocatable_bytes)),
    );
    page.family(
        "local_path_csi_pool_available_bytes",
        "gauge",
        "Free space of the filesystem of the pool.",
        pools.iter().map(|p| (pool(p), p.available_bytes)),
    );
    let trashed = |t: &TrashSample| -> Labels { vec![("node", node.to_string()), ("pool", t.pool.clone())] };
    page.family(
        "local_path_csi_pool_trash_volumes",
        "gauge",
        "Removed volumes kept in the trash of the pool.",
        trash.iter().map(|t| (trashed(t), t.volumes)),
    );
    page.family(
        "local_path_csi_pool_trash_bytes",
        "gauge",
        "Space the trash of the pool occupies; absent for a pool without quota.",
        trash.iter().filter_map(|t| Some((trashed(t), t.bytes?))),
    );

    let volume = |v: &VolumeSample| -> Labels {
        let (namespace, claim) = v.claim.clone().unwrap_or_default();
        vec![
            ("node", node.to_string()),
            ("pool", v.pool.clone()),
            ("persistentvolume", v.volume.clone()),
            ("namespace", namespace),
            ("persistentvolumeclaim", claim),
        ]
    };
    page.family(
        "local_path_csi_volume_size_bytes",
        "gauge",
        "Size of the volume: its quota limit, or its reservation in a pool without quota.",
        volumes.iter().map(|v| (volume(v), v.size_bytes)),
    );
    page.family(
        "local_path_csi_volume_used_bytes",
        "gauge",
        "Space the volume occupies, from its quota; absent in a pool without quota.",
        volumes.iter().filter_map(|v| Some((volume(v), v.usage?.used_bytes))),
    );
    page.family(
        "local_path_csi_volume_inodes_used",
        "gauge",
        "Files and directories of the volume, from its quota; absent in a pool without quota.",
        volumes.iter().filter_map(|v| Some((volume(v), v.usage?.used_inodes))),
    );
    page.family(
        "local_path_csi_volume_inodes_limit",
        "gauge",
        "Limit on the files and directories of the volume; absent when there is none.",
        volumes.iter().filter(|v| v.inode_limit > 0).map(|v| (volume(v), v.inode_limit)),
    );

    let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
    let labelled = |label: &'static str, value: &str, counter: &AtomicU64| -> (Labels, u64) {
        (vec![("node", node.to_string()), (label, value.to_string())], load(counter))
    };
    page.family(
        "local_path_csi_agent_seconds_since_last_pass",
        "gauge",
        "Seconds since the agent went over the volumes of its node to the end, which it does at least every 30 seconds; counted from its start until it has.",
        [(vec![("node", node.to_string())], counters.last_pass.ago().as_secs())],
    );
    page.family(
        "local_path_csi_agent_errors_total",
        "counter",
        "Failures of the agent: reconcile is bringing a volume directory to its LocalPathVolume, report is writing the LocalPathNode.",
        [labelled("operation", "reconcile", &counters.reconcile_errors), labelled("operation", "report", &counters.report_errors)],
    );
    page.family(
        "local_path_csi_agent_volumes_total",
        "counter",
        "Volume directories the agent removed, moved to the trash, purged from the trash, or brought back as volumes.",
        [
            labelled("action", "removed", &counters.removed),
            labelled("action", "trashed", &counters.trashed),
            labelled("action", "purged", &counters.purged),
            labelled("action", "restored", &counters.restored),
            labelled("action", "received", &counters.accepted),
        ],
    );
    let plain = |counter: &AtomicU64| -> [(Labels, u64); 1] { [(vec![("node", node.to_string())], load(counter))] };
    page.family(
        "local_path_csi_transfers_running",
        "gauge",
        "Volumes the node is receiving from other nodes right now, the ones that wait for their turn included.",
        plain(&counters.transfers_running),
    );
    page.family(
        "local_path_csi_transfers_total",
        "counter",
        "Volumes the node has received (completed) and attempts that failed and were tried again (failed).",
        [
            labelled("result", "completed", &counters.transfers_completed),
            labelled("result", "failed", &counters.transfers_failed),
        ],
    );
    page.family(
        "local_path_csi_transfer_seconds_total",
        "counter",
        "Time the received volumes took, from the moment a volume was sent to the node to its complete copy.",
        plain(&counters.transfer_seconds),
    );
    page.family(
        "local_path_csi_transfer_received_bytes_total",
        "counter",
        "Size of the received volumes; pools without quota add nothing.",
        plain(&counters.transfer_bytes),
    );
    let traffic: Vec<(Labels, (u64, u64))> = {
        let traffic = counters.transfer_traffic.lock().unwrap();
        let labels = |volume: &String| vec![("node", node.to_string()), ("persistentvolume", volume.clone())];
        traffic.iter().map(|(volume, traffic)| (labels(volume), traffic.totals())).collect()
    };
    page.family(
        "local_path_csi_transfer_uncompressed_bytes_total",
        "counter",
        "Bytes rsync sent to the node for the volume: what its copies would have taken of the network without compression.",
        traffic.iter().map(|(labels, (uncompressed, _))| (labels.clone(), *uncompressed)),
    );
    page.family(
        "local_path_csi_transfer_compressed_bytes_total",
        "counter",
        "Bytes that crossed the network to the node for the volume; the same as uncompressed when compression is off.",
        traffic.iter().map(|(labels, (_, compressed))| (labels.clone(), *compressed)),
    );
    page.0
}

/// Builds the metrics page of the controller: the cluster-wide view, from the custom resources.
pub fn controller(
    volumes: &[api::LocalPathVolume],
    nodes: &[api::LocalPathNode],
    operations: &[api::LocalCSIAgentOperation],
    unix_now: u64,
    agent_timeout_seconds: u64,
) -> String {
    let mut page = Page::default();

    let mut counts: BTreeMap<(String, String, &str, String), u64> = BTreeMap::new();
    for volume in volumes {
        let mobility = match volume.spec.mobility {
            api::Mobility::Pinned => "Pinned",
            api::Mobility::Floating => "Floating",
        };
        let phase = volume.phase().map(|p| format!("{p:?}")).unwrap_or_else(|| "Pending".into());
        *counts
            .entry((volume.data_node().to_string(), volume.data_pool().to_string(), mobility, phase))
            .or_default() += 1;
    }
    page.family(
        "local_path_csi_volumes",
        "gauge",
        "Volumes by the node that holds their data, pool, mobility and phase.",
        counts.iter().map(|((node, pool, mobility, phase), n)| {
            let labels: Labels = vec![
                ("node", node.clone()),
                ("pool", pool.clone()),
                ("mobility", mobility.to_string()),
                ("phase", phase.clone()),
            ];
            (labels, *n)
        }),
    );

    // List every node that reports, and every node that holds volumes, whether it reports or not.
    let reports: BTreeMap<&str, &api::LocalPathNode> =
        nodes.iter().filter_map(|n| Some((n.metadata.name.as_deref()?, n))).collect();
    let mut names: BTreeSet<&str> = reports.keys().copied().collect();
    names.extend(volumes.iter().map(|v| v.data_node()));
    let age = |node: &str| reports.get(node).and_then(|n| n.status.as_ref()).and_then(|s| s.report_age(unix_now));
    let alive = |node: &str| age(node).is_some_and(|age| age <= agent_timeout_seconds);
    let node_label = |node: &str| -> Labels { vec![("node", node.to_string())] };
    page.family(
        "local_path_csi_node_agent_alive",
        "gauge",
        "1 when the agent of the node has reported within the timeout of the controller.",
        names.iter().map(|n| (node_label(n), u64::from(alive(n)))),
    );
    page.family(
        "local_path_csi_node_report_age_seconds",
        "gauge",
        "Time since the agent of the node reported; absent for a node that has never reported.",
        names.iter().filter_map(|n| Some((node_label(n), age(n)?))),
    );
    page.family(
        "local_path_csi_node_volumes_without_agent",
        "gauge",
        "Volumes whose data is on the node while its agent is not reporting: they cannot be created, resized, deleted or brought to a pod.",
        names.iter().map(|n| {
            let stranded = if alive(n) { 0 } else { volumes.iter().filter(|v| v.data_node() == *n).count() as u64 };
            (node_label(n), stranded)
        }),
    );

    let mut pools: BTreeSet<(&str, &str)> = volumes.iter().map(|v| (v.data_node(), v.data_pool())).collect();
    for (name, node) in &reports {
        pools.extend(node.status.iter().flat_map(|s| s.pools.iter()).map(|p| (*name, p.name.as_str())));
    }
    let pool_label =
        |node: &str, pool: &str| -> Labels { vec![("node", node.to_string()), ("pool", pool.to_string())] };
    page.family(
        "local_path_csi_pool_allocated_bytes",
        "gauge",
        "Sum of the sizes of the volumes of the pool, the ones on their way to the node and the ones copied there included.",
        pools.iter().map(|(node, pool)| (pool_label(node, pool), controller::taken_in_pool(volumes, operations, node, pool))),
    );
    // Returns the `Copy` operation of a migration that copies the volume to another node while its
    // pods run. `spec.node` of the volume has not changed yet, but the volume counts as moving.
    let warm = |volume: &api::LocalPathVolume| {
        operations.iter().find(|operation| operation.copies(volume) && operation.chain_open(operations.iter()))
    };
    // The volumes that are moving, each with its target node: `destination()` of the volume, or the
    // node of the `Copy` of its migration.
    let moving: Vec<(&api::LocalPathVolume, &str)> = volumes
        .iter()
        .filter_map(|v| Some((v, v.destination().or_else(|| warm(v).map(|copy| copy.spec.node.as_str()))?)))
        .collect();
    // Returns what the target node reports about its copy of the volume.
    let report = |volume: &api::LocalPathVolume| {
        let operation = match volume.destination() {
            Some(_) => operations.iter().find(|operation| operation.syncs(volume)),
            None => warm(volume),
        };
        operation.and_then(|operation| operation.status.as_ref())
    };
    let move_labels = |volume: &api::LocalPathVolume, target: &str| -> Labels {
        let claim = volume.spec.claim.as_ref();
        vec![
            ("persistentvolume", volume.metadata.name.clone().unwrap_or_default()),
            ("namespace", claim.map(|c| c.namespace.clone()).unwrap_or_default()),
            ("persistentvolumeclaim", claim.map(|c| c.name.clone()).unwrap_or_default()),
            ("source", volume.data_node().to_string()),
            ("target", target.to_string()),
        ]
    };
    page.family(
        "local_path_csi_volume_moving",
        "gauge",
        "1 for a volume on its way to another node: sent there, or copied there by a migration while its pods run; state is what the receiving node reports: Pending (nothing yet), Migrating (a migration waits for the pods to let the volume go), Queued, Copying, Copied or Failed.",
        moving.iter().map(|(volume, target)| {
            let state = report(volume).and_then(|r| r.state).map(|s| format!("{s:?}"));
            // A migration requests the last pass of the copy only after the pods have released the
            // volume. Until the target node reports, the state is `Migrating`.
            let waiting = if volume.migration(operations.iter()).is_some() { "Migrating" } else { "Pending" };
            let state = state.unwrap_or_else(|| waiting.into());
            let mut labels = move_labels(volume, target);
            labels.push(("state", state));
            (labels, 1)
        }),
    );
    page.family(
        "local_path_csi_volume_moving_received_bytes",
        "gauge",
        "What has arrived of a volume on its way to another node; absent in a pool without quota.",
        moving
            .iter()
            .filter_map(|(volume, target)| Some((move_labels(volume, target), report(volume)?.received_bytes?))),
    );
    page.family(
        "local_path_csi_pool_free_bytes",
        "gauge",
        "What new volumes and resizes may still take in the pool, as the scheduler is told: 0 for a pool that is not ready or whose agent is not reporting.",
        pools.iter().map(|(node, pool)| {
            let report = reports.get(node).copied();
            let free = controller::room_in_pool(report, volumes, operations, node, pool, unix_now, agent_timeout_seconds);
            let free = free.unwrap_or(0);
            (pool_label(node, pool), free)
        }),
    );
    page.0
}

/// Builds the part of the metrics page of an agent about the pools that report how full their
/// metadata is.
pub fn fills(node: &str, fills: &[FillSample]) -> String {
    let mut page = Page::default();
    let pool = |f: &FillSample| -> Labels { vec![("node", node.to_string()), ("pool", f.pool.clone())] };
    page.family(
        "local_path_csi_pool_metadata_capacity_bytes",
        "gauge",
        "Size of the metadata of a thin pool of LVM.",
        fills.iter().map(|f| (pool(f), f.metadata_bytes)),
    );
    page.family(
        "local_path_csi_pool_metadata_available_bytes",
        "gauge",
        "What of the metadata of a thin pool of LVM is not written.",
        fills.iter().map(|f| (pool(f), f.metadata_available_bytes)),
    );
    page.family(
        "local_path_csi_pool_snapshotted_volumes",
        "gauge",
        "Volumes of a thin pool of LVM that have snapshots, which are made for copies to other nodes.",
        fills.iter().filter_map(|f| Some((pool(f), f.snapshotted_volumes?))),
    );
    page.0
}

/// Builds the part of the metrics page of the controller about migrations.
pub fn migrations(migrations: &[api::LocalVolumeMigration]) -> String {
    let mut page = Page::default();
    let labels = |migration: &api::LocalVolumeMigration| -> Labels {
        vec![
            ("namespace", migration.metadata.namespace.clone().unwrap_or_default()),
            ("name", migration.metadata.name.clone().unwrap_or_default()),
            // The target node, or the target StorageClass when the migration names one.
            ("target", migration.spec.target_storage_class.clone().unwrap_or(migration.spec.target_node.clone())),
        ]
    };
    page.family(
        "local_path_csi_migration",
        "gauge",
        "1 for every LocalVolumeMigration, by its phase; Pending until it is admitted.",
        migrations.iter().map(|migration| {
            let phase = migration.status.as_ref().and_then(|s| s.phase);
            let mut labels = labels(migration);
            labels.push(("phase", phase.map(|p| format!("{p:?}")).unwrap_or_else(|| "Pending".into())));
            (labels, 1)
        }),
    );
    page.family(
        "local_path_csi_migration_downtime_seconds",
        "gauge",
        "Seconds from the cutover of a migration to the handover of its volumes.",
        migrations
            .iter()
            .filter_map(|migration| Some((labels(migration), migration.status.as_ref()?.downtime_seconds?))),
    );
    page.0
}

#[cfg(test)]
mod tests {
    use super::*;

    const GIB: u64 = 1 << 30;

    fn pool_status(name: &str, state: api::PoolState) -> api::PoolStatus {
        api::PoolStatus {
            name: name.into(),
            path: format!("/mnt/{name}"),
            state,
            quota: true,
            fs_type: Some("xfs".into()),
            capacity_bytes: 100 * GIB,
            allocatable_bytes: 150 * GIB,
            available_bytes: 60 * GIB,
            backend: Default::default(),
            message: None,
        }
    }

    fn has(page: &str, line: &str) {
        assert!(page.lines().any(|l| l == line), "no line {line:?} in:\n{page}");
    }

    fn lacks(page: &str, prefix: &str) {
        assert!(!page.lines().any(|l| l.starts_with(prefix)), "a line starts with {prefix:?} in:\n{page}");
    }

    #[test]
    fn agent_page_counts_the_traffic_of_each_volume_it_fetched_until_told_to_forget_it() {
        let counters = AgentCounters::default();
        counters.traffic("pv-1").uncompressed.fetch_add(3000, Ordering::Relaxed);
        counters.traffic("pv-1").compressed.fetch_add(1000, Ordering::Relaxed);
        // The next attempt to fetch the same volume adds to the same counters.
        counters.traffic("pv-1").uncompressed.fetch_add(500, Ordering::Relaxed);
        counters.traffic("pv-2").compressed.fetch_add(7, Ordering::Relaxed);
        let page = agent("n1", &[], &[], &[], &counters);
        has(&page, r#"local_path_csi_transfer_uncompressed_bytes_total{node="n1",persistentvolume="pv-1"} 3500"#);
        has(&page, r#"local_path_csi_transfer_compressed_bytes_total{node="n1",persistentvolume="pv-1"} 1000"#);
        has(&page, r#"local_path_csi_transfer_uncompressed_bytes_total{node="n1",persistentvolume="pv-2"} 0"#);
        has(&page, r#"local_path_csi_transfer_compressed_bytes_total{node="n1",persistentvolume="pv-2"} 7"#);

        counters.retain_traffic(|volume| volume == "pv-2");
        let page = agent("n1", &[], &[], &[], &counters);
        lacks(&page, r#"local_path_csi_transfer_uncompressed_bytes_total{node="n1",persistentvolume="pv-1""#);
        lacks(&page, r#"local_path_csi_transfer_compressed_bytes_total{node="n1",persistentvolume="pv-1""#);
        has(&page, r#"local_path_csi_transfer_compressed_bytes_total{node="n1",persistentvolume="pv-2"} 7"#);
    }

    #[test]
    fn agent_page_describes_pools_volumes_and_trash_of_the_node() {
        let pools = [pool_status("default", api::PoolState::Ready), pool_status("broken", api::PoolState::NoQuota)];
        let volumes = [
            VolumeSample {
                pool: "default".into(),
                volume: "pvc-1".into(),
                claim: Some(("infra".into(), "data".into())),
                size_bytes: 10 * GIB,
                inode_limit: 1000,
                usage: Some(quota::Usage {
                    limit_bytes: 10 * GIB,
                    used_bytes: 4 * GIB,
                    limit_inodes: 1000,
                    used_inodes: 37,
                }),
            },
            VolumeSample {
                pool: "plain".into(),
                volume: "pvc-2".into(),
                claim: None,
                size_bytes: GIB,
                inode_limit: 0,
                usage: None,
            },
        ];
        let trash = [
            TrashSample { pool: "default".into(), volumes: 2, bytes: Some(3 * GIB) },
            TrashSample { pool: "plain".into(), volumes: 1, bytes: None },
        ];
        let counters = AgentCounters::default();
        count(&counters.reconcile_errors);
        count(&counters.trashed);
        count(&counters.trashed);
        let page = agent("a", &pools, &volumes, &trash, &counters);

        has(&page, r#"local_path_csi_pool_ready{node="a",pool="default",state="Ready"} 1"#);
        has(&page, r#"local_path_csi_pool_ready{node="a",pool="broken",state="NoQuota"} 0"#);
        has(&page, r#"local_path_csi_pool_capacity_bytes{node="a",pool="default"} 107374182400"#);
        has(&page, r#"local_path_csi_pool_allocatable_bytes{node="a",pool="default"} 161061273600"#);
        has(&page, r#"local_path_csi_pool_available_bytes{node="a",pool="default"} 64424509440"#);
        has(&page, r#"local_path_csi_pool_trash_volumes{node="a",pool="default"} 2"#);
        has(&page, r#"local_path_csi_pool_trash_bytes{node="a",pool="default"} 3221225472"#);
        has(&page, r#"local_path_csi_pool_trash_volumes{node="a",pool="plain"} 1"#);
        lacks(&page, r#"local_path_csi_pool_trash_bytes{node="a",pool="plain"}"#);

        let pvc1 =
            r#"{node="a",pool="default",persistentvolume="pvc-1",namespace="infra",persistentvolumeclaim="data"}"#;
        has(&page, &format!("local_path_csi_volume_size_bytes{pvc1} 10737418240"));
        has(&page, &format!("local_path_csi_volume_used_bytes{pvc1} 4294967296"));
        has(&page, &format!("local_path_csi_volume_inodes_used{pvc1} 37"));
        has(&page, &format!("local_path_csi_volume_inodes_limit{pvc1} 1000"));
        // A volume without quota has a size and no measured usage. A volume without a claim has
        // empty claim labels.
        let pvc2 = r#"{node="a",pool="plain",persistentvolume="pvc-2",namespace="",persistentvolumeclaim=""}"#;
        has(&page, &format!("local_path_csi_volume_size_bytes{pvc2} 1073741824"));
        lacks(&page, &format!("local_path_csi_volume_used_bytes{pvc2}"));
        lacks(&page, &format!("local_path_csi_volume_inodes_limit{pvc2}"));

        has(&page, r#"local_path_csi_agent_errors_total{node="a",operation="reconcile"} 1"#);
        has(&page, r#"local_path_csi_agent_errors_total{node="a",operation="report"} 0"#);
        has(&page, r#"local_path_csi_agent_volumes_total{node="a",action="trashed"} 2"#);
        has(&page, "# TYPE local_path_csi_agent_volumes_total counter");
        has(&page, "# TYPE local_path_csi_volume_used_bytes gauge");
    }

    #[test]
    fn agent_page_tells_the_metadata_and_the_snapshots_of_a_thin_pool() {
        let samples = [
            FillSample {
                pool: "thin".into(),
                metadata_bytes: 16 << 20,
                metadata_available_bytes: 12 << 20,
                snapshotted_volumes: Some(2),
            },
            FillSample {
                pool: "asked-in-vain".into(),
                metadata_bytes: 4 << 20,
                metadata_available_bytes: 0,
                snapshotted_volumes: None,
            },
        ];
        let page = fills("a", &samples);
        has(&page, r#"local_path_csi_pool_metadata_capacity_bytes{node="a",pool="thin"} 16777216"#);
        has(&page, r#"local_path_csi_pool_metadata_available_bytes{node="a",pool="thin"} 12582912"#);
        has(&page, r#"local_path_csi_pool_snapshotted_volumes{node="a",pool="thin"} 2"#);
        has(&page, r#"local_path_csi_pool_metadata_available_bytes{node="a",pool="asked-in-vain"} 0"#);
        lacks(&page, r#"local_path_csi_pool_snapshotted_volumes{node="a",pool="asked-in-vain"}"#);
    }

    /// The agent reports its node separately from the passes, so a long removal does not make the
    /// node look dead. A pass that never ends is therefore visible only in this metric.
    #[test]
    fn agent_page_tells_how_long_ago_the_agent_went_over_its_volumes() {
        let counters = AgentCounters::default();
        counters.last_pass.set(Instant::now() - Duration::from_secs(100));
        let page = agent("a", &[], &[], &[], &counters);
        has(&page, r#"local_path_csi_agent_seconds_since_last_pass{node="a"} 100"#);
        has(&page, "# TYPE local_path_csi_agent_seconds_since_last_pass gauge");

        counters.last_pass.mark();
        has(&agent("a", &[], &[], &[], &counters), r#"local_path_csi_agent_seconds_since_last_pass{node="a"} 0"#);
    }

    #[test]
    fn agent_that_has_finished_no_pass_yet_counts_from_its_start() {
        let counters = AgentCounters::default();
        has(&agent("a", &[], &[], &[], &counters), r#"local_path_csi_agent_seconds_since_last_pass{node="a"} 0"#);
    }

    #[test]
    fn label_values_are_escaped() {
        let mut page = Page::default();
        page.family("m", "gauge", "h", [(vec![("l", "a\"b\\c\nd".to_string())], 1)]);
        has(&page.0, r#"m{l="a\"b\\c\nd"} 1"#);
    }

    fn volume(
        name: &str,
        node: &str,
        size: u64,
        mobility: api::Mobility,
        phase: Option<api::Phase>,
    ) -> api::LocalPathVolume {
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
            claim: Some(api::Claim { namespace: "infra".into(), name: name.into() }),
            fs_type: None,
            volume_mode: Default::default(),
            mount_options: Vec::new(),
        };
        let mut volume = api::LocalPathVolume::new(name, spec);
        volume.status = Some(api::LocalPathVolumeStatus { node: Some(node.into()), phase, ..Default::default() });
        volume
    }

    fn node(name: &str, reported_seconds_ago: Option<u64>, now: u64) -> api::LocalPathNode {
        let mut node = api::LocalPathNode::new(name, Default::default());
        node.status = Some(api::LocalPathNodeStatus {
            pools: vec![pool_status("default", api::PoolState::Ready)],
            reported_at: reported_seconds_ago.map(|ago| api::time(now - ago)),
            ..Default::default()
        });
        node
    }

    #[test]
    fn controller_page_shows_what_the_scheduler_is_told_and_which_volumes_are_stranded() {
        let now = 1_795_000_000;
        let volumes = [
            volume("pv-1", "a", 30 * GIB, api::Mobility::Pinned, Some(api::Phase::Ready)),
            volume("pv-2", "a", 20 * GIB, api::Mobility::Pinned, Some(api::Phase::Ready)),
            volume("pv-3", "a", 10 * GIB, api::Mobility::Floating, None),
            volume("pv-4", "silent", 40 * GIB, api::Mobility::Pinned, Some(api::Phase::Ready)),
            volume("pv-5", "silent", 5 * GIB, api::Mobility::Pinned, Some(api::Phase::Lost)),
            volume("pv-6", "vanished", GIB, api::Mobility::Pinned, Some(api::Phase::Ready)),
        ];
        let nodes = [node("a", Some(10), now), node("silent", Some(500), now), node("idle", Some(1), now)];
        let page = controller(&volumes, &nodes, &[], now, 120);

        has(&page, r#"local_path_csi_volumes{node="a",pool="default",mobility="Pinned",phase="Ready"} 2"#);
        has(&page, r#"local_path_csi_volumes{node="a",pool="default",mobility="Floating",phase="Pending"} 1"#);
        has(&page, r#"local_path_csi_volumes{node="silent",pool="default",mobility="Pinned",phase="Lost"} 1"#);

        has(&page, r#"local_path_csi_node_agent_alive{node="a"} 1"#);
        has(&page, r#"local_path_csi_node_agent_alive{node="silent"} 0"#);
        has(&page, r#"local_path_csi_node_agent_alive{node="idle"} 1"#);
        // A node that holds volumes and has no LocalPathNode at all is listed too.
        has(&page, r#"local_path_csi_node_agent_alive{node="vanished"} 0"#);
        has(&page, r#"local_path_csi_node_report_age_seconds{node="silent"} 500"#);
        lacks(&page, r#"local_path_csi_node_report_age_seconds{node="vanished"}"#);

        has(&page, r#"local_path_csi_node_volumes_without_agent{node="a"} 0"#);
        has(&page, r#"local_path_csi_node_volumes_without_agent{node="silent"} 2"#);
        has(&page, r#"local_path_csi_node_volumes_without_agent{node="vanished"} 1"#);
        has(&page, r#"local_path_csi_node_volumes_without_agent{node="idle"} 0"#);

        has(&page, r#"local_path_csi_pool_allocated_bytes{node="a",pool="default"} 64424509440"#);
        // 150 GiB allocatable minus 60 GiB of volumes.
        has(&page, r#"local_path_csi_pool_free_bytes{node="a",pool="default"} 96636764160"#);
        has(&page, r#"local_path_csi_pool_free_bytes{node="idle",pool="default"} 161061273600"#);
        // No volume is placed on a node whose agent does not report, whatever its last report said.
        has(&page, r#"local_path_csi_pool_free_bytes{node="silent",pool="default"} 0"#);
        has(&page, r#"local_path_csi_pool_allocated_bytes{node="silent",pool="default"} 48318382080"#);
        has(&page, r#"local_path_csi_pool_free_bytes{node="vanished",pool="default"} 0"#);
    }

    #[test]
    fn volume_a_migration_copies_while_its_pods_run_is_on_its_way_from_the_first_pass() {
        use api::testing::{operation, reported};
        use api::{OperationType, TransferState};

        let now = 1_795_000_000;
        let at = |name: &str, node: &str| {
            let mut volume = volume(name, node, 10 * GIB, api::Mobility::Pinned, Some(api::Phase::Ready));
            volume.metadata.generation = Some(1);
            volume
        };
        // pv-5 has already moved to node b: its data is there, and the copy is the volume now.
        let volumes = [at("pv-1", "a"), at("pv-2", "a"), at("pv-3", "a"), at("pv-4", "a"), at("pv-5", "b")];
        let nodes = [node("a", Some(1), now), node("b", Some(1), now)];
        let copy =
            |volume: &str| operation(&format!("{volume}-copy"), OperationType::Copy, "b", "migration", volume, 1, "a");
        let mut copying = reported(copy("pv-1"), TransferState::Copying, None);
        copying.status.as_mut().unwrap().received_bytes = Some(4096);
        let operations = [
            copying,
            // The agent has not started this operation yet.
            copy("pv-2"),
            // Cancelled, and the copied data is removed.
            reported(copy("pv-3"), TransferState::Copied, Some(now)),
            reported(
                operation("pv-3-cancel", OperationType::Cancel, "b", "migration", "pv-3", 1, "a"),
                TransferState::Completed,
                Some(now),
            ),
            reported(copy("pv-5"), TransferState::Copied, Some(now)),
        ];
        let page = controller(&volumes, &nodes, &operations, now, 120);

        let moving = |volume: &str, state: &str| {
            format!(
                r#"local_path_csi_volume_moving{{persistentvolume="{volume}",namespace="infra",persistentvolumeclaim="{volume}",source="a",target="b",state="{state}"}} 1"#
            )
        };
        has(&page, &moving("pv-1", "Copying"));
        has(&page, &moving("pv-2", "Pending"));
        has(
            &page,
            r#"local_path_csi_volume_moving_received_bytes{persistentvolume="pv-1",namespace="infra",persistentvolumeclaim="pv-1",source="a",target="b"} 4096"#,
        );
        for still in ["pv-3", "pv-4", "pv-5"] {
            lacks(&page, &format!(r#"local_path_csi_volume_moving{{persistentvolume="{still}""#));
            lacks(&page, &format!(r#"local_path_csi_volume_moving_received_bytes{{persistentvolume="{still}""#));
        }
    }
}
