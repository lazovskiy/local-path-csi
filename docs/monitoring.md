# Monitoring

local-path-csi gives you four things for monitoring:

- Prometheus metrics;
- alerts;
- a Grafana dashboard;
- Kubernetes events.

The chart can create a PodMonitor, a PrometheusRule and a ConfigMap with the dashboard. All
three are off by default. Turn them on in the values of the chart:

```yaml
metrics:
  port: 9753
  podMonitor:
    enabled: true
  prometheusRule:
    enabled: true
  grafanaDashboard:
    enabled: true
```

All `metrics.*` values are described in the [chart README](../chart/README.md#metrics).

## Metrics

The controller and the agents serve `/metrics` on the port `metrics.port` (default `9753`).

```sh
kubectl -n local-path-csi port-forward pod/<agent or controller pod> 9753 &
curl -s localhost:9753/metrics
```

Where the values come from:

- An agent reads the disk and the quota at the moment Prometheus scrapes it.
- The controller answers from the custom resources that its watches have seen.

### Several controller replicas

Every controller replica exports the same controller series. Aggregate them with
`max by (...)`, so that one problem gives one result and one alert:

```promql
max by (node) (local_path_csi_node_volumes_without_agent)
```

### The `namespace` label

The volume metrics have a `namespace` label. Its value is the namespace of the claim, not the
namespace of the driver pod:

```
local_path_csi_volume_used_bytes{node="node-a",pool="default",persistentvolume="pvc-1",namespace="infra",persistentvolumeclaim="data"} 4294967296
```

Prometheus must keep this label as it is. The PodMonitor of the chart does that with
`honorLabels: true`:

```yaml
kind: PodMonitor
spec:
  podMetricsEndpoints:
    - port: metrics
      honorLabels: true
```

If you scrape the pods in another way, set `honor_labels: true` in your scrape config. Without
it Prometheus does two things:

1. It renames the label of the claim to `exported_namespace`.
2. It writes the namespace of the driver pod to `namespace`.

The alerts then name the wrong namespace.

### Agent metrics

Every agent metric has the `node` label.

Volumes. Labels: `node`, `pool`, `persistentvolume`, `namespace`, `persistentvolumeclaim`.

| Metric | Description |
|---|---|
| `local_path_csi_volume_size_bytes` | Size of the volume. |
| `local_path_csi_volume_used_bytes` | Space that the volume uses. Absent in a pool without quota. Also absent for a volume with `volumeMode: Block`: see [Block volumes](thin-lvm.md#block-volumes). |
| `local_path_csi_volume_inodes_used` | Number of files and directories in the volume. Absent in a pool without quota. |
| `local_path_csi_volume_inodes_limit` | Limit on the number of files and directories in the volume. Absent when the volume has no limit. |

Pools. Labels: `node`, `pool`.

| Metric | Description |
|---|---|
| `local_path_csi_pool_ready` | `1` when the pool can hold volumes, `0` otherwise. The extra label `state` says why: see the table below. |
| `local_path_csi_pool_capacity_bytes` | Size of the filesystem of a directory pool, or of the data of a thin pool of LVM. |
| `local_path_csi_pool_allocatable_bytes` | The largest total that the sizes of all volumes of the pool may reach. It is `0` for a thin pool that is [full](thin-lvm.md#a-pool-that-fills). |
| `local_path_csi_pool_available_bytes` | Free space of the filesystem of a directory pool, or of the data of a thin pool. |
| `local_path_csi_pool_metadata_capacity_bytes` | Size of the metadata of a thin pool of LVM. Absent for a directory pool. |
| `local_path_csi_pool_metadata_available_bytes` | The part of the metadata of a thin pool that is not written yet. Absent for a directory pool. |
| `local_path_csi_pool_snapshotted_volumes` | Number of volumes of a thin pool that have snapshots. The agent makes snapshots to copy a volume to another node. |
| `local_path_csi_pool_trash_volumes` | Number of volumes in the trash of the pool. |
| `local_path_csi_pool_trash_bytes` | Space that the trash of the pool uses. |

Values of the `state` label of `local_path_csi_pool_ready`:

| `state` | Meaning |
|---|---|
| `Ready` | The pool can hold volumes. |
| `Missing` | The path does not exist, or the thin pool does not exist. |
| `NotMountpoint` | The path is not the root of a mounted filesystem. |
| `NoQuota` | The filesystem is mounted without project quota. |
| `Unusable` | A thin pool of LVM exists but cannot hold volumes. |

```
local_path_csi_pool_ready{node="node-a",pool="default",state="Ready"} 1
local_path_csi_pool_ready{node="node-a",pool="broken",state="NoQuota"} 0
```

The agent itself. Label: `node`, plus the label named in the description.

| Metric | Description |
|---|---|
| `local_path_csi_agent_errors_total` | Number of failures of the agent. The label `operation` is `reconcile` (the agent could not bring a volume directory to the state of its `LocalPathVolume`) or `report` (the agent could not write its `LocalPathNode`). |
| `local_path_csi_agent_volumes_total` | Number of volume directories that the agent handled. The label `action` is `removed`, `trashed`, `purged`, `restored` or `received`. |
| `local_path_csi_agent_seconds_since_last_pass` | Seconds since the agent last finished a pass over all volumes of its node. A healthy agent finishes a pass at least every 30 seconds. See the note below. |

A note on `local_path_csi_agent_seconds_since_last_pass`: the agent sends the report of its
node (`LocalPathNode`) separately from the passes. So an agent that is stuck in a pass still
looks alive in every other metric. Only this metric shows the problem.

Transfers: volumes that the node receives from other nodes.

| Metric | Labels | Description |
|---|---|---|
| `local_path_csi_transfers_running` | `node` | Number of volumes that the node is receiving now. Volumes that wait for their turn are counted too. |
| `local_path_csi_transfers_total` | `node`, `result` | `result="completed"`: number of volumes that the node has received. `result="failed"`: number of failed attempts to receive a volume. |
| `local_path_csi_transfer_seconds_total` | `node` | Total time that the received volumes took. |
| `local_path_csi_transfer_received_bytes_total` | `node` | Total size of the received volumes. |
| `local_path_csi_transfer_uncompressed_bytes_total` | `node`, `persistentvolume` | Bytes that rsync sent to the node for this volume. |
| `local_path_csi_transfer_compressed_bytes_total` | `node`, `persistentvolume` | Bytes that crossed the network for them. |

The last two metrics are exported by the receiving node. The node keeps the series of a volume
while the volume is on the node or is being moved to it.

### Controller metrics

Volumes that are being moved:

| Metric | Description |
|---|---|
| `local_path_csi_volume_moving` | `1` for a volume whose data is being copied: to another node, or to another pool of its node. See below. |
| `local_path_csi_volume_moving_received_bytes` | How many bytes of such a volume have arrived. It has the labels of `local_path_csi_volume_moving` without `state`. Absent in a pool without quota. |

`local_path_csi_volume_moving` covers three cases:

- A volume is assigned to another node and is being copied there, for example a `Floating`
  volume that follows its pod.
- A [migration](migration.md) copies a volume to another node while the pods of the volume are
  still running.
- A migration gives a volume
  [another StorageClass](migration.md#a-volume-that-changes-its-pool) and copies its data to
  another pool of the same node. In this case `source` and `target` are the same node. A change
  of StorageClass that copies no data does not appear in the metric.

Its labels are `persistentvolume`, `namespace`, `persistentvolumeclaim`, `source` (the node
with the data), `target` (the node that receives the volume) and `state`:

| `state` | Meaning |
|---|---|
| `Pending` | The receiving node has reported nothing yet. |
| `Migrating` | A migration waits until the pods stop using the volume. |
| `Queued` | The receiving node is receiving other volumes and has not started this one. |
| `Copying` | The copy is running. |
| `Copied` | The copy is complete. |
| `Failed` | The last attempt failed. The agent tries again. |

```
local_path_csi_volume_moving{persistentvolume="pvc-1",namespace="infra",persistentvolumeclaim="data",source="node-a",target="node-b",state="Copying"} 1
local_path_csi_volume_moving_received_bytes{persistentvolume="pvc-1",namespace="infra",persistentvolumeclaim="data",source="node-a",target="node-b"} 4096
```

Other controller metrics:

| Metric | Labels | Description |
|---|---|---|
| `local_path_csi_volumes` | `node`, `pool`, `mobility`, `phase` | Number of volumes. |
| `local_path_csi_migration` | `namespace`, `name`, `target`, `phase` | `1` for every `LocalVolumeMigration`. `target` is the target node, or the target StorageClass when the migration sets `targetStorageClass`. `phase` is `Pending` until the controller has admitted the migration. |
| `local_path_csi_migration_downtime_seconds` | `namespace`, `name`, `target` | Seconds from the cutover of a migration to the hand over of its volumes. |
| `local_path_csi_pool_allocated_bytes` | `node`, `pool` | Total size of the volumes of the pool. It includes the volumes that are being moved to the node. It also includes the volumes that a warm copy (a `LocalCSIAgentOperation` of type `Copy`) is being made of on the node. |
| `local_path_csi_pool_free_bytes` | `node`, `pool` | Free space of the pool, as the controller reports it to the scheduler. |
| `local_path_csi_node_agent_alive` | `node` | `1` when the agent of the node reports, `0` otherwise. |
| `local_path_csi_node_report_age_seconds` | `node` | Age of the last report of the agent of the node. |
| `local_path_csi_node_volumes_without_agent` | `node` | Number of volumes on a node whose agent does not report. Such volumes cannot be created, resized, deleted or attached to a pod. |

## Alerts

The alerts are in [`chart/files/alerts.yaml`](../chart/files/alerts.yaml). This is a plain
Prometheus rule file. The chart installs it as a PrometheusRule.

| Alert | Severity | Fires when |
|---|---|---|
| `LocalPathCsiControllerAbsent` | critical | No controller exports metrics. |
| `LocalPathCsiVolumesWithoutAgent` | critical | A node has volumes, and its agent does not report. |
| `LocalPathCsiVolumeLost` | critical | A volume is lost: its directory was deleted from the pool. |
| `LocalPathCsiVolumePending` | warning | A volume stays `Pending`. |
| `LocalPathCsiPoolNotReady` | critical | A pool is not ready. |
| `LocalPathCsiPoolAlmostAllocated` | warning | A pool is almost fully allocated: the sizes of its volumes add up to almost all that the pool may hold. |
| `LocalPathCsiPoolLowOnSpace` | warning | A pool is low on free space. |
| `LocalPathCsiPoolFull` | critical | A thin pool of LVM is full and accepts no more volumes. |
| `LocalPathCsiPoolMetadataAlmostFull` | warning | Half of the metadata of a thin pool of LVM is written. |
| `LocalPathCsiVolumeAlmostFull` | warning | A volume is almost full, in bytes. |
| `LocalPathCsiVolumeInodesAlmostExhausted` | warning | A volume is almost full, in the number of files. |
| `LocalPathCsiAgentErrors` | warning | An agent keeps failing. |
| `LocalPathCsiAgentStuck` | warning | An agent does not finish a pass over its volumes. |
| `LocalPathCsiVolumeNotMoving` | warning | A volume does not arrive at the node of its pod. |

Example of one rule:

```yaml
- alert: LocalPathCsiVolumesWithoutAgent
  expr: max by (node) (local_path_csi_node_volumes_without_agent) > 0
  for: 5m
  labels:
    severity: critical
```

## Events

The driver writes Kubernetes events on these objects:

| Event about | Written on |
|---|---|
| A volume | The `LocalPathVolume` and its claim. |
| A move of a volume | The `LocalPathVolume`, its claim, and the pods that wait for the volume. |
| A pool | The `LocalPathNode`. |
| A migration | The `LocalVolumeMigration`. |

```sh
kubectl describe localpathvolume <pv>          # or: kubectl -n <namespace> describe pvc <claim>
kubectl describe localpathnode <node>
kubectl -n <namespace> describe localvolumemigration <name>
```

Example of an event:

```yaml
apiVersion: events.k8s.io/v1
kind: Event
type: Normal
reason: MovedToTrash
regarding:
  kind: LocalPathVolume
  name: pvc-0a1b...
note: the data is kept in the trash of pool default on node node-a until 2026-01-15T10:00:00Z
```

Pools:

| Reason | When |
|---|---|
| `PoolNotReady`, `PoolReady` | The state of a pool changes. The event says what to do. |
| `PoolFull` | A thin pool of LVM is [full](thin-lvm.md#a-pool-that-fills) and accepts no more volumes. The event says what the pool is short of and how to extend it. When the pool has space again, a `PoolReady` event follows. |

Volumes:

| Reason | When |
|---|---|
| `VolumeWaiting` | The agent cannot do anything with a volume. The causes: the pool is missing or not ready; `dirMode` is not an octal number; the volume was handed over to the node, but its copy there is not complete. |
| `VolumeLost` | The directory of a `Ready` volume was deleted. |
| `MovedToTrash` | The agent keeps data in the trash until the time written in the event. The data is a deleted volume, or the old copy that stays on a node after the volume has moved away. |
| `VolumeRestored` | The agent restored a volume from its directory. The volume waits for an administrator to approve it. |
| `PersistentVolumeRestored` | An administrator approved a restored volume, and the controller created its PersistentVolume again. |
| `DeletedWithoutNode` | A volume was deleted, and its node is no longer in the cluster. The data stays on the disk of that node. |
| `VolumeCopyKept` | A node has a copy of a volume, and this copy is not older than the one that the cluster uses. The agent does not touch the copy. A person has to check it. |
| `StorageClassLabelled` | A migration changed the StorageClass of a volume. The controller put [two labels](migration.md#labels-on-the-claim-and-the-persistentvolume) with the real StorageClass and pool on the claim and the PersistentVolume, because both still name the old StorageClass. |
| `PersistentVolumeRecreated` | The controller created the PersistentVolume of a volume again, because the `LocalPathVolume` has the annotation `recreate-pv`. See [Make the claim and the PersistentVolume again](migration.md#make-the-claim-and-the-persistentvolume-again). |
| `PersistentVolumeExists` | The `LocalPathVolume` has the annotation `recreate-pv`, but its PersistentVolume exists. The controller creates nothing and removes the annotation. |
| `PersistentVolumeNotRecreated` | The `LocalPathVolume` has the annotation `recreate-pv`, but the controller cannot create the PersistentVolume yet. The event says why. This is a warning. |

Moves of a volume to another node:

| Reason | When |
|---|---|
| `VolumeMoving` | A volume is being moved to the node of its pod. The controller writes this event at the start, and then every 30 seconds with the progress. |
| `VolumeMoved` | The volume has arrived at the node. |
| `VolumeMoveFailed` | A copy failed, and the agent will try again. Or the target node cannot accept the volume: the volume does not fit, the pool is not ready, or the agent does not report. |
| `VolumeReleased` | The controller released a `Floating` volume from its node, because the node is cordoned or a pod of the volume cannot be scheduled to it. The event names the nodes that the volume may move to. |
| `VolumeMoveCancelled` | The pod was deleted or was scheduled to another node. The volume stays on its node. |

[Migrations](migration.md), on the `LocalVolumeMigration`:

| Reason | When |
|---|---|
| `MigrationStarted`, `MigrationCutover`, `PodEvicted`, `VolumesHandedOver`, `MigrationSucceeded` | The steps of a migration. |
| `StorageClassChanged` | A volume of the migration got its new StorageClass without a copy of its data. The event names the claim, the new StorageClass and the old one. |
| `MigrationRefused` | The migration cannot be done. The event says why. |
| `MigrationRollingBack` | The migration is being cancelled. The event says why. |
| `MigrationFailed` | The cancelled migration has failed. |
