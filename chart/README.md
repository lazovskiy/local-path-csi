# local-path-csi Helm chart

This chart installs local-path-csi. It is a CSI driver that stores each volume in a directory
on a node. The [repository README](https://github.com/lazovskiy/local-path-csi#readme) describes
what the driver does and what the nodes need.

## Install

```sh
kubectl label node <node> local-path-csi.domik.fi/storage=
helm install local-path-csi oci://ghcr.io/lazovskiy/charts/local-path-csi --version <version> \
  --namespace local-path-csi --create-namespace -f values.yaml
```

The smallest `values.yaml` sets only the path of the pool:

```yaml
pools:
  - name: default
    path: /mnt/local-path-csi
```

The agent runs as a privileged pod, so the namespace must allow privileged pods.

## What the chart creates by default

- **A pool named `default`, without a path.** The install fails until you set the path.
- **Two StorageClasses:** `local-path-pinned` and `local-path-floating`. Both create their
  volumes in the pool `default`. Neither of them is the default StorageClass of the cluster.

These are the defaults in `values.yaml`:

```yaml
pools:
  - name: default
storageClasses:
  - name: local-path-pinned
    pool: default
    mobility: Pinned
    default: false
  - name: local-path-floating
    pool: default
    mobility: Floating
    default: false
```

### Helm replaces a list as a whole

- If you set `pools` in your values, your list replaces the pool `default`.
- If you set `storageClasses`, your list replaces both StorageClasses.
- The same is true for `--set`. With `--set pools[0].path=...` you must also set
  `pools[0].name`:

  ```sh
  helm install ... --set pools[0].name=default --set pools[0].path=/mnt/local-path-csi
  ```

## CRDs

The CRDs are part of the release:

- `helm upgrade` updates them.
- `helm uninstall` does not delete them, because they have the annotation
  `helm.sh/resource-policy: keep`. So the `LocalPathVolume` objects stay too. This is important:
  when a `LocalPathVolume` is deleted, its data is deleted.

```yaml
kind: CustomResourceDefinition
metadata:
  name: localpathvolumes.local-path-csi.domik.fi
  annotations:
    helm.sh/resource-policy: keep
```

## Names

Two values set the names that the driver writes into the cluster:

| Value | What it names | Default |
|---|---|---|
| `apiGroup` | The API group of the CRDs. | `local-path-csi.domik.fi` |
| `driverName` | The name of the CSI driver. | `local-path.csi.domik.fi` |

Choose both values at install and do not change them later. The reason:

- The volumes of a cluster are objects of the API group that the chart was installed with.
- Every PersistentVolume contains the name of its driver.

```yaml
apiVersion: local-path-csi.domik.fi/v1alpha1     # apiGroup
kind: LocalPathVolume
metadata:
  name: pvc-0a1b...
---
kind: PersistentVolume
metadata:
  name: pvc-0a1b...
spec:
  csi:
    driver: local-path.csi.domik.fi               # driverName
```

If a release changes one of the two values, the driver no longer sees the volumes that it
created before.

### Old names

Earlier versions used other default names:

| What | Old name | Current name |
|---|---|---|
| API group | `local-csi.domik.fi` | `local-path-csi.domik.fi` |
| Driver name | `local.csi.domik.fi` | `local-path.csi.domik.fi` |
| Resources | `LocalVolume` (`localvolumes`), `LocalNode` (`localnodes`) | `LocalPathVolume` (`localpathvolumes`), `LocalPathNode` (`localpathnodes`) |
| Node label | `local-csi.domik.fi/storage` | `local-path-csi.domik.fi/storage` |
| Chart, objects, binary | `local-csi` | `local-path-csi` |
| Metrics | `local_csi_*` | `local_path_csi_*` |
| Alerts | `LocalCsi*` | `LocalPathCsi*` |

There is no tool that converts the objects of a cluster installed with the old names to the new
names. If you keep dashboards and rules outside the chart, change the metric names in them to
the new ones.

## Upgrade from a version with the pod webhook

Earlier versions placed pods with a mutating webhook (the values `webhook.*`). This version has
no webhook. A pod is scheduled to a node that has the label of the volume of the pod. See
[Node labels of volumes](https://github.com/lazovskiy/local-path-csi/blob/main/docs/architecture.md#node-labels-of-volumes).

1. Upgrade the release. Helm removes the webhook configuration and its Service. The chart no
   longer reads the values `webhook.*`: remove them from your values.
2. Create the PersistentVolumes of the earlier version again with
   [`hack/convert-pv.sh`](https://github.com/lazovskiy/local-path-csi/blob/main/hack/README.md).
   A volume that is not converted yet works, with two exceptions:
   - A `Floating` volume does not prefer the node that has its data.
   - A migration refuses the volume.
3. Delete the Secret `local-path-csi-webhook` in the namespace of the release, if the controller
   created it. Nothing reads this Secret any more.

## Values

### Image

| Value | Default | Description |
|---|---|---|
| `image.repository` | `ghcr.io/lazovskiy/local-path-csi` | Image of the driver. |
| `image.tag` | `""` | Tag of the image. Empty means the `appVersion` of the chart. |
| `image.pullPolicy` | `IfNotPresent` | Pull policy of the driver image. |
| `imagePullSecrets` | `[]` | Pull secrets for the pods of the chart. |
| `sidecars.provisioner`, `sidecars.attacher`, `sidecars.resizer`, `sidecars.registrar` | images from `registry.k8s.io/sig-storage` | Images of the CSI sidecars: provisioner, attacher, resizer and node driver registrar. The exact tags are in `values.yaml`. |

### Cluster

| Value | Default | Description |
|---|---|---|
| `namespaceOverride` | `""` | Namespace of everything that the chart creates. Empty means the namespace of the release. Set it when the chart is a dependency of another chart and cannot have its own namespace. The chart does not create the namespace. |
| `kubeletDir` | `/var/lib/kubelet` | Root directory of the kubelet on the nodes. |
| `apiGroup` | `local-path-csi.domik.fi` | API group of `LocalPathVolume` and `LocalPathNode`. The CRDs, the access rules and the driver use it. See [Names](#names). |
| `driverName` | `local-path.csi.domik.fi` | Name of the CSI driver. It is used in three places: the `CSIDriver` object, the provisioner of the StorageClasses, and the topology keys `<driverName>/node` and `<driverName>/storage`. See [Names](#names). |

### Pools

A pool has one of two backends. Each backend has its own keys.

A `directory` pool:

```yaml
pools:
  - name: default
    path: /mnt/local-path-csi
    quota: true
    requireMountpoint: true
    overcommit: 1.0
```

A `thinLvm` pool:

```yaml
pools:
  - name: thin
    backend: thinLvm
    volumeGroup: vg-data          # or vg-{node}: {node} is replaced with the name of the node
    thinPool: pool
    overcommit: 1.0
    data:
      reclaimAt: 90
      closeAt: 95
    metadata:
      reclaimAt: 60
      closeAt: 70
```

Keys of both backends:

| Value | Default | Description |
|---|---|---|
| `pools[].name` | required | Name of the pool. The pool that the chart declares is named `default`. |
| `pools[].backend` | `directory` | How the pool stores its volumes. `directory`: in directories of a filesystem that you mount at `path`. `thinLvm`: as thin logical volumes of LVM. See [Pools on thin LVM](https://github.com/lazovskiy/local-path-csi/blob/main/docs/thin-lvm.md). |
| `pools[].overcommit` | `1.0` | Limit for the sum of the sizes of all volumes in the pool. The limit is the size of the filesystem (or of the thin pool) multiplied by this number. |
| `projectIdBase` | `1000000` | The first project ID for volumes. |

Keys of a `directory` pool:

| Value | Default | Description |
|---|---|---|
| `pools[].path` | none, required | Path of the pool. It must be the same on every storage node. |
| `pools[].quota` | `true` | Limit the volumes with a project quota. The filesystem must be mounted with `prjquota` (or `pquota`). With `false`, a volume is a plain directory, and its size is only a reservation. For what the limit does not stop, see [Limits of the quota](https://github.com/lazovskiy/local-path-csi/blob/main/docs/architecture.md#limits-of-the-quota). |
| `pools[].requireMountpoint` | `true` | Refuse a path that is not the root of a mounted filesystem. |

Keys of a `thinLvm` pool:

| Value | Default | Description |
|---|---|---|
| `pools[].volumeGroup` | none, required | Volume group of the pool. `{node}` in the value is replaced with the name of the node. |
| `pools[].thinPool` | none, required | Thin pool in the volume group. You create it yourself. |
| `pools[].data.reclaimAt` | `90` | A percent of used data space of the thin pool. When the usage reaches it, the agent removes the trash before it expires, and the agent does not start a copy of a volume that a pod uses. Must be above 0 and below `closeAt`. |
| `pools[].data.closeAt` | `95` | A percent of used data space of the thin pool. When the usage reaches it, the pool accepts no new volumes. It accepts them again when the usage is below `reclaimAt`. Must be below 100. |
| `pools[].metadata.reclaimAt` | `60` | The same as `data.reclaimAt`, for the metadata space of the thin pool. |
| `pools[].metadata.closeAt` | `70` | The same as `data.closeAt`, for the metadata space. Must be below 75. See [A pool that fills](https://github.com/lazovskiy/local-path-csi/blob/main/docs/thin-lvm.md#a-pool-that-fills). |

Rules:

- A `thinLvm` pool accepts `name`, `volumeGroup`, `thinPool`, `overcommit`, `data` and
  `metadata`. A `directory` pool accepts `name`, `path`, `quota`, `requireMountpoint` and
  `overcommit`.
- The install fails if a pool has a key of the other backend.
- If the values contain a `thinLvm` pool, the agent pods mount three more directories of the
  node: `/dev`, `/run/lock/lvm`, and `<kubeletDir>/plugins/kubernetes.io/csi/volumeDevices`.
  The last one is where the kubelet publishes block volumes.

### StorageClasses

Each item of `storageClasses` creates one StorageClass. The chart declares `local-path-pinned`
(`mobility: Pinned`) and `local-path-floating` (`mobility: Floating`), both on the pool `default`.

An item with every field:

```yaml
storageClasses:
  - name: local
    pool: default
    mobility: Pinned
    default: false
    reclaimPolicy: Delete
    dirMode: "0770"
    inodesPerGiB: 0
    deleteGracePeriod: "0"
  - name: local-thin              # fsType and mountOptions are only for a thinLvm pool
    pool: thin
    fsType: ext4
    mountOptions: [noatime]
```

| Field | Default | Description |
|---|---|---|
| `name` | required | Name of the StorageClass. |
| `pool` | required | The pool in which the volumes are created. |
| `mobility` | `Pinned` | `Pinned`: the volume stays on its node. `Floating`: the volume follows its pod. See [Floating volumes](https://github.com/lazovskiy/local-path-csi/blob/main/docs/floating-volumes.md). |
| `default` | `false` | Make this StorageClass the default StorageClass of the cluster. |
| `reclaimPolicy` | `Delete` | Reclaim policy of the PersistentVolumes. |
| `dirMode` | `0770` | Permissions of the volume directory. In a `thinLvm` pool: permissions of the root directory of the filesystem of the volume. |
| `inodesPerGiB` | `0` (unlimited) | How many files and directories are allowed per GiB of the volume size. Not for a `thinLvm` pool. |
| `deleteGracePeriod` | `0` | How long a deleted volume stays in the trash of its pool, for example `30m`, `24h` or `7d`. See [Volume lifecycle](https://github.com/lazovskiy/local-path-csi/blob/main/docs/volume-lifecycle.md). |
| `fsType` | `ext4` | Filesystem of the volumes of a `thinLvm` pool: `ext4` or `xfs`. A volume with `xfs` must be at least 300 MiB. A `directory` pool ignores this field. |
| `mountOptions` | none | Mount options of the volumes of a `thinLvm` pool. The driver always adds `discard`. It refuses `nodiscard` and `ro`. In a `directory` pool, the driver refuses a claim whose StorageClass has mount options. |

The chart writes most fields into `parameters` of the StorageClass:

```yaml
kind: StorageClass
metadata:
  name: local-thin
provisioner: local-path.csi.domik.fi       # driverName
volumeBindingMode: WaitForFirstConsumer
allowVolumeExpansion: true
reclaimPolicy: Delete
parameters:
  pool: thin
  mobility: Pinned
  csi.storage.k8s.io/fstype: ext4          # fsType
mountOptions:
  - noatime
```

### Controller

| Value | Default | Description |
|---|---|---|
| `controller.replicas` | `2` | Number of controller replicas. While no replica is running, a pod with a volume cannot start. |
| `controller.attachTimeout` | `24h` | How long one attach may take. A `Floating` volume is attached only after its data has arrived on the node. |
| `controller.attachWorkers` | `100` | How many attaches are handled at the same time. A volume that is moving to another node holds one worker until it arrives. |
| `controller.agentTimeoutSeconds` | `120` | An agent reports its node every 30 seconds. If the agent of a node has not reported for this many seconds, the node gets no new volumes and no resizes. |
| `controller.resources` | `{}` | Resources of the controller pods. |
| `controller.nodeSelector` | `{}` | Node selector of the controller pods. |
| `controller.tolerations` | `[]` | Tolerations of the controller pods. |
| `controller.priorityClassName` | `system-cluster-critical` | Priority class of the controller pods. |

### Agent

| Value | Default | Description |
|---|---|---|
| `agent.nodeSelector` | `local-path-csi.domik.fi/storage: ""` | The nodes that the agent runs on. Every one of these nodes must have all the pools. |
| `agent.tolerations` | `[{operator: Exists}]` | Tolerations of the agent pods. |
| `agent.resources` | `{}` | Resources of the agent pods. |
| `agent.priorityClassName` | `system-node-critical` | Priority class of the agent pods. |

### Transfer of Floating volumes

These values control how the agents copy volumes between nodes.

```yaml
transfer:
  port: 9754
  concurrency: 1
  parallelism: 1
  bandwidthLimitKiB: 0
  compression: zstd
  compressionLevel: 1
  keepSource: 24h
```

| Value | Default | Description |
|---|---|---|
| `transfer.port` | `9754` | The port on which the agents send volumes to each other. The agent pods must be able to reach each other on this port. |
| `transfer.concurrency` | `1` | How many volumes one node receives at the same time. The other volumes wait. |
| `transfer.parallelism` | `1` | How many parts of one volume are copied at the same time, from `1` to `64`. For a thin volume, a part is a range of the volume. For a directory volume, a part is a share of the files, copied by its own rsync. A `LocalVolumeMigration` can set its own number in `spec.parallelism`. |
| `transfer.bandwidthLimitKiB` | `0` (no limit) | How many KiB per second one copy may use. The data is counted before compression. |
| `transfer.compression` | `zstd` | Compression of the data between the nodes: `zstd` or `none`. |
| `transfer.compressionLevel` | `1` | Level of zstd. Levels up to `19` compress more and run slower. Levels `-1` to `-7` run faster and compress less. |
| `transfer.keepSource` | `24h` | After a volume has moved to another node, the old node keeps its copy in the trash for this time. `0` removes the copy immediately. |

### Admission policies

| Value | Default | Description |
|---|---|---|
| `admissionPolicy.enabled` | `true` | Create the ValidatingAdmissionPolicies described below. Requires Kubernetes 1.32 or newer. |

The policies do these things:

- They limit each agent to its own `LocalPathNode` and to the volumes of its own node.
- They do not let an agent approve a volume that it has restored from a directory.
- They limit what the controller can change in a Node object to the labels of volumes.

See [Floating volumes](https://github.com/lazovskiy/local-path-csi/blob/main/docs/floating-volumes.md#security).

### Metrics

| Value | Default | Description |
|---|---|---|
| `metrics.port` | `9753` | Port of `/metrics` and `/healthz` on the controller and on the agents. The pods have `prometheus.io/scrape` annotations. |
| `metrics.podMonitor.enabled` | `false` | Create a PodMonitor. Requires the prometheus-operator CRDs. Without them the chart skips the PodMonitor, and the install still succeeds. |
| `metrics.podMonitor.labels` | `{}` | Labels of the PodMonitor. Set the labels that your Prometheus selects by. |
| `metrics.prometheusRule.enabled` | `false` | Create a PrometheusRule with the alerts. Requires the prometheus-operator CRDs. Without them the chart skips the PrometheusRule, and the install still succeeds. |
| `metrics.prometheusRule.labels` | `{}` | Labels of the PrometheusRule. |
| `metrics.grafanaDashboard.enabled` | `false` | Create a ConfigMap with the dashboard for the Grafana dashboard sidecar. |
| `metrics.grafanaDashboard.labels` | `grafana_dashboard: "1"` | Labels of the ConfigMap. |

For example, for a Prometheus that selects objects by the label `release: prometheus`:

```yaml
metrics:
  podMonitor:
    enabled: true
    labels: {release: prometheus}
  prometheusRule:
    enabled: true
    labels: {release: prometheus}
  grafanaDashboard:
    enabled: true
```

For the metrics, alerts and dashboard, see [Monitoring](https://github.com/lazovskiy/local-path-csi/blob/main/docs/monitoring.md).
