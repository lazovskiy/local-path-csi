# local-path-csi

local-path-csi is a CSI driver for Kubernetes. It stores each volume in a directory on a node,
like [local-path-provisioner](https://github.com/rancher/local-path-provisioner) does, and it
adds the features that local-path-provisioner does not have.

A claim looks like any other claim:

```yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: data
spec:
  storageClassName: local-path-pinned    # created by the chart
  accessModes: [ReadWriteOnce]
  resources:
    requests:
      storage: 10Gi                      # the driver enforces this size
```

## Features

| Feature | What the driver does |
|---|---|
| **Size limits** | The driver sets an XFS project quota on the volume. The limit of the quota is the size of the claim. A write above the limit fails, also for root. `df` in the pod shows the size of the claim, not the size of the disk. |
| **Usage metrics** | The kubelet reports `kubelet_volume_stats_*` for every volume. The driver also exports its own metrics for every volume and every pool. The chart ships alerts and a Grafana dashboard. See [Monitoring](docs/monitoring.md). |
| **Online expansion** | When you increase the size of a claim, the driver raises the limit of the mounted volume. |
| **Capacity-aware scheduling** | The driver places a new volume only on a node whose pool has enough space. |
| **fsGroup support** | When a pod sets a different `fsGroup`, the kubelet changes the group of the files. |
| **Volumes that follow their pod** | With `mobility: Floating`, a pod can start on another storage node when its node is cordoned or cannot take the pod. The driver first copies the volume to that node. `kubectl drain` moves the data together with the pods. See [Floating volumes](docs/floating-volumes.md). |
| **Volumes on thin LVM** | A pool can be an LVM thin pool instead of a directory. See [Pools on thin LVM](docs/thin-lvm.md). |
| **Data is kept when in doubt** | A deleted volume can wait in a trash for some time. If a volume directory has lost its Kubernetes objects, the driver restores it as a volume and does not remove it. See [Volume lifecycle](docs/volume-lifecycle.md). |

More details on three of them:

- **The size limit is not a security boundary.** It stops a volume that fills up by accident.
  A process that wants to get around the limit can do it. See
  [Limits of the quota](docs/architecture.md#limits-of-the-quota).
- **The driver reads the usage from the quota.** This is one system call. The driver does not
  walk the directory tree.
- **A volume on thin LVM is a logical volume with its own filesystem**, ext4 or XFS. Here the
  size is a boundary that no process in the volume can cross.

## Requirements

### Kubernetes

The driver is tested on Kubernetes 1.35. The target is the three latest minor versions.

### Linux kernel

The storage nodes need Linux 5.14 or newer, because the driver uses the system call
`quotactl_fd`.

### A pool on every storage node

A pool is a filesystem that you format and mount yourself. It must be mounted at the same path
on every storage node.

A pool can also be an LVM thin pool. Such a pool has its own requirements: see
[Pools on thin LVM](docs/thin-lvm.md). The rest of this section is about a pool that is a
filesystem.

- **XFS with `prjquota`.** For size limits, the filesystem must be XFS and must be mounted with
  the `prjquota` option. A remount cannot add this option: unmount the filesystem first, then
  mount it with the option.

  ```sh
  mkfs.xfs /dev/sdb
  mount -o prjquota /dev/sdb /mnt/local-path-csi
  ```

- **ext4 is not supported.** The ext4 quota does not limit a process that has
  `CAP_SYS_RESOURCE`, for example root in a privileged container. The driver does not refuse an
  ext4 pool that is mounted with `prjquota`, but the limits do not work for such processes.
- **A process can move its own files out of the quota of its volume.** This is true on both
  filesystems, unless the pod runs in a user namespace. See
  [Limits of the quota](docs/architecture.md#limits-of-the-quota).
- **The pool directory must exist when the agent pod starts.**

### A node label

Add the label `local-path-csi.domik.fi/storage=` to the storage nodes. The agent runs only on
nodes with this label.

```yaml
kind: Node
metadata:
  name: node-a
  labels:
    local-path-csi.domik.fi/storage: ""
```

### Pod network access for Floating volumes

The agent pods must be able to reach each other on the port `transfer.port` (default `9754`).

### What the driver checks in a pool

The driver never formats a disk and never mounts a pool. It checks every pool that is a
filesystem. It refuses a pool in two cases:

| Problem | `state` of the pool |
|---|---|
| The path is not the root of a mounted filesystem. | `NotMountpoint` |
| The filesystem is mounted without project quota. | `NoQuota` |

The reason is shown in `kubectl get localpathnodes -o yaml`:

```yaml
apiVersion: local-path-csi.domik.fi/v1alpha1
kind: LocalPathNode
metadata:
  name: node-a
status:
  pools:
    - name: default
      path: /mnt/local-path-csi
      state: NoQuota
```

You can turn off both checks for a pool. The pool is then a plain directory without size
limits:

```yaml
pools:
  - name: default
    path: /mnt/local-path-csi
    quota: false
    requireMountpoint: false
```

If you mount the disk of a pool after the agent has started, the agent starts to use the pool
without a restart.

## Install

1. Label the storage nodes:

   ```sh
   kubectl label node <node> local-path-csi.domik.fi/storage=
   ```

2. Create a `values.yaml` file with the path of the pool:

   ```yaml
   pools:
     - name: default
       path: /mnt/local-path-csi
   ```

3. Install the chart:

   ```sh
   helm install local-path-csi oci://ghcr.io/lazovskiy/charts/local-path-csi --version <version> \
     --namespace local-path-csi --create-namespace -f values.yaml
   ```

Notes:

- **Versions.** The available versions are listed on the
  [releases](https://github.com/lazovskiy/local-path-csi/releases) page.
- **Image.** The image is `ghcr.io/lazovskiy/local-path-csi`. It is built for `linux/amd64` and
  `linux/arm64`. Each chart version uses the image of the same version.
- **Install from the sources.** Use `./chart` instead of the `oci://` reference.
- **Privileged pods.** The agent runs as a privileged pod, so the namespace must allow
  privileged pods.

The chart creates two StorageClasses, `local-path-pinned` and `local-path-floating`:

```yaml
kind: StorageClass
metadata:
  name: local-path-floating
provisioner: local-path.csi.domik.fi
volumeBindingMode: WaitForFirstConsumer
allowVolumeExpansion: true
reclaimPolicy: Delete
parameters:
  pool: default
  mobility: Floating
```

The [chart README](chart/README.md) describes all values, the CRDs and the names that you must
choose at install.

## Documentation

- [Chart](chart/README.md): what the chart installs, the names that you choose at install, and
  all values.
- [Architecture](docs/architecture.md): the components, the custom resources, the status of a
  volume, the node labels that place the pods, the layout on disk, and what the size limit does
  not stop.
- [Floating volumes](docs/floating-volumes.md): when a volume leaves its node, how it moves
  between nodes, and how the move is secured.
- [Migration](docs/migration.md): how to move volumes and their pods to another node with a
  `LocalVolumeMigration`, and how to change the StorageClass of a volume. The pods are stopped
  only for the last pass of the copy.
- [Volume lifecycle](docs/volume-lifecycle.md): deletion, the trash, and volumes that are
  restored from a directory.
- [Pools on thin LVM](docs/thin-lvm.md): a pool whose volumes are logical volumes, how to
  prepare it, and how it differs from a directory pool.
- [Monitoring](docs/monitoring.md): metrics, alerts and events.
- [Known issues](docs/known-issues.md)
- [Development](docs/development.md): tests, CI and releases.
