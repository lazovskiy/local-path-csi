# Pools on thin LVM

A pool can be a thin pool of LVM instead of a directory. In such a pool every volume is a thin
logical volume:

- A claim with `volumeMode: Filesystem` gets a logical volume with its own filesystem, ext4 or
  XFS.
- A claim with `volumeMode: Block` gets the device itself.

This page explains when to use a thin pool, how to prepare it, and how it differs from a
directory pool. How the backend works inside is described in the [design](design/thin-lvm.md).

## When to use it

In a directory pool the size of a volume is the limit of a project quota. A process that wants
to can get around this limit: see [Limits of the quota](architecture.md#limits-of-the-quota).

In a thin pool a volume is a block device. A workload cannot write more than the size of its
volume, and it cannot write into another volume. This is true whatever privileges the workload
has inside the volume.

A thin pool does not support `inodesPerGiB`, because every filesystem has its own number of
inodes. The driver refuses to create a volume when its StorageClass has this parameter:

```
parameter inodesPerGiB: pool thin makes a filesystem for every volume, which has its own
number of inodes; remove the parameter
```

## Requirements

### Kernel modules

The kernel modules `dm_thin_pool` and `dm_snapshot` must be loaded on the storage node. The
agent cannot load a module.

`dm_snapshot` is needed because the driver copies a volume to another node from a snapshot, and
LVM asks for this module before it makes any snapshot, also a snapshot of a thin volume.

```sh
modprobe dm_thin_pool
modprobe dm_snapshot
```

### A volume group with a thin pool

Every storage node needs a volume group with a thin pool. You create both. The driver creates
only the volumes.

```sh
vgcreate --metadatasize 16m vg-data /dev/nvme1n1
lvcreate --type thin-pool --zero y -l 90%FREE -n pool vg-data
```

| Option | Why |
|---|---|
| `--zero y` | Required. Without it a new volume could read the data that a removed volume left on the disk. The agent refuses a pool without it. |
| `--discards` | Must not be `ignore`. With `--discards ignore` the space that a volume frees never returns to the pool. The agent refuses such a pool too. |
| `--metadatasize` | Limits how many volumes the volume group can hold. Every volume and every entry of the trash is a logical volume, and LVM stores its description in the metadata of the group. The default of 1 MiB is enough for about a thousand logical volumes. |

### LVM tools on the node

The node does not need LVM tools. The image of the driver contains LVM and `mkfs`.

If the node has LVM too, the agent and the commands that you run on the node use the same locks
in `/run/lock/lvm`, so they wait for each other.

### The thin pool is only for the driver

Do not create your own logical volumes in the thin pool. The agent does not touch a logical
volume that the driver did not name (the names are listed in [The trash](#the-trash)). But the
controller does not know how much space such a volume occupies, so it can place more volumes
than the pool has space for.

### What the agent does with the thin pool

- The agent activates the thin pool if it is not active.
- The agent does not create, extend or repair the thin pool.

When a thin pool is full, the writes of every volume in it fail, and the driver does not extend
the pool. Keep `overcommit` at `1.0` unless you monitor the pool yourself. What the driver does
before the pool is full is described in [A pool that fills](#a-pool-that-fills).

## Configure

Values of the chart:

```yaml
pools:
  - name: thin
    backend: thinLvm
    volumeGroup: vg-data
    thinPool: pool
storageClasses:
  - name: local-thin
    pool: thin
    fsType: xfs              # ext4 when not given
    mountOptions: [noatime]
```

- The volume group must have the same name on every storage node. Or its name can contain the
  name of the node: `volumeGroup: vg-{node}`.
- A pool with this backend has no `path`, `quota` or `requireMountpoint`.
- All values are listed in the [chart README](../chart/README.md#pools).

When the values contain a thin pool, the agent pod mounts these paths of the node:

- `/dev`
- `/run/lock/lvm`
- `<kubeletDir>/plugins/kubernetes.io/csi/volumeDevices`, the directory where the kubelet
  publishes block volumes

### The state of the pool

The agent checks the pool and reports it in the `LocalPathNode`:

```sh
kubectl get localpathnodes -o yaml
```

```yaml
kind: LocalPathNode
metadata:
  name: node-a
status:
  pools:
    - name: thin
      backend: ThinLvm
      path: vg-data/pool                 # <volume group>/<thin pool>
      state: Ready
      capacityBytes: 107374182400
      allocatableBytes: 107374182400     # capacityBytes times overcommit
      availableBytes: 64424509440
```

| `state` | Meaning |
|---|---|
| `Ready` | The pool holds volumes. If it also has `allocatableBytes: 0` and a `message`, the pool is full and accepts no more volumes: see [A pool that fills](#a-pool-that-fills). |
| `Missing` | The node has no such volume group, or the group has no such logical volume. |
| `Unusable` | The thin pool exists but cannot hold volumes. `message` says why. |

The reasons for `Unusable`:

- the logical volume is not a thin pool;
- the thin pool cannot be activated;
- the thin pool does not zero new blocks;
- the thin pool ignores discards;
- the kernel has no snapshot target (`dm_snapshot` is not loaded).

Example of an `Unusable` pool:

```yaml
kind: LocalPathNode
status:
  pools:
    - name: thin
      backend: ThinLvm
      path: vg-data/pool
      state: Unusable
      allocatableBytes: 0
      message: >-
        thin pool vg-data/pool does not zero the blocks it hands out, and a volume could read
        what a removed one left there: run lvchange --zero y vg-data/pool
```

The agent also writes an event on the `LocalPathNode`:

| Event | When |
|---|---|
| `PoolNotReady` | The pool is not `Ready`. |
| `PoolFull` | The pool is full. |

## What differs from a directory pool

| | Directory pool | Thin pool |
|---|---|---|
| Filesystem | One filesystem for the whole pool. You mount it. | One filesystem per volume. The driver creates it: ext4, or XFS if the StorageClass has `fsType: xfs`. A volume with XFS must be at least 300 MiB large. The driver refuses a smaller claim. |
| Mount options | Your mount options of the pool. The driver refuses a StorageClass with `mountOptions`. | `mountOptions` of the StorageClass. The driver always adds `discard`. The driver refuses `nodiscard` and `ro`. |
| Size that the pod sees | The size of the claim. | The size of the filesystem. It is a little smaller than the size of the claim. |
| Usage | What the quota counts. | The blocks that the thin pool holds for the volume. Because of `discard`, the usage goes down when files are removed. |
| `dirMode` | Permissions of the volume directory. | Permissions of the root directory of the filesystem. On ext4 the root directory also contains `lost+found`. |
| Name of a volume | Any name that can be a directory name. | The name of the PersistentVolume is a part of the names of the logical volumes. With the names that csi-provisioner generates, the name of the volume group can be up to 64 characters long. Each `-` in it counts as two characters. |

Examples of refused claims. The claim stays `Pending`, and its events show the message of the
driver:

```
a volume with xfs is at least 300 MiB large, and 104857600 bytes are asked for
```

```
mount option ro is not supported: a pod gets a volume read-only with readOnly of its volume mount
```

```
mount option nodiscard is not taken: what a volume of a thin pool frees has to come back to the pool
```

The filesystem and the mount options of a volume are in its `LocalPathVolume`:

```yaml
kind: LocalPathVolume
metadata:
  name: pvc-0a1b...
spec:
  pool: thin
  storageClass: local-thin
  fsType: xfs
  mountOptions: [noatime]
```

### Expansion

When you grow a claim, the driver extends the logical volume immediately. It does not matter
whether a pod uses the volume. The claim shows the new size.

The filesystem grows after that:

- If a pod is running with the volume, the filesystem grows immediately.
- Otherwise the filesystem grows at the next mount.

### Several pods

Every pod that uses a volume gets its own mount of the volume.

To give a pod the volume read-only, set `readOnly: true` on the volume of the pod. The mount
option `ro` is not used for this:

```yaml
kind: Pod
spec:
  containers:
    - name: app
      volumeMounts: [{name: data, mountPath: /data}]
  volumes:
    - name: data
      persistentVolumeClaim: {claimName: data, readOnly: true}
```

## Block volumes

A claim with `volumeMode: Block` gets the logical volume as a device. The pod names the device
in `volumeDevices`:

```yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: raw}
spec:
  accessModes: [ReadWriteOnce]
  volumeMode: Block
  storageClassName: local-thin
  resources: {requests: {storage: 10Gi}}
---
apiVersion: v1
kind: Pod
metadata: {name: app}
spec:
  containers:
    - name: app
      image: busybox
      command: [sleep, infinity]
      volumeDevices: [{name: data, devicePath: /dev/vol}]
  volumes: [{name: data, persistentVolumeClaim: {claimName: raw}}]
```

A directory pool refuses a claim with `volumeMode: Block`:

```
volumeMode Block is not supported: a volume is a directory, use volumeMode Filesystem
```

### Contents of the device

The driver creates nothing on the device. A new volume reads as zeros. The driver ignores
`fsType` of the StorageClass for a block volume, and `dirMode` has no effect.

### A container that does not run as root

The container runtime creates the device node inside the pod. It gives this node the owner and
the mode that the node `/dev/dm-N` has on the storage node. `fsGroup` changes neither the owner
nor the mode.

There are two ways to let such a container open the device:

1. **Give the pod the group of the device.** On a storage node with udev the device belongs to
   the group `disk` (`root:disk`, mode `0660`). Put the id of this group on the node, usually
   `6`, into `supplementalGroups` or `fsGroup` of the pod:

   ```yaml
   kind: Pod
   spec:
     securityContext:
       supplementalGroups: [6]
   ```

2. **Let the runtime set the owner.** Set `device_ownership_from_security_context = true` in
   the CRI settings of containerd, or the option with the same name in CRI-O. The device then
   belongs to `runAsUser` and `runAsGroup` of the container.

### Several pods, expansion, usage

- **Several pods.** All pods on the node get the same device. A pod that has `readOnly: true`
  on its volume cannot open the device for writing.
- **Expansion.** When you grow the claim, the device grows under the running pods.
- **Usage.** `status.usedBytes` of the `LocalPathVolume` is the number of blocks that the thin
  pool holds for the volume, in bytes. It goes down only when the workload discards blocks. It
  does not show how full the volume is. For this reason a block volume has no metric
  `local_path_csi_volume_used_bytes` and no alert `LocalPathCsiVolumeAlmostFull`. The kubelet
  reports the size of the device as the capacity of the volume, and it reports no usage.

  ```yaml
  kind: LocalPathVolume
  spec:
    pool: thin
    volumeMode: Block
    sizeBytes: 10737418240
  status:
    usedBytes: 2147483648      # blocks that the workload has written and not discarded
  ```

### Moves of a block volume

A block volume moves to another node in the same way as a volume with a filesystem: see
[Volumes that move](#volumes-that-move).

- While the pod is running, the driver copies a snapshot of the device. The snapshot shows the
  device as it was at the moment the snapshot was taken.
- The driver makes the last pass of the copy when no pod has the device.

## Volumes that move

A volume of a thin pool can move to another node in the same two ways as a volume of a
directory pool:

- Together with its pod, when its StorageClass has `mobility: Floating`. See
  [Floating volumes](floating-volumes.md).
- With a [`LocalVolumeMigration`](migration.md).

The differences from a directory pool are described below.

### Only between two thin pools, when the node changes

The pool of the volume must be a thin pool on the target node too.

- If the pool with this name is a directory pool on some node, the driver does not offer that
  node to the pod.
- A migration to such a node fails before any data is copied.

On its own node a volume can go from a thin pool into a directory pool, and from a directory
pool into a thin pool. Use a migration that gives the volume
[another StorageClass](migration.md#a-volume-of-another-storageclass). The filesystem of a
volume is changed in the same way.

```yaml
apiVersion: local-path-csi.domik.fi/v1alpha1
kind: LocalVolumeMigration
metadata:
  name: db-to-thin
  namespace: prod
spec:
  claims: [data-db-0]
  targetStorageClass: local-thin     # a StorageClass of a thin pool; the volume stays on its node
```

### Blocks are copied, not files

The source node takes a snapshot of the volume and reads from it the blocks that the volume
uses. The target node receives these blocks. So the target node gets the filesystem exactly as
it is.

The thin pools of the two nodes can have different sizes and different chunk sizes.

### How a migration copies the volume

1. While the pod is running, the target node copies the volume twice.
2. The target node then compares the whole copy with a snapshot on the source node.
3. After the pod has stopped, the source node sends only the blocks that changed since the last
   pass.

In a directory pool the step after the pod has stopped reads every file on both nodes.

### Snapshots take space on the source node

While a volume is being copied, its node keeps a snapshot of the volume. If the pod overwrites
a block during this time, the thin pool holds that block twice. The controller does not count
this space.

The agent removes the snapshot in these cases:

- The move is finished or cancelled.
- A migration made its copy but did not continue, and the driver no longer keeps this copy.
- The pool is full and a pod uses the volume. See [A pool that fills](#a-pool-that-fills).

### Several parts at a time

With `transfer.parallelism` above 1, the receiving node opens that many connections. Each
connection brings a different range of the snapshot.

```yaml
transfer:
  parallelism: 4
  bandwidthLimitKiB: 0
```

- A [migration](migration.md#spec) can set its own number with `spec.parallelism`.
- All parts of one copy share the limit of `transfer.bandwidthLimitKiB`.
- One part uses a 1 Gbit/s link completely. More parts help only on a faster link.
- Each part uses about two CPU cores, counting both nodes together.
- The agents on both nodes must support a copy in parts. If the agent on either node is older,
  the volume is copied as one stream.

### A volume that returns is copied whole

When a volume moves away from a node, the node keeps the old copy in its trash. If the volume
later moves back to this node, the driver does not use that copy as the start of the new copy.
It copies the whole volume again.

### The kernels of the nodes

The driver creates the filesystem of a volume for the kernel of the node where the volume is
created. Another node can have a kernel that cannot mount this filesystem. So the receiving
node checks it:

1. The receiving node mounts the copy once, read-only, before the volume is handed over.
2. If the kernel refuses the filesystem, the volume stays on its old node.
3. `status.message` of the `LocalCSIAgentOperation` of the copy contains
   `does not mount the copy read-only` and the error of the kernel.
4. A migration then stays in `Precopying` until you delete it.

```yaml
kind: LocalCSIAgentOperation
spec:
  type: Copy
  volume: pvc-0a1b...
  node: node-b
status:
  message: >-
    ... node node-b does not mount the copy read-only: cannot mount
    /dev/mapper/vg--data-incoming.pvc--0a1b... as xfs: ...
```

What this check proves and what it does not prove:

- The mount does not replay the journal and writes nothing to the copy. The agent makes the
  device of the copy read-only for the time of the mount.
- The check shows that the kernel accepts the filesystem. It does not show that the filesystem
  is free of errors.
- A [block volume](#block-volumes) has no filesystem made by the driver, so the receiving node
  does not check it.

## A pool that fills

A thin pool gives a volume its blocks at the moment the volume writes them. The controller
keeps the sum of the volume sizes within the size of the pool times `overcommit`.

The controller does not count these things:

- The trash.
- The snapshots of volumes that are being copied to other nodes. While a volume has a snapshot,
  every block that its pod overwrites takes a new block of the pool. This happens also in a
  volume that is full.
- Logical volumes that do not belong to the driver.

Why this matters:

- When a thin pool has no free block, it first holds the writes of all its volumes and then
  fails them.
- When the metadata of a thin pool is full, the pool must be repaired, and its volumes must be
  stopped for the repair.

So the agent checks the data and the metadata of the pool every time it goes over its volumes.
This happens at least every 30 seconds.

### The two levels

| Level | Default: the pool has left | What the agent does |
|---|---|---|
| `reclaimAt` | Less than 10% of its data, or less than 40% of its metadata | Removes entries of the trash before they expire, and starts no copy of a volume that a pod uses. |
| `closeAt` | Less than 5% of its data, or less than 30% of its metadata | The pool is full. The agent reports the pool with `allocatableBytes: 0` and a `message`, and removes the snapshots of the volumes that pods use. |

How the agent removes the trash at `reclaimAt`:

- **The data is short.** The agent removes the entries that expire first, one after another.
  It stops when `100 - reclaimAt` percent of the pool is free: a tenth of the pool with the
  default level.
- **The metadata is short.** The agent removes all entries.

### Set the levels

The table above shows the defaults. You can set the levels per pool in the values. A level is
the percent of the data or of the metadata that is written:

```yaml
pools:
  - name: thin
    backend: thinLvm
    volumeGroup: vg-data
    thinPool: pool
    data:
      reclaimAt: 90      # the agent removes the trash early and copies no volume in use
      closeAt: 95        # the pool accepts no more volumes
    metadata:
      reclaimAt: 60
      closeAt: 70
```

Rules:

- `reclaimAt` must be above 0 and below `closeAt`.
- `closeAt` of the data must be below 100.
- `closeAt` of the metadata must be below 75. In a small thin pool LVM itself makes no snapshot
  when more of the metadata is written, and the last pass over a volume that leaves the node
  needs a snapshot.
- The agent does not start with levels that break these rules.
- A level that you do not set keeps its default.

### What happens in a full pool

A full pool looks like this in the `LocalPathNode`:

```yaml
kind: LocalPathNode
status:
  pools:
    - name: thin
      backend: ThinLvm
      path: vg-data/pool
      state: Ready
      allocatableBytes: 0
      message: >-
        thin pool vg-data/pool is short of data: it was full, and takes no more volumes until
        more than 10% of its data is free; free some of it, or extend the pool with
        lvextend -L +<size> vg-data/pool
```

- **The pool accepts no more volumes.** The driver creates no volume in it and moves no volume
  to it. The volumes that are in the pool stay mounted and writable. The `LocalPathNode` gets
  the `PoolFull` event, and the `LocalPathCsiPoolFull` alert fires.
- **The pool stays closed until it is below `reclaimAt` for both the data and the metadata.**
  With the default levels this means more than 10% of the data and more than 40% of the
  metadata are free. The pool then accepts volumes again without any action from you.
- **The agent removes the snapshots of the volumes in use.** A copy that was made from such a
  snapshot starts from the beginning. A migration that is waiting for its pod to stop
  continues. Its last pass then copies the whole volume while the pod is stopped.

### Copies from a pool that is short of space or full

The driver does not copy a volume in use out of a pool that is at `reclaimAt` or above. A
migration of a volume with a running pod stays in `Precopying`. Its `LocalCSIAgentOperation`
says why in `status.message`:

```yaml
kind: LocalCSIAgentOperation
spec:
  type: Copy
  volume: pvc-0a1b...
status:
  message: >-
    ... thin pool vg-data/pool has less than 10% of its data left: no copy is made of a volume
    in use until it has room
```

A volume that no pod uses can still leave the node:

- with a `Floating` move;
- with a migration that you start after the pods of the volume were stopped;
- with the last pass of a migration whose copy was made earlier.

### Free space in the pool

- Free space inside the volumes. The space that a filesystem frees returns to the pool.
- Stop the pods of a volume and move the volume to another node.
- Extend the pool. Both commands work while the volumes are in use:

  ```sh
  lvextend -L +<size> <volume group>/<thin pool>
  lvextend --poolmetadatasize +<size> <volume group>/<thin pool>
  ```

### Limits of this protection

The agent acts once per pass. Volumes that write fast can use the last 5% of the pool before
the agent removes the snapshots. The pool then holds their writes, and lets the writes through
when it has space again.

If a pod overwrites more data than the pool has free space, its volume cannot be copied while
the pod is running: the agent removes the snapshot of the volume again and again.

## The trash

A StorageClass can have `deleteGracePeriod`. When a volume with such a StorageClass is deleted,
it stays in the volume group as a logical volume that is not active.

The names of the logical volumes in the group:

| Logical volume | What it is |
|---|---|
| `vol.<pv>` | A volume. |
| `new.<pv>` | A volume that is being created. |
| `incoming.<pv>` | The copy of a volume that is moving to this node. |
| `snap.<pv>.<time>` | A snapshot of a volume that another node is copying. |
| `trash.<pv>.<expiry>` | A deleted volume, or the copy that a volume left on this node when it moved to another node. The agent keeps it until `<expiry>`, a time in Unix seconds. |

To see them:

```sh
lvs -o lv_name,lv_size,lv_tags vg-data
```

### Restore a volume from the trash

Rename the entry:

```sh
lvrename <volume group> trash.<pv>.<expiry> vol.<pv>
```

The agent then restores the volume as described in
[Volumes that come back](volume-lifecycle.md#volumes-that-come-back). After you approve the
volume, it gets a PersistentVolume with the filesystem and the mount options that the volume
had before. The driver stores them in the tags of the logical volume. These tags are the
"passport" of the volume: its description, stored next to its data.

### A node without LVM

If the node has no LVM, run the command in the container of the agent. The container has no
udev to wait for and no place to write backups of the metadata, so LVM needs these options:

```sh
kubectl -n local-path-csi exec <agent pod> -c local-path-csi -- lvm lvrename \
  --config 'activation{udev_sync=0 udev_rules=0 monitoring=0} backup{backup=0 archive=0}' \
  <volume group> trash.<pv>.<expiry> vol.<pv>
```
