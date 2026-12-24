# Pools on thin LVM

A pool can be a thin pool of LVM instead of a directory. Every volume of such a pool is a thin
logical volume with a filesystem of its own, ext4 or XFS, or the device itself for a claim with
`volumeMode: Block`. This page explains when to use such a
pool, how to prepare it, and what differs from a directory pool. For how it is built, see the
[design](design/thin-lvm.md).

## When to use it

In a directory pool, the size of a volume is the limit of a project quota, which a process that
wants to can get around: see [Limits of the quota](architecture.md#limits-of-the-quota). In a
thin pool a volume is a block device. A workload cannot write past the size of its volume or into
another volume, whatever its privileges are inside the volume.

What a thin pool does not have is `inodesPerGiB`: a filesystem has its own number of inodes. A
StorageClass with this parameter is refused.

## Requirements

- **The kernel modules `dm_thin_pool` and `dm_snapshot`** are loaded on the storage node. LVM
  asks for the second before it makes a snapshot, of a thin volume too, and a volume is copied
  to another node from a snapshot. The agent cannot load a module.
- **A volume group with a thin pool** on every storage node. You create both; the driver creates
  only the volumes:

  ```sh
  vgcreate --metadatasize 16m vg-data /dev/nvme1n1
  lvcreate --type thin-pool --zero y -l 90%FREE -n pool vg-data
  ```

  - `--zero y` is required. Without it a new volume could read what a removed volume left on the
    disk, and the agent refuses the pool.
  - The thin pool must not ignore discards (`--discards ignore`): what a volume frees would never
    come back to the pool. The agent refuses such a pool too.
  - `--metadatasize` bounds how many volumes the group holds. Every volume and every entry of the
    trash is a logical volume, and its description is kept in the metadata of the group. The
    default of 1 MiB holds about a thousand.
- **The node needs no LVM tools.** The image of the driver carries LVM and `mkfs`. If the node has
  LVM, the agent and the commands you run on the node wait for each other on the locks in
  `/run/lock/lvm`.
- **The thin pool is for the driver alone.** The agent leaves a logical volume alone when the
  driver did not name it. But the controller does not know what such a volume occupies, and can
  place more volumes than the pool has room for.

The agent activates the thin pool if it is not active. It does not create, extend or repair it.
A thin pool that is full fails the writes of every volume in it, and the driver does not extend
it: keep `overcommit` at `1.0` unless you watch the pool yourself. For what the driver does
before the pool is full, see [A pool that fills](#a-pool-that-fills).

## Configure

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

The group has the same name on every storage node, or a name with the name of the node in it:
`volumeGroup: vg-{node}`. A pool of this backend has no `path`, `quota` or `requireMountpoint`.
For all values, see the [chart README](../chart/README.md#pools).

With a thin pool in the values, the agent gets `/dev` and `/run/lock/lvm` of the node, and the
directory where the kubelet has block volumes published
(`<kubeletDir>/plugins/kubernetes.io/csi/volumeDevices`).

The agent checks the pool and reports it in the `LocalPathNode`:

```sh
kubectl get localpathnodes -o yaml
```

| `state` | Meaning |
|---|---|
| `Ready` | The pool holds volumes. With `allocatableBytes: 0` and a `message` it is full and takes no more: see [A pool that fills](#a-pool-that-fills). |
| `Missing` | The node has no such volume group, or the group has no such logical volume. |
| `Unusable` | The thin pool is there and cannot hold volumes. `message` says why: it is not a thin pool, it cannot be activated, it does not zero new blocks, it ignores discards, or the kernel has no snapshot target (`dm_snapshot` is not loaded). |

A pool that is not `Ready` also gets the `PoolNotReady` event, and one that is full the
`PoolFull` event.

## What differs from a directory pool

| | Directory pool | Thin pool |
|---|---|---|
| Filesystem | The one of the pool, which you mount. | One per volume, made by the driver: ext4, or XFS with `fsType: xfs` in the StorageClass. A volume with XFS is at least 300 MiB large: a smaller claim is refused. |
| Mount options | Yours, of the pool. A StorageClass with `mountOptions` is refused. | `mountOptions` of the StorageClass. `discard` is always added. `nodiscard` and `ro` are refused. |
| Size that the pod sees | The size of the claim. | The size of the filesystem, a little under the size of the claim. |
| Usage | What the quota counts. | The blocks that the thin pool holds for the volume. It goes down when files are removed, because of `discard`. |
| `dirMode` | Permissions of the volume directory. | Permissions of the root of the filesystem. On ext4 the root also has `lost+found`. |
| Name of a volume | Any name that can be a directory. | The name of the PersistentVolume is a part of the names of logical volumes. With the names that csi-provisioner gives, the name of the group can be up to 64 characters long, each `-` counted twice. |

**Expansion.** When you grow a claim, the driver extends the logical volume at once, whether a
pod uses the volume or not, and the claim shows the new size. The filesystem follows: under a
running pod right away, otherwise at the next mount.

**Several pods.** Every pod of a volume gets a mount of its own. A pod gets the volume read-only
with `readOnly: true` of its volume, not with the mount option `ro`.

## Block volumes

A claim with `volumeMode: Block` gets the logical volume as a device, which a pod names in
`volumeDevices`:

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

- **Nothing is made on the device.** A new volume reads as zeros. `fsType` of the StorageClass
  is not looked at, and `dirMode` changes nothing.
- **A container of another user than root.** The runtime makes the node of the device in the pod
  with the owner and the mode that the node `/dev/dm-N` has on the storage node, and `fsGroup`
  changes neither. There are two ways to let the container open it:
  - On a storage node with udev the device belongs to the group `disk` (`root:disk`, mode
    `0660`). Give the pod that group: its id on the node, usually `6`, in
    `supplementalGroups` or as `fsGroup`.
  - Set `device_ownership_from_security_context = true` in the CRI settings of containerd, or
    the option of the same name of CRI-O: the device then belongs to `runAsUser` and
    `runAsGroup` of the container.
- **Several pods** of the node get the same device. A pod with `readOnly: true` of its volume
  cannot open it for writing.
- **Expansion.** When you grow the claim, the device grows under the running pods.
- **Usage** is the blocks that the thin pool holds for the volume, in `status.usedBytes` of its
  `LocalPathVolume`. It goes down only when the workload discards blocks, and says nothing of
  how full the volume is: the metric `local_path_csi_volume_used_bytes` and the alert
  `LocalPathCsiVolumeAlmostFull` are not there for a block volume. The kubelet reports the size
  of the device as the capacity of the volume, and no usage.
- **Moves** are the same as for a volume with a filesystem: see below. A copy that is made
  while the pod runs is made of a snapshot of the device as it is at that moment; the last pass
  is made when no pod has the device.

A directory pool refuses a claim with `volumeMode: Block`.

## Volumes that move

A volume of a thin pool moves to another node as a volume of a directory pool does: with its pod
when its StorageClass has `mobility: Floating` (see [Floating volumes](floating-volumes.md)), and
with a [`LocalVolumeMigration`](migration.md). What differs:

- **Only between two thin pools, when the node changes.** The pool of the volume has to be a
  thin pool on the other node too. A node where the pool of that name is a directory is not
  offered to the pod, and a migration to it fails before anything is copied. On its own node a
  volume goes into a pool of directories, and out of one, with a migration that makes it
  [a volume of another StorageClass](migration.md#a-volume-of-another-storageclass); its
  filesystem is changed the same way.
- **Blocks travel, not files.** The other node gets the blocks that the volume has in use, read
  from a snapshot, and with them the filesystem as it is. The thin pools of the two nodes can
  differ in size and in chunk size.
- **A migration sends the volume while the pod runs, and what has changed after it stopped.**
  The target copies the volume twice under the running pod and then compares the whole copy
  with a snapshot on the source. When the pod has stopped, the source sends the blocks that
  changed since the last pass. In a directory pool the same step reads every file on both nodes.
- **Snapshots take room on the source.** While a volume is copied, its node keeps a snapshot of
  it. Blocks that the pod overwrites meanwhile are held twice in the thin pool, and the
  controller does not count them. The snapshot is removed when the move is over or called back,
  when the copy of a migration that has not gone on is no longer kept, or when the pool is
  full and a pod uses the volume: see [A pool that fills](#a-pool-that-fills).
- **Several parts at a time.** With `transfer.parallelism` above 1 the node that receives
  opens that many connections, and each brings another range of the snapshot. A
  [migration](migration.md#spec) may name its own number with `parallelism`. The limit of
  `transfer.bandwidthLimitKiB` is shared by the parts of a copy. One part takes a 1 Gbit/s
  link whole; more are of use on a faster link, and take about two cores each, both nodes
  counted. Both nodes need an agent that copies in parts: with an older one on either side
  the volume travels as one stream.
- **A volume that returns is copied whole.** The copy that a volume leaves in the trash of a node
  is not the start of the next copy to that node.
- **The kernels of the nodes.** The driver makes the filesystem of a volume for the kernel of the
  node where the volume is created. A node that receives a copy mounts it once, read-only, before
  the volume is handed over. When its kernel refuses the filesystem, the volume stays on its
  node, and `status.message` of the `LocalCSIAgentOperation` of the copy says `does not mount the
  copy read-only` with the error of the kernel. A migration then stays in `Precopying` until it
  is deleted. The mount replays no journal and writes nothing to the copy, whose device takes no
  writes meanwhile: it tells that the kernel takes the filesystem, not that the filesystem is
  sound. A [block volume](#block-volumes) has no filesystem of the driver and is not tried.

## A pool that fills

A thin pool gives a volume its blocks as the volume writes them. The controller keeps the sizes
of the volumes within the size of the pool times `overcommit`. It does not count:

- the trash;
- the snapshots of volumes that are copied to other nodes. While a volume has a snapshot, every
  block that its pod writes over takes a new block of the pool, also in a volume that is full;
- logical volumes that are not of the driver.

A thin pool with no block left holds the writes of all its volumes and then fails them. A thin
pool whose metadata is full has to be repaired with its volumes stopped. So the agent looks at
both every time it goes over its volumes, which is at least every 30 seconds:

| The pool has left | Level | What happens |
|---|---|---|
| Less than 10% of its data, or less than 40% of its metadata | `reclaimAt` | The agent removes entries of the trash before they expire. With the data short, the ones that expire first go first, until the pool is as far below `reclaimAt` as it was told: a tenth of the pool is free, or `100 - reclaimAt` percent of it. With the metadata short, all of them go. No copy is started of a volume that a pod uses. |
| Less than 5% of its data, or less than 30% of its metadata | `closeAt` | The pool is full. The agent reports it with `allocatableBytes: 0` and a `message`, and removes the snapshots of the volumes that pods use. |

The levels are the ones of a pool that sets none. Set them per pool in the values, as the percent
of the data and of the metadata that is written:

```yaml
pools:
  - name: thin
    backend: thinLvm
    volumeGroup: vg-data
    thinPool: pool
    data:
      reclaimAt: 90      # the trash goes early, no volume in use is copied
      closeAt: 95        # the pool takes no more volumes
    metadata:
      reclaimAt: 60
      closeAt: 70
```

`reclaimAt` is above 0 and below `closeAt`. `closeAt` of the data is below 100, and `closeAt` of
the metadata is below 75: LVM itself makes no snapshot in a small thin pool with more of its
metadata written, and the last pass over a volume that leaves the node needs one. The agent does
not start with other levels. A level that is not set stays as above.

A pool that is full:

- **Takes no more volumes.** No volume is created in it, and no volume moves to it. Its volumes
  stay mounted and writable. The `LocalPathNode` gets the `PoolFull` event, and the
  `LocalPathCsiPoolFull` alert fires.
- **Stays closed until it is short of nothing:** until it is below `reclaimAt` of both, which is
  more than 10% of its data and more than 40% of its metadata free. It then takes volumes again
  by itself.
- **Loses the snapshots of the volumes in use.** A copy that was made of such a snapshot starts
  anew. A migration that waits for its pod to stop goes on, and its last pass brings the whole
  volume with the pod stopped.

A pool that is short of room or full **does not let a volume in use be copied**: a migration of a
volume with a running pod stays in `Precopying`, and its `LocalCSIAgentOperation` says why in
`status.message`. A volume that no pod uses still leaves the node: with a `Floating` move, with
a migration that is started after its pods were stopped, or with the last pass of a migration
whose copy was made earlier.

To give the pool room:

- free space in the volumes: what a filesystem frees goes back to the pool;
- stop the pods of a volume and move it to another node;
- extend the pool. Both commands work with the volumes in use:

  ```sh
  lvextend -L +<size> <volume group>/<thin pool>
  lvextend --poolmetadatasize +<size> <volume group>/<thin pool>
  ```

The agent acts once per pass, so volumes that write fast can use up the last twentieth of the
pool before the snapshots are removed. The pool then holds their writes, and lets them through
when it has room again. A volume whose pod writes over more than the pool has room for cannot be
copied while the pod runs: its snapshot is removed again and again.

## The trash

A deleted volume of a StorageClass with `deleteGracePeriod` stays in the volume group as a
logical volume that is not active. The names in the group:

| Logical volume | What it is |
|---|---|
| `vol.<pv>` | A volume. |
| `new.<pv>` | A volume that is being created. |
| `incoming.<pv>` | The copy of a volume that is moving to this node. |
| `snap.<pv>.<time>` | A snapshot of a volume that another node copies. |
| `trash.<pv>.<expiry>` | A deleted volume, or the copy that a volume left when it moved to another node. It is kept until `<expiry>`, in Unix seconds. |

To get a volume back, rename the entry:

```sh
lvrename <volume group> trash.<pv>.<expiry> vol.<pv>
```

The agent then brings it back as described in
[Volumes that come back](volume-lifecycle.md#volumes-that-come-back). The PersistentVolume that
it gets after the approval has the filesystem and the mount options that the volume had: they
are kept in the tags of the logical volume.

If the node has no LVM, run the command in the container of the agent. The container has no
udev to wait for and no place to write backups of the metadata to, and LVM has to be told so:

```sh
kubectl -n local-path-csi exec <agent pod> -c local-path-csi -- lvm lvrename \
  --config 'activation{udev_sync=0 udev_rules=0 monitoring=0} backup{backup=0 archive=0}' \
  <volume group> trash.<pv>.<expiry> vol.<pv>
```
