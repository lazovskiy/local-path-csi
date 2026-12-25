# Design: the thin-LVM backend

This document is the contract of the thin-LVM backend. With this backend a pool stores every
volume as a thin logical volume of LVM. The other backend stores volumes as directories.

The document covers:

- what the administrator prepares;
- what the agent creates on the disk for a volume;
- how a pod gets a volume;
- how a volume is copied from one thin pool to another;
- what was tested before the code was written to rely on it.

A backend is the part of the agent that works with the disk. The interface that this backend
implements is described in [Volume migration and agent operations](migration.md#backends).

## Goals

- A pool whose volumes are block devices, each with its own filesystem. A workload cannot write
  more than the size of its volume, and it cannot write into another volume. This holds for any
  privileges the workload has inside the volume.
- A migration whose downtime does not grow with the size of the volume. The last pass of the
  copy sends only the blocks that have changed and reads nothing else.
- `volumeMode: Block`.
- Everything else works as in a directory pool: the trash, restored volumes, the accounting of
  pool space, fencing, the node labels of volumes, the agent operations.

Out of scope:

- CSI snapshots and clones;
- moving a volume between a thin pool and a directory pool (a change of StorageClass copies
  the files between such pools inside one node, see
  [a volume changes its StorageClass](storage-class-change.md));
- creating or extending a thin pool;
- repairing a filesystem;
- trimming volumes on a schedule.

## The pool

### What the administrator prepares

The administrator creates a volume group and a thin pool in it on every storage node. This is
the same kind of work as formatting and mounting the filesystem of a directory pool.

```sh
vgcreate --metadatasize 16m lpcsi /dev/nvme1n1
lvcreate --type thin-pool --zero y -l 90%FREE -n pool lpcsi
```

`--metadatasize` limits how many logical volumes the group can hold. Each of these is one
logical volume: a volume, an entry of the trash, an incoming copy, a snapshot. The passport of
each (see [Passport](#passport)) is stored in the metadata of the group. The default size,
1 MiB, is enough for about a thousand logical volumes.

The pool in the values of the chart:

```yaml
pools:
  - name: fast
    backend: thinLvm              # `directory` when not given
    volumeGroup: lpcsi            # {node} in the name stands for the name of the node
    thinPool: pool
    overcommit: 1.0
```

A pool of this backend has no `path`, `quota` or `requireMountpoint`.

### What the agent reports

Every time the agent reports its node, it examines the pool and writes the result into the
`LocalPathNode`:

```yaml
apiVersion: local-path-csi.domik.fi/v1alpha1
kind: LocalPathNode
metadata:
  name: node-a
status:
  pools:
    - name: fast
      backend: ThinLvm
      path: lpcsi/pool
      state: Ready
      quota: true
      capacityBytes: 107374182400
      allocatableBytes: 107374182400
      availableBytes: 96636764160
```

| Field of the pool status | Value for a thin pool |
|---|---|
| `backend` | `ThinLvm`. The field is not written for a directory pool. If a newer agent writes a value that this version does not know, the value is read as `Unknown`, and the controller creates no volume in such a pool. |
| `path` | `<volumeGroup>/<thinPool>`. |
| `state` | `Ready`. `Missing` when the volume group or the thin pool does not exist. `Unusable` when the thin pool exists but cannot hold volumes. |
| `message` | Why the pool is not `Ready`, or why a `Ready` pool accepts no more volumes. |
| `quota` | `true`: a volume cannot grow beyond its size. |
| `capacityBytes` | The size of the data of the thin pool. |
| `allocatableBytes` | `capacityBytes` multiplied by `overcommit`. `0` for a pool that is full: see [Room of a thin pool](#room-of-a-thin-pool). |
| `availableBytes` | The part of the data of the thin pool that is not written yet. |

`PoolState` gets an `Unknown` variant. It is used for a state that a newer agent writes and this
version does not know.

### When a pool is Unusable

A pool is `Unusable` in these cases:

- `<thinPool>` is not a thin pool.
- The thin pool cannot be activated. One example: the kernel has no thin-provisioning target
  because the module `dm_thin_pool` is not loaded. The agent cannot load a kernel module. The
  node has to load it.
- The thin pool does not zero the blocks that it gives to volumes (`--zero n`). A volume could
  then read the data that a deleted volume left in these blocks.
- The thin pool ignores discards (`--discards ignore`). The space that a volume frees would
  then never return to the pool.
- The kernel has no snapshot target because the module `dm_snapshot` is not loaded. The agent
  reads this from `dmsetup targets`. LVM requires this target before it creates any snapshot,
  including a snapshot of a thin volume. Without it no volume of the pool could be copied to
  another node.

Example:

```yaml
kind: LocalPathNode
status:
  pools:
    - name: fast
      backend: ThinLvm
      path: lpcsi/pool
      state: Unusable
      message: >-
        thin pool lpcsi/pool ignores discards, and what a volume frees would never come back
        to it: run lvchange --discards passdown lpcsi/pool
```

If the thin pool is not active, the agent activates it. In the volume group the agent creates
only its own volumes. It does not touch a logical volume whose name it did not give: see
[Volumes on disk](#volumes-on-disk).

## Volumes on disk

Every volume is a thin logical volume of the pool. The name of the logical volume says what it
is. `<pv>` is the name of the volume, which is the name of its PersistentVolume.

| Logical volume | What it is |
|---|---|
| `vol.<pv>` | The volume. |
| `new.<pv>` | A volume that is being created. It does not have a complete filesystem yet. |
| `incoming.<pv>` | The copy of a volume that is being moved to this node. It is never mounted for a pod. |
| `trash.<pv>.<expiry>` | A deleted volume, or the old copy that stayed on this node after the volume moved to another node. It is kept until `<expiry>`, a time in Unix seconds. It is not active. |
| `snap.<pv>.<time>` | A snapshot of the volume. A copy to another node reads it. The agent activates it for a pass of the copy and deactivates it when the pass ends. |

Example of a pool with one volume that is being copied to another node, and one deleted volume:

```
$ lvs -o lv_name,pool_lv lpcsi
  LV                                   Pool
  pool
  snap.pvc-0a1b.1798190000             pool
  trash.pvc-7f3e.1798276400            pool
  vol.pvc-0a1b                         pool
```

A logical volume with any other name does not belong to the driver, and the driver does not
touch it. The controller does not know how much space such a logical volume uses in the thin
pool. For this reason the thin pool should be used by the driver only.

### Which volume names fit

The name of the volume is a part of the names in the table above. A pool accepts a volume name
when both conditions hold:

- The longest of these names, `trash.<pv>.<expiry>`, fits into a device-mapper name. A
  device-mapper name has at most 127 characters. It consists of the group name, a `-` and the
  name of the logical volume, and every `-` inside the two names is doubled. For example, the
  device of `vol.pvc-0a1b` in the group `lpcsi-node-1` is `lpcsi--node--1-vol.pvc--0a1b`.
- LVM does not reserve the name. LVM reserves names that contain `_tdata`, `_tmeta` and similar
  strings.

The names that csi-provisioner gives fit when the group name has at most 64 characters, with
every `-` in it counted twice.

`CreateVolume` refuses a name that does not fit. A volume can get such a name in another way,
without `CreateVolume`. Such a volume waits, and its status says why. The same happens in a
directory pool with a name that cannot be a directory name.

### Passport

The passport of a volume is the description of the volume that is stored on the disk next to
its data. In a thin pool the passport is stored in the tags of the logical volume, one field
per tag. This has two advantages: the passport stays with the data when the logical volume is
renamed, and the agent can read it without activating anything.

| Tag | Field |
|---|---|
| `claim=<namespace>/<name>` | `spec.claim` |
| `class=<name>` | `spec.storageClass` |
| `mobility=`, `access=`, `mode=`, `grace=` | `spec.mobility`, `spec.accessMode`, `spec.dirMode`, `spec.deleteGraceSeconds` |
| `size=<bytes>` | `spec.sizeBytes`. The tag is needed because LVM rounds the size of the logical volume up to its extents. |
| `fs=<type>` | `spec.fsType` |
| `block` | `spec.volumeMode` is `Block` |
| `options=<base64>` | `spec.mountOptions`, a JSON list encoded in base64 |
| `moves=<n>` | How many times the volume has changed its node. |

Example. This `LocalPathVolume`:

```yaml
apiVersion: local-path-csi.domik.fi/v1alpha1
kind: LocalPathVolume
metadata:
  name: pvc-0a1b
spec:
  pool: fast
  node: node-a
  sizeBytes: 10737418240
  storageClass: local.fast
  claim: {namespace: prod, name: data-db-0}
  mobility: Pinned
  accessMode: ReadWriteOncePod
  dirMode: "0750"
  deleteGraceSeconds: 3600
  fsType: xfs
  mountOptions: [noatime]
```

has these tags on the logical volume `vol.pvc-0a1b`:

```
claim=prod/data-db-0
class=local.fast
mobility=Pinned
access=ReadWriteOncePod
mode=0750
grace=3600
fs=xfs
options=WyJub2F0aW1lIl0=
moves=0
size=10737418240
```

Notes:

- The name of the volume and the pool are not stored in tags: the agent takes them from the
  logical volume itself. The node is the node where the logical volume is found.
- A tag can contain letters, digits and the characters `_ + . - / = ! : # &`. This is enough
  for all values except mount options. For this reason the mount options are encoded in base64.
- When the PersistentVolume is created again for a
  [restored volume](../volume-lifecycle.md#approve-a-restored-volume), it gets its mount
  options from the tag `options`.
- `CreateVolume` refuses mount options whose tag would be longer than 1024 characters.

The driver writes some other tags too:

- `used=<bytes>` on an entry of the trash;
- `sealed`, `base=<uuid>`, `pass=<name>` and `mounts` on an incoming copy: see
  [Copies between two thin pools](#copies-between-two-thin-pools);
- `tree=<filesystem>` on an incoming copy that is written as files during a change of
  StorageClass: see [a volume changes its StorageClass](storage-class-change.md).

## Lifecycle of a volume

The agent decides what to do with a volume in the same way as for a directory volume (`plan`
in `src/agent.rs`). The backend does the work on the disk.

### When the volume exists

The volume exists when the volume group has the logical volume `vol.<pv>`. It does not matter
whether the logical volume is active.

If LVM cannot be asked, the answer is an error. The agent does not treat the volume as lost in
this case.

### Create

Nothing is visible under the name `vol.<pv>` until the volume is complete. The steps:

1. Remove `new.<pv>` if an earlier attempt left it.
2. Create the thin volume `new.<pv>` with the size of the volume and with the tags of its
   passport.
3. Create the filesystem.
4. Mount the filesystem in a private directory of the agent, set the mode of its root
   directory to `dirMode`, and unmount it. If the kernel of the node cannot mount this
   filesystem, the creation fails here, before the volume has any data.
5. Rename `new.<pv>` to `vol.<pv>`.

A `Block` volume skips steps 3 and 4. It is the device exactly as the thin pool gives it, and
such a device reads as zeros.

`NodePublishVolume` never creates a filesystem. If the filesystem of `vol.<pv>` is not the one
that the tags name, the driver does not repair it and does not replace it. The mount fails, and
the error message says so.

### Every pass

In every pass over a volume that exists, the agent does this:

1. Activates the logical volume if it is not active.
2. Extends the logical volume if it is smaller than `sizeBytes`.
3. Makes the tags equal to the passport.

The agent does not run `lvs` for every volume. One LVM report of the group is used for the
pass over all volumes of the pool. The agent trusts a report for two seconds. Every change
that the agent makes in the group discards the report.

### Expand

`ControllerExpandVolume` works as before:

1. It records the new size in the `LocalPathVolume`.
2. It waits until the agent reports that the size is applied.
3. It answers `node_expansion_required: false`.

The agent extends the logical volume in its next pass. It does not matter whether a pod uses
the volume. So the PersistentVolumeClaim shows the new size as soon as the logical volume has
it.

Then the filesystem has to grow. The driver grows it, not the kubelet: the node service does
not declare `EXPAND_VOLUME`. There are two places where the driver grows a filesystem:

- **In the pass of the agent.** If the volume is mounted, the agent grows its filesystem right
  after it extends the logical volume. The agent uses its own mount in its private directory
  for this, because all pods may have the volume mounted read-only.
- **In `NodePublishVolume`.** After every mount the driver grows the filesystem, before the pod
  gets the volume and before the mount is made read-only. This covers a volume that was
  extended while nothing had it mounted, and a volume whose PersistentVolume was created again.

If the filesystem is already as large as its device, the driver leaves it alone and does not
ask the kernel. The driver reads the size of the filesystem itself: from the superblock for
ext4, and from the geometry that XFS reports.

The reason: ext4 refuses to resize a filesystem that has a recorded error, even when the
requested size is its current size. Because the driver does not ask the kernel when there is
nothing to grow, such a volume can still be given to its pods. If such a volume does have to
grow, growing fails until the filesystem is repaired.

To grow a filesystem, the driver asks the kernel with an ioctl on a writable mount:
`EXT4_IOC_RESIZE_FS` for ext4, `XFS_IOC_FSGROWFSDATA` for XFS. It does not run `resize2fs` or
`xfs_growfs`: see [Assumptions checked](#assumptions-checked), items 7 and 17.

The tag `size` is written last. If an expansion is interrupted, the tag still has the old
value, and the next pass does the expansion again.

### Remove

The agent removes the volume with `lvremove`.

- The backend refuses to remove a volume while a pod uses it.
- `lvremove` fails while something else has the device open. The next pass tries again.
- The snapshots of the volume are removed first.

### Trash

The backend refuses to move a volume to the trash while a pod uses it. The steps:

1. Record how much space the volume uses, in the tag `used`. This is done now because a
   volume that is not active reports no usage.
2. Deactivate the logical volume.
3. Switch autoactivation off.
4. Rename the logical volume to `trash.<pv>.<expiry>`.

Each step is safe to repeat.

The agent empties the trash by the same rules as in a directory pool with quota.

To restore a volume, rename the entry back to `vol.<pv>`. The agent then restores the volume
in the same way as it restores a directory.

```sh
lvrename lpcsi trash.pvc-7f3e.1798276400 vol.pvc-7f3e
```

### Usage

The usage of a volume is the space that the thin pool has mapped for it. The usage goes down
when files are deleted, because the driver mounts every filesystem with `discard`. For a
`Block` volume, the workload decides what it gives back to the pool.

### The size a pod sees

A pod sees the size of the filesystem. This is a little less than the size of the volume. In a
directory pool the two sizes are equal.

## Giving a volume to a pod

Fencing is unchanged. `NodePublishVolume` reads the volume from the API server. It refuses when
the data of the volume is not on this node, or when `spec.node` of the volume is not this node.

There is no staging. The driver does not declare `STAGE_UNSTAGE_VOLUME`, and each pod gets its
own mount.

### Mounts

- **`NodePublishVolume`** activates `vol.<pv>` and mounts the device at the target path. It
  uses the filesystem type from the tag `fs`, the mount options from the request, and
  `discard`.
- **A second pod on the node** gets a second mount of the same device. The kernel keeps the
  filesystem options of the first mount and silently ignores the options of later mounts. The
  options are the same anyway, because the driver builds them from the same PersistentVolume.
- **A read-only mount** is made in two steps: a writable mount, which is then made read-only.
  A bind mount is made read-only in the same way today. The reason: the kernel refuses a
  read-only mount of a device that is already mounted writable.
- **The mount option `ro` is refused** for the same reason. It is an option of the filesystem,
  and all pods of the volume share the filesystem. To give a volume to a pod read-only, set
  `readOnly` in the volume of the pod.
- **A mount that could not be made as requested is removed, and the call fails.** This happens
  when the filesystem did not grow, or when the mount could not be made read-only.
- **`NodeUnpublishVolume`** unmounts the target path, as today, and removes it. The target
  path is a directory, or the file where a block device was bound.
- **`NodeGetVolumeStats`** answers for a path that shows the device of the volume. The numbers
  are the numbers of its filesystem.

A filesystem is not checked before it is mounted. The mount replays the journal. A problem
that the journal replay does not repair needs a human.

### When a volume is in use

A volume is in use while its device is mounted anywhere on the node. Mounts in the private
directory of the agent (`/run/local-path-csi/mounts`) do not count.

The agent finds the mounts of a device by the device numbers in `mountinfo`. It does not use
the device name in `mountinfo`, because that is the name the device had when it was mounted,
and the logical volume may have been renamed since.

### Why there is no staging

With one mount per pod, the question "is the volume in use" has one answer.

A staging mount stays while a pod that cannot start still wants the volume. This is the case
for a pod that returns to the source node of a migration. The last pass of the copy would have
to tell such a staging mount from a mount that a pod writes through. And the source node could
not move its old copy to the trash while the staging mount exists.

### Block volumes

A `Block` volume is given to a pod as the device node of its device. The driver binds the
device node at the target path (`Backend::attach`).

- **The target path is a file.** The driver creates it. The kubelet creates the directory
  above it.
- **Which device node is bound.** There are two device nodes for one device:

  | Device node | Owner and mode |
  |---|---|
  | `/dev/dm-<minor>` | On a node with udev, the udev rules of the node apply to it: `root:disk 0660`. |
  | `/dev/mapper/<group>-vol.<pv>` | LVM of the agent creates it without udev. It belongs to root only. |

  The driver binds `/dev/dm-<minor>` when it exists and is this device (`kernel_node`).
  Otherwise it binds the node in `/dev/mapper`. The container runtime gives the pod the owner
  and the mode of the node that is bound.
- **A volume is given in the mode it was created with.** `NodePublishVolume` refuses a `Block`
  volume that is requested as a filesystem, and a filesystem volume that is requested as a
  block device. It also refuses a block device requested from a directory pool. It refuses
  before it looks for anything on the disk. `ValidateVolumeCapabilities` confirms only the mode
  that the volume was created with.
- **In use.** The line of such a bind in `mountinfo` names the filesystem that contains the
  device node (`/dev`), not the device. So the agent looks at all mounts of that filesystem
  one by one. A mount whose mount point is a block device with the device numbers of the
  volume is a use of the volume (`bound_nodes` in `src/backend/thin_lvm.rs`). Nothing else
  shows the use: a bind does not open the device, and LVM deactivates a volume that is bound
  but not open.
- **Read-only** is recorded in the mount. It does not stop a writer: the kernel does not look
  at the mount when a device is opened.
- **`NodeGetVolumeStats`** returns the size of the device and no usage numbers. The driver
  does not know what the workload keeps on the device. For the same reason:
  - the agent does not export `local_path_csi_volume_used_bytes` for a `Block` volume;
  - the alert `LocalPathCsiVolumeAlmostFull`, which reads this metric, does not apply to a
    `Block` volume. The space that the pool has mapped is everything the workload has ever
    written, and a write inside the device does not fail when this number is high.

  `status.usedBytes` of the `LocalPathVolume` has the mapped space.
- **Remove and trash** are refused while the device node is bound for a pod
  (`ThinLvm::unused`). The driver checks this itself, because LVM only protects a device that
  is open, and a bound device node is not open.
- **Everything else is the same as for any volume**: the size, the passport, the trash, the
  copies, the accounting of pool space. A snapshot of a `Block` volume under a running pod is
  taken without telling the workload: there is no filesystem to freeze. The last pass of a
  move is made, as for any volume, when nothing has the device bound.

## What a StorageClass may ask

| | Directory pool | Thin pool |
|---|---|---|
| `csi.storage.k8s.io/fstype` | ignored | `ext4` (default) or `xfs`. Any other value is refused. `xfs` is also refused for a volume smaller than 300 MiB. The parameter is not read for a `Block` volume. |
| `mountOptions` | refused | passed to the mount, together with `discard`. `nodiscard` and `ro` are refused. |
| `volumeMode: Block` | refused | a device |
| `dirMode` | the mode of the directory | the mode of the root directory of the filesystem. It is stored for a `Block` volume too, where it changes nothing. |
| `inodesPerGiB` | the limit of the quota | refused unless it is zero: the filesystem has its own limit |
| `mobility`, `deleteGracePeriod` | as today | as today |

Example of a StorageClass for a thin pool:

```yaml
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: local-thin
provisioner: local-path.csi.domik.fi
parameters:
  pool: fast
  mobility: Pinned
  dirMode: "0770"
  csi.storage.k8s.io/fstype: xfs
mountOptions: [noatime]
```

`CreateVolume` learns the backend of the pool from the `LocalPathNode` of the node that the
scheduler picked. It records the filesystem type, the volume mode and the mount options in the
`LocalPathVolume`:

```yaml
kind: LocalPathVolume
spec:
  pool: fast
  fsType: xfs
  volumeMode: Filesystem
  mountOptions: [noatime]
```

Two readers need these fields: the agent that creates the volume, and the controller when it
creates the PersistentVolume of a restored volume.

## Tools

### What the image contains

The image of the agent contains every program that the backend runs. The node needs none of
them. The programs are installed from Alpine packages in the same way as `rsync`, without the
scripts of the packages:

- `lvm`;
- `dmsetup`;
- the thin-provisioning tools: `thin_check` (LVM runs it before it activates a thin pool),
  `thin_delta`, `thin_dump`;
- `mkfs.ext4`;
- `mkfs.xfs`, with its configuration files for older kernels.

The image has no shell. So the driver uses nothing that LVM does through a script
(`lvextend -r`, `fsadm`). No program grows a filesystem either: the agent asks the kernel.

### How commands are run

One module, `src/tools.rs`, runs every command. The rules:

- **Configuration.** Every LVM command gets `--config` with
  `activation{udev_sync=0 udev_rules=0 monitoring=0}` and `backup{backup=0 archive=0}`. The
  container has no udev to wait for, and it has no place to write backups of the metadata.
  With this configuration LVM creates the device nodes itself.
- **Devices.** LVM looks at every device of the node. The image has neither the filter nor the
  devices file of the node, and the configuration has no list of devices.
- **Scope.** Every command that changes something names the volume group. Two commands read
  more than the group: `vgs`, which tells whether the group exists, and `dmsetup status`,
  which tells how much every thin volume of the node has mapped.
- **Nested groups.** LVM does not look for physical volumes inside logical volumes (`scan_lvs`
  is off by default). So LVM does not see a volume group that a workload creates inside its
  volume.
- **Reports** are read as JSON (`--reportformat json --units b --nosuffix`).
- **One command at a time.** The agent runs one LVM command at a time on a node. The lock
  directory of LVM is the directory of the node (`/run/lock/lvm`). So a command that the
  administrator runs on the node waits for the command of the agent, and the reverse.
- **No kill.** The agent waits for an LVM command that takes long, and never kills it. The
  command may be in the middle of writing the metadata of the group.
- **Device check.** The agent opens a device as `/dev/mapper/<group>-<volume>`. Before that it
  compares the device numbers of this node with the numbers that LVM reports for the volume.

### What the chart mounts

When the values have a thin pool, the chart gives the agent:

- `/dev` of the node;
- `/run/lock/lvm` of the node;
- the directory where the kubelet publishes block volumes
  (`<kubeletDir>/plugins/kubernetes.io/csi/volumeDevices`);
- an empty directory for its private mounts.

The root filesystem of the container stays read-only: LVM writes nothing except its locks.

The chart also moves the termination message of the container out of `/dev`
(`terminationMessagePath: /termination-log`). Otherwise the container runtime would create the
file of the message in `/dev` of the node.

### Risks

| Risk | What happens | Measure |
|---|---|---|
| `mkfs` of the image creates a filesystem that the kernel of the node is too old for | The mount fails | XFS is created with the xfsprogs configuration for the newest long-term kernel that is not newer than the kernel of the node (`lts_*.conf`). ext4 is created with the defaults of `mke2fs`. Of the features that these defaults switch on, the one that an older kernel refuses is `metadata_csum_seed`, and it is in Linux since 4.4. Step 4 of [Create](#create) mounts the filesystem before the volume exists. |
| A filesystem created on a node with a newer kernel arrives on a node with an older kernel | It does not mount after the hand over | The receiving node mounts the copy read-only once, as soon as the copy equals a snapshot: see [Copy and Sync](#copy-and-sync) |
| The node has udev, and LVM of the agent creates device nodes too | Two writers of `/dev/mapper` | The agent compares the device numbers before it uses a device |
| Nothing extends the thin pool when it fills | Writes to every volume fail | See [Room of a thin pool](#room-of-a-thin-pool) |

## Copies between two thin pools

A volume of a thin pool moves to another node only as a stream of blocks, and only to a thin
pool. The operations, their chains, fencing and the hand over are the same as in the
[migration design](migration.md). The difference is in what one pass of the copy does.

Terms used below:

- **The source node** holds the volume. **The receiving node** gets the copy.
- **A pass** is one run of the copy: the source node takes a snapshot of the volume and sends
  what the copy does not have yet.
- **The copy equals a snapshot** when the copy has exactly the content of that snapshot.

### Which node can receive a volume

These nodes are not a target for a volume:

- A node where the pool with this name is a directory pool is not a target for a thin volume.
- A node where the pool is a thin pool is not a target for a directory volume.
- A node where the thin pool is in a volume group whose name is too long for the
  [names](#volumes-on-disk) that the volume gets there.

The controller decides by the backend and the path that the agent reports for the pool. It
checks this in three places: when a pod is attached on another node, when a migration is
admitted, and when a `Floating` volume that is released is offered to other nodes.

The agents check too. The receiving node asks for blocks when its pool stores logical volumes.
A source node whose pool stores the volume in another way refuses the request.

### A pass

1. The receiving node asks the source node for the volume. If it already has a copy, it names
   the snapshot that the copy equals: the uuid in the tag `base` of `incoming.<pv>`.
2. The source node keeps that snapshot and removes every other snapshot of the volume. The
   other snapshots belong to passes that never ended. Then it creates `snap.<pv>.<time>`, a
   thin snapshot of the volume.
3. The source node reads the difference from the metadata of the thin pool:
   - It reserves a metadata snapshot (`reserve_metadata_snap`), runs `thin_delta` on the two
     snapshots of the volume, and releases the metadata snapshot.
   - If there is no snapshot that the copy equals, it runs `thin_dump` on the new snapshot
     instead. Then everything that the snapshot has mapped must be written.
   - A thin pool has one metadata snapshot at a time. So the passes of one node do this step
     one after another.
   - If a metadata snapshot is still reserved when the turn of a pass comes, an agent died in
     the middle of this step. The pass releases that metadata snapshot first.
4. The source node answers with three things: the uuid of the new snapshot, the snapshot that
   the difference starts from, and the size of the volume. Then it sends the stream.
5. The receiving node prepares `incoming.<pv>`:
   - It removes the tag `base` and replaces the old tag `pass` with `pass=<name>`. The name
     belongs to this pass only.
   - It extends `incoming.<pv>` to the size of the volume.
   - If the difference starts from nothing, it removes the copy and creates an empty one with
     the tag `pass`.
   - LVM does not remove a copy whose device is open. While a thread of an earlier, stopped
     pass still has the device open, the new pass fails here and is repeated.
   - A pass opens the device before it starts the thread that writes. So a thread of an old
     pass never opens the copy of a later pass.
6. The receiving node applies the stream. When the stream has ended and is checked, the
   receiving node sets `base=<uuid of the new snapshot>` and removes any other `base`. It does
   this only if the copy still has the tag `pass` of this pass. A stopped pass may reach this
   point after the next pass has opened the copy and written a part of its stream. Such a pass
   is refused, and the copy stays equal to no snapshot.
7. The source node deactivates the snapshot and keeps it for the next pass.

The tags of `incoming.<pv>` during this:

| Moment | Tags of the copy |
|---|---|
| A pass is running (after step 5) | `pass=<name>` |
| The pass is complete (after step 6) | `pass=<name>`, `base=<uuid of the snapshot>` |

**A pass that was interrupted** leaves a copy without `base`, and the next pass sends the whole
volume. Continuing from the last snapshot would be wrong. Suppose the interrupted pass wrote a
block, and the volume then frees this block before the next snapshot. No later difference
names this block, so it would stay in the copy.

**A very large difference.** If the difference has more than about a million ranges, the
source node stops the list there and sends the rest of the volume as one range.

### The stream

The stream is a sequence of records. Each record has a kind, an offset and a length.

| Record | What the receiving node does |
|---|---|
| `WRITE`, with up to 1 MiB of data | Writes the data at the offset. |
| `DISCARD` | Discards the range (`BLKDISCARD`), reads it back, and writes zeros where it does not read as zeros. |
| `CHECK`, with a SHA-256, every 64 MiB | Syncs the device, reads back what was written since the last check, and compares the hash. |
| `SAME` | In a comparison: reads the range of the copy into the hash, see [Copy](#copy). |
| `END`, with a SHA-256 | The last check. A stream without `END` was interrupted. |

Notes:

- **Checks do not block the stream.** A separate thread reads back the data that a `CHECK`
  covers, while the receiving node continues to apply the stream. So the source node does not
  wait for a check. At most one check waits in the queue in addition to the check that is
  running. If the stream gets further ahead, it waits. A pass has ended when its `END` has
  arrived and every check is done.
- **Copying in parts.** When both agents can copy in parts, a pass and a comparison go over
  several connections. Each connection carries the records above inside chunks, and each chunk
  starts with a `SPAN` record: see [Copying a volume in parts](parallel-copy.md#blocks). The
  stream described here is used with an agent that does not list `parts` in its capabilities:
  an agent gets this stream from such an agent, and gives this stream to an agent that asks
  for it.
- **Direct I/O.** Both sides open their device with `O_DIRECT`.
- **Why zeros after a discard.** A thin pool discards only whole chunks of a discarded range.
  Two pools can have chunks of different sizes. So the receiving node writes zeros to what the
  discard left.
- **Compression and bandwidth.** The stream is compressed and limited in the same way as a
  copy of files (`transfer.compression`, `transfer.bandwidthLimitKiB`).

### Copy and Sync

`Copy` and `Sync` are types of `LocalCSIAgentOperation`. A `Copy` runs while the pods are
running. A `Sync` runs after they have stopped.

#### Copy

1. A `Copy` makes two passes while the pods are running.
2. Then it asks the source node for a comparison with the snapshot that the copy equals.
3. The source node sends the hash of everything that this snapshot has mapped, 64 MiB at a
   time. It sends no data.
4. The receiving node hashes the same ranges of the copy. It also checks that everything else
   that the copy has mapped reads as zeros.
5. The operation reports the uuid of the snapshot (`token`) and the time of the comparison
   (`verifiedAt`):

```yaml
kind: LocalCSIAgentOperation
spec:
  type: Copy
  volume: pvc-0a1b
  node: node-b
status:
  state: Copied
  token: 8sQmHc-...          # the uuid of the snapshot that the copy equals
  verifiedAt: "2026-12-25T10:15:00Z"
```

The comparison finds a block that `thin_delta` did not name. Reading back what was written
cannot find such a block.

If the copy differs, the receiving node removes it, and the next attempt starts from nothing.

#### Sync

1. A `Sync` makes one pass. The snapshot of this pass is taken while nothing on the source
   node has the volume mounted.
2. The source node looks for mounts under a lock. `NodePublishVolume` holds the same lock from
   the moment it reads the volume until the mount is made.
3. If `incoming.<pv>` exists and has a `base`, the pass sends the difference. Otherwise it
   sends the whole volume.
4. The receiving node seals the copy: it writes the tag `sealed` and the passport. Then it
   reports `state: Copied` with the `token`.

#### The trial mount

The receiving node mounts the copy of a volume with a filesystem once, in a directory of the
agent, and unmounts it. This checks that the kernel of the receiving node can mount the
filesystem.

- **When.** After the first pass of a `Copy`. Or after the pass of a `Sync` that had no `Copy`
  before it.
- **The copy must not change.** For the mount the agent makes the logical volume read-only
  (`lvchange -pr`) and makes it writable again after the mount. The mount does not replay the
  journal: `noload` for ext4, `norecovery,nouuid` for XFS. So the copy stays equal to its
  snapshot.
- **An agent that was stopped in the middle** leaves the copy read-only. The next attempt makes
  it writable when it tries the mount again. The hand over makes it writable too.
- **The result is recorded** in the tag `mounts` on `incoming.<pv>`. The tag stays when a pass
  sends a difference. It is removed together with a copy that is created again.
- **When the kernel refuses the filesystem**, the attempt fails with
  `does not mount the copy read-only`. The copy and its `base` stay. The next attempt tries to
  mount the copy before it asks the source node for anything. So a volume that does not mount
  costs its source node one snapshot and no more.
- **A `Block` volume** is not tried.

#### The hand over

The hand over renames `incoming.<pv>` to `vol.<pv>`.

#### verify: Checksum

`verify: Checksum` requires nothing more from this backend. The difference comes from the
metadata of the pool, not from the modification times of files.

### Snapshots on the source

A snapshot is needed while a copy is made from it. This is the case when one of these is true:

- A `Sync` that takes the volume from this node is not done.
- A `Copy` from this node is neither cancelled nor closed, and its copy is still kept on the
  receiving node or the volume is being moved to that node.

In every pass over its pool, the agent asks the API server for the operations of every volume
that has snapshots. It removes the snapshots that are not needed any more. Snapshots are also
removed when the volume is removed or moved to the trash.

A snapshot freezes the filesystem of a running pod for a moment. This happens twice in a
`Copy`.

The old copy that a volume left in the trash is not used as the start of the next copy. A
volume that returns to a node is copied whole.

## Room of a thin pool

### What the controller counts

The controller accounts a thin pool like any other pool: `allocatableBytes` minus the sizes of
the volumes. With `overcommit: 1.0` the volumes together cannot fill the pool.

The controller does not see three things:

- the trash;
- the snapshots of copies;
- the extra space that a volume uses because of a snapshot. When a block is overwritten while
  a snapshot holds it, the write takes a new block of the pool. This also happens in a volume
  that is full.

What happens when a thin pool runs out:

- A thin pool with no free block first holds the writes of all its volumes and then fails
  them.
- A thin pool whose metadata is full needs a repair with all its volumes stopped.

### The two levels

With every report of the volume group, the agent reads `data_percent`, `metadata_percent` and
`lv_metadata_size` of the thin pool (`Backend::fill`). It compares the data and the metadata
with two levels each (`backend::Fill`):

| The pool is | Data written | Metadata written | Key in the values of the pool |
|---|---|---|---|
| short of space | 90% | 60% | `data.reclaimAt`, `metadata.reclaimAt` |
| full | 95% | 70% | `data.closeAt`, `metadata.closeAt` |

The numbers in the table are the defaults for a pool that sets none (`config::FillLimits`). To
set other levels:

```yaml
pools:
  - name: fast
    backend: thinLvm
    volumeGroup: lpcsi
    thinPool: pool
    data:
      reclaimAt: 90
      closeAt: 95
    metadata:
      reclaimAt: 60
      closeAt: 70
```

The configuration is refused unless all of these hold:

- `reclaimAt` is above 0 and below `closeAt`;
- `closeAt` of the data is below 100;
- `closeAt` of the metadata is below 75.

### Where LVM itself stops

LVM itself creates no thin volume and no snapshot in a pool in two cases: all data of the pool
is written, or less than a quarter of the metadata is free (less than 4 MiB when the metadata
is larger than 16 MiB).

The driver treats a pool as full before that point, for two reasons. The last pass over a
volume that leaves the node needs a snapshot. And the node that receives a volume needs a
logical volume.

### What a snapshot costs

The cost of a snapshot depends on whether the volume is in use:

- A snapshot of a volume that a pod has mounted takes one block of the pool for every block
  that the pod overwrites.
- A snapshot of a volume that nothing has mounted takes no more space than it already has.

The agent decides "in use" by the mounts of the node, not by the type of the operation.

### A pool that is short of space

**1. The agent empties the trash early** (`agent::room_kept_by`). It does this in every pass
over the volumes of the pool.

- The trash must leave free the space that the volumes of the pool may still write. This is
  the same rule as in a directory pool with quota.
- In addition, the trash must leave free enough space to keep the pool from being short of
  data: `100 - data.reclaimAt` percent of the pool. With the default level this is a tenth of
  the pool.
- The entries that expire first are removed first.
- When the pool is short of metadata, the whole trash is removed. Nothing tells how much
  metadata one entry holds.

**2. The source node takes no snapshot of a volume in use** (`blocks::Volumes::snapshot`).

- The refusal goes to the receiving node as text. The receiving node writes it into the status
  of its operation and asks again later:

  ```yaml
  kind: LocalCSIAgentOperation
  spec:
    type: Copy
    volume: pvc-0a1b
    node: node-b
  status:
    message: >-
      ... thin pool lpcsi/pool has less than 10% of its data left: no copy is made of a
      volume in use until it has room
  ```

- A snapshot of a volume that nothing has mounted is still taken, for a `Copy` and for a
  `Sync`. So a volume can leave a pool that is full.

### A pool that is full

**1. The agent removes the snapshots of the volumes in use** (`Agent::forget_snapshots`,
`agent::snapshots_stay`). It does this in the same pass, after it has emptied the trash. It
does not matter which copy still needs these snapshots.

- A snapshot that a stream is reading is not removed. The next pass tries again.
- The copy that was made from a removed snapshot starts again:
  - Its next pass finds no snapshot that the copy equals, so the pass sends the whole volume.
  - If the copy was waiting for a comparison, the source node refuses the comparison. The
    attempt fails, and the next attempt starts with a whole pass.
  - This whole pass starts only when the pool is not short of space any more.
- The snapshots of a volume that is not in use stay.

**2. The pool accepts no more volumes** (`ThinLvm::examine`, `Fill::closed`). Such a pool is
called closed below.

- The agent reports the pool as `Ready` with `allocatableBytes: 0`. The `message` names what
  the pool is short of and the command that extends it:

  ```yaml
  kind: LocalPathNode
  status:
    pools:
      - name: fast
        backend: ThinLvm
        path: lpcsi/pool
        state: Ready
        allocatableBytes: 0
        message: >-
          thin pool lpcsi/pool is short of data: it was full, and takes no more volumes until
          more than 10% of its data is free; free some of it, or extend the pool with
          lvextend -L +<size> lpcsi/pool
  ```

- The controller creates no volume in this pool and moves no volume to it. It treats the pool
  like any pool without free space.
- The `LocalPathNode` gets the event `PoolFull`.

### When a closed pool opens

A closed pool opens when it is not short of anything any more. It is not enough that it is no
longer full. With the default levels: a pool that closed at 95% of data opens when its data
goes below 90%.

The reason: the volumes of a pool may write and free space around the level where the pool
closes. If the pool opened at the same level, it would open and close with every report.

More details:

- The agent keeps the "closed" state in the memory of its process. After a restart of the
  agent, a pool that is short of space but not full is open.
- The message names what the pool was closed for, and keeps the same text for as long as the
  pool is short of that. So the report of the node changes when the pool closes and when it
  opens. It does not change with every percent.

### Limits of this protection

- The agent acts once per pass. Volumes that write faster than that use the last blocks of the
  pool. The pool then holds their writes, and lets them continue when the snapshots are
  removed.
- A pod may overwrite more blocks than the pool has free, in the time that a copy takes. Such a
  volume is not copied while the pod is running: its snapshot is removed every time.
- A pool that fills while it receives a copy gets no special handling. The copy is a volume
  that is being moved to this pool, so the controller has already counted it. The trash is
  emptied for it as for any volume.

### Metrics and alerts

The metrics of a thin pool:

| Metric | Meaning |
|---|---|
| `local_path_csi_pool_capacity_bytes`, `local_path_csi_pool_available_bytes` | The size and the free space of the data. Every pool has these. |
| `local_path_csi_pool_metadata_capacity_bytes`, `local_path_csi_pool_metadata_available_bytes` | The size of the metadata and the part of it that is not written. |
| `local_path_csi_pool_snapshotted_volumes` | The number of volumes that have snapshots. |

The alerts:

| Alert | Fires when |
|---|---|
| `LocalPathCsiPoolLowOnSpace` | Less than a tenth of the data is free. |
| `LocalPathCsiPoolFull` | Nothing can be allocated in a pool that is `Ready`. |
| `LocalPathCsiPoolMetadataAlmostFull` | Half of the metadata is written. |

## Tests

- **`tests/thin_lvm.rs`**, ignored by `cargo test`, and **`e2e/thin-lvm.sh`**, which runs it in
  a privileged container on a loop device, as `e2e/xfs-quota.sh` does. They cover:
  - the lifecycle;
  - expansion of a mounted volume and of a volume that is not mounted;
  - the trash;
  - a creation that is interrupted at every step;
  - `Block` volumes;
  - the stream, whole and as a difference, between two pools with chunks of two sizes;
  - a pass that is interrupted;
  - a block that is changed behind the stream;
  - a pool that is filled and emptied;
  - a copy that is mounted on the node where it arrives, and a copy that the kernel refuses.
- **`tests/block_stream.rs`**: the stream between two agents over TLS, with files in place of
  devices.
- **`e2e/kind-thin-lvm.sh`**: a separate cluster with two storage nodes. Each node has a thin
  pool on a loop device, and LVM runs from the image of the driver. Among other things, the
  script tests block volumes and a migration whose copy does not mount. The nodes of kind
  share the kernel of the host, and a device-mapper name is unique in a kernel. So the volume
  group is named after the node: `volumeGroup: vg-{node}`.
- The machine that runs either script needs the modules `dm_thin_pool` and `dm_snapshot`. Both
  scripts load them when they are missing.

## Assumptions checked

All items were tried in a privileged Alpine 3.22 container (LVM 2.03.32, kernel 7.0) on a loop
device, without udev in the container and with the `--config` from
[How commands are run](#how-commands-are-run). An item names its own versions when they
differ.

1. **LVM works without udev and without a shell.** Creating pools, volumes and snapshots,
   renaming and removing them all worked. The device nodes in `/dev/mapper` existed after each
   command. A command takes 30 to 80 ms.
2. **Without `dm_thin_pool` in the kernel nothing can be created.** LVM cannot load the module
   from the container: `thin: Required device-mapper target(s) not detected in your kernel`.
3. **Tags.** LVM accepts `claim=prod/data-db-0`, `class=local.fast`, `a:b`, and base64 with
   `+`, `/` and `=`. It refuses a comma, a space and braces. It also accepts a tag of 2000
   characters.
4. **A mounted volume can be renamed.** `mountinfo` continues to show the old name with the
   same device numbers.
5. **One device mounts at two paths.**
   - The filesystem options are the options of the first mount. A later mount that asks for
     `nodiscard`, or for `discard` when the first mount had none, succeeds and changes nothing.
   - A read-only mount of a device that is mounted writable is refused (`EBUSY`). A writable
     mount that is made read-only afterwards works.
   - After the first mount is removed, the second mount still shows the volume, and the volume
     cannot be deactivated.
6. **The mode of the root directory** that is set through a private mount after `mkfs` is
   still there at the next mount, on ext4 and on XFS.
7. **Growing without a shell.**
   - `lvextend`, then `resize2fs <device>` or `xfs_growfs <mount>` on the mounted filesystem
     works. It also works when the volume was extended before it was mounted. When there is
     nothing to grow, both succeed in 3 to 4 ms.
   - But `resize2fs` uses the first mount of the device that it finds. When that mount is
     read-only, it fails with `Read-only file system`, even though another mount of the device
     is writable.
   - The ioctl of ext4 on a writable mount grows the filesystem in this situation, and so does
     the ioctl of XFS. Tried with LVM 2.03.35, kernel 7.0.
8. **A volume that is not active reports no usage.**
9. **`thin_delta`** on a metadata snapshot named the blocks that were written between two
   snapshots of a mounted volume, in a few milliseconds. A snapshot of a mounted XFS mounts
   read-only.
10. **`blkdiscard` on a thin volume** returns its blocks to the pool.
11. **The metadata of a volume group of the default size** (1 MiB, half of it usable) took 985
    thin volumes with the tags of a passport, about 530 bytes each. It refused the next one:
    `exceeds maximum metadata size`. A report of the group with 500 volumes took 31 ms. With
    `--metadatasize 16m` the group has 17 MiB of metadata.
12. **`discard`.** With the mount option, deleting 300 MiB of files brought the usage of the
    volume back to the value it had after `mkfs`, on ext4 and on XFS. Without the option the
    usage stayed.
13. **A volume group inside a volume** is not seen by LVM with its defaults. This also holds
    when a snapshot of that volume is active next to it. With `scan_lvs=1` LVM sees it.
14. **Names.** `trash.<pv>.<expiry>` with a name from csi-provisioner is accepted in a group
    whose name has 63 characters, one of them a hyphen. It is refused in a group whose name
    has 64 characters.
15. **A read-only root filesystem.** With the `--config` above, LVM of Alpine 3.24 (2.03.35)
    creates, extends, renames, deactivates and removes volumes in a container whose root
    filesystem is read-only and whose only writable directory is `/run/lock/lvm`. Without
    that directory every command fails: `File locking initialisation failed`.
16. **Without `thin_check` in the image** LVM activates a thin pool without checking it, and
    prints a warning with every command that activates it.
17. **`xfs_growfs` of Alpine** is in the package `xfsprogs-extra`, which depends on Python.
    With it the image grows from 12 MiB to 63 MiB. The configuration files of `mkfs.xfs` for
    older kernels are in the same package. The image takes only those files.
18. **`mkfs.xfs` 7.0.1** creates a filesystem on 300 MiB and refuses 299 MiB.
19. **A kubelet** (kind, one worker, LVM of the image on `/dev` of the node):
    - a pod starts on a volume with ext4 and on a volume with XFS;
    - a second pod gets the same volume read-only;
    - a claim grows with pods and without pods;
    - the agent restarts while a pod uses a volume.
20. **ext4 with a recorded error** (the state of the superblock was set with `debugfs`)
    mounts, and `EXT4_IOC_RESIZE_FS` on it fails with `EPERM`.
21. **A node that runs udev.** `tests/thin_lvm.rs` was run with `/dev` and `/run/lock/lvm` of
    a host that runs systemd-udevd (LVM 2.03.31 in the container, kernel 7.0). Every test
    passes, and nothing of the group is left in `/dev/mapper` afterwards.
22. **What differs between two snapshots.**
    - `thin_delta --metadata-snap` (thin-provisioning-tools 1.3.2) names ranges of blocks as
      `same`, `different`, `left_only` and `right_only`. The unit is a block of
      `data_block_size` sectors of the pool.
    - `thin_dump --metadata-snap --dev-id` names what one volume has mapped, as
      `single_mapping` and `range_mapping`.
    - The number of a volume in its pool and its uuid come from `lvs -o thin_id,lv_uuid`.
23. **A metadata snapshot.** A second `reserve_metadata_snap` fails while one is reserved.
    `release_metadata_snap` fails when none is reserved.
24. **A thin volume ignores a discard of a part of a chunk.** Whole chunks are unmapped.
    `BLKZEROOUT` leaves the chunks mapped.
25. **The space that a thin volume has not mapped** reads as zeros, at about 14 GB per second
    with `O_DIRECT`.
26. **A snapshot of a mounted XFS under write** took 80 ms.
27. **A snapshot outlives its volume.** It keeps its size when the volume is extended.
28. **Snapshots and activation.** LVM 2.03.31 refuses `--setautoactivation` for a snapshot.
    LVM 2.03.35 accepts it. Both versions mark a thin snapshot to be skipped at activation,
    and both activate it with `-K`.
29. **Two pools with chunks of 64 KiB and of 256 KiB.** A volume with files that were written,
    deleted and written again was copied from one pool to the other in three passes. The
    comparison after the second pass found the copy equal (`tests/thin_lvm.rs`).
30. **Two kubelets** (kind, two workers, a volume group for each):
    - a `Floating` volume on ext4 follows its pod to the other node and back;
    - a migration moves a `Pinned` volume on XFS to the other node under a pod that writes.
31. **Metadata of a thin pool that fills** (LVM 2.03.31, kernel 7.0). A pool of 2 GiB was
    created with the 4 MiB of metadata that LVM gives it. Of the metadata:
    - 11% was written when the pool was empty;
    - 24% with 95% of the data written, in order or at random;
    - 36% after a snapshot and after every 60th chunk was written again.
32. **Where LVM stops.**
    - With 77% of 4 MiB of metadata written, and with all data written, `lvcreate` of a thin
      volume and of a snapshot fails with "free space in thin pool reached threshold".
    - The source of LVM (`thin_pool_metadata_min_threshold`) requires this much free metadata:
      a quarter or 4 MiB, whichever is less.
    - Tags, `lvextend` of a thin volume and `lvremove` work in this state. `lvremove` of a
      snapshot returns metadata.
33. **A pool with no data left.**
    - The kernel holds the writes that need a block ("switching pool to out-of-data-space
      (queue IO) mode").
    - A writer that waited continued without an error when a snapshot was removed. In another
      run it continued when the pool was extended with `lvextend -L`.
    - `lvextend --poolmetadatasize` extended the metadata of a pool in use.
34. **A pool that is filled** (`tests/thin_lvm.rs`, a pool of 600 MiB):
    - with 90% of its data written, it gives no snapshot of the volume that is mounted;
    - with 95% it is reported `Ready` with nothing to allocate, and it stays so with 94%;
    - it gives a snapshot of the volume when the volume is not mounted;
    - after the files are deleted, it is open again.
35. **A migration from a pool that fills** (kind, a pool of 512 MiB on each node).
    - The pod overwrites its file after the copy is made. The agent removes the snapshot while
      the migration waits for the pod to stop. The migration succeeds, and the file is
      complete.
    - A volume written up to 96% of the pool closes the pool for a new claim. The claim gets
      its volume when the file is deleted.
36. **Without `dm_snapshot` in the kernel no snapshot is created** (LVM 2.03.31, kernel 7.0,
    the module unloaded).
    - `lvcreate -s` of a thin volume fails with
      `snapshot: Required device-mapper target(s) not detected in your kernel`, because LVM
      cannot load the module from the container.
    - A thin volume is still created. A snapshot that was created earlier is activated and
      removed.
    - `dmsetup targets` has no line `snapshot` in this state.
37. **The device node of a device, bound at a file** (LVM 2.03.31, kernel 7.0).
    - The line in `mountinfo` has the device numbers of the filesystem of `/dev`, and the path
      of the device node in that filesystem as its root. The mount point is a block device
      with the device numbers of the volume.
    - The bind does not open the device: its open count stays 0, and `lvchange -an` succeeds
      with the bind in place.
    - A write through a read-only bind succeeds.
    - After `lvextend`, the size that is read through the bind shows the new value at once.
    - The file cannot be removed while the bind exists (`EBUSY`). It is an empty file again
      after the unmount.
38. **The kubelet and a block volume** (kind, the Kubernetes version of
    `e2e/kind-thin-lvm.sh`).
    - The kubelet calls `NodePublishVolume` with a target path under
      `/var/lib/kubelet/plugins/kubernetes.io/csi/volumeDevices/publish/<pv>/<pod uid>`. It
      has created the directory of that path.
    - The kubelet binds that path once more at `.../volumeDevices/<pv>/dev/<pod uid>` and sets
      up a loop device on it.
    - The pod gets the device node as `root:root 0600`, as LVM of the agent created it on a
      node without udev. A container of user 1000 with `fsGroup` cannot open it.
    - A pod with `readOnly: true` in its volume reads the device and cannot open it for
      writing (`EPERM`).
    - The kubelet calls `NodeGetVolumeStats` for the path and reports the size as the capacity
      of the volume.
    - After the pods are deleted, no mount and no file of the volume is left.
39. **Who owns the device in a pod** (kind, containerd 2.2.0, a local PersistentVolume with
    `volumeMode: Block` on a loop device, a container of user 1000).
    - The device node in the pod has the owner and the mode of the device node on the host.
    - With `root:root 0600` the container cannot open it.
    - With `root:disk 0660` the container can open it when `supplementalGroups` or `fsGroup`
      has the group `disk`. `fsGroup` changes neither the owner nor the mode.
    - With `device_ownership_from_security_context = true` in the CRI settings of containerd,
      the device node belongs to `runAsUser` and `runAsGroup` of the container, the mode is
      unchanged, and the container writes to the device.
    - The driver sets neither the owner nor the mode. They are what LVM, or udev of the node,
      gave the device node.
40. **A read-only mount that leaves the device unchanged** (LVM 2.03.31, kernel 7.0). A thin
    snapshot of ext4 and a thin snapshot of XFS, each taken from a mounted filesystem, is
    hashed, mounted, unmounted, and hashed again.
    - With `ro,noload` for ext4 and `ro,norecovery,nouuid` for XFS the hash is the same while
      a process only writes files.
    - With a file that was deleted while a process has it open, ext4 changes the device anyway
      (`orphan cleanup on readonly fs` in the kernel log). XFS does not.
    - On a logical volume that is made read-only with `lvchange -pr`, ext4 skips this
      (`write access unavailable, skipping orphan cleanup`). Both filesystems mount, and the
      hash is the same.
    - `lvchange -pr` and `-prw` work on an active thin volume. They fail (exit code 5) when
      the volume is already in the requested state.
    - XFS refuses the snapshot with `ro` alone while the filesystem that it was taken from is
      mounted: the two have the same uuid.
    - ext4 whose superblock has one bit changed among the incompatible features is refused
      with `ro,noload`, because the checksum of the superblock does not match.
41. **The device nodes on a storage node with udev** (Ubuntu 26.04, kernel 7.0, the agent with
    `/dev` of the node).
    - The device node that LVM of the agent creates, `/dev/mapper/<group>-vol.<pv>`, is
      `root:root 0600`.
    - `/dev/dm-<minor>` of the same device is `root:disk 0660`.
    - A pod of user 1000 with `fsGroup: 2000` that is given the first one cannot open it.
42. **A pod of a user other than root, and the device node of the kernel** (kind, where nobody
    creates `/dev/dm-<minor>` for a new device).
    - The pod is given the device node of `/dev/mapper`. A container of user 1000 with the
      group `disk` cannot open it.
    - With `/dev/dm-<minor>` created by hand as udev creates it (`root:disk 0660`), a container
      of user 1000 with `fsGroup: 6` gets the device as `root:disk 0660` and writes to it.
      `mountinfo` names `/dm-<minor>` for both mounts of the kubelet. Nothing of the volume is
      mounted after the pod is deleted.

Not tried yet:

- a pod of a user other than root with a block volume on a storage node with udev;
- a node that sees the device of the volume group by several paths (multipath);
- a pool that fills while it receives a copy;
- a pool whose metadata fills: the levels of the metadata are tested as numbers only;
- two nodes with kernels of two versions.

## What is implemented

Everything in this document is implemented:

- the pool and the accounting of its space;
- the lifecycle of a volume with a filesystem and of a `Block` volume;
- giving a volume to pods;
- copies between two thin pools, with their trial mount.

The code is in `src/backend/thin_lvm.rs`, `src/tools.rs`, `src/blocks.rs` and `src/moving.rs`.
