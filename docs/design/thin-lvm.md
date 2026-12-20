# Design: the thin-LVM backend

This document is the contract for keeping volumes as thin logical volumes of LVM, next to the
pools that keep them as directories. It covers what the administrator prepares, what the agent
makes of a volume on the disk, how a pod gets it, how a volume travels between two thin pools,
and what was tried before the code that relies on it. The seam the backend plugs into is
described in [Volume migration and agent operations](migration.md#backends).

## Goals

- A pool whose volumes are block devices with a filesystem of their own: a workload cannot write
  past its volume or into another one, whatever its privileges inside the volume.
- A migration whose downtime does not grow with the size of the volume: the last pass sends the
  blocks that changed, and reads nothing else.
- `volumeMode: Block`.
- The rest stays as it is for directories: the trash, the volumes that come back, the room of a
  pool, the fence, the labels of the nodes, the operations.

Out of scope: CSI snapshots and clones, moving a volume between a thin pool and a directory pool,
creating or extending a thin pool, repairing a filesystem, trimming volumes on a schedule.

## The pool

The administrator creates a volume group and a thin pool in it on every storage node, as they
format and mount the filesystem of a directory pool today:

```sh
vgcreate --metadatasize 16m lpcsi /dev/nvme1n1
lvcreate --type thin-pool --zero y -l 90%FREE -n pool lpcsi
```

`--metadatasize` bounds how many logical volumes the group holds: every volume, entry of the
trash, incoming copy and snapshot is one, and its passport is in the metadata of the group. The
default of 1 MiB holds about a thousand.

```yaml
pools:
  - name: fast
    backend: thinLvm              # `directory` when not given
    volumeGroup: lpcsi            # {node} in the name stands for the name of the node
    thinPool: pool
    overcommit: 1.0
```

A pool of this backend has no `path`, `quota` or `requireMountpoint`.

The agent examines the pool on every report and writes what it finds into the `LocalPathNode`:

| Field of the pool status | Thin pool |
|---|---|
| `backend` | `ThinLvm`. Not written for a directory pool. A value a newer agent writes is read as `Unknown`, and the controller makes no volume in such a pool. |
| `path` | `<volumeGroup>/<thinPool>`. |
| `state` | `Ready`; `Missing` when the group or the pool is not there; `Unusable` when it is there and cannot hold volumes. |
| `message` | Why the pool is not `Ready`, or why a pool that is `Ready` takes no more volumes. |
| `quota` | `true`: a volume cannot grow past its size. |
| `capacityBytes` | The size of the data of the thin pool. |
| `allocatableBytes` | `capacityBytes` times `overcommit`; `0` for a pool that is full: see [Room of a thin pool](#room-of-a-thin-pool). |
| `availableBytes` | What of the data of the thin pool is not written yet. |

A pool is `Unusable` when:

- `<thinPool>` is not a thin pool;
- it cannot be activated - for one, when the kernel has no thin-provisioning target
  (`dm_thin_pool` is not loaded). The agent cannot load a module: the node has to;
- the thin pool does not zero the blocks it hands out (`--zero n`): a volume could read what a
  removed volume left there;
- the thin pool ignores discards (`--discards ignore`): what a volume frees would never come
  back to the pool;
- the kernel has no snapshot target (`dm_snapshot` is not loaded; read from `dmsetup targets`):
  LVM asks for it before it makes a snapshot, of a thin volume too, and no volume of the pool
  could be copied to another node.

The agent activates the thin pool when it is not active. It creates nothing in the group but its
own volumes, and touches no logical volume whose name it did not give: see below.

`PoolState` gets an `Unknown` variant for a state a newer agent writes.

## Volumes on disk

Every volume is a thin logical volume of the pool. The name says what it is:

| Logical volume | What it is |
|---|---|
| `vol.<pv>` | The volume. |
| `new.<pv>` | A volume that is being created: it has no complete filesystem yet. |
| `incoming.<pv>` | The copy of a volume that is moving to this node. Never mounted. |
| `trash.<pv>.<expiry>` | A deleted volume, or the copy a volume left behind when it moved. Kept until `<expiry>`, in Unix seconds. Not active. |
| `snap.<pv>.<time>` | A snapshot of the volume that a copy to another node reads. Activated for a pass, and deactivated when the pass ends. |

A logical volume of another name is not the driver's and is left alone. What it occupies in the
thin pool is not known to the controller, so the pool should be the driver's alone.

The name of a volume is a part of these names. A pool takes a name when the longest of them fits
into a device-mapper name (127 characters with the group, every `-` doubled) and LVM does not
reserve it (`_tdata`, `_tmeta` and the like inside it). The names csi-provisioner gives fit when
the name of the group, its every `-` counted twice, is up to 64 characters long. `CreateVolume`
refuses a name that does not fit, and a volume that got such a name some other way waits with
the reason in its status, as it does when its name cannot be a directory.

### Passport

The passport of a volume is kept in the tags of its logical volume, one field per tag, so that it
stays with the data through a rename and can be read without activating anything:

| Tag | Field |
|---|---|
| `claim=<namespace>/<name>` | `spec.claim` |
| `class=<name>` | `spec.storageClass` |
| `mobility=`, `access=`, `mode=`, `grace=` | `spec.mobility`, `spec.accessMode`, `spec.dirMode`, `spec.deleteGraceSeconds` |
| `size=<bytes>` | `spec.sizeBytes`: LVM rounds the size of the logical volume up to its extents. |
| `fs=<type>` | `spec.fsType` |
| `block` | `spec.volumeMode` is `Block` |
| `options=<base64>` | `spec.mountOptions`, a JSON list in base64 |
| `moves=<n>` | How many times the volume had changed its node. |

The name and the pool are those of the logical volume, the node is the node. A tag holds letters,
digits and `_ + . - / = ! : # &`, which is enough for these values but not for mount options,
hence the base64. The PersistentVolume that is created again for a
[restored volume](../volume-lifecycle.md#approve-a-restored-volume) gets its mount options from
there. `CreateVolume` refuses mount options whose tag would be longer than 1024 characters.

Other tags the driver writes: `used=<bytes>` on an entry of the trash, `sealed`, `base=<uuid>`,
`pass=<name>` and `mounts` on an incoming copy.

## Lifecycle of a volume

The agent decides as it does for a directory (`plan` in `src/agent.rs`); the backend does it.

**The volume is there** when the group has `vol.<pv>`, active or not. When LVM cannot be asked, the
answer is an error, and the volume is not taken for lost.

**Create.** Nothing of the volume is visible under its name until it is complete:

1. remove `new.<pv>` if an earlier attempt left it;
2. create the thin volume `new.<pv>` of the size of the volume, with the tags of its passport;
3. make the filesystem;
4. mount it in a private directory of the agent, set the mode of its root to `dirMode`, unmount.
   A filesystem the kernel of the node cannot mount fails here, before the volume has data;
5. rename `new.<pv>` to `vol.<pv>`.

A `Block` volume skips the steps 3 and 4: it is the device as the thin pool hands it out, which
reads as zeros.

`NodePublishVolume` never makes a filesystem. A `vol.<pv>` whose filesystem is not what the tags
say is not repaired and not replaced: the mount fails, and the message says so.

**Every pass** over a volume that is there: activate it if it is not active; extend it when it is
smaller than `sizeBytes`; bring the tags in line. One report of LVM, believed for two seconds,
serves a pass over all volumes of the pool, and every change the agent makes drops it.

**Expand.** `ControllerExpandVolume` works as before: it records the size, waits until the agent
reports it applied and answers `node_expansion_required: false`. The agent extends the logical
volume on its next pass, whether a pod has the volume or not, so the PersistentVolumeClaim shows
the new size as soon as the logical volume has it.

The filesystem follows, and the driver grows it, not the kubelet (no `EXPAND_VOLUME` on the
node):

- the agent grows the filesystem of a mounted volume right after it extends the logical volume,
  through a mount of its own in its private directory: the pods may all have the volume
  read-only;
- `NodePublishVolume` grows the filesystem after every mount, before the pod gets the volume and
  before the mount is made read-only. That covers a volume that was extended while nothing had
  it mounted, and one whose PersistentVolume was made again.

A filesystem that is as large as its device is left alone, and the kernel is not asked: the size
is read from the superblock of ext4, and from the geometry XFS reports. ext4 refuses to resize a
filesystem that has an error on record, to its own size too, and a volume with nowhere to grow
is not kept from its pods by that. Growing such a volume fails until the filesystem is repaired.

The kernel is asked to grow a filesystem (`EXT4_IOC_RESIZE_FS`, `XFS_IOC_FSGROWFSDATA` on a
writable mount), not `resize2fs` or `xfs_growfs`: see [Assumptions checked](#assumptions-checked).

The tag `size` is written last: an expansion that was interrupted is done again on the next
pass.

**Remove.** `lvremove`. It is refused while a pod is given the volume, and fails while something
else has it open; the next pass tries again. The snapshots of the volume go first.

**Trash.** Refused while a pod is given the volume. Record what the volume occupies in the tag
`used` (a volume that is not active reports nothing), deactivate, switch autoactivation off, rename to `trash.<pv>.<expiry>`. Each step is safe
to repeat. The agent's rules for emptying the trash are those of a directory pool with quota.
To get a volume back, rename the entry to `vol.<pv>`; the agent brings it back as it does a
directory.

**Usage** is what the thin pool has mapped for the volume. It goes down as the files are
removed: the driver mounts every filesystem with `discard`. What a `Block` volume gives back is
up to its workload.

**The size a pod sees** is the size of the filesystem, a little under the size of the volume. In
a directory pool the two are equal.

## Giving a volume to a pod

The fence is unchanged: `NodePublishVolume` reads the volume from the API server and refuses a
node that does not hold it or is not to keep it.

There is no staging. The driver does not declare `STAGE_UNSTAGE_VOLUME`, and each pod gets a
mount of its own:

- `NodePublishVolume` activates `vol.<pv>` and mounts the device at the target path, with the
  filesystem type of the tag, the mount options of the request and `discard`. A second pod of the
  node gets a second mount of the same device. The kernel keeps the options of the first mount
  and says nothing about the others; they are the same, since the driver builds them from the
  same PersistentVolume.
- A read-only mount is a writable mount made read-only in a second step, as a bind mount is
  today: the kernel refuses a read-only mount of a device that is mounted writable. The mount
  option `ro` is refused for the same reason: it is of the filesystem, which the other pods of
  the volume share. A pod gets a volume read-only with `readOnly` of its volume.
- A mount that could not be made as asked - the filesystem did not grow, the mount did not
  become read-only - is taken away, and the call fails.
- `NodeUnpublishVolume` unmounts the target path, as today, and removes it: a directory, or
  the file a device was bound at.
- `NodeGetVolumeStats` answers for a path that shows the device of the volume, with the figures
  of its filesystem.

**A volume is in use** while its device is mounted anywhere on the node, the private directory
of the agent (`/run/local-path-csi/mounts`) aside. A mount is told by the device numbers of its line in `mountinfo`, not by the
name there: the name is the one the device had when it was mounted.

### Block volumes

A `Block` volume is given as the node of its device, bound at the target path
(`Backend::attach`):

- The target path is a file, which the driver makes: the kubelet makes the directory above it.
- **Which node is bound.** `/dev/dm-<minor>` when it is there and is that device (`kernel_node`),
  and else the node LVM of the agent made in `/dev/mapper`. The runtime gives the pod the owner
  and the mode of the node that is bound. On a node with udev the first is the node its rules
  apply to (`root:disk 0660`), while the second is made without udev and belongs to root alone.
- A volume is given the way it was made. `NodePublishVolume` refuses a `Block` volume asked for
  as a filesystem and the other way round, and a block device asked of a directory pool, before
  it looks for anything on the disk. `ValidateVolumeCapabilities` confirms only the mode the
  volume was made with.
- **In use.** The line of such a bind in `mountinfo` names the filesystem the node is in
  (`/dev`), not the device. The mounts of that filesystem are looked at one by one, and the ones
  whose mount point is a block device with the numbers of the volume are its uses
  (`bound_nodes` in `src/backend/thin_lvm.rs`). Nothing else tells: a bind does not open the
  device, and LVM deactivates a volume that is bound and not open.
- **Read-only** is recorded in the mount and changes nothing for a writer: the kernel does not
  look at the mount when a device is opened.
- `NodeGetVolumeStats` gives the size of the device, and no figures of use: the driver does not
  know what the workload keeps on it. For the same reason the agent does not export
  `local_path_csi_volume_used_bytes` for a `Block` volume, and the alert
  `LocalPathCsiVolumeAlmostFull`, which reads it, is not for such a volume: what the pool has
  mapped is what the workload ever wrote, and a write within the device does not fail for it.
  `status.usedBytes` of the volume has the figure.
- Removal and the trash are refused while the node is bound for a pod (`ThinLvm::unused`): LVM
  holds on only to a device that is open, which a bound node is not.
- The size, the passport, the trash, the copies and the room of the pool are those of any
  volume. A snapshot of a `Block` volume under a running pod is made without a word to the
  workload: there is no filesystem to freeze. The last pass of a move is made, as for any
  volume, when nothing has the device bound.

Why no staging: with a mount per pod, "in use" is one question with one answer. A staging mount
stays while a pod that cannot start still wants the volume, as the pod that comes back to the
source of a migration does; the last pass would have to tell it from a mount a pod writes
through, and the source could not put its copy away while it is there.

A filesystem is not checked before it is mounted. The mount replays the journal; what that does
not repair needs a human.

## What a StorageClass may ask

| | Directory pool | Thin pool |
|---|---|---|
| `csi.storage.k8s.io/fstype` | ignored | `ext4` (default) or `xfs`; anything else is refused, and so is `xfs` for a volume of less than 300 MiB. Not looked at for a `Block` volume |
| `mountOptions` | refused | passed to the mount, with `discard`; `nodiscard` and `ro` are refused |
| `volumeMode: Block` | refused | a device |
| `dirMode` | mode of the directory | mode of the root of the filesystem; kept with a `Block` volume, where it changes nothing |
| `inodesPerGiB` | limit of the quota | refused unless zero: the filesystem has its own |
| `mobility`, `deleteGracePeriod` | as today | as today |

`CreateVolume` learns the backend of the pool from the `LocalPathNode` of the node the scheduler
picked. The filesystem type, the volume mode and the mount options are recorded in the
`LocalPathVolume` (`spec.fsType`, `spec.volumeMode`, `spec.mountOptions`), for the agent that
creates the volume and for the PersistentVolume of a volume that comes back.

## Tools

The image of the agent carries what the backend runs, installed like `rsync` from the packages of
Alpine, without their scripts: `lvm`, `dmsetup`, the tools of thin provisioning (`thin_check`,
which LVM runs before it activates a thin pool, `thin_delta`, `thin_dump`), `mkfs.ext4`,
`mkfs.xfs` with its configurations for older kernels. The node needs none of them. The image has
no shell, so nothing that LVM does through a script is used (`lvextend -r`, `fsadm`), and no
program grows a filesystem: the agent asks the kernel.

One module (`src/tools.rs`) runs every command:

- Every LVM command gets `--config` with `activation{udev_sync=0 udev_rules=0 monitoring=0}` and
  `backup{backup=0 archive=0}`: the container has no udev to wait for and no place to write
  backups of the metadata to. LVM then makes the device nodes itself.
- LVM looks at every device of the node: the image has neither the filter nor the devices file
  of the node, and the configuration has no list of devices. Every command that changes
  something names the group. Two read more than the group: `vgs`, which tells whether the group
  is there, and `dmsetup status`, which tells what every thin volume of the node has mapped. LVM does not look for physical volumes inside logical volumes (`scan_lvs` is off by
  default), so a group that a workload makes inside its volume is not seen.
- Reports are read as JSON (`--reportformat json --units b --nosuffix`).
- One LVM command runs at a time on a node. The lock directory of LVM is the node's
  (`/run/lock/lvm`), so a command the administrator runs on the node waits for the agent's and
  the other way round.
- An LVM command that takes long is waited for, never killed: it may be in the middle of writing
  the metadata of the group.
- A device is opened as `/dev/mapper/<group>-<volume>`, after its device numbers are compared
  with what LVM reports for the volume.

The chart gives the agent `/dev` and `/run/lock/lvm` of the node and an empty directory for its
private mounts, when the values have a thin pool. The root filesystem of the container stays
read-only: LVM writes nothing but its locks. The termination message of the container is moved
out of `/dev`, where the container runtime would make its file on the node.

| Risk | What happens | Measure |
|---|---|---|
| `mkfs` of the image makes a filesystem the kernel of the node is too old for | The mount fails | XFS is made with the configuration of xfsprogs for the newest long-term kernel that is not newer than the node's (`lts_*.conf`). ext4 is made with the defaults of `mke2fs`: of the features it switches on, the one an older kernel refuses, `metadata_csum_seed`, is in Linux since 4.4. Step 4 of the creation mounts the filesystem before the volume exists |
| A filesystem made on a node with a newer kernel arrives on a node with an older one | It does not mount after the handover | The receiver mounts the copy read-only once, as soon as it equals a snapshot: see [Copy and Sync](#copy-and-sync) |
| The node has udev, and LVM of the agent makes device nodes too | Two writers of `/dev/mapper` | The device numbers are compared before a device is used |
| Nothing extends the thin pool when it fills | Writes to every volume fail | See [Room of a thin pool](#room-of-a-thin-pool) |

## Copies between two thin pools

A volume of a thin pool travels only as a stream of blocks, and only to a thin pool. The
operations, their chains, the fence and the handover are those of the
[migration design](migration.md); what differs is what a pass is.

A node whose pool of that name keeps directories is no target for the volume, and a thin pool is
none for a volume that is a directory. Neither is a thin pool in a volume group whose name is too
long for the [names](#volumes-on-disk) the volume gets there. The controller goes by the backend
and the place the agent reports for the pool: when a pod is attached on another node, when a
migration is admitted, and when a volume that is let go is offered to other nodes. The receiver asks for blocks when its pool
keeps logical volumes, and a source whose pool keeps the volume another way refuses.

### A pass

1. The receiver asks the source for the volume and names the snapshot its copy equals, when it
   has a copy: the uuid in the tag `base` of `incoming.<pv>`.
2. The source keeps that snapshot and removes every other snapshot of the volume: those are of
   passes that never ended. It makes `snap.<pv>.<time>`, a thin snapshot of the volume.
3. The source reads what differs from the metadata of the thin pool: it reserves a metadata
   snapshot (`reserve_metadata_snap`), runs `thin_delta` on the two snapshots of the volume, and
   releases it. Without a snapshot the copy equals it runs `thin_dump` on the new one instead:
   everything the snapshot has mapped is to be written. A thin pool has one metadata snapshot at
   a time, so the passes of a node take turns for this step. A metadata snapshot that is still
   reserved when the turn comes - an agent died in the middle - is released first.
4. The source answers with the uuid of the new snapshot, the snapshot the difference starts
   from, and the size of the volume. Then it sends the stream.
5. The receiver removes the tag `base`, sets `pass=<a name of this pass alone>` in place of the
   one that was there, and extends `incoming.<pv>` to the size of the volume. When the source
   starts from nothing, the receiver removes the copy and creates it empty, with that tag. LVM
   does not remove a copy whose device is open: while a thread of a pass that was stopped
   still has it, the new pass fails here and is made again. A pass opens the device before it
   starts the thread that writes, so such a thread never opens the copy of a later pass.
6. The receiver applies the stream. When the stream has ended and is checked, it sets
   `base=<uuid of the new snapshot>` and removes any other `base` - when the copy still has the
   `pass` of this pass. A pass that was stopped may get here after the next one has opened the
   copy and written a part of its stream: it is refused, and the copy stays equal to no
   snapshot.
7. The source deactivates the snapshot. It keeps it for the next pass.

A pass that was cut short leaves a copy without `base`, and the next pass sends the whole
volume. Going on from the last snapshot would not do: a block that the pass wrote, and that the
volume lets go before the next snapshot, is named by no later difference.

A difference of more than about a million ranges is cut there, and the rest of the volume is
sent as one range.

### The stream

The stream is a row of records. Each has a kind, an offset and a length:

| Record | What the receiver does |
|---|---|
| `WRITE`, with up to 1 MiB of data | Writes the data at the offset. |
| `DISCARD` | Lets the range go (`BLKDISCARD`), reads it back, and writes zeros where it does not read as zeros. |
| `CHECK`, with a SHA-256, every 64 MiB | Syncs the device, reads back what was written since the last check, and compares the hash. |
| `SAME` | In a comparison: reads the range of the copy into the hash, see below. |
| `END`, with a SHA-256 | The last check. A stream without it was cut short. |

What a `CHECK` covers is read back by a thread of its own, while the receiver takes the stream
further: the node that sends is not kept waiting for a check. At most one check waits besides
the one that is being made; a stream further ahead waits. A pass has ended when its `END` came
and every check was made.

Between two agents that both copy in parts, a pass and a comparison travel over several
connections, each with the records above inside chunks that start with a `SPAN`: see
[Copying a volume in parts](parallel-copy.md#blocks). The stream above is what an agent gets
from one that does not say `parts` among its capabilities, and gives to one that asks for it.

Both sides open their device with `O_DIRECT`. A thin pool lets go only the whole chunks of a
discard, and two pools need not have chunks of one size: hence the zeros. The stream is
compressed and paced as a copy of files is (`transfer.compression`,
`transfer.bandwidthLimitKiB`).

### Copy and Sync

- **A `Copy`** makes two passes while the pods run. Then it asks the source for a comparison
  with the snapshot the copy equals. The source sends the hash of everything that snapshot has
  mapped, 64 MiB at a time, and no data. The receiver hashes the same ranges of the copy, and
  checks that whatever else the copy has mapped reads as zeros. The operation reports the uuid
  of the snapshot (`token`) and the time (`verifiedAt`). That catches a block `thin_delta` did
  not name, which reading back cannot. A copy that differs is removed, and the next attempt
  starts from nothing.
- **A `Sync`** makes one pass, of a snapshot made while nothing on the source has the volume
  mounted. The source looks for mounts under the lock that `NodePublishVolume` holds from the
  moment it reads the volume until the mount is made. With `incoming.<pv>` and its `base` the
  pass sends the difference; without them, the whole volume. Then the receiver seals the copy
  (the tag `sealed` and the passport) and reports `Copied` with the `token`.
- **The trial mount.** A copy of a volume with a filesystem is mounted once on the node that
  receives it, in a directory of the agent, and unmounted: after the first pass of a `Copy`, and
  after the pass of a `Sync` that had no `Copy` before it. For the mount the logical volume is
  made read-only (`lvchange -pr`) and writable again after it, and the mount replays no journal
  (`noload` for ext4, `norecovery,nouuid` for XFS), so the copy stays equal to its snapshot. A
  copy that an agent left read-only when it was stopped is made writable by the next attempt,
  which tries it again, or by the handover. The tag `mounts` on `incoming.<pv>` records it; the
  tag stays over a pass that sends a difference and goes with a copy that is made anew. When the
  kernel refuses the filesystem, the attempt fails with `does not mount the copy read-only`, and
  the copy and its `base` stay. The next attempt tries the copy before it asks the source for
  anything, so a volume that does not mount costs its node one snapshot and no more. A volume
  that is a block device is not tried.
- **The handover** renames `incoming.<pv>` to `vol.<pv>`.

`verify: Checksum` asks nothing more of this backend: the difference comes from the metadata of
the pool, not from the times of files.

### Snapshots on the source

A snapshot is of use while a copy is made of it: while a `Sync` that takes the volume from this
node is not done, or while a `Copy` from this node is neither called off nor closed, and its copy
is kept or the volume is sent to its node. The agent asks the API server for the operations of
every volume that has snapshots, on every pass over its pool, and removes the snapshots that are
of no use any more. They also go when the volume is removed or moved to the trash.

A snapshot freezes the filesystem of a running pod for a moment: twice in a `Copy`. The copy
a volume left in the trash is not the start of the next copy: a volume that returns is copied
whole.

## Room of a thin pool

The controller accounts a thin pool as any other: `allocatableBytes` minus the sizes of the
volumes. With `overcommit: 1.0` the volumes cannot fill the pool between them. What the
controller does not see is the trash, the snapshots of copies, and what a snapshot makes a
volume take: a block that is written over while a snapshot holds it takes a new block of the
pool, also in a volume that is full. A thin pool with no block left holds the writes of all its
volumes and then fails them; one whose metadata is full needs a repair with its volumes stopped.

The agent reads `data_percent`, `metadata_percent` and `lv_metadata_size` of the thin pool with
every report of the group (`Backend::fill`), and goes by two levels of each (`backend::Fill`):

| The pool is | Data written | Metadata written | In the values of the pool |
|---|---|---|---|
| short of room | 90% | 60% | `data.reclaimAt`, `metadata.reclaimAt` |
| full | 95% | 70% | `data.closeAt`, `metadata.closeAt` |

These are the levels of a pool that sets none (`config::FillLimits`). The configuration is
refused unless `reclaimAt` is above 0 and below `closeAt`, `closeAt` of the data below 100 and
`closeAt` of the metadata below 75.

LVM itself makes no thin volume and no snapshot in a pool with all its data written, or with
less than a quarter of its metadata left (less than 4 MiB when the metadata is larger than
16 MiB). A pool is full before that: the last pass over a volume that leaves the node needs a
snapshot, and the node that receives a volume needs a logical volume.

What a snapshot costs depends on whether the volume is in use, and that is asked of the mounts
of the node, not of the operation: a snapshot of a volume that a pod has mounted takes a block
of the pool for every block the pod writes over; one of a volume that nothing has mounted takes
no more than it has.

**A pool that is short of room:**

- **Its trash gives way** (`agent::room_kept_by`), on every pass over the volumes of the pool. The
  trash leaves free what the volumes of the pool may still write, as in a directory pool with
  quota, and no less than what keeps the pool from being short of data: `100 - data.reclaimAt`
  percent of it, a tenth with the usual level. The entries that expire first go first. With the
  metadata short all of the trash goes: nothing says what an entry holds of it.
- **No snapshot is made of a volume in use** (`blocks::Volumes::snapshot`). The refusal crosses
  the wire in its words, the node that asked reports it in the status of its operation and asks
  again. A snapshot of a volume that nothing has mounted is made, for a `Copy` as for a `Sync`:
  a volume can leave a pool that is full.

**A pool that is full:**

- **Gives up the snapshots of the volumes in use** (`Agent::forget_snapshots`,
  `agent::snapshots_stay`), on the same pass, after the trash, whatever copy is made of them. A
  snapshot that a stream reads is not removed, and the next pass tries again. The copy starts
  anew: its next pass finds no snapshot that the copy equals and brings the whole volume; a
  comparison is refused, the attempt fails, and the next one starts with a whole pass, once
  the pool is not short of room. The snapshots of a volume at rest stay.
- **Takes no more volumes** (`ThinLvm::examine`, `Fill::closed`). It is reported `Ready`, with
  `allocatableBytes: 0` and a `message` that names what is short and the command that extends
  it. The controller creates no volume there and sends none there, as in any pool without room.
  The `LocalPathNode` gets the `PoolFull` event.

A pool that was closed opens when it is short of nothing any more, not when it is full no more:
one whose volumes write and free about where it closes would open and close with every report.
What is closed is kept in the process of the agent: an agent that starts anew finds a pool that
is short of room and not full open. The message names what the pool was closed for, for as long
as it is short of that, in the same words: the report of the node changes when the pool closes
and when it opens, not with every percent.

The agent acts once per pass. Volumes that write faster than that use up the last blocks of
the pool; the pool holds their writes and lets them through when the snapshots are removed.
A volume whose pod writes over more blocks than the pool has left, in the time a copy takes,
is not copied while the pod runs: its snapshot goes every time.

A pool that fills while it receives a copy is not treated apart: the copy is a volume on its way
there, which the controller has counted, and the trash gives way to it as to any volume.

The metrics have the size of the metadata and what of it is not written, next to the size and
the free space of the data that every pool has, and the number of volumes with snapshots. The
alerts: `LocalPathCsiPoolLowOnSpace` (less than a tenth of the data free), `LocalPathCsiPoolFull`
(nothing may be allocated in a pool that is ready) and `LocalPathCsiPoolMetadataAlmostFull`
(half of the metadata written).

## Tests

- `tests/thin_lvm.rs`, ignored by `cargo test`, and `e2e/thin-lvm.sh`, which runs it in a
  privileged container on a loop device, as `e2e/xfs-quota.sh` does: the lifecycle, expansion
  mounted and not, the trash, a creation interrupted at every step, `Block`, the stream whole and
  as a difference between two pools with chunks of two sizes, a pass that is cut short, a block
  changed behind the stream, a pool that is filled and emptied, a copy that is mounted where
  it arrives and one that the kernel refuses.
- `tests/block_stream.rs`: the stream between two agents over TLS, with files for devices.
- `e2e/kind-thin-lvm.sh`: a cluster of its own with two storage nodes, each with a thin pool on
  a loop device, LVM run from the image of the driver; block volumes and a migration whose copy does not mount among the rest. The nodes of kind share the kernel of the
  host, and a device-mapper name is unique in a kernel, so the group is named after the node:
  `volumeGroup: vg-{node}`.
- The machine that runs either needs `dm_thin_pool` and `dm_snapshot`; both scripts load them
  when they are missing.

## Assumptions checked

Tried in a privileged Alpine 3.22 container (LVM 2.03.32, kernel 7.0) on a loop device, with no
udev in the container and the `--config` above:

1. **LVM works without udev and without a shell.** Pools, volumes, snapshots, renames and
   removals ran, and the nodes in `/dev/mapper` were there after each command. A command takes
   30 to 80 ms.
2. **Without `dm_thin_pool` in the kernel nothing can be created**, and LVM cannot load it from
   the container: `thin: Required device-mapper target(s) not detected in your kernel`.
3. **Tags.** `claim=prod/data-db-0`, `class=local.fast`, `a:b` and base64 with `+`, `/` and `=`
   are taken; a comma, a space and braces are refused. A tag of 2000 characters is taken too.
4. **A mounted volume can be renamed**, and `mountinfo` goes on showing the old name with the
   same device numbers.
5. **One device mounts at two paths.** The options of the filesystem are those of the first
   mount: a later mount that asks for `nodiscard`, or for `discard` when the first had none,
   succeeds and changes nothing. A read-only mount of a device that is mounted writable is
   refused (`EBUSY`); a writable mount made read-only afterwards works. After the first mount is
   gone the second still shows the volume, and the volume cannot be deactivated.
6. **The mode of the root** set through a private mount after `mkfs` is there at the next mount,
   on ext4 and on XFS.
7. **Growing without a shell.** `lvextend`, then `resize2fs <device>` or `xfs_growfs <mount>` on
   the mounted filesystem, also when the volume was extended before it was mounted. With
   nothing to grow both succeed in 3 to 4 ms. But `resize2fs` goes by the first mount of the
   device it finds: when that one is read-only it fails with `Read-only file system`, though
   another mount of the device is writable. The ioctl of ext4 on a writable mount grows the
   filesystem all the same, and so does the one of XFS; LVM 2.03.35, kernel 7.0.
8. **A volume that is not active reports no usage.**
9. **`thin_delta`** on a metadata snapshot named the blocks written between two snapshots of a
   mounted volume, in a few milliseconds. A snapshot of a mounted XFS mounts read-only.
10. **`blkdiscard` on a thin volume** gives its blocks back to the pool.
11. **The metadata of a group of the default size** (1 MiB, half of it usable) took 985 thin
    volumes with the tags of a passport, about 530 bytes each, and refused the next one:
    `exceeds maximum metadata size`. A report of the group with 500 volumes took 31 ms. With
    `--metadatasize 16m` the group has 17 MiB of it.
12. **`discard`.** With the mount option, removing 300 MiB of files brought the usage of the
    volume back to what it was after `mkfs`, on ext4 and on XFS; without it the usage stayed.
13. **A volume group inside a volume** is not seen by LVM with its defaults, also when a
    snapshot of that volume is active next to it; with `scan_lvs=1` it is.
14. **Names.** `trash.<pv>.<expiry>` with a name of csi-provisioner is taken in a group whose
    name has 63 characters, one of them a hyphen, and is refused in one of 64.
15. **A read-only root filesystem.** With the `--config` above LVM of Alpine 3.24 (2.03.35)
    creates, extends, renames, deactivates and removes volumes in a container whose root is
    read-only and whose only writable directory is `/run/lock/lvm`. Without that directory every
    command fails: `File locking initialisation failed`.
16. **Without `thin_check` in the image** LVM activates a thin pool unchecked, with a warning at
    every command that does it.
17. **`xfs_growfs` of Alpine** comes in `xfsprogs-extra`, which depends on Python: the image grows
    from 12 MiB to 63 MiB with it. The configurations of `mkfs.xfs` for older kernels are in the
    same package; the image takes only those files.
18. **`mkfs.xfs` 7.0.1** makes a filesystem on 300 MiB and refuses 299 MiB.
19. **A kubelet** (kind, one worker, LVM of the image on `/dev` of the node): a pod starts on a
    volume of ext4 and of XFS, a second pod gets the same volume read-only, a claim grows with
    pods and without, the agent restarts under a pod.
20. **ext4 with an error on record** (the state of the superblock set with `debugfs`) mounts, and
    `EXT4_IOC_RESIZE_FS` on it fails with `EPERM`.
21. **A node that runs udev.** `tests/thin_lvm.rs` with `/dev` and `/run/lock/lvm` of a host that
    runs systemd-udevd (LVM 2.03.31 in the container, kernel 7.0): every test passes, and
    nothing of the group is left in `/dev/mapper` afterwards.

22. **What differs between two snapshots.** `thin_delta --metadata-snap` (thin-provisioning-tools
    1.3.2) names ranges of blocks as `same`, `different`, `left_only` and `right_only`, in blocks
    of `data_block_size` sectors of the pool. `thin_dump --metadata-snap --dev-id` names what one
    volume has mapped as `single_mapping` and `range_mapping`. The number of a volume in its
    pool and its uuid come from `lvs -o thin_id,lv_uuid`.
23. **A metadata snapshot.** A second `reserve_metadata_snap` fails while one is reserved, and
    `release_metadata_snap` fails when none is.
24. **A discard of a part of a chunk is ignored** by a thin volume; whole chunks are unmapped.
    `BLKZEROOUT` leaves the chunks mapped.
25. **What a thin volume has not mapped** reads as zeros, at about 14 GB a second with
    `O_DIRECT`.
26. **A snapshot of a mounted XFS under write** took 80 ms.
27. **A snapshot outlives its volume**, and keeps its size when the volume is extended.
28. **Snapshots and activation.** LVM 2.03.31 refuses `--setautoactivation` for a snapshot;
    2.03.35 takes it. Either marks a thin snapshot to be skipped at activation, and activates it
    with `-K`.
29. **Two pools with chunks of 64 KiB and of 256 KiB**: a volume with files written, removed and
    written again went from one to the other in three passes, and the comparison after the
    second found the copy equal (`tests/thin_lvm.rs`).
30. **Two kubelets** (kind, two workers, a group for each): a `Floating` volume on ext4 follows
    its pod to the other node and back, and a migration takes a `Pinned` volume on XFS there
    under a pod that writes.

31. **Metadata of a thin pool that fills** (LVM 2.03.31, kernel 7.0): a pool of 2 GiB, made
    with the 4 MiB of metadata that LVM gives it, had 11% of them written when empty, 24% with
    95% of its data written, in order or at random, and 36% after a snapshot and every 60th
    chunk written again.
32. **Where LVM stops**: with 77% of 4 MiB of metadata written, and with all the data written,
    `lvcreate` of a thin volume and of a snapshot fails with "free space in thin pool reached
    threshold"; its source (`thin_pool_metadata_min_threshold`) has the lesser of a quarter and
    4 MiB as what has to be free. Tags, `lvextend` of a thin volume and `lvremove` work there,
    and `lvremove` of a snapshot gives the metadata back.
33. **A pool with no data left**: the kernel holds the writes that need a block ("switching pool
    to out-of-data-space (queue IO) mode"). A writer that waited went on, without an error,
    when a snapshot was removed, and in another run when the pool was extended with
    `lvextend -L`. `lvextend --poolmetadatasize` extended the metadata of a pool in use.
34. **A pool that is filled** (`tests/thin_lvm.rs`, a pool of 600 MiB): with 90% of its data
    written it gives no snapshot of the volume that is mounted; with 95% it is reported `Ready`
    with nothing to allocate, and stays so with 94%; it gives a snapshot of the volume
    unmounted; with the files removed it is open again.
35. **A migration from a pool that fills** (kind, a pool of 512 MiB on each node): the pod
    writes over its file after the copy is made, the agent removes the snapshot while the
    migration waits for the pod to stop, and the migration succeeds with the file whole. A
    volume written up to 96% of the pool closes it for a new claim, and the claim gets its
    volume when the file is removed.
36. **Without `dm_snapshot` in the kernel no snapshot is made** (LVM 2.03.31, kernel 7.0, the
    module unloaded): `lvcreate -s` of a thin volume fails with `snapshot: Required
    device-mapper target(s) not detected in your kernel`, as LVM cannot load the module from
    the container. A thin volume is still created, and a snapshot made before is activated and
    removed. `dmsetup targets` has no line `snapshot` then.
37. **The node of a device bound at a file** (LVM 2.03.31, kernel 7.0): the line in `mountinfo`
    has the numbers of the filesystem of `/dev` and the path of the node in it as its root, and
    the mount point is a block device with the numbers of the volume. The bind does not open
    the device: its open count stays 0, and `lvchange -an` succeeds with the bind in place. A
    write through a bind that is read-only succeeds. `lvextend` shows at once in the size read
    through the bind. The file cannot be removed while the bind is there (`EBUSY`), and is an
    empty file again after the unmount.
38. **The kubelet and a block volume** (kind, Kubernetes of `e2e/kind-thin-lvm.sh`): it calls
    `NodePublishVolume` with a target path under
    `/var/lib/kubelet/plugins/kubernetes.io/csi/volumeDevices/publish/<pv>/<pod uid>`, of which
    it has made the directory; binds that path once more at `.../volumeDevices/<pv>/dev/<pod
    uid>` and sets a loop device on it. The pod gets the node as
    `root:root 0600`, as LVM of the agent made it on a node without udev: a container of user
    1000 with `fsGroup` cannot open it. A pod with
    `readOnly: true` of its volume reads it and cannot open it for writing (`EPERM`). The
    kubelet asks `NodeGetVolumeStats` for the path and reports the size as the capacity of the
    volume. After the pods are gone no mount and no file of the volume is left.
39. **Who owns the device in a pod** (kind, containerd 2.2.0, a local PersistentVolume of
    `volumeMode: Block` on a loop device, a container of user 1000): the node in the pod has
    the owner and the mode of the node on the host. With `root:root 0600` the container cannot
    open it; with `root:disk 0660` it can when `supplementalGroups` or `fsGroup` has the group
    `disk`, and `fsGroup` changes neither owner nor mode. With
    `device_ownership_from_security_context = true` in the CRI settings of containerd the node
    belongs to `runAsUser` and `runAsGroup` of the container, mode unchanged, and the container
    writes to it. The driver sets neither owner nor mode: they are what LVM, or udev of the
    node, gave the node.
40. **A read-only mount that leaves the device as it is** (LVM 2.03.31, kernel 7.0): a thin
    snapshot of ext4 and of XFS, each taken of a mounted filesystem, is hashed, mounted and
    unmounted, and hashed again. With `ro,noload` for ext4 and `ro,norecovery,nouuid` for XFS
    the hash is the same while a process only writes files. With a file that was deleted while
    a process has it open, ext4 changes the device all the same (`orphan cleanup on readonly
    fs` in the log of the kernel), and XFS does not. On a logical volume made read-only with
    `lvchange -pr` ext4 skips that (`write access unavailable, skipping orphan cleanup`), both
    filesystems mount, and the hash is the same. `lvchange -pr` and `-prw` work on an active
    thin volume and fail (5) when the volume is so already. XFS refuses the snapshot with `ro`
    alone while the filesystem it was taken of is mounted: the two have one uuid. ext4 whose
    superblock has one bit changed among the incompatible features is refused with `ro,noload`
    for the checksum of the superblock.
41. **The nodes of a device on a storage node with udev** (Ubuntu 26.04, kernel 7.0, the agent
    with `/dev` of the node): the node LVM of the agent makes, `/dev/mapper/<group>-vol.<pv>`,
    is `root:root 0600`, and `/dev/dm-<minor>` of the same device is `root:disk 0660`. A pod of
    user 1000 with `fsGroup: 2000` that is given the first cannot open it.
42. **A pod of another user than root and the node of the kernel** (kind, where nobody makes
    `/dev/dm-<minor>` of a new device): the pod is given the node of `/dev/mapper`, and a
    container of user 1000 with the group `disk` cannot open it. With `/dev/dm-<minor>` made
    by hand as udev makes it (`root:disk 0660`), a container of user 1000 with `fsGroup: 6`
    gets the device as `root:disk 0660` and writes to it; `mountinfo` names `/dm-<minor>` for
    both mounts of the kubelet, and nothing of the volume is mounted after the pod is gone.

Not tried yet:

- a pod of another user than root with a block volume on a storage node with udev;
- a node that sees the device of the group by several paths (multipath);
- a pool that fills while a copy is received;
- a pool whose metadata fills: the levels of the metadata are tried as numbers only;
- two nodes with kernels of two versions.

## What is implemented

The pool and its room, the lifecycle of a volume with a filesystem and of one that is a block
device, giving it to pods, and copies between two thin pools with their trial mount
(`src/backend/thin_lvm.rs`, `src/tools.rs`, `src/blocks.rs`, `src/moving.rs`): everything in
this document.
