# Design: a volume changes its StorageClass

This document is the contract for giving a volume another StorageClass of the driver. The volume
stays on its node. The document covers:

- what the user writes and sees;
- what the controller stores in the `LocalPathVolume`;
- the steps of the change;
- how the data is copied inside one node;
- how the PersistentVolumeClaim and the PersistentVolume are updated afterwards.

It builds on [Volume migration and agent operations](migration.md). It changes nothing that
that document says about a move between nodes.

Terms used below:

| Term | Meaning |
|---|---|
| record | The `LocalPathVolume` object of a volume. |
| description | The `spec` of a `LocalPathVolume`: pool, size, `mobility`, `dirMode` and so on. |
| passport | The description of a volume that the agent stores on the disk next to the data: the name, the `spec` and `moves`. A volume can be restored from it. |
| hand over | The moment when the copy becomes the volume. |
| fence | The moment from which the node gives the volume to no pod. |
| warm copy | The copy that the agent makes while the pods are still running. |
| chain | The operations (`Copy`, `Sync`, `Cancel`) of one client for one volume on one node. |
| trash | The place in a pool where the agent keeps removed data for some time. |

## Goals

- A user has two StorageClasses of the driver and asks for a volume to get the other one. The
  volume gets everything in which the two differ: another pool, another kind of pool, another
  filesystem, another mobility.
- The pods are stopped only for the last pass of a copy. If no data has to be copied, the pods
  are not stopped at all.
- The PersistentVolumeClaim and the PersistentVolume are not replaced. Both show which
  StorageClass the volume has now.
- An administrator who wants the objects to name the real StorageClass can recreate them
  without touching a node.
- A volume that is [restored](../volume-lifecycle.md#volumes-that-come-back) from its data gets
  the StorageClass it has now, not the one it was created with.

Out of scope:

- A change of the StorageClass and of the node in one migration. Two migrations do it.
- A block volume (`volumeMode: Block`) that becomes a filesystem volume, or the reverse. The
  claim sets `volumeMode`, and a claim cannot change it.
- `VolumeAttributesClass`. Kubernetes offers it for changes that need no restart of the pods.

## What the user writes

```yaml
apiVersion: local-path-csi.domik.fi/v1alpha1
kind: LocalVolumeMigration
metadata: {name: db-to-thin, namespace: prod}
spec:
  claims: [data-db-0]            # or podSelector
  targetStorageClass: local-thin-pinned
```

- `spec` names `targetNode` or `targetStorageClass`, exactly one of the two. The schema no
  longer requires `targetNode`.
- The `Target` column of `kubectl get` shows the one that is set.
- `cutoverTimeout` has the same meaning as in a migration between nodes.
- The phases and `status.downtimeSeconds` are the same as in a migration between nodes.

A migration between nodes takes every claim of its pods, because the pods leave the node. A
change of StorageClass does not require that. The pods return to their node, so a pod can have
one volume changed and another volume not changed. All volumes of one migration get the same
StorageClass.

### What the volume becomes

The volume becomes what a new volume of the new StorageClass would be. The controller builds
the new description with the same functions that `CreateVolume` uses (`parse_spec`, `fit`). It
gives them what a request of the provisioner would contain:

- the parameters of the StorageClass;
- the capabilities that a claim of that StorageClass would ask for: its
  `csi.storage.k8s.io/fstype`, its `mountOptions`, and the access mode and `volumeMode` of the
  volume;
- the pool, as the agent of the node reports it;
- the size of the volume. The controller reads the size at the moment it writes the
  description, not earlier.

The controller keeps the claim that is stored in the record. It sets `storageClass` of the
description to the name of the new StorageClass.

What each part of the StorageClass does to the volume:

| Part of the StorageClass | Effect on the volume |
|---|---|
| `pool` | The data of the volume is in this pool. |
| `mobility` | The volume follows its pods or does not, starting from the hand over. |
| `dirMode`, `inodesPerGiB`, `deleteGracePeriod` | The volume gets these values. |
| `csi.storage.k8s.io/fstype`, `mountOptions` | In a pool that creates filesystems, the volume has this filesystem and is mounted with these options. |
| `reclaimPolicy`, `allowVolumeExpansion`, `volumeBindingMode` | No effect. Kubernetes reads them from the StorageClass that the claim names. |

The size, the access mode, the `volumeMode` and the claim do not change.

Example of the result:

```yaml
kind: LocalPathVolume
metadata: {name: pvc-0a1b...}
spec:
  storageClass: local-thin-pinned     # the new StorageClass
  pool: thin
  mobility: Pinned
  dirMode: "0770"
  fsType: ext4
  claim: {namespace: prod, name: data-db-0}   # kept
```

The controller refuses a migration in the cases below. The reason is in `status.message`.

| What is wrong | Details |
|---|---|
| The StorageClass does not exist or belongs to another provisioner. | |
| A volume like this one could not be created with the StorageClass: `CreateVolume` would refuse it. | Examples: a block volume in a directory pool, `inodesPerGiB` in a thin pool, a filesystem the driver does not create, a size below the smallest filesystem, an unknown parameter. |
| The pool of the StorageClass is not `Ready` on the node of the volume, or does not have enough space for the volume. | |
| The data is known not to fit: the volume holds more bytes than its size, or more files than `inodesPerGiB` of the StorageClass allows. | See [A volume that does not fit](#a-volume-that-does-not-fit). |
| The old and the new pool have the same path on the node. | They are one directory (or one thin pool) under two names. |
| The name of the StorageClass, or the name of its pool, cannot be a label value. | See [The mark](#the-mark). |
| The agent of the node does not report the capability `classes`. | See [Agents of two versions](#agents-of-two-versions). |

Example of a refused migration:

```yaml
kind: LocalVolumeMigration
status:
  phase: Failed
  message: >-
    the volume of claim data-db-0: pool thin of StorageClass local-thin-pinned is not ready on
    node node-a
```

If a volume already has the target StorageClass, there is nothing to do for it, and the
migration succeeds immediately.

### With a copy and without

| The new description has | What the change needs |
|---|---|
| The same pool and, in a thin pool, the same filesystem | No copy and no stop of the pods. The controller only changes the record. |
| Anything else | A copy inside the node. The pods are stopped for the last pass of the copy. |

A change without a copy is one write of the `spec` of the `LocalPathVolume`. The write fails in
two cases: the record has changed since the controller checked it, or the volume is being moved
or changed by something else. The controller then makes the checks again.

What the agent does after this write:

- The agent manages the volume according to its record. It already applies the limits and
  rewrites the passport from the record; this did not need a change.
- The mode of the root directory was set only when the volume was created. An agent that
  reports the capability `classes` sets the mode again when `dirMode` of the record differs
  from `dirMode` in the passport.
- Mount options are used from the next mount of the volume.

The migration has succeeded when the agent has reported the volume as `Ready` for the new
generation of the record. Then the controller puts [the mark](#the-mark).

```yaml
kind: LocalPathVolume
metadata: {generation: 4}
status:
  phase: Ready
  conditions:
    - {type: Ready, status: "True", observedGeneration: 4}   # the agent has seen the new spec
```

A migration can have several volumes, some with a copy and some without. The controller
changes the volumes without a copy last, after the others are handed over. A rollback before
that moment then has nothing to undo for these volumes. If the write of `spec` is refused at
that moment, the controller tries again. The migration stays in `Finishing`, and its message
names the volume and the reason.

The number of files is checked when the migration is resolved. Files created between the check
and the write can exceed the new limit. The pod then cannot create more files, as with any
limit. A pool without quota does not count files and does not limit them.

## The record

Before this design the `LocalPathVolume` described one thing. Every reader used it both as "the
volume that is wanted" and as "the data that exists". While a volume changes its StorageClass,
these two differ, so the record has two parts:

| Field | Meaning | Written by |
|---|---|---|
| `spec` | The volume as it must be. | the controller |
| `status.from` | The volume as its data is now, while that differs from `spec`. It holds the old pool, StorageClass, mobility, `dirMode`, `inodesPerGiB`, grace period, filesystem and mount options. | the controller |

Example of a record between the fence and the hand over:

```yaml
kind: LocalPathVolume
spec:
  storageClass: local-thin-pinned   # what the volume will be
  pool: thin
  mobility: Pinned
  fsType: ext4
status:
  from:                             # what the data on the disk still is
    storageClass: local-path-floating
    pool: default
    mobility: Floating
    dirMode: "0770"
    inodesPerGiB: 0
    deleteGraceSeconds: 0
```

Rules for `status.from`:

- It exists from the fence until the hand over, or until the end of a rollback.
- A volume is "being changed to another StorageClass" when it has `status.from` and its `spec`
  differs from it.
- The controller writes `status.from` before it changes `spec`. This write fails if the record
  has changed in the meantime. So a record never says that the data is in a place where it is
  not. `status.node` follows the same rule (`with_data_node`).
- The pool of the data is the pool in `status.from`. Without `status.from` it is `spec.pool`.
- The StorageClass of a volume is `spec.storageClass`, when the volume is not in transit.

A volume is **in transit** in two cases: `spec.node` is not the node of its data, or the volume
is being changed to another StorageClass. Every place in the code that asks "is the volume
where it must be" now checks both:

| Where in the code | Before | Now |
|---|---|---|
| `LocalPathVolume::destination`, `::migration` | Decide by the node. | Decide by the node and by `status.from`. |
| `copies`, `syncs` of an operation; `asked` of the agent | Nobody takes an operation on the node of the data. | The agent takes such an operation when it belongs to a change of StorageClass. |
| `resolve`, `cut_over`, `finish` of a migration | A volume on the target node is done. | It is done when it also has the target StorageClass. |
| `call_back`, `tidy` of a migration | A volume on the source node needs no `Cancel`. | It needs a `Cancel` while it is being changed to a StorageClass, and `spec` is set back. |
| The code that cancels a move (`relocation`, `publish`) | Sets `spec.node` back. | Never touches a volume that is being changed to a StorageClass. See below. |
| `Cancel` on the agent | Leaves a copy on the node that holds the volume. | Removes the copy of a change and leaves the data. |
| `kept_copy`, `clear_incoming` of the agent | Keep a warm copy of a volume that is on another node. | Also keep a warm copy of a volume that is being changed. |
| Accepting a copy (`Agent::reconcile`) | The agent reads the record again and checks that the data is on this node. | It also checks that the volume is not being changed to a StorageClass. |

### Who controls a volume that is being changed

Only the migration controls a volume that is being changed to another StorageClass. If no
migration does, the change is cancelled.

The code that moves a volume after its pods does not handle such a volume, for two reasons:

- A pod always waits for the volume on the node of the volume. So the rule "cancel the move
  when no pod waits on the target node" would never cancel it.
- A `Sync` created for the volume itself (not for a migration) would not be taken by any agent.

So, for such a volume:

- The controller creates no `Sync` of its own and never hands the volume over (`relocate`).
  `ControllerPublishVolume` on another node refuses the volume and does not move it.
- The rule for a migration whose object was deleted stays (`tidy`). If one volume of the group
  is already handed over, the group is completed: the controller hands over the other volumes
  when their last pass is copied.
- A volume that belongs to no migration object, and that no chain can hand over, is cancelled.
  This happens after a rollback that was interrupted, also when the migration object was
  deleted at that time, and when the last pass of a volume whose migration object was deleted
  reports that it is out of space.

### Cancelling a change

In the code a cancellation is named a "call back" (`call_back_in_place`). It is always the same
three actions:

1. A `Cancel` operation. The agent removes the copy.
2. `spec` is set to what `status.from` says.
3. `status.from` is removed.

If the controller stops between these actions, it continues from what the record says. A
`status.from` that says the same as `spec` is simply removed. After the cancellation the volume
is again in a state that every pod can mount.

### Other rules of the record

- `ControllerExpandVolume` refuses a volume while a chain of a change of StorageClass is open
  for it, or while it has `status.from`. The resizer asks again when the change is over. The
  reason: the copy is made for one size, and `status.from` does not hold a size.
- A move between nodes keeps the pool, so it has no `status.from`.
- An agent writes neither `spec` nor `status.from`. The admission policy that stops an agent
  from writing `status.node` also stops it from writing these.
- `status.moves` counts the changes of place: a change of node, or a change of where the data
  is on its node. Of two copies of a volume, the one whose passport has the larger `moves` is
  the newer one. This rule is not new.

### Who reads what

| Reader | What it reads |
|---|---|
| `NodePublishVolume` (`node::fence`) | Refuses a volume that is in transit. Otherwise mounts from the pool in `spec`. |
| The mount of a filesystem in a thin pool | The filesystem of the logical volume, as before. The mount options come from the record, not from the request. |
| The agent, for the volume it keeps, measures and limits (`Agent::reconcile`) | `status.from` while it exists, otherwise `spec`. |
| The agent, for the source of a copy and for the snapshots a pass starts from | The same: `status.from` while it exists, otherwise `spec`. |
| The agent, for the copy it makes | The description inside its `Copy` operation. For a `Sync`: `spec`. |
| Reserved space (`capacity::taken_in_pool`) | The pool of the data, the pool in `spec`, and the pool of an open `Copy`. |
| Placement of a `Floating` volume | `spec`, once the volume is not in transit. |
| Controller metrics by pool | The pool of the data. |

`volumeAttributes.pool`, `fsType` and `mountOptions` of an existing PersistentVolume cannot be
changed, and the driver does not read them. The agent mounts according to the record and
according to what the data says about itself.

## Steps of a change with a copy

These are the steps of [a migration](migration.md#steps-of-a-migration). The node of the volume
is both the source and the target.

| Step | What happens |
|---|---|
| Resolve | The controller makes the checks of [What the user writes](#what-the-user-writes). It also makes the checks of a migration that do not need two nodes: the pods, the volume is `Ready`, no other migration has the volume. |
| Precopy | The controller creates a `Copy` operation on the node of the volume. The operation contains the new description of the volume, and the agent makes the copy according to it. The space is reserved in the pool of the copy from this moment. The agent copies twice while the pods are running. |
| Precheck | The controller checks that the node is schedulable, because the pods return to it. It checks that a dry-run eviction passes. |
| Fence | The controller writes `status.from`, then sets `spec` to the new description. From this moment the node gives the volume to no pod. |
| Evict | The controller evicts the pods of the volume that were created before the fence. Their workload controller starts them again on the same node, where they wait for the volume. |
| Final | When nothing has the volume mounted, the controller creates a `Sync` with `verify: Checksum`. |
| Hand over | One write of the status, the same one that a move between nodes makes (`commit_move`). It also removes `status.from`. It adds one to `moves`, sets the phase to `Pending`, and clears what the agent reported. The agent moves the old data to the trash of its pool and makes the copy the volume. |
| Finish | The agent has reported the volume as `Ready`. The controller puts [the mark](#the-mark). |

The `Copy` operation of the Precopy step:

```yaml
kind: LocalCSIAgentOperation
spec:
  type: Copy
  node: node-a                # the node of the volume: source and target are the same
  volume: pvc-0a1b...
  copy:
    sourceNode: node-a
    description:              # the volume as it will be; the copy is made in this pool
      storageClass: local-thin-pinned
      pool: thin
      fsType: ext4
```

The status after the hand over:

```yaml
kind: LocalPathVolume
status:
  node: node-a
  moves: 1            # was 0
  phase: Pending      # until the agent reports the copy as the volume
                      # no status.from any more
```

About the hand over and the fence:

- The hand over is the point of no return.
- The hand over is one write of the status. It does not change the generation of the volume.
  This matters because the chain of the migration is found by the generation
  (`LocalPathVolume::migration`).
- The fence does change the generation, as the fence of a move between nodes does. The `Sync`
  is created after the fence.
- Before the hand over, a rollback is a `Cancel` and a
  [cancellation](#cancelling-a-change) of the change. The agent removes the copy, and its space is
  free again.

The labels of the nodes do not change during the change. The volume stays on its node. While a
migration has the volume, the migration decides where it goes, not the pods. After the hand
over:

- a volume that has become `Floating` follows its pods to the nodes that have its pool;
- a volume that has become `Pinned` stays.

While the migration has the volume, `DeleteVolume` refuses it, as for a migration between
nodes.

## The copy inside a node

One agent is both the sender and the receiver. It uses the same tools as for a copy between
nodes, but without the network: no TLS, no compression, and no limit from
`transfer.bandwidthLimitKiB`. A copy inside a node is made in one part. The reason: the speed
of such a copy is limited by the disks, not by a network link.

How the data is copied:

| From | To | What is copied |
|---|---|---|
| directory pool | directory pool | The file tree, with rsync. |
| thin pool | thin pool with the same filesystem, or a block volume | The blocks of a snapshot. They are written and read back. Then the blocks that changed since. |
| thin pool | thin pool with another filesystem | The file tree. |
| directory pool | thin pool, or the reverse | The file tree. |

A copy of blocks works as a pass of [the thin-LVM backend](thin-lvm.md): every pass is
verified by its hashes, and a copy with a filesystem is mounted once as a test.

A copy of a file tree works as the copy of a directory volume:

1. Two passes while the pods are running.
2. A last pass with `--delete --checksum`.
3. More passes until one pass finds nothing to copy.

### The tree of a thin volume

Where rsync reads or writes when one side is a thin volume:

| Case | Where rsync reads or writes |
|---|---|
| A thin volume in use, as the source | A snapshot of the volume. The agent takes it with the filesystem frozen and mounts it read-only, the same way a copy is mounted for its test. Every warm pass takes a new snapshot. The rules of [a pool that fills](../thin-lvm.md#a-pool-that-fills) apply to these snapshots. |
| A thin volume that nothing has mounted, as the source of the last pass | The volume itself. The agent mounts it read-only. |
| A thin volume as the destination | The logical volume of the copy. It has the filesystem that a new volume of the StorageClass gets. The agent mounts it for the time of a pass. |

The directory `lost+found` in the root of an ext4 filesystem belongs to the filesystem, not to
the volume:

- It is not copied out of a thin volume.
- In the copy it is protected in every pass (`--filter='P /lost+found'`). Without the filter a
  pass with `--delete` would remove it.

A directory volume in use is read as it is. This did not change.

### A volume that does not fit

The size of a volume means different things in the two kinds of pool:

- In a directory pool the size limits the data that is written.
- In a thin pool the size is the size of a block device. The filesystem uses a part of it for
  itself. A fresh ext4 leaves 88 to 93 percent for data, a fresh XFS 89 to 98 percent. The
  smaller the volume, the smaller this share.

So a full directory volume does not fit into a thin volume of the same size. In the other
direction, a volume may not fit a limit of `inodesPerGiB`.

The driver does not try to predict this share:

- A change is refused in advance only when the volume holds more bytes than its size.
- In all other cases the warm copy shows it. The warm copy is made while the pods are running.
  A copy that does not fit fails there, and the pods are never stopped.
- The `Copy` operation reports the lack of space in `status.reason`, not only in its message.
  The migration fails, and its message has the numbers.

A copy can fail to fit in two ways:

| `status.reason` | Meaning |
|---|---|
| `NoRoom` | The copy has no space for more bytes. |
| `NoFiles` | The copy cannot hold more files. An ext4 can hold only as many files as it was created for. |

```yaml
kind: LocalCSIAgentOperation
spec: {type: Copy}
status:
  state: Failed
  reason: NoFiles
---
kind: LocalVolumeMigration
status:
  phase: Failed
  message: >-
    the volume of claim data-db-0 does not fit into its copy in pool thin of StorageClass
    local-thin-pinned: 1250000 files are in it, and the copy of 10737418240 bytes takes no
    more files
```

How the agent finds the reason from the exit code of rsync:

| rsync exit code | What happened | What the agent reports |
|---|---|---|
| 11 | rsync could not write a file. | `NoRoom` |
| 23 | rsync could not create a file. rsync uses the same code for a pass that failed for any other reason, so the agent asks the filesystem of the copy. | See the next rows. |
| 23, and the filesystem has less than 1 MiB left to write | An XFS does not create a file when it has no space for one. So small files fill it without any failed write. | `NoRoom` |
| 23, and the filesystem has no free file (inode) left | | `NoFiles` |
| 23, anything else | An ordinary failure. | No reason. The agent tries again later. |

The last pass can also run out of space, because of data written after the warm copy. It
reports the same reason. The controller then cancels the migration immediately and does not
wait for `cutoverTimeout`. The pods start on the old data.

### Where the copy is kept

The copy is in the pool it is made for, in the same place as a copy that comes from another
node:

| Pool | Place of the copy |
|---|---|
| directory pool | the directory `incoming/<pv>` |
| thin pool | the logical volume `incoming.<pv>` |

In a directory pool the agent first looks in the trash of the new pool. If a copy of the volume
is there, the agent uses it as the start of the new copy. A move between nodes does the same.
So a volume that returns to its old pool within `transfer.keepSource` copies only what has
changed. A volume of a thin pool is always copied whole.

The warm copy is not sealed. "Sealed" means that the agent has written the passport into the
copy, which marks the copy as complete. Only the last pass writes the passport. So a copy
cannot become the volume before its last pass.

### The old data and the copy

After the hand over the agent does two things, in this order:

1. It moves the old data to the trash of its pool, where it stays for `transfer.keepSource`.
2. It gives the copy the name of the volume.

The order matters because both may need the same name. Names of logical volumes are unique in
a volume group. The old data and the copy can be in one volume group: in two thin pools of the
group, or in one thin pool.

The agent tells the old data from the copy by the record, not by their place:

- While the record has `status.from`, the data is the volume and the copy is only a copy.
- Without `status.from`: if a complete copy is next to data whose passport has an older
  `moves` than the record, the hand over has been made. The data goes to the trash, and the
  copy becomes the volume.
- If the agent stops between the two actions, it later finds a complete copy and no volume.
  It already knows how to handle this case.

Example. The record after the hand over has `moves: 1`:

| What is on the disk | `moves` in its passport | What the agent does |
|---|---|---|
| The data in pool `default` | 0 (older than the record) | Moves it to the trash. |
| The complete copy in pool `thin` | 1 | Makes it the volume. |

The agent does not touch the data while a complete copy is next to it:

- Before the agent manages a volume, it looks for a complete copy.
- If a complete copy is next to the data, the agent does not manage that data. Managing a
  volume writes the passport of the record onto it. The old data would then say that it is the
  new volume, with a filesystem that it does not have.
- So between the last pass and the hand over the agent leaves the volume alone. Its phase and
  conditions stay as they were.

The hand over allows the kubelet to mount the volume again. The kubelet may ask before the
agent has exchanged the data and the copy. `NodePublishVolume` checks the same two facts: if
the passport of the data has an older `moves` than the record, and a complete copy is next to
it, the data is given to no pod. The kubelet asks again and then gets the copy. Reasons:

- A pod that got the old data would write to data that is going to the trash.
- The agent does not move data to the trash while a pod has it.

A complete copy next to data whose passport is not older than the record is a different case.
The hand over was not made, and a cancellation has restored the record. Nobody waits for this
copy. The agent removes it, with a `Cancel` or without one.

Two more rules:

- A pass that works with two logical volumes of one volume group (the data and the copy) takes
  the lock of the volume once for both.
- A copy into a thin pool takes space of the pool as it is written. A copy from another node
  does the same.

## Room

The size of the volume is reserved in two pools:

- in the pool of the copy, from the creation of the `Copy` operation, for as long as its chain
  is open;
- in the pool of the data, until the hand over.

The trash is not counted.

## The mark

A PersistentVolumeClaim cannot change its `storageClassName`. A PersistentVolume cannot change
its `volumeAttributes`. After the change both still name the old StorageClass. The controller
shows the real StorageClass and pool in labels on both objects ("the mark"):

```yaml
kind: PersistentVolumeClaim
metadata:
  name: data-db-0
  labels:
    local-path-csi.domik.fi/storage-class: local-thin-pinned   # the real StorageClass
    local-path-csi.domik.fi/pool: thin                         # the real pool
spec:
  storageClassName: local-path-floating                        # the old one, cannot be changed
```

```
$ kubectl get pvc -n prod -L local-path-csi.domik.fi/storage-class
NAME        STATUS   CAPACITY   STORAGECLASS          STORAGE-CLASS
data-db-0   Bound    100Gi      local-path-floating   local-thin-pinned
```

Rules for the labels:

- The labels exist while `spec.storageClass` of the volume differs from the `storageClassName`
  of the object. Otherwise the controller removes them. A volume that never changed has no
  labels.
- The controller keeps the labels in this state, whoever removes them. A claim that is created
  again for the volume gets the labels by the same rule.
- While the volume is in transit, the controller does not touch its labels. They show what was
  true last. So a volume that moves between nodes does not lose and get its labels at every
  move.
- The group in the label keys is `apiGroup` of the chart.
- A label value has at most 63 characters from a limited set. So a migration is refused when
  it is resolved if the name of the StorageClass or of the pool cannot be a label value.
- When the controller puts the labels, it writes an event on the claim that explains them
  (reason `StorageClassLabelled`).

The controller needs the `patch` right on PersistentVolumeClaims for this. It already has it
on PersistentVolumes.

The driver makes every decision from the record of the volume, never from the labels.

Some things stay from the old StorageClass until the objects are recreated:

- Kubernetes allows a claim to grow according to `allowVolumeExpansion` of the StorageClass
  that the claim names.
- `reclaimPolicy` is the one in the PersistentVolume.
- The PersistentVolume names the old filesystem and the old mount options. The agent does not
  read them.

## Bringing the objects in line

Some clusters need the objects to name the real StorageClass of the volume. For them, the
claim and the PersistentVolume are deleted and created again around the same data. The driver
provides one thing for this: on request, it creates the PersistentVolume of a volume that has
none.

```sh
# First: the template of the StatefulSet must name the new StorageClass.

# 1. Keep the data when the claim is deleted.
kubectl patch pv <pv> -p '{"spec":{"persistentVolumeReclaimPolicy":"Retain"}}'

# 2. Stop the workload and delete the objects. The data and the LocalPathVolume stay.
kubectl -n prod delete statefulset db
kubectl -n prod delete pvc data-db-0
kubectl delete pv <pv>

# 3. Ask for the PersistentVolume again, and wait until it exists.
#    A claim created before it would get a new, empty volume.
kubectl annotate localpathvolume <pv> local-path-csi.domik.fi/recreate-pv=true
kubectl wait --for=create pv/<pv> --timeout=120s

# 4. The StatefulSet creates the claim with the new StorageClass. It binds to the old data.
kubectl apply -f db-statefulset.yaml

# 5. Optional: return to the reclaim policy of the StorageClass.
kubectl patch pv <pv> -p '{"spec":{"persistentVolumeReclaimPolicy":"Delete"}}'
```

When the controller sees the annotation, it creates the same PersistentVolume that
[a restored volume](../volume-lifecycle.md#approve-a-restored-volume) gets
(`restore::persistent_volume`). Then it removes the annotation and writes an event.

```yaml
kind: PersistentVolume
metadata:
  name: pvc-0a1b...                       # the name of the volume
spec:
  storageClassName: local-thin-pinned     # StorageClass, pool, filesystem and mount options
                                          # come from the record
  persistentVolumeReclaimPolicy: Retain
  claimRef:                               # reserved for the claim stored in the record
    namespace: prod
    name: data-db-0
```

What the controller does, by the state of the volume:

| State of the volume | What the controller does |
|---|---|
| `Ready`, has a claim in the record, has no PersistentVolume, is not in transit | Creates the PersistentVolume. |
| Has a PersistentVolume (also one that is being deleted) | Removes the annotation. An event says that nothing was created. |
| Has no claim in the record | Keeps the annotation. An event says why: any claim could bind such a PersistentVolume. |
| `Orphaned`, `Lost`, being deleted or being migrated | Keeps the annotation. An event says why. |

The events have the reasons `PersistentVolumeRecreated`, `PersistentVolumeExists` and
`PersistentVolumeNotRecreated`.

- The reason goes to an event and not to `status.message`, because the agent overwrites that
  field with every report.
- The PersistentVolume is reserved for the claim name that the volume was created for. If the
  workload will use another claim name, the PersistentVolume is created by hand.
- An agent cannot write the annotation. The admission policy that stops an agent from
  approving a restored volume also stops it from writing this annotation.
- A user who can write the annotation can give the data to a claim with the recorded name.
  Approving a restored volume gives the same right.
- The pods are stopped from the deletion of the StatefulSet until it is created again. No data
  is copied.

## A volume that comes back

The passport next to the data is the `spec` of the record. It is written at these moments:

- The last pass of a copy writes it. This is after the fence, so `spec` is already the new
  description.
- The agent writes it again when the copy has become the volume.
- A change without a copy rewrites it in place.

The passport is a JSON document:

```json
{
  "name": "pvc-0a1b...",
  "spec": {"storageClass": "local-thin-pinned", "pool": "thin", "...": "..."},
  "moves": 1
}
```

So a volume that is restored from this data has the new StorageClass. Its PersistentVolume
names the new StorageClass, and a claim of that StorageClass binds to it.

The old data in the trash keeps the old passport, which describes that data correctly. If
somebody moves it back by hand while the record exists, the agent sees it as an older copy and
moves it to the trash again.

## Agents of two versions

`LocalPathNode.status.capabilities` gets a new value, `classes`:

```yaml
kind: LocalPathNode
status:
  capabilities: [operations, parts, classes]
```

An agent that does not report `classes` would do two wrong things:

- It would ignore a `Copy` on its own node, without any message.
- It would manage a volume according to a `spec` that does not describe its data.

So the controller starts no change of StorageClass on the node of such an agent, with a copy
or without.

The CRDs are upgraded with the chart before the controller. The reason: an older schema drops
the fields `targetStorageClass` and `status.from`.

An agent can be downgraded while a volume is being changed to a StorageClass. The old agent
takes `spec` as the description of the data, finds no such volume, and reports it as `Lost`.
The data is not touched. The agent of this version finds it again.

## Tests

### Unit tests of the controller

- Every refusal of the table.
- The description of a volume for each parameter of a StorageClass, written out; the claim is
  kept.
- A change with nothing to copy:
  - is one write and stops no pod;
  - fails on a record that has changed;
  - succeeds only when the agent has reported the new generation.
- In a migration of two volumes, the one that needs no copy is written at the hand over of the
  other, and is not written at all when the other is cancelled.
- A volume that already has the StorageClass is done.
- The steps happen in order.
- `status.from` is in the record before `spec` changes; if the second write is lost, the
  volume is not in transit.
- The hand over is one write of the status and does not change the generation.
- A controller that is stopped before or after the hand over asks for no second last pass.
- A rollback creates a `Cancel`, leaves `spec` as it was and leaves no `status.from`.
- A rollback that is stopped between its two writes is finished.
- A migration deleted after the fence is cancelled. A migration deleted when a volume of its
  group is already handed over is completed.
- A volume that is being changed to a StorageClass gets no `Sync` of its own.
- Lack of space in a `Copy` fails the migration with no eviction. Lack of space in a `Sync`
  cancels the migration immediately.
- `ControllerExpandVolume` refuses a volume from its `Copy` until the end of the change.
- `ControllerPublishVolume` on another node refuses a volume that is being changed to a
  StorageClass.
- Space is reserved in both pools while the chain is open.
- A claim of the pods that is not in the list does not cause a refusal of the migration.

### Unit tests of a cancellation

- It always creates a `Cancel`.
- A volume whose migration object is deleted and whose last pass lacks space is cancelled.
- The agent removes a complete copy that is next to data that is not older than the record.

### Unit tests of the record

- A volume with a `status.from` that differs from its `spec` is in transit.
- `node::fence` refuses it.
- A `Copy` on the node of the data is taken by the agent when it belongs to a change.

### Unit tests of the mark

- No labels on a volume that never changed, and none on a volume in transit.
- Labels are put, kept, and removed when the names agree.

### Unit tests of `recreate-pv`

- The rows of its table.

### Agent, with real directories

- The cleanup of unfinished copies keeps the warm copy.
- The volume is managed by `status.from` while it exists, including the limits.
- The copy becomes the volume when the record, read again, has no `status.from`, and not
  before.
- The old data goes to the trash first.
- Data next to a complete copy is not managed, and its passport is not rewritten.
- The mode of the root follows a `dirMode` that changed.
- A `Cancel` removes the copy and leaves the volume.
- An agent that is restarted at every step ends with one volume and at most one copy in the
  trash.

### Root tests of the thin backend

- A volume moves as blocks between two thin pools of one volume group, and between two thin
  pools of two volume groups. Afterwards it reads the same as its snapshot did.
- A volume changes its filesystem inside one thin pool. An agent that is stopped after the
  hand over mounts the new one.
- A tree goes from a directory to a thin volume and back with every owner, mode, time, link
  and extended attribute. `lost+found` is neither copied nor removed.
- A tree that does not fit, by its bytes or by the number of its files, reports lack of space.
- The test mount refuses a broken copy. A block volume moves without a test mount.

### `e2e/kind.sh`, a new section

- A change between two directory pools under a pod that writes.
- A change of mobility alone, with no pod stopped.
- Labels on the claim and the PersistentVolume.
- A migration back to the old StorageClass.
- A cancelled migration.

### `e2e/kind-thin-lvm.sh`, new sections

- A directory volume becomes a thin volume and then a directory volume again, under a pod that
  writes. The data is complete.
- ext4 becomes XFS.
- A full directory volume fails in `Precopying` with its pod running.
- The sequence of [Bringing the objects in line](#bringing-the-objects-in-line). After it the
  claim names the new StorageClass and the labels are removed.
- A volume whose record was lost after the change is restored from its data with the new
  StorageClass.

## Assumptions checked

### Checked on a real cluster

Kubernetes 1.36, the driver v0.3.1, a directory volume of 20 GiB.

1. With `reclaimPolicy: Retain`, deleting the StatefulSet, the claim and the PersistentVolume
   leaves the `LocalPathVolume` `Ready`, its data in place, and the label of the volume on its
   node. `DeleteVolume` is not called.
2. A PersistentVolume was created by hand with the name of the volume, `Retain`, a `claimRef`
   with namespace and name but without a uid, and the node affinity of the volume. The claim
   that a StatefulSet creates from its template binds to it. The pod starts on its old data:
   every file had the same checksum as before.
3. That PersistentVolume had a wrong `volumeAttributes.pool` on purpose. The volume was
   mounted from the pool of the record.
4. The PersistentVolume created by hand had no `pv.kubernetes.io/provisioned-by` annotation.
   After it was set back to `reclaimPolicy: Delete`, it was deleted with its claim like a
   provisioned one: the volume went to the trash of its pool.
5. `VolumeAttributesClass` is served as `storage.k8s.io/v1`.

### Checked with the tools alone

e2fsprogs, xfsprogs, rsync 3.5.2.

6. How much of a fresh device is left for data:

   | Size of the device | ext4 | XFS |
   |---|---|---|
   | 1 GiB | 88.5 % | 88.8 % |
   | 10 GiB | 92.3 % | 97.2 % |
   | 100 GiB | 92.9 % | 98.0 % |

   ext4 has 65,536 inodes per GiB. This number cannot be changed after the filesystem is
   created.
7. rsync with `--delete` into the root of an ext4 removes `lost+found`. With
   `--filter='P /lost+found'` it stays. From an ext4 root, `lost+found` is copied unless it is
   excluded.
8. rsync into a filesystem that is too small for the tree ends with code 11.
9. rsync into a filesystem that has fewer free files than the tree needs ends with code 23.
   The filesystem then reports no free file, while it still has free bytes. This was tried for
   an ext4 and for a directory of XFS under a project quota of files. A pass that ends with 23
   for another reason leaves files free. When the bytes run out with files of 40 MiB, rsync
   ends with code 11, and the filesystem has free files and also some free bytes: rsync
   removes the file it could not finish.
10. 400 MiB of files of 4 KiB each, copied into an XFS of 320 MiB, end rsync with code 23 and
    not 11: the files cannot be created. The XFS then has 240 KiB left to write and reports
    free files. An XFS of 2 GiB that was filled to its end has 200 KiB left. The same files
    copied into an ext4 of 150 MiB end rsync with code 11.

### Read in the code

9. A PersistentVolume is the same for a `Pinned` and a `Floating` volume: its node affinity is
   the label of the volume. Mobility is a field of the record only.
10. The driver declares `fsGroupPolicy: File`. So the kubelet applies `fsGroup` whatever
    `fsType` the PersistentVolume names.
11. A filesystem in a thin pool is mounted by the tag of its logical volume, not by the
    `fsType` of the request. Its mount options were those of the request before this design.
12. An agent took no operation whose source is its own node: every predicate asked for a
    volume that is moving to another node.
13. The controller created a PersistentVolume only for a volume with the restore label. A
    `Ready` volume that lost its PersistentVolume got none and was not marked.
14. A write of the `spec` of a volume changes its generation. A `Sync` that copied an earlier
    generation closes the chain of its migration. So the hand over cannot write `spec`.
15. The names of logical volumes do not contain their thin pool. The backend of a pool sees
    only the logical volumes of its thin pool.
16. `spec.storageClass` is empty on a volume whose claim was not known when it was created.
17. The limits of a directory volume follow its record every time the agent looks at it. The
    mode of its root was set when the directory was created and not again. The record had no
    count of the files of a volume: `status.usedInodes` is added for the refusal above.
18. Moving a volume of a thin pool to the trash removes its unfinished new volume and its
    snapshots. It does not remove a copy that waits to become the volume.

### Not tried

- A limit of `inodesPerGiB` that is applied to a volume in use.

## What is implemented

- `targetStorageClass` of a migration, the description of a volume as a volume of the
  StorageClass, and every refusal of [What the user writes](#what-the-user-writes).
- A change without a copy:
  - the write of `spec`;
  - the capability `classes`;
  - the mode of the root that follows `dirMode`;
  - the mount of a filesystem with the options of the record;
  - `status.usedInodes`.
- [The mark](#the-mark) and [`recreate-pv`](#bringing-the-objects-in-line) (`src/objects.rs`).
- A change with a copy between two directory pools of one node:
  - `status.from`;
  - the fence;
  - the hand over in one write of the status;
  - the change back;
  - the exchange of the data and its copy on the agent.
- A copy of blocks between two thin pools of one node, for a volume that keeps its filesystem
  and for a block volume. It uses the passes of a move between nodes, with a pipe in place of
  the network.
- A copy of a file tree where at least one side is thin: between a directory pool and a thin
  pool, and to another filesystem of a thin pool, including the pool of the volume itself.
  This includes:
  - `Backend::tree` and `Backend::incoming_tree`;
  - the reasons `NoRoom` and `NoFiles` of an operation;
  - the exchange of a volume and its copy inside one thin pool.

Where the code differs from the text above:

- A copy inside a node is one part, made by a local rsync: `parallelism` does not apply to it.
- A copy in a directory pool has no limit of its own while it is written. The limits of the
  volume are applied to it when it becomes the volume. It runs out of space only when the
  filesystem of the pool does.
- When the new StorageClass has a different `dirMode`, the root directory of the volume gets
  the new mode. When this happens depends on how the volume is copied:
  - Copied as files: the agent sets the new mode on the copy before the hand over. (rsync
    gives the copy the mode of the old root, so the agent has to fix it.)
  - Copied as blocks: the agent sets the new mode after the hand over, the same way it does
    for a change of StorageClass without a copy. It cannot do it earlier, because the copy
    must stay identical to the snapshot it was verified against. For a short time after the
    hand over a pod can see the root with the old mode.
- A volume has more files than the StorageClass allows when it has more files than the limit
  for its size. The count is the last measurement of the agent. It is not taken when the
  migration is resolved.
