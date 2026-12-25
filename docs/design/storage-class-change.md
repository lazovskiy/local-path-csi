# Design: a volume changes its StorageClass

This document is the contract for making a volume a volume of another StorageClass of the
driver, on the node it is on. It covers what the user writes and sees, what is put on record,
the steps, the copy inside a node, and how the objects of Kubernetes are brought in line
afterwards. It builds on [Volume migration and agent operations](migration.md) and changes
none of what that document says about a move between nodes.

## Goals

- A user who has two StorageClasses of the driver and asks for a volume to be of the other one
  gets that: another pool, another kind of pool, another filesystem, another mobility, whatever
  the two differ in.
- The pods are stopped for the last pass of a copy only, and not at all when no data has to
  move.
- The PersistentVolumeClaim and the PersistentVolume are left as they are, and both say which
  StorageClass the volume is of now.
- An administrator who wants the objects to tell the truth recreates them without touching a
  node.
- A volume that [comes back](../volume-lifecycle.md#volumes-that-come-back) from its data comes
  back as a volume of the StorageClass it has, not of the one it was created with.

Out of scope:

- a change of the StorageClass and of the node by one migration: two migrations do it;
- a block volume (`volumeMode: Block`) made a filesystem or the reverse: the claim says which,
  and a claim cannot change that;
- `VolumeAttributesClass`: Kubernetes offers it for a change that needs no restart of the pods.

## What the user writes

```yaml
apiVersion: local-path-csi.domik.fi/v1alpha1
kind: LocalVolumeMigration
metadata: {name: db-to-thin, namespace: prod}
spec:
  claims: [data-db-0]            # or podSelector
  targetStorageClass: local-thin-pinned
```

`spec` names `targetNode` or `targetStorageClass`, one of the two: `targetNode` is no longer
required by the schema, and the `Target` column of `kubectl get` shows whichever is set.
`cutoverTimeout` means what it means in a migration between nodes. The phases and
`status.downtimeSeconds` are the same.

A migration between nodes takes every claim of its pods, because the pods leave the node. This
one does not ask for that: the pods come back to their node, and a pod may change one volume
and keep another. All volumes of one migration go to the one StorageClass.

### What the volume becomes

The volume becomes what a volume of the new StorageClass is. The controller makes its new
description with what `CreateVolume` makes one with (`parse_spec`, `fit`), and gives them what
a request of the provisioner would carry:

- the parameters of the StorageClass;
- the capabilities a claim of that StorageClass would ask for: its
  `csi.storage.k8s.io/fstype`, its `mountOptions`, and the access mode and `volumeMode` of the
  volume;
- the pool as the agent of the node reports it;
- the size of the volume, read when the description is written and not before.

The claim on record is kept, and `storageClass` of the description is the name of the new
StorageClass.

| Of the StorageClass | The volume |
|---|---|
| `pool` | has its data there |
| `mobility` | follows its pods or not, from the hand over on |
| `dirMode`, `inodesPerGiB`, `deleteGracePeriod` | has them |
| `csi.storage.k8s.io/fstype`, `mountOptions` | has that filesystem and is mounted with those options, in a pool that makes filesystems |
| `reclaimPolicy`, `allowVolumeExpansion`, `volumeBindingMode` | nothing: Kubernetes reads them of the StorageClass the claim names |

The size, the access mode, the `volumeMode` and the claim stay.

A migration is refused, with the reason in `status.message`, when:

| What is wrong | Why |
|---|---|
| The StorageClass does not exist or is of another provisioner. | |
| A volume like this one could not be created with it: `CreateVolume` would refuse. | A block volume in a directory pool, `inodesPerGiB` in a thin pool, a filesystem the driver does not make, a size below the smallest filesystem, an unknown parameter. |
| Its pool is not `Ready` on the node of the volume, or has no room for the volume. | |
| The data is known not to fit: more is written than the size, or more files are there than `inodesPerGiB` of the StorageClass lets. | See [A volume that does not fit](#a-volume-that-does-not-fit). |
| The two pools are directory pools of one path. | They are one directory. |
| Its name, or the name of its pool, is not a value a label can have. | See [The mark](#the-mark). |
| The agent of the node does not say `classes`. | See [Agents of two versions](#agents-of-two-versions). |

A volume that is of that StorageClass already has nothing to do, and the migration succeeds at
once.

### With a copy and without

| The new description | What it takes |
|---|---|
| The same pool, and in a thin pool the same filesystem | No copy and no stop: the record is changed. |
| Anything else | A copy inside the node, and the pods stopped for its last pass. |

A change without a copy is one write of the `spec` of the volume. It fails when the record is
not the one the checks were made of, or when the volume is sent anywhere, and the checks are
made again.

The agent keeps the volume by its record. The limits and the passport follow today. The mode
of the root of the volume is set only when a volume is made: an agent that says `classes` sets
it again when `dirMode` of the record is not the one of the passport. Mount options are those
of the next mount. The migration has succeeded when the agent has reported the volume `Ready`
of the new generation; then the [mark](#the-mark) is put.

In a migration of several volumes those that need no copy are changed last, when the others
are handed over: a rollback before that has nothing of theirs to undo. A write that is refused
then is made again; the migration stays in `Finishing` and its message names the volume and
what keeps it.

The count of files is taken when the migration is resolved: files made between then and the
write may be more than the new limit lets, and the pod is then refused new ones, as under any
limit. A pool without quota counts no files and has no limit of them.

## The record

Today the record describes one thing, and every reader takes it for both the volume wanted and
the data there is. While a volume changes its StorageClass the two differ:

| Field | Meaning | Written by |
|---|---|---|
| `spec` | The volume as it has to be. | the controller |
| `status.from` | The volume as its data is, while that is not `spec`: the pool, the StorageClass, the mobility, `dirMode`, `inodesPerGiB`, the grace period, the filesystem and the mount options of before. | the controller |

`status.from` is there from the fence to the hand over or the end of a rollback. A volume that
has it and whose `spec` differs from it is sent to another StorageClass. The controller writes
it before it changes `spec`, as a write that fails when the record has changed: a record never
says that data is where it is not. It is the rule `status.node` goes by (`with_data_node`).

The pool of the data is the pool of `status.from`, or `spec.pool` without it. The StorageClass
a volume is of is `spec.storageClass` of a volume that is not sent.

A volume is sent somewhere while `spec.node` is not the node of its data or it is sent to
another StorageClass. Every question "is the volume where it has to be" is asked of both:

| Where | Today | Becomes |
|---|---|---|
| `LocalPathVolume::destination`, `::migration` | by node | by node and by `status.from` |
| `copies`, `syncs` of an operation; `asked` of the agent | an operation on the node of the data is nobody's | one of a change of StorageClass is taken up |
| `resolve`, `cut_over`, `finish` of a migration | a volume on the target node is done | done when it is of the StorageClass too |
| `call_back`, `tidy` of a migration | a volume on the source node needs no `Cancel` | it does while it is sent to a StorageClass, and `spec` is set back |
| The calls back of a move (`relocation`, `publish`) | set `spec.node` back | never touch a volume sent to a StorageClass: see below |
| `Cancel` on the agent | leaves a copy on the node that holds the volume | removes the copy of a change, leaves the data |
| `kept_copy`, `clear_incoming` of the agent | keep a warm copy of a volume on another node | and of a volume that changes |
| The accept of a copy (`Agent::reconcile`) | reads the record again: the data is on this node | and the volume is not sent to a StorageClass |

A volume sent to another StorageClass is its migration's, or it is called back. The moves that
pods ask for do not know such a volume: a pod always waits for it on its node, so "no pod waits
there" never calls it back, and a `Sync` asked for the volume itself would be nobody's. So for
such a volume:

- the controller asks for no `Sync` of its own and never hands it over (`relocate`), and
  `ControllerPublishVolume` on another node refuses it and sends it nowhere;
- the rule of a migration whose object is gone stays (`tidy`): a group with a volume handed
  over is completed, the others of it are handed over when their last pass is copied;
- a volume that no migration object has and no chain can hand over is called back: after a
  rollback that was interrupted, after a migration object deleted then, and when the last pass
  of a volume whose migration object is gone reports lack of room.

A call back is always the same three things: a `Cancel`, which removes the copy; `spec` set to
what `status.from` says; `status.from` removed. Stopped anywhere, the controller goes on from
what the record says: a `status.from` that says what `spec` says is removed. The volume is back
in a state every pod can mount.

`ControllerExpandVolume` refuses a volume while a chain of a change of StorageClass is open
for it or it has `status.from`: the resizer asks again when the change is over. The copy is made
for one size, and `status.from` does not carry one.

A move between nodes keeps the pool, and has no `status.from` to keep.

An agent writes neither `spec` nor `status.from`: the admission policy that keeps it from
`status.node` keeps it from this.

`status.moves` counts the changes of place: of node, or of where the data is on its node. Of two
copies of a volume the one whose passport has the larger number is the newer, as today.

### Who reads what

| Reader | Reads |
|---|---|
| `NodePublishVolume` (`node::fence`) | refuses a volume that is sent anywhere; mounts from the pool of `spec` otherwise |
| The mount of a filesystem of a thin pool | the filesystem of the logical volume, as today; the mount options of the record, not of the request |
| The agent: the volume it keeps, measures and limits (`Agent::reconcile`) | `status.from` while it is there, `spec` otherwise |
| The agent: the source of a copy, and the snapshots a pass starts from | the same |
| The agent: the copy it makes | the description its `Copy` carries; `spec` for a `Sync` |
| Room taken (`capacity::taken_in_pool`) | the pool of the data, the pool of `spec`, and the pool of an open `Copy` |
| Placement of a `Floating` volume | `spec`, once the volume is not sent |
| Metrics of the controller by pool | the pool of the data |

`volumeAttributes.pool`, `fsType` and `mountOptions` of an existing PersistentVolume cannot be
changed and are not read: the agent mounts by the record and by what the data says of itself.

## Steps of a change with a copy

The steps of [a migration](migration.md#steps-of-a-migration), with the node of the volume as
both source and target.

| Step | What happens |
|---|---|
| Resolve | The checks of [What the user writes](#what-the-user-writes), and those of a migration that do not need two nodes: the pods, the volume `Ready`, no other migration. |
| Precopy | A `Copy` on the node of the volume. It carries the new description of the volume: the copy is made by it. The room is taken in its pool from now on. The agent copies twice while the pods run. |
| Precheck | The node is schedulable: the pods come back to it. A dry-run eviction passes. |
| Fence | `status.from` is written, then `spec` becomes the new description. From now on the node gives the volume to no pod. |
| Evict | The pods of the volume created before the fence are evicted. Their controller starts them again on the same node, where they wait for the volume. |
| Final | When nothing has the volume mounted, a `Sync` with `verify: Checksum`. |
| Hand over | One write of the status, the one a move between nodes makes (`commit_move`), that also removes `status.from`: `moves` one up, the phase `Pending`, what the agent reported cleared. The agent puts the old data in the trash of its pool and makes the copy the volume. |
| Finish | The agent has reported the volume `Ready`. The [mark](#the-mark) is put. |

The hand over is the point of no return, and it is one write of the status: it does not change
the generation of the volume, by which the chain of the migration is told
(`LocalPathVolume::migration`). The fence does, as the fence of a move between nodes does, and
the `Sync` is made after it. Before the hand over a rollback is a `Cancel` and a
[call back](#the-record); the copy is removed and its room given back.

Nothing changes in the labels of the nodes during the change: the volume stays on its node, and
while a migration has it the migration and not the pods says where it goes. After the hand over
a volume that has become `Floating` follows its pods to the nodes that have its pool, and one
that has become `Pinned` stays.

While the migration has the volume, `DeleteVolume` refuses it, as it does for a migration
between nodes.

## The copy inside a node

One agent has both ends. It makes the copy with what a copy between nodes is made of, without
the network between: no TLS, no compression, no limit of `transfer.bandwidthLimitKiB`. A copy
inside a node is made in one part: the disks hold such a copy, not a link.

| From | To | The copy |
|---|---|---|
| directory | directory | the tree, by rsync |
| thin pool | thin pool, the same filesystem, or a block volume | the blocks of a snapshot, written and read back, then what changed since |
| thin pool | thin pool, another filesystem | the tree |
| directory | thin pool, or the reverse | the tree |

A copy of blocks is a pass of [the thin-LVM backend](thin-lvm.md): every pass is proved by its
hashes, and a copy with a filesystem is mounted once for a trial. A copy of a tree is the copy
of a directory volume: two passes while the pods run, and a last pass with `--delete
--checksum`, then passes until one finds nothing.

### The tree of a thin volume

| | Where rsync reads or writes |
|---|---|
| A thin volume in use, as the source | A snapshot of it, taken with the filesystem frozen and mounted read-only the way a copy is mounted for its trial. Every warm pass takes a new one. The rules of [a pool that fills](thin-lvm.md#a-pool-that-fills) hold for these snapshots. |
| A thin volume nothing has mounted, as the source of the last pass | The volume itself, mounted read-only by the agent. |
| A thin volume as the destination | The logical volume of the copy, with the filesystem a new volume of the StorageClass gets, mounted by the agent for the time of a pass. |

The `lost+found` of the root of an ext4 is of the filesystem and not of the volume. It is not
copied from a thin volume, and the one of the copy is kept by every pass (`--filter='P
/lost+found'`): a pass with `--delete` removes it otherwise.

A directory in use is read as it is, as today.

### A volume that does not fit

The size of a volume in a directory pool is a limit of what is written; in a thin pool it is
the size of a device, of which the filesystem takes its share: a fresh ext4 leaves 88 to 93 of
a hundred, a fresh XFS 89 to 98, the less the smaller the volume. A full directory volume does
not fit a thin volume of its size. The reverse may not fit a limit of `inodesPerGiB`.

Nobody guesses the share. A change is refused in advance only when more is written than the
size. Otherwise the warm copy tells: it is made while the pods run, and a copy that does not
fit fails there, with the pods never stopped. The `Copy` reports it as lack of room, by a
reason of its own and not by its message, and the migration fails with the numbers.

A copy does not fit by its bytes, reason `NoRoom`, or by the number of its files, reason
`NoFiles`: an ext4 holds as many files as it was made with. rsync ends a pass that could not
write a file with code 11. One that could not make a file it ends with code 23, as it ends a
pass that failed for anything else, and the agent then asks the filesystem of the copy. Less
than 1 MiB left to write there is `NoRoom`: an XFS makes no file without room for one, so
small files fill it without a write that fails. No file left to give is `NoFiles`. Anything
else is a failure the agent tries again after.

A last pass that runs out of room, of data written since the warm copy, reports the same
reason. The controller calls the migration back at once and does not wait for
`cutoverTimeout`: the pods start on the old data.

### Where the copy is kept

In the pool it is made for, where a copy from another node is kept: `incoming/<pv>` of a
directory pool, the logical volume `incoming.<pv>` of a thin pool.

In a directory pool a copy of the volume found in the trash of the new pool is taken as the
start of the copy, as it is for a move between nodes: a volume that goes back where it was
within `transfer.keepSource` copies only what changed. A volume of a thin pool is copied whole.

The warm copy is not sealed: only the last pass writes the passport that makes a copy complete,
so a copy cannot become the volume before its last pass.

### The old data and the copy

After the hand over the agent first puts the old data in the trash of its pool, for
`transfer.keepSource`, and then gives the copy the name of the volume. In that order, because
the two may want one name: the names of logical volumes are of the volume group, and the old
data and the copy may be in one group, in two thin pools of it or in one.

The agent tells the two by the record and not by where they are. While the volume has
`status.from`, the data is the volume and the copy is a copy. Without it, a complete copy next
to data whose passport has an older `moves` says the hand over has been made: the data goes to
the trash, the copy becomes the volume. Stopped between the two, the agent finds a complete
copy and no volume, which it knows today.

The agent looks for a complete copy before it keeps a volume, and keeps nothing next to which
one lies: keeping a volume writes the passport of the record on it, and the old data would then
say it is the new volume, with a filesystem it does not have. Between the last pass and the
hand over the volume is so left alone; its phase and conditions stay as they were.

The hand over lets the kubelet mount the volume again, and it may ask before the agent has made
the exchange. `NodePublishVolume` reads the same two facts: data whose passport has an older
`moves` than the record, with a complete copy next to it, is given to no pod. The kubelet asks
again and gets the copy. A pod given the old data would write to what goes to the trash, and
the agent does not put away data a pod has.

A complete copy next to data whose passport is not older than the record is not the volume to
be: the hand over was not made and a call back has taken the record back. It is a copy nobody
waits for, and the agent removes it, `Cancel` or no `Cancel`.

A pass that has two logical volumes of one volume group, the data and the copy, takes the lock
of the volume once for both.

A copy into a thin pool takes room of the pool as it is written, as a copy from another node
does.

## Room

The size of the volume is taken in the pool of the copy from the `Copy` on, by the open chain,
and in the pool of the data until the hand over. The trash does not count.

## The mark

A PersistentVolumeClaim cannot change its `storageClassName`, and a PersistentVolume cannot
change its `volumeAttributes`. After the change both still name the old StorageClass. The
controller says the truth in labels on both objects:

```yaml
metadata:
  labels:
    local-path-csi.domik.fi/storage-class: local-thin-pinned
    local-path-csi.domik.fi/pool: thin
```

```
$ kubectl get pvc -n prod -L local-path-csi.domik.fi/storage-class
NAME        STATUS   CAPACITY   STORAGECLASS          STORAGE-CLASS
data-db-0   Bound    100Gi      local-path-floating   local-thin-pinned
```

- The labels are there while the volume has a `spec.storageClass` that is not the
  `storageClassName` of the object; otherwise they are removed. A volume that never changed has
  none. The controller keeps them so, whoever removes them, and a claim made anew for the volume
  gets them by the same rule.
- While the volume is sent somewhere its labels are left as they are: they say what was true
  last, and a volume that moves between nodes does not lose and get them at every move.
- The group in the keys is the `apiGroup` of the chart.
- A label has at most 63 characters of a limited set: a StorageClass or a pool whose name is not
  such a value is refused when the migration is resolved.
- An event on the claim says what the labels are for, when they are put.

The controller needs `patch` on PersistentVolumeClaims for it; it has it on PersistentVolumes.

Everything the driver decides goes by the record of the volume, never by the labels.

What stays of the old StorageClass until the objects are made anew: Kubernetes lets a claim
grow by `allowVolumeExpansion` of the StorageClass the claim names, `reclaimPolicy` is the one
the PersistentVolume has, and the PersistentVolume names the filesystem and the mount options
of before, which the agent does not read.

## Bringing the objects in line

For a cluster whose objects have to name the StorageClass the volume is of, the claim and the
PersistentVolume are made again around the data. The driver gives one thing for it: on request,
it makes the PersistentVolume of a volume that has none.

```sh
# The template of the StatefulSet names the new StorageClass from now on.

# Keep the data when the claim goes.
kubectl patch pv <pv> -p '{"spec":{"persistentVolumeReclaimPolicy":"Retain"}}'

# Stop the workload, remove the objects. The data and the LocalPathVolume stay.
kubectl -n prod delete statefulset db
kubectl -n prod delete pvc data-db-0
kubectl delete pv <pv>

# Ask for the PersistentVolume again, and wait until it is there: a claim made before it
# would get a new, empty volume.
kubectl annotate localpathvolume <pv> local-path-csi.domik.fi/recreate-pv=true
kubectl wait --for=create pv/<pv> --timeout=120s

# The StatefulSet makes the claim of the new StorageClass; it binds to the old data.
kubectl apply -f db-statefulset.yaml

# Back to the policy of the StorageClass, if wanted.
kubectl patch pv <pv> -p '{"spec":{"persistentVolumeReclaimPolicy":"Delete"}}'
```

On the annotation the controller makes the PersistentVolume that
[a volume brought back](../volume-lifecycle.md#approve-a-restored-volume) gets
(`restore::persistent_volume`): the name of the volume, its StorageClass, pool, filesystem and
mount options from the record, `reclaimPolicy: Retain`, reserved for the namespace and name of
the claim on record. It then removes the annotation and writes an event.

| The volume | What the controller does |
|---|---|
| is `Ready`, has a claim on record, no PersistentVolume, and is not sent anywhere | makes the PersistentVolume |
| has a PersistentVolume, one that is being deleted too | removes the annotation; an event says nothing was made |
| has no claim on record | leaves the annotation; an event says why: its PersistentVolume would be anybody's |
| is `Orphaned`, `Lost`, being deleted or being migrated | leaves the annotation; an event says why |

The reason goes to an event and not to `status.message`: the agent writes that field with every
report.

The PersistentVolume is reserved for the claim name the volume was created for. A workload that
is to use another name has its PersistentVolume made by hand.

An agent cannot write the annotation: the admission policy that keeps it from the approval of a
restored volume keeps it from this one. Who can write it can give the data to a claim of the
recorded name, which is what approving a restored volume gives.

The pods are stopped from the deletion of the StatefulSet to its return. No data is copied.

## A volume that comes back

The passport next to the data is the `spec` of the record. The last pass of a copy writes it
after the fence, when `spec` is the new description, and the agent writes it again when the
copy has become the volume; a change without a copy rewrites it in place. A volume brought back
from that data is a volume of the new StorageClass: its PersistentVolume names it, and a claim
of that StorageClass binds to it.

The data left in the trash has the passport of before, which says what that data is. Moved back
by hand while the record exists, it is an older copy and goes to the trash again.

## Agents of two versions

`LocalPathNode.status.capabilities` gets `classes`. An agent that does not say it would leave a
`Copy` on its own node alone, with no word, and would keep a volume by a `spec` that is not its
data: the controller starts no change of StorageClass, with a copy or without, on its node.

The CRDs are upgraded with the chart before the controller: `targetStorageClass` and
`status.from` are fields an older schema does not keep.

An agent put back to an older version while a volume is sent to a StorageClass takes `spec` for
the description of the data, finds no such volume and reports it `Lost`. The data is not
touched, and the agent of this version finds it again.

## Tests

- Unit tests of the controller: every refusal of the table; the description of a volume for each
  parameter of a StorageClass, written out, and the claim kept; a change with nothing to copy is one
  write and stops no pod, fails on a record that has changed, and succeeds only when the agent has
  reported the new generation; in a migration of two volumes the one that needs no copy is written
  at the hand over of the other, and not at all when that one is called back; a volume of the
  StorageClass already is done; the steps in order; `status.from` is on record before `spec`
  changes, and a write lost in between leaves a volume that is not sent; the hand over is one write
  of the status and leaves the generation; a controller stopped before or after the hand over asks
  for no second last pass; a rollback makes a `Cancel` and leaves `spec` as it was and no
  `status.from`; a rollback stopped between its two writes is finished; a migration deleted after
  the fence is called back, and one deleted with a volume of its group handed over is completed; a
  volume sent to a StorageClass is asked for no `Sync` of its own; lack of room in a `Copy` fails
  the migration with no eviction, in a `Sync` calls it back at once; `ControllerExpandVolume`
  refuses a volume from its `Copy` to the end of the change; `ControllerPublishVolume` on another
  node refuses a volume sent to a StorageClass; room is taken in both pools while the chain is open;
  a claim of the pods that is not listed does not refuse the migration.
- Unit tests of a call back: it always makes a `Cancel`; a volume whose migration object is gone
  and whose last pass lacks room is called back; a complete copy next to data that is not older
  than the record is removed by the agent.
- Unit tests of the record: a volume with a `status.from` that differs from its `spec` is sent;
  `node::fence` refuses it; a `Copy` on the node of the data is the agent's when it is of a change.
- Unit tests of the mark: no labels on a volume that never changed, nor on one that is sent; labels
  put, kept, and removed when the names agree.
- Unit tests of `recreate-pv`: the rows of its table.
- Agent, with real directories: the warm copy is kept by the sweep of unfinished copies; the volume
  is kept by `status.from` while it is there, limits and all; the copy becomes the volume when the
  record, read again, has no `status.from` and not before; the old data goes to the trash first;
  data next to a complete copy is not kept and its passport not rewritten; the mode of the root
  follows a `dirMode` that changed; a `Cancel` removes the copy and leaves the volume; an agent
  restarted at every step ends with one volume and at most one copy in the trash.
- Root tests of the thin backend: a volume moves between two thin pools of one volume group and of
  two as blocks, and reads as its snapshot did; a volume changes its filesystem inside one thin
  pool, and an agent stopped after the hand over mounts the new one; a tree goes from a directory to
  a thin volume and back with every owner, mode, time, link and extended attribute, and `lost+found`
  is neither copied nor removed; a tree that does not fit, by its bytes or by the number of its
  files, says lack of room; the trial mount refuses
  a broken copy; a block volume moves without one.
- `e2e/kind.sh`, a new section: a change between two directory pools under a pod that writes; a
  change of mobility alone, with no pod stopped; labels on the claim and the PersistentVolume; the
  way back; a cancelled migration.
- `e2e/kind-thin-lvm.sh`, new sections: a directory volume becomes a thin one and back, under a pod
  that writes, data whole; ext4 becomes XFS; a full directory volume fails in `Precopying` with its
  pod running; the sequence of [Bringing the objects in line](#bringing-the-objects-in-line), after
  which the claim names the new StorageClass and the labels are gone; a volume whose record was lost
  after the change is brought back from its data with the new StorageClass.

## Assumptions checked

Checked on a real cluster (Kubernetes 1.36, the driver of v0.3.1, a directory volume of 20 GiB):

1. With `reclaimPolicy: Retain`, deleting the StatefulSet, the claim and the PersistentVolume
   leaves the `LocalPathVolume` `Ready`, its data in place and the label of the volume on its
   node. `DeleteVolume` is not called.
2. A PersistentVolume made by hand with the name of the volume, `Retain`, a `claimRef` of
   namespace and name without a uid, and the node affinity of the volume is bound by the claim
   a StatefulSet makes from its template. The pod starts on its old data: every file had the
   checksum of before.
3. That PersistentVolume had a wrong `volumeAttributes.pool` on purpose. The volume was mounted
   from the pool of the record.
4. Set back to `reclaimPolicy: Delete`, the PersistentVolume made by hand, which had no
   `pv.kubernetes.io/provisioned-by` annotation, is deleted with its claim as a provisioned one
   is: the volume went to the trash of its pool.
5. `VolumeAttributesClass` is served as `storage.k8s.io/v1`.

Checked with the tools alone (e2fsprogs, xfsprogs, rsync 3.5.2):

6. Of a device of 1, 10 and 100 GiB a fresh ext4 leaves 88.5, 92.3 and 92.9 of a hundred to
   write, a fresh XFS 88.8, 97.2 and 98.0. ext4 has 65,536 inodes per GiB, whatever is asked of
   it later.
7. rsync with `--delete` into the root of an ext4 removes `lost+found`; with `--filter='P
   /lost+found'` it stays. From an ext4 root it is copied unless excluded.
8. rsync into a filesystem too small for the tree ends with code 11.
9. rsync into a filesystem with fewer files to give than the tree has ends with code 23, and
   the filesystem then reports no free file while it has bytes to spare: tried for an ext4 and
   for a directory of XFS under a project quota of files. A pass that ends with 23 for another
   reason leaves files free. Out of bytes by files of 40 MiB, rsync ends with code 11, and the
   filesystem has files free and some bytes too: rsync removes the file it could not finish.
10. Files of 4 KiB, 400 MiB of them, into an XFS of 320 MiB end rsync with code 23 and not 11:
    the files cannot be made. The XFS then has 240 KiB left to write and reports files free; one
    of 2 GiB filled to its end has 200 KiB. The same files into an ext4 of 150 MiB end rsync
    with code 11.

Read in the code:

9. A PersistentVolume is the same for a `Pinned` and a `Floating` volume: its node affinity is
   the label of the volume. Mobility is a field of the record only.
10. The driver says `fsGroupPolicy: File`: the kubelet applies `fsGroup` whatever `fsType` the
    PersistentVolume names.
11. A filesystem of a thin pool is mounted by the tag of its logical volume, not by the
    `fsType` of the request. Its mount options are those of the request today.
12. An agent takes up no operation whose source is its own node: every predicate asks for a
    volume sent to another node.
13. The controller makes a PersistentVolume only for a volume with the restore label; a `Ready`
    volume that lost its PersistentVolume gets none and is not marked.
14. A write of the `spec` of a volume changes its generation, and a `Sync` that copied an
    earlier generation closes the chain of its migration: the hand over cannot write `spec`.
15. The names of logical volumes do not carry their thin pool, and the backend of a pool sees
    only the logical volumes of its thin pool.
16. `spec.storageClass` is empty on a volume whose claim was not known when it was made.
17. The limits of a directory volume follow its record every time the agent looks at it; the
    mode of its root is set when the directory is made and not again. The record has no count
    of the files of a volume: `status.usedInodes` is added for the refusal above.
18. Trashing a volume of a thin pool removes its unfinished new volume and its snapshots, and
    not a copy that waits to become it.

Not tried:

- a limit of `inodesPerGiB` put in place on a volume in use.

## What is implemented

- `targetStorageClass` of a migration, the description of a volume as a volume of the
  StorageClass, and every refusal of [What the user writes](#what-the-user-writes).
- A change without a copy: the write of `spec`, the capability `classes`, the mode of the root
  that follows `dirMode`, the mount of a filesystem with the options of the record,
  `status.usedInodes`.

- The [mark](#the-mark) and [`recreate-pv`](#bringing-the-objects-in-line) (`src/objects.rs`).
- A change that takes a copy between two pools of directories of one node: `status.from`, the
  fence, the hand over in one write of the status, the way back, and the swap of the data and
  its copy on the agent.
- A copy of blocks between two thin pools of one node, for a volume whose filesystem stays and
  for a block volume: the passes of a move between nodes, with a pipe in place of the network.
- A copy of a tree with a thin side - between a pool of directories and a thin pool, and to
  another filesystem of a thin pool, the pool of the volume too: `Backend::tree` and
  `Backend::incoming_tree`, the reasons `NoRoom` and `NoFiles` of an operation, the swap of a
  volume and its copy inside one thin pool.

Where the code differs from the text above:

- A copy inside a node is one part, made by a local rsync: `parallelism` does not apply to it.
- A copy in a pool of directories has no limit of its own while it is written: the limits of
  the volume are put on it when it becomes the volume. It runs out of room only when the
  filesystem of the pool does.
- When the new StorageClass has a different `dirMode`, the root directory of the volume gets
  the new mode. When this happens depends on how the volume is copied:
  - Copied as files: the agent sets the new mode on the copy before the hand over. (rsync
    gives the copy the mode of the old root, so the agent has to fix it.)
  - Copied as blocks: the agent sets the new mode after the hand over, the same way it does
    for a change of StorageClass without a copy. It cannot do it earlier, because the copy
    must stay identical to the snapshot it was verified against. For a short time after the
    hand over a pod can see the root with the old mode.
- A volume has more files than the StorageClass lets when it has more than the limit of its
  size: the count is of the last measurement of the agent, not taken when the migration is
  resolved.
