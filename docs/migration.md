# Migration of volumes

A `LocalVolumeMigration` moves volumes and the pods that use them to another node. The data is
copied while the pods run; the pods are stopped only for the last pass of the copy. For how the
migration is built, see the [design](design/migration.md).

A migration can also leave the volumes on their node and make them volumes of
[another StorageClass](#a-volume-of-another-storageclass).

What can be migrated:

- `Pinned` and `Floating` volumes whose pods belong to a controller that starts them again: a
  Deployment, a StatefulSet, or another controller.
- Claims without pods.

## Example

```yaml
apiVersion: local-path-csi.domik.fi/v1alpha1
kind: LocalVolumeMigration
metadata:
  name: move-db
  namespace: prod
spec:
  podSelector:
    matchLabels: {app: db}
  targetNode: node-b
  cutoverTimeout: 30m
```

```sh
kubectl -n prod get localvolumemigrations     # or: kubectl get lvmig
kubectl -n prod describe lvmig move-db        # the events tell every step
```

## Spec

| Field | Meaning |
|---|---|
| `claims` | Claims of the namespace to move. |
| `podSelector` | Pods of the namespace whose claims of this driver to move. Set either this or `claims`, not both. |
| `targetNode` | The node to move to. Set either this or `targetStorageClass`. |
| `targetStorageClass` | The StorageClass of this driver the volumes are to be of, on the node they are on. See [A volume of another StorageClass](#a-volume-of-another-storageclass). |
| `cutoverTimeout` | How long the pods may take to stop after they are evicted, for example `30s`, `30m`, `1h`. Default `30m`. After that the migration is called back. |
| `parallelism` | How many parts of a volume are copied at the same time, `1` to `64`. Default: `transfer.parallelism` of the chart. See [Transfer settings](floating-volumes.md#transfer-settings) for what comes in parts. |

The spec cannot be changed. To change a migration, delete it and create another.

What follows, up to [A volume of another StorageClass](#a-volume-of-another-storageclass), is
about a migration to a node.

The volumes of a pod move together. If `claims` leaves out a claim of this driver that one of the
pods also uses, the migration is refused and the message names that claim. With `podSelector`,
all selected pods have to run on one node.

## Steps

| Phase | What happens |
|---|---|
| (none) | The controller checks the request. If it cannot be done, the phase is `Failed` and `message` says why. If the volumes are on the target already, the phase is `Succeeded`. |
| `Precopying` | The target copies every volume twice while the pods run. The room for the volumes is taken on the target from now on. When the copies are done, the controller checks that the target is open for scheduling and that the pods may be evicted now (a dry run of the eviction). While they may not, the migration waits, and `message` says why. |
| `CuttingOver` | The volumes are sent to the target: from now on the old node does not mount them. The pods are evicted through the Eviction API, which keeps to PodDisruptionBudgets. When they have stopped, the last pass copies what changed, comparing the contents of every file. Then all volumes are handed over to the target together. |
| `Finishing` | The volumes are on the target. Pods of the volumes that came up on another node are evicted, at most 5 times. |
| `Succeeded` | The target has the volumes. `downtimeSeconds` is the time from the cutover to the handover: how long no node could mount the volumes. The pods need a few more seconds to start. |
| `RollingBack`, `Failed` | The move is called back: the copies on the target are removed, and the volumes stay on their old node. |

A volume of a [thin pool of LVM](thin-lvm.md#a-pool-that-fills) that is short of room is not
copied while a pod uses it. The migration stays in `Precopying`, and `status.message` of the
`LocalCSIAgentOperation` of the copy says why.

The same holds for a volume of a thin pool whose filesystem the kernel of the target does not
mount: the target [tries the copy](thin-lvm.md#volumes-that-move) before the cutover, and the
pods keep running where they are.

## Where the pods go

A pod of a volume is scheduled to a node that carries the label of the volume: see
[Node labels of volumes](architecture.md#node-labels-of-volumes). The migration moves the label,
and the PersistentVolume stays as it is, for a `Pinned` volume as for a `Floating` one:

- While the target copies the volumes, the labels are on the old node, where the pods run.
- At the cutover, before the pods are evicted, the labels are put on the target alone. A pod
  that is created from then on is scheduled to the target and waits there for its volumes.
- When the move is called back, the labels return to the old node.

A pod that names its node (`nodeName`) passes by the scheduler. On the old node it does not get
the volumes once they are sent to the target.

## What is refused

The migration fails at once, before anything is copied, when:

- a pod of the volumes has no controller, belongs to a Job, or belongs to a DaemonSet: nothing
  would start it again on the target;
- the pods run on more than one node;
- a claim does not exist, is not bound, or is not a volume of this driver;
- a volume is not ready, is being deleted, is on its way to another node, is migrated by another
  migration, or was brought back from its directory and waits for approval;
- the PersistentVolume of a volume was created by a version of the driver that had the pod
  webhook: it does not ask for the label of the volume. Convert it with
  [`hack/convert-pv.sh`](../hack/README.md);
- the agent of the target or of the old node does not report, or runs an older version;
- the pool of a volume on the target is not ready or has no room for the volumes;
- the pool of a volume on the target keeps its volumes another way: a volume of a directory pool
  does not move to a [thin pool of LVM](thin-lvm.md#volumes-that-move), nor the other way round.

## When the move is called back

- The pods have not stopped within `cutoverTimeout`.
- The agent of the target stops reporting before the handover.
- A claim or a volume of the migration is deleted before the handover.
- You delete the `LocalVolumeMigration` before the handover.

The pods of the claims that went to the target are evicted. Their controller starts them again,
and they go to the node with the data.

A claim that is made larger while its volume is on the way to the target grows once the volume
is handed over or the move is called back; until then its `Resizing` condition stays.

Once one volume of a migration is handed over, there is no way back. If you delete the migration
then, the controller hands over its other volumes as well: the volumes of a pod are never split
between two nodes.

## A volume of another StorageClass

A migration with `targetStorageClass` makes its volumes volumes of another StorageClass of the
driver. The volumes stay on their nodes.

```yaml
apiVersion: local-path-csi.domik.fi/v1alpha1
kind: LocalVolumeMigration
metadata:
  name: db-floating
  namespace: prod
spec:
  claims: [data-db-0]
  targetStorageClass: local-path-floating
```

Where the data stays as it is - the new StorageClass names the pool of the volume and, in a
[thin pool of LVM](thin-lvm.md), its filesystem - nothing is copied and no pod is stopped. A
filesystem that is named and the same one taken by default, ext4, are one.

A StorageClass of another pool, or of another filesystem in a thin pool, takes a copy, made on
the node of the volume: [A volume that changes its pool](#a-volume-that-changes-its-pool).

| From | To | What is copied |
|---|---|---|
| A pool of directories | A pool of directories | The files. |
| A thin pool | A thin pool, the same filesystem | The blocks, as in a move to another node. |
| A thin pool | The same or another thin pool, another filesystem | The files, into a filesystem made for them. |
| A pool of directories | A thin pool, and back | The files. |

A block volume is copied between two thin pools only.

The volume becomes what a new volume of the StorageClass would be:

| Of the StorageClass | The volume |
|---|---|
| `mobility` | follows its pods to other nodes or stays, from then on |
| `dirMode` | has that mode on its root; files and directories below are left as they are |
| `inodesPerGiB` | has that limit of files |
| `deleteGracePeriod` | is kept in the trash that long when it is deleted |
| `mountOptions`, in a thin pool | is mounted with them from the next mount on |

The size, the access mode and the claim of the volume stay. `reclaimPolicy` and
`allowVolumeExpansion` do not change: Kubernetes reads them of the PersistentVolume and of the
StorageClass the claim names.

The PersistentVolumeClaim and the PersistentVolume cannot be changed and still name the
StorageClass the volume was made with. The controller says what the volume is of in two labels
on both:

```
$ kubectl get pvc -n prod -L local-path-csi.domik.fi/storage-class,local-path-csi.domik.fi/pool
NAME        STATUS   CAPACITY   STORAGECLASS   STORAGE-CLASS         POOL
data-db-0   Bound    100Gi      local-path     local-path-floating   default
```

- The labels are there while the claim, or the PersistentVolume, names another StorageClass than
  the volume is of. Objects that name it have none.
- The controller watches the volumes, the PersistentVolumes and the labelled claims, and acts on
  a change within seconds: a label that was removed is put back, and one put by hand on an
  object that names the StorageClass of its volume is removed.
- While a volume is on its way to another node its labels are left as they are.
- The group in the keys is `apiGroup` of the chart.
- An event `StorageClassLabelled` on the claim says what the labels are for.

The driver decides nothing by the labels. What a volume is of is `spec.storageClass` of its
`LocalPathVolume`:

```sh
kubectl get localpathvolume <pv> -o jsonpath='{.spec.storageClass}'
```

The data says it too: the passport next to it is rewritten with the change. A volume that is
[brought back from its data](volume-lifecycle.md#volumes-that-come-back) is a volume of the
StorageClass it had become.

The migration is `Succeeded` when the agent of the node keeps the volume by its new description.
A volume that is of the StorageClass already has nothing to do. A migration back to the
StorageClass the volume was made with undoes the change.

The rule that the volumes of a pod move together does not hold here: the pods stay on their
node, and a pod may have one volume changed and another not.

Such a migration fails at once when:

- it names `targetNode` as well;
- the StorageClass does not exist or is of another provisioner;
- a volume like this one could not be created with the StorageClass: a block volume in a pool of
  directories, `inodesPerGiB` or an unknown filesystem in a thin pool, an unknown parameter;
- the pool of the StorageClass is not `Ready` on the node of the volume;
- the volume has more files than `inodesPerGiB` of the StorageClass lets a volume of its size
  have;
- the name of the StorageClass or of its pool is not a value a label can have: at most 63
  letters, digits, `-`, `_` and `.`, with a letter or a digit first and last;
- a volume is not ready, is being deleted, is on its way to another node, is migrated by another
  migration, or was brought back from its directory and waits for approval;
- the agent of the node of a volume does not report, or runs an older version;
- the data would have to be copied and the two pools are one directory or one thin pool of the
  node under two names;
- the data would have to be copied as files and more is written in the volume than its size,
  which a pool of directories without quotas allows;
- the data would have to be copied and its pool has no room for it next to the volume, or a pod
  of the volume has no controller that would start it again.

### A volume that changes its pool

The data is copied into the pool of the new StorageClass on the same node. The pods of the
volume are stopped for the last pass, as in a move to another node:

| Phase | What happens |
|---|---|
| `Precopying` | The agent of the node copies the volume into the new pool while the pods run. The room for the copy is taken there from now on. When the copy is done, the controller checks that the pods may be evicted now. |
| `CuttingOver` | The record describes the volume as one of the new StorageClass; what it was is kept in `status.from`, and the node does not mount it from now on. The pods are evicted. When they have stopped, the last pass copies what changed, comparing the contents of every file. Then the copy becomes the volume. |
| `Finishing` | The agent keeps the copy as the volume. Volumes of the migration whose data stays as it is are changed now. |
| `Succeeded` | `downtimeSeconds` is the time from the cutover to the handover. |
| `RollingBack`, `Failed` | The change is called back: the copy is removed, and the record describes the volume as its data is. |

- The pods come back on the same node: the volume has not left it.
- The files of a thin volume in use are read from a snapshot of it, a new one for every pass
  while the pods run, and from the volume itself once they have stopped. The snapshots are
  subject to [a pool that fills](thin-lvm.md#a-pool-that-fills).
- A volume that gets another filesystem inside its thin pool has its copy next to it there, and
  needs the room for both until the trash is emptied.
- `lost+found` in the root of an ext4 is of the filesystem: it is not copied out of a thin
  volume.
- The size of a volume in a pool of directories limits what is written; in a thin pool it is
  the size of the device, and the filesystem takes its share of it. A volume that is nearly
  full may not fit into a thin volume of its size. Nobody guesses: the copy made while the pods
  run tells. When it runs out of room the migration fails in `Precopying`, the message says
  how much is written and how large the copy is, and no pod was stopped. Make the volume larger
  first, or free some of it. A last pass that runs out of room, of what was written since,
  calls the change back at once.
- An ext4 holds a number of files that is set when it is made: 65,536 per GiB for a volume of
  512 MiB to 4 TiB, and four times that per GiB for a smaller one. A volume of more files does
  not fit into a thin volume with ext4, whatever its bytes: the migration fails the same way,
  and the message says that the copy takes no more files. A StorageClass with `fsType: xfs`,
  for a volume of 300 MiB or more, has no such number: an XFS makes files while it has room.
- The data of before is kept in the trash of its pool for `transfer.keepSource`, as the copy a
  move leaves on the old node is.
- `cutoverTimeout` and what calls a move back hold for the change as well. A migration deleted
  before the copy is the volume is called back; one deleted after it stays done.
- While the change is under way the volume is neither grown nor deleted. From the cutover on it
  does not follow a pod to another node; a `Floating` volume that follows one while the copy is
  warm calls the change back.
- `parallelism` does not apply: a copy inside a node is made in one part, with no limit of
  bandwidth.
- A volume of a thin pool is copied as [blocks](thin-lvm.md#volumes-that-move): every pass is
  made of a snapshot, the warm copy is compared with its snapshot and mounted once for a trial.
  A block volume is copied the same way.
- A volume that goes from a pool without a quota to one with it gets the limit of its size
  there: the copy fails, and the migration waits in `Precopying`, when the data is larger.

### Make the claim and the PersistentVolume again

Do this when the objects of the cluster have to name the StorageClass the volume is of. The
claim and the PersistentVolume are removed and made again around the data. Nothing is copied;
the pods are stopped from the deletion of their workload to its return.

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

On the annotation the controller makes the PersistentVolume of the volume: with the name of the
volume, the StorageClass the volume is of, `reclaimPolicy: Retain`, reserved for a claim of the
namespace and name the volume was created for. It then removes the annotation.

The controller acts within seconds, not at once. Make the claim only when the PersistentVolume
is there: a claim that finds none gets a new, empty volume from the provisioner, and the
PersistentVolume made afterwards stays `Available`. While the annotation stays and no
PersistentVolume comes, the event `PersistentVolumeNotRecreated` of the `LocalPathVolume` says
what the controller waits for.

| The volume | What the controller does |
|---|---|
| is `Ready`, has a claim on record, has no PersistentVolume and is not being migrated | makes the PersistentVolume; event `PersistentVolumeRecreated` |
| has a PersistentVolume, one that is being deleted too | removes the annotation; event `PersistentVolumeExists` |
| is not `Ready`, is being deleted or migrated, or was brought back and waits for approval | leaves the annotation and makes the PersistentVolume when that is over; event `PersistentVolumeNotRecreated` says why |
| has no claim on record | leaves the annotation; the event says why. Make its PersistentVolume by hand |

The PersistentVolume is reserved for the claim name the volume was created for. For a workload
that is to use another name, make the PersistentVolume by hand.

Who may annotate a `LocalPathVolume` gives its data to a claim of the recorded name. That is
what [approving a restored volume](volume-lifecycle.md#approve-a-restored-volume) gives; an agent
can write neither annotation.

## Permissions

The chart adds the right to create and delete `LocalVolumeMigration` objects to the roles `admin`
and `edit` of the cluster, and the right to read them to `view`.

Who may create a migration may make a volume of the namespace a volume of any StorageClass of the
driver. A ResourceQuota that counts claims by StorageClass counts them by the StorageClass they
name, which a migration does not change.
