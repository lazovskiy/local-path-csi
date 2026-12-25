# Migration of volumes

A `LocalVolumeMigration` does one of two things:

- **Moves volumes to another node**, together with the pods that use them (`targetNode`).
- **Changes the StorageClass of volumes** and leaves them on their node (`targetStorageClass`).
  See [A volume of another StorageClass](#a-volume-of-another-storageclass).

In both cases the driver copies the data while the pods are running. It stops the pods only for
the last, short pass of the copy.

How the migration works inside is described in the [design](design/migration.md).

## Example

Move the volumes of the pods `app=db` to `node-b`:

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

Watch it:

```sh
kubectl -n prod get localvolumemigrations     # short name: lvmig
kubectl -n prod describe lvmig move-db        # the events list every step
```

A finished migration looks like this:

```yaml
kind: LocalVolumeMigration
status:
  phase: Succeeded
  downtimeSeconds: 14
  volumes:
    - {claim: data-db-0, volume: pvc-0a1b..., sourceNode: node-a}
```

## What can be migrated

- `Pinned` and `Floating` volumes whose pods are started again by a controller: a Deployment, a
  StatefulSet, or another controller.
- Claims that no pod uses.

## Spec

| Field | Meaning |
|---|---|
| `claims` | Names of the claims to migrate, in the namespace of the migration. |
| `podSelector` | Selects pods in the namespace of the migration. All claims of this driver that these pods use are migrated. Set `claims` or `podSelector`, not both. |
| `targetNode` | The node to move the volumes to. Set `targetNode` or `targetStorageClass`, not both. |
| `targetStorageClass` | The StorageClass of this driver that the volumes get. The volumes stay on their node. See [A volume of another StorageClass](#a-volume-of-another-storageclass). |
| `cutoverTimeout` | How long the pods may take to stop after they are evicted, for example `30s`, `30m`, `1h`. Default: `30m`. If the pods do not stop in time, the migration is cancelled. |
| `parallelism` | How many parts of one volume are copied at the same time, from `1` to `64`. Default: `transfer.parallelism` of the chart. See [Transfer settings](floating-volumes.md#transfer-settings). |

The spec cannot be changed. To change a migration, delete it and create a new one.

The rest of this document, up to
[A volume of another StorageClass](#a-volume-of-another-storageclass), describes a move to
another node.

All volumes of a pod move together:

- With `claims`: if a pod also uses another claim of this driver that is not in the list, the
  migration fails, and the message names the missing claim.
- With `podSelector`: all selected pods must run on one node.

## Steps

`status.phase` shows where the migration is:

| Phase | What happens |
|---|---|
| (empty) | The controller checks the request. If the request cannot be done, the phase becomes `Failed` and `status.message` says why. If the volumes are already on the target node, the phase becomes `Succeeded`. |
| `Precopying` | The target node copies every volume twice while the pods are running. The space for the volumes is reserved on the target node from this moment. After the copy the controller checks that the target node is schedulable and that the pods can be evicted now (a dry run of the eviction). If not, the migration waits, and `status.message` says why. |
| `CuttingOver` | The old node stops mounting the volumes. The controller evicts the pods through the Eviction API, so PodDisruptionBudgets are respected. When the pods have stopped, the target node copies what has changed since the last pass and compares the contents of every file. Then all volumes are handed over to the target node at once. |
| `Finishing` | The volumes are on the target node. If a pod of these volumes started on another node, the controller evicts it, at most 5 times. |
| `Succeeded` | Done. `status.downtimeSeconds` is the time between the start of `CuttingOver` and the hand over. During this time no node could mount the volumes. The pods need a few more seconds to start. |
| `RollingBack`, `Failed` | The move is cancelled. The copies on the target node are removed. The volumes stay on the old node. |

A migration can wait in `Precopying` because of a problem on a node. The copy of each volume is
a `LocalCSIAgentOperation`, and its status says what the problem is:

```sh
kubectl get localcsiagentoperations        # short name: agentop
```

```yaml
kind: LocalCSIAgentOperation
spec:
  type: Copy
  volume: pvc-0a1b...
  node: node-b
status:
  message: ...            # why the copy does not go on
```

Two such problems for a volume of a [thin pool of LVM](thin-lvm.md):

- The thin pool is [short of space](thin-lvm.md#a-pool-that-fills). The driver does not copy
  a volume of such a pool while a pod uses it.
- The kernel of the target node cannot mount the filesystem of the volume. The target node
  [tries to mount the copy](thin-lvm.md#volumes-that-move) before the pods are stopped.

In both cases the pods keep running on the old node.

## Where the pods go

A pod can only be scheduled to a node that has the label of its volume. See
[Node labels of volumes](architecture.md#node-labels-of-volumes). The migration moves this
label. It does not change the PersistentVolume. This works the same for `Pinned` and `Floating`
volumes:

1. During `Precopying` the label is on the old node. The pods run there.
2. At the start of `CuttingOver`, before the pods are evicted, the label is moved to the target
   node. A pod created after that is scheduled to the target node and waits there for its
   volumes.
3. If the move is cancelled, the label is moved back to the old node.

A pod with `spec.nodeName` set skips the scheduler. If it names the old node, it does not get
the volumes after the start of `CuttingOver`.

## What is refused

The migration fails immediately, before any data is copied, in these cases:

- A pod of the volumes has no controller, or belongs to a Job or a DaemonSet. Nobody would
  start such a pod on the target node.
- The pods run on more than one node.
- A claim does not exist, is not bound, or does not belong to this driver.
- A volume is not `Ready`, is being deleted, is being moved to another node, belongs to another
  migration, or was restored from its directory and waits for approval.
- The PersistentVolume was created by an old version of the driver, the one that had a pod
  webhook. Such a PersistentVolume does not require the node label of the volume. Convert it
  with [`hack/convert-pv.sh`](../hack/README.md).
- The agent on the target node or on the old node does not report, or runs an older version.
- The pool on the target node is not `Ready` or does not have enough space.
- The pool on the target node has another backend. A volume of a directory pool cannot move to
  a [thin pool of LVM](thin-lvm.md#volumes-that-move), and the reverse.

Example of a refused migration:

```yaml
kind: LocalVolumeMigration
status:
  phase: Failed
  message: pod db-0 has no controller that would start it again once it is evicted
```

## When the move is cancelled

The controller cancels a move in these cases:

- The pods did not stop within `cutoverTimeout`.
- The agent on the target node stopped reporting before the hand over.
- A claim or a volume of the migration was deleted before the hand over.
- You deleted the `LocalVolumeMigration` before the hand over.

After a cancelled move the volumes are on the old node again. If some pods were already
scheduled to the target node, the controller evicts them. Their controller starts them again,
and they go to the node that has the data.

If a claim is resized during the move, the volume grows after the hand over or after the
cancellation. Until then the claim keeps its `Resizing` condition.

After the first volume of a migration is handed over, the move cannot be cancelled. If you
delete the migration at this point, the controller still hands over its other volumes: the
volumes of one pod are never left on two nodes.

## A volume of another StorageClass

A migration with `targetStorageClass` gives its volumes another StorageClass of the driver. The
volumes stay on their node.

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

### When the data is copied

The driver compares the old and the new StorageClass:

| The new StorageClass has | What the driver does |
|---|---|
| the same pool and, in a [thin pool of LVM](thin-lvm.md), the same filesystem | Copies nothing and stops no pod. Only the settings of the volume change. |
| another pool, or another filesystem in a thin pool | Copies the data on the node of the volume. See [A volume that changes its pool](#a-volume-that-changes-its-pool). |

An `fsType` that is not set means ext4. So a StorageClass without `fsType` and a StorageClass
with `fsType: ext4` have the same filesystem.

How the data is copied:

| From | To | What is copied |
|---|---|---|
| A directory pool | A directory pool | The files. |
| A thin pool | A thin pool, the same filesystem | The blocks, as in a move to another node. |
| A thin pool | The same or another thin pool, another filesystem | The files, into a new filesystem. |
| A directory pool | A thin pool, or the reverse | The files. |

A block volume (`volumeMode: Block`) can only be copied from one thin pool to another.

### What changes in the volume

After the migration the volume has the settings of the new StorageClass, as if it had been
created with it:

| Parameter of the StorageClass | Effect on the volume |
|---|---|
| `mobility` | The volume follows its pods to other nodes (`Floating`) or stays on its node (`Pinned`). |
| `dirMode` | The root directory of the volume gets this mode. Files and directories inside are not touched. |
| `inodesPerGiB` | The volume gets this limit on the number of files. |
| `deleteGracePeriod` | A deleted volume is kept in the trash for this time. |
| `mountOptions`, in a thin pool | Used from the next mount of the volume. |

These things do not change: the size, the access mode and the claim of the volume.
`reclaimPolicy` and `allowVolumeExpansion` do not change either, because Kubernetes reads them
from the PersistentVolume and from the StorageClass that the claim names.

The result is in the `LocalPathVolume`:

```yaml
kind: LocalPathVolume
metadata:
  name: pvc-0a1b...
spec:
  storageClass: local-path-floating     # the new StorageClass
  pool: default
  mobility: Floating
  dirMode: "0770"
```

The migration is `Succeeded` when the agent on the node reports the volume as `Ready` with the
new settings. If the volume already has the target StorageClass, the migration succeeds without
doing anything. To undo a change, create a migration back to the old StorageClass.

Volumes of one pod do not have to change together here, because the pods stay on their node.
A pod can have one volume changed and another not.

### Labels on the claim and the PersistentVolume

Kubernetes does not allow changing the StorageClass of a PersistentVolumeClaim or a
PersistentVolume. After the migration both objects still name the old StorageClass. The
controller puts two labels on both objects that show the real StorageClass and pool:

```yaml
kind: PersistentVolumeClaim
metadata:
  name: data-db-0
  labels:
    local-path-csi.domik.fi/storage-class: local-path-floating   # the real StorageClass
    local-path-csi.domik.fi/pool: default                         # the real pool
spec:
  storageClassName: local-path           # the old StorageClass, cannot be changed
```

```
$ kubectl get pvc -n prod -L local-path-csi.domik.fi/storage-class,local-path-csi.domik.fi/pool
NAME        STATUS   CAPACITY   STORAGECLASS   STORAGE-CLASS         POOL
data-db-0   Bound    100Gi      local-path     local-path-floating   default
```

Rules for the labels:

- The labels exist only while the object names a StorageClass that differs from the real one.
  If they are the same, the object has no labels.
- The controller watches the volumes, the PersistentVolumes and the labelled claims. It fixes
  the labels within seconds: it restores a removed label, and it removes a label that somebody
  put by hand on an object that does not need it.
- While a volume is being moved to another node, the controller does not touch its labels.
- The prefix of the label keys is `apiGroup` of the chart.
- The controller writes an event `StorageClassLabelled` on the claim that explains the labels.

The labels are only information for people. The driver itself reads the StorageClass from the
`LocalPathVolume`:

```sh
kubectl get localpathvolume <pv> -o jsonpath='{.spec.storageClass}'
```

The same information is stored on the disk next to the data (the "passport" of the volume), and
the migration updates it. So a volume that is
[restored from its data](volume-lifecycle.md#volumes-that-come-back) gets the StorageClass it
had after the migration, not the one it was created with.

### What is refused for a change of StorageClass

A migration with `targetStorageClass` fails immediately in these cases:

- `targetNode` is set too.
- The StorageClass does not exist or belongs to another provisioner.
- A new volume with these properties could not be created with this StorageClass. Examples: a
  block volume in a directory pool; `inodesPerGiB` or an unknown filesystem in a thin pool; an
  unknown parameter.
- The pool of the StorageClass is not `Ready` on the node of the volume.
- The volume has more files than `inodesPerGiB` of the StorageClass allows for its size.
- The name of the StorageClass or of its pool cannot be a label value. A label value has at
  most 63 characters: letters, digits, `-`, `_` and `.`, and it starts and ends with a letter
  or a digit.
- A volume is not `Ready`, is being deleted, is being moved to another node, belongs to another
  migration, or was restored from its directory and waits for approval.
- The agent on the node of a volume does not report, or runs an older version.

And in these cases, which only apply when the data has to be copied:

- The old and the new pool are the same directory or the same thin pool of the node under two
  names.
- The data is copied as files, and the volume holds more data than its size. This is possible
  in a directory pool without quotas.
- The new pool does not have enough space for the copy.
- A pod of the volume has no controller that would start it again.

### A volume that changes its pool

The driver copies the data to the pool of the new StorageClass on the same node. The pods are
stopped for the last pass of the copy, as in a move to another node.

| Phase | What happens |
|---|---|
| `Precopying` | The agent copies the volume to the new pool while the pods are running. The space for the copy is reserved from this moment. After the copy the controller checks that the pods can be evicted now. |
| `CuttingOver` | The controller writes the new StorageClass and pool to `spec` of the `LocalPathVolume` and saves the old values in `status.from`. The node stops mounting the volume. The controller evicts the pods. When they have stopped, the agent copies what has changed and compares the contents of every file. Then the copy becomes the volume. |
| `Finishing` | The agent reports the volume in its new pool. If the migration also has volumes that need no copy, they are changed now. |
| `Succeeded` | Done. `status.downtimeSeconds` is the time between the start of `CuttingOver` and the hand over. |
| `RollingBack`, `Failed` | The change is cancelled. The copy is removed, and `spec` of the `LocalPathVolume` gets the old values back. |

During `CuttingOver` the `LocalPathVolume` looks like this:

```yaml
kind: LocalPathVolume
spec:
  storageClass: local-thin          # what the volume will be
  pool: thin
status:
  from:                             # what the data on the disk still is
    storageClass: local-path
    pool: default
```

Things to know:

- **The pods return to the same node.** The volume does not leave it.
- **The old data is kept.** After the migration the old data stays in the trash of its pool for
  `transfer.keepSource`, the same as after a move to another node.
- **Cancelling works as for a move.** `cutoverTimeout` and the cases in
  [When the move is cancelled](#when-the-move-is-cancelled) apply here too. If you delete the
  migration before the copy has become the volume, the change is cancelled. If you delete it
  later, the change stays.
- **The volume cannot be resized or deleted during the change.**
- **A `Floating` volume does not follow its pod during `CuttingOver`.** If a `Floating` volume
  follows a pod to another node during `Precopying`, the change is cancelled.
- **`parallelism` is not used.** A copy inside a node is made in one part, and its bandwidth is
  not limited.

How a thin pool is read and written:

- A thin volume that is in use is not read directly. For every pass the agent takes a new
  snapshot of the volume and reads it. After the pods have stopped, the agent reads the volume
  itself. Snapshots take space in the thin pool: see
  [A pool that fills](thin-lvm.md#a-pool-that-fills).
- When a thin volume is copied as [blocks](thin-lvm.md#volumes-that-move), the agent compares
  the copy made during `Precopying` with its snapshot and mounts it once to check that it can
  be mounted. A block volume is copied the same way.
- When a volume gets another filesystem inside the same thin pool, the copy is created next to
  it in that pool. The pool needs space for both until the trash is emptied.
- The directory `lost+found` in the root of an ext4 filesystem belongs to the filesystem. It is
  not copied out of a thin volume.

### A copy that does not fit

A volume can be too large for its copy even when both have the same size:

- **Bytes.** In a directory pool the size of a volume limits the data. In a thin pool the size
  is the size of the block device, and the filesystem uses a part of it for itself. A directory
  volume that is almost full may not fit into a thin volume of the same size.
- **Number of files.** An ext4 filesystem has a fixed number of files, set when it is created:
  65,536 per GiB for a volume from 512 MiB to 4 TiB, and four times more per GiB for a smaller
  volume. A volume with more files does not fit, even if it has few bytes. XFS on a volume of
  300 MiB or more has no such limit: it creates files while it has space.
- **Quota.** A volume that goes from a pool without quotas to a pool with quotas gets a limit
  equal to its size there. If it holds more data than its size, the copy fails and the
  migration waits in `Precopying`.

The driver does not try to predict the first two cases. It finds out during the copy in
`Precopying`, while the pods are still running. The migration then fails, and no pod is
stopped:

```yaml
kind: LocalVolumeMigration
status:
  phase: Failed
  message: >-
    the volume of claim data-db-0 does not fit into its copy in pool thin of StorageClass
    local-thin: 1250000 files are in it, and the copy of 10737418240 bytes takes no more files
```

The copy operation has `status.reason: NoRoom` (out of bytes) or `NoFiles` (out of files).

What to do: make the volume larger, or delete some data, or (for the number of files) use a
StorageClass with `fsType: xfs`. Then create the migration again.

If the copy runs out of space only in the last pass, because of data written after
`Precopying`, the change is cancelled immediately and the pods return to the old volume.

### Make the claim and the PersistentVolume again

Use this procedure when the claim and the PersistentVolume must name the real StorageClass
(see [the labels](#labels-on-the-claim-and-the-persistentvolume) for why they do not). You
delete both objects and create them again around the same data. No data is copied. The pods are
down from the moment you delete their workload until you create it again.

```sh
# First change the StatefulSet manifest: its volumeClaimTemplates must name the new StorageClass.

# 1. Keep the data when the claim is deleted.
kubectl patch pv <pv> -p '{"spec":{"persistentVolumeReclaimPolicy":"Retain"}}'

# 2. Stop the workload and delete the objects. The data and the LocalPathVolume stay.
kubectl -n prod delete statefulset db
kubectl -n prod delete pvc data-db-0
kubectl delete pv <pv>

# 3. Ask the driver to create the PersistentVolume again, and wait for it.
kubectl annotate localpathvolume <pv> local-path-csi.domik.fi/recreate-pv=true
kubectl wait --for=create pv/<pv> --timeout=120s

# 4. Create the StatefulSet. Its new claim binds to the old data.
kubectl apply -f db-statefulset.yaml

# 5. Optional: return to the reclaim policy of the StorageClass.
kubectl patch pv <pv> -p '{"spec":{"persistentVolumeReclaimPolicy":"Delete"}}'
```

**Do not skip the wait in step 3.** The controller reacts within seconds, not instantly. If the
claim is created before the PersistentVolume exists, the provisioner creates a new, empty
volume for it, and the PersistentVolume that the controller creates later stays `Available`.

When the controller sees the annotation `recreate-pv`, it creates a PersistentVolume and then
removes the annotation. The PersistentVolume looks like this:

```yaml
kind: PersistentVolume
metadata:
  name: pvc-0a1b...                     # the name of the LocalPathVolume
spec:
  storageClassName: local-path-floating # the real StorageClass of the volume
  persistentVolumeReclaimPolicy: Retain
  claimRef:                             # reserved for the claim the volume was created for
    namespace: prod
    name: data-db-0
```

The controller reports the result in events of the `LocalPathVolume`:

| State of the volume | What the controller does | Event |
|---|---|---|
| `Ready`, has a claim on record, has no PersistentVolume, is not being migrated | Creates the PersistentVolume. | `PersistentVolumeRecreated` |
| Has a PersistentVolume (also one that is being deleted) | Removes the annotation. | `PersistentVolumeExists` |
| Not `Ready`, being deleted, being migrated, or restored and waiting for approval | Keeps the annotation and creates the PersistentVolume when this state ends. | `PersistentVolumeNotRecreated`, with the reason |
| Has no claim on record | Keeps the annotation. Create the PersistentVolume by hand. | `PersistentVolumeNotRecreated`, with the reason |

The PersistentVolume is reserved for the claim name that the volume was created for. If the
workload will use another claim name, create the PersistentVolume by hand.

Security: a user who can annotate a `LocalPathVolume` can give its data to a claim with the
recorded name. This is the same right that is needed to
[approve a restored volume](volume-lifecycle.md#approve-a-restored-volume). An agent cannot
write either annotation.

## Permissions

The chart adds these rights to the built-in cluster roles:

- `admin` and `edit`: create and delete `LocalVolumeMigration` objects.
- `view`: read them.

A user who can create a migration can give a volume of the namespace any StorageClass of the
driver. A ResourceQuota that counts claims per StorageClass still counts by the StorageClass
that the claim names, and a migration does not change that name.
