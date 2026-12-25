# Volume lifecycle

This page explains:

- what happens when a volume is deleted;
- how to restore a volume from the trash;
- what the driver does with a volume directory that has lost its Kubernetes objects.

Two terms are used on this page:

- **Trash**: the directory `<pool>/trash/` on the node. The agent moves a deleted volume there
  when the volume has a grace period.
- **Passport**: the file `<pool>/volumes/<pv>/volume.json`. It is the description of a volume,
  stored on the disk next to its data: the name of the volume and the `spec` of its
  `LocalPathVolume`. The agent uses it to restore a volume whose objects are lost.

## Deleting a volume

With `reclaimPolicy: Delete`, deleting the claim removes the data. When it is removed depends
on `deleteGracePeriod` of the StorageClass:

| `deleteGracePeriod` | What the agent does |
|---|---|
| Not set, or `"0"` | Removes the data immediately. |
| Set, for example `30m`, `24h` or `7d` | Moves the volume to the trash of its pool. Removes the data when this time has passed. |

In `storageClasses` of the chart values:

```yaml
storageClasses:
  - name: local-path-pinned
    pool: default
    reclaimPolicy: Delete
    deleteGracePeriod: 24h
```

When the agent moves a volume to the trash, it writes the `MovedToTrash` event:

```
the data is kept in the trash of pool default on node node-a until <time>
```

Before an agent removes a volume or moves it to the trash, it reads the volume from the API
server again. The agent does not act on the state that it remembers. So if a volume was
released while the node was out of the cluster, the agent does not remove it because of an old
state.

### When the trash is emptied early

The trash does not count as used capacity of the pool. The agent removes trash entries before
they expire in these cases:

- **A pool with quota.** The agent adds up how much the volumes of the pool may still write
  (size minus used bytes). If the filesystem has less free space than that, the agent removes
  trash entries. It starts with the entries that expire first.
- **A pool without quota.** The agent cannot know how much the volumes have written. It keeps
  every trash entry until the entry expires.
- **A thin pool of LVM.** The agent also removes trash entries when the thin pool itself is
  short of space. See [A pool that fills](thin-lvm.md#a-pool-that-fills).

### Recover a volume from the trash

On the node, move the directory back. `<expiry>` is the time when the entry expires, in Unix
seconds:

```sh
mv <pool>/trash/<pv>.<expiry> <pool>/volumes/<pv>
```

This works for a deleted volume: its `LocalPathVolume` does not exist any more. The agent finds
the directory and restores the volume as described in
[Volumes that come back](#volumes-that-come-back).

In a thin pool of LVM the trash holds logical volumes, not directories. To restore a volume
there, rename its logical volume. See [Pools on thin LVM](thin-lvm.md#the-trash).

The trash also holds another kind of entry: the copy that a volume left on its old node when
it moved to another node. Such a volume still has its `LocalPathVolume`. If you move such a
copy back to `volumes/`, the agent does not restore it as a volume. The agent compares the copy
with the volume that the cluster uses:

| The copy is | What the agent does |
|---|---|
| Older than the volume that the cluster uses | Moves the copy to the trash again. |
| Not older | Leaves the copy in place and writes the `VolumeCopyKept` event. |

The `VolumeCopyKept` event looks like this:

```
pool default on node node-a has a copy of the volume that is not older than the one in
node node-b: it is left alone
```

### Volumes of a deleted node

Normally a deletion waits for the agent of the node, because only the agent can remove data.

If the node has left the cluster (its Node object is deleted), there is no agent to wait for:

1. You delete a claim whose volume is on that node.
2. The controller completes the deletion without the agent.
3. The data stays on the disk of that node.
4. If the node joins the cluster again, its agent finds the directory and restores the volume.
   See [Volumes that come back](#volumes-that-come-back).

## Volumes that come back

An orphan is a directory in `volumes/` that has a passport but no `LocalPathVolume`. This can
happen in these cases:

- The node was out of the cluster when its volume was deleted, and then joined again.
- Somebody moved the directory back from the trash.
- Somebody removed the `LocalPathVolume` by force.
- The `LocalPathVolume` was lost in an etcd restore.

The agent creates the `LocalPathVolume` again from the passport and sets its phase to
`Orphaned`:

```yaml
kind: LocalPathVolume
metadata:
  name: pvc-0a1b...
  labels:
    local-path-csi.domik.fi/restore-pv: "true"    # the volume waits for approval
spec:
  node: node-a                      # the node where the agent found the directory
  pool: default
  claim: {namespace: prod, name: data-db-0}       # from the passport
status:
  phase: Orphaned
  message: >-
    the volume was brought back from its directory, and its directory says it was the volume
    of claim prod/data-db-0: it is given to no pod, and has no PersistentVolume made for it,
    until an administrator approves it by annotating the volume
    local-path-csi.domik.fi/restore-approved=true
```

What the driver does with an orphaned volume:

| Action | Orphaned volume |
|---|---|
| Counts its size against its pool | Yes |
| Measures its usage | Yes |
| Lets you delete it | Yes |
| Gives it to a pod | No |

The driver never creates a volume without existing data. If there is no directory, no node
restores the volume:

- A claim whose PersistentVolume is deleted stays `Lost`.
- A pod whose `LocalPathVolume` is deleted waits with the `FailedAttachVolume` event.
- If the directory of a volume has disappeared, the agent sets the volume to `Lost`. The agent
  does not create a new empty directory for it.

```yaml
kind: LocalPathVolume
status:
  phase: Lost
  message: the directory of the volume is gone from node node-a
```

### Why an orphan needs approval

Only the node says that a directory is a certain volume, and which claim the volume belonged
to. Nothing else in the cluster can check this.

An attacker who controls a node could use this: they could put their own directory under the
name of a volume whose object was lost. The pods of that claim would then run on the data of
the attacker.

So an orphan always waits for an administrator. It waits even if its claim or its
PersistentVolume still exists.

### Approve a restored volume

`<group>` below is the `apiGroup` of the chart (`local-path-csi.domik.fi` by default).
`status.message` of the volume names the annotation that you must set.

1. List the volumes that wait for approval, with the nodes where their directories were found:

   ```sh
   kubectl get localpathvolume -l <group>/restore-pv \
     -o custom-columns=NAME:.metadata.name,NODE:.spec.node
   ```

   Use `spec.node`. The `Node` column of the default output shows `status.node`, and
   `status.node` is empty until the volume is approved.

2. Check that `spec.node` is the node where the volume was before.

3. Approve the volume:

   ```sh
   kubectl annotate localpathvolume <pv> <group>/restore-approved=true
   ```

   Only the value `true` is an approval.

After the approval the volume is `Ready` again. The controller sets `status.node` to the value
of `spec.node`: this records which node holds the data. An agent cannot set `status.node`.

```yaml
kind: LocalPathVolume
metadata:
  name: pvc-0a1b...
  annotations:
    local-path-csi.domik.fi/restore-approved: "true"
spec:
  node: node-a
status:
  phase: Ready
  node: node-a                      # set by the controller
```

What happens next depends on the PersistentVolume:

- **The PersistentVolume still exists.** The pods of its claim start with the data that they
  had.
- **The PersistentVolume is deleted.** The controller creates it again and writes the
  `PersistentVolumeRestored` event.

#### The PersistentVolume that the controller creates

The controller takes the values from the `LocalPathVolume`, which has them from the passport:

```yaml
kind: PersistentVolume
metadata:
  name: pvc-0a1b...                       # the name of the LocalPathVolume
spec:
  persistentVolumeReclaimPolicy: Retain   # always Retain
  storageClassName: local-path-pinned     # spec.storageClass of the LocalPathVolume
  capacity: {storage: "107374182400"}     # spec.sizeBytes
  accessModes: [ReadWriteOnce]            # spec.accessMode
  claimRef:                               # spec.claim
    namespace: prod
    name: data-db-0
```

- The PersistentVolume is reserved for the claim name and namespace in `spec.claim` of the
  volume.
- A claim with that name and namespace binds to the old data if it matches the StorageClass,
  the size and the access mode of the PersistentVolume.
- This can be a claim that existed all the time, or a claim that you create now: by hand or
  from the template of a StatefulSet.
- If the volume has no `spec.claim`, the PersistentVolume is not reserved for any claim.

#### A volume whose StorageClass was changed by a migration

A migration can give a volume
[another StorageClass](migration.md#a-volume-of-another-storageclass). The migration also
writes the change to the passport next to the data. So such a volume is restored with the new
StorageClass, in the pool and with the filesystem that it has now.

| PersistentVolume | StorageClass that it names |
|---|---|
| Created again by the controller | The new StorageClass. The claim that binds to it must name the new StorageClass too. |
| Still exists | The StorageClass that the volume was created with. This is the same as before the volume was lost. |

#### Approval needs the admission policies

The admission policies of the chart (`admissionPolicy.enabled`) enforce two rules:

- An agent cannot write the approval annotation.
- An agent cannot restore a volume without the label that makes the volume wait
  (`<group>/restore-pv`).

```yaml
admissionPolicy:
  enabled: true
```

Without the admission policies the approval gives no protection.

### Remove an orphan for good

1. Delete its PersistentVolume, if it has one.
2. Delete its `LocalPathVolume`.

Deleting a `LocalPathVolume` removes the data. If the volume has a grace period, the agent
moves the data to the trash instead.

```sh
kubectl delete pv <pv>
kubectl delete localpathvolume <pv>
```
