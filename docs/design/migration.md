# Design: volume migration and agent operations

This document is the contract for moving a volume and its workload to another node with little
downtime. It covers the resources, who writes what, the steps of a migration, how a migration is
cancelled, and what changes in the behaviour of the driver. The way volumes are kept on the disk
is behind a [backend](#backends); the thin-LVM backend has a design of its own.

## Goals

- Move any volume, `Pinned` or `Floating`, together with the pods that use it.
- Keep the pods stopped only for the last pass of the copy, not for the whole copy.
- Survive a restart of the controller or of either agent at any moment, without losing data and
  without leaving a volume that no pod can mount.
- Keep the old moves of `Floating` volumes working as before, on the same machinery.

Out of scope: picking the target node automatically, moving a volume to another pool, CSI
snapshots and clones, an expiry of finished migrations.

## Resources

| Resource | Scope | Written by | Read by |
|---|---|---|---|
| `LocalVolumeMigration` | namespaced | the user (`spec`), the controller (`status`) | the controller |
| `LocalCSIAgentOperation` | cluster | the controller (whole object), the executing agent (`status`) | the controller, the agents, the webhook |
| `LocalPathVolume` | cluster | as before | as before |

### LocalVolumeMigration

The request of a user. Short name `lvmig`.

```yaml
apiVersion: local-path-csi.domik.fi/v1alpha1
kind: LocalVolumeMigration
metadata:
  name: move-db
  namespace: prod
spec:
  claims: [data-db-0, wal-db-0]   # or podSelector, exactly one of the two
  targetNode: node-b
  cutoverTimeout: 30m             # how long the pods may take to let the volumes go
status:
  phase: Precopying | CuttingOver | Finishing | Succeeded | RollingBack | Failed   # none: not admitted yet
  volumes:                        # fixed at admission
    - {claim, volume, volumeUID, sourceNode}
  message, startedAt, cutoverStartedAt, completedAt, downtimeSeconds
  evictions                       # rounds of evicting pods that came up off the target after Commit
```

The phase is the decision: each is written before what it stands for is done. The operations of a
migration are named after the volume and the start of the uid of the migration
(`<volume>-copy-<uid>`, `<volume>-cancel-<uid>`); its `Sync` bears the name the agent reports to.

- The spec cannot be changed (a CEL rule). To cancel, delete the object.
- Creating the object is a commitment: the pods are evicted as soon as the data is copied. There
  is no mode that waits for a human, and no mode that skips the eviction.
- The object has no finalizer and owns nothing. It is deleted at once, also while the controller
  is down. What a migration has done on the nodes is recorded in its operations, not here.
- A finished object stays until somebody deletes it.

Selection:

- `podSelector` is resolved at admission into the pods of the namespace and all their claims of
  this driver. Several pods are allowed only when all run on one node.
- With `claims`, admission refuses a list that leaves out a claim of this driver that one of the
  pods also uses, and names that claim. The volumes of one pod are switched together.
- A claim without pods is moved as well.

Admission refuses:

- a pod without a controller, a Job, a pod of a DaemonSet;
- a `Floating` volume when the webhook is off or its namespace is excluded from it: the webhook
  is what keeps a new pod away from the old node;
- a volume that is not `Ready`, or is waiting for approval after it was brought back;
- a target node whose agent has not declared the `operations` capability, or whose pool of the
  volume is not `Ready` or is of another backend;
- a target pool without room for the volumes.

A volume that is already on the target node makes the migration `Succeeded` at once.

### LocalCSIAgentOperation

One step of work for one agent. Short name `agentop`. The controller creates it; the agent of
`spec.node` does it once and reports in `status`.

```yaml
apiVersion: local-path-csi.domik.fi/v1alpha1
kind: LocalCSIAgentOperation
metadata:
  name: pvc-1-sync-7               # <volume>-<type>-<generation of the volume>
  labels:
    local-path-csi.domik.fi/volume: pvc-1
    local-path-csi.domik.fi/client: <uid of clientRef>
  ownerReferences: [<the LocalPathVolume>]
spec:                             # immutable as a whole
  type: Copy | Sync | Cancel
  node: node-b                    # the agent that does it
  clientRef: {apiVersion, kind, namespace, name, uid}
  volume: pvc-1                   # one volume for every type, a Cancel too
  volumeGeneration: 7             # the generation of the volume the work is for
  copy:   {sourceNode, pool, retainForSeconds: 2700}
  sync:   {sourceNode, pool, verify: QuickCheck | Checksum}
status:
  state: Queued | Copying | Copied | Failed | Completed
  message, startedAt, completedAt, receivedBytes
  passes, lastPassSeconds, lastPassBytes, verifiedAt, token   # with warm copies
```

- An operation is done once. A volume whose spec changes - it is resized, called back, sent
  elsewhere - gets a new generation, and the work for it is a new operation: a report counts
  only while `volumeGeneration` is the generation of the volume. Finished operations are the
  history of the volume.
- `state` uses the words of a copy: `Queued` while the node receives other volumes, `Copying`,
  `Copied` when the copy is complete (and, for a `Sync`, sealed), `Failed` when the last attempt
  failed. After `Failed` the agent tries again inside the same operation, and `message` says why
  it failed. A `Cancel` is `Completed` when it is done. The metric `local_path_csi_volume_moving`
  and its alert go by these words.
- `clientRef` names the object the operation is done for: the `LocalVolumeMigration`, or the
  `LocalPathVolume` itself for the move of a `Floating` volume that follows its pod.
- The owner reference to the `LocalPathVolume` removes the history together with the volume.
  The owner cannot be the migration: a cluster-scoped object with a namespaced owner is never
  collected.
- An admission policy lets an agent write only the `status` of operations whose `spec.node` is
  its node. The agents create no operations and change no `spec`.

Types:

| Type | What the agent of `spec.node` does |
|---|---|
| `Copy` | Two passes of the volume from `sourceNode` while the pods still run, into the incoming copy, which is not sealed. Files that vanish during a pass are no failure. The source gives the volume out for a `Copy` while it is mounted. A node makes one `Copy` at a time, in slots of its own: a move a pod waits for is not held up by it. The copy is kept for `retainForSeconds` after it completes; then the agent removes it, unless the volume is on its way to the node. |
| `Sync` | Passes until one finds nothing to bring over, when nothing on the source has the volume mounted, then seals the copy. Starts from whatever incoming copy the node has: the one a `Copy` left, or one from the trash. Without one it copies the whole volume. With `verify: Checksum` its first pass compares the contents of every file; the passes after it go by size and time, as a volume nobody writes to needs. |
| `Cancel` | Stops the operations of its chain on the node and removes the incoming copy of its volume, unless the data of the volume is on the node or another operation copies it there now. Then `Completed`. Safe to repeat. |

Deleting an operation cancels nothing: cancelling is a `Cancel`. A move of a `Floating` volume
that nobody waits for any more is called back by setting `spec.node` back; the operation then
copies nothing the volume is on its way for, and the agent removes the unfinished copy as it
always has.

### Chains

A chain is the operations with one `clientRef.uid` and one volume on one node. Their types give
the order; there is no step number. When a chain has a `Cancel`, the `Cancel` decides: none of
its operations runs any more. Otherwise a current `Sync` goes before a `Copy`.

A chain is open until:

- its `Sync` is `Copied`: from then on the volume takes room on the node as sent there
  (`spec.node`) and, once handed over, as its own; or
- its `Cancel` is `Completed`.

What is left after the handover - the PersistentVolume of a `Pinned` volume - the migration
keeps track of in its own status.

While a chain is open, the size of its volume is taken of the pool of the executing node (see
[Room](#room)). Between `Copy` and `Sync` no operation runs, and the room is still taken: that is
why it goes by the chain and not by the running operations. One function computes whether a chain
is open (`LocalCSIAgentOperation::chain_open`).

A volume is being migrated while it is sent to a node (`spec.node`) and a chain of a client other
than the volume itself goes to that node and has not ended. The chain ends when its `Cancel` is
done, or when its `Sync` has copied an earlier generation of the volume: the volume was sent
somewhere since. Before the fence the volume is not sent anywhere, and nothing below applies yet.
One function computes it (`LocalPathVolume::migration`). A volume being migrated is the
migration's:

- `DeleteVolume` refuses it: its data is on two nodes, and which one is the volume the migration
  decides;
- the controller does not call the move back when no pod waits for the volume on the target,
  when a pod comes back to the source (`ControllerPublishVolume` there refuses), or when the
  attachment on the target goes;
- the controller asks for no `Sync` of its own, and never hands the volume over on the `Sync` of
  a migration: the migration hands its volumes over, all of a group at once;
- the agents copy the volume whatever its mobility, and the agent of the target keeps the warm
  copy after the fence has made another generation of the volume;
- the source gives the last pass out once nothing has the volume mounted, without waiting for the
  detach: a pod that came back there keeps the attachment and gets no volume.

The controller removes closed chains older than 7 days. Open chains are kept while their volume
exists; the operations of a deleted volume go with it.

### LocalPathVolume

- `status.transfer` is removed: the copy is reported in operations.
- `spec.node` stays "where the volume has to be". It fences the volume and takes room.

### LocalPathNode

`status.capabilities` lists what the agent of the node can do: `operations`, `fence`. The
controller starts no operation on a node that has not declared `operations`, and no migration
until both nodes have. Agents and the controller are upgraded together: a move waits until the
agents on both of its nodes run the new version.

Enums that one side writes and the other reads get an `Unknown` variant, so that an older reader
does not fail on a newer value.

## Steps of a migration

The controller drives a migration from the leader loop. Every step is a conditional write; when a
step decides something, the decision is written before it is carried out.

| Step | What happens |
|---|---|
| Admit | Resolves the claims or the selector and fixes the list of volumes. Checks what is listed under [admission](#localvolumemigration). Under the placement lock, checks the room on the target and creates a `Copy` per volume. |
| Precopy | Waits until every `Copy` is `Completed`. |
| Precheck | The target is schedulable, its agent reports, and a dry-run eviction of the pods passes. |
| Fence | Sets `spec.node` of every volume to the target: the source mounts the volumes no more. |
| Evict | Evicts, through the Eviction API, the pods of the volumes on the source that were created before `cutoverStartedAt`, are bound to the node and are not terminating. Pods created later cannot mount the volumes and are left alone. |
| Final | When the evicted pods are gone, creates a `Sync` per volume, `verify: Checksum`. The source answers "busy" while the volume is bind-mounted; then the last pass runs. |
| Commit | Hands every volume over (`status.node`). This is the point of no return. |
| Finish | For a `Pinned` volume, points its PersistentVolume to the target. Evicts pods of the volumes that are not on the target, at most 5 times; after that the migration succeeds with a message that names them. |
| Complete | All volumes are on the target and `Ready`: `Succeeded`. The operations stay as history. |

Rollback, before Commit: create a `Cancel`, set `spec.node` back to the source, evict the pods the
webhook pinned to the target for this migration. The PersistentVolume has not been touched yet.

A migration rolls back by itself when the pods have not let the volumes go within
`cutoverTimeout`, when the agent of the target stops reporting before Commit, and when a claim or
a PersistentVolume of the migration is deleted.

### When the migration is deleted

The controller looks for open chains whose `clientRef` no longer exists:

- before Commit, it rolls the chain back as above;
- when at least one volume of the group is on the target already, it completes the group
  instead: a group is never split between two nodes;
- after Commit, it finishes what is left (the PersistentVolume) and closes the chain.

While the controller is down nobody rolls back. The volumes stay fenced and the pods on the source
do not start until the controller returns. An agent that finished a `Copy` removes its copy after
`retainForSeconds`; the room stays taken until the chain is closed by a `Cancel`.

## Moves of Floating volumes

A `Floating` volume that follows its pod moves as before, on operations:

- `ControllerPublishVolume` sets `spec.node` and creates a `Sync` with `clientRef` pointing at the
  `LocalPathVolume`, then waits for it.
- The leader loop creates the `Sync` of a volume on its way when nobody has, hands over a volume
  whose `Sync` is `Copied`, and calls back a move nobody waits for by setting `spec.node` back.

A migration differs in that the pods are stopped by the controller after the warm copy, and not
before any copy.

## Fencing

`NodePublishVolume` reads the volume from the API server, not from a cache, and refuses when:

- `spec.node` is not this node, or the data of the volume is not on this node;
- the API server cannot be reached.

The pool is taken from that record, not from the volume context of the PersistentVolume.

`NodePublishVolume` and the last give-out of a copy on the source take the same lock of the
volume, and both read the volume fresh. Either the publish comes first and the give-out sees the
mount, or the give-out comes first and the publish sees that the volume is sent elsewhere.

Consequences:

- a pod that comes back to the source does not start, with or without the webhook;
- the last pass starts when the volume has no bind mounts; `status.attachedNode` is not a
  condition of the give-out any more, so the pass does not wait for the detach;
- a node never mounts a directory just because it finds one.

## Correctness of the copy

The directory backend copies with rsync. The first pass of the `Sync` of a migration compares
checksums of all files (`--checksum`). Without that, rsync compares size and modification time,
and a file written through `mmap` can change again without a new modification time until
writeback catches up: the warm copy would keep the old contents and the last pass would skip the
file. The passes after the first go by size and time: the volume is at rest by then, and the
first one has brought every file in line. The price is that the downtime of a migration on
directories includes reading the whole volume on both nodes once. The network is not loaded by
it.

The block stream of the thin-LVM backend verifies each pass by reading it back and compares the
hashes of all used blocks once during the warm phase.

## Pinned volumes: the PersistentVolume

The node affinity of the PersistentVolume of a `Pinned` volume names its node. It is pointed to
the target after the handover, at Finish, when no pod has the volume mounted:

1. The manifest of the PersistentVolume is saved with the `Sync` when it is created, as JSON in
   the annotation `<group>/persistent-volume`, with its uid. An annotation and not a field of the
   spec: the agents have no use for it, and the schema of operations stays as it is.
2. A JSON patch of `spec.nodeAffinity` (mutable node affinity, KEP-5381). When the API server
   accepts it, that is all.
3. When it refuses with `Invalid`, the object is replaced: one patch sets `Retain` and an
   annotation with the uid of the migration; delete with a uid precondition; remove the
   finalizers; create an object of the same name with the `claimRef` and its uid, the original
   `reclaimPolicy`, the annotation `pv.kubernetes.io/provisioned-by`, and the capacity of the
   volume. The finalizer of the attacher is left out: the attacher puts it on when it attaches.
   The claim shows `Lost` for seconds and then `Bound` again.
4. When the PersistentVolume is gone and the manifest is saved, it is created from the manifest.
   Without a manifest it is built from the volume, as for a volume brought back from the disk.
   It is not created when the claim is gone or bound to another volume.

Each step reads the PersistentVolume from the watch of the controller and is seen done on the
next pass; any of them can be taken twice without harm, so a restart of the controller between
two of them only repeats one. The steps are taken in `Finishing`, before pods that came up on
another node are evicted. For a migration deleted after the handover, the controller takes them
for every `Pinned` volume that a `Sync` of that migration handed over.

While the chain is open, the webhook requires the target node for the pods of the volume and
marks them with the migration. A pod of a `Pinned` volume stays `Pending` until the
PersistentVolume names the target, and does not take an attachment on the source.

## Room

The controller accounts pools by the sizes of the volumes, not by what is used on the disk. A pool
on a node takes the size of a volume when:

- the data of the volume is there;
- the volume is sent there (`spec.node`);
- a `Copy` of an open chain of the volume copies it there.

The last rule reserves the room of a migration from its `Copy` on, before the volume is fenced.
The reservation is the size of the volume, not what the copy holds. The agent of that node also
counts a copy a `Copy` keeps when it decides how much of the trash to empty.
The check of the room and the creation of the `Copy` run under the same lock as `CreateVolume`
and expansion, and the write waits until the cache of the controller shows the operation. An
expansion during a migration checks the room on the target too. `GetCapacity`, the webhook and
the metric of free bytes go through the same accounting.

The reservation is released when the chain closes. The agent removing an expired copy does not
release it.

## Backends

A pool keeps its volumes through a backend (`src/backend.rs`). The agent decides what happens to
a volume; the backend does it on the disk. The questions are the same for every backend: is the
volume there, what is its passport, where is it mounted, what does it occupy, has its copy
arrived. Every call waits for a disk and runs off the threads of the runtime.

A backend answers "is the volume there" with an error when it cannot look: a volume is never
taken for lost because its pool could not be read.

The directory backend (`src/backend/directory.rs`) keeps volumes as directories with project
quota, as described in the [architecture](../architecture.md).

## Assumptions checked on a cluster

The design rests on assumptions about Kubernetes that follow from its documentation and code.
They were tried on kind with Kubernetes 1.35, two workers, and the chart as in `e2e/kind.sh`. No
migration loop exists yet, so its steps were taken by hand, with the controller stopped: its loop
would have set `spec.node` of a `Pinned` volume back, because no pod waits for the volume on the
target. The writer is a StatefulSet pod running Python. Every second it writes a counter
100 times through `mmap` into a 1 MiB file on a `Pinned` volume.

1. **Replacing the PersistentVolume works while the source still has a VolumeAttachment and nothing
   mounts the volume.**
   - Without the feature gate, the patch of `spec.nodeAffinity` fails with `Invalid` ("field is
     immutable").
   - Once the policy is `Retain`, csi-provisioner removes its finalizer. The delete leaves
     `kubernetes.io/pv-protection` and `external-attacher/<driver>`, and the controller removes
     both.
   - The claim is `Lost` from the delete until the PersistentVolume controller syncs it again:
     about 10 s, at most its sync period of 15 s. Then it is `Bound` to the new object.
   - The attacher detached the old attachment on the source through the new object, without
     errors.
   - `DeleteVolume` was not called until the claim was deleted. Then csi-provisioner waited for
     the detach from the target and deleted the volume.
2. **The patch works with the feature gate.** With the alpha gate `MutablePVNodeAffinity` on the
   API server alone, the patch is accepted: the uid stays and the claim stays `Bound`. The evicted
   pod started on the target. The gate is alpha and off by default, so most clusters take the
   replacement.
3. **A pod that comes back to the source does not get the volume.** After the fence, the pod
   that replaced the evicted one went to the source, because the PersistentVolume still names
   it. It reused the attachment there (`attached: true`). `NodePublishVolume` refused it ("is
   being moved to node …"), and the pod stayed in `ContainerCreating`. The last pass ran only
   with the changes to the agent listed below.
4. **A writer through `mmap` makes the copy differ unless the last pass compares contents.** The
   file changes all the time, while its modification time moved once in about 31 s: when
   writeback cleaned the page (`dirty_expire_centisecs` is 3000).
   - The test: a warm `Copy`, then right away the fence, the eviction and a `Sync`.
   - With `verify: QuickCheck`, the source held counter 4355 and the copy 4103, at the same
     modification time.
   - With `verify: Checksum`, both had the same md5.
5. **Evicting a pod in `ContainerCreating` adds about 7 s to the downtime.** The Eviction API
   evicts such a pod. The attach-detach controller started the detach on the source 6.2 to 6.5 s
   after the eviction (termination grace 1 s). The detach and the attach on the target took
   about 1 s. Until then the new pod shows a `Multi-Attach error`, which is expected.

### What the checks changed

The checks found what the agents did not do for a `Pinned` volume; steps 3 and 4 ran on a build
with the first two changes made by hand. The code now does all of it, as
[Chains](#chains) describes:

- the agents took only a `Floating` volume for one on its way, so the target did not take the
  `Sync` of a `Pinned` volume and the source refused it;
- the source waited for the detach (`status.attachedNode`) before the last pass, which a pod that
  came back to the source would have held up for as long as it existed. The detach is still
  waited for when a volume follows its pod: the pod on the target is not attached before the one
  on the source is detached anyway;
- the fence changes `spec.node` and so the generation of the volume, and the `Copy` asked for the
  generation before no longer counts as a copy of the volume as it is now. The agent of the
  target removed the warm copy before the `Sync` came.

The target reports a `Sync` to the operation named `<volume>-sync-<generation>`, whatever the name
of the `Sync` it took. The `Sync` of a migration has that name, with the generation after the
fence: one `Sync` per volume and generation, as for the move of a `Floating` volume.

Not tried yet: turning on `STAGE_UNSTAGE_VOLUME` on a cluster with volumes already mounted, for
the thin-LVM backend.

## What is implemented

The migration loop (`src/controller/migration.rs`) does every step above, for `Pinned` and
`Floating` volumes. The room is checked at admission for all volumes together, and again under the
placement lock when the `Copy` operations are created.

The webhook binds pods to the target only for the chains of a `LocalVolumeMigration`: a migration
that is called back evicts the pods it had bound. Chains of other clients, such as the ones the
e2e test makes by hand, leave pods alone.

A pod that is pending without a node is not evicted in `Finishing`: it goes where the
PersistentVolume and the webhook say.
