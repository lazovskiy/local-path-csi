# Design: volume migration and agent operations

This document is the contract for moving a volume and its workload to another node with little
downtime. It describes:

- the resources and who writes which part of them;
- the steps of a migration and how a migration is cancelled;
- what changes in the behaviour of the driver while a volume is being migrated.

How volumes are stored on the disk is hidden behind a [backend](#backends). The thin-LVM backend
has [its own design](thin-lvm.md). A migration that changes the StorageClass of a volume
(`spec.targetStorageClass`) is described in [storage-class-change.md](storage-class-change.md).

Terms used in this document:

| Term | Meaning |
|---|---|
| source | The node that holds the data of the volume (`status.node` of the `LocalPathVolume`). |
| target | The node that the volume is moved to (`spec.targetNode` of the migration). |
| warm copy | The copy that the target makes while the pods are still running on the source. |
| fence | The controller sets `spec.node` of the volume to the target. From this moment the source refuses to mount the volume. See [Fencing](#fencing). |
| last pass | The final pass of the copy. It runs after the pods have stopped. |
| hand over | The controller sets `status.node` of the volume to the target. The target now owns the data. |
| cutover | The time from the fence to the hand over. |
| generation | `metadata.generation` of the `LocalPathVolume`. It grows on every change of `spec`. |

## Goals

- Move any volume, `Pinned` or `Floating`, together with the pods that use it.
- Keep the pods stopped only for the last pass of the copy, not for the whole copy.
- Survive a restart of the controller or of either agent at any moment. No data is lost, and no
  volume is left in a state where no pod can mount it.
- Keep the existing moves of `Floating` volumes working as before, on the same machinery.

Out of scope:

- picking the target node automatically;
- moving a volume to another pool;
- CSI snapshots and clones;
- automatic removal of finished migrations.

## Resources

| Resource | Scope | Written by | Read by |
|---|---|---|---|
| `LocalVolumeMigration` | namespaced | the user (`spec`), the controller (`status`) | the controller |
| `LocalCSIAgentOperation` | cluster | the controller (whole object), the executing agent (`status`) | the controller, the agents |
| `LocalPathVolume` | cluster | as before | as before |

### LocalVolumeMigration

This is the request of a user. Short name: `lvmig`.

```yaml
apiVersion: local-path-csi.domik.fi/v1alpha1
kind: LocalVolumeMigration
metadata:
  name: move-db
  namespace: prod
spec:
  claims: [data-db-0, wal-db-0]   # or podSelector; set exactly one of the two
  targetNode: node-b
  cutoverTimeout: 30m             # how long the pods may take to stop and release the volumes
  parallelism: 4                  # parts of one volume copied at the same time
status:
  phase: CuttingOver
  volumes:                        # fixed at admission
    - claim: data-db-0
      volume: pvc-0a1b
      volumeUID: 6f0c...
      sourceNode: node-a
  message: waiting for pods db-0 to stop
  startedAt: "2026-01-10T10:00:00Z"
  cutoverStartedAt: "2026-01-10T10:04:10Z"
```

Fields of `status`:

| Field | Meaning |
|---|---|
| `phase` | `Precopying`, `CuttingOver`, `Finishing`, `Succeeded`, `RollingBack` or `Failed`. Empty: the controller has not admitted the migration yet. |
| `volumes` | The volumes of the migration, fixed at admission: `claim`, `volume`, `volumeUID`, `sourceNode`. |
| `message` | What the migration waits for, or why it failed. |
| `startedAt`, `cutoverStartedAt`, `completedAt` | Timestamps. |
| `downtimeSeconds` | Seconds from the start of the cutover to the hand over. |
| `evictions` | How many times the controller evicted pods that started on a node other than the target after the hand over. |

If `parallelism` is not set, the agents use their own setting.

**The phase is the decision.** The controller writes a phase first and only then does the work
that the phase stands for.

**Names of the operations.** A migration creates `LocalCSIAgentOperation` objects with these
names:

| Operation | Name | Example |
|---|---|---|
| `Copy` | `<volume>-copy-<first 8 characters of the migration uid>` | `pvc-0a1b-copy-3c9d2e11` |
| `Cancel` | `<volume>-cancel-<first 8 characters of the migration uid>` | `pvc-0a1b-cancel-3c9d2e11` |
| `Sync` | `<volume>-sync-<generation of the volume>`: the name that the agent reports to | `pvc-0a1b-sync-8` |

Rules of the object:

- The spec cannot be changed (a CEL rule in the CRD). To cancel a migration, delete the object.
- Creating the object is a commitment. The controller evicts the pods as soon as the data is
  copied. There is no mode that waits for a human, and no mode that skips the eviction.
- The object has no finalizer and owns nothing. It is deleted immediately, also while the
  controller is down. What a migration has done on the nodes is recorded in its operations, not
  in the migration object.
- A finished object stays until somebody deletes it.

#### Selection of volumes

- **`podSelector`.** At admission the controller resolves the selector into the pods of the
  namespace and takes all claims of this driver that these pods use. Several pods are allowed
  only when all of them run on one node.
- **`claims`.** If a pod uses a listed claim and also another claim of this driver that is not
  in the list, admission refuses the migration and names the missing claim. The volumes of one
  pod are switched together.
- A claim that no pod uses is moved as well.

```yaml
kind: LocalVolumeMigration
status:
  phase: Failed
  message: >-
    pod db-0 also uses claim wal-db-0: the volumes of a pod move together, name that claim as
    well
```

#### What admission refuses

Admission refuses the migration in these cases:

- A pod has no controller, belongs to a Job, or belongs to a DaemonSet.
- The PersistentVolume of a volume does not require the node label of the volume. Such a
  PersistentVolume was created by a version of the driver that had the pod webhook. The label
  is what brings a new pod to the target (see
  [Where the pods go](#where-the-pods-go-the-labels-of-the-nodes)).
- A volume is not `Ready`, or it was restored from its directory and waits for approval.
- The agent of the target node has not declared the `operations` capability.
- The pool of the volume on the target node is not `Ready`, or it has another backend.
- The pool on the target node does not have enough space for the volumes.

The user document lists all refusals: [What is refused](../migration.md#what-is-refused).

Example of a refused migration:

```yaml
kind: LocalVolumeMigration
status:
  phase: Failed
  message: pod db-0 has no controller that would start it again once it is evicted
```

A volume that is already on the target node needs no move, and it is not listed in
`status.volumes`. If all volumes are already on the target node, the migration becomes
`Succeeded` immediately.

### LocalCSIAgentOperation

This is one step of work for one agent. Short name: `agentop`. The controller creates the
object. The agent of `spec.node` does the work once and reports the result in `status`.

```yaml
apiVersion: local-path-csi.domik.fi/v1alpha1
kind: LocalCSIAgentOperation
metadata:
  name: pvc-0a1b-sync-8
  labels:
    local-path-csi.domik.fi/volume: pvc-0a1b
    local-path-csi.domik.fi/client: 3c9d2e11-...     # uid of clientRef
  ownerReferences:
    - kind: LocalPathVolume
      name: pvc-0a1b
spec:                             # the whole spec cannot be changed
  type: Sync                      # Copy, Sync or Cancel
  node: node-b                    # the agent that does the work
  clientRef:
    apiVersion: local-path-csi.domik.fi/v1alpha1
    kind: LocalVolumeMigration
    namespace: prod
    name: move-db
    uid: 3c9d2e11-...
  volume: pvc-0a1b                # one volume for every type, also for a Cancel
  volumeGeneration: 8             # the generation of the volume that the work is for
  sync:                           # only for type Sync
    sourceNode: node-a
    pool: default
    verify: Checksum              # QuickCheck or Checksum
status:
  state: Copying                  # Queued, Copying, Copied, Failed or Completed
  startedAt: "2026-01-10T10:04:40Z"
  receivedBytes: 1073741824
```

A `Copy` has `spec.copy` in place of `spec.sync`:

```yaml
kind: LocalCSIAgentOperation
metadata:
  name: pvc-0a1b-copy-3c9d2e11
spec:
  type: Copy
  node: node-b
  volume: pvc-0a1b
  volumeGeneration: 7
  copy:
    sourceNode: node-a
    pool: default
    retainForSeconds: 2700        # cutoverTimeout (30m) plus 15 minutes
```

Other fields of `status`: `message`, `completedAt`, and, for a copy that is made as blocks,
`token` and `verifiedAt`.

#### One operation, one generation

- An agent does an operation once.
- When `spec` of a volume changes, the volume gets a new generation. This happens when the
  volume is resized, when its move is cancelled, and when it is moved to another node.
- Work for the new generation is a new operation. A report counts only while
  `spec.volumeGeneration` of the operation equals the generation of the volume.
- Finished operations are the history of the volume.

#### States

`status.state` uses the words of a copy:

| State | Meaning |
|---|---|
| `Queued` | The node is receiving other volumes and has not started this one. |
| `Copying` | The copy is running. |
| `Copied` | The copy is complete. For a `Sync` the copy is also sealed. |
| `Failed` | The last attempt failed. The agent tries again inside the same operation. `status.message` says why the attempt failed. |
| `Completed` | A `Cancel` is done. |

The metric `local_path_csi_volume_moving` and its alert `LocalPathCsiVolumeNotMoving` use the
same words:

```
local_path_csi_volume_moving{persistentvolume="pvc-0a1b",namespace="prod",persistentvolumeclaim="data-db-0",source="node-a",target="node-b",state="Copying"} 1
```

#### References and permissions

- `clientRef` names the object that the operation is done for. It is the
  `LocalVolumeMigration`, or the `LocalPathVolume` itself when a `Floating` volume follows its
  pod.
- The owner reference points at the `LocalPathVolume`. When the volume is deleted, Kubernetes
  deletes its history too. The owner cannot be the migration: the garbage collector never
  collects a cluster-scoped object whose owner is namespaced.
- An admission policy allows an agent to write only the `status` of operations whose
  `spec.node` is its own node. Agents do not create operations and do not change `spec`.

#### Types

| Type | What the agent of `spec.node` does |
|---|---|
| `Copy` | Makes two passes of the volume from `sourceNode` while the pods are still running. The result is the incoming copy. It is not sealed. |
| `Sync` | Makes passes until a pass finds nothing to copy, at a time when nothing on the source has the volume mounted. Then it seals the copy. |
| `Cancel` | Stops the operations of its chain on the node and removes the incoming copy of its volume. Then the state is `Completed`. |

Details of a `Copy`:

- A file that disappears during a pass is not a failure.
- The source gives the volume out for a `Copy` while the volume is mounted.
- A node runs one `Copy` at a time. `Copy` operations have their own slots, so a `Copy` does
  not delay a move that a pod waits for.
- The agent keeps the copy for `retainForSeconds` after the copy is complete. Then the agent
  removes it, unless the volume is being moved to this node.

Details of a `Sync`:

- It starts from the incoming copy that the node already has: the copy that a `Copy` left, or a
  copy from the trash of the pool. If the node has no such copy, the `Sync` copies the whole
  volume.
- With `verify: Checksum` the first pass compares the contents of every file. The following
  passes compare only size and modification time. This is enough for a volume that nobody
  writes to.

Details of a `Cancel`:

- It does not remove the copy when the data of the volume is on this node, or when another
  operation is copying the volume to this node now.
- It is safe to repeat.

Deleting an operation cancels nothing. To cancel, the controller creates a `Cancel`.

The move of a `Floating` volume that nobody waits for any more is cancelled in another way: the
controller sets `spec.node` back to the node with the data. The `Sync` operation then no longer
matches the place the volume is moved to, so it copies nothing. The agent removes the unfinished
copy, as it always did.

### Chains

A chain is the set of operations that have the same `clientRef.uid`, the same volume and the
same node. The types of the operations give the order. There is no step number.

- If a chain has a `Cancel`, the `Cancel` decides: no other operation of the chain runs any
  more.
- Otherwise, a `Sync` for the current generation of the volume runs before a `Copy`.

Example of a chain of the migration `move-db` for one volume on `node-b`:

```
$ kubectl get agentop -l local-path-csi.domik.fi/volume=pvc-0a1b
NAME                     TYPE   VOLUME     NODE     STATE    AGE
pvc-0a1b-copy-3c9d2e11   Copy   pvc-0a1b   node-b   Copied   6m
pvc-0a1b-sync-8          Sync   pvc-0a1b   node-b   Copied   1m
```

#### An open chain

A chain is open until one of these happens:

- Its `Sync` is `Copied`. From then on the volume takes space on the node because it is moved
  there (`spec.node`) and, after the hand over, because its data is there.
- Its `Cancel` is `Completed`.

While a chain is open, the size of its volume is reserved in the pool of the executing node
(see [Room](#room)). Between the `Copy` and the `Sync` no operation runs, but the space is
still reserved. This is why the reservation depends on the chain and not on the running
operations. One function decides whether a chain is open: `LocalCSIAgentOperation::chain_open`.

#### A volume that is being migrated

A volume is being migrated when both of these are true:

- the volume is being moved to a node (`spec.node` differs from `status.node`);
- a chain goes to that node, its client is not the volume itself, and the chain has not ended.

The chain ends in one of two ways:

- its `Cancel` is `Completed`;
- its `Sync` is `Copied` for an earlier generation of the volume. This means that `spec` of the
  volume has changed since that `Sync`.

Before the fence, `spec.node` equals `status.node`, so the volume is not being migrated yet and
the rules below do not apply. One function decides this: `LocalPathVolume::migration`.

```yaml
kind: LocalPathVolume
metadata:
  name: pvc-0a1b
  generation: 8
spec:
  node: node-b        # the fence: the volume is being moved to node-b
status:
  node: node-a        # the data is still on node-a
```

A volume that is being migrated belongs to its migration. The driver behaves differently for
it:

| Who | Behaviour for a volume that is being migrated |
|---|---|
| `DeleteVolume` | Refuses. The data is on two nodes, and the migration decides which copy is the volume. |
| The controller | Does not cancel the move in the three cases where it cancels the move of a volume that follows its pod: no pod waits for the volume on the target; a pod returns to the source (`ControllerPublishVolume` on the source refuses); the attachment on the target is deleted. |
| `ControllerPublishVolume` on a third node | Refuses, and does not move the volume to that node. Such a move would create a new generation of the volume, and the last pass that the migration has already copied would be a pass of an earlier generation. |
| The controller | Does not create its own `Sync`. It never hands the volume over when the `Sync` of a migration is `Copied`: the migration hands over all volumes of its group at once. |
| The agents | Copy the volume whatever its mobility is. The agent of the target keeps the warm copy after the fence has created a new generation of the volume. |
| The source | Gives the volume out for the last pass as soon as nothing has the volume mounted. It does not wait for the detach. A pod that returned to the source keeps the attachment but does not get the volume. |

Example of a refusal:

```
volume pvc-0a1b is being migrated to node node-b by LocalVolumeMigration move-db: it is deleted once the migration is over
```

#### How long operations are kept

- The controller removes the operations of closed chains when they are older than 7 days.
- Open chains are kept as long as their volume exists.
- The operations of a deleted volume are deleted with the volume.

### LocalPathVolume

- `status.transfer` is removed. The copy is reported in operations.
- `spec.node` still means "the node where the volume has to be". It fences the volume and
  reserves space.

### LocalPathNode

`status.capabilities` lists what the agent of the node can do:

```yaml
kind: LocalPathNode
metadata:
  name: node-b
status:
  capabilities: [operations, parts, classes]
```

- `operations`: the agent does `LocalCSIAgentOperation` objects.
- `parts`: see [Copying a volume in parts](parallel-copy.md#agents-of-two-versions).
- `classes`: the agent handles a volume whose description has changed. See
  [storage-class-change.md](storage-class-change.md).

The controller does not start an operation on a node that has not declared `operations`. It
does not start a migration until both nodes have declared it. The agents and the controller are
upgraded together: a move waits until the agents on both of its nodes run the new version.

Enums that one side writes and the other side reads have an `Unknown` variant. So an older
reader does not fail on a value that a newer writer has added.

## Steps of a migration

The controller drives a migration from the leader loop. Every step is a conditional write. When
a step makes a decision, the controller writes the decision first and carries it out after
that.

| Step | Phase | What happens |
|---|---|---|
| Admit | (empty) → `Precopying` | The controller resolves the claims or the selector and fixes the list of volumes. It checks what is listed under [admission](#localvolumemigration). |
| Precopy | `Precopying` | Under the placement lock, the controller checks the space on the target and creates one `Copy` for every volume. Then it waits until every `Copy` is `Copied`. |
| Precheck | `Precopying` | The controller checks that the target is schedulable, that the agent of the target reports, and that a dry-run eviction of the pods passes. |
| Fence | `CuttingOver` | The controller sets `spec.node` of every volume to the target. The source no longer mounts the volumes. Then the controller puts the node labels of the volumes on the target only, and continues when the labels are written. |
| Evict | `CuttingOver` | The controller evicts pods through the Eviction API. See [Which pods are evicted](#which-pods-are-evicted). |
| Final | `CuttingOver` | When the evicted pods are deleted, the controller creates one `Sync` with `verify: Checksum` for every volume. The source refuses to give the volume out while the volume is bind-mounted. After that the last pass runs. |
| Commit | → `Finishing` | The controller hands over every volume (`status.node`). This is the point of no return. |
| Finish | `Finishing` | The controller evicts pods of the volumes that run on a node other than the target, at most 5 times. After that the migration succeeds anyway, and its message names these pods. |
| Complete | → `Succeeded` | All volumes are on the target and `Ready`. The operations stay as history. |

Every change of phase is also an event of the migration: `MigrationStarted`,
`MigrationCutover`, `PodEvicted`, `VolumesHandedOver`, `MigrationSucceeded`, `MigrationRefused`,
`MigrationRollingBack`, `MigrationFailed`.

### Which pods are evicted

In the step Evict the controller evicts a pod when all of these are true:

- the pod uses a volume of the migration and is not on the target;
- the pod was created before `status.cutoverStartedAt`;
- the pod is not terminating.

Pods that were created later cannot mount the volumes, so the controller leaves them alone.

### Rollback

A rollback is possible only before Commit. The controller does this:

1. Creates a `Cancel` for every volume.
2. Sets `spec.node` of every volume back to the source.
3. Puts the node labels of the volumes back on the source.
4. Evicts the pods of the claims that are on the target.

```yaml
kind: LocalCSIAgentOperation
metadata:
  name: pvc-0a1b-cancel-3c9d2e11
spec:
  type: Cancel
  node: node-b
  volume: pvc-0a1b
status:
  state: Completed
```

A migration rolls back by itself in these cases:

- The pods have not released the volumes within `cutoverTimeout`.
- The agent of the target stops reporting before Commit.
- A claim or a volume of the migration is deleted.

```yaml
kind: LocalVolumeMigration
status:
  phase: RollingBack
  message: "the move is called back: the volumes were not let go within 30m"
```

### When the migration is deleted

The controller looks for open chains whose `clientRef` no longer exists:

- Before Commit, the controller rolls the chain back as described above.
- When at least one volume of the group is already on the target, the controller completes the
  group instead. A group is never split between two nodes.

While the controller is down, nobody rolls back:

- The volumes stay fenced, and the pods on the source do not start until the controller
  returns.
- An agent that has finished a `Copy` removes its copy after `retainForSeconds`. The space
  stays reserved until a `Cancel` closes the chain.

## Moves of Floating volumes

A `Floating` volume that follows its pod moves as before, but now on operations:

- `ControllerPublishVolume` sets `spec.node`, creates a `Sync` whose `clientRef` points at the
  `LocalPathVolume`, and waits for it.
- The leader loop does three things:
  - it creates the `Sync` of a volume that is being moved when nobody has created it;
  - it hands over a volume whose `Sync` is `Copied`;
  - it cancels a move that nobody waits for, by setting `spec.node` back.

```yaml
kind: LocalCSIAgentOperation
metadata:
  name: pvc-7e5f-sync-4
spec:
  type: Sync
  node: node-b
  clientRef:
    kind: LocalPathVolume       # the volume itself is the client
    name: pvc-7e5f
  volume: pvc-7e5f
  volumeGeneration: 4
  sync:
    sourceNode: node-a
    pool: default
```

The difference of a migration: the controller stops the pods after the warm copy. In a move of
a `Floating` volume the pod is stopped before any copy.

## Fencing

`NodePublishVolume` reads the volume from the API server, not from a cache. It refuses in these
cases:

- `spec.node` is not this node, or the data of the volume is not on this node;
- the API server cannot be reached.

```
volume pvc-0a1b is being moved to node node-b
```

`NodePublishVolume` takes the pool from that record of the volume, not from the volume context
of the PersistentVolume.

Two actions take the same lock of the volume, and both read the volume fresh from the API
server:

- `NodePublishVolume` on the source;
- giving the volume out for the last pass on the source.

So there are only two possible orders:

1. The publish comes first. Then the give-out sees the mount and refuses.
2. The give-out comes first. Then the publish sees that the volume is being moved to another
   node and refuses.

Consequences:

- A pod that is placed on the source after the fence, for example by `nodeName`, does not
  start.
- The last pass starts when the volume has no bind mounts. `status.attachedNode` is no longer a
  condition for giving the volume out, so the pass does not wait for the detach.
- A node never mounts a directory just because it finds the directory on its disk.

## Correctness of the copy

The directory backend copies with rsync.

- The first pass of the `Sync` of a migration compares checksums of all files (`--checksum`).
- Without `--checksum`, rsync compares size and modification time. A file written through
  `mmap` can change again without a new modification time, until writeback catches up. In that
  case the warm copy would keep the old contents, and the last pass would skip the file.
- The passes after the first compare size and modification time. By then nothing writes to the
  volume, and the first pass has made every file equal.

The price: the downtime of a migration on directories includes reading the whole volume once on
both nodes. This does not load the network.

The block stream of the thin-LVM backend verifies each pass by reading it back. It also
compares the hashes of all used blocks once during the warm phase.

## Where the pods go: the labels of the nodes

The PersistentVolume of a volume, `Pinned` or `Floating`, requires a node that has the label of
the volume. The PersistentVolume is never changed, because Kubernetes does not allow changing
its node affinity.

```yaml
kind: PersistentVolume
spec:
  nodeAffinity:
    required:
      nodeSelectorTerms:
        - matchExpressions:
            - {key: volume.local-path-csi.domik.fi/pvc-0a1b, operator: In, values: ["true"]}
```

The controller keeps the labels on the nodes that the `LocalPathVolume` objects point to, as
described in the [architecture](../architecture.md#node-labels-of-volumes). A migration needs
no object of its own for this:

| Moment | Where the label of the volume is |
|---|---|
| During the warm copy, before the fence | On the node with the data. The pods run there, whatever happens to that node. A `Floating` volume that a migration is copying is not released to other nodes. |
| From the fence, while the volume is being migrated (see [Chains](#chains)) | On the target only. |
| After a rollback | On the source again. |
| After the hand over | On the target, because the target is the node with the data. |

```
$ kubectl get nodes -l volume.local-path-csi.domik.fi/pvc-0a1b=true
NAME     STATUS   ROLES    AGE   VERSION
node-b   Ready    <none>   40d   v1.35.0
```

Details:

- The step Fence writes the labels and waits for these writes before it evicts a pod. A pod
  that is created after that is scheduled to the target. It waits there until the volumes are
  handed over.
- A rollback ends the chain with a `Cancel` and sets `spec.node` back, and the label follows to
  the source. The controller finds the pods of the claims that were already scheduled to the
  target by their claim and their node, and evicts them.

A PersistentVolume created by a version of the driver that had the pod webhook names one node,
or any storage node. Its pods would not follow the label. So admission refuses the volume until
[`hack/convert-pv.sh`](../../hack/README.md) has created the PersistentVolume again.

## Room

The controller counts the space of a pool by the sizes of the volumes, not by what is used on
the disk. A pool on a node counts the size of a volume when one of these is true:

1. The data of the volume is on that node.
2. The volume is being moved to that node (`spec.node`).
3. A `Copy` of an open chain copies the volume to that node.

Rule 3 reserves the space for a migration from its `Copy` on, before the volume is fenced.

- The reservation is the size of the volume, not the size of the data in the copy.
- When the agent of that node decides how much of the trash to empty, it also counts the copy
  that a `Copy` keeps.
- The reservation is released when the chain closes. When the agent removes an expired copy,
  the reservation is not released.

How the check is protected:

- The check of the space and the creation of the `Copy` run under the same lock as
  `CreateVolume` and expansion.
- The write of the `Copy` returns only after the cache of the controller shows the operation.

Expansion during a migration:

- During the warm copy, an expansion also checks the space on the target.
- From the fence to the hand over a volume does not grow. `ControllerExpandVolume` answers
  `UNAVAILABLE`, and the resizer asks again. A new size at that time would create a new
  generation of the volume after its last pass, and an earlier generation in a `Copied` `Sync`
  is the sign that the chain of the migration has ended.

```
volume pvc-0a1b is being migrated to node node-b by LocalVolumeMigration move-db: it grows once the migration is over
```

The same accounting is used by `GetCapacity`, by the list of nodes that are offered to a
`Floating` volume released from its node, and by the metric of free bytes.

## Backends

A pool stores its volumes through a backend (`src/backend.rs`). The agent decides what happens
to a volume. The backend does it on the disk.

Every backend answers the same questions:

- Is the volume there?
- What is its passport? The passport is the description of a volume that is stored on the disk
  next to its data.
- Where is the volume mounted?
- How much space does it occupy?
- Has its copy arrived?

Every call waits for a disk, so it runs outside the threads of the async runtime.

When a backend cannot check whether a volume is there, it answers with an error. So a volume is
never treated as lost only because its pool could not be read.

The directory backend (`src/backend/directory.rs`) stores volumes as directories with project
quota, as described in the [architecture](../architecture.md).

## Assumptions checked on a cluster

The design depends on assumptions about Kubernetes that follow from its documentation and
code. They were checked on this setup:

- kind with Kubernetes 1.35 and two workers, and the chart installed as in `e2e/kind.sh`.
- At the time of the checks no migration loop existed. The steps were done by hand, with the
  controller stopped. A running controller would have set `spec.node` of a `Pinned` volume
  back, because no pod waits for the volume on the target.
- The writer is a StatefulSet pod that runs Python. Every second it writes a counter 100 times
  through `mmap` into a 1 MiB file on a `Pinned` volume.

### 1. A pod on the source does not get the volume after the fence

- At the time of this check the PersistentVolume named its node. So the pod that replaced the
  evicted pod was scheduled to the source.
- The pod reused the attachment there (`attached: true`).
- `NodePublishVolume` refused it ("is being moved to node …"), and the pod stayed in
  `ContainerCreating`.
- The last pass ran only with the changes to the agent that are listed
  [below](#what-the-checks-changed).

### 2. A pod goes where the label of its volume is

Checked with the labels in place, in `e2e/kind.sh`:

- csi-provisioner writes the topology that `CreateVolume` returns into the node affinity of the
  PersistentVolume without changes. The first pod starts when the node has the label before
  `CreateVolume` answers.
- A waiting pod is scheduled as soon as a node gets the label. Until then the scheduler names
  the reason in its `FailedScheduling` event ("didn't match PersistentVolume's node affinity").
- The kubelet refuses to mount the volume on a node without the label
  (`MountVolume.NodeAffinity check failed`), before it calls `NodePublishVolume`. A pod that is
  placed on the source by `nodeName` gets this error when it finds the old attachment there.
- The uid of the PersistentVolume of a `Pinned` volume is the same after a migration.

### 3. A writer through `mmap` makes the copy differ unless the last pass compares contents

The file changes all the time, but its modification time changed only once in about 31 s: when
writeback cleaned the page (`dirty_expire_centisecs` is 3000).

The test: a warm `Copy`, then immediately the fence, the eviction and a `Sync`.

| `verify` of the `Sync` | Result |
|---|---|
| `QuickCheck` | The source had counter 4355 and the copy had 4103, with the same modification time. |
| `Checksum` | Both had the same md5. |

### 4. Evicting a pod in `ContainerCreating` adds about 7 s to the downtime

- The Eviction API evicts such a pod.
- The attach-detach controller started the detach on the source 6.2 to 6.5 s after the eviction
  (termination grace 1 s).
- The detach and the attach on the target took about 1 s.
- Until then the new pod shows a `Multi-Attach error`. This is expected.

### What the checks changed

The checks found three things that the agents did not do for a `Pinned` volume. Checks 1 and 3
ran on a build where the first two were changed by hand. The code now does all three, as
[Chains](#chains) describes.

| What the agents did | Effect | What the code does now |
|---|---|---|
| Treated only a `Floating` volume as a volume that is being moved. | The target did not take the `Sync` of a `Pinned` volume, and the source refused it. | The agents copy a volume that is being migrated whatever its mobility is. |
| The source waited for the detach (`status.attachedNode`) before the last pass. | A pod that returned to the source would have blocked the pass for as long as the pod existed. | The source gives a volume that is being migrated out without waiting for the detach. |
| Accepted a `Copy` only for the current generation of the volume. The fence changes `spec.node` and so the generation. | The `Copy` that was requested for the previous generation no longer counted as a copy of the current volume. The agent of the target removed the warm copy before the `Sync` came. | The agent of the target keeps the warm copy after the fence. |

The source still waits for the detach when a volume follows its pod. In that case the pod on
the target is not attached before the pod on the source is detached anyway.

**The name of the `Sync`.** The target reports a `Sync` to the operation named
`<volume>-sync-<generation>`, whatever the name of the `Sync` that it took. The `Sync` of a
migration has exactly this name, with the generation after the fence. So there is one `Sync`
per volume and generation, the same as for the move of a `Floating` volume.

## What is implemented

- The migration loop (`src/controller/migration.rs`) does every step above, for `Pinned` and
  `Floating` volumes.
- The space is checked at admission for all volumes together, and again under the placement
  lock when the `Copy` operations are created.
- The label of a volume goes to the target for the chain of any client other than the volume
  itself.
- Pods are evicted only for the chains of a `LocalVolumeMigration`. Chains of other clients,
  for example the chains that the e2e test creates by hand, leave the pods alone.
- A pod that is pending without a node is not evicted in `Finishing`. It goes to the node that
  has the label of its volume.
