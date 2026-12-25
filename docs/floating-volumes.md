# Floating volumes

A StorageClass decides whether its volumes stay on their node (`Pinned`) or follow their pod
to another node (`Floating`). This page explains:

- when a `Floating` volume may leave its node;
- how the driver moves it;
- how the move is protected.

The values of the chart that this page mentions are listed in the
[chart README](../chart/README.md#values).

## Pinned and Floating

The parameter `mobility` of the StorageClass sets the behavior. In `values.yaml` of the chart:

```yaml
storageClasses:
  - name: local-path-pinned
    pool: default
    mobility: Pinned        # the default
  - name: local-path-floating
    pool: default
    mobility: Floating
```

The chart creates this StorageClass from the second entry:

```yaml
kind: StorageClass
metadata:
  name: local-path-floating
provisioner: local-path.csi.domik.fi
parameters:
  pool: default
  mobility: Floating
```

The difference between the two:

| Situation | `mobility: Pinned` (default) | `mobility: Floating` |
|---|---|---|
| A new pod is scheduled to | the node with the data | the node with the data, while a pod can be scheduled there |
| The node with the data is cordoned, or the pod cannot be scheduled there | the pod waits for the node | the pod goes to another storage node that has enough space; the driver copies the volume there, then the pod starts |
| `kubectl drain` | copies nothing | moves the data together with the pods |

## Where a pod is scheduled

The PersistentVolume of every volume, `Pinned` or `Floating`, requires a node that has the
label of the volume, `volume.local-path-csi.domik.fi/<pv>=true`. The controller decides which
nodes have this label. See [Node labels of volumes](architecture.md#node-labels-of-volumes).

Normally only the node with the data has the label. A pod that is created again returns to
this node, and nothing is copied.

To see which nodes a pod of the volume can be scheduled to:

```sh
kubectl get nodes -l volume.local-path-csi.domik.fi/<pv>=true
```

### When a volume is released

The controller releases a `Floating` volume in two cases. "Released" means that the volume may
move to other nodes.

| Case | When the volume is released |
|---|---|
| **The node with the data is cordoned**, by `kubectl cordon` or `kubectl drain`. | Immediately, while the pod of the volume is still running. |
| **A pod cannot be scheduled to the node with the data.** The node has no CPU or memory left for the pod, or has a taint that the pod does not tolerate, or an affinity rule of the pod excludes the node. | A moment after the pod is created. The scheduler marks the pod as `Unschedulable`, and the controller sees this mark. The volume must not be attached to a node. |

What happens after a volume is released:

1. The controller puts the label of the volume on the other nodes that can take the volume.
2. The scheduler picks one of these nodes for the pod.
3. The driver moves the volume to this node, as described [below](#how-a-move-works).
4. The controller removes the label from the other nodes. Only the new node keeps it.

The controller removes the label from the other nodes also when the reason has disappeared
before a pod took the volume to another node: the node was uncordoned, or the waiting pod was
deleted.

The controller writes an event `VolumeReleased` on the `LocalPathVolume` and on its claim. The
event names the reason and the nodes:

```
$ kubectl -n prod describe pvc data-db-0
...
  Normal  VolumeReleased  node node-a is closed for scheduling: the volume may move to node-b, node-c
```

### When a volume is not released

The controller does not release a volume in any of these cases:

- The volume is `Pinned`.
- The volume is not `Ready`.
- The volume is being deleted.
- The volume is already being moved to another node.
- A [migration](migration.md) is copying the volume.
- The volume was restored and waits for approval.
- The agent on the node of the volume does not report.

### Which nodes a volume may go to

A node gets the label of a released volume when all of these are true:

- The node is open for scheduling (not cordoned).
- The agent on the node reports, and it is new enough to be asked for copies.
- The pool of the volume on this node has enough space for the volume.

The controller never offers a node to more volumes than the node has space for:

1. The volumes are processed in order: first the volumes that were offered nodes earlier, then
   the other volumes by name.
2. Each volume subtracts its size from the free space of every node that is offered to it.
3. A volume that finds no node with enough space keeps its label only on its own node. Its pod
   waits in `Pending`.
4. When space appears on a node, the controller offers this node to the waiting volume.

For example, you drain a node, and its volumes do not all fit on the other nodes. Then the
volumes leave the node a few at a time.

All volumes that one pod mounts move together. The controller offers them only the nodes that
have enough space for all of them.

### How the controller tells which volume a pod waits for

The controller watches the pods of the cluster that mount PersistentVolumeClaims. A pod waits
for a volume when both of these are true:

- The scheduler has found no node for the pod. The pod has the condition `PodScheduled` with
  the status `False` and the reason `Unschedulable`. A pod that is held by a scheduling gate
  does not count.
- One of the claims of the pod is bound to the PersistentVolume of the volume.

Such a pod looks like this:

```yaml
kind: Pod
spec:
  volumes:
    - persistentVolumeClaim: {claimName: data-db-0}
status:
  conditions:
    - type: PodScheduled
      status: "False"
      reason: Unschedulable
```

The controller releases only the `Floating` volumes that this pod mounts. The other volumes of
the namespace stay where they are. A pod that waits for a `Pinned` volume releases nothing.

Consequences:

- The controller does not check why the pod cannot be scheduled. A pod that fits on no node at
  all also releases its `Floating` volumes. The labels of these volumes stay on the other nodes
  until the pod is scheduled or deleted. The volumes do not move anywhere without a pod.
- When the pod is bound to a node, the label of the volume stays on that node. The controller
  removes it from the other nodes that were offered.
- If you delete a waiting pod, the controller leaves the labels of its volumes only on the
  nodes with their data.

## What you see during a move

- **The pod is down while the copy runs.** A gigabit link copies about 100 MiB per second.
  Nothing is copied in advance.
- **The pod shows `ContainerCreating`.** Every two minutes the kubelet reports "timed out
  waiting for external-attacher". This is expected.
- **Events show the progress.** The controller writes `VolumeMoving` events on the pod, on its
  claim and on the `LocalPathVolume`.
- **The operation shows the progress too.** The controller asks for the copy with a
  `LocalCSIAgentOperation`, and the agent reports in its status.
- **A cancelled move leaves the volume in place.** If you delete the pod, or the pod is
  scheduled to another node during the move, the move is cancelled. The volume stays on the
  node where it was, and the agent removes the unfinished copy.
- **A node that is down makes the pod wait.** If the node with the data is down, a pod on
  another node waits. No data is lost, and nothing needs to be cleaned up when the node
  returns.
- **The volume takes space on both nodes.** While a volume moves, it takes space in the pools
  of both nodes until it is handed over.

The events of a pod during a move:

```
$ kubectl -n prod describe pod db-0
...
  Normal  VolumeMoving  the volume moves from node node-a to node node-b: the pod starts when its data has arrived
  Normal  VolumeMoving  copying from node node-a to node node-b: 1.5 GiB of about 3.0 GiB
  Normal  VolumeMoved   the volume is on node node-b now
```

The operation of the same move:

```
$ kubectl get localcsiagentoperations -l local-path-csi.domik.fi/volume=<pv>
NAME                 TYPE   VOLUME        NODE     STATE     AGE
pvc-0a1b...-sync-7   Sync   pvc-0a1b...   node-b   Copying   40s
```

```yaml
kind: LocalCSIAgentOperation
spec:
  type: Sync
  volume: pvc-0a1b...
  node: node-b              # the node that receives the copy
  sync:
    sourceNode: node-a      # the node with the data
    pool: default
status:
  state: Copying
  receivedBytes: 1610612736
```

## How a move works

A move happens while Kubernetes attaches the volume to the new node, the same way as for
network disks.

Three fields of the `LocalPathVolume` describe the move:

| Field | Meaning |
|---|---|
| `spec.node` | The node where the volume must be. The controller sets it. |
| `status.node` | The node where the data is. The controller sets it at the hand over. |
| `status.attachedNode` | The node that uses the volume. |

While the volume is being moved from `node-a` to `node-b`:

```yaml
kind: LocalPathVolume
spec:
  node: node-b          # the volume is being moved here
  mobility: Floating
status:
  node: node-a          # the data is still here
```

### The steps

These are the steps for a volume of a directory pool. In a thin pool of LVM steps 4, 5 and 8
are different, because the driver copies blocks, not files. See
[Pools on thin LVM](thin-lvm.md#volumes-that-move).

1. The old pod has been deleted, and its node has released the volume.
2. The scheduler picks a new node for the pod among the nodes that have the label of the
   volume.
3. The controller starts the move. It sets `spec.node` of the `LocalPathVolume` to the new
   node. Then it creates a `LocalCSIAgentOperation` of type `Sync` that asks the agent on the
   new node for the copy. The controller does not ask an agent of an older version: the volume
   waits until that agent is upgraded.
4. The agent on the new node copies the data with rsync into the directory `incoming/` of the
   pool. The copy keeps numeric owners, hard links, ACLs, extended attributes and sparse
   files.
5. The agent repeats rsync passes until a pass finds nothing left to transfer. Then it flushes
   the filesystem and reports in the operation that the copy is complete. If five passes in a
   row each find something new, the data keeps changing. The attempt fails, and the agent
   tries again after 15 seconds.
6. The controller hands the volume over: it sets `status.node` to the new node.
7. The agent on the new node turns the copy into the volume and sets its limit. The pod
   starts.
8. The old node moves its copy to the trash of the pool and keeps it there for
   `transfer.keepSource`. This copy lets you go back. If the volume returns to this node, the
   next copy starts from it, so rsync transfers only the changed files. rsync sends a changed
   file whole.

After the move:

```yaml
kind: LocalPathVolume
spec:
  node: node-b
status:
  node: node-b          # handed over
  attachedNode: node-b
```

### Checks before a mount

Before the agent mounts a volume into a pod, it reads the `LocalPathVolume` from the API
server. The agent refuses the mount in these cases:

- The data of the volume is on another node.
- The volume is being moved.
- The API server cannot be reached.

The kubelet then tries again. So a pod on the node that the volume is leaving does not get the
volume until the move is cancelled. It does not matter what placed the pod there. The agent
also takes the pool of the volume from the `LocalPathVolume` that it has read.

### A node that cannot take the volume

A pod with `spec.nodeName` set skips the scheduler and the labels. If the named node cannot
take the volume, the controller refuses the attach and writes a `VolumeMoveFailed` event.

The same happens when a new volume has taken the space on a node after the controller offered
this node to the moving volume:

```
Warning  VolumeMoveFailed  volume pvc-0a1b... cannot move to node node-b: pool default there has 1073741824 bytes left, the volume takes 10737418240
```

### A volume that changes during the copy

The agent checks that the `LocalPathVolume` did not change while it was copying:

1. Before the first pass of an attempt, the agent reads `metadata.generation` of the
   `LocalPathVolume`.
2. After the flush, the agent reads the volume again.
3. If the generation has changed, for example because the move was cancelled, the agent does
   not report the copy as complete. It starts the copy again.

### Who drives the move

The move does not depend on a running attach call. One controller replica is the leader: it
holds the Lease `local-path-csi-controller` in the namespace of the driver.

```sh
kubectl -n <namespace of the driver> get lease local-path-csi-controller
```

The leader watches every volume that is being moved, and does two things:

- It hands over a volume when its copy is complete.
- It cancels a move when no pod waits for the volume on the new node.

The leader does this also in these two situations:

- The attacher waits between two attempts, so no attach call is running.
- The controller replica that the attacher called has stopped.

The attach call does the same two things for its own volume. The leader and the attach call
can both write to the `LocalPathVolume`. Each of them writes only if nobody has changed the
volume since it read the volume.

A cancelled move is reported in an event:

```
Normal  VolumeMoveCancelled  the move to node node-b is cancelled: no pod waits for the volume there
```

### Why the attach call blocks

`ControllerPublishVolume` does not return until the copy is done. The alternative is to return
an error while the data is being copied. But Kubernetes records each error in the
VolumeAttachment, and the attach/detach controller waits longer after every failed attach
(exponential backoff).

Both behaviors were measured on kind with Kubernetes 1.35 and a simulated move:

| Behavior | Result |
|---|---|
| Return an error every few seconds | the pod started 40 seconds after a 90-second move had finished |
| Block until the copy is done | the pod started 2 seconds after a 5-minute move had finished |

This has two consequences:

- The attacher sidecar gets a long `--timeout`. The value `controller.attachTimeout` sets it.
- The driver reports progress through events and the status of the volume, not through the
  error of the attach.

```yaml
controller:
  attachTimeout: 24h    # the default
```

When a controller replica is told to stop, it answers the attach calls that are waiting. The
attacher repeats them to the other replica.

## Transfer settings

The section `transfer` of `values.yaml` sets how volumes are copied between nodes. These are
all its keys with their defaults:

```yaml
transfer:
  port: 9754
  concurrency: 1
  parallelism: 1
  bandwidthLimitKiB: 0
  compression: zstd
  compressionLevel: 1
  keepSource: 24h
```

| Key | Default | Meaning |
|---|---|---|
| `transfer.port` | `9754` | The port of the agents. The nodes must be able to reach the agent pods of each other on this port. |
| `transfer.concurrency` | `1` | How many volumes one node receives at the same time. The other volumes wait for their turn. At least `1`. |
| `transfer.parallelism` | `1` | How many parts of one volume are copied at the same time, from `1` to `64`. See [Copying a volume in parts](#copying-a-volume-in-parts). |
| `transfer.bandwidthLimitKiB` | `0` | The speed limit of one copy in KiB per second, counted before compression. `0` means no limit. |
| `transfer.compression` | `zstd` | How the node with the data compresses the data that it sends: `zstd` or `none`. |
| `transfer.compressionLevel` | `1` | The level of zstd: from `1` to `19`, or from `-1` to `-7`. `0` is not allowed. See [Compression](#compression). |
| `transfer.keepSource` | `24h` | How long the old node keeps its copy of a moved volume in the trash of the pool, for example `30m`, `24h`, `7d`. `0` removes the copy immediately. |

A volume that waits because of `transfer.concurrency` reports it in an event:

```
Normal  VolumeMoving  waiting for its turn: node node-b is receiving other volumes
```

### Copying a volume in parts

With `transfer.parallelism` greater than `1`, the driver copies one volume in several parts at
the same time. Each part has its own connection. More parts use more CPU cores on both nodes.
They help on a link that is faster than 1 Gbit/s.

All parts of one volume share `transfer.bandwidthLimitKiB`.

A `LocalVolumeMigration` can set its own number of parts with `spec.parallelism`:

```yaml
kind: LocalVolumeMigration
spec:
  claims: [data-db-0]
  targetNode: node-b
  parallelism: 4
```

What a part is depends on the pool:

| Pool of the volume | What one part is |
|---|---|
| A [thin pool](thin-lvm.md#volumes-that-move) | One more range of the snapshot. |
| A directory pool | One more rsync on both nodes, which copies its share of the files. |

For a volume of a directory pool:

- The node with the data makes a list of the files of the volume and divides it into shares.
  It makes the list once per copy in parts. To make it, the node reads the names of all files
  of the volume before the first byte is sent.
- Only the large copies are made in parts:
  - the copy of a volume that follows its pod, when the copy starts empty;
  - the first copy of a [migration](migration.md), when the copy starts empty;
  - the pass of a migration that compares the contents of the files.
- The passes after them are one rsync over the whole volume, the same as with one part.

Both nodes need an agent that can copy in parts. If the agent on either node is older, the
volume is copied as one stream.

### Compression

- The agent on the node with the data compresses the data with zstd. rsync itself sends the
  files uncompressed.
- The default level, `1`, is the fastest regular level of zstd. A higher level makes the data
  smaller and the copy slower.
- The levels from `-1` to `-7` are faster than level `1` and compress less.
- If the CPU of a node is slower than its network, the copy is faster with a negative
  `transfer.compressionLevel` or with `transfer.compression: none`.

```yaml
transfer:
  compression: zstd
  compressionLevel: -3
```

To see how much compression saves, compare two metrics on the receiving node:

| Metric | Meaning |
|---|---|
| `local_path_csi_transfer_uncompressed_bytes_total` | Bytes that rsync sent to the node for the volume. |
| `local_path_csi_transfer_compressed_bytes_total` | Bytes that crossed the network to the node for the volume. |

```
local_path_csi_transfer_uncompressed_bytes_total{node="node-b",persistentvolume="pvc-0a1b..."} 3500
local_path_csi_transfer_compressed_bytes_total{node="node-b",persistentvolume="pvc-0a1b..."} 1000
```

## Security

### Connections between agents

The agents talk to each other directly, over TLS between two agent pods:

- Each agent creates a key when it starts.
- Each agent publishes its address and its certificate in the status of its `LocalPathNode`.
- Each side checks the other side against the certificate in the `LocalPathNode` of that
  side. A client whose certificate does not belong to an agent cannot complete the TLS
  handshake.
- The agent with the data sends a volume only to the node that the `LocalPathVolume` names in
  `spec.node`, and only while the volume is neither attached nor mounted.

```yaml
kind: LocalPathNode
metadata:
  name: node-a
status:
  transferAddress: 10.244.1.7:9754
  transferCertificate: |
    -----BEGIN CERTIFICATE-----
    ...
```

### Admission policies

Because of these checks, the agents trust the `LocalPathNode` and `LocalPathVolume` objects.
All agents share one service account, so RBAC alone would let any agent write the objects of
every node.

The chart installs ValidatingAdmissionPolicies that limit each agent to its own node. The
value `admissionPolicy.enabled` turns them on, and it is `true` by default. The policies
identify the node by the node name that the API server puts into the token of the agent pod.

With the policies, an agent:

- writes only the `LocalPathNode` of its own node;
- writes only the volumes that are on its node or are being moved to it;
- never changes these fields of a volume:
  - `spec`, which says where the volume must be;
  - `status.node`, which says where the data is;
  - `status.attachedNode`, which says which node uses the volume.

So an attacker who controls one agent cannot do these things:

- pretend to be the agent of another node;
- make the driver move the volumes of other nodes to its node;
- approve a volume that this agent restored from a directory;
- restore a volume without the mark that makes the volume wait for approval.

See [Volumes that come back](volume-lifecycle.md#volumes-that-come-back).

### The controller and Node objects

The controller patches Node objects to put the labels of volumes on them. One more policy
limits the controller: in a Node, the controller can change only the labels with the prefix
`volume.local-path-csi.domik.fi/`.
