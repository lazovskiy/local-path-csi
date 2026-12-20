# Floating volumes

A StorageClass sets whether its volumes stay on their node or follow their pod. This page
explains when a `Floating` volume leaves its node, how it moves and how the move is secured. For
the values mentioned here, see the [chart README](../chart/README.md#values).

## Pinned and Floating

| | `mobility: Pinned` (default) | `mobility: Floating` |
|---|---|---|
| A new pod is scheduled to | the node with the data | the node with the data, while a pod can be scheduled there |
| The node with the data is cordoned, or the pod cannot be scheduled there | the pod waits for the node | the pod goes to another storage node with room; the volume is copied there, then the pod starts |
| `kubectl drain` | copies nothing | moves the data together with the pods |

## Where a pod is scheduled

The PersistentVolume of a volume, `Pinned` or `Floating`, asks for a node that carries the label
of the volume, `volume.local-path-csi.domik.fi/<pv>=true`. The controller decides which nodes
carry it: see [Node labels of volumes](architecture.md#node-labels-of-volumes). As a rule only
the node with the data does. A pod that is created again returns there, and nothing is copied.

The controller lets a `Floating` volume go to other nodes in two cases:

- **The node with the data is cordoned**, by `kubectl cordon` or `kubectl drain`. The volume is
  let go at once, while its pod still runs.
- **A pod cannot be scheduled to the node with the data**: the node has no CPU or memory left for
  the pod, has a taint the pod does not tolerate, or is excluded by an affinity rule of the pod.
  The controller learns it from the pod, which the scheduler marks as `Unschedulable`, so the
  volume is let go a moment after the pod is created. The volume must not be attached to a node.

A volume that is let go gets its label on the other nodes that can take it. The scheduler picks
one of them for the pod, the volume moves there as described [below](#how-a-move-works), and the
label stays on the new node alone. If the node is uncordoned, or the pod that waited is deleted,
before a pod took the volume elsewhere, the label is taken off the other nodes again.

The event `VolumeReleased` on the `LocalPathVolume` and its claim names the reason and the nodes.

A volume is not let go while it is `Pinned`, not `Ready`, being deleted, on its way to another
node, copied by a [migration](migration.md), waiting for approval after it was restored, or while
the agent of its node does not report.

### Which nodes a volume may go to

A node gets the label of a volume that is let go when:

- the node is open for scheduling;
- its agent reports and can be asked for copies;
- the pool of the volume on the node has room for the volume.

No node is offered to more volumes than it has room for. The volumes take their turn: first the
ones that were offered nodes before, then the rest by name. Each takes its size off the room of
every node it is offered. A volume that finds no node with room keeps its label on its own node
alone, and its pod waits in `Pending`. It is offered a node when room appears there. So when you
drain a node whose volumes do not all fit on the other nodes, the volumes leave it a few at a time.

The volumes that one pod mounts go together: they are offered only the nodes with room for all
of them.

### How the controller tells which volume a pod waits for

The controller watches the pods of the cluster that mount PersistentVolumeClaims. A pod waits
for a volume when both are true:

- The scheduler has found no node for the pod: its condition `PodScheduled` is `False` with the
  reason `Unschedulable`. A pod that is held back by a scheduling gate does not count.
- One of the claims of the pod is bound to the PersistentVolume of the volume.

Only the `Floating` volumes that the pod mounts are let go. The other volumes of the namespace
stay where they are, and a pod that waits for a `Pinned` volume lets nothing go.

What follows from this:

- The controller does not look at why the pod cannot be scheduled. A pod that fits on no node
  at all lets its `Floating` volumes go as well. Their labels stay on the other nodes until the
  pod is scheduled or deleted, and the volumes go nowhere without a pod.
- Once the pod is bound to a node, the label of the volume stays on that node and is taken off
  the other nodes it was offered.
- If you delete a pod that waits, its volumes get their labels back on their own nodes alone.

## What you see during a move

- The pod is down while the copy runs. A gigabit link copies about 100 MiB per second. Nothing is
  copied in advance.
- The pod shows `ContainerCreating`. Every two minutes the kubelet reports "timed out waiting for
  external-attacher". This is expected.
- Progress is reported in the `VolumeMoving` events of the pod, its claim and the
  `LocalPathVolume`, and in the status of the `LocalCSIAgentOperation` that asks for the copy:
  `kubectl get localcsiagentoperations -l local-path-csi.domik.fi/volume=<pv>`.
- If you delete the pod, or it is scheduled elsewhere during the move, the move is cancelled. The
  volume stays where it was, and the unfinished copy is removed.
- If the node that holds the data is down, a pod on another node waits. No data is lost, and
  nothing needs to be cleaned up when the node returns.
- While a volume moves, it takes space in the pools of both nodes until it is handed over.

## How a move works

The steps below are those of a directory pool. In a thin pool of LVM steps 4, 5 and 8 differ: the
volume travels as blocks, see [Pools on thin LVM](thin-lvm.md#volumes-that-move).

A move happens during the attach of the volume, the same way as for network disks:

1. The old pod is gone, and its node has released the volume.
2. The scheduler picks a new node for the pod, among the nodes that carry the label of the
   volume.
3. The controller sends the volume to the new node: it sets `spec.node` of the `LocalPathVolume`,
   and asks the agent there for the copy with a `LocalCSIAgentOperation` of type `Sync`. An agent
   of an older version is not asked: the volume waits until it is upgraded.
4. The agent of the new node copies the data into `incoming/` with rsync. The copy keeps numeric
   owners, hard links, ACLs, extended attributes and sparse files.
5. The agent repeats rsync passes until a pass finds nothing left to transfer. Then it flushes the
   filesystem and reports the copy complete in the operation. If five passes in a row each find something new, the
   data keeps changing: the attempt fails and is retried after 15 seconds.
6. The controller hands the volume over: it sets `status.node`.
7. The agent turns the copy into the volume and sets its limit. The pod starts.
8. The old node moves its copy to the trash for `transfer.keepSource`. The copy is a way back. If
   the volume returns to this node, the next copy starts from it, so only the changed files
   travel. A changed file is sent whole.

Before it mounts a volume into a pod, the agent reads the `LocalPathVolume` from the API server.
It refuses when the data of the volume is on another node or the volume is being moved, and when
the API server cannot be reached; the kubelet then tries again. A pod on a node the volume is
leaving does not get the volume until the move is cancelled, whatever placed the pod there. The
pool of the volume is taken from the same record.

A pod that names its node (`nodeName`) passes by the scheduler and the labels. If that node cannot
take the volume, the attach is refused with the `VolumeMoveFailed` event. The same happens when a
new volume has taken the room on a node after it was offered to the volume that moves.

The agent reads the generation of the `LocalPathVolume` before the first pass of an attempt. After
the flush it reads the volume again. If the generation has changed, for example because the move
was cancelled, the agent does not report the copy and goes over it again.

### Who drives the move

The move does not depend on a running attach call. One controller replica is the leader: it holds
the Lease `local-path-csi-controller` in the namespace of the driver. The leader drives every
moving volume:

- it hands over a volume whose copy is complete;
- it cancels a move that no pod waits for.

It does this also while the attacher waits between two attempts, or when the controller replica
that the attacher called is gone. The attach call does the same for its own volume. Both write
only if nobody has changed the volume since they read it.

### Why the attach call blocks

`ControllerPublishVolume` blocks for the whole copy. The alternative is to return an error while
the data is moving, but each error is recorded in the VolumeAttachment, and the attach/detach
controller backs off exponentially after every failed attach. Measured on kind with Kubernetes
1.35 and a simulated move:

| Behavior | Result |
|---|---|
| Return an error every few seconds | the pod started 40 seconds after a 90-second move had finished |
| Block until the copy is done | the pod started 2 seconds after a 5-minute move had finished |

That is why the attacher gets a long `--timeout` (`controller.attachTimeout`), and why progress is
reported through events and the volume status, not through the attach error.

When a controller replica is told to stop, it answers the calls that wait. The attacher repeats
them to the replica that is left.

## Transfer settings

- A node receives `transfer.concurrency` volumes at a time. `transfer.bandwidthLimitKiB` limits
  the speed of each copy.
- A volume is copied in `transfer.parallelism` parts at a time; `1` unless set. The parts share
  `transfer.bandwidthLimitKiB`.
  - A volume of a [thin pool](thin-lvm.md#volumes-that-move): each part brings another range
    of the snapshot.
  - A volume of a directory pool: the node with the data lists the files of the volume, and
    each part is one more rsync on both nodes, over its share of the files. Only the bulk comes
    in parts - the copy of a volume that follows its pod and the first copy of a
    [migration](migration.md), when they start empty, and the pass of a migration that compares
    contents. The passes that follow are one rsync over the whole volume, as with one part. The
    files are listed once per such copy, which reads the names of the whole volume before the
    first byte travels.
  - Both nodes need an agent that copies in parts: with an older one on either side the volume
    travels as one stream.
- The agent of the node that holds the data compresses it with zstd. rsync itself sends files
  uncompressed. To see how much compression saves, compare
  `local_path_csi_transfer_uncompressed_bytes_total` and
  `local_path_csi_transfer_compressed_bytes_total` on the receiving node.
- The default level is the fastest regular zstd level. If the CPU of a node is slower than its
  network, a negative `transfer.compressionLevel` or `transfer.compression: none` copies faster.

## Security

The agents talk to each other directly, over TLS between two agent pods:

- Each agent makes a key when it starts.
- Each side checks the other against the certificate in its `LocalPathNode`. A client whose
  certificate does not belong to an agent cannot complete the handshake.
- The agent with the data sends a volume only to the node that the `LocalPathVolume` names, and
  only while the volume is neither attached nor mounted.

So the agents trust the `LocalPathNode` and `LocalPathVolume` objects. All agents share one
service account, so RBAC alone would let any agent write the objects of every node.
ValidatingAdmissionPolicies (`admissionPolicy.enabled`) limit each agent to its own node. They
identify the node by the node name that the API server puts into the token of the pod. With the
policies, an agent:

- writes only the `LocalPathNode` of its own node;
- writes only volumes that are on its node or on their way to it;
- never changes where a volume must be (`spec`), where its data is (`status.node`) or which node
  uses it (`status.attachedNode`).

An agent that was taken over can neither pretend to be another agent nor have the volumes of
other nodes sent to itself. It also cannot approve a volume it restored from a directory, or
restore a volume without the mark that makes it wait for approval. See
[Volumes that come back](volume-lifecycle.md#volumes-that-come-back).

The controller patches Nodes to give them the labels of volumes. Another policy keeps it to
that: of a Node, the controller changes only the labels with the prefix
`volume.local-path-csi.domik.fi/`.
