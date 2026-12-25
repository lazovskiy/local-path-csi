# Known issues

## Two concurrent calls can overcommit a pool

When the controller creates, resizes or moves a volume, it checks the free space of the pool
and records the volume. It does both under a lock, but the lock exists only inside one
controller process.

csi-provisioner, csi-attacher and csi-resizer each elect their own leader. So with
`controller.replicas` above 1, two replicas can handle two calls for the same pool at the same
time. For example:

1. Replica 1 creates a volume in pool `default` on `node-a`.
2. At the same moment replica 2 resizes another volume in that pool, or moves a volume into it.
3. Both replicas see enough free space, and both calls pass the check.

For this to happen, both conditions must be true:

- The two calls for one pool arrive within milliseconds of each other.
- The pool is nearly full.

The result: the pool is overcommitted by the size of one volume. The agent does not check the
total size of the volumes in a pool.

```yaml
controller:
  replicas: 1
```

With `controller.replicas: 1` this can happen only during a rollout, while the old pod and the
new pod of the controller run at the same time.

## A wrong node clock counts right after the controller starts

Normally the controller measures the age of an agent report with its own clock. The first
report that the controller sees from a node is different: the controller takes its age from
the time that the agent wrote into the report. See
[Agent heartbeat](architecture.md#agent-heartbeat).

```yaml
kind: LocalPathNode
metadata:
  name: node-a
status:
  reportedAt: "2026-01-15T10:00:00Z"   # written with the clock of the node
```

So a wrong clock on a node has an effect right after the controller starts:

| Clock of the node | What the controller does |
|---|---|
| More than `controller.agentTimeoutSeconds` behind | Treats the node as dead until its agent reports again. The agent reports within 30 seconds. During this time no volume is created on the node. |
| Ahead, and the agent died before the controller started | Treats the node as alive for up to `controller.agentTimeoutSeconds` after the controller starts. |

## Every volume is a label on its node

A node has one label for each volume whose pods may be scheduled to it. See
[Node labels of volumes](architecture.md#node-labels-of-volumes).

```yaml
kind: Node
metadata:
  name: node-a
  labels:
    volume.local-path-csi.domik.fi/pvc-0a1b...: "true"
    volume.local-path-csi.domik.fi/pvc-7c2d...: "true"
```

This works well with tens of volumes on a node. With thousands of volumes there are two
problems:

- The Node objects become large.
- Every change of a label makes the scheduler try again all the pods that wait in its queue.

## A `Floating` volume moves only to a node that has room for it now

The controller releases a `Floating` volume from its node in two cases:

- The node is cordoned.
- A pod that mounts the volume cannot be scheduled to the node.

The controller then puts the label of the volume on the other nodes that have enough space for
it now. The scheduler picks one of them for the pod. See
[Where a pod is scheduled](floating-volumes.md#where-a-pod-is-scheduled).

This has two consequences:

- **The cluster autoscaler does not add a node for the pod.** The autoscaler does not see that
  a new node would suit the pod, because a node gets the label of the volume only after it has
  joined the cluster.
- **A drain can leave pods in `Pending`.** If the `Floating` volumes of a drained node do not
  all fit on the other nodes, the drain moves them a few at a time. The pods of the other
  volumes wait in `Pending` until there is enough space.

## A volume restored by v0.1.1 or earlier can be `Lost` after its first move

### What went wrong

Up to v0.1.1, a volume that was
[restored from its directory](volume-lifecycle.md#approve-a-restored-volume) had no
`status.node`. `status.node` is the node that holds the data. For a `Floating` volume this led
to data that the cluster could not find:

1. A pod took the volume to another node.
2. The controller treated that new node as the node with the data. It copied nothing.
3. The agent of the new node found no directory and set the volume to `Lost`.
4. The data stayed on the node where the volume was before.

### What later versions do

Later versions set `status.node` in two places:

- when an administrator approves the restored volume;
- before the first move, for a volume that was approved by an earlier version.

A volume that is already `Lost` is not repaired automatically, because the controller cannot
know which node has its data.

### Find such volumes

Such a volume is `Lost` and has an empty `status.node`:

```sh
kubectl get localpathvolume \
  -o custom-columns=NAME:.metadata.name,PHASE:.status.phase,SPEC_NODE:.spec.node,DATA_NODE:.status.node
```

```
NAME          PHASE   SPEC_NODE   DATA_NODE
pvc-0a1b...   Lost    node-b      <none>
```

```yaml
kind: LocalPathVolume
metadata:
  name: pvc-0a1b...
spec:
  node: node-b                      # the node that the pod took the volume to
status:                             # there is no status.node
  phase: Lost
  message: the directory of the volume is gone from node node-b
```

### Repair

1. Stop the pods that use the volume. Wait until `status.attachedNode` of the volume is empty:

   ```sh
   kubectl get localpathvolume <pv> -o jsonpath='{.status.attachedNode}'
   ```

2. Find the node that has the directory `volumes/<pv>` in the pool.
3. Record that node in `status.node`:

   ```sh
   kubectl patch localpathvolume <pv> --subresource=status --type=merge \
     -p '{"status":{"node":"<node>"}}'
   ```

4. Start the pods again. If they run on another node, the volume moves there with its data.
