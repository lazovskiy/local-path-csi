# Known issues

## Two concurrent calls can overcommit a pool

The controller checks the free space of a pool and records the volume under a lock inside its own
process. csi-provisioner, csi-attacher and csi-resizer elect their leaders independently. So with
`controller.replicas` above 1, two replicas can handle two calls for the same pool: for example,
one creates a volume while the other resizes a volume or moves one in. Both pass the check.

This needs two such calls for one pool within milliseconds, and a pool that is nearly full. The
pool is then overcommitted by the size of one volume. The agent does not check the total.

With `controller.replicas: 1`, this can happen only during a rollout, while the old pod and the
new pod run side by side.

## A wrong node clock counts right after the controller starts

The first report that the controller sees from a node is as old as the time in the report says.
See [Agent heartbeat](architecture.md#agent-heartbeat).

- If the clock of a node is more than `controller.agentTimeoutSeconds` behind, the controller
  treats the node as dead until its agent reports again, within 30 seconds. No volume is created
  on the node meanwhile.
- If the clock of a node is ahead and its agent died before the controller started, the
  controller treats the node as alive for up to `controller.agentTimeoutSeconds` after it starts.

## Every volume is a label on its node

A node carries a label for each volume whose pods may be scheduled to it. See
[Node labels of volumes](architecture.md#node-labels-of-volumes). This suits tens of volumes on a
node. With thousands, the Node objects grow large, and every change of a label wakes the pods
that wait in the scheduler.

## A `Floating` volume may stay on a node its pod cannot use

A `Floating` volume leaves its node when the node is cordoned. When a pod cannot be scheduled
there for another reason, the controller goes by the event of the scheduler. See
[Where a pod is scheduled](floating-volumes.md#where-a-pod-is-scheduled).

- If the event is lost, the pod waits. Cordon the node to move the volume.
- The cluster autoscaler does not see that a new node would suit the pod: the node would get the
  label of the volume only after it joined.
- A drain of a node whose `Floating` volumes do not all fit on the other nodes moves them a few at
  a time. The pods of the rest wait in `Pending` until there is room.

## A volume restored by v0.1.1 or earlier can be `Lost` after its first move

Up to v0.1.1 a volume [restored from its directory](volume-lifecycle.md#approve-a-restored-volume)
had no `status.node`. When a pod took such a `Floating` volume to another node, the controller
treated that node as the one with the data. Nothing was copied. The agent of the new node found no
directory and set the volume to `Lost`. The data stays on the node the volume came from.

Later versions set `status.node` when the volume is approved, and before the first move of a volume
that was approved earlier. A volume that is already `Lost` is not repaired: the controller cannot
tell which node has its data. Such a volume has an empty `status.node`:

```sh
kubectl get localpathvolume \
  -o custom-columns=NAME:.metadata.name,PHASE:.status.phase,SENT_TO:.spec.node,DATA:.status.node
```

To repair it:

1. Stop the pods that use the volume, and wait until `status.attachedNode` of the volume is empty.
2. Find the node that has the directory `volumes/<pv>` in the pool.
3. Record that node:

   ```sh
   kubectl patch localpathvolume <pv> --subresource=status --type=merge \
     -p '{"status":{"node":"<node>"}}'
   ```

4. Start the pods again. If they run on another node, the volume moves there with its data.
