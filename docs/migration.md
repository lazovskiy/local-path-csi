# Migration of volumes

A `LocalVolumeMigration` moves volumes and the pods that use them to another node. The data is
copied while the pods run; the pods are stopped only for the last pass of the copy. For how the
migration is built, see the [design](design/migration.md).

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
| `targetNode` | The node to move to. Required. |
| `cutoverTimeout` | How long the pods may take to stop after they are evicted, for example `30s`, `30m`, `1h`. Default `30m`. After that the migration is called back. |

The spec cannot be changed. To change a migration, delete it and create another.

The volumes of a pod move together. If `claims` leaves out a claim of this driver that one of the
pods also uses, the migration is refused and the message names that claim. With `podSelector`,
all selected pods have to run on one node.

## Steps

| Phase | What happens |
|---|---|
| (none) | The controller checks the request. If it cannot be done, the phase is `Failed` and `message` says why. If the volumes are on the target already, the phase is `Succeeded`. |
| `Precopying` | The target copies every volume twice while the pods run. The room for the volumes is taken on the target from now on. When the copies are done, the controller checks that the target is open for scheduling and that the pods may be evicted now (a dry run of the eviction). While they may not, the migration waits, and `message` says why. |
| `CuttingOver` | The volumes are sent to the target: from now on the old node does not mount them. The pods are evicted through the Eviction API, which keeps to PodDisruptionBudgets. When they have stopped, the last pass copies what changed, comparing the contents of every file. Then all volumes are handed over to the target together. |
| `Finishing` | The volumes are on the target. The PersistentVolume of every `Pinned` volume is pointed to the target (see below). Then pods of the volumes that came up on another node are evicted, at most 5 times. |
| `Succeeded` | The target has the volumes. `downtimeSeconds` is the time from the cutover to the handover: how long no node could mount the volumes. The pods need a few more seconds to start. |
| `RollingBack`, `Failed` | The move is called back: the copies on the target are removed, and the volumes stay on their old node. |

While the volumes are sent to the target, the pod webhook binds every new pod of the volumes to
the target node and marks it with the annotation `local-path-csi.domik.fi/migration`. A pod placed
elsewhere would not get its volumes.

## Pinned volumes

The PersistentVolume of a `Pinned` volume names its node, and pods go where it says. After the
handover the controller points it to the target:

- Where the API server lets the node affinity of a PersistentVolume be changed (the feature gate
  `MutablePVNodeAffinity`, alpha and off by default), the PersistentVolume is patched.
- Elsewhere it is replaced by an object of the same name that names the target. It keeps the
  claim, the reclaim policy and the annotations of the old one. The claim shows `Lost` for about
  10 seconds, until Kubernetes binds it to the new object again. The data is not touched:
  before the old object is deleted, its reclaim policy is set to `Retain`.

A new pod of the volume waits in `Pending` until the PersistentVolume names the target. Without
the pod webhook, a new pod goes to the old node and does not get the volume there. When the
PersistentVolume names the target, the controller evicts that pod, and it starts on the target.

## What is refused

The migration fails at once, before anything is copied, when:

- a pod of the volumes has no controller, belongs to a Job, or belongs to a DaemonSet: nothing
  would start it again on the target;
- the pods run on more than one node;
- a claim does not exist, is not bound, or is not a volume of this driver;
- a volume is not ready, is being deleted, is on its way to another node, is migrated by another
  migration, or was brought back from its directory and waits for approval;
- a volume is `Floating` and the pod webhook is off or does not see the namespace
  (`webhook.excludeNamespaces`): nothing would keep a new pod off the old node;
- the agent of the target or of the old node does not report, or runs an older version;
- the pool of a volume on the target is not ready or has no room for the volumes.

## When the move is called back

- The pods have not stopped within `cutoverTimeout`.
- The agent of the target stops reporting before the handover.
- A claim or a volume of the migration is deleted before the handover.
- You delete the `LocalVolumeMigration` before the handover.

The pods that the webhook bound to the target for the migration are evicted. Their controller
starts them again, and they go to the node with the data.

Once one volume of a migration is handed over, there is no way back. If you delete the migration
then, the controller hands over its other volumes as well: the volumes of a pod are never split
between two nodes.

## Permissions

The chart adds the right to create and delete `LocalVolumeMigration` objects to the roles `admin`
and `edit` of the cluster, and the right to read them to `view`.
