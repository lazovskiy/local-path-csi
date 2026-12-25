# One-off scripts

## convert-pv.sh: PersistentVolumes of an earlier version

### Why a conversion is needed

Earlier versions of the driver had a pod webhook. In those versions, the node affinity of a
PersistentVolume of the driver named one of two things:

- the node of the volume, for a `Pinned` volume;
- any node with storage, for a `Floating` volume.

This version has no webhook. The node affinity of every PersistentVolume now requires a node
that has the label of the volume, `volume.<apiGroup>/<volume name>`. The controller decides
which nodes have this label.

```yaml
kind: PersistentVolume
metadata:
  name: pvc-0a1b...
spec:
  nodeAffinity:
    required:
      nodeSelectorTerms:
        - matchExpressions:
            - key: volume.local-path-csi.domik.fi/pvc-0a1b...
              operator: In
              values: ["true"]
```

Kubernetes does not allow changing the node affinity of a PersistentVolume. So a
PersistentVolume that the earlier version created must be deleted and created again. The script
does this.

### A volume that is not converted yet

Such a volume works as before, with two exceptions:

- A `Floating` volume no longer prefers the node that has its data. Its pod can be scheduled to
  any node, and the volume follows the pod there.
- A `LocalVolumeMigration` refuses the volume.

### What the script does

The script does these steps for each PersistentVolume that you give it:

1. It skips the PersistentVolume if it belongs to another driver or is already converted.
2. It checks that the node with the data has the label of the volume. The controller of the new
   version writes this label, so the new controller must be running before you convert
   anything.
3. It checks that the volume is not attached to a node. The script does not convert a volume
   that is in use: stop the pods of its claim first.
4. It saves two manifests to `SAVE_DIR` (`./converted-pv` by default):
   - `<name>.json`: the PersistentVolume as it was;
   - `<name>.new.json`: the PersistentVolume as the script creates it.
5. It replaces the PersistentVolume:
   1. sets the reclaim policy to `Retain`;
   2. deletes the PersistentVolume and removes its finalizers;
   3. creates the PersistentVolume again with the new node affinity, the same claim, and the
      reclaim policy that it had before.
6. It waits until the claim is `Bound` again. Between the delete and the create, the claim is
   `Lost` for a few seconds.

The script does not touch the data. The `LocalPathVolume` and the directory stay as they are.

If a run was interrupted, run the script again with the same `SAVE_DIR`. The script finds the
saved manifest and creates the PersistentVolume from it.

### Usage

The script needs `kubectl` with access to the cluster, and `jq`.

List the PersistentVolumes that are not converted yet:

```sh
hack/convert-pv.sh --list
```

Convert one volume. Stop the pods of its claim, convert the volume, and start the pods again:

```sh
kubectl -n shop scale statefulset db --replicas=0
hack/convert-pv.sh pvc-0a1b2c3d-...
kubectl -n shop scale statefulset db --replicas=1
```

```
pvc-0a1b2c3d-...: manifest kept in ./converted-pv/pvc-0a1b2c3d-....json, the new one in ./converted-pv/pvc-0a1b2c3d-....new.json
pvc-0a1b2c3d-...: converted, claim shop/data-db-0 is Bound
```

Or convert everything at once. The script reports the volumes that are in use and does not
change them:

```sh
hack/convert-pv.sh --all
```

```
error: pvc-4e5f6a7b-...: attached to node node-a: stop the pods of its claim first
```

Environment variables:

| Variable | Default | Meaning |
|---|---|---|
| `DRIVER_NAME` | `local-path.csi.domik.fi` | Set it if the chart was installed with another `driverName`. |
| `API_GROUP` | `local-path-csi.domik.fi` | Set it if the chart was installed with another `apiGroup`. |
| `SAVE_DIR` | `./converted-pv` | Where the script saves the manifests. |
| `TIMEOUT` | `120` | How many seconds the script waits for a claim to become `Bound`. |

Keep `SAVE_DIR` until every claim is `Bound` and its pods are running.
