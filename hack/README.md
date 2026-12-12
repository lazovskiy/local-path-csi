# One-off scripts

## convert-pv.sh: PersistentVolumes of an earlier version

Until the pod webhook was dropped, a PersistentVolume of the driver named either the node of
its volume (`Pinned`) or any node with storage (`Floating`). Now every PersistentVolume asks
for a node that carries the label of its volume, `volume.<apiGroup>/<volume name>`, and the
controller decides which nodes carry it. The node affinity of a PersistentVolume cannot be
changed, so a PersistentVolume created by the earlier version has to be created again.

Until it is converted, such a volume works as it did, with two exceptions:

- a `Floating` volume no longer prefers the node with its data: its pod may be scheduled to
  any node, and the volume follows it there;
- a `LocalVolumeMigration` refuses the volume.

### What the script does

For each PersistentVolume it is given:

1. Skips it if it belongs to another driver or is converted already.
2. Checks that the node with the data carries the label of the volume: the new controller has
   to be running before anything is converted.
3. Checks that the volume is not attached to a node. A volume in use is not converted: stop the
   pods of its claim first.
4. Saves the manifest to `SAVE_DIR` (`./converted-pv` by default): `<name>.json` as it was,
   `<name>.new.json` as it is created.
5. Sets the reclaim policy to `Retain`, deletes the PersistentVolume, removes its finalizers,
   and creates it again with the new node affinity, the same claim and the reclaim policy it
   had before.
6. Waits until the claim is `Bound` again. The claim is `Lost` for a few seconds in between.

The data is not touched: the LocalPathVolume and the directory stay as they are.

A run that was interrupted is finished by running the script again with the same `SAVE_DIR`:
it finds the saved manifest and creates the PersistentVolume from it.

### Usage

The script needs `kubectl` with access to the cluster and `jq`.

```sh
# What is left to convert.
hack/convert-pv.sh --list

# Stop the pods of a claim, convert its volume, start the pods again.
kubectl -n shop scale statefulset db --replicas=0
hack/convert-pv.sh pvc-0a1b2c3d-...
kubectl -n shop scale statefulset db --replicas=1

# Or everything at once: volumes in use are reported and left alone.
hack/convert-pv.sh --all
```

If the chart was installed with another `driverName` or `apiGroup`, pass them as `DRIVER_NAME`
and `API_GROUP`.

Keep `SAVE_DIR` until every claim is `Bound` and its pods run.
