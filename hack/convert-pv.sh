#!/usr/bin/env bash
# Converts PersistentVolumes that an earlier version of the driver created: their node affinity
# becomes the node label of the volume, as this version requires. See hack/README.md.
#
#   hack/convert-pv.sh --list            # print the PersistentVolumes that are not converted yet
#   hack/convert-pv.sh pvc-1234 pvc-5678 # convert these
#   hack/convert-pv.sh --all             # convert all that are not in use
#
# Env: DRIVER_NAME, API_GROUP (the values the chart was installed with), SAVE_DIR (directory for
# the saved manifests, default ./converted-pv), TIMEOUT (seconds to wait for a claim, default 120).
set -Eeuo pipefail

DRIVER_NAME="${DRIVER_NAME:-local-path.csi.domik.fi}"
API_GROUP="${API_GROUP:-local-path-csi.domik.fi}"
SAVE_DIR="${SAVE_DIR:-./converted-pv}"
TIMEOUT="${TIMEOUT:-120}"

say() { echo "$*" >&2; }
die() { say "error: $*"; exit 1; }

for tool in kubectl jq; do
  command -v "$tool" >/dev/null || die "$tool is required"
done

label_of() { echo "volume.$API_GROUP/$1"; }

# legacy: prints the PersistentVolumes of the driver whose node affinity is not the label of the
# volume.
legacy() {
  kubectl get pv -o json | jq -r --arg driver "$DRIVER_NAME" --arg prefix "volume.$API_GROUP/" '
    .items[]
    | select(.spec.csi.driver == $driver)
    | select([.spec.nodeAffinity.required.nodeSelectorTerms[]?.matchExpressions[]?.key]
             != [$prefix + .metadata.name])
    | .metadata.name'
}

# exists <pv>: succeeds when the cluster has the PersistentVolume.
exists() { kubectl get pv "$1" -o name >/dev/null 2>&1; }

# create <pv>: creates the PersistentVolume from its new manifest and waits until its claim is
# Bound.
create() {
  local name="$1" new="$SAVE_DIR/$1.new.json" namespace claim
  kubectl create -f "$new" >/dev/null
  namespace="$(jq -r '.spec.claimRef.namespace // empty' "$new")"
  claim="$(jq -r '.spec.claimRef.name // empty' "$new")"
  if [ -n "$claim" ]; then
    kubectl wait --for=jsonpath='{.status.phase}'=Bound "pvc/$claim" -n "$namespace" --timeout="${TIMEOUT}s" >/dev/null \
      || die "$name: created, but claim $namespace/$claim is not Bound after ${TIMEOUT}s: look at it"
    say "$name: converted, claim $namespace/$claim is Bound"
  else
    say "$name: converted, it is bound to no claim"
  fi
}

# remove <pv>: deletes the PersistentVolume and waits until it is deleted. The data of the
# volume stays.
remove() {
  local name="$1"
  kubectl delete pv "$name" --wait=false >/dev/null
  # Remove the finalizers: the protection of a volume in use and the finalizers of the sidecars.
  # They have nothing to do here, because the object is created again immediately.
  kubectl patch pv "$name" --type=merge -p '{"metadata":{"finalizers":null}}' >/dev/null 2>&1 || true
  kubectl wait --for=delete "pv/$name" --timeout=60s >/dev/null || die "$name: is not deleted after 60s"
}

convert() {
  local name="$1" saved="$SAVE_DIR/$1.json" new="$SAVE_DIR/$1.new.json" pv label node attached
  label="$(label_of "$name")"

  # An earlier run was interrupted: the new manifest is saved, and the object is already deleted
  # or is being deleted. Finish that run.
  if [ -f "$new" ]; then
    if ! exists "$name"; then
      say "$name: found deleted by an earlier run: creating it from $new"
      create "$name"
      return
    fi
    if [ -n "$(kubectl get pv "$name" -o jsonpath='{.metadata.deletionTimestamp}')" ]; then
      say "$name: found being deleted by an earlier run: going on"
      remove "$name"
      create "$name"
      return
    fi
  fi

  pv="$(kubectl get pv "$name" -o json)" || die "$name: no such PersistentVolume"
  [ "$(jq -r '.spec.csi.driver // empty' <<<"$pv")" = "$DRIVER_NAME" ] \
    || { say "$name: not a volume of $DRIVER_NAME: skipped"; return; }
  if [ "$(jq -c '[.spec.nodeAffinity.required.nodeSelectorTerms[]?.matchExpressions[]?.key]' <<<"$pv")" = "[\"$label\"]" ]; then
    say "$name: converted already"
    return
  fi

  # The new controller keeps the label on the node that has the data. Without the label, no node
  # matches the converted PersistentVolume, and its pod cannot be scheduled.
  node="$(kubectl get "localpathvolumes.$API_GROUP" "$name" -o json | jq -r '.status.node // .spec.node')" \
    || die "$name: no LocalPathVolume of this name"
  [ "$(kubectl get node "$node" -o json | jq -r --arg label "$label" '.metadata.labels[$label] // empty')" = true ] \
    || die "$name: node $node does not carry label $label: upgrade the driver first"

  # A volume in use is not converted: during the conversion its claim is Lost for a moment, and
  # its VolumeAttachment names the PersistentVolume that is replaced.
  attached="$(kubectl get volumeattachments -o json \
    | jq -r --arg name "$name" '[.items[] | select(.spec.source.persistentVolumeName == $name) | .spec.nodeName] | join(", ")')"
  [ -z "$attached" ] || die "$name: attached to node $attached: stop the pods of its claim first"

  mkdir -p "$SAVE_DIR"
  echo "$pv" >"$saved"
  jq --arg label "$label" '
    {
      apiVersion: "v1",
      kind: "PersistentVolume",
      metadata: {
        name: .metadata.name,
        labels: (.metadata.labels // {}),
        annotations: (.metadata.annotations // {}),
        finalizers: [(.metadata.finalizers // [])[]
                     | select(startswith("external-attacher/") or . == "kubernetes.io/pv-protection" | not)]
      },
      spec: (.spec
             | .nodeAffinity = {required: {nodeSelectorTerms: [
                 {matchExpressions: [{key: $label, operator: "In", values: ["true"]}]}]}}
             | if .claimRef then .claimRef |= del(.resourceVersion) else . end)
    }' "$saved" >"$new"
  jq -e '.metadata.name and .spec.csi.volumeHandle' "$new" >/dev/null || die "$name: $new is not a PersistentVolume"
  say "$name: manifest kept in $saved, the new one in $new"

  # Set the reclaim policy to Retain first. With `Delete` the provisioner would remove the data
  # when the PersistentVolume is deleted.
  kubectl patch pv "$name" --type=merge -p '{"spec":{"persistentVolumeReclaimPolicy":"Retain"}}' >/dev/null
  [ "$(kubectl get pv "$name" -o jsonpath='{.spec.persistentVolumeReclaimPolicy}')" = Retain ] \
    || die "$name: cannot be made to keep its data: nothing is deleted"
  remove "$name"
  create "$name"
}

case "${1:-}" in
  "" | -h | --help)
    sed -n '2,10p' "$0" | sed 's/^# \{0,1\}//'
    exit 0
    ;;
  --list)
    legacy
    exit 0
    ;;
  --all)
    mapfile -t names < <(legacy)
    ;;
  *)
    names=("$@")
    ;;
esac

failed=0
for name in "${names[@]}"; do
  # A volume that cannot be converted now must not stop the others. `( ... ) || ...` is not used:
  # inside it bash ignores `set -e`, so a failed step would not stop the conversion of its volume.
  set +e
  (set -e; convert "$name")
  status=$?
  set -e
  [ "$status" -eq 0 ] || failed=1
done
exit "$failed"
