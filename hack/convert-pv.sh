#!/usr/bin/env bash
# Converts PersistentVolumes created by an earlier version of the driver to the node affinity
# of this one: a node that carries the label of the volume. See hack/README.md.
#
#   hack/convert-pv.sh --list            # the PersistentVolumes still to convert
#   hack/convert-pv.sh pvc-1234 pvc-5678 # convert these
#   hack/convert-pv.sh --all             # convert every one that is not in use
#
# Env: DRIVER_NAME and API_GROUP (as the chart was installed with), SAVE_DIR (where the manifests
# are kept, default ./converted-pv), TIMEOUT (seconds to wait for a claim to be bound, default 120).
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

# The PersistentVolumes of the driver whose node affinity is not the label of the volume.
legacy() {
  kubectl get pv -o json | jq -r --arg driver "$DRIVER_NAME" --arg prefix "volume.$API_GROUP/" '
    .items[]
    | select(.spec.csi.driver == $driver)
    | select([.spec.nodeAffinity.required.nodeSelectorTerms[]?.matchExpressions[]?.key]
             != [$prefix + .metadata.name])
    | .metadata.name'
}

# exists <pv>: whether the cluster has the PersistentVolume.
exists() { kubectl get pv "$1" -o name >/dev/null 2>&1; }

# create <pv>: creates the PersistentVolume from its new manifest and waits for its claim.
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

# remove <pv>: deletes the PersistentVolume, which keeps its data, and waits until it is gone.
remove() {
  local name="$1"
  kubectl delete pv "$name" --wait=false >/dev/null
  # The protection of a volume in use and the finalizers of the sidecars: none of them has
  # anything left to do for an object that is created again at once.
  kubectl patch pv "$name" --type=merge -p '{"metadata":{"finalizers":null}}' >/dev/null 2>&1 || true
  kubectl wait --for=delete "pv/$name" --timeout=60s >/dev/null || die "$name: is not deleted after 60s"
}

convert() {
  local name="$1" saved="$SAVE_DIR/$1.json" new="$SAVE_DIR/$1.new.json" pv label node attached
  label="$(label_of "$name")"

  # A run that was interrupted: the manifest is kept, the object is gone or on its way out.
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

  # The new controller keeps the label on the node with the data. Without it the pod of the
  # converted volume could be scheduled nowhere.
  node="$(kubectl get "localpathvolumes.$API_GROUP" "$name" -o json | jq -r '.status.node // .spec.node')" \
    || die "$name: no LocalPathVolume of this name"
  [ "$(kubectl get node "$node" -o json | jq -r --arg label "$label" '.metadata.labels[$label] // empty')" = true ] \
    || die "$name: node $node does not carry label $label: upgrade the driver first"

  # A volume in use is left alone: its claim is Lost for a moment, and the attachment names
  # the object that is replaced.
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

  # With `Delete` the provisioner would remove the data of a PersistentVolume that is deleted.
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
  # One volume that cannot be converted now does not stop the others. Not `( ... ) || ...`:
  # there a step that fails would not stop the conversion of its volume.
  set +e
  (set -e; convert "$name")
  status=$?
  set -e
  [ "$status" -eq 0 ] || failed=1
done
exit "$failed"
