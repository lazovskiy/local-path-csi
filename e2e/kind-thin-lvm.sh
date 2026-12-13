#!/usr/bin/env bash
# End-to-end test of a pool that is a thin pool of LVM, on a kind cluster: one worker, its volume
# group on a loop device, the chart installed with plain helm.
#
#   e2e/kind-thin-lvm.sh             # build the image, create the cluster, test, delete the cluster
#   KEEP=1 e2e/kind-thin-lvm.sh      # leave the cluster for a look around (kubeconfig path is printed)
#   DEBUG=1 e2e/kind-thin-lvm.sh     # print objects, logs and events when a check fails
#
# The nodes of kind share the kernel of the host: the volume group is one of the host, named
# after the node of the test and removed at the end. The kernel needs the thin-provisioning
# target: the script loads dm_thin_pool when it is not there, which takes root.
#
# Env: BUILDER (buildx builder for the image), PREBUILT (test this image instead of building one: a local
# image or a reference to pull), KIND_IMAGE (node image, selects the Kubernetes version).
set -Eeuo pipefail

cd "$(dirname "$0")/.."
CLUSTER=local-path-csi-thin
IMAGE=local-path-csi:e2e
WORK="$(mktemp -d -t local-path-csi-thin.XXXXXX)"
export KUBECONFIG="$WORK/kubeconfig"
NODE="$CLUSTER-worker"
# The chart is given "vg-{node}": the agent puts the name of its node there.
GROUP="vg-$NODE"
HELPER=docker.io/library/alpine:3.22
# What the agent tells every command of LVM: a container has no udev.
LVM_CONFIG='activation{udev_sync=0 udev_rules=0 monitoring=0} backup{backup=0 archive=0}'
LOOP=
FAILED=0

# lvm_of_image <command> <arguments...>: LVM of the image of the driver, on the devices of the host.
# It warns of what a container of its own lacks - the device nodes that an earlier one made, a
# place for backups of the metadata: that goes to a file, shown when a command fails.
lvm_of_image() {
  local command="$1"; shift
  docker run --rm --privileged --user 0 --entrypoint /sbin/lvm "$IMAGE" "$command" --config "$LVM_CONFIG" "$@" 2>>"$WORK/lvm.log" \
    || { tail -20 "$WORK/lvm.log" >&2; return 1; }
}

cleanup() {
  if [ "${KEEP:-0}" = 1 ]; then
    echo "cluster kept: export KUBECONFIG=$KUBECONFIG; delete with: kind delete cluster --name $CLUSTER"
    echo "then: volume group $GROUP on $LOOP is to be removed by hand (vgremove -ff $GROUP; losetup -d $LOOP)"
    return
  fi
  # The filesystems of the volumes are mounted in the node: they go with it, and the group can be let go.
  kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true
  if [ -n "$LOOP" ]; then
    lvm_of_image vgchange -an "$GROUP" >/dev/null 2>&1 || true
    lvm_of_image vgremove -ff "$GROUP" >/dev/null 2>&1 || true
    docker run --rm --privileged "$HELPER" losetup -d "$LOOP" >/dev/null 2>&1 || true
  fi
  rm -rf "$WORK"
}
trap cleanup EXIT

pass() { echo "PASS  $*"; }
fail() { echo "FAIL  $*"; FAILED=1; }
# check <description> <command...>: the command must succeed.
check() { local what="$1"; shift; if "$@" >/dev/null 2>&1; then pass "$what"; else fail "$what"; fi; }
# eventually <seconds> <command...>: retries the command until it succeeds.
eventually() { local n="$1"; shift; for _ in $(seq "$n"); do "$@" >/dev/null 2>&1 && return 0; sleep 1; done; return 1; }
node_sh() { docker exec "$NODE" sh -c "$1"; }
pod_sh() { kubectl exec "$1" -- sh -c "$2"; }
# jp <jsonpath> <kubectl get arguments...>
jp() { local path="$1"; shift; kubectl get "$@" -o "jsonpath=$path"; }
# is <operator> <expected> <command...>: compares the output of the command, run anew on every
# retry of `eventually`.
is() { local operator="$1" expected="$2"; shift 2; test "$("$@" 2>/dev/null)" "$operator" "$expected"; }
# gone <kubectl get arguments...>: the object does not exist.
gone() { ! kubectl get "$@" >/dev/null 2>&1; }
# agent_lvm <command> <arguments...>: LVM in the container of the agent.
agent_lvm() {
  local command="$1"; shift
  kubectl -n local-path-csi exec daemonset/local-path-csi-agent -c local-path-csi -- /sbin/lvm "$command" --config "$LVM_CONFIG" "$@"
}
# lvs <fields> [<logical volume>]: what LVM of the agent says of the group, or of one volume of
# it: the fields of a volume one after another, a line per volume.
lvs() { agent_lvm lvs --noheadings --units b --nosuffix -o "$1" "$GROUP${2:+/$2}" 2>/dev/null | tr -d ' '; }
# mounted <pod> <pattern...>: the filesystem and the mount options of the volume in the pod, as
# "<filesystem> <options>", match every pattern.
mounted() {
  local line pattern
  line="$(pod_sh "$1" "awk '\$2 == \"/data\" {print \$3, \$4}' /proc/mounts")"
  shift
  for pattern in "$@"; do grep -Eq -- "$pattern" <<<"$line" || return 1; done
}
# megabytes <pod>: the size of the filesystem of the volume as the pod sees it. The name of the
# device is long, and df puts the figures on a line of their own.
megabytes() { pod_sh "$1" "df -m /data | tail -1 | awk '{print \$(NF - 4)}'"; }
# pod <name> <claim> [<extra fields of the volume>]: a pod of another user than root with the claim at /data.
pod() {
  kubectl apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: $1}
spec:
  terminationGracePeriodSeconds: 1
  securityContext: {runAsUser: 1000, runAsGroup: 1000, fsGroup: 2000}
  containers:
    - {name: app, image: "busybox:1.37", command: [sleep, infinity], volumeMounts: [{name: data, mountPath: /data}]}
  volumes: [{name: data, persistentVolumeClaim: {claimName: $2${3:+, $3}}}]
YAML
}
# claim <name> <storage class> <size>
claim() {
  kubectl apply -f - >/dev/null <<YAML
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: $1}
spec: {accessModes: [ReadWriteOnce], storageClassName: $2, resources: {requests: {storage: $3}}}
YAML
}
running() { kubectl wait "pod/$1" --for=condition=Ready --timeout=240s; }

if ! grep -q '^dm_thin_pool ' /proc/modules; then
  sudo modprobe dm_thin_pool || { echo "the kernel has no dm_thin_pool module: modprobe dm_thin_pool failed" >&2; exit 1; }
fi

echo "== image"
if [ -n "${PREBUILT:-}" ]; then
  docker image inspect "$PREBUILT" >/dev/null 2>&1 || docker pull -q "$PREBUILT" >/dev/null
  docker tag "$PREBUILT" "$IMAGE"
else
  docker buildx build ${BUILDER:+--builder "$BUILDER"} --provenance=false --sbom=false -t "$IMAGE" --load . >"$WORK/build.log" 2>&1 \
    || { tail -30 "$WORK/build.log"; exit 1; }
fi

echo "== volume group"
mkdir "$WORK/disks"
# Before the node is there: a node of kind gets the devices that the host has when it starts.
LOOP="$(docker run --rm --privileged -v "$WORK/disks:/disks" "$HELPER" sh -ec '
  truncate -s 4G /disks/thin.img
  loop="$(losetup -f)"
  # A loop device allocated after the container started has no node in its /dev.
  [ -b "$loop" ] || mknod "$loop" b 7 "${loop#/dev/loop}"
  losetup "$loop" /disks/thin.img
  echo "$loop"')"
# The administrator makes the group and the thin pool: here with LVM of the image, a node of kind has none.
# Up to three times: in CI the same lvcreate of e2e/thin-lvm.sh once failed with "Unable to
# deactivate pool metadata spare LV" and passed in the runs after it. lvm_of_image shows what
# LVM said of a failure.
PREPARED=
for _ in 1 2 3; do
  if lvm_of_image vgcreate -qq "$GROUP" "$LOOP" && lvm_of_image lvcreate -qq --type thin-pool --zero y -L 3G -n pool "$GROUP"; then
    PREPARED=1
    break
  fi
  lvm_of_image vgchange -an "$GROUP" >/dev/null 2>&1 || true
  lvm_of_image vgremove -ff "$GROUP" >/dev/null 2>&1 || true
  lvm_of_image pvremove -ff "$LOOP" >/dev/null 2>&1 || true
done
[ -n "$PREPARED" ] || { echo "volume group $GROUP could not be prepared" >&2; exit 1; }
# A logical volume that is not of the driver: it is not to be touched.
lvm_of_image lvcreate -qq -V 8M -T "$GROUP/pool" -n keep-me
echo "group $GROUP on $LOOP, $(lvm_of_image version 2>/dev/null | head -1 | xargs)"

echo "== cluster"
cat >"$WORK/kind.yaml" <<YAML
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
  - role: control-plane
  - role: worker
YAML
kind create cluster --name "$CLUSTER" --config "$WORK/kind.yaml" ${KIND_IMAGE:+--image "$KIND_IMAGE"} --wait 120s >"$WORK/kind.log" 2>&1 \
  || { cat "$WORK/kind.log"; exit 1; }
kind load docker-image "$IMAGE" --name "$CLUSTER" >/dev/null 2>&1
kubectl label node "$NODE" local-path-csi.domik.fi/storage= >/dev/null
echo "kubernetes $(kubectl version -o json | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["serverVersion"]["gitVersion"])'), kernel $(uname -r)"

echo "== install"
cat >"$WORK/values.yaml" <<YAML
image: {repository: local-path-csi, tag: e2e, pullPolicy: Never}
pools:
  - {name: thin, backend: thinLvm, volumeGroup: "vg-{node}", thinPool: pool}
  - {name: nowhere, backend: thinLvm, volumeGroup: "vg-{node}", thinPool: no-such-pool}
storageClasses:
  - {name: thin, pool: thin}
  - {name: thin-xfs, pool: thin, fsType: xfs, mountOptions: [noatime]}
  - {name: thin-kept, pool: thin, fsType: xfs, mountOptions: [noatime], deleteGracePeriod: 1h}
  - {name: thin-floating, pool: thin, mobility: Floating}
  - {name: thin-nodiscard, pool: thin, mountOptions: [nodiscard]}
controller:
  nodeSelector: {node-role.kubernetes.io/control-plane: ""}
  tolerations: [{operator: Exists}]
YAML
helm install local-path-csi chart --namespace local-path-csi --create-namespace -f "$WORK/values.yaml" >/dev/null
kubectl -n local-path-csi rollout status deployment/local-path-csi-controller --timeout=240s >/dev/null
kubectl -n local-path-csi rollout status daemonset/local-path-csi-agent --timeout=240s >/dev/null

echo "== pool"
pool_field() { jp "{.status.pools[?(@.name==\"$1\")].$2}" localpathnode "$NODE"; }
check "the thin pool of the group named after the node is Ready" eventually 60 is = Ready pool_field thin state
check "it is reported as a thin pool of LVM, with its place in the group" is = "ThinLvm $GROUP/pool" sh -c "echo \$(kubectl get localpathnode $NODE -o jsonpath='{.status.pools[?(@.name==\"thin\")].backend} {.status.pools[?(@.name==\"thin\")].path}')"
check "volumes may add up to its size" is = 3221225472 pool_field thin allocatableBytes
check "a thin pool that is not in the group is Missing" is = Missing pool_field nowhere state
# metric <series>: the value of a series of the agent, read from its metrics page through the API server.
metric() {
  local pod
  pod="$(kubectl -n local-path-csi get pods -l app.kubernetes.io/component=agent -o jsonpath='{.items[0].metadata.name}')"
  kubectl get --raw "/api/v1/namespaces/local-path-csi/pods/$pod:9753/proxy/metrics" | awk -v series="$1" 'index($0, series " ") == 1 {print $2}'
}
check "the agent exports the pool as ready" is = 1 metric "local_path_csi_pool_ready{node=\"$NODE\",pool=\"thin\",state=\"Ready\"}"
check "and the one that is not there as not" is = 0 metric "local_path_csi_pool_ready{node=\"$NODE\",pool=\"nowhere\",state=\"Missing\"}"
check "the message of the container is not written to the devices of the node" node_sh 'test ! -e /dev/termination-log'

echo "== volume on ext4"
claim data thin 100Mi
pod app data
check "the pod starts" running app
PV="$(jp '{.spec.volumeName}' pvc data)"
check "the volume is a thin logical volume of its size in the pool" is = "pool104857600" lvs pool_lv,lv_size "vol.$PV"
check "its filesystem is ext4, the default, and gives freed blocks back to the pool" mounted app '^ext4 rw,' '[ ,]discard(,|$)'
check "the record of the volume names the filesystem" is = ext4 jp '{.spec.fsType}' localpathvolume "$PV"
check "a non-root pod writes through fsGroup" pod_sh app 'echo payload > /data/file && test "$(stat -c %g /data/file)" = 2000'
check "the pod sees a filesystem of the size of the volume" is -ge 85 megabytes app
volume_stat() {
  kubectl get --raw "/api/v1/nodes/$NODE/proxy/stats/summary" | python3 -I -c '
import json, sys
for pod in json.load(sys.stdin)["pods"]:
    for volume in pod.get("volume", []):
        if volume.get("pvcRef", {}).get("name") == "data": print(volume[sys.argv[1]])' "$1" | head -1
}
check "the kubelet reports the capacity of the filesystem of the volume" eventually 120 is -ge 85000000 volume_stat capacityBytes
check "and not the one of the disk of the node" is -le 104857600 volume_stat capacityBytes

echo "== second pod, read-only"
pod reader data "readOnly: true"
check "a second pod gets the volume" running reader
check "and reads what the first one wrote" is = payload pod_sh reader 'cat /data/file'
check "it cannot write" sh -c "! kubectl exec reader -- touch /data/by-reader"
check "the first one still can" pod_sh app 'touch /data/by-app'

echo "== expansion under pods"
kubectl patch pvc data --type merge -p '{"spec":{"resources":{"requests":{"storage":"200Mi"}}}}' >/dev/null
check "the claim gets its new size" eventually 120 is = 200Mi jp '{.status.capacity.storage}' pvc data
check "the logical volume has it" is = 209715200 lvs lv_size "vol.$PV"
check "the filesystem grows under the pod, without a restart" eventually 60 is -ge 180 megabytes app
check "the read-only pod sees it too" is -ge 180 megabytes reader
check "the data is there" is = payload pod_sh app 'cat /data/file'
kubectl delete pod reader --wait >/dev/null
check "with the read-only pod gone the first one still writes" pod_sh app 'touch /data/after-reader'

echo "== expansion without a pod"
kubectl delete pod app --wait >/dev/null
kubectl patch pvc data --type merge -p '{"spec":{"resources":{"requests":{"storage":"300Mi"}}}}' >/dev/null
check "a claim nobody uses gets its new size at once" eventually 60 is = 300Mi jp '{.status.capacity.storage}' pvc data
check "the logical volume has it" is = 314572800 lvs lv_size "vol.$PV"
pod app data
check "the pod comes back" running app
check "and finds the filesystem grown at its mount" is -ge 270 megabytes app
check "with the data" is = payload pod_sh app 'cat /data/file'

echo "== restart of the agent"
kubectl -n local-path-csi delete pod -l app.kubernetes.io/component=agent --wait >/dev/null
kubectl -n local-path-csi rollout status daemonset/local-path-csi-agent --timeout=240s >/dev/null
check "the pod keeps its volume" pod_sh app 'echo more >> /data/file && test "$(wc -l < /data/file)" = 2'
check "the volume is Ready for the new agent" eventually 60 is = Ready jp '{.status.phase}' localpathvolume "$PV"
pod again data
check "a new pod gets the volume from the new agent" running again
kubectl delete pod again --wait >/dev/null

echo "== volume on XFS with mount options"
claim data-xfs thin-xfs 400Mi
pod app-xfs data-xfs
check "the pod starts" running app-xfs
XFS_PV="$(jp '{.spec.volumeName}' pvc data-xfs)"
check "the filesystem is XFS, with the options of the StorageClass and discard" mounted app-xfs '^xfs rw,' '[ ,]noatime(,|$)' '[ ,]discard(,|$)'
check "the filesystem and the options are kept with the volume" is = 'xfs/["noatime"]' jp '{.spec.fsType}/{.spec.mountOptions}' localpathvolume "$XFS_PV"
# tagged <volume> <pattern>: the logical volume of the volume has a tag that matches.
tagged() { lvs lv_tags "vol.$1" | tr ',' '\n' | grep -Eqx -- "$2"; }
check "and in the tags of its logical volume" tagged "$XFS_PV" 'fs=xfs'
check "the options in a form that a tag takes" tagged "$XFS_PV" 'options=[A-Za-z0-9+/=]+'
check "a non-root pod writes" pod_sh app-xfs 'echo payload > /data/file'
kubectl patch pvc data-xfs --type merge -p '{"spec":{"resources":{"requests":{"storage":"600Mi"}}}}' >/dev/null
check "the claim gets its new size" eventually 120 is = 600Mi jp '{.status.capacity.storage}' pvc data-xfs
check "XFS grows under the pod" eventually 60 is -ge 500 megabytes app-xfs

echo "== what a thin pool does not give"
claim floating thin-floating 100Mi
pod wants-floating floating
claim nodiscard thin-nodiscard 100Mi
pod wants-nodiscard nodiscard
claim small-xfs thin-xfs 100Mi
pod wants-small-xfs small-xfs
refused() { kubectl get events --field-selector "involvedObject.name=$1,reason=ProvisioningFailed" -o jsonpath='{.items[*].message}' | grep -q -- "$2"; }
check "a Floating volume is refused with the reason" eventually 120 refused floating "does not move between nodes"
check "mount option nodiscard is refused with the reason" eventually 120 refused nodiscard "nodiscard"
check "a volume too small for XFS is refused with the reason" eventually 120 refused small-xfs "at least 300 MiB"
kubectl delete pod wants-floating wants-nodiscard wants-small-xfs --wait >/dev/null
kubectl delete pvc floating nodiscard small-xfs --wait >/dev/null

echo "== deletion"
kubectl delete pod app app-xfs --wait >/dev/null
kubectl delete pvc data data-xfs --wait >/dev/null
check "the volumes are gone from the cluster" eventually 120 sh -c "! kubectl get localpathvolume $PV $XFS_PV 2>/dev/null | grep -q pvc-"
no_volumes() { ! lvs lv_name | grep -q pvc-; }
check "and their logical volumes from the group" eventually 60 no_volumes

echo "== trash"
claim kept thin-kept 300Mi
pod app-kept kept
check "a pod of a class with a grace period starts" running app-kept
check "and writes" pod_sh app-kept 'echo kept > /data/file'
KEPT_PV="$(jp '{.spec.volumeName}' pvc kept)"
kubectl delete pod app-kept --wait >/dev/null
kubectl delete pvc kept --wait >/dev/null
# trashed: the entry of the volume in the trash, when it is there and not active.
trashed() { lvs lv_name,lv_active | grep -Ex "trash\.$KEPT_PV\.[0-9]+"; }
check "its deleted volume waits in the trash of the group, not active" eventually 120 trashed
check "and is gone from the cluster" eventually 60 gone localpathvolume "$KEPT_PV"

echo "== volume put back from the trash"
agent_lvm lvrename "$GROUP" "$(trashed)" "vol.$KEPT_PV" >/dev/null 2>&1 || true
check "the agent brings the LocalPathVolume back, as an orphan" eventually 90 is = "Orphaned/$NODE" jp '{.status.phase}/{.spec.node}' localpathvolume "$KEPT_PV"
check "with what the tags of the logical volume say of it" is = 'thin/314572800/xfs/["noatime"]/default/kept' jp '{.spec.pool}/{.spec.sizeBytes}/{.spec.fsType}/{.spec.mountOptions}/{.spec.claim.namespace}/{.spec.claim.name}' localpathvolume "$KEPT_PV"
kubectl annotate localpathvolume "$KEPT_PV" "local-path-csi.domik.fi/restore-approved=true" >/dev/null
check "approved by an administrator, it gets a PersistentVolume that mounts it the way it was" eventually 60 is = 'xfs/["noatime"]/default/kept' jp '{.spec.csi.fsType}/{.spec.mountOptions}/{.spec.claimRef.namespace}/{.spec.claimRef.name}' pv "$KEPT_PV"
claim kept thin-kept 300Mi
pod app-kept kept
check "the claim of the same name gets the volume" sh -c "kubectl wait pod/app-kept --for=condition=Ready --timeout=240s && test \"\$(kubectl get pvc kept -o jsonpath='{.spec.volumeName}')\" = $KEPT_PV"
check "and finds its data" is = kept pod_sh app-kept 'cat /data/file'
check "on XFS with its options" mounted app-kept '^xfs rw,' '[ ,]noatime(,|$)' '[ ,]discard(,|$)'
check "a logical volume that is not of the driver is left alone" is = 8388608 lvs lv_size keep-me

if [ "$FAILED" != 0 ] && [ "${DEBUG:-0}" = 1 ]; then
  echo "== diagnostics"
  kubectl get localpathnodes,localpathvolumes,pv,pvc,pods -A -o wide 2>&1 | tail -40
  kubectl -n local-path-csi logs deployment/local-path-csi-controller -c local-path-csi --tail=30 2>&1
  kubectl -n local-path-csi logs daemonset/local-path-csi-agent -c local-path-csi --tail=60 2>&1
  kubectl get events -A --sort-by=.lastTimestamp 2>&1 | tail -25
  lvm_of_image lvs -a -o lv_name,lv_size,lv_active,lv_tags "$GROUP" 2>&1 | tail -20
fi
exit "$FAILED"
