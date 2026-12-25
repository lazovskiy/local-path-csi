#!/usr/bin/env bash
# End-to-end test of a thin LVM pool (backend thinLvm) on a kind cluster. The cluster has two
# workers. Each worker has its own volume group on a loop device. The chart is installed with
# plain helm. The second worker becomes a storage node only in the last part of the test. In
# that part volumes move between the two workers, and a small thin pool is filled.
#
#   e2e/kind-thin-lvm.sh             # build the image, create the cluster, test, delete the cluster
#   KEEP=1 e2e/kind-thin-lvm.sh      # keep the cluster after the test (prints the kubeconfig path)
#   DEBUG=1 e2e/kind-thin-lvm.sh     # print objects, logs and events when a check fails
#
# The kind nodes share the kernel of the host, so the volume groups are volume groups of the
# host. They are named after the nodes of the test, and the script removes them at the end. The
# kernel needs the thin-provisioning target and the snapshot target. The script loads the modules
# dm_thin_pool and dm_snapshot when they are not loaded. Loading a module needs root.
#
# Env:
#   BUILDER      the buildx builder that builds the image
#   PREBUILT     test this image instead of building one: a local image or a reference to pull
#   KIND_IMAGE   the node image; it selects the Kubernetes version
set -Eeuo pipefail

cd "$(dirname "$0")/.."
CLUSTER=local-path-csi-thin
IMAGE=local-path-csi:e2e
WORK="$(mktemp -d -t local-path-csi-thin.XXXXXX)"
export KUBECONFIG="$WORK/kubeconfig"
NODE="$CLUSTER-worker"
# The chart gets the value "vg-{node}". The agent replaces {node} with the name of its node.
GROUP="vg-$NODE"
# The second node, which volumes move to and from, and its volume group.
OTHER="$CLUSTER-worker2"
OTHER_GROUP="vg-$OTHER"
HELPER=docker.io/library/alpine:3.22
# The configuration that the agent passes to every LVM command. It turns udev off, because a
# container has no udev.
LVM_CONFIG='activation{udev_sync=0 udev_rules=0 monitoring=0} backup{backup=0 archive=0}'
LOOP=
OTHER_LOOP=
FAILED=0

# lvm_of_image <command> <arguments...>: runs LVM from the driver image on the devices of the
# host. Every call runs in a new container, so LVM warns about what this container does not
# have: the device nodes that an earlier container created, and a directory for metadata
# backups. The output on stderr goes to a log file. When a command fails, the end of the file is
# printed.
lvm_of_image() {
  local command="$1"; shift
  docker run --rm --privileged --user 0 --entrypoint /sbin/lvm "$IMAGE" "$command" --config "$LVM_CONFIG" "$@" 2>>"$WORK/lvm.log" \
    || { tail -20 "$WORK/lvm.log" >&2; return 1; }
}

cleanup() {
  if [ "${KEEP:-0}" = 1 ]; then
    echo "cluster kept: export KUBECONFIG=$KUBECONFIG; delete with: kind delete cluster --name $CLUSTER"
    echo "then: volume groups $GROUP on $LOOP and $OTHER_GROUP on $OTHER_LOOP are to be removed by hand (vgremove -ff <group>; losetup -d <device>)"
    return
  fi
  # The filesystems of the volumes are mounted inside the nodes. Deleting the cluster unmounts
  # them, and then the volume groups can be removed.
  kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true
  local group loop
  for group in "$GROUP:$LOOP" "$OTHER_GROUP:$OTHER_LOOP"; do
    loop="${group#*:}"; group="${group%%:*}"
    [ -n "$loop" ] || continue
    lvm_of_image vgchange -an "$group" >/dev/null 2>&1 || true
    lvm_of_image vgremove -ff "$group" >/dev/null 2>&1 || true
    docker run --rm --privileged "$HELPER" losetup -d "$loop" >/dev/null 2>&1 || true
  done
  rm -rf "$WORK"
}
trap cleanup EXIT

pass() { echo "PASS  $*"; }
fail() { echo "FAIL  $*"; FAILED=1; }
# check <description> <command...>: runs the command. Prints PASS with the description when the
# command succeeds, and FAIL when it does not.
check() { local what="$1"; shift; if "$@" >/dev/null 2>&1; then pass "$what"; else fail "$what"; fi; }
# eventually <seconds> <command...>: runs the command once a second until it succeeds. Fails when
# the command has not succeeded in that many tries.
eventually() { local n="$1"; shift; for _ in $(seq "$n"); do "$@" >/dev/null 2>&1 && return 0; sleep 1; done; return 1; }
node_sh() { docker exec "$NODE" sh -c "$1"; }
pod_sh() { kubectl exec "$1" -- sh -c "$2"; }
# jp <jsonpath> <kubectl get arguments...>: prints the jsonpath of the object.
jp() { local path="$1"; shift; kubectl get "$@" -o "jsonpath=$path"; }
# is <operator> <expected> <command...>: runs the command and compares its output with the
# expected value, using the operator of `test`. Under `eventually` the command runs again on
# every retry.
is() { local operator="$1" expected="$2"; shift 2; test "$("$@" 2>/dev/null)" "$operator" "$expected"; }
# gone <kubectl get arguments...>: succeeds when the object does not exist.
gone() { ! kubectl get "$@" >/dev/null 2>&1; }
# agent_lvm <command> <arguments...>: runs LVM in the container of the agent.
agent_lvm() {
  local command="$1"; shift
  kubectl -n local-path-csi exec daemonset/local-path-csi-agent -c local-path-csi -- /sbin/lvm "$command" --config "$LVM_CONFIG" "$@"
}
# lvs <fields> [<logical volume>]: prints the fields that LVM in the container of the agent
# reports for every logical volume of the volume group, or for one logical volume. Each logical
# volume is one line, and its fields follow each other without spaces.
lvs() { agent_lvm lvs --noheadings --units b --nosuffix -o "$1" "$GROUP${2:+/$2}" 2>/dev/null | tr -d ' '; }
# mounted <pod> <pattern...>: succeeds when the mount of the volume in the pod matches every
# pattern. The patterns are matched against the line "<filesystem> <mount options>".
mounted() {
  local line pattern
  line="$(pod_sh "$1" "awk '\$2 == \"/data\" {print \$3, \$4}' /proc/mounts")"
  shift
  for pattern in "$@"; do grep -Eq -- "$pattern" <<<"$line" || return 1; done
}
# megabytes <pod>: prints the size in megabytes of the filesystem of the volume, as the pod sees
# it. The device name is long, so df prints the numbers on a separate line. That is why the
# script reads the last line of the output.
megabytes() { pod_sh "$1" "df -m /data | tail -1 | awk '{print \$(NF - 4)}'"; }
# pod <name> <claim> [<extra fields of the volume>]: creates a pod that mounts the claim at
# /data. The pod runs as a non-root user.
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
# claim <name> <storage class> <size>: creates a PersistentVolumeClaim.
claim() {
  kubectl apply -f - >/dev/null <<YAML
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: $1}
spec: {accessModes: [ReadWriteOnce], storageClassName: $2, resources: {requests: {storage: $3}}}
YAML
}
running() { kubectl wait "pod/$1" --for=condition=Ready --timeout=240s; }

for module in dm_thin_pool dm_snapshot; do
  if ! grep -q "^$module " /proc/modules; then
    sudo modprobe "$module" || { echo "the kernel has no $module module: modprobe $module failed" >&2; exit 1; }
  fi
done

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
# loop_device <file>: creates a file of 4 GiB in the disks directory and attaches a loop device
# to it. Prints the name of the loop device.
loop_device() {
  docker run --rm --privileged -v "$WORK/disks:/disks" "$HELPER" sh -ec '
  truncate -s 4G "/disks/$1"
  loop="$(losetup -f)"
  # A loop device allocated after the container started has no node in its /dev.
  [ -b "$loop" ] || mknod "$loop" b 7 "${loop#/dev/loop}"
  losetup "$loop" "/disks/$1"
  echo "$loop"' sh "$1"
}
# The loop devices are created before the nodes, because a kind node gets the devices that the
# host has when the node starts.
LOOP="$(loop_device thin.img)"
OTHER_LOOP="$(loop_device other.img)"
# The administrator creates the volume group and the thin pool. The script does it with LVM from
# the driver image, because a kind node has no LVM.
# prepare_group <group> <loop device> [<options of the thin pool>]: creates the volume group and
# a thin pool of 3 GiB named "pool" in it. It tries up to three times: in CI the same lvcreate of
# e2e/thin-lvm.sh once failed with "Unable to deactivate pool metadata spare LV" and passed in
# the next runs. When a command fails, lvm_of_image prints what LVM reported.
prepare_group() {
  local group="$1" loop="$2"; shift 2
  for _ in 1 2 3; do
    if lvm_of_image vgcreate -qq "$group" "$loop" && lvm_of_image lvcreate -qq --type thin-pool --zero y -L 3G "$@" -n pool "$group"; then
      return 0
    fi
    lvm_of_image vgchange -an "$group" >/dev/null 2>&1 || true
    lvm_of_image vgremove -ff "$group" >/dev/null 2>&1 || true
    lvm_of_image pvremove -ff "$loop" >/dev/null 2>&1 || true
  done
  echo "volume group $group could not be prepared" >&2
  return 1
}
prepare_group "$GROUP" "$LOOP" || exit 1
# The thin pool of the second node has another chunk size. Two pools of one cluster do not have
# to be created with the same options.
prepare_group "$OTHER_GROUP" "$OTHER_LOOP" --chunksize 256k || exit 1
# A logical volume that does not belong to the driver. The driver must not touch it.
lvm_of_image lvcreate -qq -V 8M -T "$GROUP/pool" -n keep-me
echo "groups $GROUP on $LOOP and $OTHER_GROUP on $OTHER_LOOP, $(lvm_of_image version 2>/dev/null | head -1 | xargs)"

echo "== cluster"
cat >"$WORK/kind.yaml" <<YAML
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
  - role: control-plane
  - role: worker
  - role: worker
YAML
kind create cluster --name "$CLUSTER" --config "$WORK/kind.yaml" ${KIND_IMAGE:+--image "$KIND_IMAGE"} --wait 120s >"$WORK/kind.log" 2>&1 \
  || { cat "$WORK/kind.log"; exit 1; }
kind load docker-image "$IMAGE" --name "$CLUSTER" >/dev/null 2>&1
kubectl label node "$NODE" local-path-csi.domik.fi/storage= >/dev/null
# Until the part where volumes move, the second node is cordoned, so it gets no pods. It also
# has no storage label yet, so no agent runs on it.
kubectl cordon "$OTHER" >/dev/null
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
# metric <series>: prints the value of a series of the agent. It reads the metrics page of the
# agent pod through the API server.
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
# tagged <volume> <pattern>: succeeds when a tag of the logical volume of the volume matches the
# pattern.
tagged() { lvs lv_tags "vol.$1" | tr ',' '\n' | grep -Eqx -- "$2"; }
check "and in the tags of its logical volume" tagged "$XFS_PV" 'fs=xfs'
check "the options in a form that a tag takes" tagged "$XFS_PV" 'options=[A-Za-z0-9+/=]+'
check "a non-root pod writes" pod_sh app-xfs 'echo payload > /data/file'
kubectl patch pvc data-xfs --type merge -p '{"spec":{"resources":{"requests":{"storage":"600Mi"}}}}' >/dev/null
check "the claim gets its new size" eventually 120 is = 600Mi jp '{.status.capacity.storage}' pvc data-xfs
check "XFS grows under the pod" eventually 60 is -ge 500 megabytes app-xfs

echo "== what a thin pool does not give"
claim nodiscard thin-nodiscard 100Mi
pod wants-nodiscard nodiscard
claim small-xfs thin-xfs 100Mi
pod wants-small-xfs small-xfs
refused() { kubectl get events --field-selector "involvedObject.name=$1,reason=ProvisioningFailed" -o jsonpath='{.items[*].message}' | grep -q -- "$2"; }
check "mount option nodiscard is refused with the reason" eventually 120 refused nodiscard "nodiscard"
check "a volume too small for XFS is refused with the reason" eventually 120 refused small-xfs "at least 300 MiB"
kubectl delete pod wants-nodiscard wants-small-xfs --wait >/dev/null
kubectl delete pvc nodiscard small-xfs --wait >/dev/null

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
# trashed: prints the name of the logical volume that keeps the deleted volume in the trash.
# Succeeds only when this logical volume exists and is not active.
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

echo "== second storage node"
kubectl label node "$OTHER" local-path-csi.domik.fi/storage= >/dev/null
kubectl uncordon "$OTHER" >/dev/null
A="$NODE"; B="$OTHER"
agent_of() { kubectl -n local-path-csi get pods -l app.kubernetes.io/component=agent --field-selector "spec.nodeName=$1" -o jsonpath='{.items[0].metadata.name}'; }
check "an agent starts on the second node" eventually 240 kubectl -n local-path-csi wait pods -l app.kubernetes.io/component=agent --field-selector "spec.nodeName=$B" --for=condition=Ready --timeout=5s
check "the thin pool of the group named after that node is Ready" eventually 60 is = "Ready ThinLvm $OTHER_GROUP/pool" jp '{.status.pools[?(@.name=="thin")].state} {.status.pools[?(@.name=="thin")].backend} {.status.pools[?(@.name=="thin")].path}' localpathnode "$B"
# lvs_on <node> <fields> [<logical volume>]: the same as lvs, but for the agent and the volume
# group of the given node.
lvs_on() {
  kubectl -n local-path-csi exec "$(agent_of "$1")" -c local-path-csi -- /sbin/lvm lvs --config "$LVM_CONFIG" --noheadings --units b --nosuffix -o "$2" "vg-$1${3:+/$3}" 2>/dev/null | tr -d ' '
}
# has <node> <pattern>: succeeds when the volume group of the node has a logical volume whose
# name matches the pattern.
has() { lvs_on "$1" lv_name | grep -Eqx -- "$2"; }
# lacks <node> <pattern>: succeeds when the logical volumes of the volume group of the node can
# be listed and no name matches the pattern.
lacks() { local all; all="$(lvs_on "$1" lv_name)" && grep -qx pool <<<"$all" && ! grep -Eqx -- "$2" <<<"$all"; }
# clean <volume> <node...>: succeeds when none of the nodes has an unfinished copy of the volume
# (incoming.<volume>) or a snapshot of the volume (snap.<volume>).
clean() {
  local volume="$1" node; shift
  for node in "$@"; do lacks "$node" "(incoming|snap)\.$volume(\..*)?" || return 1; done
}
lv() { jp "$1" localpathvolume "$2"; }
# sync_of <volume> <jsonpath>: prints the jsonpath of the Sync operation of the volume at its
# current generation. This operation moved the volume to the node where it is now.
sync_of() { jp "$2" localcsiagentoperation "$1-sync-$(lv '{.metadata.generation}' "$1")"; }
# fingerprint <pod>: prints a hash of everything in /data: names, modes, owners, times, link
# counts and contents.
fingerprint() {
  kubectl exec "$1" -- sh -c 'cd /data && { find . 2>/dev/null | sort | while read -r f; do stat -c "%n %a %u %g %Y %h %F" "$f"; done
    find . -type f 2>/dev/null | sort | while read -r f; do stat -c "%s" "$f"; md5sum "$f"; done; }' | md5sum | cut -d" " -f1
}
# pod_on <name> <claim> <node>: creates a pod that mounts the claim at /data and can run only on
# this node.
pod_on() {
  kubectl apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: $1}
spec:
  terminationGracePeriodSeconds: 1
  nodeSelector: {kubernetes.io/hostname: $3}
  securityContext: {runAsUser: 1000, runAsGroup: 1000, fsGroup: 2000}
  containers:
    - {name: app, image: "busybox:1.37", command: [sleep, infinity], volumeMounts: [{name: data, mountPath: /data}]}
  volumes: [{name: data, persistentVolumeClaim: {claimName: $2}}]
YAML
}

echo "== thin volume that follows its pod"
claim roam thin-floating 200Mi
pod_on roam roam "$A"
check "a pod with a Floating volume of a thin pool starts" running roam
ROAM_PV="$(jp '{.spec.volumeName}' pvc roam)"
check "its volume is a thin logical volume of the node of the pod" has "$A" "vol\.$ROAM_PV"
# The files get modes that the kubelet does not change. With fsGroup the kubelet adds group read
# and write to every file, and setgid and search to every directory, each time a pod mounts the
# volume.
pod_sh roam 'umask 002 && cd /data && echo payload > file && mkdir -p dir/sub && dd if=/dev/urandom of=dir/blob bs=1M count=60 2>/dev/null &&
  ln -s ../file dir/link && ln file dir/hard && chmod 2771 dir/sub && chmod 661 file && touch -d "2020-01-02 03:04:05" old && sync' || true
BEFORE="$(fingerprint roam)" || true
kubectl delete pod roam --wait >/dev/null
pod_on roam roam "$B"
check "a pod that can run on the other node only starts there" running roam
check "the volume has followed it: the data is there, after one move" is = "$B/$B/$B/1/Ready" lv '{.spec.node}/{.status.node}/{.status.attachedNode}/{.status.moves}/{.status.phase}' "$ROAM_PV"
check "it is a thin logical volume of the pool of that node" has "$B" "vol\.$ROAM_PV"
check "of its size" is = 209715200 lvs_on "$B" lv_size "vol.$ROAM_PV"
check "with the filesystem it had, mounted the same way" mounted roam '^ext4 rw,' '[ ,]discard(,|$)'
check "every file arrived as it was: contents, owners, modes, times, links" is = "$BEFORE" fingerprint roam
check "the pod writes on" pod_sh roam 'umask 002 && echo more > /data/added'
check "the operation that brought it names the snapshot the copy equals" test -n "$(sync_of "$ROAM_PV" '{.status.token}')"
check "the node that received it keeps nothing half-done" clean "$ROAM_PV" "$B"
check "the node it left keeps its copy in the trash" eventually 60 has "$A" "trash\.$ROAM_PV\.[0-9]+"
check "not as the volume" lacks "$A" "vol\.$ROAM_PV"
check "and no snapshot of it" eventually 90 clean "$ROAM_PV" "$A"

echo "== thin volume that goes back"
# The pod frees some blocks and writes other blocks. After that, the copy that the first node
# keeps in its trash differs from the volume.
pod_sh roam 'umask 002 && cd /data && rm dir/blob && dd if=/dev/urandom of=other bs=1M count=20 2>/dev/null && echo changed > file && sync' || true
CHANGED="$(fingerprint roam)" || true
kubectl delete pod roam --wait >/dev/null
pod_on roam roam "$A"
check "a pod on the former node gets the volume back" running roam
check "after the second move" is = "$A/$A/2/Ready" lv '{.spec.node}/{.status.node}/{.status.moves}/{.status.phase}' "$ROAM_PV"
check "with what was changed meanwhile" is = "$CHANGED" fingerprint roam
check "neither node keeps anything half-done" eventually 90 clean "$ROAM_PV" "$A" "$B"
kubectl delete pod roam --wait >/dev/null

echo "== migration of a thin volume under a pod that writes"
# mover <grace seconds>: creates a Deployment whose pod appends a line to /data/log five times a
# second. Its shell does not stop on SIGTERM, so the pod is killed when its grace period ends.
mover() {
  kubectl apply -f - >/dev/null <<YAML
apiVersion: apps/v1
kind: Deployment
metadata: {name: mover}
spec:
  replicas: 1
  strategy: {type: Recreate}
  selector: {matchLabels: {app: mover}}
  template:
    metadata: {labels: {app: mover}}
    spec:
      terminationGracePeriodSeconds: $1
      securityContext: {runAsUser: 1000, runAsGroup: 1000, fsGroup: 2000}
      containers:
        - name: app
          image: "busybox:1.37"
          command: [sh, -c, '[ -e /data/log ] || { echo first > /data/log; dd if=/dev/urandom of=/data/blob bs=1M count=100 2>/dev/null; }; while :; do date >> /data/log; sleep 0.2; done']
          volumeMounts: [{name: data, mountPath: /data}]
      volumes: [{name: data, persistentVolumeClaim: {claimName: mover}}]
YAML
}
# migrate <name> <target> [extra spec]: creates a LocalVolumeMigration that moves the volumes of
# the pods of the Deployment to the target node.
migrate() {
  kubectl apply -f - >/dev/null <<YAML
apiVersion: local-path-csi.domik.fi/v1alpha1
kind: LocalVolumeMigration
metadata: {name: $1}
spec:
  podSelector: {matchLabels: {app: mover}}
  targetNode: $2
  ${3:-}
YAML
}
lvmig() { jp "$1" localvolumemigration "$2"; }
mover_ready_on() { kubectl wait pods -l app=mover --for=condition=Ready --timeout=5s && test "$(kubectl get pods -l app=mover -o jsonpath='{.items[*].spec.nodeName}')" = "$1"; }
mover_sh() { kubectl exec deploy/mover -- sh -c "$1"; }
# The volume is Pinned and has XFS.
claim mover thin-xfs 400Mi
kubectl cordon "$B" >/dev/null
mover 1
check "a pod of a Deployment writes to a volume of the thin pool of node A" eventually 180 mover_ready_on "$A"
kubectl uncordon "$B" >/dev/null
MOVER_PV="$(jp '{.spec.volumeName}' pvc mover)"
check "it has written what the copy is to bring" eventually 60 mover_sh 'test "$(stat -c %s /data/blob)" = 104857600'
BLOB="$(mover_sh 'md5sum < /data/blob')" || true
migrate there "$B"
MIG_UID="$(lvmig '{.metadata.uid}' there)"
COPY="$MOVER_PV-copy-${MIG_UID:0:8}"
check "a migration copies the volume to node B while the pod writes" eventually 180 is = Copied jp '{.status.state}' localcsiagentoperation "$COPY"
check "and compares the copy with the snapshot it names" sh -c "test -n \"\$(kubectl get localcsiagentoperation $COPY -o jsonpath='{.status.token}')\" && test -n \"\$(kubectl get localcsiagentoperation $COPY -o jsonpath='{.status.verifiedAt}')\""
check "it succeeds" eventually 300 is = Succeeded lvmig '{.status.phase}' there
check "the volume is on node B" is = "$B/$B/Ready" lv '{.spec.node}/{.status.node}/{.status.phase}' "$MOVER_PV"
check "as a thin logical volume of the pool there" has "$B" "vol\.$MOVER_PV"
check "and so is the pod" eventually 180 mover_ready_on "$B"
check "on XFS with the options of the StorageClass" mounted deploy/mover '^xfs rw,' '[ ,]noatime(,|$)' '[ ,]discard(,|$)'
check "it finds what the pod on node A wrote first" is = first mover_sh 'head -1 /data/log'
check "and what it wrote before the copy, whole" is = "$BLOB" mover_sh 'md5sum < /data/blob'
check "every line of the log is whole: nothing was cut in the middle" mover_sh '! grep -v "^first$" /data/log | grep -qv "[0-9][0-9]:[0-9][0-9]:[0-9][0-9] .* 20[0-9][0-9]$"'
LINES="$(mover_sh 'wc -l < /data/log')" || LINES=0
check "and goes on writing" sh -c "sleep 2; test \"\$(kubectl exec deploy/mover -- sh -c 'wc -l < /data/log')\" -gt $LINES"
check "the migration says how long the volume could not be mounted" test "$(lvmig '{.status.downtimeSeconds}' there)" -ge 0
check "node B keeps nothing half-done" clean "$MOVER_PV" "$B"
check "node A keeps no snapshot of the volume" eventually 90 clean "$MOVER_PV" "$A"

echo "== migration of a thin volume that is called back"
mover 60
check "a pod that takes a minute to stop runs on node B" eventually 180 mover_ready_on "$B"
migrate back "$A" "cutoverTimeout: 15s"
BACK="$MOVER_PV-copy-$(lvmig '{.metadata.uid}' back | cut -c1-8)"
check "a copy is made on node A" eventually 180 is = Copied jp '{.status.state}' localcsiagentoperation "$BACK"
check "of a snapshot that node B keeps for the next pass" has "$B" "snap\.$MOVER_PV\.[0-9]+"
check "a migration whose pod does not stop within its cutoverTimeout fails" eventually 180 is = Failed lvmig '{.status.phase}' back
check "the copy it made is cancelled" eventually 60 is = Completed jp '{.status.state}' localcsiagentoperation "$MOVER_PV-cancel-$(lvmig '{.metadata.uid}' back | cut -c1-8)"
check "and removed from node A" eventually 90 clean "$MOVER_PV" "$A"
check "node B keeps no snapshot for it any more" eventually 90 clean "$MOVER_PV" "$B"
check "the volume stays on node B" is = "$B/$B" lv '{.spec.node}/{.status.node}' "$MOVER_PV"
check "and its pod comes back there" eventually 180 mover_ready_on "$B"
check "with its data" is = "$BLOB" mover_sh 'md5sum < /data/blob'

kubectl delete localvolumemigration there back --wait >/dev/null
kubectl delete deployment mover --wait >/dev/null
kubectl wait pods -l app=mover --for=delete --timeout=120s >/dev/null 2>&1 || true
kubectl delete pvc mover roam --wait >/dev/null
check "the volumes that moved are removed with their claims" eventually 120 sh -c "! kubectl get localpathvolume $MOVER_PV $ROAM_PV 2>/dev/null | grep -q pvc-"
no_volume_of() { lacks "$A" "vol\.($1|$2)" && lacks "$B" "vol\.($1|$2)"; }
check "and their logical volumes from the groups of both nodes" eventually 90 no_volume_of "$MOVER_PV" "$ROAM_PV"

echo "== small thin pools"
# Each volume group gets a thin pool of 512 MiB. The driver may allocate twice the size of the
# pool (overcommit: 2), so one volume can fill the pool. The driver gets the new pool with a helm
# upgrade, so all checks above ran with the pools that they were written for.
# small_pool <node>: creates the pool with LVM in the container of the agent of the node. There
# the command waits for its turn at the volume group, as every LVM command of the agent does. It
# tries up to three times, as prepare_group does.
small_pool() {
  local agent
  agent="$(agent_of "$1")"
  for _ in 1 2 3; do
    kubectl -n local-path-csi exec "$agent" -c local-path-csi -- /sbin/lvm lvcreate --config "$LVM_CONFIG" -qq --type thin-pool --zero y -L 512M -n small "vg-$1" && return 0
    kubectl -n local-path-csi exec "$agent" -c local-path-csi -- /sbin/lvm lvremove --config "$LVM_CONFIG" -ff "vg-$1/small" || true
  done
  return 1
}
small_pools() { small_pool "$A" && small_pool "$B"; }
check "the administrator makes a small thin pool in the group of each node" small_pools
cat >"$WORK/room.yaml" <<YAML
pools:
  - {name: thin, backend: thinLvm, volumeGroup: "vg-{node}", thinPool: pool}
  - {name: nowhere, backend: thinLvm, volumeGroup: "vg-{node}", thinPool: no-such-pool}
  - {name: small, backend: thinLvm, volumeGroup: "vg-{node}", thinPool: small, overcommit: 2}
storageClasses:
  - {name: thin, pool: thin}
  - {name: thin-xfs, pool: thin, fsType: xfs, mountOptions: [noatime]}
  - {name: thin-kept, pool: thin, fsType: xfs, mountOptions: [noatime], deleteGracePeriod: 1h}
  - {name: thin-floating, pool: thin, mobility: Floating}
  - {name: thin-nodiscard, pool: thin, mountOptions: [nodiscard]}
  - {name: thin-small, pool: small}
  - {name: thin-small-open, pool: small, dirMode: "0711"}
YAML
helm upgrade local-path-csi chart --namespace local-path-csi -f "$WORK/values.yaml" -f "$WORK/room.yaml" >/dev/null || true
kubectl -n local-path-csi rollout status daemonset/local-path-csi-agent --timeout=240s >/dev/null || true
kubectl -n local-path-csi rollout status deployment/local-path-csi-controller --timeout=240s >/dev/null || true
# small_field <node> <field>: prints a field of the status that the node reports for its small
# pool.
small_field() { jp "{.status.pools[?(@.name==\"small\")].$2}" localpathnode "$1"; }
check "the small pool of node A is Ready, with twice its size to allocate" eventually 120 is = "Ready 1073741824" jp '{.status.pools[?(@.name=="small")].state} {.status.pools[?(@.name=="small")].allocatableBytes}' localpathnode "$A"
check "and so is the one of node B" eventually 120 is = "Ready 1073741824" jp '{.status.pools[?(@.name=="small")].state} {.status.pools[?(@.name=="small")].allocatableBytes}' localpathnode "$B"
# metric_of <node> <series>: prints the value of a series of the agent of the node.
metric_of() {
  kubectl get --raw "/api/v1/namespaces/local-path-csi/pods/$(agent_of "$1"):9753/proxy/metrics" | awk -v series="$2" 'index($0, series " ") == 1 {print $2}'
}
check "the agent exports the size of the metadata of the pool" is = "$(lvs_on "$A" lv_metadata_size small)" metric_of "$A" "local_path_csi_pool_metadata_capacity_bytes{node=\"$A\",pool=\"small\"}"
# metadata_left <node>: succeeds when the free metadata space that the agent of the node exports
# for its small pool is more than zero and less than the whole metadata size.
metadata_left() {
  local left
  left="$(metric_of "$1" "local_path_csi_pool_metadata_available_bytes{node=\"$1\",pool=\"small\"}")"
  test "$left" -gt 0 && test "$left" -lt "$(lvs_on "$1" lv_metadata_size small)"
}
check "and what of it is not written" metadata_left "$A"
# megabytes_short_of <node> <percent>: prints how many megabytes must be written so that the
# data of the small pool of the node is that many percent full.
megabytes_short_of() {
  local size written
  size="$(lvs_on "$1" lv_size small)"; written="$(lvs_on "$1" data_percent small)"
  awk -v size="$size" -v written="$written" -v wanted="$2" 'BEGIN { printf "%d", size * (wanted - written) / 100 / 1048576 }'
}

echo "== migration from a thin pool that fills"
# The pod takes two and a half minutes to stop. The migration waits for the pod that long, and
# during this time node A keeps the snapshot that the last pass must start from.
claim mover thin-small 450Mi
kubectl cordon "$B" >/dev/null
mover 150
check "a pod of a Deployment writes to a volume of the small pool of node A" eventually 180 mover_ready_on "$A"
kubectl uncordon "$B" >/dev/null
SQUEEZED_PV="$(jp '{.spec.volumeName}' pvc mover)"
mover_sh 'dd if=/dev/urandom of=/data/big bs=1M count=200 2>/dev/null && sync' || true
SQUEEZED_POD="$(kubectl get pods -l app=mover -o jsonpath='{.items[0].metadata.name}')" || true
migrate squeeze "$B"
SQUEEZE="$SQUEEZED_PV-copy-$(lvmig '{.metadata.uid}' squeeze | cut -c1-8)"
check "a migration copies the volume to node B while the pod writes" eventually 180 is = Copied jp '{.status.state}' localcsiagentoperation "$SQUEEZE"
check "node A keeps the snapshot the copy equals" has "$A" "snap\.$SQUEEZED_PV\.[0-9]+"
# The pod overwrites data that the snapshot holds. Every block that it overwrites takes a new
# block of the pool.
OVER="$(megabytes_short_of "$A" 96.5)" || OVER=0
check "the pod can write over enough of its file to fill the pool" test "$OVER" -gt 0 -a "$OVER" -le 200
kubectl exec "$SQUEEZED_POD" -- sh -c "dd if=/dev/urandom of=/data/big bs=1M count=$OVER conv=notrunc 2>/dev/null && sync" || true
BIG="$(kubectl exec "$SQUEEZED_POD" -- sh -c 'md5sum < /data/big')" || true
check "with less than a twentieth of the pool left, node A gives up the snapshot of the volume in use" eventually 90 lacks "$A" "snap\.$SQUEEZED_PV\..*"
check "while the migration still waits for the pod to stop" is = CuttingOver lvmig '{.status.phase}' squeeze
check "the pool has room again" eventually 60 is = 1073741824 small_field "$A" allocatableBytes
check "the migration succeeds: its last pass brings the whole volume" eventually 420 is = Succeeded lvmig '{.status.phase}' squeeze
check "the volume is on node B" is = "$B/$B/Ready" lv '{.spec.node}/{.status.node}/{.status.phase}' "$SQUEEZED_PV"
check "and so is the pod" eventually 180 mover_ready_on "$B"
check "with what was written over, whole" is = "$BIG" mover_sh 'md5sum < /data/big'
check "neither node keeps anything half-done" eventually 90 clean "$SQUEEZED_PV" "$A" "$B"
kubectl delete localvolumemigration squeeze --wait >/dev/null
kubectl delete deployment mover --wait >/dev/null
kubectl wait pods -l app=mover --for=delete --timeout=240s >/dev/null 2>&1 || true
kubectl delete pvc mover --wait >/dev/null
check "the volume is removed with its claim" eventually 120 gone localpathvolume "$SQUEEZED_PV"

echo "== thin pool that is full"
claim fill thin-small 600Mi
pod_on fill fill "$A"
check "a pod with a volume larger than the small pool of node A starts" running fill
FILL="$(megabytes_short_of "$A" 96.5)" || FILL=0
pod_sh fill "dd if=/dev/urandom of=/data/big bs=1M count=$FILL 2>/dev/null && sync" || true
check "a thin pool with less than a twentieth of its data left takes no more volumes" eventually 60 is = 0 small_field "$A" allocatableBytes
check "it holds the volumes it has" is = Ready small_field "$A" state
check "its node says what is short, and what to do" sh -c "kubectl get localpathnode $A -o jsonpath='{.status.pools[?(@.name==\"small\")].message}' | grep -q 'is short of data.*lvextend -L +<size> $GROUP/small'"
check "and so does an event" eventually 30 sh -c "kubectl get events -A --field-selector reason=PoolFull,involvedObject.name=$A -o name | grep -q ."
check "the agent exports that nothing may be allocated in the pool" eventually 30 is = 0 metric_of "$A" "local_path_csi_pool_allocatable_bytes{node=\"$A\",pool=\"small\"}"
claim late thin-small 100Mi
pod_on late late "$A"
check "a new claim gets no volume in the pool" sh -c "sleep 20; test \"\$(kubectl get pvc late -o jsonpath='{.status.phase}')\" = Pending"
check "the pod of the volume that filled the pool still writes" pod_sh fill 'echo more > /data/more && sync'
pod_sh fill 'rm /data/big && sync' || true
check "with what the volume freed back in the pool, the pool takes volumes again" eventually 120 is = 1073741824 small_field "$A" allocatableBytes
check "and has nothing more to say" eventually 30 is = "" small_field "$A" message
check "the claim that waited gets its volume" kubectl wait pod/late --for=condition=Ready --timeout=360s
kubectl delete pod fill late --wait >/dev/null
kubectl delete pvc fill late --wait >/dev/null

echo "== block volume"
# block_claim <name> <storage class> <size>: creates a claim with volumeMode Block.
block_claim() {
  kubectl apply -f - >/dev/null <<YAML
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: $1}
spec: {accessModes: [ReadWriteOnce], volumeMode: Block, storageClassName: $2, resources: {requests: {storage: $3}}}
YAML
}
# block_pod_on <name> <claim> <node> [<extra fields of the volume>]: creates a pod that gets the
# claim as the device /dev/vol and can run only on this node. The pod runs as root, because the
# device node belongs to root whatever fsGroup is set.
block_pod_on() {
  kubectl apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: $1}
spec:
  terminationGracePeriodSeconds: 1
  nodeSelector: {kubernetes.io/hostname: $3}
  containers:
    - {name: app, image: "busybox:1.37", command: [sleep, infinity], volumeDevices: [{name: data, devicePath: /dev/vol}]}
  volumes: [{name: data, persistentVolumeClaim: {claimName: $2${4:+, $4}}}]
YAML
}
# tagged_on <node> <volume> <pattern>: succeeds when a tag of the logical volume of the volume
# on the node matches the pattern.
tagged_on() { lvs_on "$1" lv_tags "vol.$2" | tr ',' '\n' | grep -Eqx -- "$3"; }
# untagged_on <node> <volume> <pattern>: succeeds when the logical volume has tags and none of
# them matches the pattern.
untagged_on() { local tags; tags="$(lvs_on "$1" lv_tags "vol.$2")" && [ -n "$tags" ] && ! tr ',' '\n' <<<"$tags" | grep -Eqx -- "$3"; }
# device_md5 <pod> <megabytes>: prints the md5 of the first megabytes of the device.
device_md5() { kubectl exec "$1" -- sh -c "dd if=/dev/vol bs=1M count=$2 2>/dev/null | md5sum | cut -d' ' -f1"; }
# kubelet_metric <node> <series>: prints the value of a series of the kubelet of the node. The
# kubelet writes the value with an exponent. awk runs in the C locale, because in another locale
# it may read the number only up to the decimal point.
kubelet_metric() { kubectl get --raw "/api/v1/nodes/$1/proxy/metrics" | LC_ALL=C awk -v series="$2" 'index($0, series) == 1 {printf "%.0f\n", $2}'; }
block_claim raw thin 100Mi
block_pod_on raw raw "$A"
check "a pod with a claim of volumeMode Block starts" running raw
RAW_PV="$(jp '{.spec.volumeName}' pvc raw)"
check "its volume is a thin logical volume of the size of the claim" is = "pool104857600" lvs_on "$A" pool_lv,lv_size "vol.$RAW_PV"
check "that says it is a block device" tagged_on "$A" "$RAW_PV" block
check "and names no filesystem" untagged_on "$A" "$RAW_PV" 'fs=.*'
check "the record of the volume says the same" is = "Block/" lv '{.spec.volumeMode}/{.spec.fsType}' "$RAW_PV"
check "the pod is given a block device of the size of the volume" pod_sh raw 'test -b /dev/vol && test "$(blockdev --getsize64 /dev/vol)" = 104857600'
check "which reads as zeros: nothing was made on it" is = "$(dd if=/dev/zero bs=1M count=20 2>/dev/null | md5sum | cut -d' ' -f1)" device_md5 raw 20
check "the pod writes to it" pod_sh raw 'dd if=/dev/urandom of=/dev/vol bs=1M count=20 conv=fsync 2>/dev/null'
RAW="$(device_md5 raw 20)" || true
check "and reads it back" test -n "$RAW"
check "the volume reports what the pool has mapped for it" eventually 60 is -ge 20000000 jp '{.status.usedBytes}' localpathvolume "$RAW_PV"
check "the kubelet reports the size of the device as the capacity of the volume" eventually 150 is = 104857600 kubelet_metric "$A" 'kubelet_volume_stats_capacity_bytes{namespace="default",persistentvolumeclaim="raw"}'
block_pod_on raw-reader raw "$A" "readOnly: true"
check "a second pod of the node gets the device" running raw-reader
check "and reads what the first one wrote" is = "$RAW" device_md5 raw-reader 20
check "it cannot write to it: the kubelet gives it the device for reading" sh -c "kubectl exec raw-reader -- dd if=/dev/zero of=/dev/vol bs=4k count=1 conv=fsync 2>&1 | grep -q 'Operation not permitted'"
check "the first one still can" pod_sh raw 'dd if=/dev/zero of=/dev/vol bs=4k count=1 seek=20000 conv=fsync 2>/dev/null'
kubectl patch pvc raw --type merge -p '{"spec":{"resources":{"requests":{"storage":"200Mi"}}}}' >/dev/null
check "the device grows under the pods when the claim does" eventually 120 pod_sh raw 'test "$(blockdev --getsize64 /dev/vol)" = 209715200'
check "the claim says so" eventually 60 is = 200Mi jp '{.status.capacity.storage}' pvc raw
kubectl delete pod raw raw-reader --wait >/dev/null
check "nothing of the volume is mounted on the node when its pods are gone" eventually 60 is = 0 sh -c "docker exec $A cat /proc/self/mountinfo | grep -c '$RAW_PV'"
block_pod_on raw raw "$A"
check "a new pod finds what was written" sh -c "kubectl wait pod/raw --for=condition=Ready --timeout=240s && test \"\$(kubectl exec raw -- sh -c 'dd if=/dev/vol bs=1M count=20 2>/dev/null | md5sum | cut -d\" \" -f1')\" = $RAW"
kubectl delete pod raw --wait >/dev/null

echo "== block volume that follows its pod"
block_claim raw-roam thin-floating 100Mi
block_pod_on raw-roam raw-roam "$A"
check "a pod with a Floating block volume starts" running raw-roam
RAW_ROAM_PV="$(jp '{.spec.volumeName}' pvc raw-roam)"
pod_sh raw-roam 'dd if=/dev/urandom of=/dev/vol bs=1M count=30 seek=10 conv=fsync 2>/dev/null' || true
WHOLE="$(device_md5 raw-roam 100)" || true
ZEROS="$(dd if=/dev/zero bs=1M count=100 2>/dev/null | md5sum | cut -d' ' -f1)"
check "it has written to the device" test -n "$WHOLE" -a "$WHOLE" != "$ZEROS"
kubectl delete pod raw-roam --wait >/dev/null
block_pod_on raw-roam raw-roam "$B"
check "a pod that can run on the other node only starts there" running raw-roam
check "the volume has followed it" is = "$B/$B/1/Ready" lv '{.spec.node}/{.status.node}/{.status.moves}/{.status.phase}' "$RAW_ROAM_PV"
check "as a thin logical volume of the pool of that node" has "$B" "vol\.$RAW_ROAM_PV"
check "that is a block device there too" tagged_on "$B" "$RAW_ROAM_PV" block
check "the whole device reads as it did: what was written, and zeros where nothing was" is = "$WHOLE" device_md5 raw-roam 100
check "neither node keeps anything half-done" eventually 90 clean "$RAW_ROAM_PV" "$A" "$B"
kubectl delete pod raw-roam --wait >/dev/null

echo "== migration of a block volume under a pod that writes"
# raw_mover: creates a Deployment whose pod writes 60 MiB to its device once. Then the pod
# writes a counter to one block of the device five times a second.
raw_mover() {
  kubectl apply -f - >/dev/null <<YAML
apiVersion: apps/v1
kind: Deployment
metadata: {name: mover}
spec:
  replicas: 1
  strategy: {type: Recreate}
  selector: {matchLabels: {app: mover}}
  template:
    metadata: {labels: {app: mover}}
    spec:
      terminationGracePeriodSeconds: 1
      containers:
        - name: app
          image: "busybox:1.37"
          command:
            - sh
            - -c
            - |
              [ "\$(dd if=/dev/vol bs=5 count=1 2>/dev/null)" = first ] || {
                dd if=/dev/urandom of=/dev/vol bs=1M seek=1 count=60 conv=fsync 2>/dev/null
                echo first | dd of=/dev/vol conv=notrunc,fsync 2>/dev/null
              }
              i=0
              while :; do i=\$((i + 1)); echo "\$i" | dd of=/dev/vol bs=4k seek=20000 conv=notrunc,fsync 2>/dev/null; sleep 0.2; done
          volumeDevices: [{name: data, devicePath: /dev/vol}]
      volumes: [{name: data, persistentVolumeClaim: {claimName: raw-mover}}]
YAML
}
# raw_blob prints the md5 of the 60 MiB that the pod wrote once. raw_counter prints the counter
# that the pod keeps writing.
raw_blob() { mover_sh 'dd if=/dev/vol bs=1M skip=1 count=60 2>/dev/null | md5sum | cut -d" " -f1'; }
raw_counter() { mover_sh 'dd if=/dev/vol bs=4k skip=20000 count=1 2>/dev/null | head -1'; }
block_claim raw-mover thin 200Mi
kubectl cordon "$B" >/dev/null
raw_mover
check "a pod of a Deployment writes to a block volume of node A" eventually 180 mover_ready_on "$A"
kubectl uncordon "$B" >/dev/null
RAW_MOVER_PV="$(jp '{.spec.volumeName}' pvc raw-mover)"
check "it has written what the copy is to bring" eventually 60 is = first mover_sh 'dd if=/dev/vol bs=5 count=1 2>/dev/null'
RAW_BLOB="$(raw_blob)" || true
check "and reads it back" test -n "$RAW_BLOB"
migrate raw-there "$B"
check "a migration takes the block volume to node B" eventually 300 is = Succeeded lvmig '{.status.phase}' raw-there
check "the volume is on node B" is = "$B/$B/Ready" lv '{.spec.node}/{.status.node}/{.status.phase}' "$RAW_MOVER_PV"
check "and so is the pod" eventually 180 mover_ready_on "$B"
check "it finds what the pod on node A wrote, whole" is = "$RAW_BLOB" raw_blob
COUNTER="$(raw_counter)" || COUNTER=0
check "with the counter it wrote there" test "$COUNTER" -gt 0
check "and goes on writing" eventually 30 is -gt "$COUNTER" raw_counter
check "neither node keeps anything half-done" eventually 90 clean "$RAW_MOVER_PV" "$A" "$B"

kubectl delete localvolumemigration raw-there --wait >/dev/null
kubectl delete deployment mover --wait >/dev/null
kubectl wait pods -l app=mover --for=delete --timeout=120s >/dev/null 2>&1 || true
kubectl delete pvc raw raw-roam raw-mover --wait >/dev/null
check "the block volumes are removed with their claims" eventually 120 sh -c "! kubectl get localpathvolume $RAW_PV $RAW_ROAM_PV $RAW_MOVER_PV 2>/dev/null | grep -q pvc-"
no_block_volume() { local all="vol\.($RAW_PV|$RAW_ROAM_PV|$RAW_MOVER_PV)"; lacks "$A" "$all" && lacks "$B" "$all"; }
check "and their logical volumes from the groups of both nodes" eventually 90 no_block_volume

echo "== migration of a volume whose filesystem node B does not mount"
claim sick thin 100Mi
kubectl cordon "$B" >/dev/null
pod sick sick
check "a pod writes to a volume on ext4 of node A" sh -c "kubectl wait pod/sick --for=condition=Ready --timeout=240s && kubectl exec sick -- sh -c 'echo kept > /data/file && sync'"
kubectl uncordon "$B" >/dev/null
SICK_PV="$(jp '{.spec.volumeName}' pvc sick)"
kubectl delete pod sick --wait >/dev/null
check "and leaves it: nothing has its device open" eventually 90 is = "" lvs_on "$A" lv_device_open "vol.$SICK_PV"
# feature <octal byte>: writes the highest byte of the incompatible feature flags in the ext4
# superblock of the volume. When a bit is set there and the checksum of the superblock is not
# updated, no kernel mounts the filesystem. An older kernel refuses a filesystem made by a newer
# kernel in the same way.
feature() {
  docker exec "$A" sh -c "printf '\\$1' | dd of='/dev/mapper/${GROUP//-/--}-vol.${SICK_PV//-/--}' bs=1 seek=$((1024 + 0x60 + 3)) conv=notrunc,fsync 2>/dev/null"
}
check "its superblock is changed to one no kernel takes" feature 200
kubectl apply -f - >/dev/null <<YAML
apiVersion: local-path-csi.domik.fi/v1alpha1
kind: LocalVolumeMigration
metadata: {name: sick-there}
spec:
  claims: [sick]
  targetNode: $B
YAML
SICK_COPY="$SICK_PV-copy-$(lvmig '{.metadata.uid}' sick-there | cut -c1-8)"
copy_says() { kubectl get localcsiagentoperation "$SICK_COPY" -o jsonpath='{.status.state}: {.status.message}' | grep -Eq -- "$1"; }
check "node B says that it does not mount the copy of the volume" eventually 180 copy_says "^Failed: node $B does not mount the copy read-only: cannot mount .* as ext4"
sick_snapshots() { lvs_on "$A" lv_name | grep "^snap\.$SICK_PV\." | sort | xargs; }
SICK_SNAPSHOTS="$(sick_snapshots)" || true
check "node A has made one snapshot for it" test "$(wc -w <<<"$SICK_SNAPSHOTS")" = 1
# Wait 35 seconds: the agent tries again every 15 seconds.
sleep 35
check "and is asked for no other while node B tries its copy again" is = "$SICK_SNAPSHOTS" sick_snapshots
check "the copy still does not mount" eventually 30 copy_says '^Failed: .* does not mount the copy read-only'
check "the migration has not cut over" is = Precopying lvmig '{.status.phase}' sick-there
check "the volume is on node A still" is = "$A/$A/Ready" lv '{.spec.node}/{.status.node}/{.status.phase}' "$SICK_PV"
kubectl delete localvolumemigration sick-there --wait >/dev/null
check "a migration that is deleted takes its copy and its snapshot along" eventually 120 clean "$SICK_PV" "$A" "$B"
check "the superblock is put back as it was" feature 000
pod sick sick
check "a pod on node A has the volume and what was written to it" sh -c "kubectl wait pod/sick --for=condition=Ready --timeout=240s && test \"\$(kubectl exec sick -- cat /data/file)\" = kept && test \"\$(kubectl get pod sick -o jsonpath='{.spec.nodeName}')\" = $A"
kubectl delete pod sick --wait >/dev/null
kubectl delete pvc sick --wait >/dev/null
check "the volume is removed with its claim" eventually 120 lacks "$A" "vol\.$SICK_PV"

echo "== copies in parts"
# The agents now copy four parts of a volume at the same time. The setting is applied with a
# helm upgrade, so all checks above ran with one part, which is the default of the chart.
helm upgrade local-path-csi chart --namespace local-path-csi -f "$WORK/values.yaml" -f "$WORK/room.yaml" --set transfer.parallelism=4 >/dev/null || true
kubectl -n local-path-csi rollout status daemonset/local-path-csi-agent --timeout=240s >/dev/null || true
kubectl -n local-path-csi rollout status deployment/local-path-csi-controller --timeout=240s >/dev/null || true
says_parts() { jp '{.status.capabilities}' localpathnode "$1" | grep -q '"parts"'; }
both_say_parts() { says_parts "$A" && says_parts "$B"; }
check "the agents of both nodes say that they copy in parts" eventually 60 both_say_parts
# agent_said <node> <pattern>: succeeds when a line of the log of the agent of the node matches
# the pattern.
agent_said() { local log; log="$(kubectl -n local-path-csi logs "$(agent_of "$1")" -c local-path-csi)" && grep -Eq -- "$2" <<<"$log"; }
claim mover thin-xfs 400Mi
kubectl cordon "$B" >/dev/null
mover 1
check "a pod of a Deployment writes to a volume of the thin pool of node A" eventually 180 mover_ready_on "$A"
kubectl uncordon "$B" >/dev/null
WIDE_PV="$(jp '{.spec.volumeName}' pvc mover)"
check "it has written what the copy is to bring" eventually 60 mover_sh 'test "$(stat -c %s /data/blob)" = 104857600'
# Together with the blob of the Deployment this is more than three chunks of 64 MiB.
check "and more, enough for four parts" mover_sh 'dd if=/dev/urandom of=/data/more bs=1M count=120 2>/dev/null && sync'
WIDE="$(mover_sh 'cat /data/blob /data/more | md5sum')" || true
migrate wide "$B"
check "a migration of the volume succeeds" eventually 300 is = Succeeded lvmig '{.status.phase}' wide
check "node A planned its passes" agent_said "$A" "a pass over the blocks of the volume is planned .*volume=$WIDE_PV .*parts=4"
check "node B took them in four parts" agent_said "$B" "comes in parts .*volume=$WIDE_PV .*parts=4"
check "the volume is on node B" is = "$B/$B/Ready" lv '{.spec.node}/{.status.node}/{.status.phase}' "$WIDE_PV"
check "and so is the pod" eventually 180 mover_ready_on "$B"
check "it finds what the pod on node A wrote first" is = first mover_sh 'head -1 /data/log'
check "and what it wrote before the copy, whole" is = "$WIDE" mover_sh 'cat /data/blob /data/more | md5sum'
check "every line of the log is whole: nothing was cut in the middle" mover_sh '! grep -v "^first$" /data/log | grep -qv "[0-9][0-9]:[0-9][0-9]:[0-9][0-9] .* 20[0-9][0-9]$"'
check "node B keeps nothing half-done" clean "$WIDE_PV" "$B"
check "node A keeps no snapshot of the volume" eventually 90 clean "$WIDE_PV" "$A"
kubectl delete localvolumemigration wide --wait >/dev/null
kubectl delete deployment mover --wait >/dev/null
kubectl wait pods -l app=mover --for=delete --timeout=120s >/dev/null 2>&1 || true
kubectl delete pvc mover --wait >/dev/null

claim wide-roam thin-floating 400Mi
pod_on wide-roam wide-roam "$A"
check "a pod with a Floating volume of a thin pool starts" running wide-roam
WIDE_ROAM_PV="$(jp '{.spec.volumeName}' pvc wide-roam)"
# The files get modes that the kubelet does not change, as in the section "thin volume that
# follows its pod" above.
pod_sh wide-roam 'umask 002 && cd /data && dd if=/dev/urandom of=blob bs=1M count=150 2>/dev/null && echo payload > file && sync' || true
BEFORE="$(fingerprint wide-roam)" || true
WIDE_ROAM="$(pod_sh wide-roam 'md5sum < /data/blob')" || true
kubectl delete pod wide-roam --wait >/dev/null
pod_on wide-roam wide-roam "$B"
check "a pod that can run on the other node only starts there" running wide-roam
check "the volume has followed it" is = "$B/$B/1/Ready" lv '{.spec.node}/{.status.node}/{.status.moves}/{.status.phase}' "$WIDE_ROAM_PV"
check "in parts, as many as it has chunks for" agent_said "$B" "comes in parts .*volume=$WIDE_ROAM_PV .*parts=[34]"
check "what the pod wrote arrived whole" is = "$WIDE_ROAM" pod_sh wide-roam 'md5sum < /data/blob'
check "every file arrived as it was: contents, owners, modes, times" is = "$BEFORE" fingerprint wide-roam
check "the node that received it keeps nothing half-done" clean "$WIDE_ROAM_PV" "$B"
check "the node it left keeps no snapshot of it" eventually 90 clean "$WIDE_ROAM_PV" "$A"
kubectl delete pod wide-roam --wait >/dev/null
kubectl delete pvc wide-roam --wait >/dev/null

echo "== parts a migration asks for"
# The agents are configured for four parts. A migration that sets parallelism: 2 is copied in
# two parts, both in the warm copy and in the last pass.
claim mover thin-xfs 400Mi
kubectl cordon "$B" >/dev/null
mover 1
check "a pod of a Deployment writes to a volume of the thin pool of node A" eventually 180 mover_ready_on "$A"
kubectl uncordon "$B" >/dev/null
ASKED_PV="$(jp '{.spec.volumeName}' pvc mover)"
check "it has written what the copy is to bring" eventually 60 mover_sh 'test "$(stat -c %s /data/blob)" = 104857600'
check "and more, enough for several parts" mover_sh 'dd if=/dev/urandom of=/data/more bs=1M count=120 2>/dev/null && sync'
ASKED="$(mover_sh 'cat /data/blob /data/more | md5sum')" || true
# refused_with <parallelism>: succeeds when the API server rejects a migration with this
# parallelism and the error names spec.parallelism.
refused_with() { local said; said="$(migrate out-of-range "$B" "parallelism: $1" 2>&1)" && return 1; grep -q "spec.parallelism" <<<"$said"; }
check "a migration that asks for no part at all is not taken" refused_with 0
check "nor one that asks for more than a pass is given out in" refused_with 65
check "neither was made" gone localvolumemigration out-of-range
migrate asked "$B" "parallelism: 2"
check "a migration that asks for two parts succeeds" eventually 300 is = Succeeded lvmig '{.status.phase}' asked
# asked_of <type>: prints the spec.parallelism of the operations of that type on the volume.
# Each distinct value is printed once.
asked_of() { kubectl get localcsiagentoperations -l "local-path-csi.domik.fi/volume=$ASKED_PV" -o jsonpath="{range .items[?(@.spec.type==\"$1\")]}{.spec.parallelism}{\"\n\"}{end}" | sort -u; }
check "its warm copy carries what it asked for" is = 2 asked_of Copy
check "and so does its last pass" is = 2 asked_of Sync
check "node A planned the passes in two parts, not in the four of its configuration" agent_said "$A" "a pass over the blocks of the volume is planned .*volume=$ASKED_PV .*parts=2"
no_four() { test -n "$ASKED_PV" && test "$(kubectl -n local-path-csi logs "$(agent_of "$A")" -c local-path-csi | grep -c "is planned .*volume=$ASKED_PV .*parts=4")" = 0; }
check "none of them in four" no_four
check "node B took them in two parts" agent_said "$B" "comes in parts .*volume=$ASKED_PV .*parts=2"
check "the pod is on node B" eventually 180 mover_ready_on "$B"
check "it finds what it wrote before the copy, whole" is = "$ASKED" mover_sh 'cat /data/blob /data/more | md5sum'
check "node B keeps nothing half-done" clean "$ASKED_PV" "$B"
check "node A keeps no snapshot of the volume" eventually 90 clean "$ASKED_PV" "$A"
kubectl delete localvolumemigration asked --wait >/dev/null
kubectl delete deployment mover --wait >/dev/null
kubectl wait pods -l app=mover --for=delete --timeout=120s >/dev/null 2>&1 || true
kubectl delete pvc mover --wait >/dev/null

echo "== thin volume that becomes a volume of a StorageClass of another thin pool"
# to_class <migration> <claim> <StorageClass> [more of the spec]: creates a LocalVolumeMigration
# that changes the StorageClass of the volume of the claim.
to_class() {
  kubectl apply -f - >/dev/null <<YAML
apiVersion: local-path-csi.domik.fi/v1alpha1
kind: LocalVolumeMigration
metadata: {name: $1}
spec:
  claims: [$2]
  targetStorageClass: $3
  ${4:-}
YAML
}
# swap_ready: succeeds when the pod of the Deployment is ready on the node where its volume was
# when the section began.
swap_ready() { mover_ready_on "$SWAP_NODE"; }
# in_thin_pool <thin pool>: succeeds when the logical volume of the volume is in that thin pool
# of its node.
in_thin_pool() { test "$(lvs_on "$SWAP_NODE" pool_lv "vol.$SWAP_PV")" = "$1"; }
# trashed_in <thin pool>: succeeds when the volume is in the trash of that thin pool of the
# node.
trashed_in() { lvs_on "$SWAP_NODE" lv_name,pool_lv | grep -Eqx -- "trash\.$SWAP_PV\.[0-9]+$1"; }
claim mover thin 300Mi
mover 1
check "a pod of a Deployment writes to a volume of a thin pool" eventually 180 kubectl wait pods -l app=mover --for=condition=Ready --timeout=5s
SWAP_PV="$(jp '{.spec.volumeName}' pvc mover)"
SWAP_NODE="$(lv '{.status.node}' "$SWAP_PV")"
check "it has written what the copy is to bring" eventually 60 mover_sh 'test "$(stat -c %s /data/blob)" = 104857600'
SWAP_BLOB="$(mover_sh 'md5sum < /data/blob')" || true
check "its logical volume is of the first thin pool" in_thin_pool pool
to_class swap-small mover thin-small
SWAP_COPY="$SWAP_PV-copy-$(lvmig '{.metadata.uid}' swap-small | cut -c1-8)"
check "a migration copies the volume into the other thin pool of its node while the pod writes" eventually 240 is = "Copied/$SWAP_NODE/$SWAP_NODE/small" jp '{.status.state}/{.spec.node}/{.spec.copy.sourceNode}/{.spec.copy.description.pool}' localcsiagentoperation "$SWAP_COPY"
check "and compares the copy with the snapshot it names" sh -c "test -n \"\$(kubectl get localcsiagentoperation $SWAP_COPY -o jsonpath='{.status.token}')\" && test -n \"\$(kubectl get localcsiagentoperation $SWAP_COPY -o jsonpath='{.status.verifiedAt}')\""
check "it succeeds" eventually 300 is = Succeeded lvmig '{.status.phase}' swap-small
check "the volume is of the other StorageClass and pool, on its node, after one hand over" is = "thin-small/small/$SWAP_NODE/$SWAP_NODE/1/Ready" lv '{.spec.storageClass}/{.spec.pool}/{.spec.node}/{.status.node}/{.status.moves}/{.status.phase}' "$SWAP_PV"
check "nothing is on record of what it was" is = "" lv '{.status.from}' "$SWAP_PV"
check "its logical volume is of the other thin pool" in_thin_pool small
check "what it was is kept in the trash, in the thin pool of before" eventually 60 trashed_in pool
check "the pod is back on its node" eventually 180 swap_ready
check "on ext4" mounted deploy/mover '^ext4 rw,'
check "it finds what the pod of before wrote first" is = first mover_sh 'head -1 /data/log'
check "and what it wrote before the copy, whole" is = "$SWAP_BLOB" mover_sh 'md5sum < /data/blob'
check "every line of the log is whole: nothing was cut in the middle" mover_sh '! grep -v "^first$" /data/log | grep -qv "[0-9][0-9]:[0-9][0-9]:[0-9][0-9] .* 20[0-9][0-9]$"'
LINES="$(mover_sh 'wc -l < /data/log')" || LINES=0
check "and goes on writing" sh -c "sleep 2; test \"\$(kubectl exec deploy/mover -- sh -c 'wc -l < /data/log')\" -gt $LINES"
check "the migration says how long the volume could not be mounted" test "$(lvmig '{.status.downtimeSeconds}' swap-small)" -ge 0
check "the node keeps no copy half-done and no snapshot of the volume" eventually 90 clean "$SWAP_PV" "$SWAP_NODE"

# Change the StorageClass back.
to_class swap-thin mover thin
check "a migration back to the StorageClass of the claim succeeds" eventually 300 is = Succeeded lvmig '{.status.phase}' swap-thin
check "the volume is in the thin pool of before, after two hand overs" is = "thin/thin/$SWAP_NODE/2/Ready" lv '{.spec.storageClass}/{.spec.pool}/{.status.node}/{.status.moves}/{.status.phase}' "$SWAP_PV"
check "and so is its logical volume" in_thin_pool pool
check "what it was in the other thin pool is kept in its trash" eventually 60 trashed_in small
check "the pod is back" eventually 180 swap_ready
check "with every byte" is = "$SWAP_BLOB" mover_sh 'md5sum < /data/blob'
check "the node keeps no copy half-done and no snapshot of the volume" eventually 90 clean "$SWAP_PV" "$SWAP_NODE"

# A change of StorageClass that is cancelled.
mover 60
check "a pod that takes a minute to stop runs on the node" eventually 180 swap_ready
to_class swap-late mover thin-small "cutoverTimeout: 15s"
check "a migration whose pod does not stop within its cutoverTimeout fails" eventually 300 is = Failed lvmig '{.status.phase}' swap-late
check "and says why" sh -c "kubectl get localvolumemigration swap-late -o jsonpath='{.status.message}' | grep -q 'not let go within 15s'"
check "the volume is what it was" is = "thin/thin/$SWAP_NODE/2/" lv '{.spec.storageClass}/{.spec.pool}/{.status.node}/{.status.moves}/{.status.from}' "$SWAP_PV"
check "its logical volume is where it was" in_thin_pool pool
check "nothing of the copy stays, nor a snapshot" eventually 120 clean "$SWAP_PV" "$SWAP_NODE"
check "its pod comes back" eventually 180 swap_ready
check "with its data" is = "$SWAP_BLOB" mover_sh 'md5sum < /data/blob'
kubectl delete localvolumemigration swap-small swap-thin swap-late --wait >/dev/null
kubectl delete deployment mover --wait >/dev/null
kubectl wait pods -l app=mover --for=delete --timeout=120s >/dev/null 2>&1 || true

# A volume copied as blocks arrives with the old mode on its root directory. The agent must
# set the mode of the new StorageClass (0711) after the hand over. The kubelet adds group bits
# because of the fsGroup of the pod, so the checks look only at the last digit: 0 before, 1 after.
mover 1
check "a pod runs on the volume again" eventually 180 swap_ready
check "the root of its volume lets no other user in" mover_sh 'stat -c %a /data | grep -q "0$"'
to_class swap-mode mover thin-small-open
check "a migration to a StorageClass of the other thin pool and of another dirMode succeeds" eventually 300 is = Succeeded lvmig '{.status.phase}' swap-mode
check "its logical volume is of the other thin pool" in_thin_pool small
check "the pod is back" eventually 180 swap_ready
check "the root of its volume has the mode of its new StorageClass" eventually 120 mover_sh 'stat -c %a /data | grep -q "1$"'
check "with every byte" is = "$SWAP_BLOB" mover_sh 'md5sum < /data/blob'
kubectl delete localvolumemigration swap-mode --wait >/dev/null
kubectl delete deployment mover --wait >/dev/null
kubectl wait pods -l app=mover --for=delete --timeout=120s >/dev/null 2>&1 || true
kubectl delete pvc mover --wait >/dev/null
check "the volume is removed when its claim is" eventually 120 gone localpathvolume "$SWAP_PV"

echo "== volume that goes between a pool of directories and a thin pool, and to another filesystem"
# Each node gets a directory pool without quotas. The driver gets the new pool with a helm
# upgrade.
cat >"$WORK/tree.yaml" <<YAML
pools:
  - {name: thin, backend: thinLvm, volumeGroup: "vg-{node}", thinPool: pool}
  - {name: nowhere, backend: thinLvm, volumeGroup: "vg-{node}", thinPool: no-such-pool}
  - {name: small, backend: thinLvm, volumeGroup: "vg-{node}", thinPool: small, overcommit: 2}
  - {name: dirs, path: /var/lib/local-path-csi-dirs, quota: false, requireMountpoint: false}
storageClasses:
  - {name: thin, pool: thin}
  - {name: thin-xfs, pool: thin, fsType: xfs, mountOptions: [noatime]}
  - {name: thin-kept, pool: thin, fsType: xfs, mountOptions: [noatime], deleteGracePeriod: 1h}
  - {name: thin-floating, pool: thin, mobility: Floating}
  - {name: thin-nodiscard, pool: thin, mountOptions: [nodiscard]}
  - {name: thin-small, pool: small}
  - {name: dirs, pool: dirs}
YAML
for node in "$A" "$B"; do docker exec "$node" mkdir -p /var/lib/local-path-csi-dirs; done
helm upgrade local-path-csi chart --namespace local-path-csi -f "$WORK/values.yaml" -f "$WORK/tree.yaml" --set transfer.parallelism=4 >/dev/null || true
kubectl -n local-path-csi rollout status daemonset/local-path-csi-agent --timeout=240s >/dev/null || true
kubectl -n local-path-csi rollout status deployment/local-path-csi-controller --timeout=240s >/dev/null || true
dirs_ready() { test "$(jp '{.status.pools[?(@.name=="dirs")].state}' localpathnode "$1")" = Ready; }
both_have_dirs() { dirs_ready "$A" && dirs_ready "$B"; }
check "the pool of directories is Ready on both nodes" eventually 120 both_have_dirs
# in_dirs: succeeds when the volume is a directory in the directory pool of its node and has no
# logical volume.
in_dirs() { docker exec "$SWAP_NODE" test -d "/var/lib/local-path-csi-dirs/volumes/$SWAP_PV" && lacks "$SWAP_NODE" "vol\.$SWAP_PV"; }
# trashed_in_dirs: succeeds when the volume is in the trash of the directory pool of the node,
# with its data, and no longer among the volumes of the pool.
trashed_in_dirs() { docker exec "$SWAP_NODE" sh -c "test ! -e /var/lib/local-path-csi-dirs/volumes/$SWAP_PV && test -f /var/lib/local-path-csi-dirs/trash/$SWAP_PV.*/data/blob"; }
# whole_log: succeeds when every line of the log is complete.
whole_log() { mover_sh '! grep -v "^first$" /data/log | grep -qv "[0-9][0-9]:[0-9][0-9]:[0-9][0-9] .* 20[0-9][0-9]$"'; }
claim mover dirs 300Mi
mover 1
check "a pod of a Deployment writes to a volume of a pool of directories" eventually 180 kubectl wait pods -l app=mover --for=condition=Ready --timeout=5s
SWAP_PV="$(jp '{.spec.volumeName}' pvc mover)"
SWAP_NODE="$(lv '{.status.node}' "$SWAP_PV")"
check "it has written what the copy is to bring" eventually 60 mover_sh 'test "$(stat -c %s /data/blob)" = 104857600'
SWAP_BLOB="$(mover_sh 'md5sum < /data/blob')" || true
# The file gets a mode that the kubelet does not change. With fsGroup the kubelet adds group
# read and write to every file each time a pod mounts the volume.
SWAP_OWNER="$(mover_sh 'chmod 660 /data/blob && stat -c "%u %g %a" /data/blob')" || true
check "its volume is a directory" in_dirs

# Move the volume into the thin pool. The agent makes a filesystem for the copy and copies the
# files into it.
to_class tree-thin mover thin
SWAP_COPY="$SWAP_PV-copy-$(lvmig '{.metadata.uid}' tree-thin | cut -c1-8)"
check "a migration copies the directory into a thin pool of its node while the pod writes" eventually 240 is = "Copied/$SWAP_NODE/$SWAP_NODE/thin" jp '{.status.state}/{.spec.node}/{.spec.copy.sourceNode}/{.spec.copy.description.pool}' localcsiagentoperation "$SWAP_COPY"
check "it succeeds" eventually 300 is = Succeeded lvmig '{.status.phase}' tree-thin
check "the volume is of the StorageClass of the thin pool, on its node, after one hand over" is = "thin/thin/$SWAP_NODE/$SWAP_NODE/1/Ready" lv '{.spec.storageClass}/{.spec.pool}/{.spec.node}/{.status.node}/{.status.moves}/{.status.phase}' "$SWAP_PV"
check "nothing is on record of what it was" is = "" lv '{.status.from}' "$SWAP_PV"
check "it is a logical volume of the thin pool" in_thin_pool pool
check "the directory it was is kept in the trash of its pool" eventually 60 trashed_in_dirs
check "the pod is back on its node" eventually 180 swap_ready
check "on ext4" mounted deploy/mover '^ext4 rw,'
check "it finds what the pod of before wrote first" is = first mover_sh 'head -1 /data/log'
check "and what it wrote before the copy, whole" is = "$SWAP_BLOB" mover_sh 'md5sum < /data/blob'
check "every line of the log is whole: nothing was cut in the middle" whole_log
check "the files have the owner and the mode they had" is = "$SWAP_OWNER" mover_sh 'stat -c "%u %g %a" /data/blob'
LINES="$(mover_sh 'wc -l < /data/log')" || LINES=0
check "and goes on writing" sh -c "sleep 2; test \"\$(kubectl exec deploy/mover -- sh -c 'wc -l < /data/log')\" -gt $LINES"
check "the node keeps no copy half-done and no snapshot of the volume" eventually 90 clean "$SWAP_PV" "$SWAP_NODE"

# Change the filesystem inside the thin pool that the volume is in. While the pod writes, the
# files are read from a snapshot of the volume. After the pod has stopped, they are read from
# the volume itself.
to_class tree-xfs mover thin-xfs
check "a migration to a StorageClass of another filesystem in the same thin pool succeeds" eventually 300 is = Succeeded lvmig '{.status.phase}' tree-xfs
check "the volume is of that StorageClass, in its thin pool, after two hand overs" is = "thin-xfs/thin/xfs/$SWAP_NODE/2/Ready" lv '{.spec.storageClass}/{.spec.pool}/{.spec.fsType}/{.status.node}/{.status.moves}/{.status.phase}' "$SWAP_PV"
check "its logical volume is of the same thin pool" in_thin_pool pool
check "and says XFS" tagged_on "$SWAP_NODE" "$SWAP_PV" '^fs=xfs$'
check "what it was on ext4 is kept in the trash of the thin pool" eventually 60 trashed_in pool
check "the pod is back on its node" eventually 180 swap_ready
check "on XFS, with the mount options of its StorageClass" mounted deploy/mover '^xfs rw,' noatime
check "with every byte" is = "$SWAP_BLOB" mover_sh 'md5sum < /data/blob'
check "the lost+found of the ext4 it was did not come along" mover_sh 'test ! -e /data/lost+found'
check "every line of the log is whole" whole_log
check "the node keeps no copy half-done and no snapshot of the volume" eventually 90 clean "$SWAP_PV" "$SWAP_NODE"

# A change of filesystem that is cancelled. The copy is in the same thin pool as the volume.
mover 60
check "a pod that takes a minute to stop runs on the node" eventually 180 swap_ready
to_class tree-late mover thin "cutoverTimeout: 15s"
check "a migration back to ext4 whose pod does not stop within its cutoverTimeout fails" eventually 300 is = Failed lvmig '{.status.phase}' tree-late
check "and says why" sh -c "kubectl get localvolumemigration tree-late -o jsonpath='{.status.message}' | grep -q 'not let go within 15s'"
check "the volume is what it was" is = "thin-xfs/thin/xfs/$SWAP_NODE/2/" lv '{.spec.storageClass}/{.spec.pool}/{.spec.fsType}/{.status.node}/{.status.moves}/{.status.from}' "$SWAP_PV"
check "its logical volume still says XFS" tagged_on "$SWAP_NODE" "$SWAP_PV" '^fs=xfs$'
check "the copy that lay next to it is gone, and no snapshot stays" eventually 120 clean "$SWAP_PV" "$SWAP_NODE"
check "its pod comes back" eventually 180 swap_ready
check "on XFS" mounted deploy/mover '^xfs rw,'
check "with its data" is = "$SWAP_BLOB" mover_sh 'md5sum < /data/blob'
mover 1
check "a pod that stops at once takes its place" eventually 240 swap_ready

# Move the volume out of the thin pool, into a directory again.
to_class tree-dirs mover dirs
check "a migration back to the StorageClass of the pool of directories succeeds" eventually 300 is = Succeeded lvmig '{.status.phase}' tree-dirs
check "the volume is of that StorageClass, with no filesystem of its own, after three hand overs" is = "dirs/dirs//$SWAP_NODE/3/Ready" lv '{.spec.storageClass}/{.spec.pool}/{.spec.fsType}/{.status.node}/{.status.moves}/{.status.phase}' "$SWAP_PV"
check "it is a directory again" eventually 60 in_dirs
check "what it was on XFS is kept in the trash of the thin pool" eventually 60 trashed_in pool
check "the pod is back on its node" eventually 180 swap_ready
check "with every byte" is = "$SWAP_BLOB" mover_sh 'md5sum < /data/blob'
check "every line of the log is whole" whole_log
check "the node keeps no copy half-done and no snapshot of the volume" eventually 90 clean "$SWAP_PV" "$SWAP_NODE"
kubectl delete localvolumemigration tree-thin tree-xfs tree-late tree-dirs --wait >/dev/null
kubectl delete deployment mover --wait >/dev/null
kubectl wait pods -l app=mover --for=delete --timeout=120s >/dev/null 2>&1 || true
kubectl delete pvc mover --wait >/dev/null
check "the volume is removed when its claim is" eventually 120 gone localpathvolume "$SWAP_PV"

echo "== volume that does not fit into the filesystem of its new StorageClass"
# 146 MiB of files in a volume of 150 MiB. A directory holds them, but an ext4 filesystem made
# on 150 MiB does not.
claim mover dirs 150Mi
mover 1
check "a pod of a Deployment writes to a volume of a pool of directories" eventually 180 kubectl wait pods -l app=mover --for=condition=Ready --timeout=5s
SWAP_PV="$(jp '{.spec.volumeName}' pvc mover)"
SWAP_NODE="$(lv '{.status.node}' "$SWAP_PV")"
check "it has written its first 100 MiB" eventually 60 mover_sh 'test "$(stat -c %s /data/blob)" = 104857600'
check "and 46 MiB more" mover_sh 'dd if=/dev/urandom of=/data/more bs=1M count=46 2>/dev/null && sync'
FULL_POD="$(kubectl get pods -l app=mover -o jsonpath='{.items[0].metadata.uid}')"
to_class tree-full mover thin
check "a migration into a thin pool fails" eventually 300 is = Failed lvmig '{.status.phase}' tree-full
check "it says that the volume does not fit into its copy" sh -c "kubectl get localvolumemigration tree-full -o 'jsonpath={.status.message}' | grep -q 'does not fit into its copy in pool thin'"
check "its copy has said so itself, not by its words" is = NoRoom jp '{.status.reason}' localcsiagentoperation "$SWAP_PV-copy-$(lvmig '{.metadata.uid}' tree-full | cut -c1-8)"
check "no pod was stopped for it" is = "$FULL_POD" kubectl get pods -l app=mover -o 'jsonpath={.items[*].metadata.uid}'
check "the volume is what it was" is = "dirs/dirs/$SWAP_NODE/0/" lv '{.spec.storageClass}/{.spec.pool}/{.status.node}/{.status.moves}/{.status.from}' "$SWAP_PV"
check "nothing of the copy stays" eventually 120 clean "$SWAP_PV" "$SWAP_NODE"
check "the pod has its data" is = 48234496 mover_sh 'stat -c %s /data/more'
kubectl delete localvolumemigration tree-full --wait >/dev/null

echo "== volume of more files than the filesystem of its new StorageClass holds"
# The bytes fit now, but the files do not: an ext4 filesystem is made with a fixed number of
# inodes, and each file takes one.
check "the pod frees the bytes that did not fit" mover_sh 'rm /data/more && sync'
# An ext4 filesystem of 150 MiB is made with about 38 thousand inodes.
check "the pod makes more files than an ext4 of the size of the volume holds" mover_sh 'mkdir /data/many && cd /data/many && seq 60000 | xargs touch && sync'
to_class tree-files mover thin
check "a migration into a thin pool fails" eventually 300 is = Failed lvmig '{.status.phase}' tree-files
check "it says that the copy takes no more files" sh -c "kubectl get localvolumemigration tree-files -o 'jsonpath={.status.message}' | grep -q 'does not fit into its copy in pool thin.*takes no more files'"
check "its copy has said so itself, not by its words" is = NoFiles jp '{.status.reason}' localcsiagentoperation "$SWAP_PV-copy-$(lvmig '{.metadata.uid}' tree-files | cut -c1-8)"
check "no pod was stopped for it" is = "$FULL_POD" kubectl get pods -l app=mover -o 'jsonpath={.items[*].metadata.uid}'
check "the volume is what it was" is = "dirs/dirs/$SWAP_NODE/0/" lv '{.spec.storageClass}/{.spec.pool}/{.status.node}/{.status.moves}/{.status.from}' "$SWAP_PV"
check "nothing of the copy stays" eventually 120 clean "$SWAP_PV" "$SWAP_NODE"
check "the pod has its files" is = 60000 mover_sh 'ls /data/many | wc -l'
kubectl delete localvolumemigration tree-files --wait >/dev/null
kubectl delete deployment mover --wait >/dev/null
kubectl wait pods -l app=mover --for=delete --timeout=120s >/dev/null 2>&1 || true
kubectl delete pvc mover --wait >/dev/null
check "the volume is removed when its claim is" eventually 120 gone localpathvolume "$SWAP_PV"

echo "== claim and PersistentVolume made again for a volume that changed its pool"
GROUP_KEY="local-path-csi.domik.fi"
# database <StorageClass>: creates a StatefulSet whose claim template names the StorageClass.
database() {
  kubectl apply -f - >/dev/null <<YAML
apiVersion: apps/v1
kind: StatefulSet
metadata: {name: db}
spec:
  replicas: 1
  serviceName: db
  selector: {matchLabels: {app: db}}
  template:
    metadata: {labels: {app: db}}
    spec:
      terminationGracePeriodSeconds: 1
      securityContext: {runAsUser: 1000, runAsGroup: 1000, fsGroup: 2000}
      containers:
        - name: app
          image: "busybox:1.37"
          command: [sleep, infinity]
          volumeMounts: [{name: data, mountPath: /data}]
  volumeClaimTemplates:
    - metadata: {name: data}
      spec: {accessModes: [ReadWriteOnce], storageClassName: $1, resources: {requests: {storage: 300Mi}}}
YAML
}
db_ready() { kubectl wait pod/db-0 --for=condition=Ready --timeout=5s; }
# labelled <kind> <name>: prints the labels of the object that name the StorageClass and the
# pool of its volume, as "<storage-class>/<pool>".
labelled() { jp "{.metadata.labels.${GROUP_KEY//./\\.}/storage-class}/{.metadata.labels.${GROUP_KEY//./\\.}/pool}" "$1" "$2"; }
# without_database: deletes the StatefulSet, its claim and its PersistentVolume. The
# PersistentVolume has the reclaim policy Retain, so the volume itself stays.
without_database() {
  kubectl delete statefulset db --wait >/dev/null
  kubectl wait pod/db-0 --for=delete --timeout=120s >/dev/null 2>&1 || true
  kubectl delete pvc data-db-0 --wait >/dev/null
  kubectl delete pv "$LINE_PV" --wait --timeout=120s >/dev/null
}
database dirs
check "a pod of a StatefulSet starts with a volume of a pool of directories" eventually 180 db_ready
check "and writes" pod_sh db-0 'echo kept > /data/file && sync'
LINE_PV="$(jp '{.spec.volumeName}' pvc data-db-0)"
LINE_NODE="$(lv '{.status.node}' "$LINE_PV")"
to_class line-thin data-db-0 thin
check "a migration makes the volume one of a StorageClass of a thin pool" eventually 300 is = Succeeded lvmig '{.status.phase}' line-thin
check "the pod is back" eventually 180 db_ready
check "the claim names the StorageClass of before, and says the one of its volume in labels" eventually 60 is = "dirs thin/thin" sh -c "kubectl get pvc data-db-0 -o 'jsonpath={.spec.storageClassName} '; kubectl get pvc data-db-0 -o 'jsonpath={.metadata.labels.${GROUP_KEY//./\\.}/storage-class}/{.metadata.labels.${GROUP_KEY//./\\.}/pool}'"
check "and so does the PersistentVolume" eventually 60 is = thin/thin labelled pv "$LINE_PV"
# These are the steps of docs/migration.md, "Make the claim and the PersistentVolume again".
kubectl patch pv "$LINE_PV" -p '{"spec":{"persistentVolumeReclaimPolicy":"Retain"}}' >/dev/null
without_database
check "the volume stays when its objects are removed, a logical volume of the thin pool" sh -c "sleep 5; test \"\$(kubectl get localpathvolume $LINE_PV -o 'jsonpath={.status.phase}/{.spec.storageClass}')\" = Ready/thin"
check "with its logical volume" has "$LINE_NODE" "vol\.$LINE_PV"
kubectl annotate localpathvolume "$LINE_PV" "$GROUP_KEY/recreate-pv=true" >/dev/null
check "asked for, its PersistentVolume is made again" kubectl wait --for=create "pv/$LINE_PV" --timeout=120s
check "of the StorageClass the volume is of, with its filesystem, reserved for the claim of the StatefulSet" is = "thin/ext4/Retain/default/data-db-0" jp '{.spec.storageClassName}/{.spec.csi.fsType}/{.spec.persistentVolumeReclaimPolicy}/{.spec.claimRef.namespace}/{.spec.claimRef.name}' pv "$LINE_PV"
database thin
check "the StatefulSet whose template names the new StorageClass starts" eventually 180 db_ready
check "its claim is of that StorageClass and has the volume of before" is = "thin/$LINE_PV" jp '{.spec.storageClassName}/{.spec.volumeName}' pvc data-db-0
check "the pod finds its data" is = kept pod_sh db-0 'cat /data/file'
check "on the filesystem of the thin volume" mounted db-0 '^ext4 rw,'
# Wait 15 seconds: this is longer than the controller needs to check every volume.
sleep 15
check "the claim needs no labels now" is = "/" labelled pvc data-db-0
check "nor does the PersistentVolume" is = "/" labelled pv "$LINE_PV"

echo "== volume that changed its pool and is brought back from its data"
without_database
check "the volume is given to nobody" eventually 60 is = "" lv '{.status.attachedNode}' "$LINE_PV"
# The LocalPathVolume is deleted by force while its agent is paused. A running agent would put
# its finalizer back, or would treat the deletion as intended and remove the data.
docker pause "$LINE_NODE" >/dev/null
kubectl patch localpathvolume "$LINE_PV" --type=merge -p '{"metadata":{"finalizers":null}}' >/dev/null
kubectl delete localpathvolume "$LINE_PV" --wait >/dev/null
docker unpause "$LINE_NODE" >/dev/null
check "the agent brings the LocalPathVolume back, as an orphan" eventually 180 is = "Orphaned/$LINE_NODE" lv '{.status.phase}/{.spec.node}' "$LINE_PV"
check "as a volume of the StorageClass it had become, not of the one it was made with" is = "thin/thin/ext4/default/data-db-0" lv '{.spec.storageClass}/{.spec.pool}/{.spec.fsType}/{.spec.claim.namespace}/{.spec.claim.name}' "$LINE_PV"
kubectl annotate localpathvolume "$LINE_PV" "$GROUP_KEY/restore-approved=true" >/dev/null
check "approved, it gets a PersistentVolume of that StorageClass" eventually 60 is = "thin/ext4/default/data-db-0" jp '{.spec.storageClassName}/{.spec.csi.fsType}/{.spec.claimRef.namespace}/{.spec.claimRef.name}' pv "$LINE_PV"
database thin
check "the StatefulSet of the new StorageClass starts" eventually 240 db_ready
check "with the volume that was brought back" is = "thin/$LINE_PV" jp '{.spec.storageClassName}/{.spec.volumeName}' pvc data-db-0
check "and its data" is = kept pod_sh db-0 'cat /data/file'
kubectl patch pv "$LINE_PV" -p '{"spec":{"persistentVolumeReclaimPolicy":"Delete"}}' >/dev/null
kubectl delete localvolumemigration line-thin --wait >/dev/null
kubectl delete statefulset db --wait >/dev/null
kubectl wait pod/db-0 --for=delete --timeout=120s >/dev/null 2>&1 || true
kubectl delete pvc data-db-0 --wait >/dev/null
check "set back to Delete, the PersistentVolume goes with its claim, and the volume with it" eventually 120 gone localpathvolume "$LINE_PV"

if [ "$FAILED" != 0 ] && [ "${DEBUG:-0}" = 1 ]; then
  echo "== diagnostics"
  kubectl get localpathnodes,localpathvolumes,localvolumemigrations,localcsiagentoperations,pv,pvc,pods -A -o wide 2>&1 | tail -60
  kubectl -n local-path-csi logs deployment/local-path-csi-controller -c local-path-csi --tail=30 2>&1
  kubectl -n local-path-csi logs -l app.kubernetes.io/component=agent -c local-path-csi --prefix --tail=60 2>&1
  kubectl get events -A --sort-by=.lastTimestamp 2>&1 | tail -25
  lvm_of_image lvs -a -o vg_name,lv_name,lv_size,lv_active,lv_tags "$GROUP" "$OTHER_GROUP" 2>&1 | tail -30
fi
exit "$FAILED"
