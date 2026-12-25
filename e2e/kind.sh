#!/usr/bin/env bash
# End-to-end test of the driver on a kind cluster. The cluster has two workers. Each worker has a
# pool on XFS with project quota, on a loop device. The chart is installed with plain helm.
#
#   e2e/kind.sh             # build the image, create the cluster, test, delete the cluster
#   KEEP=1 e2e/kind.sh      # keep the cluster after the test (the kubeconfig path is printed)
#   DEBUG=1 e2e/kind.sh     # print objects, logs and events when a check fails
#
# Env:
#   BUILDER                  the buildx builder that builds the image
#   PREBUILT                 test this image instead of building one: a local image or a reference
#                            to pull
#   KIND_IMAGE               the node image; it selects the Kubernetes version
#   API_GROUP, DRIVER_NAME   install the chart with these values instead of its defaults
set -Eeuo pipefail

cd "$(dirname "$0")/.."
CLUSTER=local-path-csi-e2e
IMAGE=local-path-csi:e2e
WORK="$(mktemp -d -t local-path-csi-e2e.XXXXXX)"
export KUBECONFIG="$WORK/kubeconfig"
WORKERS=("$CLUSTER-worker" "$CLUSTER-worker2")
FAILED=0
# If API_GROUP or DRIVER_NAME is set, the script passes it to the chart. If it is not set, the
# chart is installed with its default, and the default must be the value that is set below.
NAMES=()
[ -z "${API_GROUP:-}" ] || NAMES+=(--set "apiGroup=$API_GROUP")
[ -z "${DRIVER_NAME:-}" ] || NAMES+=(--set "driverName=$DRIVER_NAME")
API_GROUP="${API_GROUP:-local-path-csi.domik.fi}"
DRIVER_NAME="${DRIVER_NAME:-local-path.csi.domik.fi}"

cleanup() {
  if [ "${KEEP:-0}" = 1 ]; then
    echo "cluster kept: export KUBECONFIG=$KUBECONFIG; delete with: kind delete cluster --name $CLUSTER"
    return
  fi
  kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true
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
node_sh() { docker exec "$1" sh -c "$2"; }
pod_sh() { kubectl exec "$1" -- sh -c "$2"; }
# jp <jsonpath> <kubectl get arguments...>: prints the jsonpath of the object.
jp() { local path="$1"; shift; kubectl get "$@" -o "jsonpath=$path"; }
# is <operator> <expected> <command...>: runs the command and compares its output with the
# expected value, using the operator of `test`. Under `eventually` the command runs again on
# every retry.
is() { local operator="$1" expected="$2"; shift 2; test "$("$@" 2>/dev/null)" "$operator" "$expected"; }
count() { "$@" | wc -l; }
# gone <kubectl get arguments...>: succeeds when the object does not exist.
gone() { ! kubectl get "$@" >/dev/null 2>&1; }
# metric <controller|agent> <node of the agent, or ""> <series>: prints the value of a series. It
# reads the metrics page of the pod through the API server.
metric() {
  local pod
  pod="$(kubectl -n local-path-csi get pods -l "app.kubernetes.io/component=$1" ${2:+--field-selector "spec.nodeName=$2"} -o jsonpath='{.items[0].metadata.name}')"
  kubectl get --raw "/api/v1/namespaces/local-path-csi/pods/$pod:9753/proxy/metrics" | awk -v series="$3" 'index($0, series " ") == 1 {print $2}'
}
# event <reason> <text>: succeeds when an event with this reason contains the text.
event() { kubectl get events -A --field-selector "reason=$1" -o jsonpath='{.items[*].message}' | grep -q -- "$2"; }
# readiness <volume>: prints the Ready condition of a LocalPathVolume as status/reason.
readiness() { jp '{.status.conditions[?(@.type=="Ready")].status}/{.status.conditions[?(@.type=="Ready")].reason}' localpathvolume "$1"; }
# applied <volume>: succeeds when the Ready condition describes the current spec of the volume:
# its observedGeneration equals metadata.generation.
applied() { test "$(jp '{.metadata.generation}' localpathvolume "$1")" = "$(jp '{.status.conditions[?(@.type=="Ready")].observedGeneration}' localpathvolume "$1")"; }
# labelled <volume>: prints the nodes that have the label of the volume, sorted by name.
labelled() { kubectl get nodes -l "volume.$API_GROUP/$1=true" -o jsonpath='{.items[*].metadata.name}'; }
# asks_for_label <volume>: succeeds when the node affinity of the PersistentVolume requires the
# label of the volume and nothing else.
asks_for_label() {
  test "$(jp '{.spec.nodeAffinity.required.nodeSelectorTerms[*].matchExpressions[*].key}/{.spec.nodeAffinity.required.nodeSelectorTerms[*].matchExpressions[*].operator}/{.spec.nodeAffinity.required.nodeSelectorTerms[*].matchExpressions[*].values[*]}' pv "$1")" = "volume.$API_GROUP/$1/In/true"
}
# provisioned <volume>: succeeds when the agent reports the volume as Provisioned for its current
# spec.
provisioned() { test "$(readiness "$1")" = True/Provisioned && applied "$1"; }

echo "== image"
if [ -n "${PREBUILT:-}" ]; then
  docker image inspect "$PREBUILT" >/dev/null 2>&1 || docker pull -q "$PREBUILT" >/dev/null
  docker tag "$PREBUILT" "$IMAGE"
else
  docker buildx build ${BUILDER:+--builder "$BUILDER"} --provenance=false --sbom=false -t "$IMAGE" --load . >"$WORK/build.log" 2>&1 \
    || { tail -30 "$WORK/build.log"; exit 1; }
fi

echo "== cluster"
mkdir "$WORK/disks"
# The script makes the filesystems outside the nodes, because the node image has no mkfs.xfs.
docker run --rm -v "$WORK/disks:/disks" docker.io/library/alpine:3.22 sh -ec '
  apk add -q --no-progress xfsprogs >/dev/null
  for n in 1 2; do truncate -s 1G /disks/$n.img; mkfs.xfs -q /disks/$n.img; done'
cat >"$WORK/kind.yaml" <<YAML
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
  - role: control-plane
  - role: worker
    extraMounts: [{hostPath: $WORK/disks/1.img, containerPath: /disk.img}]
  - role: worker
    extraMounts: [{hostPath: $WORK/disks/2.img, containerPath: /disk.img}]
YAML
kind create cluster --name "$CLUSTER" --config "$WORK/kind.yaml" ${KIND_IMAGE:+--image "$KIND_IMAGE"} --wait 120s >"$WORK/kind.log" 2>&1 \
  || { cat "$WORK/kind.log"; exit 1; }
kind load docker-image "$IMAGE" --name "$CLUSTER" >/dev/null 2>&1
for node in "${WORKERS[@]}"; do
  # With "-o loop" the kernel detaches the loop device when the node container is deleted and the
  # mount disappears with it.
  node_sh "$node" '
    for i in $(seq 0 63); do [ -e /dev/loop$i ] || mknod /dev/loop$i b 7 $i; done
    mkdir -p /mnt/local-path-csi /var/lib/local-path-csi-plain
    mount -o loop,prjquota /disk.img /mnt/local-path-csi'
  kubectl label node "$node" local-path-csi.domik.fi/storage= >/dev/null
done
echo "kubernetes $(kubectl version -o json | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["serverVersion"]["gitVersion"])'), kernel $(uname -r)"

echo "== install"
cat >"$WORK/values.yaml" <<YAML
image: {repository: local-path-csi, tag: e2e, pullPolicy: Never}
pools:
  - {name: default, path: /mnt/local-path-csi}
  - {name: plain, path: /var/lib/local-path-csi-plain, quota: false, requireMountpoint: false}
  - {name: absent, path: /mnt/local-path-csi/absent}
storageClasses:
  - {name: local, pool: default}
  - {name: local-plain, pool: plain, dirMode: "0777"}
  - {name: local-kept, pool: default, deleteGracePeriod: 1h}
  - {name: local-brief, pool: default, deleteGracePeriod: 5s}
  - {name: local-floating, pool: default, mobility: Floating}
# Slow enough for a copy to be caught in the middle: 10 MiB a second.
transfer:
  bandwidthLimitKiB: 10240
# On the control plane: a worker leaves the cluster in one of the scenarios.
controller:
  nodeSelector: {node-role.kubernetes.io/control-plane: ""}
  tolerations: [{operator: Exists}]
  # Short, so that the scenario of a node without an agent does not take minutes.
  agentTimeoutSeconds: 75
YAML
# The pool "absent" is a directory inside the first pool. The directory exists, but it is not a
# mountpoint.
for node in "${WORKERS[@]}"; do node_sh "$node" 'mkdir /mnt/local-path-csi/absent'; done
helm install local-path-csi chart --namespace local-path-csi --create-namespace -f "$WORK/values.yaml" "${NAMES[@]}" >/dev/null
check "the definitions are of the group of the install" kubectl get "crd/localpathvolumes.$API_GROUP" "crd/localpathnodes.$API_GROUP"
check "the driver is registered under its name" kubectl get "csidriver/$DRIVER_NAME"
kubectl -n local-path-csi rollout status deployment/local-path-csi-controller --timeout=240s >/dev/null
kubectl -n local-path-csi rollout status daemonset/local-path-csi-agent --timeout=240s >/dev/null

echo "== pools"
pool_state() { jp "{.status.pools[?(@.name==\"$2\")].state}" localpathnode "$1"; }
for node in "${WORKERS[@]}"; do
  check "$node: pool on XFS with project quota is Ready" eventually 30 is = Ready pool_state "$node" default
  check "$node: pool without quota on the root filesystem is Ready when both checks are off" is = Ready pool_state "$node" plain
  check "$node: directory that is not a mountpoint is refused" is = NotMountpoint pool_state "$node" absent
done
for node in "${WORKERS[@]}"; do
  check "$node: the agent exports a ready pool as 1" is = 1 metric agent "$node" "local_path_csi_pool_ready{node=\"$node\",pool=\"default\",state=\"Ready\"}"
  check "$node: and a refused one as 0, with the reason" is = "0" metric agent "$node" "local_path_csi_pool_ready{node=\"$node\",pool=\"absent\",state=\"NotMountpoint\"}"
  check "$node: a refused pool has nothing to allocate" is = 0 metric agent "$node" "local_path_csi_pool_allocatable_bytes{node=\"$node\",pool=\"absent\"}"
done
check "a refused pool is explained in an event" eventually 30 event PoolNotReady "requireMountpoint: false"
check "control plane runs no agent" is = 2 count kubectl -n local-path-csi get pods -l app.kubernetes.io/component=agent -o name
check "capacity of every node is published for the scheduler" eventually 90 is -ge 4 count kubectl -n local-path-csi get csistoragecapacities -o name

echo "== volume with quota"
kubectl apply -f - >/dev/null <<YAML
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: data}
spec: {accessModes: [ReadWriteOnce], storageClassName: local, resources: {requests: {storage: 100Mi}}}
---
apiVersion: v1
kind: Pod
metadata: {name: app}
spec:
  terminationGracePeriodSeconds: 1
  securityContext: {runAsUser: 1000, runAsGroup: 1000, fsGroup: 2000}
  containers:
    - {name: app, image: "busybox:1.37", command: [sleep, infinity], volumeMounts: [{name: data, mountPath: /data}]}
  volumes: [{name: data, persistentVolumeClaim: {claimName: data}}]
YAML
check "pod with a volume starts" kubectl wait pod/app --for=condition=Ready --timeout=180s
PV="$(jp '{.spec.volumeName}' pvc data)"
NODE="$(jp '{.spec.nodeName}' pod app)"
check "PersistentVolume asks for a node with the label of the volume" asks_for_label "$PV"
check "and the node of the volume is the one that carries it" is = "$NODE" labelled "$PV"
check "LocalPathVolume is Ready on that node" test "$(jp '{.status.phase}/{.status.node}/{.status.attachedNode}' localpathvolume "$PV")" = "Ready/$NODE/$NODE"
check "kubectl wait takes its condition for it" kubectl wait --for=condition=Ready "localpathvolume/$PV" --timeout=30s
check "the condition names its reason, and the spec it is about" provisioned "$PV"
check "LocalPathVolume records its claim" test "$(jp '{.spec.claim.namespace}/{.spec.claim.name}' localpathvolume "$PV")" = default/data
check "the pod sees the size of its claim, not of the pool" test "$(pod_sh app 'df -k /data | tail -1' | awk '{print $2}')" = 102400
check "a non-root pod writes through fsGroup" pod_sh app 'echo payload > /data/file && test "$(stat -c %g /data/file)" = 2000'
check "the volume directory is closed to others (0770 + setgid from the kubelet)" test "$(pod_sh app 'stat -c %a /data')" = 2770
check "a write past the size fails" sh -c '! kubectl exec app -- dd if=/dev/zero of=/data/big bs=1M count=200'
USED="$(pod_sh app 'du -sk /data' | cut -f1)"
check "and stops at the size (${USED}K of 102400K)" test "$USED" -le 102400 -a "$USED" -ge 100000
volume_stat() {
  kubectl get --raw "/api/v1/nodes/$NODE/proxy/stats/summary" | python3 -I -c '
import json, sys
for pod in json.load(sys.stdin)["pods"]:
    for volume in pod.get("volume", []):
        if volume.get("pvcRef", {}).get("name") == "data":
            print(volume[sys.argv[1]])' "$1"
}
check "the kubelet reports the capacity of the volume" eventually 120 is = 104857600 volume_stat capacityBytes
check "the kubelet reports its usage" eventually 120 is -ge 100000000 volume_stat usedBytes
check "the LocalPathVolume shows the usage" eventually 60 is -ge 100000000 jp '{.status.usedBytes}' localpathvolume "$PV"
SERIES="{node=\"$NODE\",pool=\"default\",persistentvolume=\"$PV\",namespace=\"default\",persistentvolumeclaim=\"data\"}"
check "the agent exports the size of the volume" is = 104857600 metric agent "$NODE" "local_path_csi_volume_size_bytes$SERIES"
check "and its usage, as it is at the scrape" is -ge 100000000 metric agent "$NODE" "local_path_csi_volume_used_bytes$SERIES"
check "the controller counts the volume" eventually 30 is = 1 metric controller "" "local_path_csi_volumes{node=\"$NODE\",pool=\"default\",mobility=\"Pinned\",phase=\"Ready\"}"
check "and what it takes of the pool" is = 104857600 metric controller "" "local_path_csi_pool_allocated_bytes{node=\"$NODE\",pool=\"default\"}"
check "the directory is where the layout says" node_sh "$NODE" "test -f /mnt/local-path-csi/volumes/$PV/data/file -a -f /mnt/local-path-csi/volumes/$PV/volume.json"

echo "== agent restart"
kubectl -n local-path-csi delete pod -l app.kubernetes.io/component=agent --wait=true >/dev/null
kubectl -n local-path-csi rollout status daemonset/local-path-csi-agent --timeout=120s >/dev/null
check "the mounted volume survives a restart of the agent" pod_sh app 'test "$(cat /data/file)" = payload && rm /data/big && echo more > /data/file2'
# The agent is not the first process of its container. The first process must pass the signal
# that stops the container on to the agent.
STOPPED="$(kubectl -n local-path-csi get pods -l app.kubernetes.io/component=agent --field-selector "spec.nodeName=$NODE" -o jsonpath='{.items[0].metadata.name}')"
kubectl -n local-path-csi logs -f "$STOPPED" -c local-path-csi >"$WORK/stopped.log" 2>&1 &
kubectl -n local-path-csi delete pod "$STOPPED" --wait=true >/dev/null
wait "$!" || true
check "an agent that is told to stop hears it, and stops in its own way" grep -q "shutting down" "$WORK/stopped.log"
kubectl -n local-path-csi rollout status daemonset/local-path-csi-agent --timeout=120s >/dev/null

echo "== expansion"
kubectl patch pvc data --type=merge -p '{"spec":{"resources":{"requests":{"storage":"300Mi"}}}}' >/dev/null
check "the claim grows" eventually 120 is = 300Mi jp '{.status.capacity.storage}' pvc data
check "the mounted volume grows in place" eventually 30 is = 307200 pod_sh app "df -k /data | tail -1 | awk '{print \$2}'"
check "the condition of the volume is about its new size" eventually 30 applied "$PV"
check "and takes more data" pod_sh app 'dd if=/dev/zero of=/data/big bs=1M count=200'

echo "== claim for one pod"
kubectl apply -f - >/dev/null <<YAML
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: single}
spec: {accessModes: [ReadWriteOncePod], storageClassName: local, resources: {requests: {storage: 10Mi}}}
---
apiVersion: v1
kind: Pod
metadata: {name: single}
spec:
  terminationGracePeriodSeconds: 1
  containers:
    - {name: app, image: "busybox:1.37", command: [sleep, infinity], volumeMounts: [{name: data, mountPath: /data}]}
  volumes: [{name: data, persistentVolumeClaim: {claimName: single}}]
YAML
check "pod with a ReadWriteOncePod claim starts" kubectl wait pod/single --for=condition=Ready --timeout=120s
check "its LocalPathVolume records the access mode of the claim" is = ReadWriteOncePod jp '{.spec.accessMode}' localpathvolume "$(jp '{.spec.volumeName}' pvc single)"
check "and the one of a ReadWriteOnce claim records that" is = ReadWriteOnce jp '{.spec.accessMode}' localpathvolume "$PV"
kubectl delete pod single --wait=false >/dev/null; kubectl delete pvc single --wait=false >/dev/null

echo "== what does not fit and what is not supported"
kubectl apply -f - >/dev/null <<YAML
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: huge}
spec: {accessModes: [ReadWriteOnce], storageClassName: local, resources: {requests: {storage: 10Gi}}}
---
apiVersion: v1
kind: Pod
metadata: {name: huge}
spec:
  containers:
    - {name: app, image: "busybox:1.37", command: [sleep, infinity], volumeMounts: [{name: data, mountPath: /data}]}
  volumes: [{name: data, persistentVolumeClaim: {claimName: huge}}]
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: shared}
spec: {accessModes: [ReadWriteMany], storageClassName: local, resources: {requests: {storage: 10Mi}}}
---
apiVersion: v1
kind: Pod
metadata: {name: shared}
spec:
  containers:
    - {name: app, image: "busybox:1.37", command: [sleep, infinity], volumeMounts: [{name: data, mountPath: /data}]}
  volumes: [{name: data, persistentVolumeClaim: {claimName: shared}}]
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: raw}
spec: {accessModes: [ReadWriteOnce], volumeMode: Block, storageClassName: local, resources: {requests: {storage: 10Mi}}}
---
apiVersion: v1
kind: Pod
metadata: {name: raw}
spec:
  containers:
    - {name: app, image: "busybox:1.37", command: [sleep, infinity], volumeDevices: [{name: data, devicePath: /dev/data}]}
  volumes: [{name: data, persistentVolumeClaim: {claimName: raw}}]
YAML
check "a volume larger than every pool keeps its pod unscheduled" eventually 60 sh -c "kubectl get events --field-selector involvedObject.name=huge -o jsonpath='{.items[*].message}' | grep -q 'enough free storage'"
check "and creates nothing" test "$(jp '{.status.phase}' pvc huge)" = Pending
check "ReadWriteMany is refused with a reason" eventually 60 sh -c "kubectl get events --field-selector involvedObject.name=shared -o jsonpath='{.items[*].message}' | grep -q 'not supported'"
check "a block volume is refused with a reason" eventually 60 sh -c "kubectl get events --field-selector involvedObject.name=raw -o jsonpath='{.items[*].message}' | grep -q 'volumeMode Block is not supported'"
check "and creates nothing" test "$(jp '{.status.phase}' pvc raw)" = Pending
kubectl delete pod huge shared raw --wait=false >/dev/null; kubectl delete pvc huge shared raw --wait=false >/dev/null

echo "== pool without quota"
kubectl apply -f - >/dev/null <<YAML
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: plain}
spec: {accessModes: [ReadWriteOnce], storageClassName: local-plain, resources: {requests: {storage: 50Mi}}}
---
apiVersion: v1
kind: Pod
metadata: {name: plain}
spec:
  terminationGracePeriodSeconds: 1
  securityContext: {runAsUser: 1000, runAsGroup: 1000}
  containers:
    - {name: app, image: "busybox:1.37", command: [sleep, infinity], volumeMounts: [{name: data, mountPath: /data}]}
  volumes: [{name: data, persistentVolumeClaim: {claimName: plain}}]
YAML
check "pod with a volume without quota starts" kubectl wait pod/plain --for=condition=Ready --timeout=120s
check "dirMode 0777 lets a pod without fsGroup write" pod_sh plain 'echo x > /data/file && test "$(stat -c %a /data)" = 777'
check "the volume is not limited: it shows the whole filesystem" test "$(pod_sh plain 'df -k /data | tail -1' | awk '{print $2}')" -gt 1048576

echo "== deletion"
PLAIN_PV="$(jp '{.spec.volumeName}' pvc plain)"; PLAIN_NODE="$(jp '{.spec.nodeName}' pod plain)"
kubectl delete pod app plain --wait=true >/dev/null
kubectl delete pvc data plain --wait=true >/dev/null
check "the PersistentVolume of the volume with quota is gone" eventually 120 gone pv "$PV"
check "and of the volume without quota" eventually 120 gone pv "$PLAIN_PV"
# A LocalPathVolume is deleted only after its agent has removed the data. So when the object no
# longer exists, the directory does not exist either.
check "the LocalPathVolume of the volume with quota is gone" eventually 30 gone localpathvolume "$PV"
check "with its data" node_sh "$NODE" "test ! -e /mnt/local-path-csi/volumes/$PV"
check "the LocalPathVolume of the volume without quota is gone" eventually 30 gone localpathvolume "$PLAIN_PV"
check "with its data" node_sh "$PLAIN_NODE" "test ! -e /var/lib/local-path-csi-plain/volumes/$PLAIN_PV"
check "the node gets its capacity back" eventually 150 sh -c "kubectl -n local-path-csi get csistoragecapacities -o jsonpath='{range .items[*]}{.nodeTopology.matchLabels}{\" \"}{.storageClassName}{\" \"}{.capacity}{\"\\n\"}{end}' | grep '$NODE' | grep ' local ' | grep -vq '^.* 0\$'"

# claim_and_pod <name> <StorageClass> [node of the pod] [size] [volume name]: creates a claim and
# a pod that mounts the claim at /data. The default size is 100Mi. Without a node, the scheduler
# chooses the node. With a volume name, the claim requests this PersistentVolume by name.
claim_and_pod() {
  local selector=""
  [ -z "${3:-}" ] || selector="nodeSelector: {kubernetes.io/hostname: $3}"
  kubectl apply -f - >/dev/null <<YAML
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: $1}
spec: {accessModes: [ReadWriteOnce], storageClassName: $2, ${5:+volumeName: $5, }resources: {requests: {storage: ${4:-100Mi}}}}
---
apiVersion: v1
kind: Pod
metadata: {name: $1}
spec:
  terminationGracePeriodSeconds: 1
  $selector
  securityContext: {runAsUser: 1000, runAsGroup: 1000, fsGroup: 2000}
  containers:
    - {name: app, image: "busybox:1.37", command: [sleep, infinity], volumeMounts: [{name: data, mountPath: /data}]}
  volumes: [{name: data, persistentVolumeClaim: {claimName: $1}}]
YAML
}

echo "== deleted volume with a grace period"
claim_and_pod kept local-kept
check "pod with a volume of the kept class starts" kubectl wait pod/kept --for=condition=Ready --timeout=180s
pod_sh kept 'echo precious > /data/file'
PV="$(jp '{.spec.volumeName}' pvc kept)"; NODE="$(jp '{.spec.nodeName}' pod kept)"
kubectl delete pod kept --wait=true >/dev/null; kubectl delete pvc kept --wait=true >/dev/null
check "the PersistentVolume and the LocalPathVolume are gone" eventually 120 gone pv "$PV"
check "and so is the LocalPathVolume" eventually 30 gone localpathvolume "$PV"
check "the data waits in the trash of the pool" node_sh "$NODE" "test ! -e /mnt/local-path-csi/volumes/$PV && grep -q precious /mnt/local-path-csi/trash/$PV.*/data/file"
check "the trash is counted" eventually 30 is = 1 metric agent "$NODE" "local_path_csi_pool_trash_volumes{node=\"$NODE\",pool=\"default\"}"
check "an event tells until when the data is kept" eventually 30 event MovedToTrash "is kept in the trash of pool default on node $NODE until"

echo "== volume put back from the trash"
node_sh "$NODE" "mv /mnt/local-path-csi/trash/$PV.* /mnt/local-path-csi/volumes/$PV"
check "the agent brings the LocalPathVolume back, as an orphan" eventually 90 is = "Orphaned/$NODE" jp '{.status.phase}/{.spec.node}' localpathvolume "$PV"
check "its condition says that it is not ready, and what for" eventually 30 is = False/AwaitingApproval readiness "$PV"
check "which says what it waits for, and whose it says it was" eventually 30 sh -c "kubectl get localpathvolume $PV -o jsonpath='{.status.message}' | grep 'the volume of claim default/kept' | grep -q 'annotating the volume $API_GROUP/restore-approved=true'"
# Wait 25 seconds: in this time the controller checks the restored volumes at least twice.
check "what its directory says of its claim gets it no PersistentVolume" sh -c "sleep 25; ! kubectl get pv $PV"
kubectl annotate localpathvolume "$PV" "$API_GROUP/restore-approved=true" >/dev/null
check "approved by an administrator, it gets its PersistentVolume back, keeping its data on release" eventually 60 is = Retain jp '{.spec.persistentVolumeReclaimPolicy}' pv "$PV"
check "it is reserved for the claim it had" is = default/kept/local-kept jp '{.spec.claimRef.namespace}/{.spec.claimRef.name}/{.spec.storageClassName}' pv "$PV"
check "both are told in events" eventually 30 sh -c "kubectl get events -A --field-selector reason=VolumeRestored -o name | grep -q . && kubectl get events -A --field-selector reason=PersistentVolumeRestored -o name | grep -q ."
check "the restore mark is cleared" eventually 30 is = "" jp "{.metadata.labels.${API_GROUP//./\\.}/restore-pv}" localpathvolume "$PV"
check "and the volume is an orphan no more" eventually 60 is = Ready jp '{.status.phase}' localpathvolume "$PV"
check "nor by its condition" eventually 30 is = True/Provisioned readiness "$PV"
# The pod is tied to the node that has the data. Otherwise the claim is still unbound when the
# pod is applied, and the scheduler can place the pod on another node while the claim binds to
# the restored PersistentVolume.
claim_and_pod kept local-kept "$NODE"
check "a claim of the same name gets the volume" eventually 60 is = "$PV" jp '{.spec.volumeName}' pvc kept
check "and its pod finds the data" sh -c "kubectl wait pod/kept --for=condition=Ready --timeout=180s && test \"\$(kubectl exec kept -- cat /data/file)\" = precious"
kubectl delete pod kept --wait=true >/dev/null; kubectl delete pvc kept --wait=true >/dev/null
check "the released PersistentVolume keeps the volume" sh -c "sleep 5; test \"\$(kubectl get localpathvolume $PV -o jsonpath='{.status.phase}')\" = Ready"
kubectl delete pv "$PV" --wait=true >/dev/null
kubectl delete localpathvolume "$PV" --wait=false >/dev/null
check "deleting the LocalPathVolume itself is the way to remove it (to the trash again: its class says so)" eventually 60 gone localpathvolume "$PV"

echo "== expired trash"
claim_and_pod brief local-brief
kubectl wait pod/brief --for=condition=Ready --timeout=180s >/dev/null
PV="$(jp '{.spec.volumeName}' pvc brief)"; NODE="$(jp '{.spec.nodeName}' pod brief)"
kubectl delete pod brief --wait=true >/dev/null; kubectl delete pvc brief --wait=true >/dev/null
check "a volume with a short grace period is deleted" eventually 120 gone pv "$PV"
check "and leaves the trash when the period is over" eventually 90 node_sh "$NODE" "! ls -d /mnt/local-path-csi/trash/$PV.* 2>/dev/null | grep -q ."

echo "== volume that follows its pod"
A="${WORKERS[0]}"; B="${WORKERS[1]}"
# fingerprint <pod>: prints a hash of everything in /data: names, modes, owners, times, link
# counts and contents.
fingerprint() {
  kubectl exec "$1" -- sh -c 'cd /data && { find . | sort | while read -r f; do stat -c "%n %a %u %g %Y %h %F" "$f"; done
    find . -type f | sort | while read -r f; do stat -c "%s" "$f"; md5sum "$f"; done; }' | md5sum | cut -d" " -f1
}
lv() { jp "$1" localpathvolume "$2"; }
# copy_of <pv> <jsonpath>: prints the jsonpath of the operation that copies the volume at its
# current generation. Prints nothing when there is no such operation.
copy_of() { jp "$2" localcsiagentoperation "$1-sync-$(lv '{.metadata.generation}' "$1")"; }
agent_of() { kubectl -n local-path-csi get pods -l app.kubernetes.io/component=agent --field-selector "spec.nodeName=$1" -o jsonpath='{.items[0].metadata.name}'; }
claim_and_pod roam local-floating "$A"
check "pod with a floating volume starts" kubectl wait pod/roam --for=condition=Ready --timeout=180s
PV="$(jp '{.spec.volumeName}' pvc roam)"
check "its PersistentVolume asks for a node with the label of the volume, as any other" asks_for_label "$PV"
check "and the node with its data is the one that carries it" is = "$A" labelled "$PV"
ROAM_PV_UID="$(jp '{.metadata.uid}' pv "$PV")"
# The files get modes that the kubelet does not change. With fsGroup the kubelet adds group read
# and write to every file, and setgid and search to every directory, each time a pod mounts the
# volume.
pod_sh roam 'umask 002 && cd /data && echo payload > file && mkdir -p dir/sub && dd if=/dev/urandom of=dir/blob bs=1M count=60 2>/dev/null &&
  ln -s ../file dir/link && ln file dir/hard && chmod 2771 dir/sub && chmod 661 file && touch -d "2020-01-02 03:04:05" old'
BEFORE="$(fingerprint roam)"
kubectl delete pod roam --wait=true >/dev/null

claim_and_pod roam local-floating
check "a new pod comes back to the node that holds the data" sh -c "kubectl wait pod/roam --for=condition=Ready --timeout=120s && test \"\$(kubectl get pod roam -o jsonpath='{.spec.nodeName}')\" = $A"
check "the only one its PersistentVolume lets it go to" is = "$A" labelled "$PV"
check "and nothing travels" is = "$A" lv '{.status.node}' "$PV"
check "and no copy is asked for" is = "" copy_of "$PV" '{.metadata.name}'
check "the data is as it was left" is = "$BEFORE" fingerprint roam

kubectl cordon "$A" >/dev/null
check "a volume in use is let go to the other node when its node is closed" eventually 30 is = "$A $B" labelled "$PV"
check "which an event tells" eventually 30 event VolumeReleased "node $A is closed for scheduling: the volume may move to $B"
kubectl uncordon "$A" >/dev/null
check "and taken back when the node is opened before any pod left" eventually 30 is = "$A" labelled "$PV"
kubectl delete pod roam --wait=true >/dev/null

kubectl cordon "$A" >/dev/null
check "so is a volume no pod uses" eventually 30 is = "$A $B" labelled "$PV"
claim_and_pod roam local-floating
check "with its node closed the pod goes to another node and starts there" kubectl wait pod/roam --for=condition=Ready --timeout=300s
check "on the other node" is = "$B" jp '{.spec.nodeName}' pod roam
check "the volume has followed it: the data is there, after one move" is = "$B/$B/$B/1/Ready" lv '{.spec.node}/{.status.node}/{.status.attachedNode}/{.status.moves}/{.status.phase}' "$PV"
check "the node that has it now says that it is ready" provisioned "$PV"
check "and it is that node that says so" is = "$B" lv '{.status.reportedBy}' "$PV"
check "the label of the volume is on its new node alone" eventually 30 is = "$B" labelled "$PV"
check "its PersistentVolume is the object it was" is = "$ROAM_PV_UID" jp '{.metadata.uid}' pv "$PV"
check "every file arrived as it was: contents, owners, modes, times, links" is = "$BEFORE" fingerprint roam
check "the pod sees the size of its claim on the new node" is = 102400 pod_sh roam "df -k /data | tail -1 | awk '{print \$2}'"
check "and the limit holds there" sh -c '! kubectl exec roam -- dd if=/dev/zero of=/data/big bs=1M count=200'
pod_sh roam 'rm -f /data/big'
check "the node the volume left keeps its copy in the trash" node_sh "$A" "test ! -e /mnt/local-path-csi/volumes/$PV && grep -q payload /mnt/local-path-csi/trash/$PV.*/data/file"
check "the node that received it keeps nothing half-done" node_sh "$B" "test -d /mnt/local-path-csi/volumes/$PV/data && test -z \"\$(ls /mnt/local-path-csi/incoming)\""
check "the move is told in events" sh -c "kubectl get events --field-selector reason=VolumeMoving -o name | grep -q . && kubectl get events --field-selector reason=VolumeMoved -o name | grep -q ."
check "kubectl describe shows them on the pod that waited" sh -c "kubectl describe pod roam | grep -q VolumeMoving"
check "and on the claim" sh -c "kubectl describe pvc roam | grep -q VolumeMoved"
check "the old copy is told as well" eventually 30 event MovedToTrash "the copy it left in pool default on node $A is kept in the trash until"
check "the receiving agent counts the volume" eventually 30 is = 1 metric agent "$B" "local_path_csi_transfers_total{node=\"$B\",result=\"completed\"}"
check "the controller shows it on its new node" eventually 30 is = 1 metric controller "" "local_path_csi_volumes{node=\"$B\",pool=\"default\",mobility=\"Floating\",phase=\"Ready\"}"
kubectl uncordon "$A" >/dev/null

echo "== volume that goes back"
pod_sh roam 'umask 002 && cd /data && echo more > added && rm dir/blob && echo changed > file'
CHANGED="$(fingerprint roam)"
kubectl delete pod roam --wait=true >/dev/null
claim_and_pod roam local-floating "$A"
check "a pod on the former node gets the volume back" kubectl wait pod/roam --for=condition=Ready --timeout=300s
check "the volume was let go for the pod that could not be scheduled to its node" event VolumeReleased "pod roam cannot be scheduled to node $B: the volume may move to $A"
check "and its label is on the node it went to alone" eventually 30 is = "$A" labelled "$PV"
check "with what was changed meanwhile" is = "$CHANGED" fingerprint roam
check "after the second move" is = "$A/2" lv '{.status.node}/{.status.moves}' "$PV"
check "the copy the node had kept became the volume, not a second copy" node_sh "$A" "! ls -d /mnt/local-path-csi/trash/$PV.* 2>/dev/null | grep -q ."
check "and the other node keeps its copy now" eventually 60 node_sh "$B" "test ! -e /mnt/local-path-csi/volumes/$PV && test -f /mnt/local-path-csi/trash/$PV.*/data/added"

echo "== data is compressed on its way"
claim_and_pod squeeze local-floating "$A"
kubectl wait pod/squeeze --for=condition=Ready --timeout=180s >/dev/null
# The file is all zeros. rsync counts at least the size of the file as sent, and no data
# compresses better than zeros.
pod_sh squeeze 'umask 002 && dd if=/dev/zero of=/data/zeros bs=1M count=50 2>/dev/null'
ZEROS="$(fingerprint squeeze)"; SQUEEZE_PV="$(jp '{.spec.volumeName}' pvc squeeze)"
traffic() { metric agent "$B" "local_path_csi_transfer_$1_bytes_total{node=\"$B\",persistentvolume=\"$SQUEEZE_PV\"}"; }
kubectl delete pod squeeze --wait=true >/dev/null
claim_and_pod squeeze local-floating "$B"
check "a volume of zeros follows its pod to the other node" kubectl wait pod/squeeze --for=condition=Ready --timeout=300s
check "and arrives as it was" is = "$ZEROS" fingerprint squeeze
check "the receiving agent counts what rsync sent for the volume: its 50Mi at least" is -ge "$((50 << 20))" traffic uncompressed
check "a small part of that crossed the network" is -lt "$((5 << 20))" traffic compressed
check "which is still something" is -gt 0 traffic compressed
kubectl delete pod squeeze --wait=true >/dev/null; kubectl delete pvc squeeze --wait=true >/dev/null
check "the volume is gone" eventually 120 gone localpathvolume "$SQUEEZE_PV"
check "and its traffic leaves the metrics of the agent" eventually 60 is = "" traffic compressed

echo "== agent that was taken over"
# All agents share one service account. Only the node name in the token tells one agent from
# another.
SERVER="$(kubectl config view --raw -o jsonpath='{.clusters[0].cluster.server}')"
kubectl config view --raw -o jsonpath='{.clusters[0].cluster.certificate-authority-data}' | base64 -d >"$WORK/ca.crt"
# as_agent <node> <path of the object> <merge patch>: sends the patch with a token of the agent
# of this node. Prints the answer of the API server.
as_agent() {
  local token
  token="$(kubectl -n local-path-csi create token local-path-csi-agent --bound-object-kind Pod --bound-object-name "$(agent_of "$1")")"
  curl -s --cacert "$WORK/ca.crt" -H "Authorization: Bearer $token" -H 'Content-Type: application/merge-patch+json' \
    -X PATCH "$SERVER/apis/$API_GROUP/v1alpha1/$2" -d "$3"
}
# answers <text> <as_agent arguments...>: succeeds when the answer of the API server contains the
# text.
answers() { local text="$1"; shift; as_agent "$@" | grep -q -- "$text"; }
ADDRESS="$(jp '{.status.transferAddress}' localpathnode "$B")"
check "it cannot pass for the agent of another node: the LocalPathNode of that node is closed to it" \
  answers "writes the LocalPathNode of its own node only" "$A" "localpathnodes/$B/status" '{"status":{"transferAddress":"10.0.0.1:1","transferCertificate":"mine"}}'
check "that LocalPathNode says what it said" is = "$ADDRESS" jp '{.status.transferAddress}' localpathnode "$B"
check "it cannot have a volume of another node sent to itself" \
  answers "nor on its way there" "$B" "localpathvolumes/$PV" "{\"spec\":{\"node\":\"$B\"}}"
check "nor say that the data is with it" \
  answers "nor on its way there" "$B" "localpathvolumes/$PV/status" "{\"status\":{\"node\":\"$B\"}}"
check "the agent of the node of the volume does not send it away either: that is for the controller" \
  answers "an agent does not change the spec of a volume" "$A" "localpathvolumes/$PV" "{\"spec\":{\"node\":\"$B\"}}"
check "and does not say where the data is" \
  answers "an agent changes neither status.node nor status.attachedNode" "$A" "localpathvolumes/$PV/status" "{\"status\":{\"node\":\"$B\"}}"
check "nor does it approve the restore of a volume: that is for the claim or an administrator" \
  answers "an agent does not approve the restore of a volume" "$A" "localpathvolumes/$PV" "{\"metadata\":{\"annotations\":{\"$API_GROUP/restore-approved\":\"true\"}}}"
check "nor does it mark a volume as one that was brought back, or take the mark off one" \
  answers "an agent neither takes the mark off a volume that was brought back nor puts it on one" "$A" "localpathvolumes/$PV" "{\"metadata\":{\"labels\":{\"$API_GROUP/restore-pv\":\"true\"}}}"
check "nor does it ask for the PersistentVolume of a volume: that gives the data to a claim" \
  answers "an agent does not ask for the PersistentVolume of a volume" "$A" "localpathvolumes/$PV" "{\"metadata\":{\"annotations\":{\"$API_GROUP/recreate-pv\":\"true\"}}}"
# creates_as_agent <node> <name>: creates a LocalPathVolume with a token of the agent of this
# node. The new object is a copy of the spec of $PV under another name, without the mark that a
# restored volume has. Prints the answer of the API server.
creates_as_agent() {
  local token
  token="$(kubectl -n local-path-csi create token local-path-csi-agent --bound-object-kind Pod --bound-object-name "$(agent_of "$1")")"
  kubectl get localpathvolume "$PV" -o json | python3 -I -c '
import json, sys
volume = json.load(sys.stdin)
print(json.dumps({"apiVersion": volume["apiVersion"], "kind": volume["kind"], "metadata": {"name": sys.argv[1]}, "spec": volume["spec"]}))' "$2" |
    curl -s --cacert "$WORK/ca.crt" -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
      -X POST "$SERVER/apis/$API_GROUP/v1alpha1/localpathvolumes" -d @-
}
# refused <text> <creates_as_agent arguments...>: succeeds when the answer of the API server
# contains the text.
refused() { local text="$1"; shift; creates_as_agent "$@" | grep -q -- "$text"; }
check "nor make a volume that passes for one the controller has made: what an agent brings back waits for an administrator" \
  refused "only as one it has brought back from a directory" "$A" pvc-of-a-stranger
check "no such volume is there" gone localpathvolume pvc-of-a-stranger
check "the volume is where it was" is = "$A/$A" lv '{.spec.node}/{.status.node}' "$PV"
check "what belongs to its node, an agent writes" \
  answers '"kind": *"LocalPathVolume"' "$A" "localpathvolumes/$PV/status" "{\"status\":{\"reportedBy\":\"$A\"}}"
# The volume was copied to node B and back, so each of the two nodes has a copy operation.
OP_B="$(kubectl get localcsiagentoperations -l "$API_GROUP/volume=$PV" -o jsonpath="{.items[?(@.spec.node==\"$B\")].metadata.name}" | cut -d' ' -f1)"
OP_B_STATE="$(jp '{.status.state}' localcsiagentoperation "$OP_B")"
check "it cannot report the copy of another node" \
  answers "writes only the status of the operations of its own node" "$A" "localcsiagentoperations/$OP_B/status" '{"status":{"state":"Failed"}}'
check "nor change what its own node is asked for: that is for the controller" \
  answers "forbidden" "$B" "localcsiagentoperations/$OP_B" "{\"spec\":{\"node\":\"$A\"}}"
check "the operation is as it was" is = "$B/$OP_B_STATE" jp '{.spec.node}/{.status.state}' localcsiagentoperation "$OP_B"

echo "== controller that was taken over"
# RBAC lets the controller patch a Node. The admission policy limits these patches to the labels
# of volumes.
as_controller() { kubectl --as="system:serviceaccount:local-path-csi:local-path-csi-controller" "$@" 2>&1; }
check "the controller gives a node the label of a volume" as_controller label node "$B" "volume.$API_GROUP/pvc-e2e=true"
check "and takes it off" as_controller label node "$B" "volume.$API_GROUP/pvc-e2e-"
check "it changes no other label of a node" sh -c "kubectl --as=system:serviceaccount:local-path-csi:local-path-csi-controller label node $B e2e=taken 2>&1 | grep -q 'changes no labels of a node but the ones of volumes'"
check "nor takes one off" sh -c "kubectl --as=system:serviceaccount:local-path-csi:local-path-csi-controller label node $B kubernetes.io/os- 2>&1 | grep -q 'changes no labels of a node but the ones of volumes'"
check "nor closes a node for scheduling" sh -c "kubectl --as=system:serviceaccount:local-path-csi:local-path-csi-controller patch node $B --type=merge -p '{\"spec\":{\"unschedulable\":true}}' 2>&1 | grep -q 'changes nothing of a node but the labels of volumes'"
check "nor annotates it" sh -c "kubectl --as=system:serviceaccount:local-path-csi:local-path-csi-controller annotate node $B e2e=taken 2>&1 | grep -q 'changes nothing of a node but the labels of volumes'"

echo "== API server"
check "it refuses a write based on an outdated view of a volume: the controller relies on that" \
  sh -c "! kubectl patch localpathvolume $PV --subresource=status --type=merge -p '{\"metadata\":{\"resourceVersion\":\"1\"},\"status\":{\"message\":\"stale\"}}'"
check "and takes one based on the current view" \
  sh -c "kubectl patch localpathvolume $PV --subresource=status --type=merge -p \"{\\\"metadata\\\":{\\\"resourceVersion\\\":\\\"\$(kubectl get localpathvolume $PV -o jsonpath='{.metadata.resourceVersion}')\\\"},\\\"status\\\":{\\\"usedBytes\\\":1}}\""

echo "== node without room"
kubectl delete pod roam --wait=true >/dev/null
# The filler volume leaves 50Mi free on node B, so the 100Mi volume does not fit there.
ROOM="$(jp '{.status.pools[?(@.name=="default")].allocatableBytes}' localpathnode "$B")"
claim_and_pod filler local "$B" "$((ROOM - 50 * 1024 * 1024))"
check "a volume fills the pool of the other node" kubectl wait pod/filler --for=condition=Ready --timeout=180s
FILLER_PV="$(jp '{.spec.volumeName}' pvc filler)"
kubectl cordon "$A" >/dev/null
# Wait until the controller has seen that the node is cordoned.
sleep 10
check "a volume is not let go to a node it does not fit on" is = "$A" labelled "$PV"
kubectl uncordon "$A" >/dev/null
# A pod with spec.nodeName set skips the scheduler.
kubectl apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: forced}
spec:
  nodeName: $B
  terminationGracePeriodSeconds: 1
  containers:
    - {name: app, image: "busybox:1.37", command: [sleep, infinity], volumeMounts: [{name: data, mountPath: /data}]}
  volumes: [{name: data, persistentVolumeClaim: {claimName: roam}}]
YAML
check "a volume that does not fit is refused when it is attached" eventually 120 event VolumeMoveFailed "cannot move to node $B"
check "and stays where it is" is = "$A/$A" lv '{.spec.node}/{.status.node}' "$PV"
kubectl delete pod forced filler --wait=true >/dev/null; kubectl delete pvc filler --wait=true >/dev/null
check "the room comes back when the other volume is gone" eventually 60 gone localpathvolume "$FILLER_PV"

echo "== move that nobody waits for"
claim_and_pod heavy local-floating "$A" 400Mi
kubectl wait pod/heavy --for=condition=Ready --timeout=180s >/dev/null
pod_sh heavy 'umask 002 && dd if=/dev/urandom of=/data/blob bs=1M count=250 2>/dev/null'
HEAVY="$(fingerprint heavy)"; HEAVY_PV="$(jp '{.spec.volumeName}' pvc heavy)"
# shellcheck disable=SC2283 # "is" is a function, and "=" is its first argument, not an assignment.
copying() { is = "Copying/$1" copy_of "$HEAVY_PV" '{.status.state}/{.spec.node}'; }
kubectl delete pod heavy --wait=true >/dev/null
claim_and_pod heavy local-floating "$B" 400Mi
check "a copy in progress is reported in its operation" eventually 90 copying "$B"
kubectl delete pod heavy --wait=true >/dev/null
check "when the pod is gone the move is cancelled: the volume stays" eventually 90 is = "$A/$A/" lv '{.spec.node}/{.status.node}/{.status.attachedNode}' "$HEAVY_PV"
check "the unfinished copy is removed" eventually 90 node_sh "$B" "test ! -e /mnt/local-path-csi/incoming/$HEAVY_PV"
# The agent kills the rsync of the copy. The processes that this rsync started keep running
# after it, and they must be reaped (waited for) when they exit. Otherwise they stay on the node
# as zombie processes for as long as the agent runs.
nothing_of_a_copy() { ! node_sh "$1" "ps -eo stat=,args= | grep -E '[r]sync|[l]ocal-csi rsh|[l]ocal-csi\\] <defunct>'"; }
check "and nothing of it stays on the node, running or dead" eventually 30 nothing_of_a_copy "$B"
check "an event tells that" eventually 30 event VolumeMoveCancelled "no pod waits for the volume"
claim_and_pod heavy local-floating "$A" 400Mi
check "a pod on the node of the volume starts with nothing to wait for" kubectl wait pod/heavy --for=condition=Ready --timeout=120s
check "and finds its data" is = "$HEAVY" fingerprint heavy

echo "== agent restarted in the middle of a copy"
kubectl delete pod heavy --wait=true >/dev/null
claim_and_pod heavy local-floating "$B" 400Mi
check "the copy is under way when the agent goes" eventually 90 copying "$B"
kubectl -n local-path-csi delete pod "$(agent_of "$B")" --wait=true >/dev/null
check "the copy is taken up again and the pod starts" kubectl wait pod/heavy --for=condition=Ready --timeout=400s
check "on the node it was sent to" is = "$B/$B" lv '{.status.node}/{.status.attachedNode}' "$HEAVY_PV"
check "with every byte" is = "$HEAVY" fingerprint heavy

echo "== node with the data goes dark in the middle of a copy"
# Write new contents. Node A still keeps an old copy of the volume, and with unchanged data the
# copy to node A would finish too fast for this test.
pod_sh heavy 'dd if=/dev/urandom of=/data/blob bs=1M count=250 2>/dev/null'
HEAVY="$(fingerprint heavy)"
kubectl delete pod heavy --wait=true >/dev/null
claim_and_pod heavy local-floating "$A" 400Mi
check "the copy is under way when the node goes dark" eventually 90 copying "$A"
docker pause "$B" >/dev/null
check "the volume takes room on the node it goes to" eventually 30 is -ge 419430400 metric controller "" "local_path_csi_pool_allocated_bytes{node=\"$A\",pool=\"default\"}"
check "the controller shows the volume as moving" eventually 30 is = 1 metric controller "" "local_path_csi_volume_moving{persistentvolume=\"$HEAVY_PV\",namespace=\"default\",persistentvolumeclaim=\"heavy\",source=\"$B\",target=\"$A\",state=\"Copying\"}"
sleep 10; docker unpause "$B" >/dev/null
check "the move waits for it and goes on" kubectl wait pod/heavy --for=condition=Ready --timeout=400s
check "with every byte" is = "$HEAVY" fingerprint heavy

echo "== two volumes to one node"
# Both volumes get new contents, so that both moves have data to copy.
claim_and_pod roam local-floating "$A"
kubectl wait pod/roam --for=condition=Ready --timeout=180s >/dev/null
pod_sh roam 'umask 002 && dd if=/dev/urandom of=/data/dir/blob bs=1M count=60 2>/dev/null'
pod_sh heavy 'dd if=/dev/urandom of=/data/blob bs=1M count=250 2>/dev/null'
CHANGED="$(fingerprint roam)"; HEAVY="$(fingerprint heavy)"
kubectl delete pod heavy roam --wait=true >/dev/null
claim_and_pod heavy local-floating "$B" 400Mi
claim_and_pod roam local-floating "$B"
check "a node receives one volume at a time, the other waits for its turn" \
  eventually 90 sh -c "kubectl get localcsiagentoperations -o jsonpath='{.items[*].status.state}' | grep -q Queued"
check "both arrive" kubectl wait pod/heavy pod/roam --for=condition=Ready --timeout=400s
check "the first whole" is = "$HEAVY" fingerprint heavy
check "the second whole" is = "$CHANGED" fingerprint roam

echo "== controller stops while a volume is on its way"
pod_sh heavy 'dd if=/dev/urandom of=/data/blob bs=1M count=250 2>/dev/null'
HEAVY="$(fingerprint heavy)"
kubectl delete pod heavy --wait=true >/dev/null
claim_and_pod heavy local-floating "$A" 400Mi
check "the copy is under way when the controller is told to stop" eventually 90 copying "$A"
# Find the replica of the controller that the attacher calls. The call of the attacher waits
# there until the volume arrives.
CALLED="$(kubectl -n local-path-csi get "$(kubectl -n local-path-csi get leases -o name | grep attacher)" -o jsonpath='{.spec.holderIdentity}')"
check "a controller with a call that waits for a volume stops without being killed" kubectl -n local-path-csi delete pod "$CALLED" --wait=true --timeout=20s
check "the volume goes on with the replica that is left, and the pod starts" kubectl wait pod/heavy --for=condition=Ready --timeout=400s
check "with every byte" is = "$HEAVY" fingerprint heavy
kubectl -n local-path-csi rollout status deployment/local-path-csi-controller --timeout=240s >/dev/null

echo "== controller replica is replaced"
LEASE="$(kubectl -n local-path-csi get leases -o name | grep attacher)"
LEADER="$(kubectl -n local-path-csi get "$LEASE" -o jsonpath='{.spec.holderIdentity}')"
kubectl delete pod roam --wait=true >/dev/null
kubectl -n local-path-csi delete pod "$LEADER" --wait=false >/dev/null
claim_and_pod roam local-floating "$A"
check "a pod with a volume starts while the leading replica is gone, its volume moved by the other" kubectl wait pod/roam --for=condition=Ready --timeout=400s
check "the data is whole" is = "$CHANGED" fingerprint roam
kubectl -n local-path-csi rollout status deployment/local-path-csi-controller --timeout=240s >/dev/null
kubectl delete pod roam heavy --wait=true >/dev/null; kubectl delete pvc roam heavy --wait=true >/dev/null
check "deleted floating volumes leave nothing in volumes and incoming" eventually 120 sh -c "
  for node in $A $B; do test -z \"\$(docker exec \$node sh -c 'ls -A /mnt/local-path-csi/volumes; ls -A /mnt/local-path-csi/incoming')\" || exit 1; done"

echo "== controller that leads"
holder() { jp '{.spec.holderIdentity}' -n local-path-csi lease local-path-csi-controller; }
HOLDER="$(holder)"
check "one replica of the controller holds the Lease" kubectl -n local-path-csi get pod "$HOLDER"
kubectl -n local-path-csi delete pod "$HOLDER" --wait=false >/dev/null
# A leader that is told to stop releases the Lease. A leader that just stopped responding would
# hold the Lease for the fifteen seconds of its duration.
another_leads() { local now; now="$(holder)"; test -n "$now" && test "$now" != "$HOLDER" && kubectl -n local-path-csi get pod "$now"; }
check "when it is deleted another replica has the Lease at once" eventually 6 another_leads
kubectl -n local-path-csi rollout status deployment/local-path-csi-controller --timeout=240s >/dev/null

echo "== pinned volume and a closed node"
claim_and_pod stay local "$A"
kubectl wait pod/stay --for=condition=Ready --timeout=180s >/dev/null
STAY_PV="$(jp '{.spec.volumeName}' pvc stay)"
kubectl delete pod stay --wait=true >/dev/null
kubectl cordon "$A" >/dev/null
claim_and_pod stay local
# The message of the scheduler differs between Kubernetes versions, but it always mentions the
# node affinity of the volume.
check "a pod of a pinned volume waits for the node of the volume" eventually 90 sh -c "kubectl get pod stay -o jsonpath='{.status.conditions[?(@.type==\"PodScheduled\")].reason} {.status.conditions[?(@.type==\"PodScheduled\")].message}' | grep -q 'Unschedulable .*node affinity'"
check "and nothing is copied anywhere" is = "$A/$A" lv '{.spec.node}/{.status.node}' "$STAY_PV"
check "nor asked to be" is = "" copy_of "$STAY_PV" '{.metadata.name}'
kubectl uncordon "$A" >/dev/null
check "when the node opens the pod starts there" kubectl wait pod/stay --for=condition=Ready --timeout=180s
kubectl delete pod stay --wait=true >/dev/null; kubectl delete pvc stay --wait=true >/dev/null
check "the volume is removed when its claim is" eventually 120 gone localpathvolume "$STAY_PV"

echo "== copy of a volume in use"
claim_and_pod warm local "$A"
kubectl wait pod/warm --for=condition=Ready --timeout=180s >/dev/null
WARM_PV="$(jp '{.spec.volumeName}' pvc warm)"
pod_sh warm 'echo first > /data/file && mkdir /data/dir && echo deep > /data/dir/file'
allocated_on_b() { metric controller "" "local_path_csi_pool_allocated_bytes{node=\"$B\",pool=\"default\"}"; }
ALLOCATED_B="$(allocated_on_b)"
reserved_on_b() { test "$(( $(allocated_on_b) - ALLOCATED_B ))" -eq "$1"; }
# operation <name> <type> [extra spec]: creates a LocalCSIAgentOperation for the agent of node B
# on the warm volume. The operation names these tests as its client.
operation() {
  kubectl apply -f - >/dev/null <<YAML
apiVersion: $API_GROUP/v1alpha1
kind: LocalCSIAgentOperation
metadata: {name: $1, labels: {$API_GROUP/volume: $WARM_PV, $API_GROUP/client: e2e-warm}}
spec:
  type: $2
  node: $B
  clientRef: {apiVersion: v1, kind: ConfigMap, namespace: default, name: e2e-warm, uid: e2e-warm}
  volume: $WARM_PV
  volumeGeneration: $(lv '{.metadata.generation}' "$WARM_PV")
  ${3:-}
YAML
}
operation "$WARM_PV-copy" Copy "copy: {sourceNode: $A, pool: default, retainForSeconds: 3600}"
check "a copy of a volume a pod writes to is made" eventually 120 is = Copied jp '{.status.state}' localcsiagentoperation "$WARM_PV-copy"
check "it holds what the volume held" node_sh "$B" "test \"\$(cat /mnt/local-path-csi/incoming/$WARM_PV/data/dir/file)\" = deep"
check "it is not sealed: it is not the volume" node_sh "$B" "test ! -e /mnt/local-path-csi/incoming/$WARM_PV/volume.json"
check "the pod goes on writing" pod_sh warm 'echo second >> /data/file'
check "and the volume stays where it is" is = "$A/$A/Ready" lv '{.spec.node}/{.status.node}/{.status.phase}' "$WARM_PV"
check "the node the copy is made on keeps room for the whole volume" eventually 30 reserved_on_b 104857600
check "and the copy is kept there" sh -c "sleep 20; docker exec $B test -d /mnt/local-path-csi/incoming/$WARM_PV/data"
operation "$WARM_PV-cancel" Cancel
check "a cancel of the copy is done" eventually 60 is = Completed jp '{.status.state}' localcsiagentoperation "$WARM_PV-cancel"
check "the copy is removed" node_sh "$B" "test ! -e /mnt/local-path-csi/incoming/$WARM_PV"
check "and the room is given back" eventually 30 reserved_on_b 0
check "the volume never noticed" pod_sh warm 'test "$(cat /data/file)" = "$(printf "first\nsecond")"'
kubectl delete localcsiagentoperation "$WARM_PV-copy" "$WARM_PV-cancel" --wait=true >/dev/null
kubectl delete pod warm --wait=true >/dev/null; kubectl delete pvc warm --wait=true >/dev/null
check "the volume is removed when its claim is" eventually 120 gone localpathvolume "$WARM_PV"

echo "== migration of a pinned volume, called back after its last pass"
# The test does the steps of a migration by hand: the warm copy, the fence, the last pass, the
# cancel.
claim_and_pod mig local "$A"
kubectl wait pod/mig --for=condition=Ready --timeout=180s >/dev/null
MIG_PV="$(jp '{.spec.volumeName}' pvc mig)"
pod_sh mig 'echo before > /data/file'
# migration_op <name> <type> [extra spec]: creates a LocalCSIAgentOperation for the agent of
# node B on the volume of the migration. The operation names these tests as its client.
migration_op() {
  kubectl apply -f - >/dev/null <<YAML
apiVersion: $API_GROUP/v1alpha1
kind: LocalCSIAgentOperation
metadata: {name: $1, labels: {$API_GROUP/volume: $MIG_PV, $API_GROUP/client: e2e-mig}}
spec:
  type: $2
  node: $B
  clientRef: {apiVersion: v1, kind: ConfigMap, namespace: default, name: e2e-mig, uid: e2e-mig}
  volume: $MIG_PV
  volumeGeneration: $(lv '{.metadata.generation}' "$MIG_PV")
  ${3:-}
YAML
}
# still <seconds> <expected> <jsonpath>: waits that many seconds, then succeeds when the field of
# the volume of the migration has the expected value. During the wait the controller checks the
# moving volumes every 2 s.
still() { sleep "$1"; is "=" "$2" lv "$3" "$MIG_PV"; }
migration_op "$MIG_PV-copy" Copy "copy: {sourceNode: $A, pool: default, retainForSeconds: 3600}"
check "the warm copy of the migration is made" eventually 120 is = Copied jp '{.status.state}' localcsiagentoperation "$MIG_PV-copy"
kubectl patch localpathvolume "$MIG_PV" --type merge -p "{\"spec\":{\"node\":\"$B\"}}" >/dev/null
check "a pinned volume a migration sends away stays sent, though no pod waits for it there" still 10 "$B" '{.spec.node}'
check "and its warm copy is kept for the last pass" node_sh "$B" "test \"\$(cat /mnt/local-path-csi/incoming/$MIG_PV/data/file)\" = before"
kubectl delete pod mig --wait=true >/dev/null
check "the label of the volume is on the target alone: a pod the scheduler places goes there" eventually 30 is = "$B" labelled "$MIG_PV"
# A pod with spec.nodeName set skips the scheduler, so it can still come back to the source node.
kubectl apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: mig}
spec:
  nodeName: $A
  terminationGracePeriodSeconds: 1
  securityContext: {runAsUser: 1000, runAsGroup: 1000, fsGroup: 2000}
  containers:
    - {name: app, image: "busybox:1.37", command: [sleep, infinity], volumeMounts: [{name: data, mountPath: /data}]}
  volumes: [{name: data, persistentVolumeClaim: {claimName: mig}}]
YAML
# Who refuses the pod depends on timing:
# - The attachment on node A was already deleted: ControllerPublishVolume refuses.
# - The new pod took over the attachment before that: the kubelet refuses, because its node does
#   not have the label that the PersistentVolume requires.
# - The new pod took over the attachment and the label is still on the node: NodePublishVolume
#   refuses.
refused_on_source() {
  event FailedAttachVolume "volume $MIG_PV is being migrated to node $B" \
    || event FailedMount "MountVolume.NodeAffinity check failed for volume \"$MIG_PV\"" \
    || event FailedMount "volume $MIG_PV is being moved to node $B"
}
check "a pod that comes back to the source does not get the volume" eventually 120 refused_on_source
check "and does not start" is = Pending jp '{.status.phase}' pod mig
MIG_SYNC="$MIG_PV-sync-$(lv '{.metadata.generation}' "$MIG_PV")"
migration_op "$MIG_SYNC" Sync "sync: {sourceNode: $A, pool: default, verify: Checksum}"
check "the last pass of the migration runs" eventually 120 is = Copied jp '{.status.state}' localcsiagentoperation "$MIG_SYNC"
check "and seals a copy of what the volume held" node_sh "$B" \
  "test -e /mnt/local-path-csi/incoming/$MIG_PV/volume.json && test \"\$(cat /mnt/local-path-csi/incoming/$MIG_PV/data/file)\" = before"
check "the controller leaves the handover to the migration" still 10 "$A" '{.status.node}'
migration_op "$MIG_PV-cancel" Cancel
check "a cancel of the migration is done" eventually 60 is = Completed jp '{.status.state}' localcsiagentoperation "$MIG_PV-cancel"
check "then the move nobody waits for is called back" eventually 60 is = "$A" lv '{.spec.node}' "$MIG_PV"
check "and the label of the volume is on the source again" eventually 30 is = "$A" labelled "$MIG_PV"
check "and the copy on the target is removed" eventually 120 node_sh "$B" "test ! -e /mnt/local-path-csi/incoming/$MIG_PV"
check "the pod on the source gets its volume" kubectl wait pod/mig --for=condition=Ready --timeout=300s
check "with what it held" pod_sh mig 'test "$(cat /data/file)" = before'
kubectl delete localcsiagentoperation -l "$API_GROUP/client=e2e-mig" --wait=true >/dev/null
kubectl delete pod mig --wait=true >/dev/null; kubectl delete pvc mig --wait=true >/dev/null
check "the volume is removed when its claim is" eventually 120 gone localpathvolume "$MIG_PV"

echo "== migration of a floating volume and its pod"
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
          command: [sh, -c, '[ -e /data/log ] || echo first > /data/log; while :; do date >> /data/log; sleep 0.2; done']
          volumeMounts: [{name: data, mountPath: /data}]
      volumes: [{name: data, persistentVolumeClaim: {claimName: mover}}]
YAML
}
# migrate <name> <target node> [extra spec]: creates a LocalVolumeMigration that moves the
# volumes of the pods of the Deployment to the target node.
migrate() {
  kubectl apply -f - >/dev/null <<YAML
apiVersion: $API_GROUP/v1alpha1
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
kubectl apply -f - >/dev/null <<YAML
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: mover}
spec: {accessModes: [ReadWriteOnce], storageClassName: local-floating, resources: {requests: {storage: 100Mi}}}
YAML
kubectl cordon "$B" >/dev/null
mover 1
check "a pod of a Deployment writes to a floating volume on node A" eventually 180 mover_ready_on "$A"
kubectl uncordon "$B" >/dev/null
MOVER_PV="$(jp '{.spec.volumeName}' pvc mover)"
migrate there "$B"
MIG_UID="$(lvmig '{.metadata.uid}' there)"
check "a migration copies the volume to node B while the pod writes" eventually 120 is = Copied jp '{.status.state}' localcsiagentoperation "$MOVER_PV-copy-${MIG_UID:0:8}"
check "it succeeds" eventually 300 is = Succeeded lvmig '{.status.phase}' there
check "the volume is on node B" is = "$B/$B/Ready" lv '{.spec.node}/{.status.node}/{.status.phase}' "$MOVER_PV"
check "and so is its label" eventually 30 is = "$B" labelled "$MOVER_PV"
check "and so is the pod" eventually 120 mover_ready_on "$B"
lines() { kubectl exec deploy/mover -- sh -c 'wc -l < /data/log'; }
check "it finds what the pod on node A wrote" is = first kubectl exec deploy/mover -- head -1 /data/log
LINES="$(lines)"
check "and goes on writing" sh -c "sleep 2; test \"\$(kubectl exec deploy/mover -- sh -c 'wc -l < /data/log')\" -gt $LINES"
check "the last pass compared contents" is = Checksum jp '{.spec.sync.verify}' localcsiagentoperation "$MOVER_PV-sync-$(lv '{.metadata.generation}' "$MOVER_PV")"
check "the migration says how long the volume could not be mounted" test "$(lvmig '{.status.downtimeSeconds}' there)" -ge 0
check "and tells in events" eventually 30 event MigrationSucceeded "the volumes and their pods are on node $B"
check "the controller counts it" eventually 30 is = 1 metric controller "" "local_path_csi_migration{namespace=\"default\",name=\"there\",target=\"$B\",phase=\"Succeeded\"}"

mover 60
check "a pod that takes a minute to stop runs on node B" eventually 180 mover_ready_on "$B"
migrate back "$A" "cutoverTimeout: 15s"
check "a migration whose pod does not stop within its cutoverTimeout fails" eventually 180 is = Failed lvmig '{.status.phase}' back
check "and says why" sh -c "kubectl get localvolumemigration back -o jsonpath='{.status.message}' | grep -q 'not let go within 15s'"
check "the copy it made is cancelled" is = Completed jp '{.status.state}' localcsiagentoperation "$MOVER_PV-cancel-$(lvmig '{.metadata.uid}' back | cut -c1-8)"
check "the volume stays on node B" is = "$B/$B" lv '{.spec.node}/{.status.node}' "$MOVER_PV"
check "and its label is there again" eventually 30 is = "$B" labelled "$MOVER_PV"
check "and its pod comes back there" eventually 180 mover_ready_on "$B"
check "with its data" test "$(kubectl exec deploy/mover -- head -1 /data/log)" = first

claim_and_pod bare local-floating "$A"
kubectl wait pod/bare --for=condition=Ready --timeout=180s >/dev/null
kubectl apply -f - >/dev/null <<YAML
apiVersion: $API_GROUP/v1alpha1
kind: LocalVolumeMigration
metadata: {name: bare}
spec: {claims: [bare], targetNode: $B}
YAML
check "a pod nothing would start again is not evicted: the migration is refused" eventually 30 is = Failed lvmig '{.status.phase}' bare
check "and says why" sh -c "kubectl get localvolumemigration bare -o jsonpath='{.status.message}' | grep -q 'pod bare has no controller'"
check "the spec of a migration cannot be changed" sh -c "! kubectl patch localvolumemigration bare --type merge -p '{\"spec\":{\"targetNode\":\"$A\"}}'"
check "a migration names claims or pods, not both" sh -c "! kubectl apply -f - <<YAML
apiVersion: $API_GROUP/v1alpha1
kind: LocalVolumeMigration
metadata: {name: both}
spec: {claims: [bare], podSelector: {matchLabels: {app: mover}}, targetNode: $B}
YAML"
kubectl delete localvolumemigration there back bare --wait=true >/dev/null
kubectl delete deployment mover --wait=true >/dev/null; kubectl delete pod bare --wait=true >/dev/null
kubectl wait pods -l app=mover --for=delete --timeout=120s >/dev/null 2>&1 || true
kubectl delete pvc mover bare --wait=true >/dev/null
check "the volume of a migration is removed when its claim is" eventually 120 gone localpathvolume "$MOVER_PV"

echo "== migration of a pinned volume and its pod"
# A Deployment whose pod appends a line to /data/log five times a second, on a Pinned volume.
kubectl apply -f - >/dev/null <<YAML
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: keeper}
spec: {accessModes: [ReadWriteOnce], storageClassName: local, resources: {requests: {storage: 100Mi}}}
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: keeper}
spec:
  replicas: 1
  strategy: {type: Recreate}
  selector: {matchLabels: {app: keeper}}
  template:
    metadata: {labels: {app: keeper}}
    spec:
      terminationGracePeriodSeconds: 1
      securityContext: {runAsUser: 1000, runAsGroup: 1000, fsGroup: 2000}
      containers:
        - name: app
          image: "busybox:1.37"
          command: [sh, -c, '[ -e /data/log ] || echo first > /data/log; while :; do date >> /data/log; sleep 0.2; done']
          volumeMounts: [{name: data, mountPath: /data}]
      volumes: [{name: data, persistentVolumeClaim: {claimName: keeper}}]
YAML
keeper_ready_on() { kubectl wait pods -l app=keeper --for=condition=Ready --timeout=5s && test "$(kubectl get pods -l app=keeper -o jsonpath='{.items[*].spec.nodeName}')" = "$1"; }
check "a pod of a Deployment writes to a pinned volume" eventually 180 kubectl wait pods -l app=keeper --for=condition=Ready --timeout=5s
# The migration moves the volume from the node that the scheduler chose to the other worker.
FROM="$(kubectl get pods -l app=keeper -o jsonpath='{.items[0].spec.nodeName}')"
TO="$A"; [ "$FROM" != "$A" ] || TO="$B"
KEEPER_PV="$(jp '{.spec.volumeName}' pvc keeper)"
KEEPER_PV_UID="$(jp '{.metadata.uid}' pv "$KEEPER_PV")"
check "its PersistentVolume asks for a node with the label of the volume" asks_for_label "$KEEPER_PV"
check "which the node of the pod carries" is = "$FROM" labelled "$KEEPER_PV"
kubectl apply -f - >/dev/null <<YAML
apiVersion: $API_GROUP/v1alpha1
kind: LocalVolumeMigration
metadata: {name: pinned}
spec: {podSelector: {matchLabels: {app: keeper}}, targetNode: $TO}
YAML
check "a migration of a pinned volume succeeds" eventually 300 is = Succeeded lvmig '{.status.phase}' pinned
check "the volume is on the other node" is = "$TO/$TO/Ready" lv '{.spec.node}/{.status.node}/{.status.phase}' "$KEEPER_PV"
check "the label its PersistentVolume asks for is on that node alone" eventually 30 is = "$TO" labelled "$KEEPER_PV"
check "the PersistentVolume is the object it was: the migration does not touch it" is = "$KEEPER_PV_UID" jp '{.metadata.uid}' pv "$KEEPER_PV"
check "and its claim stays bound to it" is = Bound jp '{.status.phase}' pvc keeper
check "the pod runs there" eventually 180 keeper_ready_on "$TO"
check "and finds what the pod before it wrote" is = first kubectl exec deploy/keeper -- head -1 /data/log
kubectl delete localvolumemigration pinned --wait=true >/dev/null
kubectl delete deployment keeper --wait=true >/dev/null
kubectl wait pods -l app=keeper --for=delete --timeout=120s >/dev/null 2>&1 || true
kubectl delete pvc keeper --wait=true >/dev/null
check "the PersistentVolume of a migrated volume is deleted with its claim" eventually 120 gone pv "$KEEPER_PV"
check "and so is the volume" eventually 120 gone localpathvolume "$KEEPER_PV"
check "and the label of the volume" eventually 30 is = "" labelled "$KEEPER_PV"

echo "== events where kubectl describe shows them"
check "pool events on the LocalPathNode" sh -c "kubectl describe localpathnode $A | grep -q PoolReady"

echo "== node whose agent is gone"
AGENTLESS="${WORKERS[0]}"
check "the Node owns its LocalPathNode" is = "Node/$(jp '{.metadata.uid}' node "$AGENTLESS")" jp '{.metadata.ownerReferences[0].kind}/{.metadata.ownerReferences[0].uid}' localpathnode "$AGENTLESS"
claim_and_pod lonely local "$AGENTLESS"
kubectl wait pod/lonely --for=condition=Ready --timeout=180s >/dev/null
PV="$(jp '{.spec.volumeName}' pvc lonely)"
kubectl label node "$AGENTLESS" local-path-csi.domik.fi/storage- >/dev/null
agents_on() { kubectl -n local-path-csi get pods -l app.kubernetes.io/component=agent --field-selector "spec.nodeName=$1" -o name | wc -l; }
check "without the label the agent leaves the node" eventually 90 is = 0 agents_on "$AGENTLESS"
check "a running pod keeps its volume" pod_sh lonely 'echo still-here > /data/file'
sleep 80
kubectl patch pvc lonely --type=merge -p '{"spec":{"resources":{"requests":{"storage":"200Mi"}}}}' >/dev/null
check "a resize is refused with the reason" eventually 120 sh -c "kubectl get events --field-selector involvedObject.name=lonely -o jsonpath='{.items[*].message}' | grep -q 'has not reported'"
check "the controller reports the agent as gone" eventually 60 is = 0 metric controller "" "local_path_csi_node_agent_alive{node=\"$AGENTLESS\"}"
check "and its volume as stranded" is = 1 metric controller "" "local_path_csi_node_volumes_without_agent{node=\"$AGENTLESS\"}"
check "and the size of the volume is left alone" is = 104857600 jp '{.spec.sizeBytes}' localpathvolume "$PV"
kubectl label node "$AGENTLESS" local-path-csi.domik.fi/storage= >/dev/null
check "with the agent back the resize goes through" eventually 400 is = 200Mi jp '{.status.capacity.storage}' pvc lonely
check "no volume is stranded any more" eventually 60 is = 0 metric controller "" "local_path_csi_node_volumes_without_agent{node=\"$AGENTLESS\"}"
check "and the pod sees it" eventually 30 is = 204800 pod_sh lonely "df -k /data | tail -1 | awk '{print \$2}'"
kubectl delete pod lonely --wait=true >/dev/null; kubectl delete pvc lonely --wait=true >/dev/null

echo "== LocalPathVolume that is lost while its PersistentVolume stays"
BEREFT="${WORKERS[0]}"
claim_and_pod bereft local "$BEREFT"
kubectl wait pod/bereft --for=condition=Ready --timeout=180s >/dev/null
pod_sh bereft 'echo mine > /data/file'
PV="$(jp '{.spec.volumeName}' pvc bereft)"; PV_UID="$(jp '{.metadata.uid}' pv "$PV")"
kubectl delete pod bereft --wait=true >/dev/null
eventually 60 is = "" jp '{.status.attachedNode}' localpathvolume "$PV"
eventually 60 is = "" jp "{.items[?(@.spec.source.persistentVolumeName==\"$PV\")].metadata.name}" volumeattachments
# The LocalPathVolume is deleted by force while its agent is paused. A running agent would put
# its finalizer back, or would treat the deletion as intended and remove the data.
docker pause "$BEREFT" >/dev/null
kubectl patch localpathvolume "$PV" --type=merge -p '{"metadata":{"finalizers":null}}' >/dev/null
kubectl delete localpathvolume "$PV" --wait=true >/dev/null
docker unpause "$BEREFT" >/dev/null
check "the agent brings the LocalPathVolume back, as an orphan, though its PersistentVolume is there" eventually 180 is = "Orphaned/$BEREFT" jp '{.status.phase}/{.spec.node}' localpathvolume "$PV"
check "the agent of its node cannot take the mark off it" \
  answers "an agent neither takes the mark off a volume that was brought back nor puts it on one" "$BEREFT" "localpathvolumes/$PV" "{\"metadata\":{\"labels\":{\"$API_GROUP/restore-pv\":null}}}"
claim_and_pod bereft local "$BEREFT"
check "the pod of its claim is not given it: that the directory is the volume, only its node has said" eventually 120 event FailedAttachVolume "annotated the LocalPathVolume $API_GROUP/restore-approved=true"
check "and the volume stays an orphan, whatever is left of it in the cluster" is = "Orphaned/" jp '{.status.phase}/{.status.attachedNode}' localpathvolume "$PV"
kubectl annotate localpathvolume "$PV" "$API_GROUP/restore-approved=true" >/dev/null
check "approved by an administrator, it is a volume like any other again" eventually 60 is = "Ready/" jp "{.status.phase}/{.metadata.labels.${API_GROUP//./\\.}/restore-pv}" localpathvolume "$PV"
check "with the PersistentVolume it had" is = "$PV_UID" jp '{.metadata.uid}' pv "$PV"
check "and the pod of its claim finds its data" sh -c "kubectl wait pod/bereft --for=condition=Ready --timeout=300s && test \"\$(kubectl exec bereft -- cat /data/file)\" = mine"
kubectl delete pod bereft --wait=true >/dev/null; kubectl delete pvc bereft --wait=false >/dev/null
check "deleted with its claim, as any volume is" eventually 120 gone localpathvolume "$PV"

echo "== volume that was brought back follows its pod"
claim_and_pod adopted local-floating "$A"
kubectl wait pod/adopted --for=condition=Ready --timeout=180s >/dev/null
pod_sh adopted 'echo kept > /data/file'
PV="$(jp '{.spec.volumeName}' pvc adopted)"
kubectl delete pod adopted --wait=true >/dev/null
eventually 60 is = "" jp '{.status.attachedNode}' localpathvolume "$PV"
eventually 60 is = "" jp "{.items[?(@.spec.source.persistentVolumeName==\"$PV\")].metadata.name}" volumeattachments
# The LocalPathVolume is deleted by force while its agent is paused, as in the scenario above.
docker pause "$A" >/dev/null
kubectl patch localpathvolume "$PV" --type=merge -p '{"metadata":{"finalizers":null}}' >/dev/null
kubectl delete localpathvolume "$PV" --wait=true >/dev/null
docker unpause "$A" >/dev/null
check "brought back, the volume has no node on record: its agent is not let to say where the data is" eventually 180 is = "Orphaned/$A/" lv '{.status.phase}/{.spec.node}/{.status.node}' "$PV"
kubectl annotate localpathvolume "$PV" "$API_GROUP/restore-approved=true" >/dev/null
check "approved, it has the node of its directory on record" eventually 60 is = "$A/" lv "{.status.node}/{.metadata.labels.${API_GROUP//./\\.}/restore-pv}" "$PV"
claim_and_pod adopted local-floating "$B"
check "its pod starts on another node, and finds its data there" sh -c "kubectl wait pod/adopted --for=condition=Ready --timeout=300s && test \"\$(kubectl exec adopted -- cat /data/file)\" = kept"
check "the volume has followed it: the data was copied, in one move" is = "$B/$B/$B/1/Ready" lv '{.spec.node}/{.status.node}/{.status.attachedNode}/{.status.moves}/{.status.phase}' "$PV"
check "the node it left keeps its copy in the trash" eventually 60 node_sh "$A" "test ! -e /mnt/local-path-csi/volumes/$PV && grep -q kept /mnt/local-path-csi/trash/$PV.*/data/file"
kubectl delete pod adopted --wait=true >/dev/null; kubectl delete pvc adopted --wait=false >/dev/null
check "deleted with its claim, as any volume is" eventually 120 gone localpathvolume "$PV"

echo "== node that leaves the cluster and comes back"
LEAVING="${WORKERS[1]}"
claim_and_pod stranded local "$LEAVING"
kubectl wait pod/stranded --for=condition=Ready --timeout=180s >/dev/null
pod_sh stranded 'echo survivor > /data/file'
PV="$(jp '{.spec.volumeName}' pvc stranded)"
kubectl delete pod stranded --wait=true >/dev/null
eventually 60 is = "" jp '{.status.attachedNode}' localpathvolume "$PV"
# The node goes down: the kubelet and the agent stop at the same moment, as in a power cut.
docker pause "$LEAVING" >/dev/null
kubectl delete node "$LEAVING" --wait=true >/dev/null
kubectl delete pvc stranded --wait=false >/dev/null
check "a volume of a node that is gone is deleted without its agent" eventually 180 gone pv "$PV"
check "its LocalPathVolume is released" eventually 30 gone localpathvolume "$PV"
check "an event says that the data was left on the node" eventually 30 event DeletedWithoutNode "its data stays on the disk"
docker unpause "$LEAVING" >/dev/null
check "the data stays on the node" node_sh "$LEAVING" "grep -q survivor /mnt/local-path-csi/volumes/$PV/data/file"
check "the LocalPathNode of the deleted Node is gone with it" eventually 60 gone localpathnode "$LEAVING"
# The node boots again. The kubelet is restarted, because a kubelet registers its Node only when
# it starts.
node_sh "$LEAVING" 'systemctl restart kubelet'
eventually 120 kubectl get node "$LEAVING"
kubectl label node "$LEAVING" local-path-csi.domik.fi/storage= >/dev/null
check "when the node returns, it reports its pools again, owned by the new Node" eventually 240 is = "Ready/$(jp '{.metadata.uid}' node "$LEAVING")" jp '{.status.pools[0].state}/{.metadata.ownerReferences[0].uid}' localpathnode "$LEAVING"
check "when the node returns, the volume comes back, as an orphan" eventually 240 is = "Orphaned/$LEAVING" jp '{.status.phase}/{.spec.node}' localpathvolume "$PV"
# A claim with the same name requests the volume by name. This does not restore the volume: only
# the node says which directory is the volume with that name, and that is not enough without the
# approval of an administrator.
claim_and_pod stranded local "$LEAVING" 100Mi "$PV"
# Wait 25 seconds: in this time the controller checks the restored volumes at least twice.
check "a claim that names the volume does not get it by that" sh -c "sleep 25; ! kubectl get pv $PV"
kubectl annotate localpathvolume "$PV" "$API_GROUP/restore-approved=true" >/dev/null
check "approved by an administrator, the volume gets a PersistentVolume reserved for the claim it had" eventually 60 is = "default/stranded/Retain" jp '{.spec.claimRef.namespace}/{.spec.claimRef.name}/{.spec.persistentVolumeReclaimPolicy}' pv "$PV"
check "and the claim of the same name finds its data" sh -c "kubectl wait pod/stranded --for=condition=Ready --timeout=240s && test \"\$(kubectl exec stranded -- cat /data/file)\" = survivor"
check "the volume is an orphan no more" eventually 60 is = Ready jp '{.status.phase}' localpathvolume "$PV"

echo "== filesystem mounted at the path of a pool after the agent has started"
# So far the pool "absent" is a plain directory. Now a filesystem is mounted there. It has no
# project quota, so the pool is still refused, but for another reason. The running agent must
# notice the new mount.
node_sh "${WORKERS[0]}" 'mount -t tmpfs tmpfs /mnt/local-path-csi/absent'
check "the agent sees it without a restart" eventually 60 is = NoQuota pool_state "${WORKERS[0]}" absent
node_sh "${WORKERS[0]}" 'umount /mnt/local-path-csi/absent'
check "and sees it go" eventually 60 is = NotMountpoint pool_state "${WORKERS[0]}" absent

echo "== directories in parts"
# The agents now copy four parts of a volume at the same time. The setting is applied with a
# helm upgrade, so all checks above ran with one part, which is the default of the chart.
check "the driver is told of four parts with an upgrade" helm upgrade local-path-csi chart --namespace local-path-csi -f "$WORK/values.yaml" "${NAMES[@]}" --set transfer.parallelism=4
check "its agents come up with it" kubectl -n local-path-csi rollout status daemonset/local-path-csi-agent --timeout=240s
kubectl -n local-path-csi rollout status deployment/local-path-csi-controller --timeout=240s >/dev/null || true
pools_ready() { test "$(pool_state "$A" default)/$(pool_state "$B" default)" = Ready/Ready; }
check "and report their pools again" eventually 120 pools_ready
# agent_said <node> <pattern>: succeeds when a line of the log of the agent of the node matches
# the pattern. The whole log is read first: a grep that exits at its first match would make
# kubectl fail with a broken pipe.
agent_said() { local log; log="$(kubectl -n local-path-csi logs "$(agent_of "$1")" -c local-path-csi)" && grep -Eq -- "$2" <<<"$log"; }
# agent_never_said <node> <pattern>: succeeds when the log of the agent of the node can be read
# and no line of it matches the pattern.
agent_never_said() { local log; log="$(kubectl -n local-path-csi logs "$(agent_of "$1")" -c local-path-csi)" && test -n "$log" && ! grep -Eq -- "$2" <<<"$log"; }
# plant <pod>: creates a tree of 48 files in 6 directories under /data/tree, about 21 MiB. The
# tree has a hard link and a symlink, and modes that the kubelet does not change.
plant() {
  kubectl exec "$1" -- sh -c 'umask 002 && mkdir -p /data/tree && cd /data/tree &&
    for d in 1 2 3 4 5 6; do mkdir -p d$d/sub && for f in 1 2 3 4 5 6 7 8; do dd if=/dev/urandom of=d$d/sub/f$f bs=100k count=$f 2>/dev/null || exit 1; done; done &&
    mkdir hollow && ln d1/sub/f1 d2/hard && ln -s ../d1 d3/link && touch -d "2020-01-02 03:04:05" d4/sub/f4 && sync'
}
# tree_sum <pod>: prints a hash of everything in /data/tree: names, modes, owners, times, link
# counts and contents.
tree_sum() {
  kubectl exec "$1" -- sh -c 'cd /data/tree && { find . | sort | while read -r f; do stat -c "%n %a %u %g %Y %h %F" "$f"; done
    find . -type f | sort | while read -r f; do stat -c "%s" "$f"; md5sum "$f"; done; }' | md5sum | cut -d" " -f1
}
# lists_left <node>: prints how many file lists of copy passes the node keeps in its pool.
lists_left() { node_sh "$1" 'ls /mnt/local-path-csi/lists 2>/dev/null | wc -l'; }

kubectl apply -f - >/dev/null <<YAML
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: mover}
spec: {accessModes: [ReadWriteOnce], storageClassName: local-floating, resources: {requests: {storage: 100Mi}}}
YAML
kubectl cordon "$B" >/dev/null
mover 1
check "a pod of a Deployment writes to a volume on node A" eventually 180 mover_ready_on "$A"
kubectl uncordon "$B" >/dev/null
WIDE_PV="$(jp '{.spec.volumeName}' pvc mover)"
check "it has a tree of files for the copy to bring" plant deploy/mover
WIDE="$(tree_sum deploy/mover)" || true
migrate wide "$B"
check "a migration of the volume succeeds" eventually 300 is = Succeeded lvmig '{.status.phase}' wide
check "node A planned a pass over the files in four parts" agent_said "$A" "a pass over the files of the volume is planned .*volume=$WIDE_PV .*parts=4"
check "node B took the warm copy in parts" agent_said "$B" "the files of the volume come in parts .*volume=$WIDE_PV .*parts=4 .*checksum=false"
check "and compared the contents in parts on its last pass" agent_said "$B" "the files of the volume come in parts .*volume=$WIDE_PV .*parts=4 .*checksum=true"
check "the volume is on node B" is = "$B/$B/Ready" lv '{.spec.node}/{.status.node}/{.status.phase}' "$WIDE_PV"
check "and so is the pod" eventually 180 mover_ready_on "$B"
check "it finds what the pod on node A wrote first" is = first kubectl exec deploy/mover -- head -1 /data/log
check "and every file of the tree as it was: contents, owners, modes, times, links" is = "$WIDE" tree_sum deploy/mover
check "node A keeps no list of a pass that is over" eventually 30 is = 0 lists_left "$A"
check "node B keeps nothing half-done" node_sh "$B" "test -d /mnt/local-path-csi/volumes/$WIDE_PV/data && test -z \"\$(ls /mnt/local-path-csi/incoming)\""

# A migration with parallelism: 1 is copied in one part, as it was before parts existed,
# whatever transfer.parallelism the agents have.
migrate narrow "$A" "parallelism: 1"
check "a migration that asks for one part succeeds" eventually 300 is = Succeeded lvmig '{.status.phase}' narrow
check "node B, which had the data, planned no pass for it" agent_never_said "$B" "a pass over the files of the volume is planned .*volume=$WIDE_PV "
check "the pod is on node A again" eventually 180 mover_ready_on "$A"
check "with every file of the tree as it was" is = "$WIDE" tree_sum deploy/mover
kubectl delete localvolumemigration wide narrow --wait=true >/dev/null
kubectl delete deployment mover --wait=true >/dev/null
kubectl wait pods -l app=mover --for=delete --timeout=120s >/dev/null 2>&1 || true
kubectl delete pvc mover --wait=true >/dev/null

# A volume that follows its pod: no pod has the volume mounted while it is copied.
claim_and_pod wide-roam local-floating "$A"
check "a pod with a floating volume starts on node A" kubectl wait pod/wide-roam --for=condition=Ready --timeout=180s
WIDE_ROAM_PV="$(jp '{.spec.volumeName}' pvc wide-roam)"
check "it has a tree of files for the copy to bring" plant wide-roam
WIDE_ROAM="$(tree_sum wide-roam)" || true
kubectl delete pod wide-roam --wait=true >/dev/null
claim_and_pod wide-roam local-floating "$B"
check "a pod that can run on the other node only starts there" kubectl wait pod/wide-roam --for=condition=Ready --timeout=300s
check "the volume has followed it" is = "$B/$B/1/Ready" lv '{.spec.node}/{.status.node}/{.status.moves}/{.status.phase}' "$WIDE_ROAM_PV"
check "in four parts" agent_said "$B" "the files of the volume come in parts .*volume=$WIDE_ROAM_PV .*parts=4 .*checksum=false"
check "every file arrived as it was: contents, owners, modes, times, links" is = "$WIDE_ROAM" tree_sum wide-roam
check "node A keeps no list of a pass that is over" eventually 30 is = 0 lists_left "$A"
kubectl delete pod wide-roam --wait=true >/dev/null
kubectl delete pvc wide-roam --wait=true >/dev/null

echo "== volume that becomes a volume of another StorageClass with its data where it is"
# to_class <migration> <claim> <StorageClass> [more of the spec]: creates a LocalVolumeMigration
# that changes the StorageClass of the volume of the claim.
to_class() {
  kubectl apply -f - >/dev/null <<YAML
apiVersion: $API_GROUP/v1alpha1
kind: LocalVolumeMigration
metadata: {name: $1}
spec:
  claims: [$2]
  targetStorageClass: $3
  ${4:-}
YAML
}
# pod_of <pod> <claim> <node>: creates a pod on the node that mounts an existing claim at /data.
# The claim may have another name than the pod, and it is not created again.
pod_of() {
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
root_mode() { node_sh "$1" "stat -c %a /mnt/local-path-csi/volumes/$2/data"; }
kubectl apply -f - >/dev/null <<YAML
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata: {name: local-open}
provisioner: $DRIVER_NAME
parameters: {pool: default, mobility: Floating, dirMode: "0755", inodesPerGiB: "100000"}
volumeBindingMode: WaitForFirstConsumer
YAML
claim_and_pod classy local "$A"
check "a pod with a pinned volume starts on node A" kubectl wait pod/classy --for=condition=Ready --timeout=180s
CLASSY_PV="$(jp '{.spec.volumeName}' pvc classy)"
CLASSY_POD="$(jp '{.metadata.uid}' pod classy)"
pod_sh classy 'echo kept > /data/file'
CLASSY_MODE="$(root_mode "$A" "$CLASSY_PV")" || true

to_class to-floating classy local-floating
check "a migration to a StorageClass of the same pool succeeds" eventually 120 is = Succeeded lvmig '{.status.phase}' to-floating
check "kubectl shows the StorageClass as its target" sh -c "kubectl get localvolumemigration to-floating --no-headers | grep -q ' local-floating '"
check "no pod was stopped for it" is = "0/$CLASSY_POD" sh -c "kubectl get localvolumemigration to-floating -o 'jsonpath={.status.downtimeSeconds}/'; kubectl get pod classy -o 'jsonpath={.metadata.uid}'"
check "nothing was asked of an agent" is = 0 count kubectl get localcsiagentoperations -l "$API_GROUP/volume=$CLASSY_PV" --no-headers
check "the volume is of the StorageClass and follows its pods" is = "local-floating/Floating/default" lv '{.spec.storageClass}/{.spec.mobility}/{.spec.pool}' "$CLASSY_PV"
check "the agent keeps it by the new record" eventually 60 provisioned "$CLASSY_PV"
check "and has written that next to the data" eventually 60 node_sh "$A" "grep -q '\"storageClass\": \"local-floating\"' /mnt/local-path-csi/volumes/$CLASSY_PV/volume.json"
check "the claim names the StorageClass it was made with" is = local jp '{.spec.storageClassName}' pvc classy
check "an event of the migration says what was done" event StorageClassChanged "claim classy is of StorageClass local-floating now"
check "the metric of the migration names the StorageClass" eventually 30 is = 1 metric controller "" "local_path_csi_migration{namespace=\"default\",name=\"to-floating\",target=\"local-floating\",phase=\"Succeeded\"}"

# Check what mobility Floating gives: the volume follows a pod that can run only on the other
# node.
kubectl delete pod classy --wait=true >/dev/null
pod_of classy classy "$B"
check "the volume that became floating follows its pod to node B" kubectl wait pod/classy --for=condition=Ready --timeout=300s
check "with its data" is = kept pod_sh classy 'cat /data/file'
check "and is there" is = "$B/$B" lv '{.spec.node}/{.status.node}' "$CLASSY_PV"

# The StorageClass local-open has another dirMode and a limit of files (inodesPerGiB), and it
# was created after the volume.
to_class to-open classy local-open
check "a migration to a StorageClass with another dirMode succeeds" eventually 120 is = Succeeded lvmig '{.status.phase}' to-open
check "the root of the volume has the mode of the StorageClass" eventually 60 is = 755 root_mode "$B" "$CLASSY_PV"
check "it had the mode of the one before" test "$CLASSY_MODE" != 755
check "the volume has the limit of files of the StorageClass" is = 100000 lv '{.spec.inodesPerGiB}' "$CLASSY_PV"
check "the pod kept running" is = Running jp '{.status.phase}' pod classy

# Migrate back to the StorageClass that the volume was created with. The volume is Pinned again.
to_class to-local classy local
check "a migration back succeeds" eventually 120 is = Succeeded lvmig '{.status.phase}' to-local
check "the volume is pinned again, with no limit of files" is = "local/Pinned/0" lv '{.spec.storageClass}/{.spec.mobility}/{.spec.inodesPerGiB}' "$CLASSY_PV"
to_class to-local-again classy local
check "a migration to the StorageClass the volume is of has nothing to do" eventually 60 is = Succeeded lvmig '{.status.phase}' to-local-again

# Migrations that are refused.
to_class to-plain classy local-plain
check "a migration to a StorageClass of another pool takes a copy: it is refused for a pod nothing would start again" eventually 60 is = Failed lvmig '{.status.phase}' to-plain
check "with the reason" sh -c "kubectl get localvolumemigration to-plain -o 'jsonpath={.status.message}' | grep -q 'pod classy has no controller'"
to_class to-none classy no-such-class
check "a migration to a StorageClass there is none of is refused" eventually 60 is = Failed lvmig '{.status.phase}' to-none
to_class to-both classy local-floating "targetNode: $A"
check "a migration that names a node and a StorageClass is refused" eventually 60 is = Failed lvmig '{.status.phase}' to-both
check "the volume is as it was" is = "local/Pinned/default" lv '{.spec.storageClass}/{.spec.mobility}/{.spec.pool}' "$CLASSY_PV"
check "and its pod has its data" is = kept pod_sh classy 'cat /data/file'
kubectl delete localvolumemigration to-floating to-open to-local to-local-again to-plain to-none to-both --wait=true >/dev/null
kubectl delete pod classy --wait=true >/dev/null
kubectl delete pvc classy --wait=true >/dev/null
kubectl delete storageclass local-open >/dev/null

echo "== claim and PersistentVolume of a volume of another StorageClass"
# marked <kind> <StorageClass> <pool>: prints the objects of the kind that have the labels of a
# volume with this StorageClass and pool.
marked() { kubectl get "$1" -l "$API_GROUP/storage-class=$2,$API_GROUP/pool=$3" -o name; }
# unmarked <kind> <name>: succeeds when the object has neither of the two labels.
unmarked() {
  local labels
  labels="$(kubectl get "$1" "$2" -o jsonpath='{.metadata.name} {.metadata.labels}')" || return 1
  ! printf '%s' "$labels" | grep -q -e "$API_GROUP/storage-class" -e "$API_GROUP/pool"
}
not_asked() { ! lv '{.metadata.annotations}' "$1" | grep -q "$API_GROUP/recreate-pv"; }
claim_and_pod marked local "$A"
check "a pod with a pinned volume starts on node A" kubectl wait pod/marked --for=condition=Ready --timeout=180s
MARKED_PV="$(jp '{.spec.volumeName}' pvc marked)"
pod_sh marked 'echo kept > /data/file'
# Wait longer than the controller needs to check every volume.
sleep 15
check "a claim of the StorageClass of its volume has no labels of it" unmarked pvc marked
check "nor has the PersistentVolume" unmarked pv "$MARKED_PV"
to_class mark-floating marked local-floating
check "the volume becomes one of another StorageClass" eventually 120 is = Succeeded lvmig '{.status.phase}' mark-floating
check "its claim says so in labels: it cannot name another StorageClass" eventually 60 is = persistentvolumeclaim/marked marked pvc local-floating default
check "and so does its PersistentVolume" eventually 60 is = "persistentvolume/$MARKED_PV" marked pv local-floating default
check "both name the StorageClass of before" is = local/local sh -c "kubectl get pvc marked -o 'jsonpath={.spec.storageClassName}/'; kubectl get pv $MARKED_PV -o 'jsonpath={.spec.storageClassName}'"
check "an event of the claim says what the labels are for" eventually 30 sh -c "kubectl get events --field-selector reason=StorageClassLabelled,involvedObject.kind=PersistentVolumeClaim,involvedObject.name=marked -o 'jsonpath={.items[*].message}' | grep -q 'the volume is of StorageClass local-floating, in pool default'"
kubectl label pvc marked "$API_GROUP/storage-class-" >/dev/null
kubectl label pv "$MARKED_PV" "$API_GROUP/pool-" >/dev/null
check "a label that was taken off the claim is put back" eventually 60 is = persistentvolumeclaim/marked marked pvc local-floating default
check "and one taken off the PersistentVolume" eventually 60 is = "persistentvolume/$MARKED_PV" marked pv local-floating default
to_class mark-local marked local
check "the volume becomes one of the StorageClass its claim names" eventually 120 is = Succeeded lvmig '{.status.phase}' mark-local
check "the labels are taken off the claim" eventually 60 unmarked pvc marked
check "and off the PersistentVolume" eventually 60 unmarked pv "$MARKED_PV"
kubectl label pvc marked "$API_GROUP/storage-class=local-floating" "$API_GROUP/pool=default" >/dev/null
check "labels put by hand on a claim of the StorageClass of its volume are taken off" eventually 60 unmarked pvc marked
kubectl label pv "$MARKED_PV" "$API_GROUP/storage-class=local-floating" "$API_GROUP/pool=default" >/dev/null
check "and so are those put on its PersistentVolume" eventually 60 unmarked pv "$MARKED_PV"

# Create the claim and the PersistentVolume again around the same data. This is for a cluster
# where these objects must name the StorageClass that the volume has now.
to_class mark-again marked local-floating
check "the volume is of the other StorageClass again" eventually 120 is = Succeeded lvmig '{.status.phase}' mark-again
check "and its claim says so" eventually 60 is = persistentvolumeclaim/marked marked pvc local-floating default
kubectl annotate localpathvolume "$MARKED_PV" "$API_GROUP/recreate-pv=true" >/dev/null
check "a request for the PersistentVolume of a volume that has one is taken off" eventually 60 not_asked "$MARKED_PV"
check "an event says that nothing was made" eventually 30 event PersistentVolumeExists "PersistentVolume $MARKED_PV exists"
MARKED_PV_UID="$(jp '{.metadata.uid}' pv "$MARKED_PV")"
kubectl patch pv "$MARKED_PV" -p '{"spec":{"persistentVolumeReclaimPolicy":"Retain"}}' >/dev/null
kubectl delete pod marked --wait=true >/dev/null
kubectl delete pvc marked --wait=true >/dev/null
kubectl delete pv "$MARKED_PV" --wait=true --timeout=120s >/dev/null
check "the claim and the PersistentVolume are gone" sh -c "! kubectl get pvc marked && ! kubectl get pv $MARKED_PV"
check "the volume stays, with its data" sh -c "sleep 5; test \"\$(kubectl get localpathvolume $MARKED_PV -o 'jsonpath={.status.phase}')\" = Ready && docker exec $A cat /mnt/local-path-csi/volumes/$MARKED_PV/data/file | grep -q kept"
check "nobody makes its PersistentVolume unasked" gone pv "$MARKED_PV"
kubectl annotate localpathvolume "$MARKED_PV" "$API_GROUP/recreate-pv=true" >/dev/null
check "asked for, the PersistentVolume is made again" kubectl wait --for=create "pv/$MARKED_PV" --timeout=120s
check "it is another object" test "$(jp '{.metadata.uid}' pv "$MARKED_PV")" != "$MARKED_PV_UID"
check "of the StorageClass the volume is of, kept when released, reserved for the claim on record" is = "local-floating/Retain/default/marked/" jp '{.spec.storageClassName}/{.spec.persistentVolumeReclaimPolicy}/{.spec.claimRef.namespace}/{.spec.claimRef.name}/{.spec.claimRef.uid}' pv "$MARKED_PV"
check "the request is taken off" eventually 60 not_asked "$MARKED_PV"
check "an event says what was made" eventually 30 event PersistentVolumeRecreated "PersistentVolume $MARKED_PV is made again with StorageClass local-floating"
claim_and_pod marked local-floating "$A"
check "a claim of the new StorageClass with the old name gets the volume" eventually 120 is = "$MARKED_PV" jp '{.spec.volumeName}' pvc marked
check "its pod starts" kubectl wait pod/marked --for=condition=Ready --timeout=180s
check "on the data of before" is = kept pod_sh marked 'cat /data/file'
check "the claim names the StorageClass the volume is of" is = local-floating jp '{.spec.storageClassName}' pvc marked
sleep 15
check "so it needs no labels" unmarked pvc marked
check "nor does the PersistentVolume" unmarked pv "$MARKED_PV"
kubectl patch pv "$MARKED_PV" -p '{"spec":{"persistentVolumeReclaimPolicy":"Delete"}}' >/dev/null
kubectl delete localvolumemigration mark-floating mark-local mark-again --wait=true >/dev/null
kubectl delete pod marked --wait=true >/dev/null
kubectl delete pvc marked --wait=true >/dev/null
check "set back to Delete, the PersistentVolume made again goes with its claim, and the volume with it" eventually 120 gone localpathvolume "$MARKED_PV"

echo "== volume that becomes a volume of a StorageClass of another pool"
# swap_ready: succeeds when the pod of the Deployment is Ready on the node where it was when
# this section began.
swap_ready() { kubectl wait pods -l app=mover --for=condition=Ready --timeout=5s && test "$(kubectl get pods -l app=mover -o jsonpath='{.items[*].spec.nodeName}')" = "$SWAP_NODE"; }
swap_sum() { kubectl exec deploy/mover -- md5sum /data/blob | cut -d' ' -f1; }
# in_pool <path of the pool> <part>: prints what the node of the volume has of this volume in
# the directory <part> of the pool.
in_pool() { node_sh "$SWAP_NODE" "ls -d $1/$2/$SWAP_PV* 2>/dev/null"; }
kubectl apply -f - >/dev/null <<YAML
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: mover}
spec: {accessModes: [ReadWriteOnce], storageClassName: local, resources: {requests: {storage: 100Mi}}}
YAML
mover 1
check "a pod of a Deployment writes to a pinned volume" eventually 180 kubectl wait pods -l app=mover --for=condition=Ready --timeout=5s
SWAP_PV="$(jp '{.spec.volumeName}' pvc mover)"
SWAP_NODE="$(lv '{.status.node}' "$SWAP_PV")"
kubectl exec deploy/mover -- sh -c 'dd if=/dev/urandom of=/data/blob bs=1M count=30 2>/dev/null'
SWAP_SUM="$(swap_sum)"
check "an agent does not say what a volume was before a change of its StorageClass" \
  answers "an agent does not change status.from of a volume" "$SWAP_NODE" "localpathvolumes/$SWAP_PV/status" '{"status":{"from":{"pool":"plain","dirMode":"0770"}}}'
to_class swap-plain mover local-plain
SWAP_UID="$(lvmig '{.metadata.uid}' swap-plain)"
check "a migration copies the volume into the other pool of its node while the pod writes" eventually 120 is = "Copied/$SWAP_NODE/$SWAP_NODE/plain" jp '{.status.state}/{.spec.node}/{.spec.copy.sourceNode}/{.spec.copy.description.pool}' localcsiagentoperation "$SWAP_PV-copy-${SWAP_UID:0:8}"
check "it succeeds" eventually 300 is = Succeeded lvmig '{.status.phase}' swap-plain
check "the volume is of the other StorageClass and pool, on its node, after one hand over" is = "local-plain/plain/$SWAP_NODE/$SWAP_NODE/1/Ready" lv '{.spec.storageClass}/{.spec.pool}/{.spec.node}/{.status.node}/{.status.moves}/{.status.phase}' "$SWAP_PV"
check "nothing is on record of what it was" is = "" lv '{.status.from}' "$SWAP_PV"
check "its data is in the other pool" in_pool /var/lib/local-path-csi-plain volumes
check "what it was is kept in the trash of the pool of before" eventually 60 in_pool /mnt/local-path-csi trash
check "and is no volume there" sh -c "! docker exec $SWAP_NODE test -e /mnt/local-path-csi/volumes/$SWAP_PV"
check "an event says where it is kept" eventually 30 event MovedToTrash "the volume is in pool plain now: what it was in pool default on node $SWAP_NODE"
check "the pod is back on its node" eventually 180 swap_ready
check "it finds what the pod of before wrote" is = first kubectl exec deploy/mover -- head -1 /data/log
check "every byte of it" is = "$SWAP_SUM" swap_sum
LINES="$(lines)"
check "and goes on writing" sh -c "sleep 2; test \"\$(kubectl exec deploy/mover -- sh -c 'wc -l < /data/log')\" -gt $LINES"
check "the last pass compared contents" is = Checksum jp '{.spec.sync.verify}' localcsiagentoperation "$SWAP_PV-sync-$(lv '{.metadata.generation}' "$SWAP_PV")"
check "the migration says how long the volume could not be mounted" test "$(lvmig '{.status.downtimeSeconds}' swap-plain)" -ge 0
check "the claim says in labels what its volume is of" eventually 60 is = persistentvolumeclaim/mover marked pvc local-plain plain
check "the controller counts the volume in the pool it is in" eventually 60 is = 1 metric controller "" "local_path_csi_volumes{node=\"$SWAP_NODE\",pool=\"plain\",mobility=\"Pinned\",phase=\"Ready\"}"

# Migrate back, into a pool with quota.
to_class swap-local mover local
check "a migration back to the StorageClass of the claim succeeds" eventually 300 is = Succeeded lvmig '{.status.phase}' swap-local
check "the volume is in the pool of before, after two hand overs" is = "local/default/$SWAP_NODE/2/Ready" lv '{.spec.storageClass}/{.spec.pool}/{.status.node}/{.status.moves}/{.status.phase}' "$SWAP_PV"
check "its data is a volume there again" in_pool /mnt/local-path-csi volumes
check "the labels are taken off the claim" eventually 60 unmarked pvc mover
check "the pod is back" eventually 180 swap_ready
check "with every byte" is = "$SWAP_SUM" swap_sum
check "the volume has its size again: a write past it fails" sh -c '! kubectl exec deploy/mover -- dd if=/dev/zero of=/data/big bs=1M count=200'
kubectl exec deploy/mover -- rm -f /data/big

# A change of StorageClass that is cancelled.
mover 60
check "a pod that takes a minute to stop runs on the node" eventually 180 swap_ready
to_class swap-late mover local-plain "cutoverTimeout: 15s"
check "a migration whose pod does not stop within its cutoverTimeout fails" eventually 240 is = Failed lvmig '{.status.phase}' swap-late
check "and says why" sh -c "kubectl get localvolumemigration swap-late -o jsonpath='{.status.message}' | grep -q 'not let go within 15s'"
check "the copy it made is cancelled" is = Completed jp '{.status.state}' localcsiagentoperation "$SWAP_PV-cancel-$(lvmig '{.metadata.uid}' swap-late | cut -c1-8)"
check "the volume is what it was" is = "local/default/$SWAP_NODE/2/" lv '{.spec.storageClass}/{.spec.pool}/{.status.node}/{.status.moves}/{.status.from}' "$SWAP_PV"
check "nothing of the copy stays in the other pool" eventually 60 sh -c "! docker exec $SWAP_NODE sh -c 'ls -d /var/lib/local-path-csi-plain/incoming/$SWAP_PV* /var/lib/local-path-csi-plain/volumes/$SWAP_PV*'"
check "its pod comes back" eventually 180 swap_ready
check "with its data" is = "$SWAP_SUM" swap_sum
kubectl delete localvolumemigration swap-plain swap-local swap-late --wait=true >/dev/null
kubectl delete deployment mover --wait=true >/dev/null
kubectl wait pods -l app=mover --for=delete --timeout=120s >/dev/null 2>&1 || true
kubectl delete pvc mover --wait=true >/dev/null
check "the volume is removed when its claim is" eventually 120 gone localpathvolume "$SWAP_PV"

if [ "$FAILED" != 0 ] && [ "${DEBUG:-0}" = 1 ]; then
  echo "== diagnostics"
  kubectl get localpathnodes,localpathvolumes,pv,pvc,pods -A -o wide 2>&1 | tail -40
  kubectl -n local-path-csi logs deployment/local-path-csi-controller -c local-path-csi --tail=30 2>&1
  kubectl -n local-path-csi logs daemonset/local-path-csi-agent -c local-path-csi --tail=30 2>&1
  kubectl get events -A --sort-by=.lastTimestamp 2>&1 | tail -25
fi
exit "$FAILED"
