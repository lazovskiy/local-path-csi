# Architecture

This page describes the components of local-path-csi, its custom resources and how a volume is
stored on a node. For the values mentioned here, see the [chart README](../chart/README.md#values).

## Components

| Workload | Containers | Runs on |
|---|---|---|
| Deployment `local-path-csi-controller` | `local-path-csi` (the driver, started as `controller`), `csi-provisioner`, `csi-attacher`, `csi-resizer` | any node |
| DaemonSet `local-path-csi-agent` | `local-path-csi` (the driver, started as `agent`), `registrar` (csi-node-driver-registrar) | storage nodes |

The controller never touches a disk. It writes into the custom resources what each volume must
be. The agent on the node of the volume reads them and does the work on the disk.

## Custom resources

All resources are in the API group `local-path-csi.domik.fi/v1alpha1`.

| Kind | Short name | Scope | Purpose |
|---|---|---|---|
| `LocalPathVolume` | `lpv` | cluster | One object per volume. It has the same name as the PersistentVolume. `spec` holds the pool, the size and the node. The agent of that node creates the volume and reports the result in `status`. |
| `LocalPathNode` | `lpn` | cluster | One object per storage node. It holds the state and the size of each pool on the node. |
| `LocalCSIAgentOperation` | `agentop` | cluster | One step of work that the controller asks the agent of a node to do. Most often it is a copy. The agent reports the result in `status`. |
| `LocalVolumeMigration` | `lvmig` | namespaced | The resource for users. It moves volumes and their pods to another node. See [Migration](migration.md). |

To see them:

```sh
kubectl get localpathvolumes,localpathnodes,localcsiagentoperations
kubectl get localvolumemigrations -A
```

A `LocalPathVolume` looks like this:

```yaml
apiVersion: local-path-csi.domik.fi/v1alpha1
kind: LocalPathVolume
metadata:
  name: pvc-0a1b...                # the name of the PersistentVolume
spec:
  pool: default
  sizeBytes: 10737418240
  node: node-a                     # the node where the volume must be
  mobility: Pinned
  dirMode: "0770"
status:
  node: node-a                     # the node that has the data
  phase: Ready
```

A `LocalPathNode` looks like this:

```yaml
apiVersion: local-path-csi.domik.fi/v1alpha1
kind: LocalPathNode
metadata:
  name: node-a                     # the name of the Node
status:
  reportedAt: "2026-01-15T10:00:30Z"
  pools:
    - name: default
      path: /mnt/local-path-csi
      state: Ready
      quota: true
      capacityBytes: 107374182400
      allocatableBytes: 107374182400
      availableBytes: 64424509440
```

### Volume status

The agent reports the state of a volume in two places of the `LocalPathVolume`:

- `status.phase`: `Pending`, `Ready`, `Lost` or `Orphaned`.
- The `Ready` condition in `status.conditions`. It has the standard form of a Kubernetes
  condition, so Kubernetes tools understand it.

To wait until a volume is ready:

```sh
kubectl wait --for=condition=Ready localpathvolume/<pv>
```

The `reason` of the condition is a one-word summary. `status.message` explains it in a sentence.
Example of a volume whose directory was deleted from the node:

```yaml
kind: LocalPathVolume
metadata:
  generation: 1
status:
  phase: Lost
  message: the directory of the volume is gone from node node-a
  conditions:
    - type: Ready
      status: "False"
      reason: DirectoryLost
      message: the directory of the volume is gone from node node-a
      observedGeneration: 1
```

The reasons:

| `reason` | `status` | Meaning |
|---|---|---|
| `Provisioned` | `True` | The volume directory exists and has the limits from the spec. |
| `PoolNotReady` | `False` or `Unknown` | The pool is missing on the node or has failed its checks. The agent does not look inside it. |
| `InvalidDirMode` | `False` or `Unknown` | `dirMode` is not an octal mode. |
| `CopyIncomplete` | `False` or `Unknown` | The volume was handed over to this node, but its copy here is not complete. |
| `DirectoryLost` | `False` | The volume directory existed before, and now it does not exist. |
| `AwaitingApproval` | `False` | The agent restored the volume from its directory, and the volume waits for an administrator. See [Volumes that come back](volume-lifecycle.md#volumes-that-come-back). |

#### `False` or `Unknown`

`PoolNotReady`, `InvalidDirMode` and `CopyIncomplete` mean that the agent could not work on the
volume this time. The status of the condition then depends on the phase of the volume:

| `status.phase` | `status` of the condition | Why |
|---|---|---|
| `Pending` | `False` | The volume is not created yet. |
| `Ready`, `Orphaned` or `Lost` | `Unknown` | The agent cannot check whether this phase is still true. |

#### `observedGeneration`

`observedGeneration` of the condition is the `metadata.generation` that the agent saw when it
wrote the condition.

The volume is ready for its current spec when both are true:

- the status of the condition is `True`;
- `observedGeneration` equals `metadata.generation`.

The generation changes every time the spec changes. For example, it changes after a resize, or
when the controller starts to move the volume to another node.

#### A volume without a condition

A new volume has no condition until the agent of its node writes one. The same is true for a
volume that was just handed over to another node.

### Agent heartbeat

A `LocalPathNode` also shows that its agent is alive. The agent rewrites
`status.reportedAt` every 30 seconds.

If the report is older than `controller.agentTimeoutSeconds` (default: `120`), the controller
treats the node as a node without an agent:

| Request | What the controller does |
|---|---|
| A new volume on this node | Refuses it. The scheduler picks another node. |
| A resize of a volume on this node | Refuses it. The error names the reason. |
| A deletion of a volume on this node | Waits for the agent, because only the agent can remove data. |

Pods that already run keep their volumes.

How the controller measures the age of a report:

- The controller uses its own clock. It counts from the moment when it saw the report change.
  So the clocks of the nodes do not have to agree.
- There is one exception. When the controller sees a node for the first time after the
  controller starts, it uses the time that the agent wrote into the report. See
  [Known issues](known-issues.md).

The Node object is the owner of its `LocalPathNode`. When the Node is deleted, Kubernetes
deletes the `LocalPathNode` too.

## Node labels of volumes

Every volume has its own node label: `volume.local-path-csi.domik.fi/<pv>=true`. The
PersistentVolume of the volume requires a node that has this label:

```yaml
kind: PersistentVolume
metadata:
  name: pvc-0a1b...
spec:
  nodeAffinity:
    required:
      nodeSelectorTerms:
        - matchExpressions:
            - {key: volume.local-path-csi.domik.fi/pvc-0a1b..., operator: In, values: ["true"]}
```

The driver sets this node affinity when it creates the volume. It never changes, because
Kubernetes does not allow changing the node affinity of a PersistentVolume.

So the labels on the nodes decide where the pods of a volume can be scheduled. The controller
puts the labels on the nodes and removes them. It calculates them from the `LocalPathVolume`
objects.

The node with the data looks like this:

```yaml
kind: Node
metadata:
  name: node-a
  labels:
    volume.local-path-csi.domik.fi/pvc-0a1b...: "true"
```

To see where the pods of a volume can be scheduled:

```sh
kubectl get nodes -l volume.local-path-csi.domik.fi/<pv>=true
```

### Which nodes have the label

| State of the volume | Nodes that have its label |
|---|---|
| Any volume | The node with its data (`status.node`). |
| The volume is being moved to another node (`spec.node` names the new node) | The new node too. |
| The volume is attached to a node (`status.attachedNode`) | That node too. The kubelet checks the label every time it mounts the volume. |
| The volume is `Floating`, and a pod that mounts it is on another node | That node too, from the moment the pod is bound to it. |
| The volume is `Floating`, and the controller released it from its node | The nodes that the controller offers to the volume too. See [Floating volumes](floating-volumes.md#where-a-pod-is-scheduled). |
| A [migration](migration.md) moves the volume to a target node | Only the target node, from the start of the cutover. |
| The volume is deleted | No node. |

### How the controller writes the labels

- **At `CreateVolume`.** The controller puts the label on the node before it answers the call.
  The reason: the scheduler checks the new PersistentVolume against the labels of the node that
  it picked.
- **Adding and removing.** Any controller replica can add a label. Only the leader removes
  labels.
- **When the leader checks the labels.** Every time one of the objects that it watches changes,
  and also every 10 seconds.
- **A label of an unknown volume.** If the leader does not know the volume of a label, it first
  asks the API server. It removes the label only after the API server has confirmed that there
  is no such `LocalPathVolume`.
- **A Node that is created again.** If a Node object is created again without its labels, the
  leader puts them on the Node again.

### What a wrong label can do

The labels contain no information of their own. Everything in them comes from the
`LocalPathVolume` objects.

If a label is missing or is on the wrong node, a pod waits. A wrong label never makes a node
mount a volume whose data is on another node. The driver refuses that when the volume is
attached and again when it is mounted. See
[How a move works](floating-volumes.md#how-a-move-works).

### Volume names

A node has one label for every volume whose pods can be scheduled to it. The name of the volume
is a part of the label key. So `CreateVolume` refuses a volume name that cannot be a part of a
label key:

- a name longer than 63 characters;
- a name with characters that a label name cannot have.

The names that csi-provisioner gives, `pvc-<uid>`, are valid.

### PersistentVolumes of old versions

An old version of the driver had a pod webhook. A PersistentVolume that such a version created
does not require the label. It requires a node by its name, or any storage node. To convert such
a PersistentVolume, see [`hack/`](../hack/README.md).

## Volumes on disk

There are two kinds of pools. A directory pool is a directory of a filesystem on the node, and
every volume is a subdirectory. A thin pool of LVM keeps every volume as a logical volume.

A directory pool has this layout on the node:

| Path | Content |
|---|---|
| `<pool>/volumes/<pv>/data` | The volume. The agent mounts this directory into the pod. It has the project ID and the limit of the quota. |
| `<pool>/volumes/<pv>/volume.json` | The passport: a description of the volume that is stored next to its data. |
| `<pool>/trash/<pv>.<expiry>/` | A deleted volume, or the old copy of a volume that moved to another node. The agent keeps it until `<expiry>`, a time in Unix seconds. |
| `<pool>/incoming/<pv>/` | The copy of a volume that is being moved to this node. |
| `<pool>/lists/<pass>/` | The file names of a volume that is being copied to another node in parts, one list per part. The agent removes the lists when the copy ends, and also when the agent starts. |

For example, with a pool at `/mnt/local-path-csi`:

```
/mnt/local-path-csi/volumes/pvc-0a1b.../data
/mnt/local-path-csi/volumes/pvc-0a1b.../volume.json
/mnt/local-path-csi/trash/pvc-7c8d....1768471200/
```

The passport holds the name of the volume, the `spec` of its `LocalPathVolume` and the number
of times the volume has changed its node:

```json
{
  "name": "pvc-0a1b...",
  "spec": {"pool": "default", "sizeBytes": 10737418240, "node": "node-a", "dirMode": "0770"},
  "moves": 0
}
```

The example shows only a part of the fields of `spec`.

A thin pool of LVM keeps each volume as a logical volume. The description of the volume is
stored in the tags of the logical volume. See
[Pools on thin LVM](thin-lvm.md#the-trash).

## Supported claims and StorageClasses

| Property | Directory pool | Thin pool of LVM |
|---|---|---|
| Access mode | Only `ReadWriteOnce` and `ReadWriteOncePod`. | The same. |
| `volumeBindingMode` of the StorageClass | Must be `WaitForFirstConsumer`. | The same. |
| `volumeMode: Block` | Refused. | The claim gets its volume as a device. See [Block volumes](thin-lvm.md#block-volumes). |
| `mountOptions` of the StorageClass | Refused. | Allowed. |

Details:

- **`WaitForFirstConsumer`.** The driver creates the volume on the node that the scheduler
  picked for the first pod of the claim.
- **`mountOptions` in a directory pool.** You mount the filesystem of the pool yourself, with
  your own options. So the driver refuses a claim whose StorageClass has `mountOptions`.
- **`mountOptions` in a thin pool of LVM.** Every volume has its own filesystem. The
  StorageClass names the type of the filesystem and its mount options. See
  [Pools on thin LVM](thin-lvm.md#what-differs-from-a-directory-pool).

A StorageClass for a directory pool:

```yaml
kind: StorageClass
metadata:
  name: local-path-pinned
provisioner: local-path.csi.domik.fi
volumeBindingMode: WaitForFirstConsumer
parameters:
  pool: default
  mobility: Pinned
```

## Limits of the quota

This section is about directory pools. In a thin pool of LVM a volume is a block device, and
nothing in the volume can write past the size of the device.

### How the limit works

- The size of a volume is the limit of a project quota.
- The data directory of each volume is a separate project. A file that is created in the
  directory joins this project.
- The kernel counts the blocks of the project. It refuses a write past the limit: XFS returns
  `ENOSPC`, ext4 returns `EDQUOT`.

### When a process can write past the limit

The limit protects against a workload that fills its volume by accident. It is not a security
boundary. A process that wants to write more can do it in these cases:

| Case | Filesystem | What the process can do |
|---|---|---|
| The process owns a file or a directory of the volume, or has `CAP_FOWNER`. It needs no other capability and no privileged container. | XFS, ext4 | It can move the file or the directory to another project. It can also remove, from a directory, the flag that makes new files join the project. `chattr -p` and `chattr -P` do this. The data that the process writes there is not counted against the volume. |
| The process has `CAP_SYS_RESOURCE`: a privileged container, or a container that adds this capability. | ext4 | It can write past the limit. On XFS the limit applies to such a process as to any other. |

A file that left the project of its volume is counted against the project that it moved to:

- **Project 0.** This project has no limit. The file can grow until the filesystem of the pool
  is full.
- **The project of another volume.** The file uses the size of that volume. The other volume
  gets `ENOSPC` before its own data reaches the limit.

In both cases the usage of the first volume, in `df` and in the metrics, does not include this
file.

### What limits the damage

The pool limits the damage. A pool is a separate filesystem, unless you turned off
`requireMountpoint` for it. So such a process cannot fill another pool or the disk of the node.

The alert `LocalPathCsiPoolLowOnSpace` fires when the filesystem of a pool has little free
space. It does not matter what fills the filesystem.

### Workloads that you do not trust

Use one of these three protections.

#### Run the pod in a user namespace

```yaml
kind: Pod
spec:
  hostUsers: false
```

The kernel does not allow a process inside a user namespace to change the project of a file or
the project flag of a directory. No capability changes that. Inside a user namespace
`CAP_SYS_RESOURCE` does not remove the limit on ext4 either.

#### Or give the pod a seccomp profile that refuses the change

`RuntimeDefault` does not refuse it: this profile allows every `ioctl`.

The profile must refuse all of these:

- The `ioctl` commands `FS_IOC_FSSETXATTR` (`0x401c5820`) and `FS_IOC_SETFLAGS` (`0x40086602`,
  and `0x40046602` from a 32-bit program). Compare only the low 32 bits of the command, because
  the kernel ignores the other bits.
- The `file_setattr` system call, on kernels that have it.

How to write the profile:

1. Start from a profile that refuses everything that it does not list, as `RuntimeDefault`
   does. Do not rely on a profile that allows by default to refuse `file_setattr`: a container
   runtime that does not know this name drops the rule without an error.
2. If the profile lists `ioctl` without conditions, a rule that refuses one command has no
   effect. Replace that `ioctl` entry with rules that allow every command except the commands
   above.

Note that a profile that refuses `FS_IOC_SETFLAGS` also stops `chattr` from setting any other
flag.

#### Or give the workload a pool that it shares with nobody

The workload can then fill only its own pool.
