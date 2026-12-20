# Architecture

This page describes the components of local-path-csi, its custom resources and how a volume is
stored on a node. For the values mentioned here, see the [chart README](../chart/README.md#values).

## Components

| Workload | Containers | Runs on |
|---|---|---|
| Deployment `local-path-csi-controller` | `local-path-csi` (the driver, started as `controller`), `csi-provisioner`, `csi-attacher`, `csi-resizer` | any node |
| DaemonSet `local-path-csi-agent` | `local-path-csi` (the driver, started as `agent`), `registrar` (csi-node-driver-registrar) | storage nodes |

The controller never touches a disk. It records what each volume should be, and the agent on the
node does the work.

## Custom resources

The driver uses three cluster-scoped custom resources:

- **`LocalPathVolume`**: one per volume, named after its PersistentVolume. The spec holds the
  pool, the size and the node. The agent of that node creates the volume and reports the result
  in the status.
- **`LocalPathNode`**: one per storage node. It holds the state and the size of each pool on the
  node.
- **`LocalCSIAgentOperation`**: one step of work, a copy most of all, that the controller asks of
  the agent of a node. The agent reports in its status.

A namespaced resource is for users: **`LocalVolumeMigration`** moves volumes and their pods to
another node. See [Migration](migration.md).

To see them:

```sh
kubectl get localpathvolumes,localpathnodes,localcsiagentoperations
kubectl get localvolumemigrations -A
```

### Volume status

The agent reports the state of a volume in two places:

- `status.phase`: `Pending`, `Ready`, `Lost` or `Orphaned`.
- The `Ready` condition in `status.conditions`, in the form that Kubernetes tools understand.

To wait until a volume is ready:

```sh
kubectl wait --for=condition=Ready localpathvolume/<pv>
```

The `reason` of the condition is a one-word summary. `status.message` explains it in a sentence.

| `reason` | `status` | Meaning |
|---|---|---|
| `Provisioned` | `True` | The volume directory exists and has the limits from the spec. |
| `PoolNotReady` | `False` or `Unknown` | The pool is missing on the node or has failed its checks. The agent does not look inside it. |
| `InvalidDirMode` | `False` or `Unknown` | `dirMode` is not an octal mode. |
| `CopyIncomplete` | `False` or `Unknown` | The volume was handed over to this node, but its copy here is not complete. |
| `DirectoryLost` | `False` | The volume directory existed and is now gone. |
| `AwaitingApproval` | `False` | The volume was restored from its directory and waits for an administrator. See [Volumes that come back](volume-lifecycle.md#volumes-that-come-back). |

`PoolNotReady`, `InvalidDirMode` and `CopyIncomplete` mean that the agent could not act on the
volume this time. For a `Pending` volume the status is then `False`. For a volume in phase `Ready`,
`Orphaned` or `Lost`, the agent cannot tell whether that phase still holds, so the status is
`Unknown`.

`observedGeneration` of the condition is the `metadata.generation` that the agent saw when it
wrote the condition. The volume is ready for its current spec when the status is `True` and
`observedGeneration` equals `metadata.generation`. The generation changes, for example, after a
resize or when the volume is sent to another node.

A new volume, or a volume that was just handed over to another node, has no condition until the
agent of its node writes one.

### Agent heartbeat

A `LocalPathNode` also shows that its agent is alive. The agent rewrites it every 30 seconds. If
the report is older than `controller.agentTimeoutSeconds`, the controller treats the node as
having no agent:

- A new volume is refused, and the scheduler picks another node.
- A resize is refused with the reason.
- A deletion waits for the agent, because only the agent can remove data.
- Pods that already run keep their volumes.

The controller measures the age of a report with its own clock, from the moment it saw the report
change. The clocks of the nodes do not have to agree. There is one exception: when the controller
sees a node for the first time after it starts, it uses the time that the agent wrote into the
report. See [Known issues](known-issues.md).

A `LocalPathNode` is owned by its Node and is deleted together with it.

## Node labels of volumes

The PersistentVolume of a volume asks for a node that carries the label of the volume:

```yaml
nodeAffinity:
  required:
    nodeSelectorTerms:
      - matchExpressions:
          - {key: volume.local-path-csi.domik.fi/<pv>, operator: In, values: ["true"]}
```

This is set when the volume is created and never changes: Kubernetes does not let the node
affinity of a PersistentVolume be changed. Where the pods of the volume may be scheduled is
decided by which nodes carry the label, and the controller keeps the labels in line with the
`LocalPathVolume` objects:

| The volume | Nodes that carry its label |
|---|---|
| Any volume | The node with its data (`status.node`). |
| Is sent to another node (`spec.node`) | That node as well. |
| Is attached to a node (`status.attachedNode`) | That node as well: the kubelet checks the label whenever it mounts the volume. |
| Is `Floating`, and a pod that mounts it is on another node | That node as well, from the moment the pod is bound there. |
| Is `Floating` and let go of its node | The nodes offered to it as well. See [Floating volumes](floating-volumes.md#where-a-pod-is-scheduled). |
| Is taken to a target by a [migration](migration.md) | The target alone, from the cutover on. |
| Is deleted | None. |

To see where the pods of a volume may go:

```sh
kubectl get nodes -l volume.local-path-csi.domik.fi/<pv>=true
```

How the labels are written:

- `CreateVolume` gives the node its label before it answers: the scheduler checks the new
  PersistentVolume against the labels of the node it picked.
- Any controller replica adds a label. Only the leader takes labels off. It looks at the labels
  whenever something it watches changes, and every 10 seconds.
- A label of a volume that the leader does not know is taken off only after the API server has
  confirmed that there is no such `LocalPathVolume`.
- If a Node object is created again without its labels, the leader gives them back.

The labels say nothing that the `LocalPathVolume` objects do not. A label that is missing or out
of place makes a pod wait. It never makes a node mount a volume whose data is elsewhere: that
is refused when the volume is attached and when it is mounted. See
[How a move works](floating-volumes.md#how-a-move-works).

A node carries one label for every volume whose pods may be scheduled to it. The name of a volume
is a part of the label key, so `CreateVolume` refuses a name that cannot be one: longer than 63
characters, or with characters a label name cannot have. The names csi-provisioner gives,
`pvc-<uid>`, are fine.

A PersistentVolume created by a version of the driver that had the pod webhook asks for the node
by its name, or for any storage node. To convert it, see [`hack/`](../hack/README.md).

## Volumes on disk

Each pool that is a directory has this layout on the node:

| Path | Content |
|---|---|
| `<pool>/volumes/<pv>/data` | The volume. It is mounted into the pod and carries the project ID and the limit. |
| `<pool>/volumes/<pv>/volume.json` | The passport: a description of the volume, kept next to the data. |
| `<pool>/trash/<pv>.<expiry>/` | A deleted volume, or the copy of a volume that moved to another node. It is kept until `<expiry>`, in Unix seconds. |
| `<pool>/incoming/<pv>/` | The copy of a volume that is moving to this node. |
| `<pool>/lists/<pass>/` | The names of the files of a volume that is being copied to another node in parts, one list per part. Removed when the copy ends, and at the start of the agent. |

A pool that is a thin pool of LVM keeps each volume as a logical volume, and the description of
the volume in its tags. See [Pools on thin LVM](thin-lvm.md#the-trash).

## Supported claims and StorageClasses

- Only `ReadWriteOnce` and `ReadWriteOncePod` access modes are accepted.
- The StorageClass must use `volumeBindingMode: WaitForFirstConsumer`. The volume is created on
  the node that the scheduler picked for its first pod.
- In a directory pool, `volumeMode: Block` is refused. In a thin pool of LVM such a claim gets
  its volume as a device: see [Block volumes](thin-lvm.md#block-volumes).
- In a directory pool, a claim of a StorageClass with `mountOptions` is refused. You mount the
  filesystem of the pool yourself, with your own options. In a thin pool of LVM every volume has
  a filesystem of its own, and the StorageClass names its type and its mount options. See
  [Pools on thin LVM](thin-lvm.md#what-differs-from-a-directory-pool).

## Limits of the quota

This section is about directory pools. In a thin pool of LVM a volume is a block device, and
nothing in the volume can write past its size.

The size of a volume is the limit of a project quota. The data directory of a volume is a project
of its own, and a file created in it joins the project. The kernel counts the blocks of the
project and refuses a write past the limit: XFS with `ENOSPC`, ext4 with `EDQUOT`.

The limit holds for a workload that fills its volume by accident. It is not a security boundary:
a process that wants to write more can do so in these cases.

| Case | Filesystem | What the process can do |
|---|---|---|
| The process owns a file or a directory of the volume, or has `CAP_FOWNER`. It needs no other capability and no privileged container. | XFS, ext4 | Move the file or the directory to another project, or take the flag that makes new files join the project off a directory. `chattr -p` and `chattr -P` do this. What it writes there is not charged to the volume. |
| The process has `CAP_SYS_RESOURCE`: a privileged container, or a container that adds this capability. | ext4 | Write past the limit. On XFS the limit holds for such a process as for any other. |

A file that left the project of its volume is charged to the project it went to:

- In project 0, which has no limit, it grows until the filesystem of the pool is full.
- In the project of another volume, it uses up the size of that volume. The other volume gets
  `ENOSPC` before its own data reaches the limit.
- The usage of the volume, in `df` and in the metrics, does not include it.

The pool bounds the damage. A pool is a filesystem of its own, unless you turned off
`requireMountpoint`, so such a process cannot fill another pool or the disk of the node.
`LocalPathCsiPoolLowOnSpace` fires when the filesystem of a pool runs low, whatever fills it.

### Workloads that you do not trust

- **Run the pod in a user namespace: `hostUsers: false`.** The kernel does not let a process
  inside a user namespace change the project of a file or that flag of a directory, with any
  capability. There `CAP_SYS_RESOURCE` does not lift the limit on ext4 either.
- **Or give the pod a seccomp profile that refuses the change.** `RuntimeDefault` does not: it
  allows every `ioctl`. The profile must refuse all of these:
  - the `ioctl` commands `FS_IOC_FSSETXATTR` (`0x401c5820`) and `FS_IOC_SETFLAGS` (`0x40086602`,
    and `0x40046602` from a 32-bit program). Compare only the low 32 bits of the command: the
    kernel ignores the rest.
  - the `file_setattr` system call, where the kernel has it.

  Start from a profile that refuses what it does not list, as `RuntimeDefault` does. A profile
  that allows by default cannot be relied on for `file_setattr`: a runtime that does not know the
  name drops the rule without an error. In a profile that lists `ioctl` without conditions, a
  rule that refuses one command has no effect, so replace that entry with rules that allow every
  command but these. Refusing `FS_IOC_SETFLAGS` also stops `chattr` from setting any other flag.
- **Or give the workload a pool that it shares with nobody.** It can then fill only its own pool.
