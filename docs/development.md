# Development

## Tests

| Command | What it checks |
|---|---|
| `cargo test` | The unit tests and the integration tests in `tests/`. See [What `cargo test` runs](#what-cargo-test-runs). |
| `e2e/xfs-quota.sh` | Quota and volume directories on a real XFS filesystem. The filesystem is on a loop device in a privileged container. |
| `e2e/thin-lvm.sh` | Volumes of a thin pool of LVM (`tests/thin_lvm.rs`) on a real volume group. The volume group is on a loop device in a privileged container. If the kernel modules `dm_thin_pool` and `dm_snapshot` are not loaded, the script loads them with `sudo`. |
| `e2e/kind.sh` | The chart on a kind cluster with two storage nodes. See [End-to-end tests](#end-to-end-tests). |
| `API_GROUP=example.com DRIVER_NAME=path.csi.example.com e2e/kind.sh` | The same test, but the chart is installed with an API group and a driver name that differ from the defaults. |
| `e2e/kind-thin-lvm.sh` | The chart on a kind cluster with two storage nodes whose pools are thin pools of LVM. See [End-to-end tests](#end-to-end-tests). |
| `e2e/alerts.sh` | The alerts, with promtool: the rule file is valid, and the alerts fire when they should. |

### What `cargo test` runs

Unit tests:

- the controller, with an in-memory store instead of the API server;
- the labels that the controller puts on the nodes;
- the decisions of the agent;
- parsing.

Integration tests in `tests/`:

- Leader election and the store of the controller, with a mock API server.
- A custom API group and driver name: every name that is built from them uses the custom
  values.
- A volume is copied between two agents with a real rsync. This test needs `rsync` in `PATH`,
  or the path of the binary in the variable `LOCAL_PATH_CSI_RSYNC`:

  ```sh
  LOCAL_PATH_CSI_RSYNC=/usr/local/bin/rsync cargo test
  ```

- A directory volume is copied between two agents in parts: several runs of a real rsync work
  at the same time (`tests/tree_parts.rs`). This test needs `rsync` too.
- The blocks of a volume are sent between two agents. Plain files are used instead of block
  devices.
- The init process that the agent runs under. It cleans up after a copy that was abandoned.

Two files in `tests/` need root and real storage, so `cargo test` skips their tests (they are
marked `#[ignore]`). Scripts prepare the storage and run them:

| File | What it tests | Run by |
|---|---|---|
| `tests/xfs_quota.rs` | The quota functions on a real XFS filesystem with project quota. | `e2e/xfs-quota.sh` |
| `tests/thin_lvm.rs` | The thin LVM backend on a real volume group with a thin pool. | `e2e/thin-lvm.sh` |

### End-to-end tests

Both scripts build the image, create the cluster, run the tests and delete the cluster:

```sh
e2e/kind.sh             # the whole test
KEEP=1 e2e/kind.sh      # keep the cluster after the test; the script prints the kubeconfig path
DEBUG=1 e2e/kind.sh     # print objects, logs and events when a check fails
```

#### `e2e/kind.sh`

Basic operations:

- provisioning, quota, fsGroup, kubelet volume stats, expansion and capacity;
- deletion, the trash, and a volume that is recovered from the trash;
- metrics and events, checked at every step of the test.

Failures and recovery:

- a node whose agent is not running;
- a `LocalPathVolume` object that is deleted while its PersistentVolume still exists;
- a restored `Floating` volume that follows its pod to another node;
- a node that leaves the cluster and returns.

`Floating` volumes:

- a volume moves to another node after `kubectl cordon`;
- the volume moves back;
- a pod cannot be scheduled;
- the target node does not have enough space;
- a move is cancelled;
- the agent is restarted in the middle of a copy;
- the node with the data becomes unreachable in the middle of a copy;
- several volumes wait in the queue of one node;
- a controller replica is replaced.

Node labels and admission policies:

- the labels of the volumes on the nodes;
- the requests of an agent and of the controller that the admission policies refuse.

Migrations to another node:

- a migration of a `Pinned` volume;
- a migration of a `Floating` volume;
- a migration that is cancelled.

Migrations to another StorageClass:

- a volume gets another StorageClass, and its data is not copied;
- the requests that such a migration refuses;
- the labels on the claim and on the PersistentVolume of such a volume;
- the claim and the PersistentVolume are deleted and created again around the same data;
- a volume gets a StorageClass of another pool of its node while a pod writes to it;
- the same volume is changed back to the old StorageClass;
- such a change is cancelled.

#### `e2e/kind-thin-lvm.sh`

This script tests a pool that is a thin pool of LVM.

Basic operations:

- the state of the pool, and the state of a pool whose thin pool does not exist;
- volumes on ext4 and on XFS, with mount options, fsGroup and kubelet volume stats;
- a second pod that gets a volume read-only;
- expansion while pods use the volume, and expansion without a pod;
- a restart of the agent while a pod uses a volume;
- the requests that such a pool refuses: the mount option `nodiscard`, and a volume that is too
  small for XFS;
- deletion, the trash, and a volume that is recovered from the trash.

Moves and migrations to another node:

- a `Floating` volume follows its pod to the thin pool of a second node, and back;
- a migration while a pod writes to the volume;
- a migration that is cancelled.

A small thin pool that becomes full:

- a migration whose snapshot the agent removes to free space;
- a pool that accepts no more volumes until it has space again.

Block volumes:

- one device is given to two pods, one of them read-only;
- the volume is expanded while both pods use it;
- a `Floating` block volume follows its pod;
- a migration while a pod writes to the volume.

Migrations to another StorageClass:

- A volume gets a StorageClass of another thin pool of its node while a pod writes to it. The
  data is copied as blocks. Then the volume is changed back. Then such a change is cancelled.
  Then the volume gets a StorageClass of that thin pool with another `dirMode`, and its root
  directory gets the new mode.
- A volume of a directory pool gets a StorageClass of a thin pool while a pod writes to it.
  Then it gets another filesystem inside that thin pool. Then a change of the filesystem is
  cancelled. Then the volume is changed back to the directory pool.
- A volume does not fit into the filesystem of its new StorageClass: once because of its bytes,
  and once because of the number of its files. The migration fails, and the pod keeps running.
- A volume of a StatefulSet has changed its pool. Its claim and its PersistentVolume are
  deleted and created again around the same data. After that the claim names the new
  StorageClass and has no labels.
- The `LocalPathVolume` object of a volume is deleted after such a change. The driver restores
  the volume from its data, and the volume has the new StorageClass.

The nodes of kind share the kernel of the host. So the volume groups and their loop devices
are created on the host. The script removes them at the end. With `KEEP=1` it keeps them and
prints what to remove by hand.

## Design

The designs of larger changes are in [`docs/design`](design/). A design says what is decided,
which component writes what, and what was tried on a cluster before the code that
relies on it was written.

- [Volume migration and agent operations](design/migration.md)
- [The thin-LVM backend](design/thin-lvm.md)
- [Copying a volume in parts](design/parallel-copy.md)
- [A volume changes its StorageClass](design/storage-class-change.md)

## Generated code

- The CRDs in `chart/files/crds` are generated from `src/api.rs`:

  ```sh
  cargo run -- crds --out chart/files/crds
  ```

  `cargo test` fails while the CRDs in the chart are out of date.

- The CSI bindings are generated at build time from `proto/csi.proto` (CSI spec v1.12.0).

## Heap profile

The binary uses jemalloc as its allocator. The default allocator of musl, mallocng, did not
return the memory that it had taken: an idle agent grew from 4 MiB to 19 MiB overnight, while
the program itself held 0.5 MiB.

A build with the feature `heap-profiling` adds two things:

- The jemalloc statistics on `/metrics`. `jemalloc_allocated_bytes` is the memory that the
  program holds. `jemalloc_resident_bytes` is the memory that the allocator keeps.
- The heap profile at `/debug/pprof/heap`, in the pprof format, with function names.

Releases are built without this feature.

### 1. Build an image with the feature

```sh
docker buildx build --platform linux/amd64,linux/arm64 \
  --build-arg CARGO_FEATURES=heap-profiling --build-arg DEBUG_SYMBOLS=1 \
  -t <registry>/local-path-csi:heap --push .
```

`DEBUG_SYMBOLS=1` keeps the symbols and the frame pointers. Without them the profile does not
name functions.

### 2. Run the image

Two conditions:

- The process collects the profile only when it starts with the variable `MALLOC_CONF`.
- The process writes the profile to a file before it sends it. The root filesystem of the
  containers is read-only, so the container needs a writable `/tmp`.

Patch the agents like this. Patch the controller in the same way.

```sh
kubectl -n local-path-csi patch ds local-path-csi-agent --type strategic -p '{"spec":{"template":{"spec":{
  "volumes":[{"name":"heap-tmp","emptyDir":{"sizeLimit":"64Mi"}}],
  "containers":[{"name":"local-path-csi","image":"<registry>/local-path-csi:heap",
    "env":[{"name":"MALLOC_CONF","value":"prof:true,prof_active:true,lg_prof_sample:16"},
           {"name":"TMPDIR","value":"/tmp"}],
    "volumeMounts":[{"name":"heap-tmp","mountPath":"/tmp"}]}]}}}}'
```

`lg_prof_sample:16` means: on average, jemalloc samples one allocation per 64 KiB of allocated
memory. The next upgrade of the Helm release restores the image of the release.

### 3. Take two profiles and compare them

Take the two profiles some hours apart:

```sh
kubectl -n local-path-csi port-forward pod/<agent> 9753 &
curl -so before.pb.gz localhost:9753/debug/pprof/heap
# ...some hours later
curl -so after.pb.gz localhost:9753/debug/pprof/heap
go tool pprof -top -inuse_space -diff_base before.pb.gz after.pb.gz
```

The first profile costs the process about 20 MiB, once. To name the functions, the process
loads the symbol tables of the binary into memory, and they stay there.

## CI

CI runs on GitHub Actions. The workflows are in `.github/workflows/`.

### Every push to `main` and every pull request

These checks run:

- `cargo fmt`;
- `clippy -D warnings`, with the feature `heap-profiling` and without it;
- `cargo test`;
- `e2e/xfs-quota.sh`, `e2e/thin-lvm.sh` and `e2e/alerts.sh`;
- `helm lint`;
- `shellcheck`.

A pull request can be merged only when `checks / lint` and `checks / unit` pass.

### A pull request from this repository

CI also publishes:

- the image `ghcr.io/lazovskiy/local-path-csi:prN`;
- the chart `oci://ghcr.io/lazovskiy/charts/local-path-csi` of version `X.Y.Z-prN`, which uses
  that image.

A comment in the pull request shows the install command. Every push moves the tag `prN` to the
new image, so install with `image.pullPolicy: Always`. When the pull request is closed, CI
deletes the image and the chart.

### The label `run-e2e`

When a pull request has the label `run-e2e`, CI runs these tests on the image of the pull
request:

- `e2e/kind.sh` with the default names;
- `e2e/kind.sh` with other names;
- `e2e/kind-thin-lvm.sh`.

They run on every push while the pull request has the label.

### The layer cache

The layer cache of image builds is `ghcr.io/lazovskiy/local-path-csi:buildcache`. Pull
requests and releases share it.

Only the files that `.dockerignore` lets through reach the build. So:

- a change in any other file reuses the image as it is;
- a change in the code rebuilds the crate, but not its dependencies.

## Release

1. Set the version in:
   - `Cargo.toml`, and in `Cargo.lock` by running `cargo check`;
   - `version` and `appVersion` of `chart/Chart.yaml`.
2. Merge the change.
3. Push a tag `vX.Y.Z` on a commit of `main` or of a `release-*` branch.

The release workflow then does this:

1. It refuses a tag that does not match the versions in those files.
2. It runs the checks.
3. It pushes the image by its digest and runs the e2e tests on that image.
4. It tags the image `X.Y.Z`. It also tags it `latest`, unless a higher version is already
   released.
5. It publishes the chart and the GitHub release.
