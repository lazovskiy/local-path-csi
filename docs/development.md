# Development

## Tests

| Command | What it checks |
|---|---|
| `cargo test` | Unit tests: the controller against an in-memory store, the labels of the nodes, the decisions of the agent, parsing. Integration tests in `tests/`: leader election and the store of the controller against a mock API server; custom names reaching everything built from them; a volume copied between two agents with a real rsync (needs `rsync` in `PATH`, or its path in `LOCAL_PATH_CSI_RSYNC`); the blocks of a volume sent between two agents, with files for devices; the process the agent runs under, which cleans up after an abandoned copy. |
| `e2e/xfs-quota.sh` | Quota and volume directories on a real XFS filesystem, on a loop device in a privileged container. |
| `e2e/thin-lvm.sh` | Volumes of a thin pool of LVM (`tests/thin_lvm.rs`) on a real volume group, on a loop device in a privileged container. It loads the kernel modules `dm_thin_pool` and `dm_snapshot` with `sudo` when they are missing. |
| `e2e/kind.sh` | The chart on a kind cluster with two storage nodes. See [End-to-end tests](#end-to-end-tests). |
| `API_GROUP=example.com DRIVER_NAME=path.csi.example.com e2e/kind.sh` | The same, with the chart installed under names other than the defaults. |
| `e2e/kind-thin-lvm.sh` | The chart on a kind cluster with two storage nodes whose pools are thin pools of LVM. See [End-to-end tests](#end-to-end-tests). |
| `e2e/alerts.sh` | The alerts, with promtool: the rule file is valid, and the alerts fire when they should. |

### End-to-end tests

`e2e/kind.sh` covers:

- provisioning, quota, fsGroup, kubelet volume stats, expansion and capacity;
- deletion, the trash, and a volume put back from the trash;
- a node that lost its agent;
- a `LocalPathVolume` lost while its PersistentVolume stays;
- a restored `Floating` volume that follows its pod to another node;
- a node that leaves the cluster and returns;
- metrics and events along the way;
- `Floating` volumes: a move after `cordon`, the way back, a pod that cannot be scheduled, a node
  without room, a cancelled move, an agent restarted and a node gone dark in the middle of a
  copy, the queue, and a controller replica replaced;
- the labels of the volumes on the nodes, and what the admission policies refuse to an agent and
  to the controller;
- migrations of `Pinned` and `Floating` volumes, and one that is called back;
- a volume that becomes a volume of another StorageClass with its data where it is, and what
  such a migration refuses;
- the labels of the claim and the PersistentVolume of such a volume, and the two made again
  around its data;
- a volume that becomes a volume of a StorageClass of another pool of its node under a writing
  pod, the way back, and a change that is called back.

`e2e/kind-thin-lvm.sh` covers a pool that is a thin pool of LVM:

- the state of the pool, and of one whose thin pool is not there;
- volumes on ext4 and on XFS with mount options, fsGroup and kubelet volume stats;
- a second pod that gets a volume read-only;
- expansion under pods and without a pod;
- a restart of the agent under a pod;
- what such a pool refuses: the mount option `nodiscard` and a volume too small for XFS;
- deletion, the trash, and a volume put back from the trash;
- a `Floating` volume that follows its pod to the thin pool of a second node, and back;
- a migration under a pod that writes, and one that is called back;
- a small thin pool that fills: a migration whose snapshot is removed for room, and a pool that
  takes no more volumes until it has room again;
- block volumes: a device given to two pods, one of them read-only, expansion under them, a
  `Floating` one that follows its pod, and a migration under a pod that writes;
- a volume that becomes a volume of a StorageClass of another thin pool of its node as blocks,
  under a writing pod, the way back, a change that is called back, and the root directory
  that gets the `dirMode` of the new StorageClass;
- a volume of a pool of directories that becomes a volume of a thin pool under a writing pod,
  gets another filesystem inside that thin pool, a change of filesystem that is called back,
  and the volume becoming a directory again;
- a volume that does not fit into the filesystem of its new StorageClass, by its bytes and by
  the number of its files: the migration fails while its pod runs on;
- the claim and the PersistentVolume of a StatefulSet made again around a volume that has
  changed its pool, after which the claim names the new StorageClass and has no labels;
- a volume whose `LocalPathVolume` is lost after such a change: it is brought back from its
  data as a volume of the new StorageClass.

The nodes of kind share the kernel of the host, so the volume groups and their loop devices are
those of the host. The script removes them at the end; with `KEEP=1` it prints what to remove.

## Design

Designs of larger changes are in [`docs/design`](design/): what is decided, who writes what, and
what was tried on a cluster before the code that relies on it.

- [Volume migration and agent operations](design/migration.md)
- [The thin-LVM backend](design/thin-lvm.md)
- [Copying a volume in parts](design/parallel-copy.md)
- [A volume changes its StorageClass](design/storage-class-change.md)

## Generated code

- The CRDs in `chart/files/crds` are generated from `src/api.rs`:

  ```sh
  cargo run -- crds --out chart/files/crds
  ```

  `cargo test` fails while the chart has stale CRDs.

- The CSI bindings are generated at build time from `proto/csi.proto` (CSI spec v1.12.0).

## Heap profile

The binary allocates with jemalloc. The default allocator of musl, mallocng, kept the memory it
had taken: an idle agent grew from 4 MiB to 19 MiB overnight while the program held 0.5 MiB.

A build with the feature `heap-profiling` adds:

- the figures of jemalloc on `/metrics`: `jemalloc_allocated_bytes` is what the program holds,
  `jemalloc_resident_bytes` what the allocator keeps in memory;
- the heap profile at `/debug/pprof/heap`, in the pprof format and symbolized.

Releases are built without the feature. To build an image with it:

```sh
docker buildx build --platform linux/amd64,linux/arm64 \
  --build-arg CARGO_FEATURES=heap-profiling --build-arg DEBUG_SYMBOLS=1 \
  -t <registry>/local-path-csi:heap --push .
```

`DEBUG_SYMBOLS=1` keeps the symbols and the frame pointers: without them the profile names no
functions.

The profile is collected only when the process starts with `MALLOC_CONF`, and it is written to a
file before it is sent. The root filesystem of the containers is read-only, so the file needs a
writable `/tmp`. Put the image into the agents, and the same way into the controller:

```sh
kubectl -n local-path-csi patch ds local-path-csi-agent --type strategic -p '{"spec":{"template":{"spec":{
  "volumes":[{"name":"heap-tmp","emptyDir":{"sizeLimit":"64Mi"}}],
  "containers":[{"name":"local-path-csi","image":"<registry>/local-path-csi:heap",
    "env":[{"name":"MALLOC_CONF","value":"prof:true,prof_active:true,lg_prof_sample:16"},
           {"name":"TMPDIR","value":"/tmp"}],
    "volumeMounts":[{"name":"heap-tmp","mountPath":"/tmp"}]}]}}}}'
```

`lg_prof_sample:16` samples one allocation per 64 KiB allocated on average. The next upgrade of
the release puts its own image back.

Take two profiles some hours apart and compare them:

```sh
kubectl -n local-path-csi port-forward pod/<agent> 9753 &
curl -so before.pb.gz localhost:9753/debug/pprof/heap
# ...some hours later
curl -so after.pb.gz localhost:9753/debug/pprof/heap
go tool pprof -top -inuse_space -diff_base before.pb.gz after.pb.gz
```

The first profile costs the process about 20 MiB once: the symbol tables of the binary are loaded
into memory to name the functions, and they stay there.

## CI

CI runs on GitHub Actions; the workflows are in `.github/workflows/`.

- **Every push to `main` and every pull request** runs `cargo fmt`, `clippy -D warnings` (with the
  feature `heap-profiling` and without it), `cargo test`, `e2e/xfs-quota.sh`, `e2e/thin-lvm.sh`, `e2e/alerts.sh`, `helm lint` and `shellcheck`. A pull request
  can be merged only when `checks / lint` and `checks / unit` pass.
- **A pull request from this repository** also publishes:
  - the image `ghcr.io/lazovskiy/local-path-csi:prN`;
  - the chart `oci://ghcr.io/lazovskiy/charts/local-path-csi` of version `X.Y.Z-prN`, which uses
    that image.

  A comment in the pull request shows the install command. Every push moves the tag `prN`, so
  install with `image.pullPolicy: Always`. Closing the pull request deletes the image and the
  chart.
- **The label `run-e2e`** on a pull request runs `e2e/kind.sh` on its image, with the default
  names and with other ones, and `e2e/kind-thin-lvm.sh`. They run on every push while the label
  is on.
- **The layer cache** of image builds is `ghcr.io/lazovskiy/local-path-csi:buildcache`. Pull
  requests and releases share it. Only the files that `.dockerignore` lets in reach the build. A
  change anywhere else reuses the image as it is, and a change of the code rebuilds the crate but
  not its dependencies.

## Release

1. Set the version in:
   - `Cargo.toml`, and in `Cargo.lock` by running `cargo check`;
   - `version` and `appVersion` of `chart/Chart.yaml`.
2. Merge the change.
3. Push a tag `vX.Y.Z` on a commit of `main` or of a `release-*` branch.

The release workflow then:

1. refuses a tag that does not match the versions in those files;
2. runs the checks;
3. pushes the image by its digest and runs the e2e tests on it;
4. tags the image `X.Y.Z`, and `latest` unless a higher version is already out;
5. publishes the chart and the GitHub release.
