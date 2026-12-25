# Design: copying a volume in parts

This document is the contract for two things:

- copying one volume between two nodes over several connections at the same time;
- checking the written data while the next data is being written.

It describes what a backend must do for this, what the agents send to each other, what the
user can set, and what was tested before the code was written.

The copies themselves (operations, passes, the proof of a copy) are described in
[Volume migration and agent operations](migration.md) and in
[The thin-LVM backend](thin-lvm.md#copies-between-two-thin-pools).

## Terms

| Term | Meaning |
|---|---|
| Source node | The node that has the data of the volume. |
| Receiving node | The node that makes the copy. Its agent opens every connection. |
| Thin volume | A volume of a thin pool of LVM. It is a block device and is copied as blocks. |
| Directory volume | A volume of a directory pool. It is a tree of files and is copied with rsync. |
| Pass | One run of the copy over the whole volume. A copy needs several passes. |
| Part | A share of one pass. Every part has its own connection. |
| Single-stream copy | A copy without parts: one connection per pass, with one stream of blocks or one rsync. This is how the driver copied before parts existed. The code still has it. |
| Warm copy | The copy that is made while pods use the volume (the operation type `Copy`). |
| At rest | No pod uses the volume. The last passes (the operation type `Sync`) run at rest. |

## Goals

- A copy of a thin volume uses the full speed of the link. The receiving node does not stop
  reading the stream while it checks what it wrote.
- A copy uses several cores, a wide link and fast disks. Every backend splits a volume into
  parts, and the agents copy the parts at the same time.
- The user sets the number of parts: per migration, and in the configuration of the driver for
  the volumes that follow their pods.
- The proof of a copy does not change: a thin volume proves every pass, and a directory volume
  proves the last pass.

Out of scope:

- continuing a pass from the place where it broke;
- a limit on the total number of parts that one node serves to all its receiving nodes;
- choosing the number of parts automatically.

## What was measured

The test setup:

- a cluster of Raspberry Pi 5 nodes and one x86 node, with NVMe disks;
- 1 Gbit/s between the nodes;
- a thin volume with 44 GB of data.

A warm pass runs at 83-91% of the link. Disk and network counters, taken every 50 ms on both
nodes, show why:

1. The receiving node reads a segment of 64 MiB from the network at the full speed of the link
   and writes it. This takes about 0.55 s.
2. Then it reads the segment back and compares its hash. This takes about 0.13 s.
3. During these 0.13 s nothing reads the stream. The 4 MiB buffer between the network and the
   writer fills, and TCP stops.

No disk and no core is at its limit. The agent uses 0.3-0.4 of a core on each node. The disk of
the receiving node is busy a quarter of the time.

Each side of a stream has one thread that waits for the disk and hashes, and one task that
compresses and encrypts. When the network and the disk are not the limit, this is the limit of
a copy: see [the last of the assumptions](#assumptions-checked).

## A pass in three steps

A pass of a copy has three steps. The first two steps are the same for every backend. The
third step is the rule of the backend for "this pass is done".

| Step | Where | A thin volume | A directory volume |
|---|---|---|---|
| 1. Split | The source node | The agent takes one snapshot for the pass. It turns the data that the copy does not have into a queue of chunks. The chunks cover the volume from its first byte to its last byte. | The agent walks the tree once. It writes the files into as many lists as there are parts. The lists have about the same size. A file with several hard links is on one list together with its links. |
| 2. Copy a part | Both nodes, all parts at the same time | A connection takes chunks from the queue until the queue is empty. The receiving node writes a chunk, reads it back and compares its hash. | One rsync per list. |
| 3. Close | The receiving node | Every part ended without an error, and the checked chunks cover the volume. Then the copy equals the snapshot. | One rsync over the whole tree, as in a single-stream copy. |

The two backends prove a copy at different times, and parts do not change this:

- **A thin volume proves every pass.** The copy stores the uuid of the snapshot that it equals.
- **A directory volume proves only the last pass, at rest.** The agent repeats passes until a
  pass finds nothing to change, and a migration compares the contents of every file.

A copy of a directory volume that was made while pods wrote proves nothing. It is only the
starting point for the last pass. Parts make most of the tree arrive sooner. The proof still
comes from the passes over the whole tree that follow the parts.

If one part of a pass fails, the pass fails, in the same way as a broken pass of a
single-stream copy:

- the next pass of a thin volume sends everything;
- the next pass of a directory volume finds the files that are already in the copy.

## The number of parts

A migration can set the number:

```yaml
apiVersion: local-path-csi.domik.fi/v1alpha1
kind: LocalVolumeMigration
spec:
  podSelector: {matchLabels: {app: db}}
  targetNode: node-b
  parallelism: 4          # 1 to 64; `transfer.parallelism` when not given
```

The configuration of the driver (`values.yaml` of the chart) sets the default:

```yaml
transfer:
  concurrency: 1          # volumes a node receives at a time
  parallelism: 1          # parts of one volume copied at a time
```

### Where the number comes from

1. The controller copies `spec.parallelism` of a migration into `spec.parallelism` of every
   `LocalCSIAgentOperation` that copies for this migration: the warm copy and the last passes.
   The agent that does the operation uses this number.

   ```yaml
   apiVersion: local-path-csi.domik.fi/v1alpha1
   kind: LocalCSIAgentOperation
   spec:
     type: Copy
     volume: pvc-0a1b...
     node: node-b
     parallelism: 4        # from the migration
   ```

2. An operation without `spec.parallelism` uses `transfer.parallelism` of the receiving node.
   The default is 1. Such operations are: every move of a volume that follows its pod, and the
   operations of a migration that does not set `parallelism`.

Every volume of a migration is copied with this number of parts. The number of volumes that a
node receives at the same time is still `transfer.concurrency`.

### How the other settings work with parts

- **The source node may give fewer parts than the receiving node asks for.** Examples: a
  volume with little data to send, a tree with few files. The receiving node logs how many
  parts it got (`the pass over the blocks of the volume comes in parts` or
  `the files of the volume come in parts`, with the field `parts`).
- **`transfer.bandwidthLimitKiB` is still the limit of one copy.** The parts share it equally.
  Each part gets at least 1 KiB per second, because a share of zero would mean "no limit".
- **`transfer.concurrency` counts volumes, not parts.** The single slot for warm copies also
  counts volumes.
- **The traffic counters and the progress of a copy are per volume already.** The parts add up.

### Which numbers are accepted

The schema of the resources accepts 1 to 64.

| Where the number is | What happens when it is outside 1 to 64 |
|---|---|
| `spec.parallelism` of a `LocalVolumeMigration` | The controller fails the migration with the message `parallelism <number> is not from 1 to 64`. |
| `spec.parallelism` of a `LocalCSIAgentOperation` | The agent uses the nearest number inside the range. |
| `transfer.parallelism` of the configuration | The agent does not start. The error is `transfer: parallelism must be from 1 to 64`. |

## The wire

As in a single-stream copy, the receiving node starts: its agent connects to the agent of the
source node over TLS and sends a request. Every request and every answer is one JSON message.
Two requests are new: `plan` and `part`. The listings below show only the meaningful fields.

### The `plan` request

The request names the volume, the operation, and the number of parts that the receiving node
wants. For blocks it also says what is asked: a pass (with the snapshot that the copy equals)
or a comparison.

```json
{
  "node": "node-b",
  "volume": "pvc-0a1b...",
  "args": [],
  "operation": "<name of the LocalCSIAgentOperation>",
  "plan": {
    "parts": 4,
    "blocks": {"have": "<uuid of the snapshot the copy equals>", "compare": false, "limitKib": 0}
  }
}
```

A plan for a directory volume has no `blocks` inside `plan`.

The source node does this:

1. It admits the request in the same way as it admits a single-stream copy.
2. It prepares the pass: the snapshot and the queue for blocks, or the lists for a tree.
3. It answers with the name of the pass and the number of parts that it gives. For blocks the
   answer also describes the pass: the snapshot, its base, the size of the volume.

```json
{
  "error": null,
  "blocks": {"token": "<uuid of the new snapshot>", "base": "<uuid>", "sizeBytes": 10737418240},
  "plan": {"pass": "<32 hex digits>", "parts": 4}
}
```

No data follows on this connection.

**The pass lives as long as this connection is open.** When the receiving node closes the
connection, or the connection breaks, the source node stops the parts that still run and cleans
up: it deactivates the snapshot, or it removes the lists. So no timeout is needed for the
cleanup. After a crash of the agent the only leftovers are list files, and the agent removes
them when it starts.

### The `part` request

The request names a pass:

```json
{
  "node": "node-b",
  "volume": "pvc-0a1b...",
  "args": [],
  "compression": ["zstd"],
  "operation": "<name of the LocalCSIAgentOperation>",
  "part": "<32 hex digits>"
}
```

The source node checks two things:

- who asks, in the same way as for a single-stream copy;
- that the node, the volume and the operation are the ones that the pass was planned for.

The source node prepares nothing here. The plan has already made the snapshot of the pass,
once. After the answer comes a stream:

- for blocks: chunks from the queue;
- for a tree: the two directions of rsync. In this case `args` holds the rsync command, and
  the command names the list.

### An agent that does not know plans

A request of a single-stream copy has, at its top level, either the rsync command (`args`) or
the block request (`blocks`). A `plan` request has an empty `args` and no top-level `blocks`:
what it asks is inside `plan`.

An agent that does not know plans ignores the unknown field `plan`. It sees a request for files
with no command, and it refuses the request:

- for a thin volume, because a thin volume is not given out as files;
- for a directory volume, because the command is not a sender command.

So such an agent never treats a plan as a request for a whole stream.

A receiving node asks for a plan only from a node that
[reports that it can plan](#agents-of-two-versions). The refusal above covers one more case: a
source node whose agent was rolled back to an older version after it reported this.

### When a plan gets no answer

The receiving node waits for the answer to a plan as long as it waits for a snapshot in a
single-stream copy (`PREPARATION`, 180 s).

| Volume | What happens when no answer came in time |
|---|---|
| A thin volume | The pass fails, in the same way as a single-stream pass whose snapshot did not come in this time. The agent makes the pass again. |
| A directory volume | The receiving node closes the connection. This stops the walk of the tree on the source node. Then the receiving node copies the tree as a single-stream copy, without parts. |

The receiving node also copies a tree without parts when the plan of the tree is refused or
cannot be asked for. If the source node has a reason to refuse the volume, the rsync pass over
the whole tree is refused for the same reason, and that pass reports it.

The connection of a plan carries no data for the whole time of the copy. It is watched in the
same way as every connection of a copy: TCP keepalive detects a node that has disappeared in
about a minute and a half.

### Who does what in the code

- **A pass over blocks** is planned with the existing `Gate::admit_blocks`. It returns the
  snapshot, the data that the copy does not have, and the action to run when the pass is over.
  `transfer::serve` makes the queue from it.
- **`transfer::Gate`** gets one new call, `admit_part`. It checks a `part` request against the
  node and the operation.
- **A plan of a tree** has its own call, `admit_tree`. It returns the directory of the volume
  and the directory for the lists.
- The existing calls of `Gate` stay for the requests of a single-stream copy.
- **`transfer::serve`** keeps the planned passes by name, each as long as its connection is
  open, and gives each part its share.
- **`blocks::Volumes`** does not change. The snapshot of a plan is the existing `snapshot`
  call, the snapshot of a comparison is `kept`, and `rest` ends both. The queue is in
  `src/blocks.rs` and does not depend on a backend.
- **`Backend`** gets one new call: the directory where the lists of a volume are kept, for a
  pool whose volumes are trees. The walk and the lists are in `src/tree.rs`, which does not
  depend on a backend either.
- **A backend that stores volumes in another way** implements how its volumes are copied, as
  blocks or as a tree, and gets the parts together with it.

## Blocks

### The queue

The agent of the source node builds a `blocks::Queue` from the difference between the snapshot
of the pass and the copy. The queue gives out chunks.

A chunk is a range of the volume, together with everything inside this range that the
receiving node must write or discard. A chunk carries at most 64 MiB of data.

The chunks follow each other and cover the volume from byte 0 to its size. A range where
nothing changed belongs to the chunk before it or to the chunk after it.

```
volume:   0 ........................................................ size
chunks:   [ chunk 1 ][      chunk 2      ][ chunk 3 ][    chunk 4    ]
          no gap and no overlap between the chunks
```

How the connections use the queue:

- Every connection of a part takes the next chunk, sends it, and takes the next one.
- The offsets grow along one connection. The receiving node checks this, as it does in a
  single-stream copy.
- A slow connection takes fewer chunks.
- When the queue is empty, every connection ends.

### The stream of a part

| Record | What the receiving node does |
|---|---|
| `SPAN`, the range of a chunk | Starts a chunk. The records up to the next `CHECK` are inside this range. The range is part of the hash, together with these records. |
| `WRITE`, `DISCARD`, `SAME` | The same as in [the single stream](thin-lvm.md#the-stream). |
| `CHECK`, with a SHA-256 | Ends the chunk. The receiving node hands over the written data to be checked. |
| `END`, with a SHA-256 | The queue was empty. The hash covers no data, because every chunk has ended with its own `CHECK`. A stream without `END` was cut short. |

The stream of one part looks like this:

```
SPAN  CHECK                      a chunk where nothing changed
SPAN  WRITE WRITE DISCARD CHECK  a chunk with changes
SPAN  WRITE CHECK
END
```

### The receiver

Every part has two threads on the receiving node: a writer and a checker.

- **The writer** reads records from the stream and applies them to the device. At `CHECK` it
  hands the chunk over to the checker: the range of the chunk, the list of written and
  discarded ranges, and the hash of the sender. Then it continues with the next chunk.
- **The checker** syncs the device, reads back what the chunk wrote, hashes it and compares
  the hash with the hash of the sender.
- **At most one chunk waits for the checker**, besides the chunk that the checker works on.
  If one more chunk is ready, the writer waits. So a slow checker slows the part down, and the
  memory does not grow.
- **A hash that differs fails the part**, and the part fails the pass.
- **A part has ended without an error** when its stream ended with `END` and every chunk of
  the stream was checked.

A single stream, which has no `SPAN`, is checked in the same way: the data between two checks
is handed over like a chunk. The two kinds of stream differ in `END`:

| Stream | What `END` is |
|---|---|
| A single stream | Its last check. The hash covers the records since the check before. |
| A part | The hash covers nothing. |

The receiving node knows which kind of stream it reads, because it either asked for a plan or
it did not.

### Closing a pass

The receiving node collects the ranges of the checked chunks of all parts. The pass is
complete when these ranges cover the volume from byte 0 to the size that the plan named, with
no gap and no overlap.

Only then the copy gets its `base` (the uuid of the snapshot that the copy equals). The
receiving node sets it with the same `confirm` step as in
[a single-stream pass](thin-lvm.md#a-pass). `confirm` still refuses a pass that is not the last
pass that opened the copy.

A single stream has no `SPAN`. It is one part, and it is complete when its `END` came and every
check before `END` passed, as before.

### The comparison

A `Copy` operation ends with a comparison of the whole copy with the snapshot. The comparison
runs in parts in the same way:

- the queue is made from everything that the snapshot has mapped;
- the chunks carry `SAME` records;
- inside the range of every chunk the receiving node also checks that the copy holds no data
  where the volume holds no data.

The comparison is complete when all three conditions are true:

1. Every part ended without an error.
2. The ranges of the chunks cover the volume, as for a pass.
3. Everything that the copy has mapped after the size of the volume reads as zeros. A copy can
   be larger than the volume, because its pool rounds the size up. No part covers this end of
   the copy, so the receiving node checks it itself.

Then the agent sets `verifiedAt`:

```yaml
kind: LocalCSIAgentOperation
spec:
  type: Copy
status:
  state: Copied
  token: <uuid of the snapshot that the copy equals>
  verifiedAt: "2026-01-15T10:20:30Z"
```

### A writer that outlives its pass

When a pass is stopped, its writer thread can stay alive for a moment. It can stay for a long
time when one of its writes waits for the pool. The next pass must never write to a device
that such an old write can still reach. Three facts guarantee this:

- A pass that opened the copy has removed the `base` of the copy. So the next pass sends
  everything.
- A pass that sends everything removes the copy and creates it again before it writes.
- LVM does not remove a logical volume whose device is open. So the next pass fails at its
  start, and the pass after it finds that the old writer has ended.

This works only if the writer has the device open from the moment when its pass opened the
copy. Suppose a thread opened the device by its path at the moment when the thread started to
run. A late thread could then open the device after the next pass had created the copy again,
and write into the new copy.

So a pass opens the device once, before it starts any thread and before it reads any byte of
the stream. It gives the open file descriptor to the threads that write and read back. A late
thread then holds the device of its own pass, and the copy cannot be removed while the thread
holds it. With parts, every thread of every part gets this one descriptor.

## Trees of files

### The lists

For every `plan`, the agent of the source node walks the tree of the volume once and writes
one list per part.

- **The walk follows no symbolic link.** The agent opens every directory by its name inside
  the already open parent directory. So if somebody replaces a directory with a link during
  the walk, the walk does not follow this link either.
- **The names in a list end with a zero byte.**
- **The lists are in a directory of the pool, next to its volumes.** They are outside the
  volume, so they do not count against the size of the volume.

The lists of one pass, with parts counted from 1:

```
<pool>/lists/<pass>/1
<pool>/lists/<pass>/2
<pool>/lists/<pass>/3
<pool>/lists/<pass>/4
```

Which name goes to which list:

| Entry | List |
|---|---|
| A regular file | The list of the part that has the least total size so far. A file counts as its size plus 4 KiB, because a part with a million empty files still has work to do. |
| A file with more than one hard link | The list where the first of its links went. rsync keeps hard links only among the files of one run, so two parts would make two separate files from one. |
| Everything else: directories, symbolic links, devices, sockets | The first list. |

The part that brings a file also creates the directories that the file is in.

The agent removes the lists when the pass has ended and its last part has ended. When the agent
starts, it removes the lists that a dead agent left.

If the tree has fewer files than the number of parts that was asked for, the source node gives
as many parts as it has files for.

### Who says what is given out

The receiving node runs rsync with `--files-from=:<number> --from0`. The colon tells rsync that
the far side reads the list. rsync then asks the far side for `--files-from <number> --from0`.

The source node does this with the command:

1. It takes the number from the command.
2. It checks that the pass has a part with this number.
3. It runs its sender with the path of its own list in place of the number.

```
asked by the receiving node:   --files-from 3 --from0
run on the source node:        --files-from <pool>/lists/<pass>/3 --from0
```

The source node never takes a file name from the receiving node, and never a path of a list.

`transfer::part_command` checks the command of a part. It works like
`transfer::sender_command`, which checks the command of a single-stream copy, with two
differences: it accepts the options above, and among the short options it expects `R` in place
of `r`.

Three more rules:

- The source node never gives out a whole tree for a command with a list, and never gives out
  a part for a command without a list.
- Both checks refuse the short option `e` when no capabilities follow it. rsync would then
  take the next argument, the dot before the directory, as the value of `e`. A sender that
  works by a list would then read the names relative to the directory where it was started.
- In addition, the source node starts the sender of a part in the directory of the volume.

### A link put in after the walk

A sender that works by a list opens every name on the list as a path. A path leads to the place
where a symbolic link in the middle of the path points. The sender of a single-stream copy does
not have this problem: it walks the tree itself and follows no link (`L`, `k` and `K` are never
among its options).

With a list, this can happen:

1. The agent walks the tree and writes `a/secret` to a list.
2. A pod replaces the directory `a` with a symbolic link to a directory of the node.
3. The part reads its list. Its sender opens `a/secret` through the link and reads a file of
   the node.

The sender can read any file that the agent can read, under the name that the list has.

This is allowed, because of what happens next:

- **The file arrives only in the copy.** The copy is on the disk of the receiving node, where
  only the agent reads it. No pod has the copy mounted before the last pass has ended.
- **The receiving node writes nothing outside the copy.** If one part brought the link first,
  the part that brings a file under it replaces the link with a directory. If the file came
  first, rsync refuses the link, and the part ends with exit code 23.
- **The pass over the whole tree that follows walks the tree itself.** It brings the link as a
  link and removes what arrived under it.
- **One case remains.** A pod can put the directory back, with a file of the same name, size
  and time. The pass over the whole tree then leaves the file of the node in the copy. This is
  possible only with a tree in use. A tree in use is copied in parts only by a migration, and
  the last pass of a migration compares the contents of every file with the volume at rest. A
  volume that follows its pod is copied at rest.

So the rule is: a copy in parts that is made while pods write must end with a pass that
compares contents. For a `Copy` that does not belong to a migration, the receiving agent does
not ask for a plan of a tree in use.

A part of a tree in use that ends with exit code 23 or 24 has not failed, because files appear
and disappear under it. The pass over the whole tree that follows must end as it does in a
single-stream copy.

### What is copied in parts

Only the bulk of the data is copied in parts:

- the first pass into an empty copy;
- the pass of a migration that compares contents.

rsync cannot remove files that were deleted on the source when it copies by a list. So every
other pass stays one rsync over the whole tree with `--delete`.

| Work | Single-stream copy | With parts |
|---|---|---|
| `Copy`, the copy is empty | Two passes. | The parts, then one pass. |
| `Sync` of a volume that follows its pod, the copy is empty | Passes until one finds nothing. | The parts, then passes until one finds nothing. |
| `Sync` of a migration (`verify: Checksum`) | A pass that compares contents, then passes until one finds nothing. | A pass, then the parts comparing contents, then passes until one finds nothing. |
| Anything else: a copy that is not empty and no contents to compare | Passes. | Unchanged. |

The `Sync` of a migration looks like this:

```yaml
kind: LocalCSIAgentOperation
spec:
  type: Sync
  node: node-b
  parallelism: 4
  sync:
    sourceNode: node-a
    verify: Checksum
```

Details:

- **One part.** With one part, or with a source node that does not know parts, everything is
  the same as in a single-stream copy.
- **The pass before the parts of a migration.** It brings what changed since the warm copy,
  and it removes from the copy what the source has removed since then. Without this pass the
  parts could bring new files while the old files are still in the copy, and the copy could
  reach the quota of the volume. This pass costs one more walk of the tree on both nodes.
- **The parts of a migration compare the contents of every file of the source.** The volume is
  at rest, and every file is on exactly one list. In a single-stream copy the one pass with
  `--checksum` covers the same. Files that are only in the copy are removed by the pass before
  the parts and found by the passes after the parts.
- **Space for changed files.** rsync writes a file that differs as a new file next to the old
  one, and then puts it in the place of the old one. One pass has one such file at a time.
  With parts, each part can have one such file at a time. So a copy at the limit of its quota
  can fail in parts where one pass would not fail. Such a `Sync` fails and is repeated like any
  other failed `Sync`.
- **The passes after the parts** set what the parts leave wrong: the times of directories
  that two parts wrote into.

## Agents of two versions

An agent that can plan passes reports it: `parts` is among `status.capabilities` of its
`LocalPathNode`.

```yaml
apiVersion: local-path-csi.domik.fi/v1alpha1
kind: LocalPathNode
metadata:
  name: node-a
status:
  capabilities: [operations, parts]
```

A receiving node asks for a plan only when the source node has this capability. Otherwise it
makes a single-stream copy: one connection, the stream without `SPAN`, one rsync. This code
path stays in the code.

When both nodes know parts, a pass over blocks is planned also with `parallelism: 1`. It then
has one part.

An agent that does not know the field `parallelism` of an operation does not see it. It copies
with one connection.

## Tests

- **Unit tests of the queue and of the receiver (`src/blocks.rs`):**
  - the chunks cover a volume with no gap and no overlap, for any set of changes;
  - a hash that differs fails the part;
  - a part does not end before its last chunk is checked;
  - a pass with a missing chunk is not complete.
- **`tests/block_stream.rs`:**
  - a plan and its parts between two agents with TLS;
  - when the connection of a plan breaks, the pass ends on the source node;
  - a node without `parts` is asked as in a single-stream copy.
- **`tests/thin_lvm.rs` (needs root):**
  - a pass in several parts makes the copy equal to the snapshot;
  - a part that is cut short leaves a copy with no `base`;
  - a comparison in parts finds a block that was changed;
  - a copy is not created again while the previous pass has its device open, also when the
    thread of that pass has not started yet.
- **Trees:**
  - hard links, special files, names that are not UTF-8, a link to a directory outside the
    tree, files removed after the warm copy;
  - a migration that compares contents in parts;
  - a copy at the limit of its quota;
  - a directory replaced with a link to a directory of the node while the parts of a warm copy
    run: after the migration no file of the node is in the copy, and nothing is written
    outside the copy.
- **`e2e/kind-thin-lvm.sh` and `e2e/kind.sh`:**
  - a migration with `parallelism: 4` under a pod that writes;
  - a volume that follows its pod with `transfer.parallelism` set.
- **On a real cluster:** the share of the link that one part uses, with disk and network
  counters every 50 ms as in [What was measured](#what-was-measured).

## Assumptions checked

### rsync and lists

Tested with rsync 3.5.2, the version in the image. The remote shell in the test logs the
command that rsync asks for, replaces the list in it, and runs it locally.

1. **What rsync asks of the far side.** The receiving rsync is run with these options:

   ```
   -aHAXS --numeric-ids --whole-file --itemize-changes
   --timeout=300 --files-from=:1 --from0 --ignore-missing-args
   ```

   It asks the far side for this command:

   ```
   rsync --server --sender -lWHogDtpAXRSe.LsfxCIvu --timeout=300 --ignore-missing-args
   --numeric-ids --files-from 1 --from0 . volume/
   ```

   The short options have `R` in place of `r`. With `--checksum`, `c` is added to them. rsync
   passes on the text after the colon unchanged, also when it is a path:
   `--files-from=:/etc/hostname` asks for `--files-from /etc/hostname`. For this reason the
   source node takes only a number from the receiving node, and nothing else.
2. **A list of the far side works.** The sender, run with the path of its own list, sends what
   the list names. A directory on the list arrives with its mode and its time. The directories
   that a file is in are created on the way.
3. **Parts do not disturb each other.** Four runs at the same time into one tree, with 6000
   files in 300 directories distributed in turn, repeated five times: no error, and the trees
   are equal. The pass over the whole tree that follows finds that the time of the root
   directory must be set, and nothing else.
4. **Links.** Two names of one file on one list arrive as one file with two links. On two
   lists they arrive as two files. The pass over the whole tree makes them one file again.
5. **Names that no longer exist.** A name on the list that is not in the tree ends the run
   with exit code 23. With `--ignore-missing-args` the run ends with 0. A file that is removed
   while the parts run ends them with exit code 24, "some files vanished".
6. **An empty list** ends with 0.
7. **Contents.** A file is changed in place, and its size and its time stay the same. A pass
   over the whole tree does not see the change. The part that has the file on its list brings
   it when the parts run with `--checksum`.
8. **A link in the middle of a path is followed.** In the test `a` is a symbolic link to a
   directory outside the tree, and `a/secret` is on the list.
   - The file outside the tree arrives in the copy as `a/secret`, and the run ends with 0.
   - A pass over the whole tree brings `a` as a link and removes `a/secret` from the copy.
   - The receiving node wrote nothing in the place where the link points. When the link was
     brought first, the part with `a/secret` replaced the link with a directory. When
     `a/secret` was brought first, the part with the link ended with exit code 23, "could not
     make way for new symlink".

   See [A link put in after the walk](#a-link-put-in-after-the-walk).
9. **The time of an entry that is not a regular file is copied to the second.** When the
   modification time of a directory or a pipe is already right to the second, rsync leaves the
   fraction of the second as it is. This is the same with a list and without a list. The tests
   compare such times to the second.

### One device, several threads

Tested in a privileged Ubuntu 26.04 container (LVM 2.03.31, kernel 7.0), with a thin pool on a
loop device over a file in memory.

9. **A volume whose device is open is not removed.** While a file descriptor of any kind is
   open on the device of a thin volume, `lvremove -f` fails with "in use". It succeeds after
   the descriptor is closed. An exclusive open (`O_EXCL`) of an active volume works, and it
   fails while another exclusive open is held. This was examined and is not needed.
10. **Threads on one descriptor.** One to eight threads each write 64 MiB with `O_DIRECT`, sync
    the device and read back, each in its own range, 3 GiB in total: no error. The "disk" is
    memory, so the speed is 1 to 2.5 GB/s on blocks that the pool must allocate and 3 to
    5 GB/s on blocks that it already has, and the numbers vary from run to run. This does not
    measure a disk. It shows that neither the thin pool nor a sync on the shared descriptor
    limits the parts of a pass below these speeds.

### What a stream carries with nothing in its way

11. **One stream, and several.** The setup: both agents in one process on one machine (a
    virtual machine with 24 cores of an AMD EPYC Genoa), the devices are files in memory, TLS
    over the loopback, the release build. The streams are single streams, each over its own
    file, 4 GiB in total:

    | Streams | Data that does not compress, zstd 1 | Data that compresses 4:1, zstd 1 | No compression |
    |---|---|---|---|
    | 1 | 0.7 GB/s | 1.3 GB/s | 1.2 GB/s |
    | 2 | 2.0 GB/s | 2.1 GB/s | 2.1 GB/s |
    | 4 | 2.7 GB/s | 3.1 GB/s | 3.2 GB/s |
    | 8 | 2.4 GB/s | 2.8 GB/s | 2.8 GB/s |

    A stream used 1.9 to 2.3 cores, counting both ends. On such a machine one stream is enough
    for a link of 5 to 10 Gbit/s, and not for 25. Four streams carry about three times as
    much. Eight streams carry no more than four, with both ends sharing the memory of one
    machine. On the cluster of [What was measured](#what-was-measured), a stream at the speed
    of its link used 0.3 to 0.4 of a core on each node.
12. **Where the time of a stream goes.** The same test with a build optimised for speed
    (`opt-level = 3` in place of `"s"`) gives the same numbers, within their variation from
    run to run. The time is spent in zstd, in the hashing and the ciphers, and in the kernel.
    The option changes none of them. One stream of data that does not compress carried 0.7 to
    0.9 GB/s with zstd and 1.2 GB/s without. With two streams and more, the difference is
    within the variation of the numbers.

## What is implemented

### The read-back on its own thread

Implemented for the single stream: the read-back runs on its own thread, and the device of a
copy is opened before the writer thread is started.

With this change a warm pass of a thin volume used 920-928 Mbit/s of a link where iperf
measures 931-935, and the receiving node read the stream without a pause.

### A thin volume in parts

Implemented: `plan` and `part`, the queue, `SPAN`, the capability `parts`,
`transfer.parallelism`, and `parallelism` of a migration, which its operations carry to the
agents.

### A directory volume in parts

Implemented: the walk and the lists (`src/tree.rs`), the plan of a tree, the sender of a part,
and the sequences of [What is copied in parts](#what-is-copied-in-parts).

Not tested: a copy in parts at the limit of its quota.

### Measurement of a directory volume

Measured on a real cluster with a 1 Gbit/s link and NVMe drives: a migration of a directory
volume under a pod that writes. The volume holds 20 GiB in twenty files and 102,400 files of
4 KiB.

| | One part | Four parts |
|---|---|---|
| Warm copy into an empty directory | 200 s, 927-930 Mbit/s | 195 s, 930 Mbit/s |
| Pass that compares contents | about 60 s | about 55 s |
| Downtime of the migration | 71 s | 71 s (67 s into a copy kept from before) |

What the numbers show:

- The link limits the warm copy.
- The disks limit the comparison: each node reads the whole volume for it, and the two nodes
  read about 41 GB in 55 s.
- Parts gain nothing where one stream already uses everything that the link or the disk
  gives.
- One part of the warm copy met a file that the pod was writing (exit code 23 of rsync). The
  pass over the whole tree brought this file, and at the end every file was equal to the file
  of the source.

The copies are described in
[Volume migration and agent operations](migration.md) and in
[The thin-LVM backend](thin-lvm.md).
