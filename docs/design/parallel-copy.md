# Design: copying a volume in parts

This document is the contract for copying one volume between two nodes over several connections
at once, and for checking what was written while the next data is written. It covers what a
backend has to do for it, what goes over the wire, what the user sets, and what was tried before
the code that relies on it. The copies themselves - operations, passes, the proof of a copy -
are those of [Volume migration and agent operations](migration.md) and of
[The thin-LVM backend](thin-lvm.md#copies-between-two-thin-pools).

## Goals

- A copy of a thin volume takes what the link gives: the node that receives does not stop taking
  the stream to check what it wrote.
- A copy takes what several cores, a wide link and fast disks give: every backend splits what
  it copies into parts, and the parts are copied at the same time.
- The user says how many parts: per migration, and for the volumes that follow their pods in
  the configuration of the driver.
- What proves a copy stays what it is: for a thin volume every pass, for a directory the last
  one.

Out of scope: going on with a pass from where it broke, a limit of the parts a node serves to
all its receivers together, choosing the number of parts by itself.

## What was measured

On a cluster of Raspberry Pi 5 and one x86 node, NVMe disks, 1 Gbit/s between the nodes, a
thin volume with 44 GB of data: a warm pass
runs at 83-91% of the link. Counters of the disk and of the network taken every 50 ms on both
nodes show why. The node that receives takes a segment of 64 MiB from the network at the full
speed of the link and writes it, for about 0.55 s; then it reads the segment back and compares
its hash, for about 0.13 s, and for that time nothing takes the stream: the 4 MiB between the
network and the writer fill, and TCP stops. No disk and no core is busy to its limit: the agent
takes 0.3-0.4 of a core on either node, the disk of the receiver is busy a quarter of the time.

Each side of a stream is one thread that waits for the disk and hashes, and one task that
compresses and encrypts. Without a network and without a disk in the way that is the limit of a
copy: see [the last of the assumptions](#assumptions-checked).

## A pass in three steps

A pass of a copy is three steps. The first two are the same for every backend; the third is
what a backend calls a pass that is done.

| Step | Where | A thin volume | A directory |
|---|---|---|---|
| Split | The node with the data | One snapshot for the pass. What the copy lacks of it becomes a queue of chunks that cover the volume from its first byte to its last. | One walk of the tree, at rest. The files become as many lists as there are parts, of about one size; a file with several links goes with its links. |
| Copy a part | Both nodes, the parts at the same time | A connection takes chunks from the queue until it is empty. The receiver writes a chunk, reads it back and compares its hash. | One rsync per list. |
| Close | The receiver | Every part ended well, and the chunks that were checked cover the volume: the copy equals the snapshot. | An rsync over the whole tree, as today. |

The two backends prove a copy at different times, and that does not change. A thin volume
proves every pass: the copy carries the uuid of the snapshot it equals. A directory proves only
the last pass, at rest: passes are repeated until one finds nothing to bring in line, and a
migration compares the contents of every file. A copy of a directory that was made while pods
wrote is the start of the last pass and a copy of nothing. Parts of a directory make the bulk
of a tree arrive sooner; the proof stays with the passes over the whole tree that follow them.

A pass that lost one of its parts has failed, as a pass that broke does today: the next one of
a thin volume sends everything, the next one of a directory finds what is there.

## The number of parts

```yaml
apiVersion: local-path-csi.domik.fi/v1alpha1
kind: LocalVolumeMigration
spec:
  podSelector: {matchLabels: {app: db}}
  targetNode: node-b
  parallelism: 4          # 1 to 64; `transfer.parallelism` when not given
```

```yaml
transfer:
  concurrency: 1          # volumes a node receives at a time
  parallelism: 1          # parts of one volume copied at a time
```

- `spec.parallelism` of a migration goes into its operations: `spec.parallelism` of every
  `LocalCSIAgentOperation` that copies for it, the warm copy and the last passes alike. The
  agent that does the operation goes by it.
- An operation without it - every move of a volume that follows its pod, and a migration that
  names none - goes by `transfer.parallelism` of the node that receives. It is 1 unless set.
- The node with the data may give fewer parts than it is asked for: a volume with little to
  send, a tree with few files. The receiver logs how many it got.
- `transfer.bandwidthLimitKiB` stays the limit of one copy: its parts share it equally, each
  with at least 1 KiB per second - a share of zero would be no limit.
- `transfer.concurrency`, and the one place for warm copies, count volumes and not parts.
- The traffic counters and the progress of a copy are kept per volume already: the parts add up.

Every volume of a migration is copied with that many parts. How many volumes a node receives
at a time is still `transfer.concurrency`.

The schema of the resources takes 1 to 64, and the controller fails a migration that asks for
another number. An agent takes a number outside of that in an operation for the nearest one
inside, and does not start with `transfer.parallelism` outside of it.

## The wire

The receiver leads, as today: it connects to the agent of the node with the data, over TLS, and
asks. Two requests are new.

**`plan`** names the volume, the operation, how many parts the receiver wants, and for blocks
what is asked: the snapshot the copy equals, or a comparison. The node with the data admits it
as it admits a copy today, prepares the pass - the snapshot and the queue, or the lists - and
answers with a name of the pass, how many parts it gives, and for blocks what the pass brings:
the snapshot, its base, the size. No data follows. **The pass lives as long as this connection
is open.** When it is closed, or breaks, the node with the data stops the parts that still run
and puts things away: the snapshot goes to rest, the lists are removed. Nothing is left to time
out, and nothing to find at the next start but files that the start removes.

**`part`** names a pass. The node with the data checks who asks as it does today, and that the
node, the volume and the operation are those the pass was planned for; it prepares nothing - the
snapshot of the pass is made once, by its plan. What follows is a stream: the chunks of the
queue, or the two directions of rsync, whose command names the list.

A request of today carries the command of rsync, or what is asked of blocks, at its top. A plan
carries an empty command and nothing of blocks there: what it asks is inside `plan`. An agent
that knows no plans drops the field it does not know and finds a request for files with no
command. It refuses it: for a volume of a thin pool because that is not given out as files, for
a directory because the command is not one of a sender. It never takes a plan for a request of
a whole stream. A receiver asks for a plan only of a node that
[says it plans](#agents-of-two-versions); the refusal covers a node whose agent was rolled back
since it said so.

The receiver waits for the answer to a plan as long as it waits for a snapshot today
(`PREPARATION`, 180 s). When none came, a pass over blocks fails as it does today when no
snapshot came in that time, and is made again. For a tree the receiver closes the connection,
which stops the walk on the node with the data, and copies the tree as today, without parts.
It does the same when a plan of a tree is refused or cannot be asked for: what a pass over the
whole tree is refused for, that pass tells.

The connection of a plan is silent for as long as the copy takes. It is watched over like every
connection of a copy: TCP keepalive finds a node that is gone in about a minute and a half.

### Who does what in the code

- A pass over blocks is planned with `Gate::admit_blocks` of today: it returns the snapshot,
  what the copy lacks of it, and what is to be done when the pass is over. `transfer::serve`
  makes the queue of it. `transfer::Gate` gets one call, `admit_part`, which checks a `part`
  against the node and the operation. A plan of a tree has a call of its own, `admit_tree`: it
  returns the directory of the volume and the directory for the lists. The calls of today stay
  for the requests of today.
- `transfer::serve` keeps the passes that are planned, by name, for as long as the connection
  of each is open, and hands the parts their share.
- `blocks::Volumes` does not change: the snapshot of a plan is the `snapshot` of today, the
  one of a comparison is `kept`, and `rest` ends both. The queue is of `src/blocks.rs` and
  knows no backend.
- `Backend` gets one call: the directory where the lists of a volume are kept, for a pool whose
  volumes are trees. The walk and the lists are of `src/tree.rs`, which knows no backend
  either.
- A backend that keeps volumes another way implements what its volumes travel as, blocks or a
  tree, and gets the parts with it.

## Blocks

### The queue

`blocks::Queue` is made from what the snapshot of the pass differs in. It hands out chunks: a
chunk is a range of the volume with everything to write and to let go inside it, and carries up
to 64 MiB of data. The chunks follow each other and cover the volume, from byte 0 to its size:
a range where nothing changed belongs to the chunk before it or after it.

Every connection of a part takes the next chunk, sends it, and takes the next. Offsets grow
along a connection, as the receiver checks today. A connection that is slow takes fewer chunks.
When the queue is empty every connection ends.

### The stream of a part

| Record | What the receiver does |
|---|---|
| `SPAN`, the range of a chunk | Starts a chunk. Records up to the next `CHECK` are inside the range, and the range is hashed with them. |
| `WRITE`, `DISCARD`, `SAME` | As [today](thin-lvm.md#the-stream). |
| `CHECK`, with a SHA-256 | Ends the chunk: what was written is handed over to be checked. |
| `END`, with a SHA-256 | The queue was empty. The hash is of nothing: every chunk has ended with its `CHECK`. A stream without `END` was cut short. |

### The receiver

Every part has a thread that writes and a thread that checks.

- The writer takes records from the stream and applies them. At `CHECK` it hands the chunk -
  its range, what was written and let go, the hash of the sender - to the checker, and goes on
  with the next chunk.
- The checker syncs the device, reads back what the chunk wrote, hashes it and compares.
- At most one chunk waits for the checker besides the one it is at. With more, the writer
  waits: a checker that cannot keep up slows the part down, and memory does not grow.
- A hash that differs fails the part, and with it the pass. A part has ended well when the
  stream ended with `END` and every chunk it brought was checked.

The stream of today, without `SPAN`, is checked the same way: what lies between two checks is
handed over as a chunk is. Its `END` is its last check, with the hash of what came since the
one before; the `END` of a part has nothing to cover. The receiver knows which stream it reads:
it asked for a plan, or it did not.

### Closing a pass

The receiver puts together the ranges of the chunks that were checked, of all parts. The pass
is complete when they cover the volume, from byte 0 to the size the plan named, with no gap and
no overlap. Only then the copy gets its `base`, by the `confirm` of
[today](thin-lvm.md#a-pass), which still refuses a pass that is not the last one to have opened
the copy.

A stream of today has no `SPAN`: it is one part, and whole when its `END` came and every check
before it held, as today.

### The comparison

The comparison of a `Copy` goes the same way, in parts: the queue is made of everything the
snapshot has mapped, and the chunks carry `SAME` records. That the copy holds nothing where the
volume holds nothing is checked inside the range of every chunk.

The comparison is complete, and `verifiedAt` is set, when every part ended well, the ranges of
the chunks cover the volume as they do for a pass, and what the copy has mapped past the size
of the volume reads as zeros: a copy may be larger than the volume by what its pool rounds a
size up to, and the receiver looks at that end itself.

### A writer that outlives its pass

A pass that is stopped may leave the thread that writes behind for a moment, and for long when
a write of it waits for the pool. Nothing of the next pass can land on a device that such a
write may still reach:

- a pass that opened the copy has removed its `base`, so the next pass sends everything;
- a pass that sends everything removes the copy and makes it anew before it writes;
- LVM does not remove a logical volume whose device is open, so that pass fails where it
  starts, and the one after it finds the writer gone.

For that to hold a writer must have the device open from the moment its pass has opened the
copy. A thread that opened the device by its path when it got to run could do so after the next
pass had made the copy anew, and write into that. So a pass opens the device once, before it
starts a thread or takes a byte of the stream, and hands the open descriptor to the threads
that write and read back: a thread that is late holds the device of its own pass, and the
copy cannot be removed while it does. With parts every thread of every part gets that one
descriptor.

## Trees of files

### The lists

The agent of the node with the data walks the tree of the volume once per `plan`, following no
symbolic link - every directory is opened by its name in the open directory above it, so a
link put where a directory was is not followed either - and writes one list per part, names ended by a zero byte, into a directory of
the pool next to its volumes: outside the volume, so not counted against it. What is on the
list of which part:

- regular files are dealt out by size, each to the part that has the least so far. A file
  counts for its size and 4 KiB more: a part with a million empty files has work to do;
- a file with more than one link goes where the first of its links went: rsync keeps links only
  among the files of one run, and two parts would make two files of one;
- everything else - directories, symbolic links, devices, sockets - is on the first list. The
  directories a file is in are made by the part that brings the file.

The lists of a pass are `<pool>/lists/<pass>/<part>`, parts counted from 1. They are removed
when the pass ends and its last part has ended, and what a dead agent left is removed at its
start. A tree with fewer files than parts were asked for is given out in as many parts as it
has files for.

### Who says what is given out

The receiver runs rsync with `--files-from=:<number> --from0`. The colon makes the far side
read the list, and rsync asks the far side for `--files-from <number> --from0`. The node with
the data takes the number from that command, checks that the pass has such a part, and runs its
sender with the path of its own list instead. It takes no name of a file from the receiver, and
no path of a list. The command of a part is checked like the command of today
(`transfer::sender_command`), with these options and `R` in place of `r` among the short ones:
it is `transfer::part_command`. A whole tree is never given out to a command with a list, and
a part never to a command without one. An `e` with no capabilities after it is refused in both:
rsync would take the dot before the directory for its value, and a sender that goes by a list
would then read the names from where it was started. The sender of a part is started in the
directory of the volume besides.

### A link put in after the walk

A sender that goes by a list opens every name on it as a path, and a path leads wherever a
symbolic link in the middle of it leads. A sender of today walks the tree itself and follows no
link (`L`, `k` and `K` are never among its options). With a list, a pod that replaces a
directory by a link between the walk and the part that reads it makes the sender read a file
of the node: whatever the agent can read, under the name the list has.

That is allowed, for what comes of it:

- The file arrives in the copy, on the disk of the node that receives, where only the agent
  reads it. No pod has the copy mounted before the last pass has ended.
- The node that receives writes nothing outside the copy. Where a part brought the link, the
  part that brings a file under it makes a directory of the link; where the file came first,
  the link is refused and the part ends with 23.
- The pass over the whole tree that follows walks the tree itself: it brings the link as a
  link and removes what arrived under it.
- A pod may put the directory back with a file of the same name, size and time, and the pass
  over the whole tree then leaves the file of the node in the copy. Only a tree in use can be
  played with so, and a tree in use is copied in parts only by a migration, whose last pass
  compares the contents of every file with the volume at rest. A volume that follows its pod
  is copied at rest.

So what is copied in parts while pods write must end with a pass that compares contents. The
agent that receives asks for no plan of a tree in use for a `Copy` that is not of a migration.

A part of a tree in use that ends with 23 or 24 has not failed: files come and go under it.
The pass over the whole tree that follows has to end as it does today.

### What is copied in parts

Only what is bulk: the first pass into an empty copy, and the pass of a migration that
compares contents. rsync cannot remove what is gone from
the source when it copies by a list, so every other pass stays one rsync over the whole tree
with `--delete`.

| Work | Today | With parts |
|---|---|---|
| `Copy`, the copy is empty | Two passes. | The parts, then one pass. |
| `Sync` of a volume that follows its pod, the copy is empty | Passes until one finds nothing. | The parts, then passes until one finds nothing. |
| `Sync` of a migration (`verify: Checksum`) | A pass that compares contents, then passes until one finds nothing. | A pass, then the parts comparing contents, then passes until one finds nothing. |
| Anything else: a copy that is not empty and no contents to compare | Passes. | Unchanged. |

- With one part, or a node with the data that knows no parts, everything is as today.
- The pass before the parts of a migration brings what changed since the warm copy, and
  removes from the copy what the source has removed since. Without it the parts could bring
  new files while the old ones are still there, and run into the quota of the volume. It costs
  one more walk of the tree on both nodes.
- The parts of a migration compare the contents of every file of the source: the volume is at
  rest, and every file is on exactly one list. That is what the one pass with `--checksum`
  covers today. What is only in the copy is removed by the pass before and found by the passes
  after.
- A file that differs is written anew next to the old one before it takes its place. Several
  parts may each have one such file at a time, where a pass has one: at the limit of its quota
  a copy may fail in parts where one pass would not. Such a `Sync` fails and is repeated as any
  other.
- The passes after the parts set what the parts leave behind: the times of directories that
  two parts wrote into.

## Agents of two versions

An agent that plans passes says so: `parts` among `status.capabilities` of its `LocalPathNode`.
A receiver asks for a plan only when the node with the data has it, and otherwise copies as
today: one connection, the stream without `SPAN`, one rsync. That way stays in the code.

When both nodes know parts, a copy is planned also with `parallelism: 1`: one part.

An agent that does not know `parallelism` of an operation does not see it, and copies with one
connection.

## Tests

- Unit tests of the queue and of the receiver (`src/blocks.rs`): the chunks cover a volume with
  no gap and no overlap, whatever the changes; a hash that differs fails the part; a part does
  not end before its last chunk is checked; a pass with a chunk missing is not complete.
- `tests/block_stream.rs`: a plan and its parts between two agents with TLS; the connection of
  a plan that breaks ends the pass on the node with the data; a node without `parts` is asked
  as today.
- `tests/thin_lvm.rs` (root): a pass in several parts makes the copy equal to the snapshot; a
  part that is cut short leaves a copy with no `base`; a comparison in parts finds a block that
  was changed; a copy is not made anew while the pass before has its device open, also when its thread has
  not started yet.
- Trees: hard links, special files, names that are no UTF-8, a link to a directory outside the
  tree, files removed after the warm copy; a migration that compares contents in parts; a copy
  at the limit of its quota; a directory replaced by a link to a directory of the node while
  the parts of a warm copy run: nothing of the node is in the copy after the migration, and
  nothing is written outside the copy.
- `e2e/kind-thin-lvm.sh` and `e2e/kind.sh`: a migration with `parallelism: 4` under a pod that
  writes; a volume that follows its pod with `transfer.parallelism` set.
- On a real cluster: the share of the link one part takes, with the counters of the disk and
  of the network every 50 ms as in [What was measured](#what-was-measured).

## Assumptions checked

### rsync and lists

Tried with rsync 3.5.2, the one of the image, and a remote shell that logs the command it is
asked for and runs it in place with the list replaced.

1. **What is asked of the far side.** With `-aHAXS --numeric-ids --whole-file --itemize-changes
   --timeout=300 --files-from=:1 --from0 --ignore-missing-args` the far side is asked for
   `rsync --server --sender -lWHogDtpAXRSe.LsfxCIvu --timeout=300 --ignore-missing-args
   --numeric-ids --files-from 1 --from0 . volume/`: `R` in place of `r`, and `c` joins with
   `--checksum`. What follows the colon is passed on as it is, a path too:
   `--files-from=:/etc/hostname` asks for `--files-from /etc/hostname`. Hence a number, and
   nothing else, is taken from the receiver.
2. **A list of the far side works.** The sender, run with the path of a list of its own, sends
   what the list names. A directory on the list arrives with its mode and its time; the
   directories a file is in are made on the way.
3. **Parts do not trip over each other.** Four runs at once into one tree, 6000 files in 300
   directories dealt out in turn, five times: no error, and the trees are equal. The pass over
   the whole tree that follows finds the time of the root directory to set, and nothing else.
4. **Links.** Two names of one file on one list arrive as one file with two links. On two
   lists they arrive as two files; the pass over the whole tree makes them one again.
5. **Names that are gone.** A name on the list that is not in the tree ends the run with 23,
   and with 0 when `--ignore-missing-args` is given. A file removed while the parts run ends
   them with 24, "some files vanished".
6. **An empty list** ends with 0.
7. **Contents.** A file changed in place, with its size and its time kept, is not seen by a
   pass over the whole tree, and is brought by the part it is on when the parts run with
   `--checksum`.
8. **A link in the middle of a path is followed.** With `a` a symbolic link to a directory
   outside the tree and `a/secret` on the list, the file outside arrives in the copy as
   `a/secret`, and the run ends with 0. A pass over the whole tree brings `a` as a link
   and removes `a/secret` from the copy. The node that receives wrote nothing where the link
   leads: with the link brought first, the part with `a/secret` made a directory of it; with
   `a/secret` brought first, the part with the link ended with 23, "could not make way for new
   symlink". See [A link put in after the walk](#a-link-put-in-after-the-walk).
9. **The time of what is no regular file is brought to the second.** Of a directory or a pipe
   whose time of change is right to the second, rsync leaves the fraction of the second as it
   is, with a list and without. The tests compare such times to the second.

### One device, several threads

Tried in a privileged Ubuntu 26.04 container (LVM 2.03.31, kernel 7.0), a thin pool on a loop
device over a file in memory.

9. **A volume whose device is open is not removed.** With a descriptor of any kind open on
   the device of a thin volume, `lvremove -f` fails with "in use"; it goes through once the
   descriptor is closed. An exclusive open (`O_EXCL`) of a volume that is active works, and
   fails while another one is held; it was looked at and is not needed.
10. **Threads on one descriptor.** One to eight threads write 64 MiB each with `O_DIRECT`, sync
   the device and read back, each in a range of its own, 3 GiB in all: no error. With memory
   for a disk that is 1 to 2.5 GB/s on blocks the pool has to provide and 3 to 5 GB/s on blocks
   it has, and the numbers jump from run to run. It measures no disk; it says that neither the
   thin pool nor a sync on the shared descriptor holds the parts of a pass back below that.

### What a stream carries with nothing in its way

11. **One stream, and several.** Both agents in one process on one machine (24 cores of an
    AMD EPYC Genoa, a virtual machine), the devices files in memory, TLS over the loopback, the
    build of a release. Streams of today, each over a file of its own, 4 GiB in all:

    | Streams | Data that does not compress, zstd 1 | Data that compresses 4:1, zstd 1 | No compression |
    |---|---|---|---|
    | 1 | 0.7 GB/s | 1.3 GB/s | 1.2 GB/s |
    | 2 | 2.0 GB/s | 2.1 GB/s | 2.1 GB/s |
    | 4 | 2.7 GB/s | 3.1 GB/s | 3.2 GB/s |
    | 8 | 2.4 GB/s | 2.8 GB/s | 2.8 GB/s |

    A stream took 1.9 to 2.3 cores, both ends counted. One stream is good for a link of 5 to
    10 Gbit/s on such a machine, and not for 25; four carry about three times as much, and
    eight no more than four, with both ends sharing the memory of one machine. On the
    cluster of [What was measured](#what-was-measured) a stream at the speed of its link
    took 0.3 to 0.4 of a core on either node.
12. **Where the time of a stream goes.** The same with the build optimised for speed
    (`opt-level = 3` in place of `"s"`): the same numbers, within what they jump by. The time
    is in zstd, in the hashing and the ciphers, and in the kernel, none of which the option
    reaches. One stream of data that does not compress carried 0.7 to 0.9 GB/s with zstd and
    1.2 GB/s without; with two streams and more the difference is within what the numbers
    jump by.

## What is implemented

The read-back on a thread of its own, in the one stream of today, and the device of a copy
opened before the thread that writes is started. With it a warm pass of a thin volume took
920-928 Mbit/s of a link that gives iperf 931-935, and the node that receives took the stream
without a pause.

A volume of a thin pool is copied in parts: `plan` and `part`, the queue, `SPAN`, the
capability `parts`, `transfer.parallelism`, and `parallelism` of a migration, which its
operations carry to the agents.

A volume of a directory pool is copied in parts: the walk and the lists (`src/tree.rs`), the
plan of a tree, the sender of a part, and the sequences of
[What is copied in parts](#what-is-copied-in-parts). Not tried: a copy in parts at the limit of
its quota.

Measured on a real cluster with a 1 Gbit/s link and NVMe drives, a migration of a directory
volume under a pod that writes, 20 GiB in twenty files and 102,400 files of 4 KiB:

| | One part | Four parts |
|---|---|---|
| Warm copy into an empty directory | 200 s, 927-930 Mbit/s | 195 s, 930 Mbit/s |
| Pass that compares contents | about 60 s | about 55 s |
| Downtime of the migration | 71 s | 71 s (67 s into a copy kept from before) |

The link holds the warm copy and the disks hold the comparison: each node reads the whole
volume for it, and the two read about 41 GB in 55 s. Parts gain nothing where one stream
already takes what the link or the disk gives. A part of the warm copy met a file that the pod
was writing (exit 23 of rsync); the pass over the whole tree brought it, and every file was
the file of the source at the end.

The copies are described in
[Volume migration and agent operations](migration.md) and in
[The thin-LVM backend](thin-lvm.md).
