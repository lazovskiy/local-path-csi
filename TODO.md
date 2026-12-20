# TODO

## Speed of a copy between nodes

Measured on a real cluster, 1 Gbit/s between the nodes, a thin volume with 44 GB of data: a
warm pass runs at 83-91% of the link. Counters of the disk and of the network taken every
50 ms on both nodes show the reason. The node that receives works in a cycle: about 0.55 s it
takes a segment of 64 MiB from the network at the full speed of the link and writes it, then
about 0.13 s it reads the segment back and compares its hash, and for that time nothing takes
the stream: the 4 MiB between the network and the writer (`PIPE` in `src/transfer.rs`) fill,
and TCP stops. Neither a disk nor a core is busy to its limit: the agent takes 0.3-0.4 of a
core on either node, the disk of the receiver is busy a quarter of the time.

### Check a segment while the next one is written

`blocks::receive` writes a segment, syncs, reads it back, hashes it and compares the hash on
one thread. Read back and hash on a second thread, while the first one writes the next
segment. A larger buffer would hide the pause on 1 Gbit/s and no further: on a link of 10 or
25 Gbit/s the disk is the limit, and writing and reading back in turns halves what it gives.

What must hold after the change: a segment whose hash differs fails the pass; a pass is
confirmed only when every segment was compared; the copy gets its `base` tag after that.

### Copy a volume in parts, in parallel

Every backend should be able to split what it copies into parts and to copy the parts at the
same time, so that a warm pass takes what several cores, a wide link and fast disks give:

- a thin volume: the ranges of a snapshot, or of the difference of two snapshots, over several
  streams;
- a directory: the list of files over several rsync processes.

Today each side of a block stream is one thread that waits for the disk and hashes with
SHA-256, and one task that does zstd and TLS together. What that gives on a link faster than
1 Gbit/s has not been measured. To look at when measuring: zstd and TLS on one task, the build
with `opt-level = "s"`, one TCP connection per volume.

To decide with the design: how many parts, and whether the number is a setting; how the parts
share the limit of copies that run at once on a node (`transfer.concurrency`) and the limit of its speed (`transfer.bandwidthLimitKiB`); how a pass
that lost one of its parts is resumed; how the traffic counters and the progress of a copy add
up over the parts.

## A writer that outlives its pass

A pass of the receiver that is stopped (`Copying::sync` in `src/moving.rs` aborts its task) leaves
its writer running for a moment: the thread that takes the stream is not cancelled, and writes
what it has already read, up to 5 MiB, to the device of the copy. The next pass may open the
copy, apply its stream and say what the copy equals before that late write lands - when the
write is held for long, as in a thin pool with no block left. The copy then carries a `base` it
does not equal. Not seen to happen; found by reading the code.

Ways to close it: wait for the writer when a pass is stopped, or open the device of the copy
with `O_EXCL`, so that the next pass cannot open it while the writer of the last one has it.
