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
SHA-256, and one task that does zstd and TLS together. With nothing in its way, on a fast
machine, such a stream carries about 1 GB/s. Not measured: a real link faster than 1 Gbit/s.

The design of the check and of the parts is in
[docs/design/parallel-copy.md](docs/design/parallel-copy.md), with what was measured for it.

## A writer that outlives its pass

A pass of the receiver that is stopped leaves its writer running for a moment. Looked at again:
the next pass sends everything, has to remove the copy first, and LVM does not remove a volume
whose device is open. See
[A writer that outlives its pass](docs/design/parallel-copy.md#a-writer-that-outlives-its-pass);
what is left is to open the device before the thread that writes is started, with a test.
