# TODO

## Speed of a copy between nodes

A warm pass of a thin volume takes a 1 Gbit/s link whole: measured on a real cluster, 44 GB of
data, 920-928 Mbit/s where iperf gives 931-935. The node that receives reads back what it wrote
on a thread of its own and does not stop taking the stream for it.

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
