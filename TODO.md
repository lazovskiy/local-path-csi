# TODO

## Speed of a copy between nodes

A warm pass of a thin volume takes a 1 Gbit/s link whole: measured on a real cluster, 44 GB of
data, 920-928 Mbit/s where iperf gives 931-935. The node that receives reads back what it wrote
on a thread of its own and does not stop taking the stream for it.

### Copy a volume in parts, in parallel

Done for both kinds of pool: a thin volume travels as ranges of a snapshot over several
streams, a directory as shares of its files over several runs of rsync. `transfer.parallelism`
and `parallelism` of a migration say how many.

One stream of blocks, with nothing in its way on a fast machine, carries about 1 GB/s, and four
carry about 3 GB/s. On a real cluster with a 1 Gbit/s link four parts of a thin volume took the
link as one does (925-930 Mbit/s), with 0.7 to 0.8 of a core and 60 to 90 MiB of memory in the
agent of each node, where one stream took 0.5 to 0.6 of a core and 23 to 28 MiB.

A directory volume on the same cluster, 20 GiB in large files and 102,400 small ones, gained
nothing from four parts either: the warm copy took the link with one part and with four
(927-930 Mbit/s), and the downtime of the migration was 71 s both times. About 55 s of it is
the pass that compares contents, and that one is held by the disks: each node reads the whole
volume, at the 0.7 to 0.8 GB/s its NVMe drive gives.

Left to do:

- measure a real link faster than 1 Gbit/s, and disks faster than one core compares: there the
  parts have something to gain;
- try a copy of a directory in parts at the limit of its quota: several parts may each have a
  file written anew next to the old one at a time;
- a pass that lost a part is made again from its start; it could go on from where it broke.

The design of the check and of the parts is in
[docs/design/parallel-copy.md](docs/design/parallel-copy.md), with what was measured for it.

## A change of StorageClass between thin pools of two volume groups

A volume is copied between two thin pools of one node as blocks
([docs/design/storage-class-change.md](docs/design/storage-class-change.md)). It is tried
between two thin pools of one volume group only. Left to do:

- try it between thin pools of two volume groups. Read in the code and not tried: the two pools
  mount a volume privately at one path, `<private mounts>/<pv>`, and take the lock of the volume
  by its group, so the trial mount of the copy and the growth of the filesystem of the data
  could meet there;
- try a block volume in a cluster: its copy between thin pools of one node is covered by unit
  tests of the controller and by the root tests of the backend only;
- give the root of a volume that was copied as blocks the mode of its new StorageClass: the
  copy is sealed with the passport of the new description, the root keeps the mode it had, and
  the agent sets a mode only when the one on record changes. A copy made as a tree gets its
  mode when it is sealed;
- tell a copy that ran out of files, not of bytes, as one that does not fit: rsync ends with
  code 23 when a directory cannot be made, and only code 11 is taken for lack of room.
