//! Copying a volume that is a block device to another node.
//!
//! Such a volume is not copied as files. It is copied as blocks, and only the blocks that the copy
//! does not have yet are sent:
//!
//! 1. The source node (the node that has the volume) makes a snapshot of the volume.
//! 2. The source node asks its pool which blocks of the snapshot the copy does not have.
//! 3. The source node sends these blocks, and the receiving node writes them into its copy.
//!
//! The [`Volumes`] trait is the interface to the pool of each node. This module has the rest: the
//! stream between the two nodes, and the code that reads and writes the devices.
//!
//! The stream is a list of records, ordered by offset:
//!
//! ```text
//! WRITE   offset length <length bytes>    write these bytes to the copy
//! DISCARD offset length                   discard this range of the copy; it reads as zeros
//! SAME    offset length                   the copy must have the same bytes here as the volume
//! CHECK   0      32     <SHA-256>         the hash of all records since the last CHECK, and of
//!                                         their bytes
//! END     0      32     <SHA-256>         the last CHECK; no record follows it
//! ```
//!
//! The receiving node does not trust that its device now has the bytes that were sent. At every
//! `CHECK` it flushes the device, reads the written ranges back from it, and compares their hash
//! with the hash from the sender.
//!
//! There are two kinds of stream:
//!
//! - A pass sends `WRITE` and `DISCARD` records. It makes the copy equal to the snapshot.
//! - A comparison sends a `SAME` record for everything that the snapshot has. Both nodes read their
//!   device, and only hashes cross the network.
//!
//! A pass can also be sent in parts, over several connections at the same time. The source node
//! then splits what it sends into chunks. The chunks are consecutive and together cover the whole
//! volume. They are in a [`Queue`], and every connection takes the next chunk from the queue until
//! the queue is empty. A chunk starts with one more kind of record:
//!
//! ```text
//! SPAN    offset length                   a chunk starts: all records up to the next CHECK are
//!                                         inside this range, and that CHECK also hashes this
//!                                         record
//! ```
//!
//! Every chunk ends with its own `CHECK`, so the `END` of a part has nothing left to hash. The
//! receiving node collects the ranges of the chunks that it has checked. The pass is complete when
//! these ranges cover the whole volume.
//!
//! Every function here blocks: it waits for a disk or for the other node.

use std::collections::VecDeque;
use std::fs::File;
use std::io::{self, BufRead, Read, Write};
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, mpsc};
use std::time::{Duration, Instant};

use ring::digest;

/// The maximum number of bytes in one `WRITE` or `SAME` record. It is also the maximum size of one
/// read from a device and of one write to it.
pub const PIECE: usize = 1 << 20;

/// How many bytes of the volume are sent between two `CHECK` records. The receiving node keeps the
/// ranges of that many bytes in memory until the check. When a check fails, that many bytes of the
/// stream are lost.
const SEGMENT: u64 = 64 << 20;

/// How many bytes a record without data counts as, when the bytes between two `CHECK` records are
/// counted. Such a record is not free: the receiving node keeps its range in memory as well.
const WEIGHT: u64 = 64 << 10;

/// A buffer for direct I/O must start at an address that is a multiple of this. It is also the size
/// of one page of zeros.
const PAGE: usize = 4096;

/// The maximum number of ranges that a pass keeps in memory. A volume where changed and unchanged
/// blocks alternate has one range per block. When the limit is reached, the rest of the volume is
/// sent whole, as one range.
const MOST_CHANGES: usize = 1 << 20;

const SECTOR: u64 = 512;

const WRITE: u8 = 1;
const DISCARD: u8 = 2;
const SAME: u8 = 3;
const CHECK: u8 = 4;
const END: u8 = 5;
const SPAN: u8 = 6;

/// A range of a volume: `length` bytes that start at `offset`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Range {
    pub offset: u64,
    pub length: u64,
}

impl Range {
    pub fn end(&self) -> u64 {
        self.offset + self.length
    }
}

/// One thing that a copy needs to become equal to a snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Change {
    /// Write this range: the snapshot has different bytes there, or the copy has no bytes there.
    Write(Range),
    /// Discard this range: the snapshot has nothing there, but the copy has.
    Discard(Range),
}

impl Change {
    fn range(&self) -> Range {
        match self {
            Change::Write(range) | Change::Discard(range) => *range,
        }
    }
}

/// The request of the receiving node.
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Asked {
    /// The uuid of the snapshot that the copy is equal to. `None` when the copy is equal to no
    /// snapshot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub have: Option<String>,
    /// When true, the source node compares the copy with the snapshot `have`. When false, it makes
    /// a new snapshot and sends what the copy needs to become equal to it.
    #[serde(default)]
    pub compare: bool,
    /// The maximum speed of the stream on the network, in KiB per second. Zero means no limit.
    #[serde(default)]
    pub limit_kib: u64,
}

/// What the source node says about the stream, before it sends the stream.
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Described {
    /// The uuid of the snapshot that the copy is equal to after the stream is applied.
    pub token: String,
    /// The uuid of the snapshot that the stream starts from. It is `have` of the request, or `None`
    /// when the stream has the whole volume. In that case the copy must be empty before the stream
    /// is applied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base: Option<String>,
    /// The size of the volume, in bytes.
    pub size_bytes: u64,
}

/// A snapshot that is ready to be sent, with the changes that the copy needs to become equal to it.
pub struct Pass {
    pub described: Described,
    /// The path of the device of the snapshot.
    pub device: PathBuf,
    /// The changes, ordered by offset. They do not overlap.
    pub changes: Vec<Change>,
}

/// A copy that is ready to be compared: the path of its device, its size in bytes, and the ranges
/// that the pool has mapped for it.
pub struct Copy {
    pub device: PathBuf,
    pub size_bytes: u64,
    pub mapped: Vec<Range>,
}

/// A pool whose volumes are copied as blocks. These are the operations that the stream needs from
/// the pool, on both nodes.
pub trait Volumes: Send + Sync {
    /// Runs on the source node. Makes a snapshot of the volume and returns it with the changes that
    /// a copy needs, when that copy is equal to the snapshot `have`. Keeps the snapshot `have` and
    /// removes every other snapshot that the volume had.
    ///
    /// With `at_rest`, the volume must not be mounted for a pod. If it is mounted, the call fails
    /// and the error names the mount point.
    fn snapshot(&self, volume: &str, have: Option<&str>, at_rest: bool) -> io::Result<Pass>;

    /// Runs on the source node. Returns the existing snapshot `token` with everything that it has,
    /// for a comparison. Creates nothing and removes nothing.
    fn kept(&self, volume: &str, token: &str) -> io::Result<Pass>;

    /// Deactivates the snapshots of the volume after a stream, because nothing reads them any more.
    fn rest(&self, volume: &str);

    /// Returns the volumes of the pool that have snapshots.
    fn snapshotted(&self) -> io::Result<Vec<String>>;

    /// Removes the snapshots of the volume. It is safe to call this again.
    fn forget(&self, volume: &str) -> io::Result<()>;

    /// Runs on the receiving node. Returns the uuid of the snapshot that the copy of the volume is
    /// equal to. Returns `None` when there is no copy, or when the copy is equal to no snapshot.
    fn base(&self, volume: &str) -> io::Result<Option<String>>;

    /// Opens the copy for the pass named `pass` and returns the path of its device. The copy is at
    /// least `size_bytes` large, and it is empty when `whole` is true. From now on the copy is
    /// recorded as equal to no snapshot, until [`Volumes::confirm`] records a snapshot.
    ///
    /// `pass` must be a name that no other pass of this node uses while this pass can still run.
    /// The copy belongs to the pass that opened it last.
    fn open(&self, volume: &str, size_bytes: u64, whole: bool, pass: &str) -> io::Result<PathBuf>;

    /// Records that the copy is equal to the snapshot `token`. `pass` is the name of the pass that
    /// opened the copy.
    ///
    /// Fails when another pass has opened the copy since then. This happens when a pass that was
    /// stopped gets here late: the copy then has more changes than that pass wrote.
    fn confirm(&self, volume: &str, token: &str, pass: &str) -> io::Result<()>;

    /// Mounts the copy once as the filesystem `filesystem`, read-only and without any write to its
    /// device, and records that the copy can be mounted.
    ///
    /// Returns `Ok(Some(error))` with the error of the kernel when the kernel of this node refuses
    /// the filesystem. Does nothing when the copy is equal to no snapshot, or when it was already
    /// mounted this way.
    fn try_mount(&self, volume: &str, filesystem: &str) -> io::Result<Option<io::Error>>;

    /// Returns the copy in its current state, for a comparison.
    fn copy(&self, volume: &str) -> io::Result<Copy>;
}

fn invalid(what: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what.into())
}

/// Returns the value of the attribute `name` of an XML element that is written on one line.
fn attribute<'a>(line: &'a str, name: &str) -> Option<&'a str> {
    // The space before the name is part of the search, so `begin` does not match inside
    // `origin_begin`.
    let start = line.find(&format!(" {name}=\""))? + name.len() + 3;
    let length = line[start..].find('"')?;
    Some(&line[start..start + length])
}

/// Parses the output of `thin_delta` (the difference between two thin volumes) or of `thin_dump`
/// (the mappings of one thin volume). Returns the changes that a copy needs to become equal to the
/// second volume of `thin_delta`, or to the only volume of `thin_dump`:
///
/// - `different` and `right_only` ranges, and every mapping, must be written;
/// - `left_only` ranges must be discarded.
///
/// `size_bytes` is the size of the volume. Ranges are cut at it, because nothing after it belongs
/// to the volume.
///
/// The function reads the output line by line, because these programs write one element per line.
/// It fails with `InvalidData` when the output is not what these programs write.
pub fn read_changes(output: impl BufRead, size_bytes: u64) -> io::Result<Vec<Change>> {
    let mut changes: Vec<Change> = Vec::new();
    let mut block: Option<u64> = None;
    // Set when the limit `MOST_CHANGES` is reached. The rest of the volume is then one range, and
    // the ranges after it are not stored.
    let mut full = false;
    for line in output.lines() {
        let line = line?;
        let line = line.trim_start();
        let Some(element) = line.strip_prefix('<').map(|rest| rest.split([' ', '>', '/']).next().unwrap_or_default())
        else {
            continue;
        };
        let number = |name: &str| -> io::Result<u64> {
            let value = attribute(line, name).ok_or_else(|| invalid(format!("no {name} in {line:?}")))?;
            value.parse().map_err(|_| invalid(format!("{name} is no number in {line:?}")))
        };
        let (write, begin, length) = match element {
            "superblock" => {
                block = Some(number("data_block_size")? * SECTOR);
                continue;
            }
            "different" | "right_only" => (true, number("begin")?, number("length")?),
            "left_only" => (false, number("begin")?, number("length")?),
            "single_mapping" => (true, number("origin_block")?, 1),
            "range_mapping" => (true, number("origin_begin")?, number("length")?),
            _ => continue,
        };
        if full {
            continue;
        }
        let block = block.filter(|block| *block > 0).ok_or_else(|| invalid("a range before the size of a block"))?;
        let too_large = || invalid(format!("a range past any volume in {line:?}"));
        let offset = begin.checked_mul(block).ok_or_else(too_large)?;
        let end = begin.checked_add(length).and_then(|end| end.checked_mul(block)).ok_or_else(too_large)?;
        let before = changes.last().map(|last| last.range().end()).unwrap_or(0);
        if offset < before {
            return Err(invalid(format!("ranges out of order at {line:?}")));
        }
        // The last block of a pool can end after the end of the volume.
        let end = end.min(size_bytes);
        if offset >= end {
            continue;
        }
        let range = Range { offset, length: end - offset };
        let kept = changes.len();
        match changes.last_mut() {
            Some(Change::Write(last)) if write && last.end() == offset => last.length += range.length,
            Some(Change::Discard(last)) if !write && last.end() == offset => last.length += range.length,
            _ if kept >= MOST_CHANGES => {
                full = true;
                changes.push(Change::Write(Range { offset, length: size_bytes - offset }));
            }
            _ => changes.push(if write { Change::Write(range) } else { Change::Discard(range) }),
        }
    }
    if block.is_none() {
        return Err(invalid("the output has no superblock"));
    }
    Ok(changes)
}

/// Returns the ranges that `changes` say to write. When `changes` describe a whole volume, these
/// are the ranges that the volume has mapped.
pub fn written(changes: &[Change]) -> Vec<Range> {
    let range = |change: &Change| match change {
        Change::Write(range) => Some(*range),
        Change::Discard(_) => None,
    };
    changes.iter().filter_map(range).collect()
}

/// Opens a device for direct I/O, for reading and, with `write`, for writing. A volume is larger
/// than the memory of its node. Without direct I/O, reading and writing it would push other data
/// out of the page cache of the node.
pub fn open(device: &Path, write: bool) -> io::Result<File> {
    let opened = std::fs::OpenOptions::new().read(true).write(write).custom_flags(libc::O_DIRECT).open(device);
    opened.map_err(|e| io::Error::new(e.kind(), format!("cannot open {}: {e}", device.display())))
}

/// A buffer for one piece, aligned as direct I/O needs it.
struct Buffer {
    space: Vec<u8>,
    start: usize,
}

impl Buffer {
    fn new() -> Self {
        let space = vec![0u8; PIECE + PAGE];
        let start = space.as_ptr().align_offset(PAGE);
        Self { space, start }
    }

    fn bytes(&mut self, length: usize) -> &mut [u8] {
        &mut self.space[self.start..self.start + length]
    }
}

fn header(kind: u8, range: Range) -> [u8; 17] {
    let mut header = [0u8; 17];
    header[0] = kind;
    header[1..9].copy_from_slice(&range.offset.to_be_bytes());
    header[9..17].copy_from_slice(&range.length.to_be_bytes());
    header
}

fn hasher() -> digest::Context {
    digest::Context::new(&digest::SHA256)
}

/// Returns the hash of everything that was hashed so far, and starts a new hash in `hash`.
fn sum(hash: &mut digest::Context) -> digest::Digest {
    std::mem::replace(hash, hasher()).finish()
}

/// Limits the speed of the stream to `kib` KiB per second.
struct Pace {
    started: Instant,
    sent: u64,
    kib: u64,
}

impl Pace {
    fn wait(&mut self, bytes: usize) {
        self.sent += bytes as u64;
        if self.kib == 0 {
            return;
        }
        let due = Duration::from_secs_f64(self.sent as f64 / (self.kib * 1024) as f64);
        if let Some(early) = due.checked_sub(self.started.elapsed()) {
            std::thread::sleep(early);
        }
    }
}

/// Sends the records of a stream. It reads the device, hashes what it sends, and limits the speed
/// of the stream.
struct Sender<'a, W: Write> {
    device: &'a File,
    to: &'a mut W,
    compare: bool,
    buffer: Buffer,
    hash: digest::Context,
    pace: Pace,
    /// How many bytes of the volume were read so far.
    read: u64,
}

impl<'a, W: Write> Sender<'a, W> {
    fn new(device: &'a File, to: &'a mut W, compare: bool, limit_kib: u64) -> Self {
        let pace = Pace { started: Instant::now(), sent: 0, kib: limit_kib };
        Self { device, to, compare, buffer: Buffer::new(), hash: hasher(), pace, read: 0 }
    }

    /// Sends `range` in pieces of at most [`PIECE`] bytes: as `WRITE` records, or as `SAME` records
    /// in a comparison. Calls `after` after every piece, with the length of the piece.
    fn write(&mut self, range: Range, mut after: impl FnMut(&mut Self, u64) -> io::Result<()>) -> io::Result<()> {
        let mut offset = range.offset;
        while offset < range.end() {
            let length = (range.end() - offset).min(PIECE as u64) as usize;
            let bytes = self.buffer.bytes(length);
            self.device.read_exact_at(bytes, offset)?;
            let piece = Range { offset, length: length as u64 };
            let head = header(if self.compare { SAME } else { WRITE }, piece);
            self.hash.update(&head);
            self.hash.update(bytes);
            self.to.write_all(&head)?;
            if !self.compare {
                self.to.write_all(bytes)?;
                self.pace.wait(length);
            }
            offset += length as u64;
            self.read += length as u64;
            after(self, length as u64)?;
        }
        Ok(())
    }

    /// Sends a record that has no data, and adds it to the hash.
    fn record(&mut self, kind: u8, range: Range) -> io::Result<()> {
        let head = header(kind, range);
        self.hash.update(&head);
        self.to.write_all(&head)
    }

    /// Sends the hash of everything since the last check, as a `CHECK` or an `END` record.
    fn check(&mut self, kind: u8) -> io::Result<()> {
        self.to.write_all(&header(kind, Range { offset: 0, length: 32 }))?;
        self.to.write_all(sum(&mut self.hash).as_ref())?;
        // A comparison sends very few bytes. Without this flush they would stay in a buffer on the
        // way until the buffer is full, and the other node would stop waiting for them.
        self.to.flush()
    }
}

/// Sends the `changes` of `device` into `to`, as one stream. With `asked.compare`, no data of the
/// volume is sent: the ranges to write are sent as `SAME` records and are hashed here, and the
/// ranges to discard are skipped. Returns the number of bytes of the volume that were read.
pub fn send(device: &File, changes: &[Change], asked: &Asked, to: &mut impl Write) -> io::Result<u64> {
    let mut sender = Sender::new(device, to, asked.compare, asked.limit_kib);
    let mut segment = 0u64;
    for change in changes {
        match change {
            Change::Write(range) => sender.write(*range, |sender, length| {
                segment += length;
                if segment >= SEGMENT {
                    segment = 0;
                    sender.check(CHECK)?;
                }
                Ok(())
            })?,
            Change::Discard(_) if asked.compare => {}
            Change::Discard(range) => {
                sender.record(DISCARD, *range)?;
                segment += WEIGHT;
            }
        }
    }
    sender.check(END)?;
    Ok(sender.read)
}

/// A range of the volume, with all changes that are inside it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Chunk {
    range: Range,
    changes: Vec<Change>,
}

/// The changes that a pass sends, split into chunks. The parts of the pass take the chunks from
/// this queue. The chunks are consecutive and cover the volume from its first byte to its last. No
/// chunk has more than one segment (`SEGMENT`) of data.
pub struct Queue {
    chunks: Mutex<VecDeque<Chunk>>,
    /// How many chunks the queue had when it was created.
    count: usize,
}

impl Queue {
    /// Splits the `changes` of a volume of `size_bytes` bytes into chunks. The changes must be
    /// ordered by offset and must not overlap, as [`Pass::changes`] are. With `compare`, the ranges
    /// to discard are left out, because a comparison discards nothing.
    pub fn new(changes: &[Change], size_bytes: u64, compare: bool) -> Self {
        let mut chunks: VecDeque<Chunk> = VecDeque::new();
        let mut current: Vec<Change> = Vec::new();
        let (mut start, mut weight) = (0u64, 0u64);
        // Ends the current chunk at `end`. The next chunk starts there.
        let mut cut = |current: &mut Vec<Change>, start: &mut u64, weight: &mut u64, end: u64| {
            chunks.push_back(Chunk {
                range: Range { offset: *start, length: end - *start },
                changes: std::mem::take(current),
            });
            (*start, *weight) = (end, 0);
        };
        for change in changes {
            match *change {
                Change::Discard(_) if compare => {}
                Change::Discard(range) => {
                    current.push(*change);
                    weight += WEIGHT;
                    if weight >= SEGMENT {
                        cut(&mut current, &mut start, &mut weight, range.end());
                    }
                }
                Change::Write(range) => {
                    let mut offset = range.offset;
                    while offset < range.end() {
                        let length = (range.end() - offset).min(SEGMENT - weight);
                        current.push(Change::Write(Range { offset, length }));
                        offset += length;
                        weight += length;
                        if weight >= SEGMENT {
                            cut(&mut current, &mut start, &mut weight, offset);
                        }
                    }
                }
            }
        }
        // The rest of the volume becomes one last chunk, also when it has no changes.
        if start < size_bytes {
            cut(&mut current, &mut start, &mut weight, size_bytes);
        } else if let Some(last) = chunks.back_mut() {
            last.changes.append(&mut current);
        }
        let count = chunks.len();
        Self { chunks: Mutex::new(chunks), count }
    }

    /// Returns how many chunks the queue had when it was created. A pass with more parts than
    /// chunks has parts with nothing to do.
    pub fn chunks(&self) -> usize {
        self.count
    }

    fn next(&self) -> Option<Chunk> {
        self.chunks.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).pop_front()
    }
}

/// Sends one part of a pass into `to`. It takes chunks from `queue` until the queue is empty. For
/// every chunk it sends a `SPAN` record, the records of the chunk, and a `CHECK`. `limit_kib` is
/// the speed limit of this part on the network, in KiB per second. Returns the number of bytes of
/// the volume that were read.
pub fn send_part(device: &File, queue: &Queue, compare: bool, limit_kib: u64, to: &mut impl Write) -> io::Result<u64> {
    let mut sender = Sender::new(device, to, compare, limit_kib);
    while let Some(chunk) = queue.next() {
        sender.record(SPAN, chunk.range)?;
        for change in chunk.changes {
            match change {
                Change::Write(range) => sender.write(range, |_, _| Ok(()))?,
                Change::Discard(range) => sender.record(DISCARD, range)?,
            }
        }
        sender.check(CHECK)?;
    }
    // This `END` hashes nothing, because every chunk ended with its own `CHECK`.
    sender.check(END)?;
    Ok(sender.read)
}

/// Returns true when `spans` cover a volume of `size_bytes` bytes from its first byte to its last,
/// without a gap and without an overlap.
pub fn covers(spans: &[Range], size_bytes: u64) -> bool {
    let mut spans = spans.to_vec();
    spans.sort_by_key(|span| span.offset);
    let mut covered = 0u64;
    for span in spans {
        if span.offset != covered || span.length == 0 {
            return false;
        }
        covered = span.end();
    }
    covered == size_bytes
}

/// Checks that `range` of `device` has only zeros. `device` is a copy, and `mapped` are the ranges
/// that the pool has mapped for it. This is for a copy that is larger than its volume: the bytes
/// after the end of the volume have nothing to be compared with.
pub fn holds_nothing(device: &File, mapped: &[Range], range: Range) -> io::Result<()> {
    Leftovers { mapped, next: 0, covered: range.offset }.check(device, range.end(), &mut Buffer::new())
}

/// What a stream did to a copy, in bytes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Received {
    pub written_bytes: u64,
    pub discarded_bytes: u64,
    pub compared_bytes: u64,
}

/// Discards `range` of `device` and makes sure that the range reads as zeros. A pool discards only
/// whole blocks of its own block size, and two pools can have different block sizes. So the
/// function reads the range back and writes zeros, page by page, where the discard left data.
fn let_go(device: &File, range: Range, buffer: &mut Buffer) -> io::Result<()> {
    if let Err(error) = crate::tools::discard(device, range.offset, range.length) {
        // The device does not support discard. The zeros that are written below do the same.
        if !matches!(error.raw_os_error(), Some(libc::ENOTTY | libc::EOPNOTSUPP | libc::EINVAL)) {
            return Err(error);
        }
    }
    let zeros = [0u8; PAGE];
    let mut offset = range.offset;
    while offset < range.end() {
        let length = (range.end() - offset).min(PIECE as u64) as usize;
        let bytes = buffer.bytes(length);
        device.read_exact_at(bytes, offset)?;
        // Find the pages that are not all zeros first, because the same buffer is then used to
        // write them.
        let dirty: Vec<usize> =
            bytes.chunks(PAGE).enumerate().filter(|(_, page)| **page != zeros[..page.len()]).map(|(i, _)| i).collect();
        for page in dirty {
            let start = page * PAGE;
            let end = (start + PAGE).min(length);
            let bytes = buffer.bytes(length);
            bytes[start..end].fill(0);
            device.write_all_at(&bytes[start..end], offset + start as u64)?;
        }
        offset += length as u64;
    }
    Ok(())
}

/// Returns the offset of the first byte in `range` of `device` that is not zero, or `None` when all
/// bytes are zero.
fn first_nonzero(device: &File, range: Range, buffer: &mut Buffer) -> io::Result<Option<u64>> {
    let mut offset = range.offset;
    while offset < range.end() {
        let length = (range.end() - offset).min(PIECE as u64) as usize;
        let bytes = buffer.bytes(length);
        device.read_exact_at(bytes, offset)?;
        if let Some(at) = bytes.iter().position(|byte| *byte != 0) {
            return Ok(Some(offset + at as u64));
        }
        offset += length as u64;
    }
    Ok(None)
}

/// A check that a comparison makes besides the hashes: where the copy has mapped ranges and the
/// volume has nothing, the copy must have only zeros.
struct Leftovers<'a> {
    mapped: &'a [Range],
    /// The index of the first range of `mapped` that ends after `covered`.
    next: usize,
    /// The offset up to which the copy is already checked: compared with the volume, or found to
    /// have no data that the volume does not have.
    covered: u64,
}

impl Leftovers<'_> {
    /// Checks that the ranges that the copy has mapped between `covered` and `until` have only
    /// zeros. Fails with `InvalidData` and names the first byte that is not zero.
    fn check(&mut self, device: &File, until: u64, buffer: &mut Buffer) -> io::Result<()> {
        while let Some(range) = self.mapped.get(self.next) {
            let start = range.offset.max(self.covered);
            let end = range.end().min(until);
            if start < end
                && let Some(at) = first_nonzero(device, Range { offset: start, length: end - start }, buffer)?
            {
                return Err(invalid(format!("the copy holds data at byte {at}, where the volume holds none")));
            }
            if range.end() > until {
                break;
            }
            self.next += 1;
        }
        self.covered = self.covered.max(until);
        Ok(())
    }
}

/// The ranges that a stream wrote to a copy and discarded from it between two checks, with the hash
/// that the sender has for them.
struct Written {
    changes: Vec<(u8, Range)>,
    theirs: [u8; 32],
    /// The offset that the stream had reached at the check.
    before: u64,
    /// In a part of a pass: the chunk that this check ends.
    span: Option<Range>,
}

/// How many checks can wait for the thread that reads back, in addition to the check that the
/// thread is doing. When that many checks wait, the stream waits too. So the data that is written
/// and not yet checked is never more than a few segments.
const WAITING: usize = 1;

/// Does the checks of a pass. For every item that arrives on `written`, it reads the written ranges
/// back from `device` and compares their hash with the hash of the sender. It ends when the channel
/// is closed. Returns the ranges of the chunks that were checked. Fails with `InvalidData` when a
/// hash differs.
fn read_back(device: &File, written: mpsc::Receiver<Written>) -> io::Result<Vec<Range>> {
    let mut buffer = Buffer::new();
    let mut spans = Vec::new();
    for Written { changes, theirs, before, span } in written {
        if !changes.is_empty() {
            device.sync_data()?;
        }
        let mut hash = hasher();
        if let Some(span) = span {
            hash.update(&header(SPAN, span));
        }
        for (kind, range) in changes {
            hash.update(&header(kind, range));
            if kind == WRITE {
                let bytes = buffer.bytes(range.length as usize);
                device.read_exact_at(bytes, range.offset)?;
                hash.update(bytes);
            }
        }
        if hash.finish().as_ref() != theirs {
            return Err(invalid(format!("what was written to the copy before byte {before} is not what was sent")));
        }
        spans.extend(span);
    }
    Ok(spans)
}

/// Applies the stream `from` to `device`, a copy of `size_bytes` bytes, and checks it against the
/// hashes of the sender.
///
/// With `mapped`, the stream is a comparison, and `mapped` are the ranges that the pool has mapped
/// for the copy. Nothing is written. The copy must have the same bytes as the volume, and only
/// zeros where the volume has nothing.
///
/// Without `mapped`, the stream is a pass. A separate thread reads back what the pass wrote, while
/// this thread goes on reading the stream. So the sending node does not wait for a check. The
/// function returns `Ok` only when the stream has ended and every check of it is done.
///
/// An error of the kind `InvalidData` means that the copy is not equal to what the sender has. The
/// caller must not treat it as a copy of any snapshot any more.
pub fn receive(from: &mut impl Read, device: &File, size_bytes: u64, mapped: Option<&[Range]>) -> io::Result<Received> {
    receive_checked(from, device, size_bytes, mapped, false).map(|(received, _)| received)
}

/// Applies `from`, which is one part of a pass or of a comparison that is sent in parts, in the
/// same way as [`receive`] applies a whole stream. Returns the ranges of the chunks that the part
/// brought. Each of these chunks is checked. The pass is complete when the ranges of all its parts
/// cover the volume, see [`covers`].
///
/// `size_bytes` is the size of the volume. No part looks at what a copy has after `size_bytes`.
pub fn receive_part(
    from: &mut impl Read,
    device: &File,
    size_bytes: u64,
    mapped: Option<&[Range]>,
) -> io::Result<(Received, Vec<Range>)> {
    receive_checked(from, device, size_bytes, mapped, true)
}

fn receive_checked(
    from: &mut impl Read,
    device: &File,
    size_bytes: u64,
    mapped: Option<&[Range]>,
    parts: bool,
) -> io::Result<(Received, Vec<Range>)> {
    if mapped.is_some() {
        return apply(from, device, size_bytes, mapped, None, parts);
    }
    std::thread::scope(|threads| {
        let (written, to_read_back) = mpsc::sync_channel(WAITING);
        let checking = threads.spawn(move || read_back(device, to_read_back));
        let applied = apply(from, device, size_bytes, None, Some(&written), parts);
        // Close the channel, because there is nothing more to check. The thread ends when it has
        // read back the items that still wait for it.
        drop(written);
        let checked = checking.join().unwrap_or_else(|panic| std::panic::resume_unwind(panic));
        // Return the error of a failed check first. A failed check ends the thread, and that is why
        // `apply` could not hand over more. This error also says more about the copy than the error
        // of a stream that ended early.
        let spans = checked?;
        Ok((applied?.0, spans))
    })
}

/// Reads the stream `from` record by record and applies it. A pass sends what it wrote to `written`
/// at every check, and the thread behind `written` does the check. A comparison (with `mapped`)
/// does its checks here and returns the chunks that it compared. With `parts`, the stream is one
/// part of a pass: every record must be inside a chunk.
fn apply(
    from: &mut impl Read,
    device: &File,
    size_bytes: u64,
    mapped: Option<&[Range]>,
    written: Option<&mpsc::SyncSender<Written>>,
    parts: bool,
) -> io::Result<(Received, Vec<Range>)> {
    let mut buffer = Buffer::new();
    let mut hash = hasher();
    let mut received = Received::default();
    // The ranges that were written and discarded since the last check. They are read back at the
    // next check.
    let mut pending: Vec<(u8, Range)> = Vec::new();
    let mut leftovers = mapped.map(|mapped| Leftovers { mapped, next: 0, covered: 0 });
    let mut before = 0u64;
    // `span` is the chunk that the stream is in now. `spans` are the chunks that a comparison has
    // checked.
    let mut span: Option<Range> = None;
    let mut spans: Vec<Range> = Vec::new();
    loop {
        let mut head = [0u8; 17];
        from.read_exact(&mut head)?;
        let kind = head[0];
        let range = Range {
            offset: u64::from_be_bytes(head[1..9].try_into().expect("eight bytes")),
            length: u64::from_be_bytes(head[9..17].try_into().expect("eight bytes")),
        };
        let out_of_place = || invalid(format!("a record of the stream is out of place: {range:?}"));
        match kind {
            SPAN if parts => {
                let end = range.offset.checked_add(range.length).filter(|end| *end <= size_bytes);
                if end.is_none() || range.length == 0 || range.offset < before || span.is_some() {
                    return Err(out_of_place());
                }
                before = range.offset;
            }
            WRITE | DISCARD | SAME => {
                // In a part, every record must be inside its chunk.
                let limit = match span {
                    Some(span) => span.end(),
                    None if parts => return Err(out_of_place()),
                    None => size_bytes,
                };
                let end = range.offset.checked_add(range.length).filter(|end| *end <= limit);
                let carried = kind != DISCARD;
                if end.is_none()
                    || range.length == 0
                    || range.offset < before
                    || (carried && range.length > PIECE as u64)
                {
                    return Err(out_of_place());
                }
                before = range.end();
            }
            CHECK if range.length == 32 && parts == span.is_some() => {}
            END if range.length == 32 && span.is_none() => {}
            _ => return Err(invalid(format!("the stream has a record of an unknown kind {kind}"))),
        }
        match (kind, leftovers.as_mut()) {
            (SPAN, None) => span = Some(range),
            (SPAN, Some(leftovers)) => {
                // The bytes between two chunks of this part belong to another part, so they are
                // skipped.
                leftovers.covered = range.offset;
                hash.update(&head);
                span = Some(range);
            }
            (WRITE, None) => {
                let bytes = buffer.bytes(range.length as usize);
                from.read_exact(bytes)?;
                device.write_all_at(bytes, range.offset)?;
                received.written_bytes += range.length;
                pending.push((kind, range));
            }
            (DISCARD, None) => {
                let_go(device, range, &mut buffer)?;
                received.discarded_bytes += range.length;
                pending.push((kind, range));
            }
            (SAME, Some(leftovers)) => {
                leftovers.check(device, range.offset, &mut buffer)?;
                let bytes = buffer.bytes(range.length as usize);
                device.read_exact_at(bytes, range.offset)?;
                hash.update(&head);
                hash.update(bytes);
                leftovers.covered = range.end();
                received.compared_bytes += range.length;
            }
            (CHECK | END, None) => {
                let mut theirs = [0u8; 32];
                from.read_exact(&mut theirs)?;
                let written = written.ok_or_else(|| io::Error::other("a pass has nobody to check what it wrote"))?;
                // A chunk ends at the end of its range, also when its last record ends earlier.
                before = span.map_or(before, |span| span.end());
                let changes = std::mem::take(&mut pending);
                let handed = written.send(Written { changes, theirs, before, span: span.take() });
                if handed.is_err() {
                    // The thread that reads back has ended. Its result says what it found.
                    return Err(io::Error::other("what was written to the copy is checked no more"));
                }
                if kind == END {
                    return Ok((received, spans));
                }
            }
            (CHECK | END, Some(leftovers)) => {
                let mut theirs = [0u8; 32];
                from.read_exact(&mut theirs)?;
                // Do this check before the hashes are compared. An error that names data that the
                // copy has and the volume does not says more than a hash that differs.
                if let Some(span) = span {
                    leftovers.check(device, span.end(), &mut buffer)?;
                    before = span.end();
                }
                if sum(&mut hash).as_ref() != theirs {
                    return Err(invalid(format!("the copy differs from the volume before byte {before}")));
                }
                spans.extend(span.take());
                if kind == END {
                    if !parts {
                        leftovers.check(device, size_bytes, &mut buffer)?;
                    }
                    return Ok((received, spans));
                }
            }
            (WRITE | DISCARD, Some(_)) => {
                return Err(invalid("a comparison is to change nothing, and the stream does"));
            }
            _ => return Err(invalid("a pass is to bring blocks, and the stream compares")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const KIB: u64 = 1024;

    /// The output of thin_delta 1.3.2 for two snapshots of a volume, in a pool with blocks of 64
    /// KiB.
    const DELTA: &str = r#"<superblock uuid="" time="2" transaction="3" data_block_size="128" nr_data_blocks="0">
  <diff left="2" right="3">
    <different begin="0" length="1"/>
    <same begin="1" length="3"/>
    <different begin="4" length="1"/>
    <right_only begin="5" length="2"/>
    <same begin="125" length="2"/>
    <left_only begin="193" length="63"/>
    <same begin="256" length="1"/>
    <left_only begin="257" length="95"/>
    <left_only begin="3199" length="1"/>
  </diff>
</superblock>"#;

    /// The output of thin_dump 1.3.2 for one device of the same pool.
    const DUMP: &str = r#"<superblock uuid="" time="2" transaction="3" version="2" data_block_size="128" nr_data_blocks="0">
  <device dev_id="3" mapped_blocks="163" transaction="2" creation_time="2" snap_time="2">
    <single_mapping origin_block="0" data_block="242" time="1"/>
    <range_mapping origin_begin="1" data_begin="69" length="3" time="0"/>
    <single_mapping origin_block="4" data_block="327" time="1"/>
    <range_mapping origin_begin="160" data_begin="243" length="33" time="1"/>
  </device>
</superblock>"#;

    fn write(offset: u64, length: u64) -> Change {
        Change::Write(Range { offset, length })
    }

    fn discard(offset: u64, length: u64) -> Change {
        Change::Discard(Range { offset, length })
    }

    #[test]
    fn difference_of_two_snapshots_is_what_the_copy_is_to_write_and_to_let_go() {
        let changes = read_changes(DELTA.as_bytes(), 200 << 20).unwrap();
        let block = 64 * KIB;
        let expected = [
            write(0, block),
            // A `different` range and a `right_only` range that are adjacent become one range.
            write(4 * block, 3 * block),
            discard(193 * block, 63 * block),
            discard(257 * block, 95 * block),
            discard(3199 * block, block),
        ];
        assert_eq!(changes, expected);
    }

    #[test]
    fn everything_a_volume_has_mapped_is_to_be_written() {
        let changes = read_changes(DUMP.as_bytes(), 200 << 20).unwrap();
        let block = 64 * KIB;
        // Blocks that are adjacent in the volume become one range, wherever the pool stores them.
        assert_eq!(changes, [write(0, 5 * block), write(160 * block, 33 * block)]);
        assert_eq!(
            written(&changes),
            [Range { offset: 0, length: 5 * block }, Range { offset: 160 * block, length: 33 * block }]
        );
    }

    #[test]
    fn nothing_past_the_end_of_the_volume_is_of_the_volume() {
        let block = 64 * KIB;
        // The volume ends in the middle of block 4, so it also ends before block 160.
        let changes = read_changes(DUMP.as_bytes(), 4 * block + 512).unwrap();
        assert_eq!(changes, [write(0, 4 * block + 512)]);
    }

    #[test]
    fn output_that_is_not_of_these_programs_is_an_error() {
        let kind = |text: &str| read_changes(text.as_bytes(), 1 << 30).unwrap_err().kind();
        assert_eq!(kind(""), io::ErrorKind::InvalidData);
        assert_eq!(kind("no current metadata snap\n"), io::ErrorKind::InvalidData);
        assert_eq!(kind(r#"<different begin="0" length="1"/>"#), io::ErrorKind::InvalidData, "no size of a block");
        let head = r#"<superblock data_block_size="128">"#;
        assert_eq!(kind(&format!("{head}\n<different begin=\"x\" length=\"1\"/>")), io::ErrorKind::InvalidData);
        assert_eq!(kind(&format!("{head}\n<different length=\"1\"/>")), io::ErrorKind::InvalidData);
        let unordered = format!("{head}\n<different begin=\"4\" length=\"2\"/>\n<left_only begin=\"5\" length=\"1\"/>");
        assert_eq!(kind(&unordered), io::ErrorKind::InvalidData);
        // A volume that has nothing mapped is not an error.
        assert_eq!(read_changes(format!("{head}\n</superblock>").as_bytes(), 1 << 30).unwrap(), []);
    }

    #[test]
    fn volume_of_too_many_ranges_is_sent_whole_from_where_they_no_longer_fit() {
        let mut text = String::from("<superblock data_block_size=\"128\">\n");
        let ranges = MOST_CHANGES as u64 + 10;
        for i in 0..ranges {
            text.push_str(&format!("<different begin=\"{}\" length=\"1\"/>\n", i * 2));
        }
        let size = ranges * 2 * 64 * KIB;
        let changes = read_changes(text.as_bytes(), size).unwrap();
        assert_eq!(changes.len(), MOST_CHANGES + 1);
        let offset = MOST_CHANGES as u64 * 2 * 64 * KIB;
        assert_eq!(changes.last(), Some(&write(offset, size - offset)), "the rest of the volume as it is");
    }

    /// Creates a file of `size` bytes that is used as a device. Every byte of it is `fill`.
    fn device(test: &str, size: u64, fill: u8) -> (PathBuf, File) {
        let path = std::env::temp_dir().join(format!("local-path-csi-blocks-{}-{test}", std::process::id()));
        std::fs::write(&path, vec![fill; size as usize]).unwrap();
        let file = std::fs::OpenOptions::new().read(true).write(true).open(&path).unwrap();
        (path, file)
    }

    /// Returns bytes that are different at different offsets.
    fn pattern(offset: u64, length: usize) -> Vec<u8> {
        (0..length as u64).map(|i| (((offset + i) * 2654435761) >> 7) as u8).collect()
    }

    const SIZE: u64 = 4 << 20;

    #[test]
    fn pass_brings_the_copy_to_what_the_snapshot_has() {
        let (source_path, source) = device("pass-source", SIZE, 0);
        let (copy_path, copy) = device("pass-copy", SIZE, 0xaa);
        // The snapshot has data in two places and nothing elsewhere. The first place is longer than
        // a piece.
        let (first, second) = (Range { offset: 0, length: 3 * 512 * KIB }, Range { offset: 3 << 20, length: 4096 });
        for range in [first, second] {
            source.write_all_at(&pattern(range.offset, range.length as usize), range.offset).unwrap();
        }
        // The range between them is discarded. It starts at a page boundary and ends 512 bytes
        // before one, so its last page is discarded only in part.
        let gone = Range { offset: first.end(), length: second.offset - first.end() - 512 };
        let changes = [Change::Write(first), Change::Discard(gone), Change::Write(second)];
        let mut stream = Vec::new();
        assert_eq!(send(&source, &changes, &Asked::default(), &mut stream).unwrap(), first.length + second.length);
        let received = receive(&mut stream.as_slice(), &copy, SIZE, None).unwrap();
        assert_eq!(
            received,
            Received { written_bytes: first.length + second.length, discarded_bytes: gone.length, compared_bytes: 0 }
        );

        let (has, wanted) = (std::fs::read(&copy_path).unwrap(), std::fs::read(&source_path).unwrap());
        let until = gone.end() as usize;
        assert!(has[..until] == wanted[..until], "what was sent and what was let go");
        assert!(
            has[until..until + 512].iter().all(|byte| *byte == 0xaa),
            "what the stream did not name is not touched"
        );
        assert!(
            has[second.offset as usize..second.end() as usize] == wanted[second.offset as usize..second.end() as usize]
        );
        assert!(has[second.end() as usize..].iter().all(|byte| *byte == 0xaa));
        for path in [source_path, copy_path] {
            std::fs::remove_file(path).unwrap();
        }
    }

    #[test]
    fn stream_that_is_not_whole_or_not_in_order_is_refused() {
        let (source_path, source) = device("broken-source", SIZE, 7);
        let (copy_path, copy) = device("broken-copy", SIZE, 0);
        let changes = [write(0, 8192), write(1 << 20, 4096)];
        let mut stream = Vec::new();
        send(&source, &changes, &Asked::default(), &mut stream).unwrap();
        let apply = |stream: &[u8], size: u64| receive(&mut &stream[..], &copy, size, None).map_err(|e| e.kind());

        // The stream is cut short: its end did not arrive.
        assert_eq!(apply(&stream[..stream.len() - 1], SIZE), Err(io::ErrorKind::UnexpectedEof));
        assert_eq!(apply(&stream[..17 + 8192], SIZE), Err(io::ErrorKind::UnexpectedEof));
        // One byte of the data changed on the way. The hash of the bytes that are read back
        // differs.
        let mut changed = stream.clone();
        changed[17 + 100] ^= 1;
        assert_eq!(apply(&changed, SIZE), Err(io::ErrorKind::InvalidData));
        // A range that ends after the end of the copy, and ranges whose offsets go backwards.
        assert_eq!(apply(&stream, 1 << 20), Err(io::ErrorKind::InvalidData));
        let mut backwards = Vec::new();
        send(&source, &[write(1 << 20, 4096), write(0, 4096)], &Asked::default(), &mut backwards).unwrap();
        assert_eq!(apply(&backwards, SIZE), Err(io::ErrorKind::InvalidData));
        // A record of an unknown kind.
        let mut unknown = stream.clone();
        unknown[0] = 9;
        assert_eq!(apply(&unknown, SIZE), Err(io::ErrorKind::InvalidData));
        // A comparison where a pass is expected, and a pass where a comparison is expected.
        let mut comparison = Vec::new();
        send(&source, &changes, &Asked { compare: true, ..Default::default() }, &mut comparison).unwrap();
        assert_eq!(apply(&comparison, SIZE), Err(io::ErrorKind::InvalidData));
        let compared = receive(&mut stream.as_slice(), &copy, SIZE, Some(&[])).map_err(|e| e.kind());
        assert_eq!(compared, Err(io::ErrorKind::InvalidData));
        assert_eq!(apply(&stream, SIZE).map(|received| received.written_bytes), Ok(8192 + 4096));
        for path in [source_path, copy_path] {
            std::fs::remove_file(path).unwrap();
        }
    }

    #[test]
    fn comparison_finds_a_block_that_differs_and_one_the_volume_does_not_have() {
        let (source_path, source) = device("compare-source", SIZE, 0);
        let (copy_path, copy) = device("compare-copy", SIZE, 0);
        let ranges = [Range { offset: 0, length: 2 << 20 }, Range { offset: 3 << 20, length: 64 * KIB }];
        for range in ranges {
            let bytes = pattern(range.offset, range.length as usize);
            source.write_all_at(&bytes, range.offset).unwrap();
            copy.write_all_at(&bytes, range.offset).unwrap();
        }
        let changes: Vec<Change> = ranges.iter().copied().map(Change::Write).collect();
        let mut stream = Vec::new();
        send(&source, &changes, &Asked { compare: true, ..Default::default() }, &mut stream).unwrap();
        assert!(stream.len() < 200, "nothing of the volume is sent: {} bytes", stream.len());
        // The ranges that the pool of the copy has mapped. Its blocks are larger than the blocks of
        // the pool of the volume.
        let mapped = [Range { offset: 0, length: 2 << 20 }, Range { offset: 3 << 20, length: 256 * KIB }];
        let compare = || receive(&mut stream.as_slice(), &copy, SIZE, Some(&mapped));
        assert_eq!(compare().unwrap(), Received { compared_bytes: (2 << 20) + 64 * KIB, ..Default::default() });

        // One byte of the copy changes.
        copy.write_all_at(&[0xff], 1 << 20).unwrap();
        let error = compare().unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(error.to_string().contains("differs"), "{error}");
        copy.write_all_at(&pattern(1 << 20, 1), 1 << 20).unwrap();
        compare().unwrap();

        // The copy has data where the volume has none: after the last range of the volume, but
        // inside a range that the pool of the copy has mapped.
        let stray = (3 << 20) + 100 * KIB;
        copy.write_all_at(&[1], stray).unwrap();
        let error = compare().unwrap_err();
        assert!(error.to_string().contains(&format!("byte {stray}")), "{error}");
        // Nothing is read outside the ranges that the pool has mapped, because nothing is stored
        // there.
        let unmapped = [Range { offset: 0, length: 2 << 20 }, Range { offset: 3 << 20, length: 64 * KIB }];
        receive(&mut stream.as_slice(), &copy, SIZE, Some(&unmapped)).unwrap();
        for path in [source_path, copy_path] {
            std::fs::remove_file(path).unwrap();
        }
    }

    #[test]
    fn stream_is_checked_in_the_middle_of_a_long_range() {
        let size = SEGMENT + (2 << 20);
        let (source_path, source) = device("long-source", size, 3);
        let (copy_path, copy) = device("long-copy", size, 0);
        let mut stream = Vec::new();
        send(&source, &[write(0, size)], &Asked::default(), &mut stream).unwrap();
        let checks = stream.len() as u64 - size - (size / PIECE as u64) * 17;
        assert_eq!(checks, 2 * (17 + 32), "one check after the first segment, and the end");
        assert_eq!(receive(&mut stream.as_slice(), &copy, size, None).unwrap().written_bytes, size);
        assert!(std::fs::read(&copy_path).unwrap().iter().all(|byte| *byte == 3));
        for path in [source_path, copy_path] {
            std::fs::remove_file(path).unwrap();
        }
    }

    #[test]
    fn stream_is_held_back_to_its_limit() {
        let (source_path, source) = device("paced-source", SIZE, 1);
        let started = Instant::now();
        let asked = Asked { limit_kib: 8 * KIB, ..Default::default() };
        send(&source, &[write(0, SIZE)], &asked, &mut io::sink()).unwrap();
        // 4 MiB at 8 MiB per second.
        assert!(started.elapsed() >= Duration::from_millis(450), "{:?}", started.elapsed());
        std::fs::remove_file(source_path).unwrap();
    }

    /// Builds a stream with two checks over a device of 8 MiB, in a cheap way. `DISCARD` records
    /// fill the first segment, and the write `first` ends it. The write `second` is all of the
    /// second segment, which ends the stream. Returns the stream and the positions of the data of
    /// the two writes in it.
    fn two_checks(source: &File) -> (Vec<u8>, usize, usize) {
        let (first, second) = (Range { offset: 5 << 20, length: 8192 }, Range { offset: 6 << 20, length: 8192 });
        // As many `DISCARD` records as count for one segment.
        let gone = (SEGMENT / WEIGHT) as usize;
        let mut changes: Vec<Change> = (0..gone as u64).map(|i| discard(i * 4096, 512)).collect();
        changes.extend([Change::Write(first), Change::Write(second)]);
        let mut stream = Vec::new();
        send(source, &changes, &Asked::default(), &mut stream).unwrap();
        let first_at = (gone + 1) * 17;
        let second_at = first_at + first.length as usize + (17 + 32) + 17;
        assert_eq!(stream.len(), second_at + second.length as usize + 17 + 32, "two checks, the end being one");
        (stream, first_at, second_at)
    }

    #[test]
    fn pass_is_not_done_before_the_last_of_what_it_wrote_is_read_back() {
        let (source_path, source) = device("last-source", 8 << 20, 5);
        let (copy_path, copy) = device("last-copy", 8 << 20, 0xaa);
        let (stream, _, second_at) = two_checks(&source);
        // One byte of the last write changes on the way. The stream is complete, so only the check
        // after its end finds the wrong data.
        let mut changed = stream.clone();
        changed[second_at + 100] ^= 1;
        let error = receive(&mut changed.as_slice(), &copy, 8 << 20, None).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(error.to_string().contains("is not what was sent"), "{error}");

        let received = receive(&mut stream.as_slice(), &copy, 8 << 20, None).unwrap();
        assert_eq!(received.written_bytes, 2 * 8192);
        let has = std::fs::read(&copy_path).unwrap();
        assert!(has[..512].iter().all(|byte| *byte == 0), "what was let go");
        assert!(has[512..4096].iter().all(|byte| *byte == 0xaa), "what the stream did not name");
        assert!(has[5 << 20..(5 << 20) + 8192].iter().all(|byte| *byte == 5));
        assert!(has[6 << 20..(6 << 20) + 8192].iter().all(|byte| *byte == 5));
        for path in [source_path, copy_path] {
            std::fs::remove_file(path).unwrap();
        }
    }

    #[test]
    fn check_that_failed_is_told_when_the_stream_was_cut_after_it() {
        let (source_path, source) = device("early-source", 8 << 20, 5);
        let (copy_path, copy) = device("early-copy", 8 << 20, 0);
        let (mut stream, first_at, second_at) = two_checks(&source);
        // The data that the first check covers is not what was sent, and the stream is cut in the
        // middle of the data after that check. The error must say that the copy is not equal to
        // what the sender has: this says more than that the stream was cut short.
        stream[first_at + 100] ^= 1;
        let cut = &stream[..second_at + 100];
        let error = receive(&mut &cut[..], &copy, 8 << 20, None).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData, "{error}");
        // The stream is cut short and the data that arrived is correct: the error is about the
        // stream.
        stream[first_at + 100] ^= 1;
        let cut = &stream[..second_at + 100];
        let error = receive(&mut &cut[..], &copy, 8 << 20, None).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof, "{error}");
        for path in [source_path, copy_path] {
            std::fs::remove_file(path).unwrap();
        }
    }

    const MIB: u64 = 1 << 20;

    /// Creates a volume of 80 MiB in which every MiB has its own byte value. Returns it with the
    /// changes that a pass sends for it: as many ranges to discard as count for one segment, and 66
    /// MiB to write, starting at the offset 8 MiB.
    fn volume(test: &str) -> (PathBuf, File, Vec<Change>) {
        let (path, source) = device(test, 80 * MIB, 0);
        let pattern: Vec<u8> = (0..80 * MIB).map(|byte| (byte / MIB) as u8 + 1).collect();
        std::fs::write(&path, pattern).unwrap();
        let mut changes: Vec<Change> = (0..SEGMENT / WEIGHT).map(|i| discard(i * 4096, 512)).collect();
        changes.push(write(8 * MIB, 66 * MIB));
        (path, source, changes)
    }

    /// Finds the chunks of a part in its stream. For every chunk it returns the position in the
    /// stream, from the `SPAN` to the end of the `CHECK`, and the range of the chunk.
    fn chunks_of(stream: &[u8]) -> Vec<(std::ops::Range<usize>, Range)> {
        let (mut chunks, mut at, mut started) = (Vec::new(), 0usize, None);
        while at < stream.len() {
            let range = Range {
                offset: u64::from_be_bytes(stream[at + 1..at + 9].try_into().unwrap()),
                length: u64::from_be_bytes(stream[at + 9..at + 17].try_into().unwrap()),
            };
            let kind = stream[at];
            match kind {
                SPAN => started = Some((at, range)),
                CHECK => {
                    let (from, span) = started.take().unwrap();
                    chunks.push((from..at + 17 + 32, span));
                }
                _ => {}
            }
            at += 17 + if matches!(kind, WRITE | CHECK | END) { range.length as usize } else { 0 };
        }
        chunks
    }

    #[test]
    fn queue_cuts_a_volume_into_chunks_that_follow_each_other() {
        let changes = vec![discard(0, 4096), write(MIB, 150 * MIB), discard(152 * MIB, 4096)];
        let queue = Queue::new(&changes, 200 * MIB, false);
        let chunks: Vec<Chunk> = std::iter::from_fn(|| queue.next()).collect();
        assert_eq!(queue.chunks(), chunks.len());
        // 150 MiB do not fit into two segments.
        assert_eq!(chunks.len(), 3);
        // The chunks go from the first byte of the volume to its last. Each starts where the
        // previous ended.
        assert_eq!(chunks[0].range.offset, 0);
        assert_eq!(chunks[2].range.end(), 200 * MIB);
        assert!(chunks.windows(2).all(|pair| pair[0].range.end() == pair[1].range.offset));
        let mut brought: Vec<Change> = Vec::new();
        for chunk in &chunks {
            let data: u64 = written(&chunk.changes).iter().map(|range| range.length).sum();
            assert!(data <= SEGMENT, "{data} bytes in one chunk");
            for change in &chunk.changes {
                let range = change.range();
                assert!(chunk.range.offset <= range.offset && range.end() <= chunk.range.end(), "{change:?}");
                // Join again the writes that were split between two chunks.
                match (brought.last_mut(), change) {
                    (Some(Change::Write(last)), Change::Write(range)) if last.end() == range.offset => {
                        last.length += range.length
                    }
                    _ => brought.push(*change),
                }
            }
        }
        assert_eq!(brought, changes);

        // A volume with nothing to send is one chunk without changes, so the volume is still
        // covered.
        let queue = Queue::new(&[], 200 * MIB, false);
        assert_eq!(queue.next(), Some(Chunk { range: Range { offset: 0, length: 200 * MIB }, changes: vec![] }));
        assert_eq!(queue.next(), None);

        // A comparison discards nothing.
        let queue = Queue::new(&changes, 200 * MIB, true);
        let compared: Vec<Change> = std::iter::from_fn(|| queue.next()).flat_map(|chunk| chunk.changes).collect();
        assert!(compared.iter().all(|change| matches!(change, Change::Write(_))), "{compared:?}");
        assert_eq!(compared.iter().map(|change| change.range().length).sum::<u64>(), 150 * MIB);
    }

    #[test]
    fn ranges_cover_a_volume_only_without_a_gap_and_without_an_overlap() {
        let span = |offset, length| Range { offset, length };
        assert!(covers(&[span(4, 6), span(0, 4)], 10));
        assert!(covers(&[], 0));
        assert!(!covers(&[], 10));
        assert!(!covers(&[span(0, 4), span(5, 5)], 10), "a gap");
        assert!(!covers(&[span(0, 6), span(4, 6)], 10), "an overlap");
        assert!(!covers(&[span(0, 4), span(0, 4), span(4, 6)], 10), "a chunk twice");
        assert!(!covers(&[span(1, 9)], 10), "not from the first byte");
        assert!(!covers(&[span(0, 9)], 10), "not to the last byte");
        assert!(!covers(&[span(0, 11)], 10), "past the volume");
    }

    #[test]
    fn pass_in_parts_brings_what_the_volume_holds_and_is_whole_only_with_every_chunk() {
        let (source_path, source, changes) = volume("parts-source");
        let (copy_path, copy) = device("parts-copy", 80 * MIB, 0xaa);
        // Three parts take chunks from one queue at the same time.
        let queue = Queue::new(&changes, 80 * MIB, false);
        assert_eq!(queue.chunks(), 3);
        let streams: Vec<Vec<u8>> = std::thread::scope(|threads| {
            let sending: Vec<_> = (0..3)
                .map(|_| {
                    threads.spawn(|| {
                        let mut stream = Vec::new();
                        send_part(&source, &queue, false, 0, &mut stream).unwrap();
                        stream
                    })
                })
                .collect();
            sending.into_iter().map(|part| part.join().unwrap()).collect()
        });
        let received: Vec<(Received, Vec<Range>)> = std::thread::scope(|threads| {
            let copy = &copy;
            let receiving: Vec<_> = streams
                .iter()
                .map(|stream| {
                    threads.spawn(move || receive_part(&mut stream.as_slice(), copy, 80 * MIB, None).unwrap())
                })
                .collect();
            receiving.into_iter().map(|part| part.join().unwrap()).collect()
        });
        let spans: Vec<Range> = received.iter().flat_map(|(_, spans)| spans.clone()).collect();
        assert_eq!(spans.len(), 3);
        assert!(covers(&spans, 80 * MIB), "{spans:?}");
        assert_eq!(received.iter().map(|(received, _)| received.written_bytes).sum::<u64>(), 66 * MIB);
        assert_eq!(received.iter().map(|(received, _)| received.discarded_bytes).sum::<u64>(), 1024 * 512);

        let has = std::fs::read(&copy_path).unwrap();
        let expected = |byte: usize| match byte as u64 {
            at if (8 * MIB..74 * MIB).contains(&at) => (at / MIB) as u8 + 1,
            at if at < 1024 * 4096 && at % 4096 < 512 => 0,
            _ => 0xaa,
        };
        let wrong = has.iter().enumerate().find(|(byte, has)| **has != expected(*byte));
        assert_eq!(wrong, None, "the first byte that is not what the pass brings");

        // A pass that lost a chunk on the way: every part of it ends without an error, but the
        // ranges do not cover the volume.
        let whole: Vec<u8> = {
            let queue = Queue::new(&changes, 80 * MIB, false);
            let mut stream = Vec::new();
            send_part(&source, &queue, false, 0, &mut stream).unwrap();
            stream
        };
        let chunks = chunks_of(&whole);
        assert_eq!(chunks.len(), 3);
        let mut without = whole.clone();
        without.drain(chunks[1].0.clone());
        let (_, spans) = receive_part(&mut without.as_slice(), &copy, 80 * MIB, None).unwrap();
        assert_eq!(spans, vec![chunks[0].1, chunks[2].1]);
        assert!(!covers(&spans, 80 * MIB));
        for path in [source_path, copy_path] {
            std::fs::remove_file(path).unwrap();
        }
    }

    #[test]
    fn part_that_is_not_what_was_sent_or_not_inside_its_chunks_is_refused() {
        let (source_path, source, changes) = volume("refused-source");
        let (copy_path, copy) = device("refused-copy", 80 * MIB, 0xaa);
        let queue = Queue::new(&changes, 80 * MIB, false);
        let mut stream = Vec::new();
        send_part(&source, &queue, false, 0, &mut stream).unwrap();
        let chunks = chunks_of(&stream);
        let receive_changed = |change: &dyn Fn(&mut Vec<u8>)| {
            let mut changed = stream.clone();
            change(&mut changed);
            receive_part(&mut changed.as_slice(), &copy, 80 * MIB, None).unwrap_err()
        };
        let last = chunks[2].0.start;

        // One byte of the last chunk changes on the way.
        let error = receive_changed(&|stream| stream[last + 17 + 17 + 100] ^= 1);
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(error.to_string().contains("is not what was sent"), "{error}");
        // A chunk whose `SPAN` names a longer range than the sender gave it.
        let error = receive_changed(&|stream| stream[chunks[0].0.start + 16] ^= 1);
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(error.to_string().contains("is not what was sent"), "{error}");
        // A chunk whose `SPAN` names a shorter range than its records need.
        let error = receive_changed(&|stream| {
            stream[last + 9..last + 17].copy_from_slice(&MIB.to_be_bytes());
        });
        assert!(error.to_string().contains("out of place"), "{error}");
        // A chunk that starts before the previous chunk has ended.
        let error = receive_changed(&|stream| {
            stream[last + 1..last + 9].copy_from_slice(&0u64.to_be_bytes());
        });
        assert!(error.to_string().contains("out of place"), "{error}");
        // A stream that is cut before its end.
        let error = receive_changed(&|stream| stream.truncate(stream.len() - 17 - 32));
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
        // A chunk without its `CHECK`.
        let error = receive_changed(&|stream| {
            stream.drain(chunks[2].0.end - 17 - 32..chunks[2].0.end);
        });
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);

        // A part is not accepted as a whole stream, and a whole stream is not accepted as a part.
        let error = receive(&mut stream.as_slice(), &copy, 80 * MIB, None).unwrap_err();
        assert!(error.to_string().contains("unknown kind"), "{error}");
        let mut plain = Vec::new();
        send(&source, &changes, &Asked::default(), &mut plain).unwrap();
        let error = receive_part(&mut plain.as_slice(), &copy, 80 * MIB, None).unwrap_err();
        assert!(error.to_string().contains("out of place"), "{error}");
        for path in [source_path, copy_path] {
            std::fs::remove_file(path).unwrap();
        }
    }

    #[test]
    fn comparison_in_parts_finds_what_differs_and_what_the_volume_does_not_have() {
        let (source_path, source, changes) = volume("compared-source");
        let (copy_path, copy) = device("compared-copy", 80 * MIB, 0);
        std::fs::write(&copy_path, std::fs::read(&source_path).unwrap()).unwrap();
        let compare = |mapped: &[Range]| {
            let queue = Queue::new(&changes, 80 * MIB, true);
            let mut stream = Vec::new();
            send_part(&source, &queue, true, 0, &mut stream).unwrap();
            assert!(stream.len() < 64 * 1024, "nothing of the volume crosses the network");
            receive_part(&mut stream.as_slice(), &copy, 80 * MIB, Some(mapped))
        };
        let has = Range { offset: 8 * MIB, length: 66 * MIB };

        let (received, spans) = compare(&[has]).unwrap();
        assert_eq!(received.compared_bytes, 66 * MIB);
        assert!(covers(&spans, 80 * MIB), "{spans:?}");

        // The copy has mapped blocks where the volume has none: before the range that is compared,
        // and after it, in the last chunk. These blocks have the pattern of the test, which is not
        // zeros.
        let error = compare(&[Range { offset: 6 * MIB, length: MIB }, has]).unwrap_err();
        assert!(error.to_string().contains(&format!("holds data at byte {}", 6 * MIB)), "{error}");
        let error = compare(&[has, Range { offset: 76 * MIB, length: MIB }]).unwrap_err();
        assert!(error.to_string().contains(&format!("holds data at byte {}", 76 * MIB)), "{error}");

        // One byte of the copy differs.
        let mut changed = std::fs::read(&copy_path).unwrap();
        changed[(70 * MIB) as usize] ^= 1;
        std::fs::write(&copy_path, &changed).unwrap();
        let error = compare(&[has]).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(error.to_string().contains("differs from the volume"), "{error}");

        // The bytes that a copy has after the end of its volume are checked separately.
        assert!(holds_nothing(&copy, &[has], Range { offset: 78 * MIB, length: 2 * MIB }).is_ok());
        let mapped = [has, Range { offset: 79 * MIB, length: MIB }];
        let error = holds_nothing(&copy, &mapped, Range { offset: 78 * MIB, length: 2 * MIB }).unwrap_err();
        assert!(error.to_string().contains(&format!("holds data at byte {}", 79 * MIB)), "{error}");
        for path in [source_path, copy_path] {
            std::fs::remove_file(path).unwrap();
        }
    }
}
