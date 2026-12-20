//! A volume that is a block device, on its way to another node.
//!
//! Such a volume travels as the blocks its copy lacks, not as files. The node that holds it
//! makes a snapshot, learns from the pool which blocks of the snapshot the copy does not have,
//! and sends those; the node that receives writes them into its copy. The pool of each node is
//! behind [`Volumes`]; what is here is the stream between the two, and reading and writing the
//! devices.
//!
//! The stream is a list of records in the order of their offsets:
//!
//! ```text
//! WRITE   offset length <length bytes>    the copy gets these bytes
//! DISCARD offset length                   the copy lets the range go: it reads as zeros
//! SAME    offset length                   the copy has to hold what the volume holds there
//! CHECK   0      32     <SHA-256>         of every record since the last one, with the bytes
//! END     0      32     <SHA-256>         the last CHECK, and nothing follows
//! ```
//!
//! The receiving node does not believe that what it wrote is what it was sent: at every `CHECK` it
//! flushes, reads the ranges back from the device and compares the hash with the one of the
//! sender. A pass sends `WRITE` and `DISCARD`. A comparison sends `SAME` for everything the
//! snapshot has: both nodes read, and nothing but hashes crosses the network.
//!
//! A pass may also travel in parts, over several connections at once. The node that holds the
//! volume then cuts what it sends into chunks that follow each other and cover the volume, a
//! [`Queue`], and every connection takes the next chunk as long as there is one:
//!
//! ```text
//! SPAN    offset length                   a chunk starts: records up to the next CHECK are
//!                                         inside this range, and it is hashed with them
//! ```
//!
//! Every chunk ends with its `CHECK`, and the `END` of a part has nothing left to cover. The
//! node that receives puts the ranges of the chunks it has checked together: a pass is whole
//! when they cover the volume.
//!
//! Everything here waits for a disk or for the other node.

use std::collections::VecDeque;
use std::fs::File;
use std::io::{self, BufRead, Read, Write};
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, mpsc};
use std::time::{Duration, Instant};

use ring::digest;

/// The most a `WRITE` or a `SAME` carries, and what is read from a device and written to it at
/// once.
pub const PIECE: usize = 1 << 20;

/// Bytes of the volume between two `CHECK`s. The receiving node remembers the ranges of that many
/// bytes, and that much is lost when a check fails.
const SEGMENT: u64 = 64 << 20;

/// What a record that carries no bytes counts for between two `CHECK`s: the receiving node
/// remembers it as well.
const WEIGHT: u64 = 64 << 10;

/// Memory for direct I/O starts at a multiple of this, and a page of zeros is this large.
const PAGE: usize = 4096;

/// The most ranges a pass keeps in memory. A volume whose blocks alternate between changed and
/// not changed has one per block: past this many the rest of the volume is sent as it is.
const MOST_CHANGES: usize = 1 << 20;

const SECTOR: u64 = 512;

const WRITE: u8 = 1;
const DISCARD: u8 = 2;
const SAME: u8 = 3;
const CHECK: u8 = 4;
const END: u8 = 5;
const SPAN: u8 = 6;

/// Bytes of a volume, from `offset` on.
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

/// What a copy lacks of a snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Change {
    /// The snapshot has other bytes there, or the copy has none.
    Write(Range),
    /// The snapshot has nothing there, and the copy has.
    Discard(Range),
}

impl Change {
    fn range(&self) -> Range {
        match self {
            Change::Write(range) | Change::Discard(range) => *range,
        }
    }
}

/// What the receiving node asks for.
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Asked {
    /// The snapshot the copy equals, when it equals one: its uuid.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub have: Option<String>,
    /// Compare the copy with the snapshot `have` instead of bringing it up to a new one.
    #[serde(default)]
    pub compare: bool,
    /// KiB per second the stream may take of the network; zero is no limit.
    #[serde(default)]
    pub limit_kib: u64,
}

/// What the node that holds the volume says of the stream that follows.
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Described {
    /// The snapshot the copy equals once the stream is applied: its uuid.
    pub token: String,
    /// The snapshot the stream starts from: `have` of the request, or none when the stream has
    /// everything of the volume and the copy has to be empty before it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base: Option<String>,
    /// The size of the volume.
    pub size_bytes: u64,
}

/// A snapshot that is ready to be sent, and what the copy lacks of it.
pub struct Pass {
    pub described: Described,
    /// The device of the snapshot.
    pub device: PathBuf,
    /// In the order of their offsets, none overlapping another.
    pub changes: Vec<Change>,
}

/// A copy that is ready to be compared: its device, its size, and what the pool has mapped for it.
pub struct Copy {
    pub device: PathBuf,
    pub size_bytes: u64,
    pub mapped: Vec<Range>,
}

/// A pool whose volumes travel as blocks: what the stream needs of it on both nodes.
pub trait Volumes: Send + Sync {
    /// On the node that holds the volume: makes a snapshot of it and says what a copy that
    /// equals the snapshot `have` lacks of it. Keeps the snapshot `have` and removes every other
    /// snapshot of the volume. With `at_rest` the volume must not be mounted for a pod, and the
    /// error says where it is.
    fn snapshot(&self, volume: &str, have: Option<&str>, at_rest: bool) -> io::Result<Pass>;

    /// On the node that holds the volume: the snapshot `token` and everything it has, for a
    /// comparison. Makes and removes nothing.
    fn kept(&self, volume: &str, token: &str) -> io::Result<Pass>;

    /// Puts the snapshots of the volume to rest after a stream: they are read no more.
    fn rest(&self, volume: &str);

    /// The volumes of the pool that have snapshots.
    fn snapshotted(&self) -> io::Result<Vec<String>>;

    /// Removes the snapshots of the volume. Safe to repeat.
    fn forget(&self, volume: &str) -> io::Result<()>;

    /// On the receiving node: the snapshot the copy of the volume equals, when there is a copy
    /// and it equals one.
    fn base(&self, volume: &str) -> io::Result<Option<String>>;

    /// Opens the copy for the pass `pass` and returns its device: at least `size_bytes` large,
    /// empty when `whole`, and equal to no snapshot until [`Volumes::confirm`] says so. `pass`
    /// is a name no other pass of this node has while this one may still run: whoever opens
    /// the copy next takes it over.
    fn open(&self, volume: &str, size_bytes: u64, whole: bool, pass: &str) -> io::Result<PathBuf>;

    /// Records that the copy equals the snapshot `token`, for the pass `pass` that opened it.
    /// Refused when another pass has opened the copy since: a pass that was stopped may get
    /// here late, and what it wrote is no longer all that the copy holds.
    fn confirm(&self, volume: &str, token: &str, pass: &str) -> io::Result<()>;

    /// Mounts the filesystem `filesystem` of the copy once, read-only and without a write to its
    /// device, and remembers that it mounts. Returns what the kernel of this node said when it
    /// refused the filesystem. A copy that equals no snapshot, or that has mounted before, is
    /// left alone.
    fn try_mount(&self, volume: &str, filesystem: &str) -> io::Result<Option<io::Error>>;

    /// The copy as it is, for a comparison.
    fn copy(&self, volume: &str) -> io::Result<Copy>;
}

fn invalid(what: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what.into())
}

/// The value of attribute `name` of an element written on one line.
fn attribute<'a>(line: &'a str, name: &str) -> Option<&'a str> {
    // With the space before it: `begin` is not the end of `origin_begin`.
    let start = line.find(&format!(" {name}=\""))? + name.len() + 3;
    let length = line[start..].find('"')?;
    Some(&line[start..start + length])
}

/// Reads what `thin_delta` says of two thin volumes, or `thin_dump` of one, into what a copy
/// lacks of the second, or of the only one: its `different` and `right_only` ranges and every
/// mapping are to be written, its `left_only` ranges are to be let go. `size_bytes` is the size
/// of the volume: nothing past it is of the volume.
///
/// The output is read line by line, as these programs write it: one element in a line.
pub fn read_changes(output: impl BufRead, size_bytes: u64) -> io::Result<Vec<Change>> {
    let mut changes: Vec<Change> = Vec::new();
    let mut block: Option<u64> = None;
    // Past the limit: the rest of the volume is one range, and nothing more is kept.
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
        // The last block of a pool may reach past the end of a volume.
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

/// The ranges `changes` has to write: what a volume has mapped, when `changes` are all of it.
pub fn written(changes: &[Change]) -> Vec<Range> {
    let range = |change: &Change| match change {
        Change::Write(range) => Some(*range),
        Change::Discard(_) => None,
    };
    changes.iter().filter_map(range).collect()
}

/// Opens a device for direct I/O: a volume is larger than the memory of its node, and what is
/// read of it and written to it must not push out what the node keeps in its cache.
pub fn open(device: &Path, write: bool) -> io::Result<File> {
    let opened = std::fs::OpenOptions::new().read(true).write(write).custom_flags(libc::O_DIRECT).open(device);
    opened.map_err(|e| io::Error::new(e.kind(), format!("cannot open {}: {e}", device.display())))
}

/// Memory for one piece, where direct I/O wants it.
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

/// The hash of what was hashed so far, and a new start.
fn sum(hash: &mut digest::Context) -> digest::Digest {
    std::mem::replace(hash, hasher()).finish()
}

/// Holds the stream back to `kib` KiB per second.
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

/// What sends the records of a stream: reads the device, hashes what it sends and holds the
/// stream back.
struct Sender<'a, W: Write> {
    device: &'a File,
    to: &'a mut W,
    compare: bool,
    buffer: Buffer,
    hash: digest::Context,
    pace: Pace,
    /// Bytes of the volume read so far.
    read: u64,
}

impl<'a, W: Write> Sender<'a, W> {
    fn new(device: &'a File, to: &'a mut W, compare: bool, limit_kib: u64) -> Self {
        let pace = Pace { started: Instant::now(), sent: 0, kib: limit_kib };
        Self { device, to, compare, buffer: Buffer::new(), hash: hasher(), pace, read: 0 }
    }

    /// Sends `range` piece by piece: as `WRITE`, or as `SAME` in a comparison. `after` is
    /// called after every piece with its length.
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

    /// Sends a record without bytes, hashed.
    fn record(&mut self, kind: u8, range: Range) -> io::Result<()> {
        let head = header(kind, range);
        self.hash.update(&head);
        self.to.write_all(&head)
    }

    /// Sends the hash of everything since the last one, as `CHECK` or as `END`.
    fn check(&mut self, kind: u8) -> io::Result<()> {
        self.to.write_all(&header(kind, Range { offset: 0, length: 32 }))?;
        self.to.write_all(sum(&mut self.hash).as_ref())?;
        // A comparison sends next to nothing: without this the other node would hear of it
        // only when a buffer on the way is full, and give up waiting.
        self.to.flush()
    }
}

/// Sends what `changes` say of `device` into `to`. With `compare` nothing of the volume is
/// sent: the ranges to write go as `SAME`, hashed here, and the ones to let go are left out.
/// Returns the bytes of the volume that were read.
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

/// A range of the volume with everything to write and to let go inside it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Chunk {
    range: Range,
    changes: Vec<Change>,
}

/// What a pass sends, cut into chunks for the parts of the pass to take: the chunks follow each
/// other and cover the volume from its first byte to its last, and none carries more than a
/// segment.
pub struct Queue {
    chunks: Mutex<VecDeque<Chunk>>,
    /// How many chunks there were to begin with.
    count: usize,
}

impl Queue {
    /// Cuts `changes` of a volume of `size_bytes`: in the order of their offsets, none
    /// overlapping another, as [`Pass::changes`] are. A comparison lets nothing go, and its
    /// queue has no such range.
    pub fn new(changes: &[Change], size_bytes: u64, compare: bool) -> Self {
        let mut chunks: VecDeque<Chunk> = VecDeque::new();
        let mut current: Vec<Change> = Vec::new();
        let (mut start, mut weight) = (0u64, 0u64);
        // Ends the chunk at `end`: the next one starts there.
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
        // Whatever of the volume is left belongs to a last chunk, with or without changes.
        if start < size_bytes {
            cut(&mut current, &mut start, &mut weight, size_bytes);
        } else if let Some(last) = chunks.back_mut() {
            last.changes.append(&mut current);
        }
        let count = chunks.len();
        Self { chunks: Mutex::new(chunks), count }
    }

    /// How many chunks the queue was made with: more parts than that have nothing to do.
    pub fn chunks(&self) -> usize {
        self.count
    }

    fn next(&self) -> Option<Chunk> {
        self.chunks.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).pop_front()
    }
}

/// Sends chunks of `queue` into `to`, one part of a pass, until the queue is empty: a `SPAN`,
/// what the chunk has, and its `CHECK`. `limit_kib` is what this part may take of the network.
/// Returns the bytes of the volume that were read.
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
    // Of nothing: every chunk has ended with its check.
    sender.check(END)?;
    Ok(sender.read)
}

/// Whether `spans` cover a volume of `size_bytes` from its first byte to its last, with no gap
/// and no overlap.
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

/// Checks that `device`, a copy that has `mapped`, holds nothing but zeros in `range`: what a
/// copy is larger by than its volume was compared with nothing.
pub fn holds_nothing(device: &File, mapped: &[Range], range: Range) -> io::Result<()> {
    Leftovers { mapped, next: 0, covered: range.offset }.check(device, range.end(), &mut Buffer::new())
}

/// What a stream did to a copy.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Received {
    pub written_bytes: u64,
    pub discarded_bytes: u64,
    pub compared_bytes: u64,
}

/// Lets `range` of `device` go and makes sure that it reads as zeros. A pool gives back only
/// whole blocks of its own, and the blocks of two pools are not of one size: what is left of
/// the range is written with zeros, page by page.
fn let_go(device: &File, range: Range, buffer: &mut Buffer) -> io::Result<()> {
    if let Err(error) = crate::tools::discard(device, range.offset, range.length) {
        // Not a device that lets anything go: the zeros below do.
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
        // Which pages are not of zeros, before the buffer is used to write them.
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

/// The first byte of `range` of `device` that is not zero, when there is one.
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

/// A comparison: what the copy has mapped and the volume has not must be zeros.
struct Leftovers<'a> {
    mapped: &'a [Range],
    /// The first of `mapped` that reaches past `covered`.
    next: usize,
    /// Up to where the copy was compared, or found to hold nothing the volume lacks.
    covered: u64,
}

impl Leftovers<'_> {
    /// Checks what the copy has mapped between what was covered and `until`.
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

/// What a stream wrote to a copy and let go of it between two checks, with the hash the sender
/// has of it.
struct Written {
    changes: Vec<(u8, Range)>,
    theirs: [u8; 32],
    /// How far the stream had come at the check.
    before: u64,
    /// The chunk that ends with the check, in a part of a pass.
    span: Option<Range>,
}

/// How many checks may wait for the thread that reads back, besides the one it is at. A
/// stream that is further ahead of its checks waits: what is written and not yet checked stays
/// within a few segments.
const WAITING: usize = 1;

/// Reads back from `device` what `written` names, check by check, and compares its hash with
/// the one of the sender, until nothing more is handed over. Returns the chunks that were
/// checked.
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

/// Applies the stream `from` to `device`, a copy of `size_bytes`, and checks it against the
/// hashes of the sender. With `mapped` the stream is a comparison, `mapped` being what the copy
/// has mapped: nothing is written, the copy has to hold what the volume holds, and nothing
/// where the volume holds nothing.
///
/// What a pass writes is read back by a thread of its own, while the stream is taken further:
/// the node that sends is not kept waiting for a check. The stream is applied to its end only
/// when every check of it has been made.
///
/// `Err` of the kind `InvalidData` says that the copy is not what the sender has: it is not to
/// be taken for a copy of anything any more.
pub fn receive(from: &mut impl Read, device: &File, size_bytes: u64, mapped: Option<&[Range]>) -> io::Result<Received> {
    receive_checked(from, device, size_bytes, mapped, false).map(|(received, _)| received)
}

/// Applies `from`, one part of a pass or of a comparison that travels in parts, as
/// [`receive`] applies a whole stream. Returns the ranges of the chunks the part brought, each
/// of them checked: the pass is whole when the ranges of all its parts cover the volume, see
/// [`covers`]. What a copy has past `size_bytes`, the size of the volume, no part looks at.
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
        // Nothing more to check: the thread ends when it has read back what waits for it.
        drop(written);
        let checked = checking.join().unwrap_or_else(|panic| std::panic::resume_unwind(panic));
        // A check that failed is why the stream could hand over no more, and says more of the
        // copy than a stream that ended early.
        let spans = checked?;
        Ok((applied?.0, spans))
    })
}

/// Takes the stream `from` record by record. A pass hands what it wrote over to `written` at
/// every check; a comparison, with `mapped`, makes its checks itself and returns the chunks it
/// compared. With `parts` the stream is a part: everything is inside a chunk.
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
    // What was written and let go since the last check: read back after the next one.
    let mut pending: Vec<(u8, Range)> = Vec::new();
    let mut leftovers = mapped.map(|mapped| Leftovers { mapped, next: 0, covered: 0 });
    let mut before = 0u64;
    // The chunk the stream is in, and the chunks a comparison has checked.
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
                // In a part nothing is outside the chunk it came in.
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
                // What lies between two chunks of this part is of another part.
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
                // A chunk ends where its range ends, whatever of it was written.
                before = span.map_or(before, |span| span.end());
                let changes = std::mem::take(&mut pending);
                let handed = written.send(Written { changes, theirs, before, span: span.take() });
                if handed.is_err() {
                    // The thread that reads back has ended, with what it found.
                    return Err(io::Error::other("what was written to the copy is checked no more"));
                }
                if kind == END {
                    return Ok((received, spans));
                }
            }
            (CHECK | END, Some(leftovers)) => {
                let mut theirs = [0u8; 32];
                from.read_exact(&mut theirs)?;
                // Before the hashes are compared: what the copy holds and the volume does not
                // says more than a hash that differs.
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

    /// What thin_delta 1.3.2 printed for two snapshots of a volume in a pool with blocks of 64 KiB.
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

    /// What thin_dump 1.3.2 printed for one device of the same pool.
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
            // What differs and what only the new snapshot has, next to each other, is one range.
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
        // Blocks next to each other in the volume are one range, wherever the pool keeps them.
        assert_eq!(changes, [write(0, 5 * block), write(160 * block, 33 * block)]);
        assert_eq!(
            written(&changes),
            [Range { offset: 0, length: 5 * block }, Range { offset: 160 * block, length: 33 * block }]
        );
    }

    #[test]
    fn nothing_past_the_end_of_the_volume_is_of_the_volume() {
        let block = 64 * KIB;
        // The volume ends in the middle of block 4, and before block 160.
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
        // A volume with nothing in it is not an error.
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

    /// A file of `size` bytes that stands for a device, with `fill` at every byte.
    fn device(test: &str, size: u64, fill: u8) -> (PathBuf, File) {
        let path = std::env::temp_dir().join(format!("local-path-csi-blocks-{}-{test}", std::process::id()));
        std::fs::write(&path, vec![fill; size as usize]).unwrap();
        let file = std::fs::OpenOptions::new().read(true).write(true).open(&path).unwrap();
        (path, file)
    }

    /// Bytes that differ from place to place.
    fn pattern(offset: u64, length: usize) -> Vec<u8> {
        (0..length as u64).map(|i| (((offset + i) * 2654435761) >> 7) as u8).collect()
    }

    const SIZE: u64 = 4 << 20;

    #[test]
    fn pass_brings_the_copy_to_what_the_snapshot_has() {
        let (source_path, source) = device("pass-source", SIZE, 0);
        let (copy_path, copy) = device("pass-copy", SIZE, 0xaa);
        // The snapshot: data in two places, one of them longer than a piece, nothing elsewhere.
        let (first, second) = (Range { offset: 0, length: 3 * 512 * KIB }, Range { offset: 3 << 20, length: 4096 });
        for range in [first, second] {
            source.write_all_at(&pattern(range.offset, range.length as usize), range.offset).unwrap();
        }
        // The middle of it is let go: not from the start of a page, and not to the end of one.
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

        // Cut short: the last record never came.
        assert_eq!(apply(&stream[..stream.len() - 1], SIZE), Err(io::ErrorKind::UnexpectedEof));
        assert_eq!(apply(&stream[..17 + 8192], SIZE), Err(io::ErrorKind::UnexpectedEof));
        // A byte of the volume changed on its way: the hash of what was read back differs.
        let mut changed = stream.clone();
        changed[17 + 100] ^= 1;
        assert_eq!(apply(&changed, SIZE), Err(io::ErrorKind::InvalidData));
        // A range past the end of the copy, and ranges that go backwards.
        assert_eq!(apply(&stream, 1 << 20), Err(io::ErrorKind::InvalidData));
        let mut backwards = Vec::new();
        send(&source, &[write(1 << 20, 4096), write(0, 4096)], &Asked::default(), &mut backwards).unwrap();
        assert_eq!(apply(&backwards, SIZE), Err(io::ErrorKind::InvalidData));
        // A record of no kind.
        let mut unknown = stream.clone();
        unknown[0] = 9;
        assert_eq!(apply(&unknown, SIZE), Err(io::ErrorKind::InvalidData));
        // A comparison where a pass is expected, and the other way round.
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
        // What the pool of the copy has mapped: its blocks are larger than the ones of the volume.
        let mapped = [Range { offset: 0, length: 2 << 20 }, Range { offset: 3 << 20, length: 256 * KIB }];
        let compare = || receive(&mut stream.as_slice(), &copy, SIZE, Some(&mapped));
        assert_eq!(compare().unwrap(), Received { compared_bytes: (2 << 20) + 64 * KIB, ..Default::default() });

        // A bit of the copy flips.
        copy.write_all_at(&[0xff], 1 << 20).unwrap();
        let error = compare().unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(error.to_string().contains("differs"), "{error}");
        copy.write_all_at(&pattern(1 << 20, 1), 1 << 20).unwrap();
        compare().unwrap();

        // The copy holds something where the volume holds nothing: after the last range of the
        // volume, inside what the pool of the copy has mapped.
        let stray = (3 << 20) + 100 * KIB;
        copy.write_all_at(&[1], stray).unwrap();
        let error = compare().unwrap_err();
        assert!(error.to_string().contains(&format!("byte {stray}")), "{error}");
        // Outside of what the pool has mapped nothing is read: there is nothing there.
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
        // 4 MiB at 8 MiB a second.
        assert!(started.elapsed() >= Duration::from_millis(450), "{:?}", started.elapsed());
        std::fs::remove_file(source_path).unwrap();
    }

    /// A stream of two checks over a device of 8 MiB, cheap to make: ranges that are let go
    /// fill the first segment, `first` ends it, and `second` is all of the one that ends the
    /// stream. Returns the stream and where the bytes of the two writes are in it.
    fn two_checks(source: &File) -> (Vec<u8>, usize, usize) {
        let (first, second) = (Range { offset: 5 << 20, length: 8192 }, Range { offset: 6 << 20, length: 8192 });
        // As many as weigh a segment.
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
        // A byte of the last write changes on its way: the stream is whole, and what it wrote
        // is found out only by the check after its end.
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
        // What the first check covers is not what was sent, and the stream ends in the middle
        // of what follows that check: the copy is not what the sender has, which says more than
        // a stream that was cut short.
        stream[first_at + 100] ^= 1;
        let cut = &stream[..second_at + 100];
        let error = receive(&mut &cut[..], &copy, 8 << 20, None).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData, "{error}");
        // Cut short and nothing wrong with what came: the stream is what failed.
        stream[first_at + 100] ^= 1;
        let cut = &stream[..second_at + 100];
        let error = receive(&mut &cut[..], &copy, 8 << 20, None).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof, "{error}");
        for path in [source_path, copy_path] {
            std::fs::remove_file(path).unwrap();
        }
    }

    const MIB: u64 = 1 << 20;

    /// A volume of 80 MiB whose every MiB has a byte of its own, and what a pass sends of it:
    /// as many ranges to let go as weigh a segment, and 66 MiB to write, from the 8th on.
    fn volume(test: &str) -> (PathBuf, File, Vec<Change>) {
        let (path, source) = device(test, 80 * MIB, 0);
        let pattern: Vec<u8> = (0..80 * MIB).map(|byte| (byte / MIB) as u8 + 1).collect();
        std::fs::write(&path, pattern).unwrap();
        let mut changes: Vec<Change> = (0..SEGMENT / WEIGHT).map(|i| discard(i * 4096, 512)).collect();
        changes.push(write(8 * MIB, 66 * MIB));
        (path, source, changes)
    }

    /// Where the chunks of a part are in its stream, each from its `SPAN` to the end of its
    /// `CHECK`, with the range of the chunk.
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
        // 150 MiB do not fit two segments.
        assert_eq!(chunks.len(), 3);
        // From the first byte of the volume to its last, each where the one before ended.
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
                // Put together again what was cut in two.
                match (brought.last_mut(), change) {
                    (Some(Change::Write(last)), Change::Write(range)) if last.end() == range.offset => {
                        last.length += range.length
                    }
                    _ => brought.push(*change),
                }
            }
        }
        assert_eq!(brought, changes);

        // A volume with nothing to send is one chunk with nothing in it: it is covered as well.
        let queue = Queue::new(&[], 200 * MIB, false);
        assert_eq!(queue.next(), Some(Chunk { range: Range { offset: 0, length: 200 * MIB }, changes: vec![] }));
        assert_eq!(queue.next(), None);

        // A comparison lets nothing go.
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
        // Three parts take the chunks of one queue at the same time.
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

        // A pass that lost a chunk on its way: every part of it ends well, and the volume is
        // not covered.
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

        // A byte of the last chunk changes on its way.
        let error = receive_changed(&|stream| stream[last + 17 + 17 + 100] ^= 1);
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(error.to_string().contains("is not what was sent"), "{error}");
        // A chunk that says it covers more than the sender cut it for.
        let error = receive_changed(&|stream| stream[chunks[0].0.start + 16] ^= 1);
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(error.to_string().contains("is not what was sent"), "{error}");
        // A chunk that says it covers less than it brings.
        let error = receive_changed(&|stream| {
            stream[last + 9..last + 17].copy_from_slice(&MIB.to_be_bytes());
        });
        assert!(error.to_string().contains("out of place"), "{error}");
        // A chunk that starts before the one before it has ended.
        let error = receive_changed(&|stream| {
            stream[last + 1..last + 9].copy_from_slice(&0u64.to_be_bytes());
        });
        assert!(error.to_string().contains("out of place"), "{error}");
        // A stream that was cut before its end.
        let error = receive_changed(&|stream| stream.truncate(stream.len() - 17 - 32));
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
        // A chunk without its check.
        let error = receive_changed(&|stream| {
            stream.drain(chunks[2].0.end - 17 - 32..chunks[2].0.end);
        });
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);

        // The two kinds of stream are not taken for each other.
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

        // The copy has blocks where the volume has none: before what is compared, and after
        // it, in the last chunk. They hold the pattern of the test, which is no zeros.
        let error = compare(&[Range { offset: 6 * MIB, length: MIB }, has]).unwrap_err();
        assert!(error.to_string().contains(&format!("holds data at byte {}", 6 * MIB)), "{error}");
        let error = compare(&[has, Range { offset: 76 * MIB, length: MIB }]).unwrap_err();
        assert!(error.to_string().contains(&format!("holds data at byte {}", 76 * MIB)), "{error}");

        // A byte of the copy differs.
        let mut changed = std::fs::read(&copy_path).unwrap();
        changed[(70 * MIB) as usize] ^= 1;
        std::fs::write(&copy_path, &changed).unwrap();
        let error = compare(&[has]).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(error.to_string().contains("differs from the volume"), "{error}");

        // What a copy is larger by than its volume is looked at apart.
        assert!(holds_nothing(&copy, &[has], Range { offset: 78 * MIB, length: 2 * MIB }).is_ok());
        let mapped = [has, Range { offset: 79 * MIB, length: MIB }];
        let error = holds_nothing(&copy, &mapped, Range { offset: 78 * MIB, length: 2 * MIB }).unwrap_err();
        assert!(error.to_string().contains(&format!("holds data at byte {}", 79 * MIB)), "{error}");
        for path in [source_path, copy_path] {
            std::fs::remove_file(path).unwrap();
        }
    }
}
