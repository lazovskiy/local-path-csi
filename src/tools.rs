//! The programs the thin-LVM backend runs, and the one place that runs them: LVM, `dmsetup`,
//! the makers of filesystems and the grower of XFS. All of them come with the image of the
//! agent; the node needs none.
//!
//! Every function here waits for a program: it is called through [`crate::blocking`].

use std::collections::HashMap;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use serde::Deserialize;

use crate::blocks;

/// What every LVM command is told. The container has no udev to wait for, so LVM makes the
/// device nodes itself; nothing watches the volumes; and there is no place to keep backups of
/// the metadata of a group.
const LVM_CONFIG: &str = "activation{udev_sync=0 udev_rules=0 monitoring=0} backup{backup=0 archive=0}";

/// How long a report of a group is believed. A pass of the agent asks about every volume of a
/// pool, one after another: one report serves them all.
const REPORT_AGE: Duration = Duration::from_secs(2);

/// What a report says of a logical volume.
const LV_FIELDS: &str = "lv_name,lv_size,lv_tags,lv_attr,pool_lv,data_percent,lv_active,lv_kernel_major,lv_kernel_minor,zero,discards,lv_dm_path,metadata_percent,lv_metadata_size";

/// What LVM said of a group the last time it was asked.
#[derive(Clone)]
struct Known {
    at: Instant,
    report: Arc<Report>,
    /// The metadata of the thin pools of the group, by the name of the pool.
    metadata: Arc<HashMap<String, Metadata>>,
}

/// One LVM command at a time on a node, and what the last ones said of the groups.
#[derive(Default)]
struct Lvm {
    groups: HashMap<String, Known>,
}

static LVM: Mutex<Option<Lvm>> = Mutex::new(None);

fn locked() -> MutexGuard<'static, Option<Lvm>> {
    // A panic between two commands leaves nothing half-done here.
    LVM.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A logical volume as LVM reports it.
#[derive(Debug, Clone, PartialEq)]
pub struct LogicalVolume {
    pub name: String,
    pub size_bytes: u64,
    pub tags: Vec<String>,
    /// The attributes as `lvs` prints them: the first letter is the kind of the volume.
    pub attr: String,
    /// The thin pool the volume is in; empty for anything that is no thin volume.
    pub pool: String,
    /// What of the volume, or of the data of a thin pool, is written; `None` when not active.
    pub data_percent: Option<f64>,
    pub active: bool,
    /// The numbers of the device, when the volume is active.
    pub device: Option<(u32, u32)>,
    /// A thin pool hands out blocks of zeros.
    pub zero: bool,
    /// What a thin pool does with discards: `ignore`, `nopassdown` or `passdown`.
    pub discards: String,
    /// The node of the device, `/dev/mapper/<group>-<volume>`.
    pub path: PathBuf,
}

impl LogicalVolume {
    pub fn is_thin_pool(&self) -> bool {
        self.attr.starts_with('t')
    }

    /// The volume takes no writes: the second letter of its attributes.
    pub fn is_read_only(&self) -> bool {
        self.attr.chars().nth(1) == Some('r')
    }
}

/// The metadata of a thin pool: where it keeps which block belongs to which volume.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Metadata {
    pub size_bytes: u64,
    /// What of it is written.
    pub percent: f64,
}

/// The logical volumes of a group, and what the kernel has mapped for the thin ones.
#[derive(Debug, Default, PartialEq)]
pub struct Report {
    pub volumes: Vec<LogicalVolume>,
    /// Bytes mapped for a thin volume, by the name of its device.
    mapped: HashMap<String, u64>,
}

impl Report {
    pub fn volume(&self, name: &str) -> Option<&LogicalVolume> {
        self.volumes.iter().find(|volume| volume.name == name)
    }

    /// Bytes of the thin pool the volume occupies; `None` for a volume that is not active.
    pub fn mapped_bytes(&self, volume: &LogicalVolume) -> Option<u64> {
        let device = volume.path.file_name()?.to_str()?;
        self.mapped.get(device).copied()
    }
}

/// Runs `program` to its end and returns what it printed. The program is never killed: an LVM
/// command may be in the middle of writing the metadata of a group.
fn run(program: &str, args: &[&str]) -> io::Result<String> {
    let output = Command::new(program)
        .args(args)
        .stdin(Stdio::null())
        // LVM complains of every descriptor it did not expect.
        .env("LVM_SUPPRESS_FD_WARNINGS", "1")
        .output()
        .map_err(|e| io::Error::new(e.kind(), format!("{program}: {e}")))?;
    if output.status.success() {
        return Ok(String::from_utf8_lossy(&output.stdout).into_owned());
    }
    Err(io::Error::other(format!("{program} {}: {}", args.join(" "), said(&output.stderr, &output.stdout))))
}

/// What a program that failed said: its errors, without the warnings LVM adds to everything.
fn said(stderr: &[u8], stdout: &[u8]) -> String {
    let text = if stderr.iter().any(|b| !b.is_ascii_whitespace()) { stderr } else { stdout };
    let text = String::from_utf8_lossy(text);
    let lines: Vec<&str> = text.lines().map(str::trim).filter(|line| !line.is_empty()).collect();
    let errors: Vec<&str> = lines.iter().copied().filter(|line| !line.starts_with("WARNING:")).collect();
    let told = if errors.is_empty() { lines } else { errors };
    if told.is_empty() { "failed and said nothing".to_string() } else { told.join("; ") }
}

fn lvm(command: &str, args: &[&str]) -> io::Result<String> {
    let mut all = vec![command, "--config", LVM_CONFIG];
    all.extend_from_slice(args);
    run("lvm", &all)
}

/// A value of a JSON report: LVM writes numbers as text, a newer one may write them as numbers.
fn text(row: &serde_json::Map<String, serde_json::Value>, field: &str) -> String {
    match row.get(field) {
        Some(serde_json::Value::String(text)) => text.clone(),
        Some(serde_json::Value::Null) | None => String::new(),
        Some(other) => other.to_string(),
    }
}

#[derive(Deserialize)]
struct Reported {
    report: Vec<HashMap<String, Vec<serde_json::Map<String, serde_json::Value>>>>,
}

/// The rows of a report of `lvs` or `vgs`.
fn rows(json: &str) -> io::Result<Vec<serde_json::Map<String, serde_json::Value>>> {
    let reported: Reported = serde_json::from_str(json)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("a report of LVM is not JSON: {e}")))?;
    Ok(reported.report.into_iter().flat_map(|report| report.into_values().flatten()).collect())
}

/// Reads a report of `lvs` with [`LV_FIELDS`].
pub fn parse_volumes(json: &str) -> io::Result<Vec<LogicalVolume>> {
    let volume = |row: serde_json::Map<String, serde_json::Value>| {
        let number = |field: &str| text(&row, field).parse::<u32>().ok();
        LogicalVolume {
            name: text(&row, "lv_name"),
            size_bytes: text(&row, "lv_size").parse().unwrap_or(0),
            tags: text(&row, "lv_tags").split(',').filter(|tag| !tag.is_empty()).map(str::to_string).collect(),
            attr: text(&row, "lv_attr"),
            pool: text(&row, "pool_lv"),
            data_percent: text(&row, "data_percent").parse().ok(),
            active: text(&row, "lv_active") == "active",
            // A volume that is not active has -1 for both.
            device: number("lv_kernel_major").zip(number("lv_kernel_minor")),
            zero: text(&row, "zero") == "zero",
            discards: text(&row, "discards"),
            path: PathBuf::from(text(&row, "lv_dm_path")),
        }
    };
    Ok(rows(json)?.into_iter().map(volume).collect())
}

/// Reads the metadata of the thin pools from a report of `lvs` with [`LV_FIELDS`], by the name of
/// the pool. A pool that is not active says nothing of its metadata, and is not there.
pub fn parse_metadata(json: &str) -> io::Result<HashMap<String, Metadata>> {
    let metadata = |row: serde_json::Map<String, serde_json::Value>| {
        let size_bytes = text(&row, "lv_metadata_size").parse().ok()?;
        let percent = text(&row, "metadata_percent").parse().ok()?;
        Some((text(&row, "lv_name"), Metadata { size_bytes, percent }))
    };
    Ok(rows(json)?.into_iter().filter_map(metadata).collect())
}

/// Reads `dmsetup status --target thin`: `<device>: <start> <length> thin <mapped sectors> ...`.
pub fn parse_mapped(status: &str) -> HashMap<String, u64> {
    const SECTOR: u64 = 512;
    let line = |line: &str| {
        let (device, rest) = line.split_once(": ")?;
        let mut fields = rest.split(' ');
        let sectors = fields.nth(3)?.parse::<u64>().ok()?;
        Some((device.to_string(), sectors * SECTOR))
    };
    status.lines().filter_map(line).collect()
}

/// Reads `dmsetup targets`: `<target> v<version>` a line, and tells whether `target` is there.
pub fn parse_targets(targets: &str, target: &str) -> bool {
    targets.lines().any(|line| line.split_whitespace().next() == Some(target))
}

/// Whether the kernel has the device-mapper target now. A target comes with a module, and
/// neither LVM nor the agent can load one from a container.
pub fn has_target(target: &str) -> io::Result<bool> {
    Ok(parse_targets(&run("dmsetup", &["targets"])?, target))
}

/// Whether the node has the volume group. Told from a report of all groups, so that a group
/// that is not there is an answer and not an error.
pub fn group_exists(group: &str) -> io::Result<bool> {
    let _one_at_a_time = locked();
    let json = lvm("vgs", &["--reportformat", "json", "-o", "vg_name"])?;
    Ok(rows(&json)?.iter().any(|row| text(row, "vg_name") == group))
}

/// What LVM says of `group`. With `fresh` it is asked now; without it what it said in the last
/// moments will do.
fn known(group: &str, fresh: bool) -> io::Result<Known> {
    let mut lvm_state = locked();
    let state = lvm_state.get_or_insert_with(Lvm::default);
    if !fresh && let Some(known) = state.groups.get(group).filter(|known| known.at.elapsed() < REPORT_AGE) {
        return Ok(known.clone());
    }
    state.groups.remove(group);
    let json = lvm("lvs", &["--reportformat", "json", "--units", "b", "--nosuffix", "-o", LV_FIELDS, group])?;
    let volumes = parse_volumes(&json)?;
    let metadata = Arc::new(parse_metadata(&json)?);
    let mapped = parse_mapped(&run("dmsetup", &["status", "--target", "thin"])?);
    let known = Known { at: Instant::now(), report: Arc::new(Report { volumes, mapped }), metadata };
    state.groups.insert(group.to_string(), known.clone());
    Ok(known)
}

/// The logical volumes of `group`. With `fresh` LVM is asked now; without it a report of the
/// last moments will do.
pub fn report(group: &str, fresh: bool) -> io::Result<Arc<Report>> {
    known(group, fresh).map(|known| known.report)
}

/// The metadata of the thin pool `thin_pool` of `group`, as a report of the last moments has it.
/// `None` when LVM does not say: the pool is not there, or not active.
pub fn thin_pool_metadata(group: &str, thin_pool: &str) -> io::Result<Option<Metadata>> {
    known(group, false).map(|known| known.metadata.get(thin_pool).copied())
}

/// What tells a logical volume from every other, and from one that had its name before.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Identity {
    pub uuid: String,
    /// The number the thin pool knows a thin volume by; `None` for anything else.
    pub thin_id: Option<u64>,
    /// The numbers of the device, when the volume is active.
    pub device: Option<(u32, u32)>,
    /// The node of the device, `/dev/mapper/<group>-<volume>`.
    pub path: PathBuf,
}

/// What a report of `lvs -a` with the fields of an [`Identity`] says, by the name of the volume.
/// The volumes LVM keeps for itself, the metadata of a thin pool among them, are there under
/// their names without the brackets.
pub fn parse_identities(json: &str) -> io::Result<HashMap<String, Identity>> {
    let identity = |row: serde_json::Map<String, serde_json::Value>| {
        let number = |field: &str| text(&row, field).parse::<u32>().ok();
        let name = text(&row, "lv_name").trim_matches(['[', ']']).to_string();
        let identity = Identity {
            uuid: text(&row, "lv_uuid"),
            thin_id: text(&row, "thin_id").parse().ok(),
            device: number("lv_kernel_major").zip(number("lv_kernel_minor")),
            path: PathBuf::from(text(&row, "lv_dm_path")),
        };
        (name, identity)
    };
    Ok(rows(json)?.into_iter().map(identity).collect())
}

/// The identities of the logical volumes of `group`, as LVM has them now.
pub fn identities(group: &str) -> io::Result<HashMap<String, Identity>> {
    let _one_at_a_time = locked();
    let fields = "lv_name,lv_uuid,thin_id,lv_kernel_major,lv_kernel_minor,lv_dm_path";
    parse_identities(&lvm("lvs", &["-a", "--reportformat", "json", "-o", fields, group])?)
}

/// One snapshot of the metadata of a thin pool at a time on a node: a pool has room for one.
static METADATA: Mutex<()> = Mutex::new(());

/// What a copy lacks of the thin volume `snapshot`, when it equals the thin volume `base`, or
/// when it has nothing: `thin_delta` of the two, or `thin_dump` of the one. Both are numbers of
/// the pool whose device is `pool_device` and whose metadata is the device `metadata`;
/// `size_bytes` is the size of `snapshot`.
///
/// The programs read a snapshot of the metadata, which the pool keeps while they run: the pool
/// itself goes on changing. One that was left reserved - by an agent that died here - is
/// released, and reserved anew.
pub fn thin_changes(
    pool_device: &str,
    metadata: &Path,
    base: Option<u64>,
    snapshot: u64,
    size_bytes: u64,
) -> io::Result<Vec<blocks::Change>> {
    let _one_at_a_time = METADATA.lock().unwrap_or_else(PoisonError::into_inner);
    let message = |what: &str| run("dmsetup", &["message", pool_device, "0", what]).map(drop);
    if message("reserve_metadata_snap").is_err() {
        let _ = message("release_metadata_snap");
        message("reserve_metadata_snap")?;
    }
    let read = read_thin_changes(metadata, base, snapshot, size_bytes);
    let released = message("release_metadata_snap");
    let changes = read?;
    released?;
    Ok(changes)
}

fn read_thin_changes(
    metadata: &Path,
    base: Option<u64>,
    snapshot: u64,
    size_bytes: u64,
) -> io::Result<Vec<blocks::Change>> {
    let (program, mut args) = match base {
        Some(base) => ("thin_delta", vec!["--snap1".to_string(), base.to_string(), "--snap2".into()]),
        None => ("thin_dump", vec!["--dev-id".to_string()]),
    };
    args.push(snapshot.to_string());
    let mut child = Command::new(program)
        .arg("--metadata-snap")
        .args(&args)
        .arg(metadata)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| io::Error::new(e.kind(), format!("{program}: {e}")))?;
    let (output, errors) = (child.stdout.take(), child.stderr.take());
    // Read next to the output: a program that fills the pipe of its errors would wait for it
    // to be read, with its output not at its end.
    let complaints = std::thread::spawn(move || {
        let mut text = Vec::new();
        if let Some(mut errors) = errors {
            let _ = errors.read_to_end(&mut text);
        }
        text
    });
    // A volume with millions of blocks has as many lines: they are read as they come. An output
    // that is given up on is closed, and the program ends on that.
    let changes = output
        .ok_or_else(|| io::Error::other(format!("{program} was started without its output")))
        .and_then(|output| blocks::read_changes(io::BufReader::new(output), size_bytes));
    let status = child.wait()?;
    let complaints = complaints.join().unwrap_or_default();
    if !status.success() {
        return Err(io::Error::other(format!("{program} {}: {}", args.join(" "), said(&complaints, b""))));
    }
    changes.map_err(|e| io::Error::new(e.kind(), format!("{program}: {e}")))
}

/// Runs an LVM command that changes `group`: what was known of the group is known no more.
pub fn change(group: &str, command: &str, args: &[&str]) -> io::Result<()> {
    let mut lvm_state = locked();
    if let Some(state) = lvm_state.as_mut() {
        state.groups.remove(group);
    }
    lvm(command, args).map(drop)
}

/// The numbers of a kernel version, `6.1` of `6.1.0-28-amd64`.
fn kernel_version(release: &str) -> Option<(u32, u32)> {
    let mut numbers = release.split(|c: char| !c.is_ascii_digit()).filter(|part| !part.is_empty());
    Some((numbers.next()?.parse().ok()?, numbers.next()?.parse().ok()?))
}

/// The newest of the configurations xfsprogs has for long-term kernels that the kernel
/// `release` is not too old for: a newer `mkfs.xfs` turns on what an older kernel cannot mount.
/// `None` when the kernel is older than all of them, or there are none.
fn xfs_configuration(directory: &Path, release: &str) -> Option<PathBuf> {
    let kernel = kernel_version(release)?;
    let versioned = |entry: std::fs::DirEntry| {
        let name = entry.file_name().into_string().ok()?;
        let version = kernel_version(name.strip_prefix("lts_")?.strip_suffix(".conf")?)?;
        (version <= kernel).then(|| (version, entry.path()))
    };
    let known = std::fs::read_dir(directory).ok()?.filter_map(Result::ok).filter_map(versioned);
    known.max_by_key(|(version, _)| *version).map(|(_, path)| path)
}

/// Where xfsprogs keeps its configurations.
const XFS_CONFIGURATIONS: &str = "/usr/share/xfsprogs/mkfs";

/// The filesystems a volume may have.
pub const FILESYSTEMS: [&str; 2] = ["ext4", "xfs"];

/// The smallest volume a filesystem of `kind` is made on, when there is such a limit: `mkfs.xfs`
/// refuses a device of less than 300 MiB.
pub fn smallest_filesystem(kind: &str) -> Option<u64> {
    (kind == "xfs").then_some(300 << 20)
}

/// Makes a filesystem of `kind` on `device`, which has none.
pub fn make_filesystem(kind: &str, device: &Path) -> io::Result<()> {
    let device = device.to_str().ok_or_else(|| io::Error::other("the path of the device is not text"))?;
    match kind {
        "ext4" => run("mkfs.ext4", &["-q", "-F", device]).map(drop),
        "xfs" => {
            let release = rustix::system::uname().release().to_string_lossy().into_owned();
            let configuration = xfs_configuration(Path::new(XFS_CONFIGURATIONS), &release);
            let options = configuration.map(|path| format!("options={}", path.display()));
            let mut args = vec!["-q", "-f"];
            if let Some(options) = &options {
                args.extend(["-c", options]);
            }
            args.push(device);
            run("mkfs.xfs", &args).map(drop)
        }
        other => Err(io::Error::new(io::ErrorKind::Unsupported, format!("no filesystem {other} can be made"))),
    }
}

/// `EXT4_IOC_RESIZE_FS`, `_IOW('f', 16, __u64)`: the new size of the filesystem in its blocks.
const EXT4_IOC_RESIZE_FS: libc::c_ulong = 0x4008_6610;

/// `XFS_IOC_FSGEOMETRY_V1`, `_IOR('X', 100, struct xfs_fsop_geom_v1)`.
const XFS_IOC_FSGEOMETRY_V1: libc::c_ulong = 0x8070_5864;

/// `XFS_IOC_FSGROWFSDATA`, `_IOW('X', 110, struct xfs_growfs_data)`.
const XFS_IOC_FSGROWFSDATA: libc::c_ulong = 0x4010_586e;

/// `struct xfs_fsop_geom_v1` of `xfs_fs.h`: what an XFS filesystem is made of.
#[repr(C)]
#[derive(Default)]
struct XfsGeometry {
    blocksize: u32,
    rtextsize: u32,
    agblocks: u32,
    agcount: u32,
    logblocks: u32,
    sectsize: u32,
    inodesize: u32,
    imaxpct: u32,
    datablocks: u64,
    rtblocks: u64,
    rtextents: u64,
    logstart: u64,
    uuid: [u8; 16],
    sunit: u32,
    swidth: u32,
    version: i32,
    flags: u32,
    logsectsize: u32,
    rtsectsize: u32,
    dirblocksize: u32,
}

/// `struct xfs_growfs_data` of `xfs_fs.h`: the new size of the data in blocks of the filesystem,
/// and the share of it that inodes may take.
#[repr(C)]
struct XfsGrow {
    newblocks: u64,
    imaxpct: u32,
}

/// `BLKDISCARD`, `_IO(0x12, 119)`: lets a range of a block device go.
const BLKDISCARD: libc::c_ulong = 0x1277;

/// Lets `length` bytes of the block device `device` go, from `offset` on: the device gives the
/// blocks that lie in the range as a whole back to where it has them from.
pub fn discard(device: &std::fs::File, offset: u64, length: u64) -> io::Result<()> {
    let span = [offset, length];
    // SAFETY: the ioctl reads two `__u64` at the address it is given, and `span` is two that
    // live across the call.
    let rc = unsafe { libc::ioctl(std::os::fd::AsRawFd::as_raw_fd(device), BLKDISCARD as _, &span as *const [u64; 2]) };
    if rc == 0 { Ok(()) } else { Err(io::Error::last_os_error()) }
}

/// What the superblock of an ext4 filesystem, the 1024 bytes at offset 1024 of its device, says
/// of its size: the number of its blocks and the size of one. `None` when it is not one of ext4.
fn ext4_size(superblock: &[u8]) -> Option<(u64, u64)> {
    let number = |at: usize| Some(u32::from_le_bytes(superblock.get(at..at + 4)?.try_into().ok()?));
    // s_magic.
    if superblock.get(56..58)? != [0x53, 0xef] {
        return None;
    }
    // s_blocks_count_lo, and s_blocks_count_hi of a filesystem with the feature 64bit.
    let wide = number(96)? & 0x80 != 0;
    let blocks = u64::from(number(4)?) | if wide { u64::from(number(336)?) << 32 } else { 0 };
    // s_log_block_size.
    Some((blocks, 1024u64.checked_shl(number(24)?)?))
}

/// The size of the ext4 filesystem on `device`, mounted or not, as [`ext4_size`] has it.
pub fn ext4_blocks(device: &Path) -> io::Result<(u64, u64)> {
    let mut superblock = [0u8; 1024];
    std::os::unix::fs::FileExt::read_exact_at(&std::fs::File::open(device)?, &mut superblock, 1024)?;
    ext4_size(&superblock).ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidData, format!("{} has no ext4 filesystem", device.display()))
    })
}

/// Grows the filesystem of `kind` on `device`, mounted writable at `mount_point`, to the size of
/// the device, `device_bytes`. One that is that large already is left as it is, and the kernel
/// is not asked: ext4 refuses to resize a filesystem that has recorded an error, and waits for
/// its journal before it answers, also when there is nothing to do.
///
/// The kernel is asked, and neither `resize2fs` nor `xfs_growfs`: the former goes by the first
/// mount of the device it finds and fails when a pod has that one read-only, the latter comes in
/// a package that brings Python into the image.
pub fn grow_filesystem(kind: &str, device: &Path, mount_point: &Path, device_bytes: u64) -> io::Result<()> {
    match kind {
        "ext4" => {
            let (has, block) = ext4_blocks(device)?;
            let blocks: u64 = device_bytes / block;
            if blocks <= has {
                return Ok(());
            }
            let directory = std::fs::File::open(mount_point)?;
            // SAFETY: the ioctl reads one `__u64` at the address it is given, and `blocks` is
            // one that lives across the call.
            let rc = unsafe {
                libc::ioctl(std::os::fd::AsRawFd::as_raw_fd(&directory), EXT4_IOC_RESIZE_FS as _, &blocks as *const u64)
            };
            if rc == 0 { Ok(()) } else { Err(io::Error::last_os_error()) }
        }
        "xfs" => {
            let directory = std::fs::File::open(mount_point)?;
            let fd = std::os::fd::AsRawFd::as_raw_fd(&directory);
            let mut geometry = XfsGeometry::default();
            // SAFETY: the ioctl writes one `xfs_fsop_geom_v1` at the address it is given, and
            // `geometry` is one of that layout that lives across the call.
            if unsafe { libc::ioctl(fd, XFS_IOC_FSGEOMETRY_V1 as _, &mut geometry as *mut XfsGeometry) } != 0 {
                return Err(io::Error::last_os_error());
            }
            let blocks = device_bytes / u64::from(geometry.blocksize.max(1));
            if blocks <= geometry.datablocks {
                return Ok(());
            }
            let grow = XfsGrow { newblocks: blocks, imaxpct: geometry.imaxpct };
            // SAFETY: the ioctl reads one `xfs_growfs_data` at the address it is given, and
            // `grow` is one of that layout that lives across the call.
            let rc = unsafe { libc::ioctl(fd, XFS_IOC_FSGROWFSDATA as _, &grow as *const XfsGrow) };
            if rc == 0 { Ok(()) } else { Err(io::Error::last_os_error()) }
        }
        other => Err(io::Error::new(io::ErrorKind::Unsupported, format!("no filesystem {other} can be grown"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn size_of_ext4_is_read_from_its_superblock() {
        // The fields of `struct ext4_super_block` that matter, at their offsets.
        let superblock = |blocks_lo: u32, blocks_hi: u32, log_block_size: u32, incompat: u32| {
            let mut bytes = vec![0u8; 1024];
            bytes[4..8].copy_from_slice(&blocks_lo.to_le_bytes());
            bytes[24..28].copy_from_slice(&log_block_size.to_le_bytes());
            bytes[56..58].copy_from_slice(&0xef53u16.to_le_bytes());
            bytes[96..100].copy_from_slice(&incompat.to_le_bytes());
            bytes[336..340].copy_from_slice(&blocks_hi.to_le_bytes());
            bytes
        };
        // What mkfs.ext4 1.47 makes on 100 MiB: 25600 blocks of 4096 bytes, with 64bit.
        assert_eq!(ext4_size(&superblock(25600, 0, 2, 0x80 | 0x2 | 0x40)), Some((25600, 4096)));
        // Past 16 TiB the upper half counts, and only with 64bit: without it the field is not one.
        assert_eq!(ext4_size(&superblock(5, 1, 2, 0x80)), Some(((1 << 32) + 5, 4096)));
        assert_eq!(ext4_size(&superblock(5, 1, 0, 0x2)), Some((5, 1024)));
        // Not ext4, and not a superblock at all.
        let mut xfs = superblock(1, 0, 2, 0);
        xfs[56..58].copy_from_slice(b"XF");
        assert_eq!(ext4_size(&xfs), None);
        assert_eq!(ext4_size(&[0u8; 100]), None);
        assert_eq!(ext4_size(&superblock(1, 0, 64, 0)), None, "a block size that is no number");
    }

    /// The sizes are in the numbers of the ioctls: a structure of another one would be refused
    /// by the kernel, or written past its end.
    #[test]
    fn structures_of_xfs_are_as_large_as_their_ioctls_say() {
        let size = |ioctl: libc::c_ulong| ((ioctl >> 16) & 0x3fff) as usize;
        assert_eq!(std::mem::size_of::<XfsGeometry>(), size(XFS_IOC_FSGEOMETRY_V1));
        assert_eq!(std::mem::size_of::<XfsGrow>(), size(XFS_IOC_FSGROWFSDATA));
        assert_eq!(std::mem::offset_of!(XfsGeometry, imaxpct), 28);
        assert_eq!(std::mem::offset_of!(XfsGeometry, datablocks), 32);
        assert_eq!(std::mem::offset_of!(XfsGrow, imaxpct), 8);
    }

    /// What LVM 2.03.32 printed for a group with a thin pool, a volume and an entry of the trash.
    const REPORT: &str = r#"  {
      "report": [
          {
              "lv": [
                  {"lv_name":"pool", "lv_size":"3221225472", "lv_tags":"", "lv_attr":"twi-aotz--", "pool_lv":"", "data_percent":"12.50", "lv_active":"active", "lv_kernel_major":"252", "lv_kernel_minor":"2", "zero":"zero", "discards":"passdown", "lv_dm_path":"/dev/mapper/lpcsi-pool"},
                  {"lv_name":"vol.pv-1", "lv_size":"1073741824", "lv_tags":"claim=ns/c,fs=ext4,size=1073741824", "lv_attr":"Vwi-a-tz--", "pool_lv":"pool", "data_percent":"0.00", "lv_active":"active", "lv_kernel_major":"252", "lv_kernel_minor":"4", "zero":"zero", "discards":"passdown", "lv_dm_path":"/dev/mapper/lpcsi-vol.pv--1"},
                  {"lv_name":"trash.pv-2.1765630000", "lv_size":"4194304", "lv_tags":"used=4096", "lv_attr":"Vwi---tz--", "pool_lv":"pool", "data_percent":"", "lv_active":"", "lv_kernel_major":"-1", "lv_kernel_minor":"-1", "zero":"zero", "discards":"passdown", "lv_dm_path":"/dev/mapper/lpcsi-trash.pv--2.1765630000"}
              ]
          }
      ]
      ,
      "log": [
      ]
  }"#;

    #[test]
    fn report_of_a_group_is_read_with_its_numbers_as_text() {
        let volumes = parse_volumes(REPORT).unwrap();
        let names: Vec<&str> = volumes.iter().map(|volume| volume.name.as_str()).collect();
        assert_eq!(names, ["pool", "vol.pv-1", "trash.pv-2.1765630000"]);

        let pool = &volumes[0];
        assert!(pool.is_thin_pool() && pool.zero && pool.active);
        assert_eq!((pool.size_bytes, pool.data_percent, pool.discards.as_str()), (3 << 30, Some(12.5), "passdown"));

        let volume = &volumes[1];
        assert!(!volume.is_thin_pool());
        assert_eq!(volume.pool, "pool");
        assert_eq!(volume.tags, ["claim=ns/c", "fs=ext4", "size=1073741824"]);
        assert_eq!(volume.device, Some((252, 4)));
        assert_eq!(volume.path, Path::new("/dev/mapper/lpcsi-vol.pv--1"));

        // Not active: no device, and nothing is known of what it occupies.
        let trashed = &volumes[2];
        assert!(!trashed.active);
        assert_eq!((trashed.device, trashed.data_percent), (None, None));
        assert_eq!(trashed.tags, ["used=4096"]);
    }

    #[test]
    fn identities_are_read_with_the_volumes_lvm_keeps_for_itself() {
        // What LVM 2.03.35 printed with -a for a group with a thin pool, a volume and a snapshot
        // of it that is not active.
        let report = r#"{"report": [{"lv": [
            {"lv_name":"pool", "lv_uuid":"ct66JI-cOY0-3b2y-UD4b-DGmf-YKH4-mSlr3e", "thin_id":"", "lv_kernel_major":"252", "lv_kernel_minor":"3", "lv_dm_path":"/dev/mapper/lpcsi-pool"},
            {"lv_name":"[pool_tmeta]", "lv_uuid":"0nLkcy-FYQu-4Smw-iZ7Q-1d9c-Aoq6-PQ1Wlh", "thin_id":"", "lv_kernel_major":"252", "lv_kernel_minor":"0", "lv_dm_path":"/dev/mapper/lpcsi-pool_tmeta"},
            {"lv_name":"snap.pv-1.1765630000", "lv_uuid":"vpd8mf-KsLZ-ipeA-k0l1-T0ed-bDiY-VHFNSr", "thin_id":"2", "lv_kernel_major":"-1", "lv_kernel_minor":"-1", "lv_dm_path":"/dev/mapper/lpcsi-snap.pv--1.1765630000"},
            {"lv_name":"vol.pv-1", "lv_uuid":"UVGUYq-r1lq-U3rB-lJKH-nPgV-cr0f-XXdJ0g", "thin_id":"1", "lv_kernel_major":"252", "lv_kernel_minor":"4", "lv_dm_path":"/dev/mapper/lpcsi-vol.pv--1"}
        ]}]}"#;
        let identities = parse_identities(report).unwrap();
        let volume = &identities["vol.pv-1"];
        assert_eq!((volume.uuid.as_str(), volume.thin_id), ("UVGUYq-r1lq-U3rB-lJKH-nPgV-cr0f-XXdJ0g", Some(1)));
        assert_eq!(volume.device, Some((252, 4)));
        let snapshot = &identities["snap.pv-1.1765630000"];
        assert_eq!((snapshot.thin_id, snapshot.device), (Some(2), None), "not active: no device");
        let metadata = &identities["pool_tmeta"];
        assert_eq!((metadata.thin_id, metadata.device), (None, Some((252, 0))));
        assert_eq!(metadata.path, Path::new("/dev/mapper/lpcsi-pool_tmeta"));
        assert_eq!(identities["pool"].thin_id, None);
    }

    /// What LVM 2.03.31 printed of the metadata of a thin pool, of a volume in it, and of a thin
    /// pool that is not active.
    const METADATA: &str = r#"  {
      "report": [
          {
              "lv": [
                  {"lv_name":"pool", "lv_size":"3221225472", "lv_attr":"twi-aotz--", "pool_lv":"", "data_percent":"0.00", "lv_active":"active", "metadata_percent":"10.33", "lv_metadata_size":"16777216"},
                  {"lv_name":"vol.pv-1", "lv_size":"1073741824", "lv_attr":"Vwi-a-tz--", "pool_lv":"pool", "data_percent":"0.00", "lv_active":"active", "metadata_percent":"", "lv_metadata_size":""},
                  {"lv_name":"asleep", "lv_size":"3221225472", "lv_attr":"twi---tz--", "pool_lv":"", "data_percent":"", "lv_active":"", "metadata_percent":"", "lv_metadata_size":"16777216"}
              ]
          }
      ]
  }"#;

    #[test]
    fn metadata_of_a_thin_pool_is_read_when_the_pool_says_how_full_it_is() {
        let metadata = parse_metadata(METADATA).unwrap();
        assert_eq!(metadata.get("pool"), Some(&Metadata { size_bytes: 16 << 20, percent: 10.33 }));
        // A volume has none, and a pool that is not active does not say what of its is written.
        assert_eq!(metadata.len(), 1);
        // A report without these columns is one without metadata, not an error.
        assert!(parse_metadata(REPORT).unwrap().is_empty());
    }

    #[test]
    fn report_that_is_not_one_is_an_error() {
        assert_eq!(parse_volumes("").unwrap_err().kind(), io::ErrorKind::InvalidData);
        assert_eq!(parse_volumes(r#"{"log":[]}"#).unwrap_err().kind(), io::ErrorKind::InvalidData);
        assert_eq!(parse_volumes(r#"{"report":[{"lv":[]}]}"#).unwrap(), []);
    }

    #[test]
    fn volume_that_takes_no_writes_is_told_by_its_attributes() {
        let reported = |attr: &str| {
            let json = format!(r#"{{"report": [{{"lv": [{{"lv_name": "incoming.pv-1", "lv_attr": "{attr}"}}]}}]}}"#);
            parse_volumes(&json).unwrap().remove(0)
        };
        assert!(reported("Vri-a-tz--").is_read_only());
        assert!(!reported("Vwi-a-tz--").is_read_only());
        // Activated read-only by the configuration of LVM: the volume itself is writable.
        assert!(!reported("VRi-a-tz--").is_read_only());
    }

    #[test]
    fn target_of_the_kernel_is_found_by_its_whole_name() {
        let targets =
            "snapshot-merge   v1.5.0\nsnapshot-origin  v1.9.0\nthin-pool        v1.24.0\nthin             v1.24.0\n";
        assert!(parse_targets(targets, "thin"));
        assert!(parse_targets(targets, "thin-pool"));
        // What LVM asks for before it makes a snapshot, of a thin volume too.
        assert!(!parse_targets(targets, "snapshot"));
        assert!(parse_targets(&format!("{targets}snapshot         v1.16.0\n"), "snapshot"));
        assert!(!parse_targets("", "snapshot"));
    }

    #[test]
    fn mapped_bytes_of_a_volume_are_read_from_the_status_of_its_device() {
        let status = "lpcsi-vol.pv--1: 0 2097152 thin 614400 2097151\nlpcsi-vol.pv--2: 0 8192 thin 0 -\n";
        let report = Report { volumes: parse_volumes(REPORT).unwrap(), mapped: parse_mapped(status) };
        let volume = report.volume("vol.pv-1").unwrap();
        assert_eq!(report.mapped_bytes(volume), Some(614400 * 512));
        assert_eq!(report.mapped_bytes(report.volume("trash.pv-2.1765630000").unwrap()), None);
        assert_eq!(parse_mapped("lpcsi-vol.pv--2: 0 8192 thin 0 -")["lpcsi-vol.pv--2"], 0);
        assert!(parse_mapped("No devices found\n").is_empty());
    }

    #[test]
    fn failure_of_a_program_is_told_without_the_warnings() {
        let stderr = b"  WARNING: This metadata update is NOT backed up.\n  Volume group \"vg\" not found\n  Cannot process volume group vg\n";
        assert_eq!(said(stderr, b""), "Volume group \"vg\" not found; Cannot process volume group vg");
        assert_eq!(said(b"  WARNING: only this\n", b""), "WARNING: only this");
        assert_eq!(said(b"", b"told on the other stream\n"), "told on the other stream");
        assert_eq!(said(b"", b""), "failed and said nothing");
    }

    #[test]
    fn xfs_is_made_for_the_kernel_of_the_node() {
        let directory = std::env::temp_dir().join(format!("local-path-csi-tools-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory).unwrap();
        for name in
            ["lts_4.19.conf", "lts_5.4.conf", "lts_5.10.conf", "lts_6.1.conf", "lts_6.12.conf", "dax_x86_64.conf"]
        {
            std::fs::write(directory.join(name), "").unwrap();
        }
        let chosen = |release: &str| {
            let path = xfs_configuration(&directory, release)?;
            Some(path.file_name()?.to_str()?.to_string())
        };
        assert_eq!(chosen("6.1.0-28-amd64").as_deref(), Some("lts_6.1.conf"));
        assert_eq!(chosen("5.15.0-130-generic").as_deref(), Some("lts_5.10.conf"), "5.10 sorts after 5.4");
        assert_eq!(chosen("7.0.0-48-generic").as_deref(), Some("lts_6.12.conf"));
        assert_eq!(chosen("4.18.0-553.el8"), None, "older than everything there is");
        assert_eq!(chosen("not a version"), None);
        std::fs::remove_dir_all(&directory).unwrap();
        assert_eq!(xfs_configuration(&directory, "6.1.0"), None, "no configurations at all");
    }
}
