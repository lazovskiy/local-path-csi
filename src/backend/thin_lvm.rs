//! A pool whose volumes are thin logical volumes of LVM. Each volume has a filesystem of its own,
//! or is given to the pod as a block device.
//!
//! The administrator creates the volume group and the thin pool. The driver creates only its
//! volumes in the group. It never touches a logical volume that it did not name. The name of a
//! logical volume says what it is:
//!
//! - `vol.<pv>`: a volume;
//! - `new.<pv>`: a volume that is being created;
//! - `trash.<pv>.<expiry>`: a volume in the trash, kept until `<expiry>` (Unix seconds);
//! - `incoming.<pv>`: the copy of a volume that is moving to this node;
//! - `snap.<pv>.<time>`: a snapshot that another node reads to make its copy.
//!
//! The passport of a volume is stored in the tags of its logical volume. The contract is in
//! `docs/design/thin-lvm.md`.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Condvar, Mutex, PoisonError};

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;

use super::{Access, Backend, Fill, Lack, Params, Trashed};
use crate::tools::{self, LogicalVolume};
use crate::{api, blocks, config, mount, pool, quota};
use rustix::mount::MountFlags;

/// The directory where the agent mounts a volume for its own work: to set the mode of the root
/// directory of a new volume, to grow a filesystem, and to test-mount a copy. A mount under this
/// directory does not count as a use of the volume.
pub const PRIVATE_MOUNTS: &str = "/run/local-path-csi/mounts";

/// The filesystem of a volume whose StorageClass sets no `fsType`.
pub const DEFAULT_FILESYSTEM: &str = "ext4";

/// The directory of the device nodes.
const NODES: &str = "/dev";

const VOLUME: &str = "vol.";
const NEW: &str = "new.";
const TRASH: &str = "trash.";
const INCOMING: &str = "incoming.";
const SNAPSHOT: &str = "snap.";

/// The longest device name that device-mapper accepts.
const DEVICE_NAME: usize = 127;

/// The longest tag that the driver writes. LVM documents a limit of 1024 characters for a tag, and
/// every character of a tag takes space in the metadata of the volume group.
pub const TAG: usize = 1024;

/// The name parts that LVM uses for its own hidden volumes. The driver refuses a volume name that
/// contains one of them.
const RESERVED: [&str; 15] = [
    "_cdata", "_cmeta", "_corig", "_cpool", "_cvol", "_imeta", "_iorig", "_mimage", "_mlog", "_pmspare", "_rimage",
    "_rmeta", "_tdata", "_tmeta", "_vdata",
];

const TAG_CLAIM: &str = "claim=";
const TAG_CLASS: &str = "class=";
const TAG_MOBILITY: &str = "mobility=";
const TAG_ACCESS: &str = "access=";
const TAG_MODE: &str = "mode=";
const TAG_GRACE: &str = "grace=";
const TAG_SIZE: &str = "size=";
const TAG_FILESYSTEM: &str = "fs=";
const TAG_BLOCK: &str = "block";
const TAG_OPTIONS: &str = "options=";
const TAG_MOVES: &str = "moves=";
/// On a trash entry: the bytes that the volume occupied when it was moved to the trash.
const TAG_USED: &str = "used=";

/// On the copy of a volume that is moving to this node: the copy is complete.
const TAG_SEALED: &str = "sealed";
/// On the copy of a volume that is moving to this node: the UUID of the snapshot that the copy is
/// equal to.
const TAG_BASE: &str = "base=";
/// On the copy of a volume that is moving to this node: the pass that opened the copy last. Only
/// this pass may record which snapshot the copy is equal to.
const TAG_PASS: &str = "pass=";

/// On the copy of a volume that is moving to this node: the kernel of this node has mounted the
/// filesystem of the copy successfully.
const TAG_MOUNTS: &str = "mounts";

/// The tags of a copy that become invalid when a new pass opens the copy.
const PASS_TAGS: [&str; 3] = [TAG_SEALED, TAG_BASE, TAG_PASS];
/// On a copy that is written as a tree of files: the filesystem that was created on the copy for
/// that.
const TAG_TREE: &str = "tree=";

/// All tags that belong to a copy. After the copy becomes the volume, these tags are still on it,
/// and `maintain` removes them.
const COPY_TAGS: [&str; 5] = [TAG_SEALED, TAG_BASE, TAG_MOUNTS, TAG_PASS, TAG_TREE];

/// The tags that make up a passport. The size is the last one. An expansion ends with the write of
/// the new `size=` tag, so a `size=` tag that differs from the wanted size shows an expansion that
/// is still to do or was not completed.
const PASSPORT_TAGS: [&str; 11] = [
    TAG_CLAIM,
    TAG_CLASS,
    TAG_MOBILITY,
    TAG_ACCESS,
    TAG_MODE,
    TAG_GRACE,
    TAG_FILESYSTEM,
    TAG_BLOCK,
    TAG_OPTIONS,
    TAG_MOVES,
    TAG_SIZE,
];

/// Returns the name that device-mapper gives to the device of a logical volume: the group name and
/// the volume name joined with `-`, where every `-` inside the two names is doubled.
fn device_name(group: &str, volume: &str) -> String {
    format!("{}-{}", group.replace('-', "--"), volume.replace('-', "--"))
}

/// Returns whether `group` can store a volume with this name. LVM must accept the name. Also,
/// device-mapper must accept the longest name that the driver builds from it: a trash entry,
/// `trash.<pv>.<expiry>`, with ten digits of expiry.
pub fn valid_name(group: &str, volume: &str) -> bool {
    let longest = format!("{TRASH}{volume}.{}", "9".repeat(10));
    config::lvm_name(volume)
        && !RESERVED.iter().any(|reserved| volume.contains(reserved))
        && device_name(group, &longest).len() <= DEVICE_NAME
}

/// Returns the word that the API uses for a value, for example `Floating` or `ReadWriteOncePod`.
fn word<T: serde::Serialize>(value: &T) -> Option<String> {
    serde_json::to_value(value).ok()?.as_str().map(str::to_string)
}

fn from_word<T: serde::de::DeserializeOwned>(word: &str) -> Option<T> {
    serde_json::from_value(serde_json::Value::String(word.to_string())).ok()
}

/// Returns the tag that stores the mount options of a volume. The options are encoded in base64,
/// because LVM allows no comma, space or quote in a tag, and a mount option may contain any of
/// them.
pub fn options_tag(options: &[String]) -> String {
    let json = serde_json::to_string(options).expect("a list of strings serializes");
    format!("{TAG_OPTIONS}{}", BASE64.encode(json))
}

/// Returns the tags that store `passport` on its logical volume, one field per tag. What the
/// logical volume shows by itself is not stored: its name, its pool and its node.
pub fn passport_tags(passport: &api::Passport) -> Vec<String> {
    let spec = &passport.spec;
    let mut tags = Vec::new();
    if let Some(claim) = &spec.claim {
        tags.push(format!("{TAG_CLAIM}{}/{}", claim.namespace, claim.name));
    }
    if let Some(class) = &spec.storage_class {
        tags.push(format!("{TAG_CLASS}{class}"));
    }
    tags.extend(word(&spec.mobility).map(|mobility| format!("{TAG_MOBILITY}{mobility}")));
    tags.extend(word(&spec.access_mode).map(|access| format!("{TAG_ACCESS}{access}")));
    tags.push(format!("{TAG_MODE}{}", spec.dir_mode));
    tags.push(format!("{TAG_GRACE}{}", spec.delete_grace_seconds));
    match spec.volume_mode {
        api::VolumeMode::Block => tags.push(TAG_BLOCK.to_string()),
        _ => tags.push(format!("{TAG_FILESYSTEM}{}", spec.fs_type.as_deref().unwrap_or(DEFAULT_FILESYSTEM))),
    }
    if !spec.mount_options.is_empty() {
        tags.push(options_tag(&spec.mount_options));
    }
    tags.push(format!("{TAG_MOVES}{}", passport.moves));
    tags.push(format!("{TAG_SIZE}{}", spec.size_bytes));
    tags
}

/// Returns the value of the tag that starts with `prefix`.
fn tagged<'a>(tags: &'a [String], prefix: &str) -> Option<&'a str> {
    tags.iter().find_map(|tag| tag.strip_prefix(prefix))
}

/// Builds the passport of volume `name` of pool `pool` from the tags of its logical volume. Returns
/// `None` when the tags are not a complete passport: the driver did not create the logical volume,
/// or somebody changed its tags by hand. `spec.node` is left empty, because the volume is on the
/// node where it is found.
pub fn read_passport(pool: &str, name: &str, volume: &LogicalVolume) -> Option<api::Passport> {
    let tags = &volume.tags;
    let block = tags.iter().any(|tag| tag == TAG_BLOCK);
    let fs_type = tagged(tags, TAG_FILESYSTEM).map(str::to_string);
    if block == fs_type.is_some() {
        return None;
    }
    let mount_options = match tagged(tags, TAG_OPTIONS) {
        Some(encoded) => serde_json::from_slice(&BASE64.decode(encoded).ok()?).ok()?,
        None => Vec::new(),
    };
    let claim = match tagged(tags, TAG_CLAIM) {
        Some(claim) => {
            let (namespace, name) = claim.split_once('/')?;
            Some(api::Claim { namespace: namespace.to_string(), name: name.to_string() })
        }
        None => None,
    };
    let spec = api::LocalPathVolumeSpec {
        pool: pool.to_string(),
        size_bytes: tagged(tags, TAG_SIZE)?.parse().ok()?,
        mobility: from_word(tagged(tags, TAG_MOBILITY)?)?,
        node: String::new(),
        inodes_per_gib: 0,
        dir_mode: tagged(tags, TAG_MODE)?.to_string(),
        delete_grace_seconds: tagged(tags, TAG_GRACE)?.parse().ok()?,
        access_mode: from_word(tagged(tags, TAG_ACCESS)?)?,
        storage_class: tagged(tags, TAG_CLASS).map(str::to_string),
        claim,
        fs_type,
        volume_mode: if block { api::VolumeMode::Block } else { api::VolumeMode::Filesystem },
        mount_options,
    };
    Some(api::Passport { name: name.to_string(), spec, moves: tagged(tags, TAG_MOVES)?.parse().ok()? })
}

/// Returns the paths where the device node of the block device `device` (major and minor numbers)
/// is bind-mounted. A `Block` volume is given to a pod as a bind mount of its device node. In
/// `mountinfo` such a mount is a mount of the filesystem that holds the node, and its line names
/// that filesystem and not the device. So the function takes all mounts of that filesystem and
/// keeps those whose mount point is this block device.
fn bound_nodes(mountinfo: &str, device: (u32, u32)) -> Vec<PathBuf> {
    let Ok(nodes) = std::fs::metadata(NODES) else { return Vec::new() };
    let filesystem = (rustix::fs::major(nodes.dev()), rustix::fs::minor(nodes.dev()));
    let is_the_device = |at: &PathBuf| match std::fs::metadata(at) {
        Ok(found) => {
            found.file_type().is_block_device()
                && (rustix::fs::major(found.rdev()), rustix::fs::minor(found.rdev())) == device
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => false,
        // A mount point that cannot be checked counts as a use of the volume. An operation that
        // needs an unused volume must not run when this is uncertain.
        Err(_) => true,
    };
    pool::mounts_of_device(mountinfo, filesystem).into_iter().filter(is_the_device).collect()
}

/// Returns the node `dm-N` in the directory `nodes`. This is the name that the kernel gives to the
/// device-mapper device `numbers` (major and minor). On a node with udev, the udev rules apply to
/// this node and give it the group `disk` and its mode. The node that LVM creates without udev
/// belongs to root only. Returns `None` when there is no such node or when it is not this device,
/// for example in a container whose `/dev` nothing fills.
fn kernel_node(nodes: &Path, numbers: (u32, u32)) -> Option<PathBuf> {
    let node = nodes.join(format!("dm-{}", numbers.1));
    let found = std::fs::metadata(&node).ok()?;
    let is_the_device = found.file_type().is_block_device()
        && (rustix::fs::major(found.rdev()), rustix::fs::minor(found.rdev())) == numbers;
    is_the_device.then_some(node)
}

fn busy(volume: &str, at: &Path) -> io::Error {
    io::Error::new(io::ErrorKind::ResourceBusy, format!("volume {volume} is still given to a pod at {}", at.display()))
}

/// Returns the tag changes that turn the tags `has` into the passport tags `wanted`: the tags to
/// add and the tags to remove. Tags that belong neither to a passport nor to a copy are kept.
fn tag_changes(has: &[String], wanted: &[String]) -> (Vec<String>, Vec<String>) {
    let of_passport = |tag: &&String| PASSPORT_TAGS.iter().chain(&COPY_TAGS).any(|prefix| tag.starts_with(prefix));
    let add = wanted.iter().filter(|tag| !has.contains(tag)).cloned().collect();
    let remove = has.iter().filter(of_passport).filter(|tag| !wanted.contains(tag)).cloned().collect();
    (add, remove)
}

/// Returns the mount options for a filesystem of a thin pool: the options of the PersistentVolume
/// plus `discard`. Without `discard` the space that a volume frees never returns to the pool. Fails
/// when the options contain `nodiscard`.
pub fn mount_options(asked: &[String]) -> io::Result<mount::Options> {
    let mut options = mount::options(asked);
    let mut data: Vec<&str> = options.data.split(',').filter(|option| !option.is_empty()).collect();
    if data.contains(&"nodiscard") {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "mount option nodiscard is not taken: what a volume of a thin pool frees has to come back to the pool",
        ));
    }
    if !data.contains(&"discard") {
        data.insert(0, "discard");
    }
    options.data = data.join(",");
    Ok(options)
}

/// Returns the mount options for a test mount of a copy, and for reading a snapshot in `tree`:
/// read-only and without a replay of the journal. A replay writes to the device, and a read-only
/// device does not allow that. For XFS, `nouuid` allows a filesystem whose UUID is the same as the
/// UUID of a mounted filesystem: the volume may have been on this node before.
fn trial_options(filesystem: &str) -> mount::Options {
    let data = match filesystem {
        "xfs" => "norecovery,nouuid",
        "ext4" => "noload",
        _ => "",
    };
    mount::Options { flags: MountFlags::RDONLY, data: data.to_string(), read_only: true }
}

/// Unmounts `at`. If the mount is busy, retries for up to 5 seconds: an rsync that was stopped a
/// moment ago still has the filesystem open.
fn unmount_when_free(at: &Path) -> io::Result<()> {
    let mut tries = 0;
    loop {
        match mount::unmount(at) {
            Err(error) if error.kind() == io::ErrorKind::ResourceBusy && tries < 50 => {
                tries += 1;
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
            done => return done,
        }
    }
}

/// The volumes that somebody works on now. The agent, a call from the kubelet and a pass that grows
/// a filesystem must not work on the same volume at the same time: one would mount what another is
/// unmounting.
static HELD: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());
static RELEASED: Condvar = Condvar::new();

struct Held(String);

/// Waits until nobody else works on the volume, then locks it. The lock is released when the
/// returned value is dropped.
fn hold(group: &str, volume: &str) -> Held {
    let key = format!("{group}/{volume}");
    let mut held = HELD.lock().unwrap_or_else(PoisonError::into_inner);
    while held.contains(&key) {
        held = RELEASED.wait(held).unwrap_or_else(PoisonError::into_inner);
    }
    held.insert(key.clone());
    Held(key)
}

impl Drop for Held {
    fn drop(&mut self) {
        HELD.lock().unwrap_or_else(PoisonError::into_inner).remove(&self.0);
        RELEASED.notify_all();
    }
}

/// The closed thin pools, by `<group>/<pool>`, with what each pool was short of at the last check.
/// See [`Fill::closed`]. The map belongs to the whole process, so every check of a pool sees the
/// state that the previous check left. After a restart of the agent the map is empty: a pool that
/// is not full is then open, even if it was closed before.
static CLOSED: Mutex<BTreeMap<String, Lack>> = Mutex::new(BTreeMap::new());

fn not_found(what: String) -> io::Error {
    io::Error::new(io::ErrorKind::NotFound, what)
}

pub struct ThinLvm {
    settings: config::ThinPool,
    /// The pool in the form that the agent uses for every pool.
    pool: config::Pool,
    mounts: PathBuf,
}

impl ThinLvm {
    pub fn new(settings: config::ThinPool) -> Self {
        Self { pool: settings.as_pool(), settings, mounts: PathBuf::from(PRIVATE_MOUNTS) }
    }

    fn group(&self) -> &str {
        &self.settings.volume_group
    }

    /// Returns `<group>/<volume>`, the form in which LVM commands name a logical volume.
    fn path(&self, logical_volume: &str) -> String {
        format!("{}/{logical_volume}", self.group())
    }

    fn change(&self, command: &str, args: &[&str]) -> io::Result<()> {
        tools::change(self.group(), command, args)
    }

    /// Returns the logical volume `name` of this thin pool from a new LVM report.
    fn fresh(&self, name: &str) -> io::Result<Option<LogicalVolume>> {
        let report = tools::report(self.group(), true)?;
        Ok(report.volume(name).filter(|volume| volume.pool == self.settings.thin_pool).cloned())
    }

    /// Returns the logical volume `name` of this thin pool from a cached LVM report, which is at
    /// most a few seconds old.
    fn recent(&self, name: &str) -> io::Result<Option<LogicalVolume>> {
        let report = tools::report(self.group(), false)?;
        Ok(report.volume(name).filter(|volume| volume.pool == self.settings.thin_pool).cloned())
    }

    /// Returns the logical volume `name`, and activates it first if it is not active. Fails when it
    /// does not exist.
    fn active(&self, name: &str) -> io::Result<LogicalVolume> {
        let gone = || not_found(format!("logical volume {} does not exist", self.path(name)));
        let volume = self.fresh(name)?.ok_or_else(gone)?;
        if volume.active {
            return Ok(volume);
        }
        self.change("lvchange", &["-ay", "-K", &self.path(name)])?;
        self.fresh(name)?.ok_or_else(gone)
    }

    /// Returns the device node of an active logical volume, after a check that the node really is
    /// this device. The check is needed on a node with udev, because then both udev and LVM create
    /// nodes in `/dev`.
    fn device(&self, volume: &LogicalVolume) -> io::Result<PathBuf> {
        self.node(&volume.name, volume.device, &volume.path)
    }

    /// Does the work of [`ThinLvm::device`] for the logical volume `name`, whose device has the
    /// numbers `numbers` and the node `path`. If the node is missing or is another device, runs
    /// `vgmknodes` and checks again.
    fn node(&self, name: &str, numbers: Option<(u32, u32)>, path: &Path) -> io::Result<PathBuf> {
        let numbers =
            numbers.ok_or_else(|| io::Error::other(format!("logical volume {} is not active", self.path(name))))?;
        let is_the_device = |path: &Path| -> io::Result<bool> {
            let metadata = std::fs::metadata(path)?;
            let found = (rustix::fs::major(metadata.rdev()), rustix::fs::minor(metadata.rdev()));
            Ok(metadata.file_type().is_block_device() && found == numbers)
        };
        match is_the_device(path) {
            Ok(true) => return Ok(path.to_path_buf()),
            // Nobody has created the node, or it is the node of a device that no longer exists.
            Ok(false) | Err(_) => self.change("vgmknodes", &[self.group()])?,
        }
        if is_the_device(path)? {
            return Ok(path.to_path_buf());
        }
        Err(io::Error::other(format!(
            "{} is not the device {}:{} of logical volume {}",
            path.display(),
            numbers.0,
            numbers.1,
            self.path(name)
        )))
    }

    /// Mounts the filesystem of `device` writable in a private directory of the agent, runs `work`
    /// with the mount point, and unmounts.
    fn privately<T>(
        &self,
        volume: &str,
        device: &Path,
        filesystem: &str,
        work: impl FnOnce(&Path) -> io::Result<T>,
    ) -> io::Result<T> {
        let at = self.mounts.join(volume);
        std::fs::create_dir_all(&at)?;
        // Remove the mount that an earlier attempt may have left there.
        mount::unmount(&at)?;
        mount::filesystem(device, &at, filesystem, &mount_options(&[])?)
            .map_err(|e| io::Error::new(e.kind(), format!("cannot mount {} as {filesystem}: {e}", device.display())))?;
        let done = work(&at);
        let unmounted = mount::unmount(&at);
        let _ = std::fs::remove_dir(&at);
        let done = done?;
        unmounted?;
        Ok(done)
    }

    /// Removes the logical volume `new.<pv>` that an unfinished creation of `volume` left.
    fn drop_unfinished(&self, volume: &str) -> io::Result<()> {
        let unfinished = format!("{NEW}{volume}");
        if self.fresh(&unfinished)?.is_some() {
            self.change("lvremove", &["-f", &self.path(&unfinished)])?;
        }
        Ok(())
    }

    /// Creates the volume: with the filesystem `filesystem`, or as an empty device when
    /// `filesystem` is `None`. The logical volume is created as `new.<pv>`. It gets the name
    /// `vol.<pv>` only when it has its passport and, for a volume with a filesystem, the filesystem
    /// and the mode of its root directory.
    fn create(
        &self,
        volume: &str,
        filesystem: Option<&str>,
        size_bytes: u64,
        mode: u32,
        tags: &[String],
    ) -> io::Result<()> {
        self.drop_unfinished(volume)?;
        let (unfinished, size) = (format!("{NEW}{volume}"), format!("{size_bytes}b"));
        let mut args = vec!["--yes", "--type", "thin", "-V", &size, "--thinpool", &self.settings.thin_pool];
        args.extend(["-n", &unfinished]);
        args.extend(tags.iter().flat_map(|tag| ["--addtag", tag.as_str()]));
        args.push(self.group());
        self.change("lvcreate", &args)?;
        // A block volume needs no preparation. The thin pool zeroes the blocks that it gives out,
        // so the device reads as zeros.
        if let Some(filesystem) = filesystem {
            let created = self.active(&unfinished)?;
            let device = self.device(&created)?;
            tools::make_filesystem(filesystem, &device)?;
            // This mount also proves that the kernel of this node can mount the new filesystem,
            // before the volume has any data.
            self.privately(volume, &device, filesystem, |root| {
                std::fs::set_permissions(root, std::fs::Permissions::from_mode(mode))
            })?;
        }
        self.change("lvrename", &[self.group(), &unfinished, &format!("{VOLUME}{volume}")])
    }

    /// Makes an existing volume match its record: it is active, it has the size `size_bytes`, and
    /// its tags are the passport `tags`.
    fn maintain(&self, volume: &str, found: &LogicalVolume, size_bytes: u64, tags: &[String]) -> io::Result<()> {
        let name = &found.name;
        let mut current = found.clone();
        if !current.active {
            current = self.active(name)?;
        }
        let recorded = tagged(&current.tags, TAG_SIZE).and_then(|size| size.parse::<u64>().ok());
        let wanted = tagged(tags, TAG_SIZE).and_then(|size| size.parse::<u64>().ok());
        // The `size=` tag is written as the last step of an expansion. If it differs from the
        // wanted size, an expansion is still to do or was not completed.
        if current.size_bytes < size_bytes || recorded != wanted {
            if current.size_bytes < size_bytes {
                self.change("lvextend", &["-L", &format!("{size_bytes}b"), &self.path(name)])?;
                current = self.active(name)?;
            }
            // Grow the filesystem here only when the volume is mounted. For a volume that is not
            // mounted, `mount` grows the filesystem when a pod gets the volume.
            let mountinfo = std::fs::read_to_string("/proc/self/mountinfo")?;
            let in_use = current.device.is_some_and(|device| !self.mounts_of(&mountinfo, device).is_empty());
            if let Some(filesystem) = tagged(&current.tags, TAG_FILESYSTEM).filter(|_| in_use) {
                let (device, size) = (self.device(&current)?, current.size_bytes);
                self.privately(volume, &device, filesystem, |at| {
                    tools::grow_filesystem(filesystem, &device, at, size)
                })?;
            }
        }
        // The volume got another StorageClass with another `dirMode`: set the new mode on the root
        // directory. The tag is written after the mode, so if the agent stops between the two
        // steps, the next call sets the mode again. The modes are compared as numbers, not as text:
        // `770` and `0770` are the same mode.
        let octal = |tags: &[String]| tagged(tags, TAG_MODE).and_then(|mode| u32::from_str_radix(mode, 8).ok());
        let (kept, wanted) = (octal(&current.tags), octal(tags));
        let mode = wanted.filter(|wanted| kept.is_some_and(|kept| kept != *wanted));
        if let (Some(mode), Some(filesystem)) = (mode, tagged(&current.tags, TAG_FILESYSTEM)) {
            let device = self.device(&current)?;
            self.privately(volume, &device, filesystem, |at| {
                std::fs::set_permissions(at, std::fs::Permissions::from_mode(mode))
            })?;
        }
        let (add, remove) = tag_changes(&current.tags, tags);
        self.retag(&self.path(name), &add, &remove)
    }

    /// Returns the paths where the device `device` (major and minor numbers) is given to pods: the
    /// mounts of its filesystem and the bind mounts of its device node. The private mounts of the
    /// agent are left out.
    fn mounts_of(&self, mountinfo: &str, device: (u32, u32)) -> Vec<PathBuf> {
        let mut mounts = pool::mounts_of_device(mountinfo, device);
        mounts.extend(bound_nodes(mountinfo, device));
        mounts.into_iter().filter(|at| !at.starts_with(&self.mounts)).collect()
    }

    /// Returns `Err` while a pod has the volume. LVM itself refuses to deactivate or remove a
    /// device that is open, and a mounted filesystem keeps its device open. But the device node of
    /// a `Block` volume that is bind-mounted for a pod is not open until a process opens it, so
    /// this check is needed.
    fn unused(&self, volume: &str, found: &LogicalVolume) -> io::Result<()> {
        let Some(device) = found.device else { return Ok(()) };
        let mountinfo = std::fs::read_to_string("/proc/self/mountinfo")?;
        match self.mounts_of(&mountinfo, device).first() {
            Some(at) => Err(busy(volume, at)),
            None => Ok(()),
        }
    }

    /// Returns the thin pool, or `Ok(None)` when it does not exist. Returns `Err` with the reason
    /// when the thin pool exists but cannot hold volumes.
    fn thin_pool(&self) -> Result<Option<LogicalVolume>, String> {
        let (group, name) = (self.group(), &self.settings.thin_pool);
        let report = match tools::report(group, false) {
            Ok(report) => report,
            Err(error) => {
                return match tools::group_exists(group) {
                    Ok(false) => Ok(None),
                    _ => Err(format!("LVM cannot be asked about volume group {group}: {error}")),
                };
            }
        };
        let Some(mut thin_pool) = report.volume(name).cloned() else { return Ok(None) };
        if !thin_pool.is_thin_pool() {
            return Err(format!("{} is not a thin pool", self.path(name)));
        }
        if !thin_pool.active {
            let activated = self.change("lvchange", &["-ay", &self.path(name)]);
            activated.map_err(|error| format!("thin pool {} cannot be activated: {error}", self.path(name)))?;
            let again = tools::report(group, true).map_err(|error| error.to_string())?;
            thin_pool = again.volume(name).cloned().ok_or_else(|| format!("{} is gone", self.path(name)))?;
        }
        if !thin_pool.zero {
            return Err(format!(
                "thin pool {0} does not zero the blocks it hands out, and a volume could read what a removed one left there: run lvchange --zero y {0}",
                self.path(name)
            ));
        }
        if thin_pool.discards == "ignore" {
            return Err(format!(
                "thin pool {0} ignores discards, and what a volume frees would never come back to it: run lvchange --discards passdown {0}",
                self.path(name)
            ));
        }
        // LVM requires the `snapshot` target before it creates any snapshot, also a snapshot of a
        // thin volume. Without the target no volume of the pool can be copied to another node.
        match tools::has_target("snapshot") {
            Ok(true) => {}
            Ok(false) => {
                return Err(format!(
                    "the kernel has no snapshot target of device-mapper, and no volume of thin pool {} could be copied to another node: run modprobe dm_snapshot on the node",
                    self.path(name)
                ));
            }
            Err(error) => return Err(format!("the kernel cannot be asked about its device-mapper targets: {error}")),
        }
        Ok(Some(thin_pool))
    }

    /// Returns what the thin pool lacks when it is closed (it takes no more volumes), or `None`
    /// when it is open. The pool is closed when it is full now, or when it was full before and is
    /// still short of space. The result is recorded in [`CLOSED`] for the next call.
    fn closed(&self) -> Option<Lack> {
        let now = self.fill().ok().flatten();
        let key = self.path(&self.settings.thin_pool);
        let mut closed = CLOSED.lock().unwrap_or_else(PoisonError::into_inner);
        let lack = Fill::closed_by(&self.settings.fill, closed.get(&key).copied(), now.as_ref());
        match lack {
            Some(lack) => closed.insert(key, lack),
            None => closed.remove(&key),
        };
        lack
    }

    /// Returns the message that is reported for the thin pool while it is closed because of `lack`.
    /// The text stays the same while the pool is closed, so the reported status of the node changes
    /// only when the pool closes or opens, not with every percent.
    fn closed_message(&self, lack: Lack) -> String {
        let path = self.path(&self.settings.thin_pool);
        let (what, short, way_out) = match lack {
            Lack::Data => (
                "data",
                self.settings.fill.short_of_data,
                format!("free some of it, or extend the pool with lvextend -L +<size> {path}"),
            ),
            Lack::Metadata => (
                "metadata",
                self.settings.fill.short_of_metadata,
                format!("extend it with lvextend --poolmetadatasize +<size> {path}"),
            ),
        };
        format!(
            "thin pool {path} is short of {what}: it was full, and takes no more volumes until more than {}% of its {what} is free; {way_out}",
            100.0 - short
        )
    }

    /// Returns the message that says why no snapshot is taken of a volume in use, in a pool that is
    /// short of `lack`.
    fn no_snapshot(&self, lack: Lack) -> String {
        let (what, short) = match lack {
            Lack::Data => ("data", self.settings.fill.short_of_data),
            Lack::Metadata => ("metadata", self.settings.fill.short_of_metadata),
        };
        format!(
            "thin pool {} has less than {}% of its {what} left: no copy is made of a volume in use until it has room",
            self.path(&self.settings.thin_pool),
            100.0 - short
        )
    }

    /// Returns the snapshots of `volume` in `report`: the logical volumes `snap.<volume>.<time>`.
    fn snapshots<'a>(&self, report: &'a tools::Report, volume: &str) -> Vec<&'a LogicalVolume> {
        let prefix = format!("{SNAPSHOT}{volume}.");
        let of_volume = |found: &&LogicalVolume| {
            let time = found.name.strip_prefix(&prefix);
            found.pool == self.settings.thin_pool
                && time.is_some_and(|time| !time.is_empty() && time.bytes().all(|b| b.is_ascii_digit()))
        };
        report.volumes.iter().filter(of_volume).collect()
    }

    /// Removes the snapshots of `volume`. The caller must hold the lock of the volume.
    fn drop_snapshots(&self, volume: &str) -> io::Result<()> {
        let report = tools::report(self.group(), true)?;
        for snapshot in self.snapshots(&report, volume) {
            // This fails while a stream still reads the snapshot. A later call succeeds.
            self.change("lvremove", &["-f", &self.path(&snapshot.name)])?;
        }
        Ok(())
    }

    /// Activates the logical volume `name` and returns a [`blocks::Pass`] for it: its device, and
    /// the list of blocks that a copy lacks. `base` is the UUID and the thin id of the snapshot
    /// that the copy is equal to. With `base` the list has only the blocks that differ between that
    /// snapshot and `name`. Without `base` the copy has nothing, and the list has every block that
    /// `name` has mapped.
    fn pass(&self, name: &str, base: Option<(String, u64)>) -> io::Result<blocks::Pass> {
        let snapshot = self.active(name)?;
        let device = self.device(&snapshot)?;
        let identities = tools::identities(self.group())?;
        let unknown = |what: &str| io::Error::other(format!("LVM does not say {what} of {}", self.path(name)));
        let this = identities.get(name).ok_or_else(|| unknown("anything"))?;
        let number = this.thin_id.ok_or_else(|| unknown("the number in its thin pool"))?;
        // The metadata of the thin pool is a hidden logical volume of its own, `<pool>_tmeta`.
        let metadata_name = format!("{}_tmeta", self.settings.thin_pool);
        let metadata = identities.get(&metadata_name).ok_or_else(|| {
            io::Error::other(format!("thin pool {} has no metadata device", self.path(&self.settings.thin_pool)))
        })?;
        let metadata = self.node(&metadata_name, metadata.device, &metadata.path)?;
        // While a thin volume is active, the real thin-pool device is `<group>-<pool>-tpool`. The
        // device `<group>-<pool>` is a layer on top of it.
        let pool_device = format!("{}-tpool", device_name(self.group(), &self.settings.thin_pool));
        let (base_uuid, base_number) = base.unzip();
        let changes = tools::thin_changes(&pool_device, &metadata, base_number, number, snapshot.size_bytes)?;
        let described =
            blocks::Described { token: this.uuid.clone(), base: base_uuid, size_bytes: snapshot.size_bytes };
        Ok(blocks::Pass { described, device, changes })
    }

    /// Changes the tags of the logical volume `path`: removes `remove` and adds `add`.
    fn retag(&self, path: &str, add: &[String], remove: &[String]) -> io::Result<()> {
        if add.is_empty() && remove.is_empty() {
            return Ok(());
        }
        let mut args: Vec<&str> = remove.iter().flat_map(|tag| ["--deltag", tag.as_str()]).collect();
        args.extend(add.iter().flat_map(|tag| ["--addtag", tag.as_str()]));
        args.push(path);
        self.change("lvchange", &args)
    }
}

impl blocks::Volumes for ThinLvm {
    fn snapshot(&self, volume: &str, have: Option<&str>, at_rest: bool) -> io::Result<blocks::Pass> {
        let _held = hold(self.group(), volume);
        let name = format!("{VOLUME}{volume}");
        let report = tools::report(self.group(), true)?;
        let found = report.volume(&name).filter(|found| found.pool == self.settings.thin_pool);
        let found = found.ok_or_else(|| not_found(format!("volume {volume} is not in the pool")))?;
        // The lock of the volume is held here. So a concurrent mount of the volume either waits
        // until the snapshot exists, or is already visible in `mountinfo`.
        let mountinfo = std::fs::read_to_string("/proc/self/mountinfo")?;
        let mounted = found.device.and_then(|device| self.mounts_of(&mountinfo, device).into_iter().next());
        if let Some(at) = mounted {
            if at_rest {
                let what = format!("volume {volume} is still mounted at {}", at.display());
                return Err(io::Error::new(io::ErrorKind::ResourceBusy, what));
            }
            // A snapshot of a mounted volume makes the pool keep the old version of every block
            // that the volume overwrites from now on. So no snapshot is taken of a mounted volume
            // in a pool that is short of space. A snapshot of a volume that is not mounted takes no
            // more space.
            if let Some(lack) = self.fill()?.and_then(|fill| fill.short_by(&self.settings.fill)) {
                return Err(io::Error::new(io::ErrorKind::StorageFull, self.no_snapshot(lack)));
            }
        }
        let identities = tools::identities(self.group())?;
        let snapshots = self.snapshots(&report, volume);
        let uuid_of = |snapshot: &LogicalVolume| identities.get(&snapshot.name).map(|identity| identity.uuid.as_str());
        // Keep the snapshot that the copy is equal to, until the copy records that it is equal to
        // the next one. Every other snapshot belongs to a pass that did not finish, and is removed.
        let base = have.and_then(|have| {
            let equal = snapshots.iter().find(|snapshot| uuid_of(snapshot) == Some(have));
            equal.map(|snapshot| (have, *snapshot))
        });
        for stale in snapshots.iter().filter(|snapshot| base.is_none_or(|(_, base)| base.name != snapshot.name)) {
            self.change("lvremove", &["-f", &self.path(&stale.name)])?;
        }
        let time_of = |snapshot: &LogicalVolume| {
            snapshot.name.rsplit_once('.').and_then(|(_, time)| time.parse::<u64>().ok()).unwrap_or(0)
        };
        // The time in the name is later than the time of the base, so two snapshots that are taken
        // in the same second get different names.
        let time = crate::unix_now().max(base.map(|(_, base)| time_of(base) + 1).unwrap_or(0));
        let made = format!("{SNAPSHOT}{volume}.{time}");
        let base = match base {
            Some((have, base)) => {
                let number = identities.get(&base.name).and_then(|identity| identity.thin_id).ok_or_else(|| {
                    let what = format!("LVM does not say the number of {} in its thin pool", self.path(&base.name));
                    io::Error::other(what)
                })?;
                Some((have.to_string(), number))
            }
            None => None,
        };
        // LVM sets the 'skip activation' flag on a snapshot of a thin volume, so the node does not
        // activate the snapshot by itself. `pass` activates it.
        self.change("lvcreate", &["--yes", "-s", "-n", &made, &self.path(&name)])?;
        let pass = self.pass(&made, base);
        if pass.is_err() {
            let _ = self.change("lvremove", &["-f", &self.path(&made)]);
        }
        pass
    }

    fn kept(&self, volume: &str, token: &str) -> io::Result<blocks::Pass> {
        let _held = hold(self.group(), volume);
        let report = tools::report(self.group(), true)?;
        let identities = tools::identities(self.group())?;
        let is_it = |snapshot: &&&LogicalVolume| identities.get(&snapshot.name).is_some_and(|i| i.uuid == token);
        let snapshots = self.snapshots(&report, volume);
        let snapshot = snapshots.iter().find(is_it).ok_or_else(|| {
            not_found(format!("volume {volume} has no snapshot {token}: the copy is not a copy of what is kept here"))
        })?;
        let mut pass = self.pass(&snapshot.name, None)?;
        pass.described.base = Some(token.to_string());
        Ok(pass)
    }

    fn rest(&self, volume: &str) {
        let _held = hold(self.group(), volume);
        let Ok(report) = tools::report(self.group(), true) else { return };
        for snapshot in self.snapshots(&report, volume).into_iter().filter(|snapshot| snapshot.active) {
            if let Err(error) = self.change("lvchange", &["-an", &self.path(&snapshot.name)]) {
                tracing::warn!(volume, snapshot = %snapshot.name, %error, "cannot deactivate the snapshot");
            }
        }
    }

    fn snapshotted(&self) -> io::Result<Vec<String>> {
        let report = tools::report(self.group(), false)?;
        let volume = |found: &LogicalVolume| {
            let (volume, time) = found.name.strip_prefix(SNAPSHOT)?.rsplit_once('.')?;
            let mine = found.pool == self.settings.thin_pool && time.bytes().all(|b| b.is_ascii_digit());
            (mine && !time.is_empty()).then(|| volume.to_string())
        };
        let volumes: BTreeSet<String> = report.volumes.iter().filter_map(volume).collect();
        Ok(volumes.into_iter().collect())
    }

    fn forget(&self, volume: &str) -> io::Result<()> {
        let _held = hold(self.group(), volume);
        self.drop_snapshots(volume)
    }

    fn base(&self, volume: &str) -> io::Result<Option<String>> {
        let found = self.fresh(&format!("{INCOMING}{volume}"))?;
        Ok(found.and_then(|found| tagged(&found.tags, TAG_BASE).map(str::to_string)))
    }

    fn open(&self, volume: &str, size_bytes: u64, whole: bool, pass: &str) -> io::Result<PathBuf> {
        let _held = hold(self.group(), volume);
        let name = format!("{INCOMING}{volume}");
        let path = self.path(&name);
        // LVM takes sizes in multiples of a sector (512 bytes).
        let size = format!("{}b", size_bytes.div_ceil(512) * 512);
        let opened = format!("{TAG_PASS}{pass}");
        let mut found = self.fresh(&name)?;
        if whole && found.is_some() {
            // The existing copy is equal to no snapshot that the other node knows. Remove it: the
            // new copy starts empty.
            self.change("lvremove", &["-f", &path])?;
            found = None;
        }
        match found {
            None => {
                let pool = &self.settings.thin_pool;
                let (group, tag) = (self.group(), opened.as_str());
                self.change(
                    "lvcreate",
                    &["--yes", "--type", "thin", "-V", &size, "--thinpool", pool, "-n", &name, "--addtag", tag, group],
                )?;
            }
            Some(found) => {
                // From now on the copy is between two snapshots and equal to neither, so the
                // `sealed` and `base=` tags are removed. The copy now belongs to this pass
                // (`pass=`), even if an earlier pass has not finished its last steps yet.
                let stale: Vec<String> = found
                    .tags
                    .iter()
                    .filter(|tag| PASS_TAGS.iter().any(|prefix| tag.starts_with(prefix)) && **tag != opened)
                    .cloned()
                    .collect();
                let add = if found.tags.contains(&opened) { vec![] } else { vec![opened] };
                self.retag(&path, &add, &stale)?;
                if found.size_bytes < size_bytes {
                    self.change("lvextend", &["-L", &size, &path])?;
                }
            }
        }
        let copy = self.active(&name)?;
        self.device(&copy)
    }

    fn confirm(&self, volume: &str, token: &str, pass: &str) -> io::Result<()> {
        let _held = hold(self.group(), volume);
        let name = format!("{INCOMING}{volume}");
        let found = self.fresh(&name)?.ok_or_else(|| not_found(format!("volume {volume} has no copy in the pool")))?;
        // A pass that was stopped can get here after the next pass has opened the copy. Then the
        // copy holds more than this pass wrote and is equal to no snapshot, so the call is refused.
        if !found.tags.contains(&format!("{TAG_PASS}{pass}")) {
            let what = format!("the copy of volume {volume} has been opened by another pass since");
            return Err(io::Error::other(what));
        }
        let (base, is_base) = (format!("{TAG_BASE}{token}"), |tag: &&String| tag.starts_with(TAG_BASE));
        let others: Vec<String> = found.tags.iter().filter(is_base).filter(|tag| **tag != base).cloned().collect();
        let add = if found.tags.contains(&base) { vec![] } else { vec![base] };
        self.retag(&self.path(&name), &add, &others)
    }

    fn try_mount(&self, volume: &str, filesystem: &str) -> io::Result<Option<io::Error>> {
        let _held = hold(self.group(), volume);
        let name = format!("{INCOMING}{volume}");
        let path = self.path(&name);
        let Some(found) = self.fresh(&name)? else { return Ok(None) };
        // A copy that is between two snapshots does not have to be a filesystem that mounts: skip
        // it. Skip also a copy that has mounted before.
        let equals_a_snapshot = tagged(&found.tags, TAG_BASE).is_some();
        if !equals_a_snapshot || found.tags.iter().any(|tag| tag == TAG_MOUNTS) {
            return Ok(None);
        }
        let copy = self.active(&name)?;
        let device = self.device(&copy)?;
        let at = self.mounts.join(volume);
        std::fs::create_dir_all(&at)?;
        // Remove the mount that an earlier attempt may have left there.
        mount::unmount(&at)?;
        // Make the device read-only for the test. Even when ext4 is mounted read-only, it removes
        // the files that were deleted while a pod had them open, and then the copy would no longer
        // be equal to its snapshot. The device may be read-only already: an agent that was stopped
        // in the middle of this test left it so.
        if !found.is_read_only() {
            self.change("lvchange", &["-pr", &path])?;
        }
        let mounted = mount::filesystem(&device, &at, filesystem, &trial_options(filesystem));
        let unmounted = if mounted.is_ok() { mount::unmount(&at) } else { Ok(()) };
        let _ = std::fs::remove_dir(&at);
        let writable = self.change("lvchange", &["-prw", &path]);
        unmounted?;
        writable?;
        if let Err(refused) = mounted {
            let what = format!("cannot mount {} as {filesystem}: {refused}", device.display());
            return Ok(Some(io::Error::new(refused.kind(), what)));
        }
        self.retag(&path, &[TAG_MOUNTS.to_string()], &[])?;
        Ok(None)
    }

    fn copy(&self, volume: &str) -> io::Result<blocks::Copy> {
        let _held = hold(self.group(), volume);
        let pass = self.pass(&format!("{INCOMING}{volume}"), None)?;
        let mapped = blocks::written(&pass.changes);
        Ok(blocks::Copy { device: pass.device, size_bytes: pass.described.size_bytes, mapped })
    }
}

impl Backend for ThinLvm {
    fn pool(&self) -> &config::Pool {
        &self.pool
    }

    fn examine(&self, _mountinfo: &str) -> api::PoolStatus {
        let mut status = api::PoolStatus {
            name: self.pool.name.clone(),
            path: self.path(&self.settings.thin_pool),
            state: api::PoolState::Missing,
            // The size of a volume is enforced: a volume cannot grow past it.
            quota: true,
            fs_type: None,
            capacity_bytes: 0,
            allocatable_bytes: 0,
            available_bytes: 0,
            backend: api::PoolBackend::ThinLvm,
            message: None,
        };
        match self.thin_pool() {
            Ok(None) => {}
            Ok(Some(thin_pool)) => {
                let free = (100.0 - thin_pool.data_percent.unwrap_or(100.0)).clamp(0.0, 100.0) / 100.0;
                status.state = api::PoolState::Ready;
                status.capacity_bytes = thin_pool.size_bytes;
                status.available_bytes = (thin_pool.size_bytes as f64 * free) as u64;
                status.allocatable_bytes = (thin_pool.size_bytes as f64 * self.pool.overcommit) as u64;
                if let Some(lack) = self.closed() {
                    status.allocatable_bytes = 0;
                    status.message = Some(self.closed_message(lack));
                }
            }
            Err(reason) => {
                status.state = api::PoolState::Unusable;
                status.message = Some(reason);
            }
        }
        status
    }

    fn fill(&self) -> io::Result<Option<Fill>> {
        let report = tools::report(self.group(), false)?;
        let data_percent = report.volume(&self.settings.thin_pool).and_then(|thin_pool| thin_pool.data_percent);
        let metadata = tools::thin_pool_metadata(self.group(), &self.settings.thin_pool)?;
        Ok(data_percent.zip(metadata).map(|(data_percent, metadata)| Fill {
            data_percent,
            metadata_percent: metadata.percent,
            metadata_bytes: metadata.size_bytes,
        }))
    }

    fn fill_limits(&self) -> config::FillLimits {
        self.settings.fill
    }

    fn valid_name(&self, volume: &str) -> bool {
        valid_name(self.group(), volume)
    }

    fn exists(&self, volume: &str) -> io::Result<bool> {
        Ok(self.recent(&format!("{VOLUME}{volume}"))?.is_some())
    }

    fn list(&self) -> io::Result<Vec<String>> {
        let report = tools::report(self.group(), false)?;
        let mine = report.volumes.iter().filter(|volume| volume.pool == self.settings.thin_pool);
        Ok(mine.filter_map(|volume| volume.name.strip_prefix(VOLUME)).map(str::to_string).collect())
    }

    fn passport(&self, volume: &str) -> io::Result<String> {
        let name = format!("{VOLUME}{volume}");
        let found = self.recent(&name)?.ok_or_else(|| not_found(format!("volume {volume} is not in the pool")))?;
        let passport = read_passport(&self.pool.name, volume, &found).ok_or_else(|| {
            let what = format!("the tags of logical volume {} are not a passport", self.path(&name));
            io::Error::new(io::ErrorKind::InvalidData, what)
        })?;
        Ok(passport.to_json())
    }

    fn ensure(&self, volume: &str, params: &Params) -> io::Result<()> {
        let invalid = |what: String| io::Error::new(io::ErrorKind::InvalidInput, what);
        let passport = api::Passport::parse(params.passport)
            .ok_or_else(|| invalid(format!("volume {volume}: its passport is not one")))?;
        let filesystem = match passport.spec.volume_mode {
            api::VolumeMode::Filesystem => Some(passport.spec.fs_type.as_deref().unwrap_or(DEFAULT_FILESYSTEM)),
            api::VolumeMode::Block => None,
            api::VolumeMode::Unknown => {
                let what = format!("volume {volume}: volumeMode {:?} is not supported", passport.spec.volume_mode);
                return Err(io::Error::new(io::ErrorKind::Unsupported, what));
            }
        };
        if let Some(filesystem) = filesystem.filter(|filesystem| !tools::FILESYSTEMS.contains(filesystem)) {
            return Err(invalid(format!("volume {volume}: no filesystem {filesystem} can be made")));
        }
        // LVM takes sizes in multiples of a sector (512 bytes). LVM itself then rounds them up to
        // the extent size of the group.
        let size_bytes = params.limits.bytes.div_ceil(512) * 512;
        let tags = passport_tags(&passport);
        let _held = hold(self.group(), volume);
        match self.fresh(&format!("{VOLUME}{volume}"))? {
            None => self.create(volume, filesystem, size_bytes, params.mode, &tags),
            Some(found) => self.maintain(volume, &found, size_bytes, &tags),
        }
    }

    fn remove(&self, volume: &str) -> io::Result<()> {
        let _held = hold(self.group(), volume);
        let name = format!("{VOLUME}{volume}");
        let found = self.fresh(&name)?;
        // Check that no pod uses the volume before anything is changed.
        if let Some(found) = &found {
            self.unused(volume, found)?;
        }
        self.drop_unfinished(volume)?;
        // LVM does not remove the snapshots of a thin volume together with the volume, so they are
        // removed here.
        self.drop_snapshots(volume)?;
        match found {
            // This fails while something has the volume open. The next pass of the agent tries
            // again.
            Some(_) => self.change("lvremove", &["-f", &self.path(&name)]),
            None => Ok(()),
        }
    }

    fn trash(&self, volume: &str, expires: u64) -> io::Result<()> {
        let _held = hold(self.group(), volume);
        let name = format!("{VOLUME}{volume}");
        let report = tools::report(self.group(), true)?;
        let found = report.volume(&name).filter(|found| found.pool == self.settings.thin_pool);
        // Check that no pod uses the volume before anything is changed.
        if let Some(found) = found {
            self.unused(volume, found)?;
        }
        self.drop_unfinished(volume)?;
        self.drop_snapshots(volume)?;
        let Some(found) = found else { return Ok(()) };
        let path = self.path(&name);
        // Store the used bytes in the `used=` tag now: a volume that is not active does not report
        // them. For a volume that is already not active the tag stays as it is.
        if let Some(used) = report.mapped_bytes(found) {
            let used = format!("{TAG_USED}{used}");
            let stale: Vec<&String> =
                found.tags.iter().filter(|tag| tag.starts_with(TAG_USED) && **tag != used).collect();
            let mut args: Vec<&str> = stale.iter().flat_map(|tag| ["--deltag", tag.as_str()]).collect();
            if !found.tags.contains(&used) {
                args.extend(["--addtag", &used]);
            }
            if !args.is_empty() {
                args.push(&path);
                self.change("lvchange", &args)?;
            }
        }
        if found.active {
            // This fails while something has the volume mounted.
            self.change("lvchange", &["-an", &path])?;
        }
        self.change("lvchange", &["--setautoactivation", "n", &path])?;
        self.change("lvrename", &[self.group(), &name, &format!("{TRASH}{volume}.{expires}")])
    }

    fn trashed(&self) -> io::Result<Vec<(Trashed, Option<u64>)>> {
        let report = tools::report(self.group(), false)?;
        let entry = |found: &LogicalVolume| {
            let (volume, expires) = found.name.strip_prefix(TRASH)?.rsplit_once('.')?;
            let entry = Trashed {
                path: PathBuf::from(self.path(&found.name)),
                volume: volume.to_string(),
                expires: expires.parse().ok()?,
            };
            Some((entry, tagged(&found.tags, TAG_USED).and_then(|used| used.parse().ok())))
        };
        let mine = report.volumes.iter().filter(|found| found.pool == self.settings.thin_pool);
        let mut trashed: Vec<(Trashed, Option<u64>)> = mine.filter_map(entry).collect();
        trashed.sort_by_key(|(entry, _)| entry.expires);
        Ok(trashed)
    }

    fn purge(&self, entry: &Trashed) -> io::Result<()> {
        let name = format!("{TRASH}{}.{}", entry.volume, entry.expires);
        match self.fresh(&name)? {
            Some(_) => self.change("lvremove", &["-f", &self.path(&name)]),
            None => Ok(()),
        }
    }

    fn usage(&self, volume: &str) -> io::Result<Option<quota::Usage>> {
        let report = tools::report(self.group(), false)?;
        let found = report.volume(&format!("{VOLUME}{volume}")).filter(|found| found.pool == self.settings.thin_pool);
        let found = found.ok_or_else(|| not_found(format!("volume {volume} is not in the pool")))?;
        Ok(report.mapped_bytes(found).map(|used_bytes| quota::Usage {
            limit_bytes: found.size_bytes,
            used_bytes,
            ..Default::default()
        }))
    }

    fn source(&self, volume: &str) -> io::Result<Option<PathBuf>> {
        Ok(self.recent(&format!("{VOLUME}{volume}"))?.map(|found| found.path))
    }

    fn mounted_at(&self, mountinfo: &str, volume: &str) -> Vec<PathBuf> {
        match self.recent(&format!("{VOLUME}{volume}")) {
            Ok(found) => found.and_then(|found| found.device).map(|device| self.mounts_of(mountinfo, device)),
            Err(error) => {
                tracing::warn!(volume, pool = %self.pool.name, %error, "cannot tell where the volume is mounted");
                None
            }
        }
        .unwrap_or_default()
    }

    fn read_only(&self, requested: bool, options: &[String]) -> bool {
        requested || mount::options(options).read_only
    }

    fn mount(&self, volume: &str, _source: &Path, target: &Path, access: &Access) -> io::Result<()> {
        let options = mount_options(access.options)?;
        let _held = hold(self.group(), volume);
        let name = format!("{VOLUME}{volume}");
        let found = self.active(&name)?;
        if found.tags.iter().any(|tag| tag == TAG_BLOCK) {
            let what = format!("volume {volume} is a block device, and is asked for as a filesystem");
            return Err(io::Error::new(io::ErrorKind::InvalidInput, what));
        }
        let filesystem = tagged(&found.tags, TAG_FILESYSTEM).ok_or_else(|| {
            io::Error::other(format!("logical volume {} does not say what filesystem it has", self.path(&name)))
        })?;
        let device = self.device(&found)?;
        mount::filesystem(&device, target, filesystem, &options)
            .map_err(|e| io::Error::new(e.kind(), format!("cannot mount {} as {filesystem}: {e}", device.display())))?;
        // Grow the filesystem before the mount becomes read-only, because a filesystem grows only
        // through a writable mount. The filesystem is smaller than its device when the volume was
        // expanded while it was not mounted.
        let finish = || {
            tools::grow_filesystem(filesystem, &device, target, found.size_bytes)?;
            if access.read_only { mount::protect(target, options.flags, true) } else { Ok(()) }
        };
        let Err(error) = finish() else { return Ok(()) };
        match mount::unmount(target) {
            Ok(()) => Err(error),
            Err(left) => Err(io::Error::other(format!("{error}; the mount could not be removed either: {left}"))),
        }
    }

    fn attach(&self, volume: &str, target: &Path, read_only: bool) -> io::Result<()> {
        let _held = hold(self.group(), volume);
        let found = self.active(&format!("{VOLUME}{volume}"))?;
        if !found.tags.iter().any(|tag| tag == TAG_BLOCK) {
            let what = format!("volume {volume} has a filesystem, and is asked for as a block device");
            return Err(io::Error::new(io::ErrorKind::InvalidInput, what));
        }
        let made_here = self.device(&found)?;
        // The pod gets the owner and the mode of the node that is bind-mounted. Prefer the kernel
        // node `dm-N`: on a node with udev it has the owner and the mode that udev set. Otherwise
        // use the node that LVM created here.
        let node = found.device.and_then(|numbers| kernel_node(Path::new(NODES), numbers)).unwrap_or(made_here);
        // The read-only flag is set on the bind mount, where the next call finds it. It does not
        // stop a pod from writing: the kernel does not check this flag when a process opens a
        // device.
        mount::bind(&node, target, read_only)
    }

    fn remount(&self, target: &Path, access: &Access) -> io::Result<()> {
        mount::protect(target, mount_options(access.options)?.flags, access.read_only)
    }

    fn blocks(&self) -> Option<&dyn blocks::Volumes> {
        Some(self)
    }

    fn tree(&self, volume: &str, at_rest: bool) -> io::Result<Option<PathBuf>> {
        let name = format!("{VOLUME}{volume}");
        let at = self.mounts.join(format!("{SNAPSHOT}{volume}"));
        let found = {
            let _held = hold(self.group(), volume);
            std::fs::create_dir_all(&at)?;
            // Remove the mount that an earlier attempt may have left there.
            mount::unmount(&at)?;
            let found = self.fresh(&name)?.filter(|found| found.pool == self.settings.thin_pool);
            found.ok_or_else(|| not_found(format!("volume {volume} is not in the pool")))?
        };
        let Some(filesystem) = tagged(&found.tags, TAG_FILESYSTEM).map(str::to_string) else {
            let what = format!("volume {volume} is a device: it has no tree of the driver");
            return Err(io::Error::new(io::ErrorKind::Unsupported, what));
        };
        let mounted = if at_rest {
            // Mount the volume itself read-only: nothing writes to it. The lock of the volume is
            // held here, and `mount` takes the same lock. So a mount for a pod either exists
            // already and `unused` sees it, or comes later, finds the volume mounted read-only
            // here, and fails.
            let _held = hold(self.group(), volume);
            let found = self.active(&name)?;
            self.unused(volume, &found)?;
            let device = self.device(&found)?;
            let read_only = mount::Options { flags: MountFlags::RDONLY, data: String::new(), read_only: true };
            mount::filesystem(&device, &at, &filesystem, &read_only).map_err(|refused| (device, refused))
        } else {
            // Mount a new snapshot of the volume, taken in the same way as for a pass over its
            // blocks. A snapshot is taken even when nothing has the volume mounted now, because a
            // pod may get the volume in the middle of the pass. Taking the snapshot removes the
            // snapshot of the previous pass.
            let device = blocks::Volumes::snapshot(self, volume, None, false)?.device;
            mount::filesystem(&device, &at, &filesystem, &trial_options(&filesystem))
                .map_err(|refused| (device, refused))
        };
        if let Err((device, refused)) = mounted {
            let _ = std::fs::remove_dir(&at);
            let _ = blocks::Volumes::forget(self, volume);
            let what = format!("cannot mount {} as {filesystem} to read it: {refused}", device.display());
            return Err(io::Error::new(refused.kind(), what));
        }
        Ok(Some(at))
    }

    fn release_tree(&self, volume: &str) -> io::Result<()> {
        let at = self.mounts.join(format!("{SNAPSHOT}{volume}"));
        let unmounted = {
            let _held = hold(self.group(), volume);
            let unmounted = unmount_when_free(&at);
            let _ = std::fs::remove_dir(&at);
            unmounted
        };
        // The snapshot was taken only for this read, and no copy is equal to it: remove it.
        unmounted.and_then(|()| blocks::Volumes::forget(self, volume))
    }

    fn incoming_tree(&self, volume: &str, size_bytes: u64, filesystem: &str, mode: u32) -> io::Result<Option<PathBuf>> {
        if !tools::FILESYSTEMS.contains(&filesystem) {
            let what = format!("volume {volume}: no filesystem {filesystem} can be made");
            return Err(io::Error::new(io::ErrorKind::InvalidInput, what));
        }
        let _held = hold(self.group(), volume);
        let name = format!("{INCOMING}{volume}");
        let path = self.path(&name);
        let at = self.mounts.join(format!("{INCOMING}{volume}"));
        std::fs::create_dir_all(&at)?;
        // Remove the mount that an earlier attempt may have left there.
        mount::unmount(&at)?;
        // LVM takes sizes in multiples of a sector (512 bytes).
        let size_bytes = size_bytes.div_ceil(512) * 512;
        let made = format!("{TAG_TREE}{filesystem}");
        let found = self.fresh(&name)?;
        let taken_up = found.as_ref().is_some_and(|found| found.tags.contains(&made) && found.size_bytes >= size_bytes);
        match found {
            Some(found) if taken_up => {
                // A new pass starts, so the copy is not complete any more: remove the `sealed` tag.
                let sealed: Vec<String> = found.tags.iter().filter(|tag| *tag == TAG_SEALED).cloned().collect();
                self.retag(&path, &[], &sealed)?;
                if found.is_read_only() {
                    self.change("lvchange", &["-prw", &path])?;
                }
            }
            found => {
                // The existing copy cannot be reused: it was written as blocks, or it has another
                // filesystem, or it is too small. Remove it and create a new one.
                if found.is_some() {
                    self.change("lvremove", &["-f", &path])?;
                }
                let (size, pool) = (format!("{size_bytes}b"), &self.settings.thin_pool);
                self.change(
                    "lvcreate",
                    &["--yes", "--type", "thin", "-V", &size, "--thinpool", pool, "-n", &name, self.group()],
                )?;
                let created = self.active(&name)?;
                tools::make_filesystem(filesystem, &self.device(&created)?)?;
            }
        }
        let copy = self.active(&name)?;
        let device = self.device(&copy)?;
        mount::filesystem(&device, &at, filesystem, &mount_options(&[])?)
            .map_err(|e| io::Error::new(e.kind(), format!("cannot mount {} as {filesystem}: {e}", device.display())))?;
        if !taken_up {
            // The `tree=` tag says that the filesystem exists and that its root directory has its
            // mode. The tag is written last: if the agent stops before that, the next call creates
            // the copy again.
            let prepared = std::fs::set_permissions(&at, std::fs::Permissions::from_mode(mode))
                .and_then(|()| self.retag(&path, &[made], &[]));
            if let Err(error) = prepared {
                let _ = mount::unmount(&at);
                return Err(error);
            }
        }
        Ok(Some(at))
    }

    fn release_incoming_tree(&self, volume: &str) -> io::Result<()> {
        let _held = hold(self.group(), volume);
        let at = self.mounts.join(format!("{INCOMING}{volume}"));
        let unmounted = unmount_when_free(&at);
        let _ = std::fs::remove_dir(&at);
        unmounted
    }

    fn prepare_incoming(&self, _volume: &str, _mode: u32) -> io::Result<PathBuf> {
        let what = format!("pool {}: the copy of a volume of a thin pool is no directory", self.pool.name);
        Err(io::Error::new(io::ErrorKind::Unsupported, what))
    }

    fn seal_incoming(&self, volume: &str, passport: &str) -> io::Result<()> {
        let passport = api::Passport::parse(passport).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, format!("volume {volume}: its passport is not one"))
        })?;
        let _held = hold(self.group(), volume);
        let name = format!("{INCOMING}{volume}");
        let found = self.fresh(&name)?.ok_or_else(|| not_found(format!("volume {volume} has no copy in the pool")))?;
        // A copy that was written as a tree has the root mode of the tree that it was read from.
        // Set the mode from `dirMode` of the passport, so that the root matches the `mode=` tag
        // that is written below.
        if let Some(filesystem) = tagged(&found.tags, TAG_TREE) {
            let unknown =
                || io::Error::new(io::ErrorKind::InvalidInput, format!("volume {volume}: no mode of its root"));
            let mode = u32::from_str_radix(&passport.spec.dir_mode, 8).map_err(|_| unknown())?;
            let device = self.device(&self.active(&name)?)?;
            // The tree may still be mounted, if the pass that wrote it did not release it.
            unmount_when_free(&self.mounts.join(&name))?;
            self.privately(&name, &device, filesystem, |root| {
                std::fs::set_permissions(root, std::fs::Permissions::from_mode(mode))
            })?;
        }
        // Write the passport tags that the volume will have, and the `sealed` tag that marks a
        // complete copy. Keep the tags that say what the copy is equal to: if the copy has to be
        // updated again, the next pass starts from there.
        let mut tags = passport_tags(&passport);
        tags.push(TAG_SEALED.to_string());
        let kept = |tag: &&String| tag.starts_with(TAG_BASE) || tag.starts_with(TAG_TREE) || *tag == TAG_MOUNTS;
        tags.extend(found.tags.iter().filter(kept).cloned());
        let (add, remove) = tag_changes(&found.tags, &tags);
        self.retag(&self.path(&name), &add, &remove)
    }

    fn arrived(&self, volume: &str) -> io::Result<bool> {
        let found = self.recent(&format!("{INCOMING}{volume}"))?;
        Ok(found.is_some_and(|found| found.tags.iter().any(|tag| tag == TAG_SEALED)))
    }

    fn accept(&self, volume: &str) -> io::Result<()> {
        let _held = hold(self.group(), volume);
        let (copy, name) = (format!("{INCOMING}{volume}"), format!("{VOLUME}{volume}"));
        let Some(found) = self.fresh(&copy)? else {
            // The copy does not exist. If the volume exists, an earlier call already made the copy
            // the volume.
            return match self.fresh(&name)? {
                Some(_) => Ok(()),
                None => Err(not_found(format!("volume {volume} has no copy in the pool"))),
            };
        };
        // An agent that was stopped during the test mount of the copy left the copy read-only.
        if found.is_read_only() {
            self.change("lvchange", &["-prw", &self.path(&copy)])?;
        }
        // The tags of the copy stay on the volume for now. The next `ensure` of the volume removes
        // them.
        self.change("lvrename", &[self.group(), &copy, &name])
    }

    fn discard_incoming(&self, volume: &str) -> io::Result<()> {
        let _held = hold(self.group(), volume);
        let name = format!("{INCOMING}{volume}");
        // A copy that was written as a tree may still be mounted, if the pass that wrote it did not
        // release it.
        unmount_when_free(&self.mounts.join(&name))?;
        match self.fresh(&name)? {
            Some(_) => self.change("lvremove", &["-f", &self.path(&name)]),
            None => Ok(()),
        }
    }

    fn incoming(&self) -> io::Result<Vec<String>> {
        let report = tools::report(self.group(), false)?;
        let mine = report.volumes.iter().filter(|volume| volume.pool == self.settings.thin_pool);
        Ok(mine.filter_map(|volume| volume.name.strip_prefix(INCOMING)).map(str::to_string).collect())
    }

    fn received_bytes(&self, volume: &str) -> io::Result<Option<u64>> {
        let report = tools::report(self.group(), false)?;
        let found = report.volume(&format!("{INCOMING}{volume}"));
        Ok(found.filter(|found| found.pool == self.settings.thin_pool).and_then(|found| report.mapped_bytes(found)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn logical_volume(name: &str, tags: &[&str]) -> LogicalVolume {
        LogicalVolume {
            name: name.into(),
            size_bytes: 10 << 30,
            tags: tags.iter().map(|tag| tag.to_string()).collect(),
            attr: "Vwi-a-tz--".into(),
            pool: "pool".into(),
            data_percent: Some(0.0),
            active: true,
            device: Some((252, 4)),
            zero: true,
            discards: "passdown".into(),
            path: PathBuf::from(format!("/dev/mapper/{}", device_name("lpcsi", name))),
        }
    }

    fn passport() -> api::Passport {
        let spec = serde_json::json!({
            "pool": "fast", "sizeBytes": 10u64 << 30, "node": "a", "dirMode": "0750", "mobility": "Pinned",
            "accessMode": "ReadWriteOncePod", "deleteGraceSeconds": 3600, "storageClass": "local.fast",
            "claim": {"namespace": "prod", "name": "data-db-0"}, "fsType": "xfs",
            "mountOptions": ["noatime", "context=\"system_u:object_r:x:s0:c1,c2\""],
        });
        api::Passport { name: "pvc-1".into(), spec: serde_json::from_value(spec).unwrap(), moves: 3 }
    }

    #[test]
    fn device_of_a_volume_is_named_with_its_hyphens_doubled() {
        assert_eq!(device_name("lpcsi-node-1", "vol.pvc-0a1b"), "lpcsi--node--1-vol.pvc--0a1b");
    }

    #[test]
    fn name_of_a_volume_has_to_fit_the_longest_name_made_of_it() {
        let provisioned = "pvc-0a1b2c3d-1111-2222-3333-444455556666";
        // Measured with LVM 2.03.32 for `trash.<pv>.<expiry>`: it accepted a group name of 63
        // characters with one hyphen, and refused a group name of 64 characters.
        let group = |length: usize| format!("lpcsi-{}", "x".repeat(length - 6));
        assert!(valid_name(&group(63), provisioned));
        assert!(!valid_name(&group(64), provisioned));
        assert!(valid_name("lpcsi", "pv-1"));
        for refused in ["", ".", "..", "-pv", "pv 1", "pv/1", "pv_tdata", "a_mimage_0", "пв"] {
            assert!(!valid_name("lpcsi", refused), "{refused:?}");
        }
    }

    #[test]
    fn passport_is_kept_in_tags_and_read_back() {
        let passport = passport();
        let tags = passport_tags(&passport);
        // The characters that LVM allows in a tag.
        let taken = |c: char| c.is_ascii_alphanumeric() || "_+.-/=!:#&".contains(c);
        for tag in &tags {
            assert!(tag.chars().all(taken) && tag.len() <= TAG, "{tag}");
        }
        assert!(tags.contains(&"claim=prod/data-db-0".to_string()), "{tags:?}");
        assert_eq!(tags.last().map(String::as_str), Some("size=10737418240"), "the size is written last");

        let tags: Vec<&str> = tags.iter().map(String::as_str).collect();
        let read = read_passport("fast", "pvc-1", &logical_volume("vol.pvc-1", &tags)).unwrap();
        // `spec.node` is empty: the volume is on the node where it is found.
        let expected = api::LocalPathVolumeSpec { node: String::new(), ..passport.spec.clone() };
        assert_eq!(read, api::Passport { name: "pvc-1".into(), spec: expected, moves: 3 });
    }

    #[test]
    fn passport_of_a_block_volume_says_so_and_names_no_filesystem() {
        let mut passport = passport();
        passport.spec.volume_mode = api::VolumeMode::Block;
        passport.spec.fs_type = None;
        passport.spec.mount_options = Vec::new();
        let tags = passport_tags(&passport);
        assert!(tags.contains(&"block".to_string()), "{tags:?}");
        assert!(!tags.iter().any(|tag| tag.starts_with("fs=") || tag.starts_with("options=")), "{tags:?}");
        let tags: Vec<&str> = tags.iter().map(String::as_str).collect();
        let read = read_passport("fast", "pvc-1", &logical_volume("vol.pvc-1", &tags)).unwrap();
        assert_eq!(read.spec.volume_mode, api::VolumeMode::Block);
        assert_eq!(read.spec.fs_type, None);
    }

    #[test]
    fn passport_of_a_volume_without_claim_class_and_options_is_read_back_too() {
        let spec = serde_json::json!({"pool": "fast", "sizeBytes": 4096, "node": "", "dirMode": "0770"});
        let passport = api::Passport { name: "pv-1".into(), spec: serde_json::from_value(spec).unwrap(), moves: 0 };
        let tags = passport_tags(&passport);
        assert!(tags.contains(&"fs=ext4".to_string()), "the default filesystem is recorded: {tags:?}");
        let tags: Vec<&str> = tags.iter().map(String::as_str).collect();
        let read = read_passport("fast", "pv-1", &logical_volume("vol.pv-1", &tags)).unwrap();
        let expected = api::LocalPathVolumeSpec { fs_type: Some("ext4".into()), ..passport.spec };
        assert_eq!(read.spec, expected);
    }

    #[test]
    fn tags_that_are_no_passport_are_not_taken_for_one() {
        let read = |tags: &[&str]| read_passport("fast", "pv-1", &logical_volume("vol.pv-1", tags));
        let whole = ["mobility=Pinned", "access=ReadWriteOnce", "mode=0770", "grace=0", "fs=ext4", "moves=0", "size=1"];
        assert!(read(&whole).is_some());
        // A logical volume that somebody created by hand, and tags that somebody changed by hand.
        assert_eq!(read(&[]), None);
        for missing in 0..whole.len() {
            let mut tags = whole.to_vec();
            tags.remove(missing);
            assert_eq!(read(&tags), None, "without {}", whole[missing]);
        }
        let with = |extra: &'static str| [whole.as_slice(), &[extra]].concat();
        assert_eq!(read(&with("block")), None, "a filesystem and a block device at once");
        assert_eq!(read(&with("options=not-base64")), None);
        assert_eq!(read(&with("claim=no-namespace")), None);
        let odd = whole.map(|tag| if tag == "mobility=Pinned" { "mobility=Wandering" } else { tag });
        assert_eq!(read(&odd), None);
    }

    #[test]
    fn tags_are_changed_only_where_the_passport_differs() {
        let has: Vec<String> = ["mode=0770", "moves=1", "size=1", "used=4096", "by-hand"].map(String::from).to_vec();
        let wanted: Vec<String> = ["mode=0770", "moves=2", "size=1", "fs=ext4"].map(String::from).to_vec();
        let (add, remove) = tag_changes(&has, &wanted);
        assert_eq!(add, ["moves=2", "fs=ext4"]);
        assert_eq!(remove, ["moves=1"], "what is not of a passport stays");
        assert_eq!(tag_changes(&wanted, &wanted), (Vec::new(), Vec::new()));
    }

    #[test]
    fn copy_is_tried_read_only_and_with_no_replay_of_its_journal() {
        for (filesystem, data) in [("ext4", "noload"), ("xfs", "norecovery,nouuid")] {
            let options = trial_options(filesystem);
            assert!(options.flags.contains(MountFlags::RDONLY) && options.read_only, "{filesystem}");
            assert_eq!(options.data, data, "{filesystem}");
        }
    }

    #[test]
    fn that_a_copy_mounts_is_kept_over_a_pass_and_is_no_tag_of_the_volume() {
        assert!(COPY_TAGS.contains(&TAG_MOUNTS) && !PASS_TAGS.contains(&TAG_MOUNTS));
        let has = vec!["mounts".to_string(), "sealed".to_string(), "kept-by-somebody".to_string()];
        let (add, remove) = tag_changes(&has, &[]);
        assert!(add.is_empty());
        assert_eq!(remove, ["mounts", "sealed"]);
    }

    #[test]
    fn filesystem_is_mounted_with_discard_whatever_is_asked() {
        let asked =
            |options: &[&str]| mount_options(&options.iter().map(|option| option.to_string()).collect::<Vec<_>>());
        assert_eq!(asked(&[]).unwrap().data, "discard");
        assert_eq!(asked(&["noatime", "commit=30"]).unwrap().data, "discard,commit=30");
        assert_eq!(asked(&["commit=30,discard"]).unwrap().data, "commit=30,discard");
        assert_eq!(asked(&["nodiscard"]).unwrap_err().kind(), io::ErrorKind::InvalidInput);
        assert_eq!(asked(&["noatime,nodiscard"]).unwrap_err().kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn volume_is_held_by_one_at_a_time() {
        let first = hold("lpcsi", "pv-held");
        let other = hold("lpcsi", "pv-other");
        let waiting = std::thread::spawn(|| drop(hold("lpcsi", "pv-held")));
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(!waiting.is_finished(), "the second waits for the first");
        drop(first);
        waiting.join().unwrap();
        drop(other);
    }
}
