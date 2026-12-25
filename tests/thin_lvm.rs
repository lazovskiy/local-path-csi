//! Tests of the thin-LVM backend against a real volume group.
//!
//! The tests need root, the programs of LVM and of the filesystems, and the kernel modules
//! `dm_thin_pool` and `dm_snapshot`. They also need a volume group, named in
//! `$LOCAL_PATH_CSI_TEST_GROUP`, that has the thin pool `pool`. So the tests are ignored by
//! default. `e2e/thin-lvm.sh` prepares a loop device and runs them.

use std::fs;
use std::io::ErrorKind;
use std::os::unix::fs::{FileTypeExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::Command;

use local_path_csi as app;

use app::backend::thin_lvm::ThinLvm;
use app::backend::{Access, Backend, Fill, Lack, Params};
use app::blocks::{self, Volumes};
use app::{api, config, pool, quota};

const MIB: u64 = 1 << 20;
const THIN_POOL: &str = "pool";

fn group() -> String {
    std::env::var("LOCAL_PATH_CSI_TEST_GROUP").expect("LOCAL_PATH_CSI_TEST_GROUP is not set")
}

fn settings(thin_pool: &str) -> config::ThinPool {
    config::ThinPool {
        name: "fast".into(),
        volume_group: group(),
        thin_pool: thin_pool.into(),
        overcommit: 2.0,
        fill: Default::default(),
    }
}

fn backend() -> ThinLvm {
    ThinLvm::new(settings(THIN_POOL))
}

/// A little longer than the time for which the backend reuses the last report of LVM.
const REPORT_AGE: std::time::Duration = std::time::Duration::from_millis(2100);

/// Runs LVM as an administrator would run it, outside the agent. The backend does not know about a
/// change that it did not make, so the function then waits until the backend asks LVM again.
fn lvm(args: &[&str]) -> String {
    let output = Command::new("lvm").args(args).output().expect("lvm runs");
    assert!(output.status.success(), "lvm {args:?}: {}", String::from_utf8_lossy(&output.stderr));
    std::thread::sleep(REPORT_AGE);
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

/// Returns one field of the LVM report of a logical volume. Returns `None` when there is no such
/// volume.
fn reported(volume: &str, field: &str) -> Option<String> {
    let path = format!("{}/{volume}", group());
    let args = ["lvs", "--noheadings", "--units", "b", "--nosuffix", "-o", field, &path];
    let output = Command::new("lvm").args(args).output().expect("lvm runs");
    output.status.success().then(|| String::from_utf8_lossy(&output.stdout).trim().to_string())
}

fn passport(volume: &str, filesystem: &str, size_bytes: u64, options: &[&str]) -> api::Passport {
    let spec = serde_json::json!({
        "pool": "fast", "sizeBytes": size_bytes, "node": "a", "dirMode": "0750", "deleteGraceSeconds": 60,
        "storageClass": "local-thin", "claim": {"namespace": "prod", "name": "data-db-0"}, "fsType": filesystem,
        "mountOptions": options,
    });
    api::Passport { name: volume.into(), spec: serde_json::from_value(spec).unwrap(), moves: 0 }
}

fn ensure(backend: &ThinLvm, passport: &api::Passport) -> std::io::Result<()> {
    let limits = quota::Limits { bytes: passport.spec.size_bytes, inodes: 0 };
    backend.ensure(&passport.name, &Params { limits, mode: 0o750, passport: &passport.to_json() })
}

/// Returns a directory to mount a volume at, like the one that the kubelet gives for a pod.
fn target(test: &str) -> PathBuf {
    let path = PathBuf::from(format!("/tmp/local-path-csi-thin/{test}"));
    fs::create_dir_all(&path).unwrap();
    path
}

fn mountinfo() -> String {
    fs::read_to_string("/proc/self/mountinfo").unwrap()
}

fn publish(backend: &ThinLvm, volume: &str, at: &Path, read_only: bool, options: &[&str]) -> std::io::Result<()> {
    let options: Vec<String> = options.iter().map(|option| option.to_string()).collect();
    let source = backend.source(volume)?.expect("the volume is there");
    backend.mount(volume, &source, at, &Access { read_only, options: &options })
}

fn unpublish(at: &Path) {
    app::mount::unmount(at).unwrap();
}

/// Returns the size of the filesystem that is mounted at `at`.
fn filesystem_bytes(at: &Path) -> u64 {
    pool::stats(at).unwrap().total_bytes
}

/// Returns the size of the filesystem on `device`, as its superblock records it. Only for ext4;
/// returns `None` for another filesystem. This is the full size, which the numbers of a mount do
/// not show.
fn superblock_bytes(filesystem: &str, device: &Path) -> Option<u64> {
    (filesystem == "ext4").then(|| app::tools::ext4_blocks(device).unwrap()).map(|(blocks, block)| blocks * block)
}

/// `examine` reports a usable thin pool as `Ready`, with its size, its free space and its
/// allocatable space (the size times `overcommit`). It reports a volume group or a thin pool that
/// does not exist as `Missing`, and a pool that the driver cannot use as `Unusable`.
#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn pool_is_examined() {
    let status = backend().examine("");
    assert_eq!(status.state, api::PoolState::Ready, "{:?}", status.message);
    assert_eq!(status.backend, api::PoolBackend::ThinLvm);
    assert_eq!(status.path, format!("{}/{THIN_POOL}", group()));
    let size: u64 = reported(THIN_POOL, "lv_size").unwrap().parse().unwrap();
    assert_eq!(status.capacity_bytes, size);
    assert_eq!(status.allocatable_bytes, size * 2, "the size times the overcommit");
    assert!(status.available_bytes > 0 && status.available_bytes <= size);
    assert!(status.quota);

    // A volume group that does not exist, and a thin pool that does not exist in an existing group.
    let nowhere = config::ThinPool { volume_group: "no-such-group".into(), ..settings(THIN_POOL) };
    let missing = ThinLvm::new(nowhere).examine("");
    assert_eq!((missing.state, missing.allocatable_bytes), (api::PoolState::Missing, 0));
    assert_eq!(ThinLvm::new(settings("no-such-pool")).examine("").state, api::PoolState::Missing);

    // A logical volume that is not a thin pool.
    lvm(&["lvcreate", "--yes", "-qq", "-L", "8m", "-n", "plain", &group()]);
    let plain = ThinLvm::new(settings("plain")).examine("");
    lvm(&["lvremove", "-f", "-qq", &format!("{}/plain", group())]);
    assert_eq!(plain.state, api::PoolState::Unusable);
    assert!(plain.message.as_deref().is_some_and(|m| m.contains("is not a thin pool")), "{:?}", plain.message);

    // A thin pool that does not zero new blocks would let a volume read the data of a removed
    // volume. A thin pool that ignores discards would never get back the space that a volume frees.
    // Both are unusable.
    for (name, flag, value, word) in
        [("dirty", "--zero", "n", "does not zero"), ("deaf", "--discards", "ignore", "ignores discards")]
    {
        lvm(&["lvcreate", "--yes", "-qq", "--type", "thin-pool", flag, value, "-L", "16m", "-n", name, &group()]);
        let refused = ThinLvm::new(settings(name)).examine("");
        lvm(&["lvremove", "-f", "-qq", &format!("{}/{name}", group())]);
        assert_eq!(refused.state, api::PoolState::Unusable, "{name}");
        assert!(refused.message.as_deref().is_some_and(|m| m.contains(word)), "{name}: {:?}", refused.message);
        assert_eq!(refused.allocatable_bytes, 0, "{name}: nothing is allocated in it");
    }
}

/// Takes a volume with the filesystem `filesystem` through its whole life: it is created, mounted,
/// expanded, moved to the trash, restored and removed.
fn lifecycle(filesystem: &str) {
    let backend = backend();
    let volume = format!("pv-life-{filesystem}");
    let logical_volume = format!("vol.{volume}");
    let size = 512 * MIB;
    assert!(backend.valid_name(&volume));
    assert!(!backend.exists(&volume).unwrap());
    assert_eq!(backend.source(&volume).unwrap(), None);

    // The volume is created with its filesystem, the mode of its root directory and its passport.
    let made = passport(&volume, filesystem, size, &["noatime"]);
    ensure(&backend, &made).unwrap();
    assert!(backend.exists(&volume).unwrap());
    assert!(backend.list().unwrap().contains(&volume));
    assert_eq!(reported(&logical_volume, "lv_size").unwrap(), size.to_string());
    assert_eq!(reported(&format!("new.{volume}"), "lv_name"), None, "nothing is left of the creation");
    let read = api::Passport::parse(&backend.passport(&volume).unwrap()).unwrap();
    let expected = api::LocalPathVolumeSpec { node: String::new(), ..made.spec.clone() };
    assert_eq!(read, api::Passport { name: volume.clone(), spec: expected, moves: 0 });
    let device = backend.source(&volume).unwrap().unwrap();
    assert!(fs::metadata(&device).unwrap().file_type().is_block_device(), "{}", device.display());
    assert!(backend.mounted_at(&mountinfo(), &volume).is_empty(), "the mount of the agent is over");
    assert!(superblock_bytes(filesystem, &device).is_none_or(|bytes| bytes == size), "the filesystem fills its device");
    // A second `ensure` changes nothing.
    ensure(&backend, &made).unwrap();

    // Two pods get the volume. One of them gets it read-only, and that mount is made first.
    let (reader, writer) = (target(&format!("{volume}-reader")), target(&format!("{volume}-writer")));
    publish(&backend, &volume, &reader, true, &["noatime"]).unwrap();
    publish(&backend, &volume, &writer, false, &["noatime"]).unwrap();
    let mounts = mountinfo();
    let mut shown = backend.mounted_at(&mounts, &volume);
    shown.sort();
    assert_eq!(shown, [reader.clone(), writer.clone()]);
    let (read_only, writable) =
        (pool::find_mount(&mounts, &reader).unwrap(), pool::find_mount(&mounts, &writer).unwrap());
    assert!(read_only.read_only && !writable.read_only);
    assert_eq!(writable.fs_type, filesystem);
    let line = mounts.lines().find(|line| line.contains(&format!(" {} ", writer.display()))).unwrap();
    assert!(line.contains("noatime"), "the options of the mount point are applied: {line}");
    assert!(
        line.rsplit(' ').next().unwrap().split(',').any(|option| option == "discard"),
        "always with discard: {line}"
    );
    assert_eq!(fs::metadata(&writer).unwrap().permissions().mode() & 0o7777, 0o750, "the mode of the root");
    fs::write(writer.join("file"), "kept").unwrap();
    assert_eq!(fs::read_to_string(reader.join("file")).unwrap(), "kept", "both show one filesystem");
    assert_eq!(fs::write(reader.join("other"), "").unwrap_err().kind(), ErrorKind::ReadOnlyFilesystem);
    let usage = backend.usage(&volume).unwrap().unwrap();
    assert_eq!(usage.limit_bytes, size);
    assert!(usage.used_bytes > 0 && usage.used_bytes < size, "{usage:?}");

    // While the volume is in use, it can be neither moved to the trash nor removed.
    assert!(backend.trash(&volume, 1).is_err());
    assert!(backend.remove(&volume).is_err());
    assert!(backend.exists(&volume).unwrap());
    assert_eq!(reported(&logical_volume, "lv_active").as_deref(), Some("active"));

    // The volume is expanded while pods use it. The filesystem grows at once, although the first
    // mount of the device is read-only.
    let before = filesystem_bytes(&writer);
    let larger = passport(&volume, filesystem, 2 * size, &["noatime"]);
    ensure(&backend, &larger).unwrap();
    assert_eq!(reported(&logical_volume, "lv_size").unwrap(), (2 * size).to_string());
    let after = filesystem_bytes(&writer);
    assert!(after > before + size / 2, "the filesystem grew from {before} to {after}");
    assert!(superblock_bytes(filesystem, &device).is_none_or(|bytes| bytes == 2 * size), "to the size of its device");
    assert!(backend.mounted_at(&mountinfo(), &volume).len() == 2, "the mount of the agent is over");
    let read = api::Passport::parse(&backend.passport(&volume).unwrap()).unwrap();
    assert_eq!(read.spec.size_bytes, 2 * size);
    assert_eq!(fs::read_to_string(writer.join("file")).unwrap(), "kept");

    // `remount` changes an existing mount to what is requested.
    backend.remount(&writer, &Access { read_only: true, options: &["noatime".to_string()] }).unwrap();
    assert!(pool::find_mount(&mountinfo(), &writer).unwrap().read_only);
    unpublish(&reader);
    unpublish(&writer);
    assert!(backend.mounted_at(&mountinfo(), &volume).is_empty());

    // The volume is expanded while nothing has it mounted. Only the logical volume grows; the
    // filesystem grows when a pod gets the volume. A size that is not a multiple of any block size
    // is rounded up.
    let odd = 3 * size + 1000;
    ensure(&backend, &passport(&volume, filesystem, odd, &["noatime"])).unwrap();
    let grown: u64 = reported(&logical_volume, "lv_size").unwrap().parse().unwrap();
    assert!(grown >= odd && grown < odd + 8 * MIB, "{grown}");
    publish(&backend, &volume, &reader, true, &[]).unwrap();
    let mounted = filesystem_bytes(&reader);
    assert!(mounted > after + size / 2, "the filesystem grew from {after} to {mounted} at the mount");
    // The filesystem has whole blocks only. So it may be smaller than its device, by less than one
    // block.
    assert!(superblock_bytes(filesystem, &device).is_none_or(|bytes| bytes <= grown && bytes + 4096 > grown));
    assert!(pool::find_mount(&mountinfo(), &reader).unwrap().read_only);
    unpublish(&reader);

    // The volume is moved to the trash. It is not a volume any more, it is not active, and its
    // trash entry reports how many bytes it occupies. A second `trash` changes nothing.
    backend.trash(&volume, 4_000_000_000).unwrap();
    backend.trash(&volume, 4_000_000_001).unwrap();
    assert!(!backend.exists(&volume).unwrap());
    assert!(!backend.list().unwrap().contains(&volume));
    let entry = format!("trash.{volume}.4000000000");
    assert_eq!(reported(&entry, "lv_active").as_deref(), Some(""));
    let trashed = backend.trashed().unwrap();
    let (kept, bytes) = trashed.iter().find(|(kept, _)| kept.volume == volume).expect("the entry is listed");
    assert_eq!(kept.expires, 4_000_000_000);
    assert!(bytes.is_some_and(|bytes| bytes > 0 && bytes < odd), "{bytes:?}");

    // An administrator renames the trash entry back. It is a volume again, with its passport and
    // its data.
    lvm(&["lvrename", "-qq", &group(), &entry, &logical_volume]);
    assert!(backend.exists(&volume).unwrap());
    let back = api::Passport::parse(&backend.passport(&volume).unwrap()).unwrap();
    assert_eq!(back.spec.size_bytes, odd);
    ensure(&backend, &passport(&volume, filesystem, odd, &["noatime"])).unwrap();
    publish(&backend, &volume, &writer, false, &[]).unwrap();
    assert_eq!(fs::read_to_string(writer.join("file")).unwrap(), "kept");
    unpublish(&writer);

    // The volume is moved to the trash again and is purged from it. A second `purge` is safe.
    backend.trash(&volume, 4_000_000_002).unwrap();
    let trashed = backend.trashed().unwrap();
    let (kept, _) = trashed.iter().find(|(kept, _)| kept.volume == volume).unwrap();
    backend.purge(kept).unwrap();
    backend.purge(kept).unwrap();
    assert_eq!(reported(&format!("trash.{volume}.4000000002"), "lv_name"), None);
    backend.remove(&volume).unwrap();
}

/// A volume with ext4 goes through its whole life, see [`lifecycle`].
#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn volume_lives_on_ext4() {
    lifecycle("ext4");
}

/// A volume with XFS goes through its whole life, see [`lifecycle`].
#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn volume_lives_on_xfs() {
    lifecycle("xfs");
}

/// The agent died in the middle of a creation and left a logical volume `new.<volume>` without a
/// filesystem. The next `ensure` creates the volume again from the start. `remove` and `trash`
/// remove such a leftover too.
#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn creation_that_was_interrupted_is_started_anew() {
    let backend = backend();
    let volume = "pv-interrupted";
    // This is what a creation leaves when the agent dies after its first step: a logical volume
    // without a filesystem.
    let args = ["lvcreate", "--yes", "-qq", "--type", "thin", "-V", "64m", "--thinpool", THIN_POOL, "-n"];
    lvm(&[args.as_slice(), &[&format!("new.{volume}"), &group()]].concat());
    assert!(!backend.exists(volume).unwrap(), "a volume that is being made is not one yet");
    assert!(!backend.list().unwrap().contains(&volume.to_string()));

    ensure(&backend, &passport(volume, "ext4", 512 * MIB, &[])).unwrap();
    assert_eq!(
        reported(&format!("vol.{volume}"), "lv_size").unwrap(),
        (512 * MIB).to_string(),
        "made anew, of its size"
    );
    assert_eq!(reported(&format!("new.{volume}"), "lv_name"), None);
    let at = target(volume);
    publish(&backend, volume, &at, false, &[]).unwrap();
    unpublish(&at);

    // A volume that is removed or moved to the trash before its creation ended also leaves nothing.
    backend.remove(volume).unwrap();
    lvm(&[args.as_slice(), &[&format!("new.{volume}"), &group()]].concat());
    backend.remove(volume).unwrap();
    assert_eq!(reported(&format!("new.{volume}"), "lv_name"), None);
    lvm(&[args.as_slice(), &[&format!("new.{volume}"), &group()]].concat());
    backend.trash(volume, 4_000_000_000).unwrap();
    assert_eq!(reported(&format!("new.{volume}"), "lv_name"), None);
    assert!(backend.trashed().unwrap().iter().all(|(kept, _)| kept.volume != volume), "there was nothing to keep");
}

/// The volume is mounted with `discard`. So when a pod removes a file, the space of the file
/// returns to the thin pool.
#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn what_a_volume_frees_comes_back_to_the_pool() {
    let backend = backend();
    let volume = "pv-discard";
    ensure(&backend, &passport(volume, "ext4", 512 * MIB, &[])).unwrap();
    let at = target(volume);
    publish(&backend, volume, &at, false, &[]).unwrap();
    let used = |backend: &ThinLvm| {
        // Wait first: a report that LVM gave a moment ago does not include what was written since.
        std::thread::sleep(REPORT_AGE);
        backend.usage(volume).unwrap().unwrap().used_bytes
    };
    let empty = used(&backend);
    fs::write(at.join("file"), vec![0xA5_u8; (200 * MIB) as usize]).unwrap();
    rustix::fs::sync();
    let full = used(&backend);
    assert!(full >= empty + 190 * MIB, "written: {empty} -> {full}");
    fs::remove_file(at.join("file")).unwrap();
    rustix::fs::sync();
    let freed = used(&backend);
    assert!(freed <= empty + 16 * MIB, "removed: {full} -> {freed}, {empty} when empty");
    unpublish(&at);
    backend.remove(volume).unwrap();
}

/// A mount that cannot be made exactly as requested fails and leaves nothing mounted at the target.
/// The mount option `nodiscard` is refused as invalid, and so is a mount of a volume that does not
/// exist.
#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn mount_that_cannot_be_as_asked_is_not_left_there() {
    let backend = backend();
    let volume = "pv-refused";
    ensure(&backend, &passport(volume, "xfs", 512 * MIB, &[])).unwrap();
    let at = target(volume);
    let refused = publish(&backend, volume, &at, false, &["nodiscard"]).unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::InvalidInput, "{refused}");
    // The filesystem does not know this option, so the kernel refuses the mount.
    assert!(publish(&backend, volume, &at, false, &["no-such-option"]).is_err());
    assert!(pool::find_mount(&mountinfo(), &at).is_none());
    assert!(backend.mounted_at(&mountinfo(), volume).is_empty());
    // A volume that the pool does not have.
    let missing = backend.mount("pv-missing", Path::new("/dev/null"), &at, &Access { read_only: false, options: &[] });
    assert_eq!(missing.unwrap_err().kind(), ErrorKind::NotFound);
    backend.remove(volume).unwrap();
    assert!(!backend.exists(volume).unwrap());
}

/// A pod still gets a volume whose ext4 has recorded an error. Only growing the filesystem fails,
/// and `ensure` returns that error.
#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn ext4_that_has_recorded_an_error_is_still_given_to_a_pod() {
    // When a thin pool becomes full, the filesystems of its volumes record an error. The kernel
    // refuses to resize such a filesystem, even to the size that it already has. That refusal must
    // not keep a volume from its pods when the volume does not have to grow.
    let backend = backend();
    let volume = "pv-erred";
    ensure(&backend, &passport(volume, "ext4", 256 * MIB, &[])).unwrap();
    let device = backend.source(volume).unwrap().unwrap();
    // Set EXT2_ERROR_FS in the state of the superblock, as the kernel does after an error.
    let marked = Command::new("debugfs").args(["-w", "-R", "set_super_value state 2"]).arg(&device).output().unwrap();
    assert!(marked.status.success(), "{}", String::from_utf8_lossy(&marked.stderr));
    let at = target(volume);
    publish(&backend, volume, &at, false, &[]).unwrap();
    fs::write(at.join("file"), "written").unwrap();
    // The kernel refuses to grow this filesystem. The logical volume is extended, and `ensure`
    // returns the error that says why the filesystem is not.
    let refused = ensure(&backend, &passport(volume, "ext4", 512 * MIB, &[])).unwrap_err();
    assert_eq!(refused.raw_os_error(), Some(1), "EPERM: {refused}");
    assert_eq!(fs::read_to_string(at.join("file")).unwrap(), "written");
    unpublish(&at);
    backend.remove(volume).unwrap();
    assert!(!backend.exists(volume).unwrap());
}

/// The backend treats as its own only the logical volumes that have a name of the driver and are in
/// its thin pool. It does not report other logical volumes of the volume group as volumes or as
/// trash entries.
#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn logical_volumes_of_other_names_and_pools_are_not_the_drivers() {
    let backend = backend();
    // A thin volume of somebody else in the same thin pool, and a logical volume with a name of the
    // driver in another thin pool of the group.
    lvm(&["lvcreate", "--yes", "-qq", "--type", "thin", "-V", "8m", "--thinpool", THIN_POOL, "-n", "backup", &group()]);
    lvm(&["lvcreate", "--yes", "-qq", "--type", "thin-pool", "-L", "16m", "-n", "other", &group()]);
    lvm(&[
        "lvcreate",
        "--yes",
        "-qq",
        "--type",
        "thin",
        "-V",
        "8m",
        "--thinpool",
        "other",
        "-n",
        "vol.pv-elsewhere",
        &group(),
    ]);
    let listed = backend.list().unwrap();
    let seen = (backend.exists("pv-elsewhere").unwrap(), backend.exists("backup").unwrap());
    let trashed = backend.trashed().unwrap();
    for name in ["backup", "vol.pv-elsewhere", "other"] {
        lvm(&["lvremove", "-f", "-qq", &format!("{}/{name}", group())]);
    }
    assert!(!listed.iter().any(|name| name == "pv-elsewhere" || name == "backup"), "{listed:?}");
    assert_eq!(seen, (false, false));
    assert!(trashed.iter().all(|(kept, _)| kept.volume != "pv-elsewhere"));
}

/// Creates a second thin pool in the volume group of the test and returns its backend. Its chunk
/// size differs from the chunk size of the first pool. The tests copy volumes to this pool.
/// `remove_pool` removes it.
fn other_pool(name: &str) -> ThinLvm {
    let _ = Command::new("lvm").args(["lvremove", "-f", "-qq", &format!("{}/{name}", group())]).output();
    lvm(&[
        "lvcreate",
        "--yes",
        "-qq",
        "--type",
        "thin-pool",
        "--zero",
        "y",
        "--chunksize",
        "256k",
        "-L",
        "600m",
        "-n",
        name,
        &group(),
    ]);
    ThinLvm::new(settings(name))
}

fn remove_pool(name: &str) {
    lvm(&["lvremove", "-f", "-qq", &format!("{}/{name}", group())]);
}

/// Returns `length` pseudo-random bytes. Calls with different seeds return different bytes.
fn noise(seed: u64, length: usize) -> Vec<u8> {
    let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    (0..length)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 32) as u8
        })
        .collect()
}

/// Writes a file and syncs it to disk before it returns.
fn write_file(path: &Path, bytes: &[u8]) {
    use std::io::Write;
    let mut file = fs::File::create(path).unwrap();
    file.write_all(bytes).unwrap();
    file.sync_all().unwrap();
}

/// Returns the stream of a pass, or of a comparison when `compare` is true, as the source node
/// sends it.
fn stream_of(pass: &blocks::Pass, compare: bool) -> Vec<u8> {
    let mut stream = Vec::new();
    let asked = blocks::Asked { compare, ..Default::default() };
    blocks::send(&blocks::open(&pass.device, false).unwrap(), &pass.changes, &asked, &mut stream).unwrap();
    stream
}

/// The pass name that the passes of these tests open a copy with.
const PASS: &str = "1.0";

/// Makes one pass of `volume` from `source` to `target`, as two agents make it: the copy changes
/// from the snapshot that it is equal to into a new snapshot. Returns what the source node said
/// about its stream, and what the stream did to the copy.
fn pass(
    source: &ThinLvm,
    target: &ThinLvm,
    volume: &str,
    at_rest: bool,
) -> std::io::Result<(blocks::Described, blocks::Received)> {
    let have = target.base(volume)?;
    let pass = source.snapshot(volume, have.as_deref(), at_rest)?;
    let stream = stream_of(&pass, false);
    source.rest(volume);
    let described = pass.described;
    let device = target.open(volume, described.size_bytes, described.base.is_none(), PASS)?;
    let copy = blocks::open(&device, true)?;
    let received = blocks::receive(&mut stream.as_slice(), &copy, described.size_bytes, None)?;
    target.confirm(volume, &described.token, PASS)?;
    Ok((described, received))
}

/// Compares the whole copy of `volume` on `target` with the snapshot on `source` that the copy is
/// equal to.
fn compare(source: &ThinLvm, target: &ThinLvm, volume: &str) -> std::io::Result<blocks::Received> {
    let token = target.base(volume)?.expect("the copy equals a snapshot");
    let kept = source.kept(volume, &token)?;
    let stream = stream_of(&kept, true);
    source.rest(volume);
    let copy = target.copy(volume)?;
    let device = blocks::open(&copy.device, false)?;
    blocks::receive(&mut stream.as_slice(), &device, copy.size_bytes, Some(&copy.mapped))
}

/// Returns the snapshots that the volume group has of `volume`.
fn snapshots_of(volume: &str) -> Vec<String> {
    let output = Command::new("lvm").args(["lvs", "--noheadings", "-o", "lv_name", &group()]).output().unwrap();
    let names = String::from_utf8_lossy(&output.stdout).into_owned();
    names
        .lines()
        .map(str::trim)
        .filter(|name| name.starts_with(&format!("snap.{volume}.")))
        .map(str::to_string)
        .collect()
}

/// A volume is copied as blocks to another thin pool: a first pass while a pod uses the volume, a
/// second pass with the changes, a comparison, and the last pass of the volume at rest. Then the
/// copy is sealed, the source node removes the volume, and the copy becomes the volume with all its
/// data.
#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn volume_travels_to_another_thin_pool_as_blocks() {
    let (source, target) = (backend(), other_pool("pool-travels"));
    let volume = "pv-travels";
    let size = 256 * MIB;
    let made = passport(volume, "ext4", size, &["noatime"]);
    ensure(&source, &made).unwrap();
    let at = self::target("travels-source");
    publish(&source, volume, &at, false, &[]).unwrap();
    write_file(&at.join("first"), &noise(1, 8 * MIB as usize));
    assert_eq!(target.base(volume).unwrap(), None);
    assert!(!target.arrived(volume).unwrap());

    // The first pass, while a pod uses the volume, sends everything that the snapshot has.
    let (first, whole) = pass(&source, &target, volume, false).unwrap();
    assert_eq!((first.base.as_deref(), first.size_bytes), (None, size));
    assert!(whole.written_bytes >= 8 * MIB && whole.written_bytes < size, "{whole:?}");
    assert_eq!(target.base(volume).unwrap().as_deref(), Some(first.token.as_str()));
    assert_eq!(target.incoming().unwrap(), [volume]);
    assert_eq!(source.snapshotted().unwrap(), [volume]);
    assert!(target.received_bytes(volume).unwrap().is_some_and(|bytes| bytes >= 8 * MIB));
    assert!(!target.arrived(volume).unwrap(), "a copy that is not sealed has not arrived");

    // The pod keeps working: it writes one file and removes another, and `fstrim` returns the
    // blocks of the removed file to the pool.
    let second = noise(2, 4 * MIB as usize);
    write_file(&at.join("second"), &second);
    fs::remove_file(at.join("first")).unwrap();
    assert!(Command::new("fstrim").arg(&at).status().unwrap().success());

    // The second pass sends what differs from the snapshot that the copy is equal to. It also
    // discards in the copy the blocks that the volume has discarded.
    let (delta, changed) = pass(&source, &target, volume, false).unwrap();
    assert_eq!(delta.base.as_deref(), Some(first.token.as_str()));
    assert_ne!(delta.token, first.token);
    assert!(changed.written_bytes >= 4 * MIB && changed.written_bytes < whole.written_bytes, "{changed:?}");
    assert!(changed.discarded_bytes >= 4 * MIB, "the blocks of the removed file: {changed:?}");
    assert_eq!(snapshots_of(volume).len(), 2, "the snapshot the copy equalled stays until the next pass");

    // The whole copy is equal to the snapshot.
    let compared = compare(&source, &target, volume).unwrap();
    assert!(compared.compared_bytes >= 4 * MIB, "{compared:?}");

    // The last pass (`at_rest`) is made only of a volume that nothing has mounted. While the pod
    // has the volume mounted, `snapshot` fails, names the mount point and changes no snapshot.
    let busy = source.snapshot(volume, Some(&delta.token), true).err().expect("the volume is mounted");
    assert_eq!(busy.kind(), ErrorKind::ResourceBusy, "{busy}");
    assert!(busy.to_string().contains("travels-source"), "{busy}");
    assert_eq!(snapshots_of(volume).len(), 2, "a refusal touches no snapshot");
    write_file(&at.join("third"), b"written before the pod was gone");
    unpublish(&at);
    let (last, _) = pass(&source, &target, volume, true).unwrap();
    assert_eq!(last.base.as_deref(), Some(delta.token.as_str()));
    assert_eq!(snapshots_of(volume).len(), 2, "the one the copy equalled before that pass is gone");

    // The sealed copy has arrived, and it has the passport of the volume.
    let moved = api::Passport { moves: 1, ..made.clone() };
    target.seal_incoming(volume, &moved.to_json()).unwrap();
    assert!(target.arrived(volume).unwrap());
    assert_eq!(target.base(volume).unwrap().as_deref(), Some(last.token.as_str()), "what it equals is kept");

    // The source node removes the volume, and the snapshots of the volume are removed with it. In
    // this test both pools are in one volume group, so the copy cannot take the name of the volume
    // before that.
    source.remove(volume).unwrap();
    assert!(snapshots_of(volume).is_empty());
    assert_eq!(source.snapshotted().unwrap(), Vec::<String>::new());

    // The copy becomes the volume. A second `accept` is safe.
    target.accept(volume).unwrap();
    target.accept(volume).unwrap();
    assert!(target.exists(volume).unwrap() && !target.arrived(volume).unwrap());
    assert_eq!(target.incoming().unwrap(), Vec::<String>::new());
    assert_eq!(reported(&format!("vol.{volume}"), "pool_lv").as_deref(), Some("pool-travels"));
    let read = api::Passport::parse(&target.passport(volume).unwrap()).unwrap();
    assert_eq!(read.moves, 1);
    ensure(&target, &moved).unwrap();
    let tags = reported(&format!("vol.{volume}"), "lv_tags").unwrap();
    assert!(!tags.contains("sealed") && !tags.contains("base="), "the tags of the copy are gone: {tags}");

    let at = self::target("travels-target");
    publish(&target, volume, &at, false, &["noatime"]).unwrap();
    assert!(fs::read(at.join("second")).unwrap() == second);
    assert_eq!(fs::read(at.join("third")).unwrap(), b"written before the pod was gone");
    assert!(!at.join("first").exists());
    assert_eq!(fs::metadata(&at).unwrap().permissions().mode() & 0o7777, 0o750, "the mode of the root came along");
    unpublish(&at);
    target.remove(volume).unwrap();
    remove_pool("pool-travels");
}

/// The comparison fails when the copy differs from the snapshot: when a block of the copy has other
/// bytes, and when the copy has data where the volume has nothing.
#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn copy_that_differs_from_the_volume_is_found_by_the_comparison() {
    use std::os::unix::fs::FileExt;
    let (source, target) = (backend(), other_pool("pool-compared"));
    let volume = "pv-compared";
    let size = 128 * MIB;
    ensure(&source, &passport(volume, "ext4", size, &[])).unwrap();
    let (described, _) = pass(&source, &target, volume, true).unwrap();
    compare(&source, &target, volume).unwrap();
    let copy = target.copy(volume).unwrap();
    assert!(copy.size_bytes >= size);
    let kept = source.kept(volume, &described.token).unwrap();
    source.rest(volume);
    let has = blocks::written(&kept.changes);

    // A block of the copy changes, and no stream wrote that change: the first block, which every
    // filesystem has.
    let device = fs::OpenOptions::new().read(true).write(true).open(&copy.device).unwrap();
    let mut original = vec![0u8; 4096];
    device.read_exact_at(&mut original, 0).unwrap();
    device.write_all_at(&[0xff; 4096], 0).unwrap();
    device.sync_all().unwrap();
    let differs = compare(&source, &target, volume).unwrap_err();
    assert_eq!(differs.kind(), ErrorKind::InvalidData, "{differs}");
    assert!(differs.to_string().contains("differs from the volume"), "{differs}");
    device.write_all_at(&original, 0).unwrap();
    device.sync_all().unwrap();
    compare(&source, &target, volume).unwrap();

    // The copy has data where the volume has nothing: at the start of the first range of at least 1
    // MiB that the volume has not mapped.
    let free = has.windows(2).map(|pair| (pair[0].end(), pair[1].offset)).find(|(end, next)| next - end >= MIB);
    let (stray, _) = free.expect("a filesystem with nothing in it has room between its parts");
    device.write_all_at(&[1; 4096], stray).unwrap();
    device.sync_all().unwrap();
    let extra = compare(&source, &target, volume).unwrap_err();
    assert_eq!(extra.kind(), ErrorKind::InvalidData, "{extra}");
    assert!(extra.to_string().contains(&format!("byte {stray}")), "{extra}");
    drop(device);

    target.discard_incoming(volume).unwrap();
    target.discard_incoming(volume).unwrap();
    assert_eq!(target.incoming().unwrap(), Vec::<String>::new());
    // Nobody copies the volume any more, so its snapshots are not needed. `forget` removes them,
    // and a second `forget` is safe.
    assert_eq!(source.snapshotted().unwrap(), [volume]);
    source.forget(volume).unwrap();
    source.forget(volume).unwrap();
    assert!(snapshots_of(volume).is_empty());
    source.remove(volume).unwrap();
    remove_pool("pool-compared");
}

/// A pass that stops in the middle of its stream leaves a copy that is equal to no snapshot. The
/// next pass sends the whole volume again, and that copy then becomes the volume.
#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn pass_that_was_cut_short_leaves_a_copy_that_starts_anew() {
    let (source, target) = (backend(), other_pool("pool-cut"));
    let volume = "pv-cut";
    let size = 400 * MIB;
    ensure(&source, &passport(volume, "xfs", size, &[])).unwrap();
    let at = self::target("cut");
    publish(&source, volume, &at, false, &[]).unwrap();
    write_file(&at.join("first"), &noise(3, 4 * MIB as usize));
    let (first, _) = pass(&source, &target, volume, false).unwrap();
    let kept = noise(4, 6 * MIB as usize);
    write_file(&at.join("second"), &kept);

    // The second pass dies in the middle: the receiving node gets only a part of the stream.
    let have = target.base(volume).unwrap();
    assert_eq!(have.as_deref(), Some(first.token.as_str()));
    let begun = source.snapshot(volume, have.as_deref(), false).unwrap();
    let stream = stream_of(&begun, false);
    source.rest(volume);
    let device = target.open(volume, begun.described.size_bytes, false, PASS).unwrap();
    let cut = &stream[..stream.len() / 2];
    let copy = blocks::open(&device, true).unwrap();
    let died = blocks::receive(&mut &cut[..], &copy, begun.described.size_bytes, None).unwrap_err();
    assert_eq!(died.kind(), ErrorKind::UnexpectedEof, "{died}");
    drop(copy);
    // The copy is now between two snapshots, so it is recorded as equal to no snapshot.
    assert_eq!(target.base(volume).unwrap(), None);

    // The next pass starts from nothing and sends everything. The snapshots of the earlier passes
    // are removed.
    unpublish(&at);
    let (again, whole) = pass(&source, &target, volume, true).unwrap();
    assert_eq!(again.base, None);
    assert!(whole.written_bytes >= 10 * MIB, "{whole:?}");
    assert_eq!(snapshots_of(volume).len(), 1);
    compare(&source, &target, volume).unwrap();

    let made = passport(volume, "xfs", size, &[]);
    target.seal_incoming(volume, &made.to_json()).unwrap();
    // The source volume is moved to the trash instead of removed. Its snapshots are removed all the
    // same.
    source.trash(volume, 4_000_000_000).unwrap();
    assert!(snapshots_of(volume).is_empty());
    target.accept(volume).unwrap();
    ensure(&target, &made).unwrap();
    let at = self::target("cut-target");
    publish(&target, volume, &at, false, &[]).unwrap();
    assert!(fs::read(at.join("second")).unwrap() == kept);
    unpublish(&at);
    target.remove(volume).unwrap();
    for (entry, _) in source.trashed().unwrap().into_iter().filter(|(entry, _)| entry.volume == volume) {
        source.purge(&entry).unwrap();
    }
    remove_pool("pool-cut");
}

/// Returns how full the pool is now, from a fresh report of LVM.
fn fill_of(pool: &ThinLvm) -> Fill {
    app::tools::report(&group(), true).unwrap();
    pool.fill().unwrap().expect("a thin pool that is active says how full it is")
}

/// The levels `short_of_data` and `full_of_data` in the configuration of a pool decide when the
/// pool gives no snapshot of a volume in use, and when it is closed and takes no more volumes.
#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn pool_gives_way_at_the_levels_its_configuration_names() {
    // Two agents see the same thin pool. One has the default levels. The other is configured with
    // `short_of_data` at 20% and `full_of_data` at 30%.
    let name = "pool-levels";
    let usual = other_pool(name);
    let fill = config::FillLimits { short_of_data: 20.0, full_of_data: 30.0, ..Default::default() };
    let told = ThinLvm::new(config::ThinPool { fill, ..settings(name) });
    assert_eq!((usual.fill_limits(), told.fill_limits()), (config::FillLimits::default(), fill));
    let size: u64 = reported(name, "lv_size").unwrap().parse().unwrap();
    let volume = "pv-levels";
    ensure(&told, &passport(volume, "ext4", 512 * MIB, &[])).unwrap();
    let at = target(volume);
    publish(&told, volume, &at, false, &[]).unwrap();
    let mut files = 0;
    let mut write = |megabytes: u64| {
        files += 1;
        write_file(&at.join(format!("file-{files}")), &vec![0x5A_u8; (megabytes * MIB) as usize]);
        rustix::fs::sync();
    };

    while fill_of(&told).data_percent < 20.0 {
        write(8);
    }
    let short = fill_of(&told);
    assert!(short.data_percent < 30.0, "{short:?}");
    assert_eq!((short.short_by(&fill), short.full_by(&fill), short.short()), (Some(Lack::Data), None, None));
    // The agent whose pool is short of space makes no snapshot of a volume in use. The agent with
    // the default levels sees a pool with enough space and makes one.
    let refused = told.snapshot(volume, None, false).err().expect("the pool is short of room");
    assert_eq!(refused.kind(), ErrorKind::StorageFull, "{refused}");
    assert!(refused.to_string().contains("less than 80% of its data left"), "{refused}");
    assert_eq!(told.examine("").allocatable_bytes, size * 2, "a pool that is short is open");
    usual.snapshot(volume, None, false).unwrap();
    usual.rest(volume);
    usual.forget(volume).unwrap();

    while fill_of(&told).data_percent < 30.0 {
        write(8);
    }
    // The pool is closed at the configured level, and its message names the level at which it opens
    // again.
    let closed = told.examine("");
    assert_eq!((closed.state, closed.allocatable_bytes), (api::PoolState::Ready, 0));
    let message = closed.message.unwrap_or_default();
    assert!(message.contains("is short of data") && message.contains("more than 80% of its data is free"), "{message}");

    unpublish(&at);
    told.remove(volume).unwrap();
    remove_pool(name);
}

/// A pool fills up. When it is short of space, it gives no snapshot of a volume in use. When it is
/// full, it is closed and takes no more volumes. It opens again only after enough space is freed.
#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn pool_that_fills_gives_no_snapshot_of_a_volume_in_use_and_then_takes_no_more_volumes() {
    // The test fills a separate pool of 600 MiB, so that the volumes of the other tests do not fail
    // with it.
    let name = "pool-fills";
    let pool = other_pool(name);
    let volume = "pv-fills";

    let empty = fill_of(&pool);
    let metadata: u64 = reported(name, "lv_metadata_size").unwrap().parse().unwrap();
    assert_eq!(empty.metadata_bytes, metadata);
    assert!(empty.metadata_percent > 0.0 && empty.metadata_percent < Fill::SHORT_OF_METADATA, "{empty:?}");
    assert!(empty.metadata_available_bytes() > 0 && empty.metadata_available_bytes() < metadata, "{empty:?}");
    assert_eq!((empty.short(), empty.full()), (None, None), "{empty:?}");
    let size: u64 = reported(name, "lv_size").unwrap().parse().unwrap();
    let open = pool.examine("");
    assert_eq!((open.state, open.allocatable_bytes, open.message), (api::PoolState::Ready, size * 2, None));

    // With an overcommit of 2, a volume may be larger than the pool.
    ensure(&pool, &passport(volume, "ext4", 1024 * MIB, &[])).unwrap();
    let at = target(volume);
    publish(&pool, volume, &at, false, &[]).unwrap();
    // Write a little at a time: a pool that has no free block holds every write for a minute.
    let mut files = 0;
    let mut write = |megabytes: u64| {
        files += 1;
        write_file(&at.join(format!("file-{files}")), &vec![0xA5_u8; (megabytes * MIB) as usize]);
        rustix::fs::sync();
    };
    while fill_of(&pool).data_percent < Fill::SHORT_OF_DATA - 2.0 {
        write(16);
    }
    assert_eq!(fill_of(&pool).full(), None);
    while fill_of(&pool).data_percent < Fill::SHORT_OF_DATA {
        write(2);
    }
    let short = fill_of(&pool);
    assert_eq!((short.short(), short.full()), (Some(Lack::Data), None), "{short:?}");
    let still_open = pool.examine("");
    assert_eq!((still_open.allocatable_bytes, still_open.message), (size * 2, None), "a pool that is short is open");
    // A snapshot of a volume in use would keep every block that the volume overwrites.
    let Err(refused) = pool.snapshot(volume, None, false) else {
        panic!("a snapshot of a volume in use was made in a pool that is short of room");
    };
    assert_eq!(refused.kind(), ErrorKind::StorageFull, "{refused}");
    let refused = refused.to_string();
    assert!(refused.contains("less than 10% of its data left") && refused.contains("volume in use"), "{refused}");
    assert!(snapshots_of(volume).is_empty(), "{:?}", snapshots_of(volume));

    while fill_of(&pool).data_percent < Fill::FULL_OF_DATA {
        write(2);
    }
    let full = fill_of(&pool);
    assert_eq!(full.full(), Some(Lack::Data), "{full:?}");
    assert!(full.data_percent < 99.0, "the pool was to be filled short of its end: {full:?}");

    // The pool keeps its volumes and takes no more volumes.
    let closed = pool.examine("");
    assert_eq!((closed.state, closed.allocatable_bytes), (api::PoolState::Ready, 0));
    let message = closed.message.unwrap_or_default();
    assert!(message.contains("is short of data") && message.contains("lvextend -L"), "{message}");
    assert!(closed.available_bytes > 0 && closed.available_bytes <= size / 20, "{}", closed.available_bytes);

    // A little free space does not open the pool: it would close again at the next write.
    while fill_of(&pool).data_percent >= Fill::FULL_OF_DATA - 1.0 {
        fs::remove_file(at.join(format!("file-{files}"))).unwrap();
        files -= 1;
        rustix::fs::sync();
    }
    let eased = fill_of(&pool);
    assert_eq!((eased.short(), eased.full()), (Some(Lack::Data), None), "{eased:?}");
    let still_closed = pool.examine("");
    assert_eq!(still_closed.allocatable_bytes, 0, "{eased:?}");
    assert!(still_closed.message.is_some());

    // A snapshot of a volume that nothing has mounted keeps no extra blocks. So the volume can
    // still be copied out of the pool, with an ordinary pass of a copy or with the last pass.
    unpublish(&at);
    for at_rest in [false, true] {
        let leaving = pool.snapshot(volume, None, at_rest).map(|pass| pass.described.size_bytes);
        assert_eq!(leaving.unwrap(), 1024 * MIB, "at rest: {at_rest}");
        pool.rest(volume);
        assert_eq!(snapshots_of(volume).len(), 1);
    }
    pool.forget(volume).unwrap();

    // The space that the volume frees returns to the pool, and the pool is open again.
    publish(&pool, volume, &at, false, &[]).unwrap();
    for file in 1..=files {
        fs::remove_file(at.join(format!("file-{file}"))).unwrap();
    }
    rustix::fs::sync();
    let freed = fill_of(&pool);
    assert_eq!((freed.short(), freed.full()), (None, None), "{freed:?}");
    let reopened = pool.examine("");
    assert_eq!((reopened.allocatable_bytes, reopened.message), (size * 2, None));
    assert!(pool.snapshot(volume, None, false).is_ok(), "a pool with room gives a snapshot of a volume in use");
    pool.rest(volume);

    unpublish(&at);
    pool.remove(volume).unwrap();
    assert!(snapshots_of(volume).is_empty());
    remove_pool(name);
}

/// Returns the size of a block device, as a pod sees it.
fn device_bytes(device: &Path) -> u64 {
    use std::io::Seek;
    fs::File::open(device).unwrap().seek(std::io::SeekFrom::End(0)).unwrap()
}

/// Returns an empty file to bind-mount a device at. The driver creates such a file at the path that
/// the kubelet gives.
fn place(test: &str) -> PathBuf {
    let path = target(test).join("device");
    fs::write(&path, "").unwrap();
    path
}

/// A pod that gets a block volume gets the kernel device node `/dev/dm-N` when that node exists and
/// is the device of the volume, because udev sets its owner and its mode. Otherwise the pod gets
/// the node that LVM made.
#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn pod_is_given_the_node_of_the_device_that_udev_of_the_node_keeps() {
    use std::os::unix::fs::MetadataExt;
    let source = backend();
    let volume = "pv-block-node";
    let mut made = passport(volume, "ext4", 32 * MIB, &[]);
    made.spec.fs_type = None;
    made.spec.volume_mode = api::VolumeMode::Block;
    ensure(&source, &made).unwrap();

    // On a node where nothing maintains the kernel device nodes (`/dev/dm-N`), the pod gets the
    // node that LVM made.
    let first = place("block-node-first");
    source.attach(volume, &first, false).unwrap();
    let given = fs::metadata(&first).unwrap();
    assert!(given.file_type().is_block_device());

    // The node that udev maintains: it has the kernel name `dm-N`, the group `disk`, and it is open
    // to that group.
    let (major, minor) = (rustix::fs::major(given.rdev()), rustix::fs::minor(given.rdev()));
    let kept = PathBuf::from(format!("/dev/dm-{minor}"));
    let made_here = !kept.exists();
    if made_here {
        let numbers = [major.to_string(), minor.to_string()];
        let status = Command::new("mknod").arg(&kept).arg("b").args(numbers).status().expect("mknod runs");
        assert!(status.success());
    }
    const DISK: u32 = 6;
    std::os::unix::fs::chown(&kept, Some(0), Some(DISK)).unwrap();
    fs::set_permissions(&kept, fs::Permissions::from_mode(0o660)).unwrap();

    let second = place("block-node-second");
    source.attach(volume, &second, false).unwrap();
    let given = fs::metadata(&second).unwrap();
    assert!(given.file_type().is_block_device());
    assert_eq!((given.uid(), given.gid(), given.mode() & 0o777), (0, DISK, 0o660));
    assert_eq!((rustix::fs::major(given.rdev()), rustix::fs::minor(given.rdev())), (major, minor));
    // Whichever node a pod got, it counts as a use of the volume.
    let mut shown = source.mounted_at(&mountinfo(), volume);
    shown.sort();
    assert_eq!(shown, [first.clone(), second.clone()]);

    // When the node with that name is the node of another device, the pod does not get it.
    unpublish(&second);
    fs::remove_file(&kept).unwrap();
    let other = [major.to_string(), (minor + 1000).to_string()];
    assert!(Command::new("mknod").arg(&kept).arg("b").args(other).status().unwrap().success());
    source.attach(volume, &second, false).unwrap();
    let given = fs::metadata(&second).unwrap();
    assert_eq!((rustix::fs::major(given.rdev()), rustix::fs::minor(given.rdev())), (major, minor));

    unpublish(&second);
    unpublish(&first);
    fs::remove_file(&kept).unwrap();
    if !made_here {
        let numbers = [major.to_string(), minor.to_string()];
        assert!(Command::new("mknod").arg(&kept).arg("b").args(numbers).status().unwrap().success());
    }
    source.remove(volume).unwrap();
}

/// A block volume is created without a filesystem, and a pod gets it as a device. It is expanded,
/// copied to another thin pool and handed over like any other volume.
#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn block_volume_is_given_as_its_device_and_travels_as_any_other() {
    use std::os::unix::fs::FileExt;
    let (source, target) = (backend(), other_pool("pool-block"));
    let volume = "pv-block";
    let size = 64 * MIB;
    let mut made = passport(volume, "ext4", size, &[]);
    made.spec.fs_type = None;
    made.spec.volume_mode = api::VolumeMode::Block;
    ensure(&source, &made).unwrap();

    // The device is empty: no filesystem was made, and the volume uses no block of the pool.
    let name = format!("vol.{volume}");
    let tags = reported(&name, "lv_tags").unwrap();
    assert!(tags.split(',').any(|tag| tag == "block") && !tags.contains("fs="), "{tags}");
    assert_eq!(reported(&name, "data_percent").as_deref(), Some("0.00"));
    assert_eq!(source.usage(volume).unwrap().map(|usage| usage.used_bytes), Some(0));
    let read = api::Passport::parse(&source.passport(volume).unwrap()).unwrap();
    assert_eq!((read.spec.volume_mode, read.spec.fs_type), (api::VolumeMode::Block, None));

    // A volume is either a block volume or a volume with a filesystem. A block volume is not
    // mounted as a filesystem, and a volume with a filesystem is not given as a device.
    let refused = publish(&source, volume, &self::target("block-as-filesystem"), false, &[]).unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::InvalidInput, "{refused}");
    ensure(&source, &passport("pv-block-not", "ext4", 32 * MIB, &[])).unwrap();
    let refused = source.attach("pv-block-not", &place("block-not"), false).unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::InvalidInput, "{refused}");
    assert!(source.mounted_at(&mountinfo(), "pv-block-not").is_empty());
    source.remove("pv-block-not").unwrap();
    assert!(source.mounted_at(&mountinfo(), volume).is_empty());

    // A pod gets the device node, bind-mounted at a file.
    let first = place("block-first");
    source.attach(volume, &first, false).unwrap();
    assert!(fs::metadata(&first).unwrap().file_type().is_block_device());
    assert_eq!(device_bytes(&first), size);
    assert_eq!(source.mounted_at(&mountinfo(), volume), std::slice::from_ref(&first));
    let written = noise(7, 2 * MIB as usize);
    let device = fs::OpenOptions::new().read(true).write(true).open(&first).unwrap();
    device.write_all_at(&written, MIB).unwrap();
    device.sync_all().unwrap();
    drop(device);

    // A second pod of the same node gets the device too, and each of them counts as a use of the
    // volume.
    let second = place("block-second");
    source.attach(volume, &second, true).unwrap();
    let mut shown = source.mounted_at(&mountinfo(), volume);
    shown.sort();
    assert_eq!(shown, [first.clone(), second.clone()]);
    let mut read_back = vec![0u8; written.len()];
    fs::File::open(&second).unwrap().read_exact_at(&mut read_back, MIB).unwrap();
    assert!(read_back == written);
    unpublish(&second);
    assert!(fs::metadata(&second).unwrap().file_type().is_file(), "what the device was bound at is a file again");

    // The volume grows while the pod has it.
    let larger = api::Passport { spec: api::LocalPathVolumeSpec { size_bytes: 2 * size, ..made.spec.clone() }, ..made };
    ensure(&source, &larger).unwrap();
    assert_eq!(device_bytes(&first), 2 * size);

    // A copy is made while the pod has the volume. The last pass is refused until the pod releases
    // the volume.
    let (whole, received) = pass(&source, &target, volume, false).unwrap();
    assert_eq!((whole.base.as_deref(), whole.size_bytes), (None, 2 * size));
    assert!(received.written_bytes >= 2 * MIB && received.written_bytes < size, "{received:?}");
    let busy = source.snapshot(volume, Some(&whole.token), true).err().expect("the volume is given to a pod");
    assert_eq!(busy.kind(), ErrorKind::ResourceBusy, "{busy}");
    assert!(busy.to_string().contains("block-first"), "{busy}");
    // The volume is also not moved to the trash or removed while a pod has it, although no process
    // has the device open.
    for refused in [source.trash(volume, 4_000_000_000), source.remove(volume)] {
        let refused = refused.unwrap_err();
        assert_eq!(refused.kind(), ErrorKind::ResourceBusy, "{refused}");
        assert!(refused.to_string().contains("block-first"), "{refused}");
    }
    assert!(source.exists(volume).unwrap());
    let last_words = noise(8, 4096);
    let device = fs::OpenOptions::new().write(true).open(&first).unwrap();
    device.write_all_at(&last_words, 100 * MIB).unwrap();
    device.sync_all().unwrap();
    drop(device);
    unpublish(&first);
    assert!(source.mounted_at(&mountinfo(), volume).is_empty());
    let (last, _) = pass(&source, &target, volume, true).unwrap();
    assert_eq!(last.base.as_deref(), Some(whole.token.as_str()));
    compare(&source, &target, volume).unwrap();

    // The copy becomes the volume. It is a block volume, like the volume that it was copied from.
    let moved = api::Passport { moves: 1, ..larger.clone() };
    target.seal_incoming(volume, &moved.to_json()).unwrap();
    source.remove(volume).unwrap();
    target.accept(volume).unwrap();
    ensure(&target, &moved).unwrap();
    let read = api::Passport::parse(&target.passport(volume).unwrap()).unwrap();
    assert_eq!((read.spec.volume_mode, read.moves), (api::VolumeMode::Block, 1));
    let arrived = place("block-arrived");
    target.attach(volume, &arrived, false).unwrap();
    assert_eq!(device_bytes(&arrived), 2 * size);
    let device = fs::File::open(&arrived).unwrap();
    device.read_exact_at(&mut read_back, MIB).unwrap();
    assert!(read_back == written);
    let mut tail = vec![0u8; last_words.len()];
    device.read_exact_at(&mut tail, 100 * MIB).unwrap();
    assert!(tail == last_words);
    // A range that was never written reads as zeros in the copy too.
    device.read_exact_at(&mut tail, 40 * MIB).unwrap();
    assert!(tail.iter().all(|byte| *byte == 0));
    drop(device);
    unpublish(&arrived);
    target.remove(volume).unwrap();
    remove_pool("pool-block");
}

fn tags_of_copy(volume: &str) -> String {
    reported(&format!("incoming.{volume}"), "lv_tags").expect("the volume has a copy")
}

/// Checks the trial mount of a copy of a volume with `filesystem`. The copy is made from a snapshot
/// that was taken while a pod used the volume. The receiving node mounts the copy once, and the
/// mount does not change the copy.
fn copy_is_tried(filesystem: &str) {
    let pool = format!("pool-tried-{filesystem}");
    let (source, target) = (backend(), other_pool(&pool));
    let volume = format!("pv-tried-{filesystem}");
    let volume = volume.as_str();
    // An XFS filesystem cannot be made smaller than 300 MiB.
    ensure(&source, &passport(volume, filesystem, 320 * MIB, &[])).unwrap();
    let at = self::target(&format!("tried-{filesystem}"));
    publish(&source, volume, &at, false, &[]).unwrap();
    write_file(&at.join("first"), &noise(11, 4 * MIB as usize));
    // Delete a file while a process has it open. ext4 removes such a file at the next mount, even a
    // read-only mount, if its device accepts writes.
    write_file(&at.join("held"), &noise(13, MIB as usize));
    let held = fs::File::open(at.join("held")).unwrap();
    fs::remove_file(at.join("held")).unwrap();
    assert!(Command::new("sync").status().unwrap().success());

    // There is nothing to try before a copy is equal to a snapshot.
    assert!(target.try_mount(volume, filesystem).unwrap().is_none());
    assert_eq!(target.incoming().unwrap(), Vec::<String>::new(), "a trial makes no copy");

    pass(&source, &target, volume, false).unwrap();
    assert!(!tags_of_copy(volume).contains("mounts"), "{}", tags_of_copy(volume));
    assert!(target.try_mount(volume, filesystem).unwrap().is_none());
    assert!(tags_of_copy(volume).contains("mounts"), "{}", tags_of_copy(volume));
    let attr = reported(&format!("incoming.{volume}"), "lv_attr").unwrap();
    assert_eq!(attr.chars().nth(1), Some('w'), "the copy takes writes again: {attr}");
    let mounted = mountinfo();
    assert!(!mounted.contains(&format!("incoming.{}", volume.replace('-', "--"))), "the copy stays mounted: {mounted}");
    // The mount wrote nothing: the copy is still equal to the snapshot, block for block.
    compare(&source, &target, volume).unwrap();

    // After a pass that sends the changes, the copy is still recorded as tried.
    write_file(&at.join("second"), &noise(12, MIB as usize));
    let (delta, _) = pass(&source, &target, volume, false).unwrap();
    assert!(delta.base.is_some(), "{delta:?}");
    assert!(tags_of_copy(volume).contains("mounts"), "{}", tags_of_copy(volume));

    drop(held);
    unpublish(&at);
    target.discard_incoming(volume).unwrap();
    source.remove(volume).unwrap();
    remove_pool(&pool);
}

/// The trial mount of a copy with ext4, see [`copy_is_tried`].
#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn copy_of_ext4_is_mounted_once_where_it_arrives_and_is_not_changed_by_it() {
    copy_is_tried("ext4");
}

/// The trial mount of a copy with XFS, see [`copy_is_tried`].
#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn copy_of_xfs_is_mounted_once_where_it_arrives_and_is_not_changed_by_it() {
    copy_is_tried("xfs");
}

/// When the kernel of the receiving node cannot mount the filesystem of a copy, `try_mount` returns
/// the error of the kernel before the copy becomes the volume. The copy stays as it is and accepts
/// writes again.
#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn copy_that_the_kernel_does_not_mount_is_told_before_it_is_the_volume() {
    use std::os::unix::fs::FileExt;
    let (source, target) = (backend(), other_pool("pool-refused"));
    let volume = "pv-refused";
    ensure(&source, &passport(volume, "ext4", 64 * MIB, &[])).unwrap();
    // Make a superblock that no kernel accepts, in the way an older kernel does not accept the
    // superblock of a newer kernel: set a bit among the incompatible features of ext4, and leave
    // the checksum of the superblock as it was.
    let device = source.source(volume).unwrap().expect("the volume is there");
    let superblock = fs::OpenOptions::new().write(true).open(&device).unwrap();
    superblock.write_all_at(&[0x80], 1024 + 0x60 + 3).unwrap();
    superblock.sync_all().unwrap();
    drop(superblock);

    pass(&source, &target, volume, true).unwrap();
    let refused = target.try_mount(volume, "ext4").unwrap().expect("the kernel refuses the filesystem");
    assert!(refused.to_string().contains("cannot mount"), "{refused}");
    let attr = reported(&format!("incoming.{volume}"), "lv_attr").unwrap();
    assert_eq!(attr.chars().nth(1), Some('w'), "the copy takes writes again: {attr}");
    assert!(!tags_of_copy(volume).contains("mounts"), "{}", tags_of_copy(volume));
    assert!(target.base(volume).unwrap().is_some(), "the copy is kept as it is");
    assert!(!target.arrived(volume).unwrap());

    // The next attempt gets the same answer. This is also true after an agent was stopped in the
    // middle of a trial mount and left the copy read-only.
    lvm(&["lvchange", "-qq", "-pr", &format!("{}/incoming.{volume}", group())]);
    assert!(target.try_mount(volume, "ext4").unwrap().is_some());
    let attr = reported(&format!("incoming.{volume}"), "lv_attr").unwrap();
    assert_eq!(attr.chars().nth(1), Some('w'), "the copy takes writes again: {attr}");
    let mounted = mountinfo();
    assert!(!mounted.contains("incoming.pv--refused"), "the copy stays mounted: {mounted}");

    target.discard_incoming(volume).unwrap();
    source.remove(volume).unwrap();
    remove_pool("pool-refused");
}

/// A pass that was stopped cannot confirm a copy that another pass has opened since. Only the pass
/// that opened the copy last can record which snapshot the copy is equal to.
#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn pass_that_was_stopped_does_not_speak_for_a_copy_another_pass_has_opened() {
    let (source, target) = (backend(), other_pool("pool-late"));
    let volume = "pv-late";
    ensure(&source, &passport(volume, "ext4", 64 * MIB, &[])).unwrap();
    let at = self::target("late");
    publish(&source, volume, &at, false, &[]).unwrap();
    fs::write(at.join("first"), noise(1, MIB as usize)).unwrap();
    let (first, _) = pass(&source, &target, volume, false).unwrap();
    assert_eq!(target.base(volume).unwrap().as_deref(), Some(first.token.as_str()));

    // The next pass ("stopped") is stopped after it received its whole stream and before it
    // recorded which snapshot the copy is equal to. The pass after it ("next") opens the copy and
    // is stopped in the middle of its stream.
    fs::write(at.join("second"), noise(2, 4 * MIB as usize)).unwrap();
    let begun = source.snapshot(volume, Some(&first.token), false).unwrap();
    let stream = stream_of(&begun, false);
    source.rest(volume);
    let size = begun.described.size_bytes;
    let device = target.open(volume, size, false, "stopped").unwrap();
    blocks::receive(&mut stream.as_slice(), &blocks::open(&device, true).unwrap(), size, None).unwrap();
    let device = target.open(volume, size, false, "next").unwrap();
    let cut = &stream[..stream.len() / 2];
    blocks::receive(&mut &cut[..], &blocks::open(&device, true).unwrap(), size, None).unwrap_err();

    // The late `confirm` of the first of them is refused: the copy belongs to the pass that opened
    // it last, and it is equal to no snapshot. No trial mount is made on it, and the next pass
    // sends everything.
    let late = target.confirm(volume, &begun.described.token, "stopped").unwrap_err();
    assert!(late.to_string().contains("opened by another pass"), "{late}");
    assert_eq!(target.base(volume).unwrap(), None);
    assert!(target.try_mount(volume, "ext4").unwrap().is_none());
    let tags = tags_of_copy(volume);
    assert!(tags.split(',').any(|tag| tag == "pass=next") && !tags.contains("pass=stopped"), "{tags}");

    // The pass that opened the copy last confirms it, after its stream is complete. A second
    // `confirm` changes nothing.
    blocks::receive(&mut stream.as_slice(), &blocks::open(&device, true).unwrap(), size, None).unwrap();
    target.confirm(volume, &begun.described.token, "next").unwrap();
    target.confirm(volume, &begun.described.token, "next").unwrap();
    assert_eq!(target.base(volume).unwrap().as_deref(), Some(begun.described.token.as_str()));

    // The pass name belongs to the copy. The volume that the copy becomes does not have it.
    unpublish(&at);
    pass(&source, &target, volume, true).unwrap();
    assert!(tags_of_copy(volume).contains(&format!("pass={PASS}")));
    let made = api::Passport::parse(&source.passport(volume).unwrap()).unwrap();
    target.seal_incoming(volume, &api::Passport { moves: 1, ..made }.to_json()).unwrap();
    source.remove(volume).unwrap();
    target.accept(volume).unwrap();
    let tags = reported(&format!("vol.{volume}"), "lv_tags").unwrap();
    assert!(!tags.contains("pass="), "{tags}");

    target.remove(volume).unwrap();
    remove_pool("pool-late");
}

/// A copy records only one snapshot that it is equal to. A copy that was left read-only becomes a
/// volume that accepts writes.
#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn copy_equals_one_snapshot_and_becomes_a_volume_that_takes_writes() {
    let (source, target) = (backend(), other_pool("pool-settled"));
    let volume = "pv-settled";
    let made = passport(volume, "ext4", 64 * MIB, &[]);
    ensure(&source, &made).unwrap();
    let (first, _) = pass(&source, &target, volume, true).unwrap();
    let copy = format!("{}/incoming.{volume}", group());

    // A pass that was stopped recorded its snapshot (`base=stale`) after the next pass had opened
    // the copy. When the next pass confirms, only its own snapshot stays recorded.
    lvm(&["lvchange", "-qq", "--addtag", "base=stale", &copy]);
    target.confirm(volume, &first.token, PASS).unwrap();
    let bases =
        |tags: String| tags.split(',').filter(|tag| tag.starts_with("base=")).map(str::to_string).collect::<Vec<_>>();
    assert_eq!(bases(tags_of_copy(volume)), [format!("base={}", first.token)]);
    assert_eq!(target.base(volume).unwrap().as_deref(), Some(first.token.as_str()));
    // A second `confirm` changes nothing.
    target.confirm(volume, &first.token, PASS).unwrap();
    assert_eq!(bases(tags_of_copy(volume)), [format!("base={}", first.token)]);

    // An agent that was stopped during a trial mount left the copy read-only. The copy is sealed
    // and becomes the volume, and the volume accepts writes.
    target.seal_incoming(volume, &api::Passport { moves: 1, ..made.clone() }.to_json()).unwrap();
    lvm(&["lvchange", "-qq", "-pr", &copy]);
    source.remove(volume).unwrap();
    target.accept(volume).unwrap();
    let attr = reported(&format!("vol.{volume}"), "lv_attr").unwrap();
    assert_eq!(attr.chars().nth(1), Some('w'), "the volume takes writes: {attr}");
    let at = self::target("settled");
    publish(&target, volume, &at, false, &[]).unwrap();
    write_file(&at.join("written"), b"after the handover");
    unpublish(&at);
    target.remove(volume).unwrap();
    remove_pool("pool-settled");
}

/// `open` does not create the copy again while something still has the device of the copy open, for
/// example the writer of a pass that was stopped. So a late write of that pass cannot land in the
/// copy of the next pass.
#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn copy_is_not_made_anew_while_the_pass_before_has_its_device_open() {
    use std::os::unix::fs::FileExt;

    let target = other_pool("pool-held");
    let volume = "pv-held";
    let size = 64 * MIB;
    // A pass opens the copy and its device, and starts to write its stream. The pass is stopped,
    // but its writer thread has not ended yet, or has not run yet: the thread still has the device
    // open.
    let device = target.open(volume, size, true, "stopped").unwrap();
    let writer = fs::OpenOptions::new().write(true).open(&device).unwrap();
    // The copy is equal to no snapshot now, so the next pass sends everything and needs an empty
    // copy. It does not get one while the writer has the device open. So nothing of the next pass
    // is written to a device where a late write of the stopped pass can still land.
    assert_eq!(target.base(volume).unwrap(), None);
    let refused = target.open(volume, size, true, "next").unwrap_err();
    assert!(refused.to_string().contains("in use"), "{refused}");
    assert!(tags_of_copy(volume).contains("pass=stopped"), "the copy is the one of the pass before");

    // The late write lands and the writer ends. The copy that the next pass opens has nothing of
    // that write.
    writer.write_all_at(&[0xaa; 4096], 0).unwrap();
    writer.sync_all().unwrap();
    drop(writer);
    let device = target.open(volume, size, true, "next").unwrap();
    let mut start = [0xffu8; 4096];
    fs::File::open(&device).unwrap().read_exact_at(&mut start, 0).unwrap();
    assert!(start.iter().all(|byte| *byte == 0), "a copy that starts anew is empty");
    assert!(tags_of_copy(volume).contains("pass=next"));

    target.discard_incoming(volume).unwrap();
    remove_pool("pool-held");
}

/// Makes one pass of `volume` from `source` to `target` in `parts` parts that run at the same time,
/// as two agents that copy in parts make it. Returns what the source node said about the pass, what
/// the parts did to the copy, and how many chunks they brought.
fn pass_in_parts(
    source: &ThinLvm,
    target: &ThinLvm,
    volume: &str,
    at_rest: bool,
    parts: usize,
) -> std::io::Result<(blocks::Described, blocks::Received, usize)> {
    let have = target.base(volume)?;
    let pass = source.snapshot(volume, have.as_deref(), at_rest)?;
    let described = pass.described.clone();
    let device = target.open(volume, described.size_bytes, described.base.is_none(), PASS)?;
    let copy = blocks::open(&device, true)?;
    let snapshot = blocks::open(&pass.device, false)?;
    let queue = blocks::Queue::new(&pass.changes, described.size_bytes, false);
    // Each part is a pipe between a thread that reads the snapshot and a thread that writes the
    // copy.
    let taken: Vec<std::io::Result<(blocks::Received, Vec<blocks::Range>)>> = std::thread::scope(|threads| {
        let (queue, snapshot, copy, size) = (&queue, &snapshot, &copy, described.size_bytes);
        let receiving: Vec<_> = (0..parts)
            .map(|_| {
                let (from, mut to) = std::io::pipe().unwrap();
                threads.spawn(move || blocks::send_part(snapshot, queue, false, 0, &mut to).map(drop));
                threads.spawn(move || blocks::receive_part(&mut std::io::BufReader::new(from), copy, size, None))
            })
            .collect();
        receiving.into_iter().map(|part| part.join().unwrap()).collect()
    });
    drop(snapshot);
    source.rest(volume);
    let mut received = blocks::Received::default();
    let mut chunks = Vec::new();
    for part in taken {
        let (part, brought) = part?;
        received.written_bytes += part.written_bytes;
        received.discarded_bytes += part.discarded_bytes;
        chunks.extend(brought);
    }
    assert!(blocks::covers(&chunks, described.size_bytes), "the pass is not whole: {chunks:?}");
    target.confirm(volume, &described.token, PASS)?;
    Ok((described, received, chunks.len()))
}

/// Compares the whole copy of `volume` on `target` with the snapshot on `source` that the copy is
/// equal to, in `parts` parts that run at the same time. Returns the number of bytes that were
/// compared.
fn compare_in_parts(source: &ThinLvm, target: &ThinLvm, volume: &str, parts: usize) -> std::io::Result<u64> {
    let token = target.base(volume)?.expect("the copy equals a snapshot");
    let kept = source.kept(volume, &token)?;
    let size = kept.described.size_bytes;
    let copy = target.copy(volume)?;
    let device = blocks::open(&copy.device, false)?;
    let snapshot = blocks::open(&kept.device, false)?;
    let queue = blocks::Queue::new(&kept.changes, size, true);
    let taken: Vec<std::io::Result<(blocks::Received, Vec<blocks::Range>)>> = std::thread::scope(|threads| {
        let (queue, snapshot, device, mapped) = (&queue, &snapshot, &device, copy.mapped.as_slice());
        let comparing: Vec<_> = (0..parts)
            .map(|_| {
                let (from, mut to) = std::io::pipe().unwrap();
                threads.spawn(move || blocks::send_part(snapshot, queue, true, 0, &mut to).map(drop));
                threads
                    .spawn(move || blocks::receive_part(&mut std::io::BufReader::new(from), device, size, Some(mapped)))
            })
            .collect();
        comparing.into_iter().map(|part| part.join().unwrap()).collect()
    });
    drop(snapshot);
    source.rest(volume);
    let (mut compared, mut chunks) = (0, Vec::new());
    for part in taken {
        let (part, brought) = part?;
        compared += part.compared_bytes;
        chunks.extend(brought);
    }
    assert!(blocks::covers(&chunks, size), "the comparison is not of the whole volume: {chunks:?}");
    // When the copy is larger than the volume, the bytes after the end of the volume must be zeros.
    blocks::holds_nothing(&device, &copy.mapped, blocks::Range { offset: size, length: copy.size_bytes - size })?;
    Ok(compared)
}

/// A volume is copied to another thin pool in parts that run at the same time: the passes, the
/// comparisons (which find a changed block of the copy), and the hand over.
#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn volume_travels_to_another_thin_pool_in_parts() {
    use std::os::unix::fs::FileExt;
    let (source, target) = (backend(), other_pool("pool-parts"));
    let volume = "pv-parts";
    let size = 256 * MIB;
    let made = passport(volume, "ext4", size, &[]);
    ensure(&source, &made).unwrap();
    let at = self::target("parts-source");
    publish(&source, volume, &at, false, &[]).unwrap();
    // 150 MiB: more than two chunks of 64 MiB.
    let first = noise(1, 150 * MIB as usize);
    write_file(&at.join("first"), &first);

    // The first pass sends everything that the snapshot has, in three parts, while a pod uses the
    // volume.
    let (whole, brought, chunks) = pass_in_parts(&source, &target, volume, false, 3).unwrap();
    assert_eq!((whole.base.as_deref(), whole.size_bytes), (None, size));
    assert!(brought.written_bytes >= 150 * MIB && brought.written_bytes < size, "{brought:?}");
    assert!(chunks >= 3, "{chunks} chunks");
    assert_eq!(target.base(volume).unwrap().as_deref(), Some(whole.token.as_str()));
    let compared = compare_in_parts(&source, &target, volume, 3).unwrap();
    assert!(compared >= 150 * MIB, "{compared} bytes were compared");

    // Change one block of the copy at a time: the first block, which every filesystem has, and the
    // last block that the copy has mapped. The comparison must find each change.
    let copy = target.copy(volume).unwrap();
    let device = fs::OpenOptions::new().read(true).write(true).open(&copy.device).unwrap();
    let last = copy.mapped.last().expect("the copy has blocks").end() - 4096;
    for at in [0, last] {
        let mut original = vec![0u8; 4096];
        device.read_exact_at(&mut original, at).unwrap();
        let changed: Vec<u8> = original.iter().map(|byte| !byte).collect();
        device.write_all_at(&changed, at).unwrap();
        device.sync_all().unwrap();
        let differs = compare_in_parts(&source, &target, volume, 3).unwrap_err();
        assert_eq!(differs.kind(), ErrorKind::InvalidData, "byte {at}: {differs}");
        device.write_all_at(&original, at).unwrap();
        device.sync_all().unwrap();
    }
    drop(device);
    compare_in_parts(&source, &target, volume, 3).unwrap();

    // The pod keeps working. The next pass sends what differs, and discards in the copy what the
    // volume has discarded.
    let second = noise(2, 4 * MIB as usize);
    write_file(&at.join("second"), &second);
    fs::remove_file(at.join("first")).unwrap();
    assert!(Command::new("fstrim").arg(&at).status().unwrap().success());
    let (delta, changed, _) = pass_in_parts(&source, &target, volume, false, 3).unwrap();
    assert_eq!(delta.base.as_deref(), Some(whole.token.as_str()));
    assert!(changed.written_bytes >= 4 * MIB && changed.written_bytes < brought.written_bytes, "{changed:?}");
    assert!(changed.discarded_bytes >= 100 * MIB, "the blocks of the removed file: {changed:?}");
    compare_in_parts(&source, &target, volume, 3).unwrap();

    // The last pass, of the volume at rest, has more parts than chunks.
    write_file(&at.join("third"), b"written before the pod was gone");
    unpublish(&at);
    let (last, _, chunks) = pass_in_parts(&source, &target, volume, true, 8).unwrap();
    assert_eq!(last.base.as_deref(), Some(delta.token.as_str()));
    assert!(chunks < 8, "{chunks} chunks");

    // The copy becomes the volume, with the data that the volume had.
    target.seal_incoming(volume, &api::Passport { moves: 1, ..made.clone() }.to_json()).unwrap();
    source.remove(volume).unwrap();
    target.accept(volume).unwrap();
    let at = self::target("parts-target");
    publish(&target, volume, &at, false, &[]).unwrap();
    assert!(fs::read(at.join("second")).unwrap() == second);
    assert_eq!(fs::read(at.join("third")).unwrap(), b"written before the pod was gone");
    assert!(!at.join("first").exists());
    unpublish(&at);
    target.remove(volume).unwrap();
    remove_pool("pool-parts");
}

/// A pass in parts stops in the middle of a chunk. Nobody confirms such a pass, so the copy is
/// equal to no snapshot, and the next pass sends the whole volume again.
#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn pass_in_parts_that_lost_a_part_leaves_a_copy_that_starts_anew() {
    let (source, target) = (backend(), other_pool("pool-lost"));
    let volume = "pv-lost";
    let size = 256 * MIB;
    ensure(&source, &passport(volume, "ext4", size, &[])).unwrap();
    let at = self::target("lost-source");
    publish(&source, volume, &at, false, &[]).unwrap();
    write_file(&at.join("first"), &noise(1, 100 * MIB as usize));
    let (whole, _, _) = pass_in_parts(&source, &target, volume, false, 2).unwrap();
    assert_eq!(target.base(volume).unwrap().as_deref(), Some(whole.token.as_str()));

    // The next pass has at least two chunks. The test sends them as one part and gives the receiver
    // only the first half of the stream, like a connection that breaks in the middle of a chunk.
    write_file(&at.join("second"), &noise(2, 100 * MIB as usize));
    let pass = source.snapshot(volume, Some(&whole.token), false).unwrap();
    let described = pass.described.clone();
    let snapshot = blocks::open(&pass.device, false).unwrap();
    let queue = blocks::Queue::new(&pass.changes, described.size_bytes, false);
    assert!(queue.chunks() >= 2, "{} chunks", queue.chunks());
    let mut stream = Vec::new();
    blocks::send_part(&snapshot, &queue, false, 0, &mut stream).unwrap();
    drop(snapshot);
    source.rest(volume);
    let device = target.open(volume, described.size_bytes, described.base.is_none(), "1.1").unwrap();
    let copy = blocks::open(&device, true).unwrap();
    let cut = &stream[..stream.len() / 2];
    let died = blocks::receive_part(&mut &cut[..], &copy, described.size_bytes, None).unwrap_err();
    assert_eq!(died.kind(), ErrorKind::UnexpectedEof, "{died}");
    drop(copy);

    // Nobody confirmed the pass. So the copy is equal to no snapshot, whatever part of the pass was
    // written.
    assert_eq!(target.base(volume).unwrap(), None);
    assert!(!tags_of_copy(volume).contains("base="), "{}", tags_of_copy(volume));
    // So the next pass sends everything, and the copy is then equal to the volume.
    let (again, brought, _) = pass_in_parts(&source, &target, volume, false, 2).unwrap();
    assert_eq!(again.base, None);
    assert!(brought.written_bytes >= 200 * MIB, "{brought:?}");
    compare_in_parts(&source, &target, volume, 2).unwrap();

    unpublish(&at);
    target.discard_incoming(volume).unwrap();
    source.forget(volume).unwrap();
    source.remove(volume).unwrap();
    remove_pool("pool-lost");
}

/// A volume is copied as blocks to a StorageClass with another `dirMode`. The copy is sealed
/// with the old `dirMode` in its passport. After the copy becomes the volume, `ensure` with the
/// new passport sets the new mode on the root directory.
#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn root_of_a_volume_that_came_as_blocks_gets_the_mode_of_its_new_description() {
    use std::os::unix::fs::PermissionsExt;
    let (source, target) = (backend(), other_pool("pool-root"));
    let volume = "pv-root";
    let made = passport(volume, "ext4", 64 * MIB, &[]);
    ensure(&source, &made).unwrap();
    pass(&source, &target, volume, true).unwrap();

    let mut wanted = api::Passport { moves: 1, ..made.clone() };
    wanted.spec.storage_class = Some("local-thin-open".into());
    wanted.spec.dir_mode = "0711".into();
    let sealed = {
        let mut sealed = wanted.clone();
        sealed.spec.dir_mode = made.spec.dir_mode.clone();
        sealed
    };
    target.seal_incoming(volume, &sealed.to_json()).unwrap();
    source.remove(volume).unwrap();
    target.accept(volume).unwrap();
    let read = api::Passport::parse(&target.passport(volume).unwrap()).unwrap();
    assert_eq!(read.spec.dir_mode, "0750", "the volume says the mode its root has");
    assert_eq!(read.spec.storage_class.as_deref(), Some("local-thin-open"));

    let limits = quota::Limits { bytes: wanted.spec.size_bytes, inodes: 0 };
    target.ensure(volume, &Params { limits, mode: 0o711, passport: &wanted.to_json() }).unwrap();
    let read = api::Passport::parse(&target.passport(volume).unwrap()).unwrap();
    assert_eq!(read.spec.dir_mode, "0711");
    let at = self::target("root-target");
    publish(&target, volume, &at, false, &[]).unwrap();
    assert_eq!(fs::metadata(&at).unwrap().permissions().mode() & 0o7777, 0o711);
    unpublish(&at);
    target.remove(volume).unwrap();
    remove_pool("pool-root");
}

/// The StorageClass of a volume changes to one with another `dirMode`. The backend sets the new
/// mode on the root directory of the filesystem once, whether a pod has the volume mounted or not.
#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn mode_of_the_root_follows_a_dir_mode_that_has_changed() {
    use std::os::unix::fs::PermissionsExt;
    let backend = backend();
    let volume = "pv-mode";
    let mut made = passport(volume, "ext4", 64 * MIB, &[]);
    let kept = |made: &api::Passport, mode: u32| {
        let limits = quota::Limits { bytes: made.spec.size_bytes, inodes: 0 };
        backend.ensure(&made.name, &Params { limits, mode, passport: &made.to_json() }).unwrap();
    };
    kept(&made, 0o750);
    let at = target(volume);
    let mode = |at: &Path| fs::metadata(at).unwrap().permissions().mode() & 0o7777;
    publish(&backend, volume, &at, false, &[]).unwrap();
    assert_eq!(mode(&at), 0o750);
    // A pod changes the mode of the root directory of its volume. That mode stays after the next
    // `ensure`, because `dirMode` has not changed.
    fs::set_permissions(&at, fs::Permissions::from_mode(0o700)).unwrap();
    kept(&made, 0o750);
    assert_eq!(mode(&at), 0o700);

    // `dirMode` changes while a pod has the volume mounted.
    made.spec.dir_mode = "0711".into();
    kept(&made, 0o711);
    assert_eq!(mode(&at), 0o711);
    let read = api::Passport::parse(&backend.passport(volume).unwrap()).unwrap();
    assert_eq!(read.spec.dir_mode, "0711");
    // The mode is set only once: from then on the logical volume records the new `dirMode`.
    fs::set_permissions(&at, fs::Permissions::from_mode(0o700)).unwrap();
    kept(&made, 0o711);
    assert_eq!(mode(&at), 0o700);
    unpublish(&at);

    // `dirMode` changes while nothing has the volume mounted.
    made.spec.dir_mode = "0770".into();
    kept(&made, 0o770);
    assert!(backend.mounted_at(&mountinfo(), volume).is_empty(), "the mount of the agent is over");
    publish(&backend, volume, &at, false, &[]).unwrap();
    assert_eq!(mode(&at), 0o770);
    unpublish(&at);
    backend.remove(volume).unwrap();
}

/// A volume is copied to another thin pool of the same volume group. The copy takes the name of the
/// volume only after the old volume is in the trash of its pool.
#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn copy_in_another_thin_pool_of_the_group_becomes_the_volume_once_what_it_was_is_in_the_trash() {
    let (old, new) = (backend(), other_pool("pool-swap"));
    let volume = "pv-swap";
    let size = 128 * MIB;
    let made = passport(volume, "ext4", size, &[]);
    ensure(&old, &made).unwrap();
    let at = self::target("swap-old");
    publish(&old, volume, &at, false, &[]).unwrap();
    let kept = noise(7, 4 * MIB as usize);
    write_file(&at.join("kept"), &kept);

    // A warm pass while the pod runs, the trial mount of the copy, and the comparison. Then the
    // last pass, of the volume at rest. One node has both the source and the copy.
    pass(&old, &new, volume, false).unwrap();
    assert_eq!(new.try_mount(volume, "ext4").unwrap().map(|refused| refused.to_string()), None);
    assert!(compare(&old, &new, volume).unwrap().compared_bytes >= 4 * MIB);
    write_file(&at.join("late"), b"written after the warm copy");
    unpublish(&at);
    pass(&old, &new, volume, true).unwrap();
    new.seal_incoming(volume, &made.to_json()).unwrap();
    assert!(new.arrived(volume).unwrap());

    // Both pools are in one volume group. While the old data has the name of the volume, each pool
    // sees only its own of the two: the old pool sees the volume, and the new pool sees the copy.
    assert!(old.exists(volume).unwrap() && !new.exists(volume).unwrap());
    assert_eq!(old.incoming().unwrap(), Vec::<String>::new());
    assert_eq!(new.incoming().unwrap(), [volume]);
    assert_eq!(reported(&format!("vol.{volume}"), "pool_lv").as_deref(), Some(THIN_POOL));

    // The hand over: the old volume goes to the trash of its pool, together with its snapshots, and
    // the copy takes the name of the volume.
    let expires = 4_000_000_000;
    old.trash(volume, expires).unwrap();
    assert!(!old.exists(volume).unwrap());
    assert!(snapshots_of(volume).is_empty());
    assert!(new.arrived(volume).unwrap(), "the copy that waits to become the volume stays");
    new.accept(volume).unwrap();
    assert!(new.exists(volume).unwrap() && !new.arrived(volume).unwrap());
    assert_eq!(reported(&format!("vol.{volume}"), "pool_lv").as_deref(), Some("pool-swap"));
    let trashed = old.trashed().unwrap();
    assert!(trashed.iter().any(|(entry, _)| entry.volume == volume && entry.expires == expires), "{trashed:?}");
    assert_eq!(new.trashed().unwrap().len(), 0, "the trash of the other pool has nothing of it");

    let moved = api::Passport { moves: 1, ..made.clone() };
    ensure(&new, &moved).unwrap();
    let at = self::target("swap-new");
    publish(&new, volume, &at, false, &[]).unwrap();
    assert!(fs::read(at.join("kept")).unwrap() == kept);
    assert_eq!(fs::read(at.join("late")).unwrap(), b"written after the warm copy");
    unpublish(&at);

    new.remove(volume).unwrap();
    for (entry, _) in old.trashed().unwrap().iter().filter(|(entry, _)| entry.volume == volume) {
        old.purge(entry).unwrap();
    }
    remove_pool("pool-swap");
}

/// Runs one rsync pass between two trees of one node, as the agent does. With `last`, it is the
/// last pass, of a volume at rest. Returns the error of rsync when rsync fails.
fn tree_pass(
    source: &Path,
    destination: &Path,
    ext4: (bool, bool),
    last: bool,
) -> Result<(), app::transfer::PullError> {
    let local = app::transfer::Local {
        rsync: PathBuf::from("rsync"),
        volume: "pv-tree".into(),
        source: source.to_path_buf(),
        destination: destination.to_path_buf(),
        source_is_ext4: ext4.0,
        destination_is_ext4: ext4.1,
    };
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    runtime.block_on(async {
        match last {
            true => app::transfer::local_finish(&local, true).await.map(|_| ()),
            false => app::transfer::local_warm(&local, 1).await,
        }
    })
}

/// Creates files with everything that rsync must copy: an owner, a mode, a modification time, a
/// hard link, an extended attribute, and a symlink that points out of the tree.
fn plant(root: &Path) {
    use std::os::unix::fs::{chown, symlink};
    fs::create_dir_all(root.join("dir/deep")).unwrap();
    write_file(&root.join("dir/deep/data"), &noise(11, 3 * MIB as usize));
    chown(root.join("dir/deep/data"), Some(1234), Some(4321)).unwrap();
    fs::set_permissions(root.join("dir/deep/data"), fs::Permissions::from_mode(0o640)).unwrap();
    let old = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_000_000_000);
    fs::File::options().write(true).open(root.join("dir/deep/data")).unwrap().set_modified(old).unwrap();
    fs::hard_link(root.join("dir/deep/data"), root.join("dir/second-name")).unwrap();
    symlink("/etc/hostname", root.join("dir/out")).unwrap();
    write_file(&root.join("tagged"), b"with an attribute");
    rustix::fs::setxattr(root.join("tagged"), "user.lpcsi", b"kept", rustix::fs::XattrFlags::empty()).unwrap();
    fs::set_permissions(root.join("dir"), fs::Permissions::from_mode(0o2775)).unwrap();
}

/// Checks that `root` has what [`plant`] made.
fn planted(root: &Path) {
    use std::os::unix::fs::MetadataExt;
    let data = fs::metadata(root.join("dir/deep/data")).unwrap();
    assert!(fs::read(root.join("dir/deep/data")).unwrap() == noise(11, 3 * MIB as usize));
    assert_eq!((data.uid(), data.gid(), data.mode() & 0o7777, data.mtime()), (1234, 4321, 0o640, 1_000_000_000));
    assert_eq!(fs::metadata(root.join("dir/second-name")).unwrap().ino(), data.ino(), "two names of one file");
    assert_eq!(data.nlink(), 2);
    assert_eq!(fs::read_link(root.join("dir/out")).unwrap(), Path::new("/etc/hostname"), "the link, not its file");
    let mut value = [0u8; 16];
    let length = rustix::fs::getxattr(root.join("tagged"), "user.lpcsi", &mut value).unwrap();
    assert_eq!(&value[..length], b"kept");
    assert_eq!(fs::metadata(root.join("dir")).unwrap().mode() & 0o7777, 0o2775);
}

/// Returns the type of the filesystem that is mounted at `at`, from `/proc/self/mountinfo`.
fn mounted_as(at: &Path) -> String {
    let mounts = mountinfo();
    let line = mounts.lines().find(|line| line.contains(&format!(" {} ", at.display()))).expect("mounted");
    line.split(" - ").nth(1).and_then(|after| after.split(' ').next()).unwrap().to_string()
}

/// A volume gets another filesystem (XFS instead of ext4) in the same pool. Its file tree is copied
/// with rsync into a new logical volume, and that copy then becomes the volume.
#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn volume_gets_another_filesystem_in_its_pool_by_a_copy_of_its_tree() {
    let backend = backend();
    let volume = "pv-refs";
    let size = 320 * MIB;
    let made = passport(volume, "ext4", size, &[]);
    ensure(&backend, &made).unwrap();
    let at = target("refs-old");
    publish(&backend, volume, &at, false, &[]).unwrap();
    plant(&at);
    write_file(&at.join("goes"), b"removed before the last pass");

    // The warm pass, while the pod runs: the tree is read from a snapshot that is mounted
    // read-only.
    let copy = backend.incoming_tree(volume, size, "xfs", 0o750).unwrap().expect("a thin pool has trees");
    assert_eq!(mounted_as(&copy), "xfs");
    let tree = backend.tree(volume, false).unwrap().expect("a thin pool has trees");
    assert_eq!(snapshots_of(volume).len(), 1, "read from a snapshot");
    assert!(fs::write(tree.join("no"), b"").is_err(), "which takes no writes");
    // What the pod writes from now on is not in the snapshot.
    write_file(&at.join("late"), b"written after the snapshot");
    assert!(!tree.join("late").exists());
    tree_pass(&tree, &copy, (true, false), false).unwrap();
    assert!(copy.join("goes").exists() && !copy.join("lost+found").exists(), "lost+found is of the filesystem");
    backend.release_tree(volume).unwrap();
    assert!(snapshots_of(volume).is_empty(), "the snapshot was of that pass alone");
    backend.release_incoming_tree(volume).unwrap();

    // The next pass reuses the copy, with the data that it has. A volume in use is not given as a
    // tree at rest: `tree` fails.
    let copy = backend.incoming_tree(volume, size, "xfs", 0o750).unwrap().unwrap();
    assert!(copy.join("goes").exists(), "the copy of the pass before");
    let refused = backend.tree(volume, true).expect_err("a pod has the volume");
    assert_eq!(refused.kind(), ErrorKind::ResourceBusy, "{refused}");
    fs::remove_file(at.join("goes")).unwrap();
    unpublish(&at);

    // The last pass reads the volume itself, at rest.
    let tree = backend.tree(volume, true).unwrap().unwrap();
    assert!(snapshots_of(volume).is_empty(), "nothing writes to it: no snapshot");
    tree_pass(&tree, &copy, (true, false), true).unwrap();
    backend.release_tree(volume).unwrap();
    backend.release_incoming_tree(volume).unwrap();
    let becomes = passport(volume, "xfs", size, &[]);
    backend.seal_incoming(volume, &becomes.to_json()).unwrap();
    assert!(backend.arrived(volume).unwrap() && backend.exists(volume).unwrap(), "both in one pool");

    // The hand over: the old volume goes to the trash, and the copy takes its name.
    backend.trash(volume, 4_000_000_000).unwrap();
    backend.accept(volume).unwrap();
    assert!(backend.exists(volume).unwrap() && !backend.arrived(volume).unwrap());
    let moved = api::Passport { moves: 1, ..becomes };
    ensure(&backend, &moved).unwrap();
    let read = api::Passport::parse(&backend.passport(volume).unwrap()).unwrap();
    assert_eq!((read.spec.fs_type.as_deref(), read.moves), (Some("xfs"), 1));
    let at = target("refs-new");
    publish(&backend, volume, &at, false, &[]).unwrap();
    assert_eq!(mounted_as(&at), "xfs");
    planted(&at);
    assert_eq!(fs::read(at.join("late")).unwrap(), b"written after the snapshot");
    assert!(!at.join("goes").exists(), "what was removed before the last pass is gone from the copy");
    assert_eq!(fs::metadata(&at).unwrap().permissions().mode() & 0o7777, 0o750);
    write_file(&at.join("new"), b"the volume takes writes");
    unpublish(&at);

    backend.remove(volume).unwrap();
    for (entry, _) in backend.trashed().unwrap().iter().filter(|(entry, _)| entry.volume == volume) {
        backend.purge(entry).unwrap();
    }
}

/// The files of a directory are copied into a new thin volume, and the files of that volume are
/// copied back into a directory. Everything that rsync must keep arrives in both directions.
#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn directory_becomes_a_thin_volume_and_a_directory_again() {
    let backend = backend();
    let volume = "pv-totree";
    let size = 128 * MIB;
    let directory = target("totree-directory");
    plant(&directory);

    // Into the pool: a filesystem is made for the copy. Its `lost+found` stays, whatever a pass
    // removes.
    let copy = backend.incoming_tree(volume, size, "ext4", 0o2770).unwrap().unwrap();
    assert_eq!(mounted_as(&copy), "ext4");
    tree_pass(&directory, &copy, (false, true), false).unwrap();
    tree_pass(&directory, &copy, (false, true), true).unwrap();
    assert!(copy.join("lost+found").is_dir(), "a pass that removes what the source has not leaves it");
    backend.release_incoming_tree(volume).unwrap();
    assert!(!copy.exists(), "nothing is left mounted");
    let made = passport(volume, "ext4", size, &[]);
    backend.seal_incoming(volume, &made.to_json()).unwrap();
    backend.accept(volume).unwrap();
    ensure(&backend, &made).unwrap();
    let at = target("totree-thin");
    publish(&backend, volume, &at, false, &[]).unwrap();
    planted(&at);
    let mode = fs::metadata(&at).unwrap().permissions().mode() & 0o7777;
    assert_eq!(mode, 0o750, "the mode of the passport, not the one of the directory the tree was read from");
    unpublish(&at);

    // And out of the pool: `lost+found` belongs to the filesystem, not to the volume, so it is not
    // copied.
    let back = target("totree-back");
    let tree = backend.tree(volume, true).unwrap().unwrap();
    assert!(tree.join("lost+found").is_dir());
    tree_pass(&tree, &back, (true, false), true).unwrap();
    backend.release_tree(volume).unwrap();
    planted(&back);
    assert!(!back.join("lost+found").exists());

    backend.remove(volume).unwrap();
    for path in [directory, back] {
        fs::remove_dir_all(path).unwrap();
    }
}

/// A tree has more files than the filesystem of its copy can hold. rsync fails, and the failure is
/// recognised as a tree that does not fit: `out_of_files` and `lacks_room` are true.
#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn tree_of_more_files_than_its_copy_holds_is_told_as_one_that_does_not_fit() {
    let backend = backend();
    let volume = "pv-nofiles";
    let directory = target("nofiles-directory");
    let copy = backend.incoming_tree(volume, 64 * MIB, "ext4", 0o750).unwrap().unwrap();
    // More files than the filesystem of the copy has inodes for, with almost no bytes in them.
    let holds = app::pool::stats(&copy).unwrap().total_inodes;
    assert!(holds > 0, "an ext4 says how many files it holds");
    for file in 0..holds + 200 {
        let shelf = directory.join(format!("shelf-{}", file / 1000));
        fs::create_dir_all(&shelf).unwrap();
        fs::File::create(shelf.join(format!("file-{file}"))).unwrap();
    }
    let failed = tree_pass(&directory, &copy, (false, true), false).expect_err("the files do not fit");
    assert!(app::transfer::Local::out_of_files(&failed), "{failed}");
    assert!(app::transfer::Local::lacks_room(&failed), "{failed}");
    let left = app::pool::stats(&copy).unwrap();
    assert!(left.available_bytes > 32 * MIB, "the bytes of the copy are not what ran out: {left:?}");

    // Here rsync ends with the same exit code for another reason, and the copy has free inodes.
    // This is not a lack of space.
    for shelf in fs::read_dir(&copy).unwrap().map(|entry| entry.unwrap().path()) {
        if shelf.file_name().is_some_and(|name| name != "lost+found") {
            fs::remove_dir_all(shelf).unwrap();
        }
    }
    let failed = tree_pass(Path::new("/no/such/tree"), &copy, (false, true), false).expect_err("nothing to read");
    let code = match &failed {
        app::transfer::PullError::Failed { status, .. } => status.code(),
        _ => None,
    };
    assert_eq!(code, Some(23), "the same end of rsync as of a pass that could not make a file: {failed}");
    assert!(app::pool::stats(&copy).unwrap().free_inodes > 0);
    assert!(!app::transfer::Local::out_of_files(&failed), "{failed}");
    assert!(!app::transfer::Local::lacks_room(&failed), "{failed}");

    backend.release_incoming_tree(volume).unwrap();
    backend.discard_incoming(volume).unwrap();
    assert_eq!(backend.incoming().unwrap(), Vec::<String>::new());
    fs::remove_dir_all(directory).unwrap();
}

/// Small files fill a copy with XFS. rsync fails although no write to a file failed. The failure is
/// still recognised as a tree that does not fit (`lacks_room`), but not as `out_of_files`.
#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn small_files_that_fill_an_xfs_are_told_as_a_tree_that_does_not_fit() {
    let backend = backend();
    let volume = "pv-smallfiles";
    let directory = target("smallfiles-directory");
    // 400 MiB in files of 4 KiB, and a copy of 320 MiB. When an XFS has no space for a new file, it
    // creates no file, although it still has free inodes. So no write to a file ever fails.
    let piece = vec![7u8; 4096];
    for file in 0..100_000 {
        let shelf = directory.join(format!("shelf-{}", file / 1000));
        fs::create_dir_all(&shelf).unwrap();
        fs::write(shelf.join(format!("file-{file}")), &piece).unwrap();
    }
    let copy = backend.incoming_tree(volume, 320 * MIB, "xfs", 0o750).unwrap().unwrap();
    let failed = tree_pass(&directory, &copy, (false, false), false).expect_err("the files do not fit");
    let code = match &failed {
        app::transfer::PullError::Full { status, .. } => status.code(),
        _ => None,
    };
    assert_eq!(code, Some(23), "not the end of rsync for a write that failed: {failed}");
    let left = app::pool::stats(&copy).unwrap();
    assert!(left.free_inodes > 0, "the files of the copy are not what ran out: {left:?}");
    assert!(app::transfer::Local::lacks_room(&failed), "{failed}");
    assert!(!app::transfer::Local::out_of_files(&failed), "{failed}");

    backend.release_incoming_tree(volume).unwrap();
    backend.discard_incoming(volume).unwrap();
    assert_eq!(backend.incoming().unwrap(), Vec::<String>::new());
    fs::remove_dir_all(directory).unwrap();
}

/// A tree has more bytes than its copy can hold. rsync fails, and `lacks_room` tells this failure
/// from any other failure of rsync.
#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn tree_that_does_not_fit_into_its_copy_is_told_from_any_other_failure() {
    let backend = backend();
    let volume = "pv-nofit";
    let directory = target("nofit-directory");
    for part in 0..5 {
        write_file(&directory.join(format!("part-{part}")), &noise(part, 16 * MIB as usize));
    }
    // 80 MiB of files, and a copy of 64 MiB.
    let copy = backend.incoming_tree(volume, 64 * MIB, "ext4", 0o750).unwrap().unwrap();
    let failed = tree_pass(&directory, &copy, (false, true), false).expect_err("the files do not fit");
    assert!(app::transfer::Local::lacks_room(&failed), "{failed}");
    backend.release_incoming_tree(volume).unwrap();

    // A source that does not exist is a failure of another kind.
    let copy = backend.incoming_tree(volume, 64 * MIB, "ext4", 0o750).unwrap().unwrap();
    let failed = tree_pass(Path::new("/no/such/tree"), &copy, (false, true), false).expect_err("nothing to read");
    assert!(!app::transfer::Local::lacks_room(&failed), "{failed}");

    // `discard_incoming` removes a copy that is still mounted, together with its mount. A copy that
    // was made with another filesystem is not reused: it is created again.
    backend.discard_incoming(volume).unwrap();
    assert_eq!(backend.incoming().unwrap(), Vec::<String>::new());
    let copy = backend.incoming_tree(volume, 320 * MIB, "ext4", 0o750).unwrap().unwrap();
    write_file(&copy.join("of-ext4"), b"x");
    backend.release_incoming_tree(volume).unwrap();
    let copy = backend.incoming_tree(volume, 320 * MIB, "xfs", 0o750).unwrap().unwrap();
    assert_eq!(mounted_as(&copy), "xfs");
    assert!(!copy.join("of-ext4").exists(), "made anew");
    backend.release_incoming_tree(volume).unwrap();
    backend.discard_incoming(volume).unwrap();
    fs::remove_dir_all(directory).unwrap();
}
