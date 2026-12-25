//! The thin-LVM backend against a real volume group.
//!
//! Needs root, the programs of LVM and of the filesystems, the `dm_thin_pool` and `dm_snapshot` modules and a
//! volume group named in `$LOCAL_PATH_CSI_TEST_GROUP` with the thin pool `pool` in it, so the
//! tests are ignored by default; `e2e/thin-lvm.sh` prepares a loop device and runs them.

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

/// How long the backend goes by what LVM told it last, and a little more.
const REPORT_AGE: std::time::Duration = std::time::Duration::from_millis(2100);

/// Runs LVM the way an administrator would, next to the agent, and waits until the backend
/// asks LVM again: it does not know of a change it did not make.
fn lvm(args: &[&str]) -> String {
    let output = Command::new("lvm").args(args).output().expect("lvm runs");
    assert!(output.status.success(), "lvm {args:?}: {}", String::from_utf8_lossy(&output.stderr));
    std::thread::sleep(REPORT_AGE);
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

/// One field of the report of a logical volume; `None` when there is no such volume.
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

/// A directory to mount a volume at, as the kubelet gives one for a pod.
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

/// The size of the filesystem mounted at `at`.
fn filesystem_bytes(at: &Path) -> u64 {
    pool::stats(at).unwrap().total_bytes
}

/// The size of the filesystem on `device` as its superblock has it, for ext4: the whole of it,
/// which the figures of a mount are not.
fn superblock_bytes(filesystem: &str, device: &Path) -> Option<u64> {
    (filesystem == "ext4").then(|| app::tools::ext4_blocks(device).unwrap()).map(|(blocks, block)| blocks * block)
}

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

    // No such group, and no such thin pool in a group that is there.
    let nowhere = config::ThinPool { volume_group: "no-such-group".into(), ..settings(THIN_POOL) };
    let missing = ThinLvm::new(nowhere).examine("");
    assert_eq!((missing.state, missing.allocatable_bytes), (api::PoolState::Missing, 0));
    assert_eq!(ThinLvm::new(settings("no-such-pool")).examine("").state, api::PoolState::Missing);

    // A logical volume that is no thin pool.
    lvm(&["lvcreate", "--yes", "-qq", "-L", "8m", "-n", "plain", &group()]);
    let plain = ThinLvm::new(settings("plain")).examine("");
    lvm(&["lvremove", "-f", "-qq", &format!("{}/plain", group())]);
    assert_eq!(plain.state, api::PoolState::Unusable);
    assert!(plain.message.as_deref().is_some_and(|m| m.contains("is not a thin pool")), "{:?}", plain.message);

    // Thin pools that would lose data or room.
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

/// A volume through its life, on the filesystem `filesystem`.
fn lifecycle(filesystem: &str) {
    let backend = backend();
    let volume = format!("pv-life-{filesystem}");
    let logical_volume = format!("vol.{volume}");
    let size = 512 * MIB;
    assert!(backend.valid_name(&volume));
    assert!(!backend.exists(&volume).unwrap());
    assert_eq!(backend.source(&volume).unwrap(), None);

    // Created with its filesystem, the mode of its root and its passport.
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
    // Done again, it changes nothing.
    ensure(&backend, &made).unwrap();

    // Two pods get the volume, one of them read-only, and the read-only one comes first.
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

    // In use, it is neither put away nor removed.
    assert!(backend.trash(&volume, 1).is_err());
    assert!(backend.remove(&volume).is_err());
    assert!(backend.exists(&volume).unwrap());
    assert_eq!(reported(&logical_volume, "lv_active").as_deref(), Some("active"));

    // Expanded while pods have it: the filesystem grows at once, though the first mount of
    // the device is a read-only one.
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

    // A mount that is there is brought in line with what is asked.
    backend.remount(&writer, &Access { read_only: true, options: &["noatime".to_string()] }).unwrap();
    assert!(pool::find_mount(&mountinfo(), &writer).unwrap().read_only);
    unpublish(&reader);
    unpublish(&writer);
    assert!(backend.mounted_at(&mountinfo(), &volume).is_empty());

    // Expanded while nothing has it mounted: the logical volume grows, the filesystem when a
    // pod is given the volume. A size that is no multiple of anything is rounded up.
    let odd = 3 * size + 1000;
    ensure(&backend, &passport(&volume, filesystem, odd, &["noatime"])).unwrap();
    let grown: u64 = reported(&logical_volume, "lv_size").unwrap().parse().unwrap();
    assert!(grown >= odd && grown < odd + 8 * MIB, "{grown}");
    publish(&backend, &volume, &reader, true, &[]).unwrap();
    let mounted = filesystem_bytes(&reader);
    assert!(mounted > after + size / 2, "the filesystem grew from {after} to {mounted} at the mount");
    // Whole blocks of the filesystem: the device is not a multiple of them by a part of one.
    assert!(superblock_bytes(filesystem, &device).is_none_or(|bytes| bytes <= grown && bytes + 4096 > grown));
    assert!(pool::find_mount(&mountinfo(), &reader).unwrap().read_only);
    unpublish(&reader);

    // Put away: not a volume any more, not active, and with what it occupied on record.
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

    // Renamed back by an administrator, it is a volume again, with its passport and its data.
    lvm(&["lvrename", "-qq", &group(), &entry, &logical_volume]);
    assert!(backend.exists(&volume).unwrap());
    let back = api::Passport::parse(&backend.passport(&volume).unwrap()).unwrap();
    assert_eq!(back.spec.size_bytes, odd);
    ensure(&backend, &passport(&volume, filesystem, odd, &["noatime"])).unwrap();
    publish(&backend, &volume, &writer, false, &[]).unwrap();
    assert_eq!(fs::read_to_string(writer.join("file")).unwrap(), "kept");
    unpublish(&writer);

    // And removed from the trash for good.
    backend.trash(&volume, 4_000_000_002).unwrap();
    let trashed = backend.trashed().unwrap();
    let (kept, _) = trashed.iter().find(|(kept, _)| kept.volume == volume).unwrap();
    backend.purge(kept).unwrap();
    backend.purge(kept).unwrap();
    assert_eq!(reported(&format!("trash.{volume}.4000000002"), "lv_name"), None);
    backend.remove(&volume).unwrap();
}

#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn volume_lives_on_ext4() {
    lifecycle("ext4");
}

#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn volume_lives_on_xfs() {
    lifecycle("xfs");
}

#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn creation_that_was_interrupted_is_started_anew() {
    let backend = backend();
    let volume = "pv-interrupted";
    // What a creation leaves when the agent dies after its first step: no filesystem.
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

    // A volume that is deleted before it was made leaves nothing either.
    backend.remove(volume).unwrap();
    lvm(&[args.as_slice(), &[&format!("new.{volume}"), &group()]].concat());
    backend.remove(volume).unwrap();
    assert_eq!(reported(&format!("new.{volume}"), "lv_name"), None);
    lvm(&[args.as_slice(), &[&format!("new.{volume}"), &group()]].concat());
    backend.trash(volume, 4_000_000_000).unwrap();
    assert_eq!(reported(&format!("new.{volume}"), "lv_name"), None);
    assert!(backend.trashed().unwrap().iter().all(|(kept, _)| kept.volume != volume), "there was nothing to keep");
}

#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn what_a_volume_frees_comes_back_to_the_pool() {
    let backend = backend();
    let volume = "pv-discard";
    ensure(&backend, &passport(volume, "ext4", 512 * MIB, &[])).unwrap();
    let at = target(volume);
    publish(&backend, volume, &at, false, &[]).unwrap();
    let used = |backend: &ThinLvm| {
        // The report of a moment ago does not have what was written since.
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

#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn mount_that_cannot_be_as_asked_is_not_left_there() {
    let backend = backend();
    let volume = "pv-refused";
    ensure(&backend, &passport(volume, "xfs", 512 * MIB, &[])).unwrap();
    let at = target(volume);
    let refused = publish(&backend, volume, &at, false, &["nodiscard"]).unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::InvalidInput, "{refused}");
    // An option the filesystem does not know: the kernel refuses the mount.
    assert!(publish(&backend, volume, &at, false, &["no-such-option"]).is_err());
    assert!(pool::find_mount(&mountinfo(), &at).is_none());
    assert!(backend.mounted_at(&mountinfo(), volume).is_empty());
    // A volume the pool does not have.
    let missing = backend.mount("pv-missing", Path::new("/dev/null"), &at, &Access { read_only: false, options: &[] });
    assert_eq!(missing.unwrap_err().kind(), ErrorKind::NotFound);
    backend.remove(volume).unwrap();
    assert!(!backend.exists(volume).unwrap());
}

#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn ext4_that_has_recorded_an_error_is_still_given_to_a_pod() {
    // A thin pool that filled leaves the filesystems of its volumes with an error on record.
    // The kernel refuses to resize such a filesystem, to its own size too, and a volume that
    // has nowhere to grow is not to be kept from its pods by that.
    let backend = backend();
    let volume = "pv-erred";
    ensure(&backend, &passport(volume, "ext4", 256 * MIB, &[])).unwrap();
    let device = backend.source(volume).unwrap().unwrap();
    // EXT2_ERROR_FS in the state of the superblock, as the kernel leaves it after an error.
    let marked = Command::new("debugfs").args(["-w", "-R", "set_super_value state 2"]).arg(&device).output().unwrap();
    assert!(marked.status.success(), "{}", String::from_utf8_lossy(&marked.stderr));
    let at = target(volume);
    publish(&backend, volume, &at, false, &[]).unwrap();
    fs::write(at.join("file"), "written").unwrap();
    // Growing it is what the kernel refuses: the volume is extended, and the pass says why
    // the filesystem is not.
    let refused = ensure(&backend, &passport(volume, "ext4", 512 * MIB, &[])).unwrap_err();
    assert_eq!(refused.raw_os_error(), Some(1), "EPERM: {refused}");
    assert_eq!(fs::read_to_string(at.join("file")).unwrap(), "written");
    unpublish(&at);
    backend.remove(volume).unwrap();
    assert!(!backend.exists(volume).unwrap());
}

#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn logical_volumes_of_other_names_and_pools_are_not_the_drivers() {
    let backend = backend();
    // Somebody else's thin volume in the same thin pool, and a volume of the driver's name in
    // another thin pool of the group.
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

/// A second thin pool in the group of the test, whose blocks are of another size than the ones
/// of the first: what a volume travels to. Removed with `remove_pool`.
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

/// Bytes no two calls with different seeds have alike.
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

/// Writes a file and has it on the disk before it returns.
fn write_file(path: &Path, bytes: &[u8]) {
    use std::io::Write;
    let mut file = fs::File::create(path).unwrap();
    file.write_all(bytes).unwrap();
    file.sync_all().unwrap();
}

/// The stream of a pass or of a comparison, as the node with the volume would send it.
fn stream_of(pass: &blocks::Pass, compare: bool) -> Vec<u8> {
    let mut stream = Vec::new();
    let asked = blocks::Asked { compare, ..Default::default() };
    blocks::send(&blocks::open(&pass.device, false).unwrap(), &pass.changes, &asked, &mut stream).unwrap();
    stream
}

/// The name the passes of these tests open a copy with.
const PASS: &str = "1.0";

/// One pass of `volume` from `source` to `target`, the way two agents make it: the copy is
/// brought from the snapshot it equals to a new one. Returns what the node with the volume
/// said of its stream, and what the stream did to the copy.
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

/// Compares the whole of the copy of `volume` on `target` with the snapshot it equals on `source`.
fn compare(source: &ThinLvm, target: &ThinLvm, volume: &str) -> std::io::Result<blocks::Received> {
    let token = target.base(volume)?.expect("the copy equals a snapshot");
    let kept = source.kept(volume, &token)?;
    let stream = stream_of(&kept, true);
    source.rest(volume);
    let copy = target.copy(volume)?;
    let device = blocks::open(&copy.device, false)?;
    blocks::receive(&mut stream.as_slice(), &device, copy.size_bytes, Some(&copy.mapped))
}

/// The snapshots the group has of `volume`.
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

    // The first pass, while a pod has the volume: everything the snapshot has.
    let (first, whole) = pass(&source, &target, volume, false).unwrap();
    assert_eq!((first.base.as_deref(), first.size_bytes), (None, size));
    assert!(whole.written_bytes >= 8 * MIB && whole.written_bytes < size, "{whole:?}");
    assert_eq!(target.base(volume).unwrap().as_deref(), Some(first.token.as_str()));
    assert_eq!(target.incoming().unwrap(), [volume]);
    assert_eq!(source.snapshotted().unwrap(), [volume]);
    assert!(target.received_bytes(volume).unwrap().is_some_and(|bytes| bytes >= 8 * MIB));
    assert!(!target.arrived(volume).unwrap(), "a copy that is not sealed has not arrived");

    // The pod goes on: one file comes, one goes, and its blocks go back to the pool.
    let second = noise(2, 4 * MIB as usize);
    write_file(&at.join("second"), &second);
    fs::remove_file(at.join("first")).unwrap();
    assert!(Command::new("fstrim").arg(&at).status().unwrap().success());

    // The second pass brings what differs from the snapshot the copy equals, and lets go
    // what the volume has let go.
    let (delta, changed) = pass(&source, &target, volume, false).unwrap();
    assert_eq!(delta.base.as_deref(), Some(first.token.as_str()));
    assert_ne!(delta.token, first.token);
    assert!(changed.written_bytes >= 4 * MIB && changed.written_bytes < whole.written_bytes, "{changed:?}");
    assert!(changed.discarded_bytes >= 4 * MIB, "the blocks of the removed file: {changed:?}");
    assert_eq!(snapshots_of(volume).len(), 2, "the snapshot the copy equalled stays until the next pass");

    // The whole of the copy is what the snapshot is.
    let compared = compare(&source, &target, volume).unwrap();
    assert!(compared.compared_bytes >= 4 * MIB, "{compared:?}");

    // The last pass is made of a volume nothing has mounted, and of no other.
    let busy = source.snapshot(volume, Some(&delta.token), true).err().expect("the volume is mounted");
    assert_eq!(busy.kind(), ErrorKind::ResourceBusy, "{busy}");
    assert!(busy.to_string().contains("travels-source"), "{busy}");
    assert_eq!(snapshots_of(volume).len(), 2, "a refusal touches no snapshot");
    write_file(&at.join("third"), b"written before the pod was gone");
    unpublish(&at);
    let (last, _) = pass(&source, &target, volume, true).unwrap();
    assert_eq!(last.base.as_deref(), Some(delta.token.as_str()));
    assert_eq!(snapshots_of(volume).len(), 2, "the one the copy equalled before that pass is gone");

    // Sealed, the copy has arrived, with the passport of the volume.
    let moved = api::Passport { moves: 1, ..made.clone() };
    target.seal_incoming(volume, &moved.to_json()).unwrap();
    assert!(target.arrived(volume).unwrap());
    assert_eq!(target.base(volume).unwrap().as_deref(), Some(last.token.as_str()), "what it equals is kept");

    // The node that had the volume puts it away: its snapshots go with it. Here both pools are
    // in one group, and the copy cannot take the name of the volume before that.
    source.remove(volume).unwrap();
    assert!(snapshots_of(volume).is_empty());
    assert_eq!(source.snapshotted().unwrap(), Vec::<String>::new());

    // The copy becomes the volume.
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

    // A block the stream never named has changed in the copy: the first one, which every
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

    // The copy holds something where the volume holds nothing: in the first megabyte the
    // volume has not mapped.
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
    // Nobody copies the volume any more: its snapshots are of no use.
    assert_eq!(source.snapshotted().unwrap(), [volume]);
    source.forget(volume).unwrap();
    source.forget(volume).unwrap();
    assert!(snapshots_of(volume).is_empty());
    source.remove(volume).unwrap();
    remove_pool("pool-compared");
}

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

    // The second pass dies in the middle: the node that receives got a part of the stream.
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
    // The copy is between two snapshots, and says that it equals none.
    assert_eq!(target.base(volume).unwrap(), None);

    // The next pass starts from nothing, and the snapshots of the passes before it are gone.
    unpublish(&at);
    let (again, whole) = pass(&source, &target, volume, true).unwrap();
    assert_eq!(again.base, None);
    assert!(whole.written_bytes >= 10 * MIB, "{whole:?}");
    assert_eq!(snapshots_of(volume).len(), 1);
    compare(&source, &target, volume).unwrap();

    let made = passport(volume, "xfs", size, &[]);
    target.seal_incoming(volume, &made.to_json()).unwrap();
    // Put away instead of removed: the snapshots go all the same.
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

/// How full the pool is now, and not a moment ago.
fn fill_of(pool: &ThinLvm) -> Fill {
    app::tools::report(&group(), true).unwrap();
    pool.fill().unwrap().expect("a thin pool that is active says how full it is")
}

#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn pool_gives_way_at_the_levels_its_configuration_names() {
    // The same thin pool, seen by an agent with the usual levels and by one that is told to
    // make room at 20% of the data and to close at 30%.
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
    // No snapshot of a volume in use where the pool is told to make room; the usual levels see
    // a pool with room, and take one.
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
    // Closed where it is told to close, with the level it opens at in what it says.
    let closed = told.examine("");
    assert_eq!((closed.state, closed.allocatable_bytes), (api::PoolState::Ready, 0));
    let message = closed.message.unwrap_or_default();
    assert!(message.contains("is short of data") && message.contains("more than 80% of its data is free"), "{message}");

    unpublish(&at);
    told.remove(volume).unwrap();
    remove_pool(name);
}

#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn pool_that_fills_gives_no_snapshot_of_a_volume_in_use_and_then_takes_no_more_volumes() {
    // A pool of its own of 600 MiB: the volumes of the other tests are not failed with it.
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

    // With an overcommit of two a volume may be larger than what the pool has.
    ensure(&pool, &passport(volume, "ext4", 1024 * MIB, &[])).unwrap();
    let at = target(volume);
    publish(&pool, volume, &at, false, &[]).unwrap();
    // Written a little at a time: a pool with no block left holds every write for a minute.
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
    // A snapshot of a volume in use would keep every block the volume writes over.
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

    // The pool holds its volumes, and takes no more.
    let closed = pool.examine("");
    assert_eq!((closed.state, closed.allocatable_bytes), (api::PoolState::Ready, 0));
    let message = closed.message.unwrap_or_default();
    assert!(message.contains("is short of data") && message.contains("lvextend -L"), "{message}");
    assert!(closed.available_bytes > 0 && closed.available_bytes <= size / 20, "{}", closed.available_bytes);

    // A little room does not open it: it would close again with the next write.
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

    // A snapshot of a volume that nothing has mounted keeps nothing more: the volume can leave
    // the pool, with the pass of a copy or with the last one.
    unpublish(&at);
    for at_rest in [false, true] {
        let leaving = pool.snapshot(volume, None, at_rest).map(|pass| pass.described.size_bytes);
        assert_eq!(leaving.unwrap(), 1024 * MIB, "at rest: {at_rest}");
        pool.rest(volume);
        assert_eq!(snapshots_of(volume).len(), 1);
    }
    pool.forget(volume).unwrap();

    // What the volume frees comes back, and the pool is open again.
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

/// The size of a block device, as a pod finds it.
fn device_bytes(device: &Path) -> u64 {
    use std::io::Seek;
    fs::File::open(device).unwrap().seek(std::io::SeekFrom::End(0)).unwrap()
}

/// A file to bind a device at, as the driver makes one where the kubelet tells it.
fn place(test: &str) -> PathBuf {
    let path = target(test).join("device");
    fs::write(&path, "").unwrap();
    path
}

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

    // Where nobody keeps the nodes of the kernel, the node LVM made is given.
    let first = place("block-node-first");
    source.attach(volume, &first, false).unwrap();
    let given = fs::metadata(&first).unwrap();
    assert!(given.file_type().is_block_device());

    // The node udev keeps: named by the kernel, of the group `disk`, open to that group.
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
    // Whichever node a pod was given, it is a use of the volume.
    let mut shown = source.mounted_at(&mountinfo(), volume);
    shown.sort();
    assert_eq!(shown, [first.clone(), second.clone()]);

    // A node of that name that is another device is not given.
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

    // A device with nothing on it: no filesystem was made, and no block of the pool is taken.
    let name = format!("vol.{volume}");
    let tags = reported(&name, "lv_tags").unwrap();
    assert!(tags.split(',').any(|tag| tag == "block") && !tags.contains("fs="), "{tags}");
    assert_eq!(reported(&name, "data_percent").as_deref(), Some("0.00"));
    assert_eq!(source.usage(volume).unwrap().map(|usage| usage.used_bytes), Some(0));
    let read = api::Passport::parse(&source.passport(volume).unwrap()).unwrap();
    assert_eq!((read.spec.volume_mode, read.spec.fs_type), (api::VolumeMode::Block, None));

    // It is one or the other: not mounted as a filesystem, as a volume with a filesystem is
    // not given as a device.
    let refused = publish(&source, volume, &self::target("block-as-filesystem"), false, &[]).unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::InvalidInput, "{refused}");
    ensure(&source, &passport("pv-block-not", "ext4", 32 * MIB, &[])).unwrap();
    let refused = source.attach("pv-block-not", &place("block-not"), false).unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::InvalidInput, "{refused}");
    assert!(source.mounted_at(&mountinfo(), "pv-block-not").is_empty());
    source.remove("pv-block-not").unwrap();
    assert!(source.mounted_at(&mountinfo(), volume).is_empty());

    // A pod gets the node of the device, bound at a file.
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

    // A second pod of the node gets it too, and each is a use of the volume.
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

    // The volume grows under the pod.
    let larger = api::Passport { spec: api::LocalPathVolumeSpec { size_bytes: 2 * size, ..made.spec.clone() }, ..made };
    ensure(&source, &larger).unwrap();
    assert_eq!(device_bytes(&first), 2 * size);

    // A copy is made while the pod has it; the last pass waits for the pod to let it go.
    let (whole, received) = pass(&source, &target, volume, false).unwrap();
    assert_eq!((whole.base.as_deref(), whole.size_bytes), (None, 2 * size));
    assert!(received.written_bytes >= 2 * MIB && received.written_bytes < size, "{received:?}");
    let busy = source.snapshot(volume, Some(&whole.token), true).err().expect("the volume is given to a pod");
    assert_eq!(busy.kind(), ErrorKind::ResourceBusy, "{busy}");
    assert!(busy.to_string().contains("block-first"), "{busy}");
    // Nor is it put away or removed while a pod is given it, though nothing has it open.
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

    // The copy becomes the volume, a block device as the one it was made of.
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
    // What was never written reads as zeros there too.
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

/// The copy of a volume with `filesystem`, made of a snapshot that was taken under a pod, is
/// mounted once where it arrives, and is the same copy after that.
fn copy_is_tried(filesystem: &str) {
    let pool = format!("pool-tried-{filesystem}");
    let (source, target) = (backend(), other_pool(&pool));
    let volume = format!("pv-tried-{filesystem}");
    let volume = volume.as_str();
    // XFS is made no smaller than 300 MiB.
    ensure(&source, &passport(volume, filesystem, 320 * MIB, &[])).unwrap();
    let at = self::target(&format!("tried-{filesystem}"));
    publish(&source, volume, &at, false, &[]).unwrap();
    write_file(&at.join("first"), &noise(11, 4 * MIB as usize));
    // A file that is deleted while a process has it open: ext4 removes such a file the next
    // time it is mounted, read-only too, when its device takes writes.
    write_file(&at.join("held"), &noise(13, MIB as usize));
    let held = fs::File::open(at.join("held")).unwrap();
    fs::remove_file(at.join("held")).unwrap();
    assert!(Command::new("sync").status().unwrap().success());

    // Nothing to try before there is a copy that equals a snapshot.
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
    // The mount has written nothing: the copy is the snapshot still, block for block.
    compare(&source, &target, volume).unwrap();

    // A pass that brings what has changed leaves the copy tried.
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

#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn copy_of_ext4_is_mounted_once_where_it_arrives_and_is_not_changed_by_it() {
    copy_is_tried("ext4");
}

#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn copy_of_xfs_is_mounted_once_where_it_arrives_and_is_not_changed_by_it() {
    copy_is_tried("xfs");
}

#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn copy_that_the_kernel_does_not_mount_is_told_before_it_is_the_volume() {
    use std::os::unix::fs::FileExt;
    let (source, target) = (backend(), other_pool("pool-refused"));
    let volume = "pv-refused";
    ensure(&source, &passport(volume, "ext4", 64 * MIB, &[])).unwrap();
    // A superblock no kernel takes, as an older kernel does not take the one of a newer: a bit
    // is set among the incompatible features of ext4, and the checksum of the superblock is
    // left as it was.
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

    // The next attempt learns the same, also after an agent that was stopped in the middle of
    // a trial and left the copy taking no writes.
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

    // The next pass is stopped after it got its stream and before it said what the copy equals;
    // the one after it opens the copy and is stopped in the middle of its stream.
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

    // What the first of them says now is not taken: the copy is of the pass that opened it last,
    // and equals no snapshot. Nothing is tried on it, and the next pass brings everything.
    let late = target.confirm(volume, &begun.described.token, "stopped").unwrap_err();
    assert!(late.to_string().contains("opened by another pass"), "{late}");
    assert_eq!(target.base(volume).unwrap(), None);
    assert!(target.try_mount(volume, "ext4").unwrap().is_none());
    let tags = tags_of_copy(volume);
    assert!(tags.split(',').any(|tag| tag == "pass=next") && !tags.contains("pass=stopped"), "{tags}");

    // The pass that opened it last says it, once its stream is whole. Twice is once.
    blocks::receive(&mut stream.as_slice(), &blocks::open(&device, true).unwrap(), size, None).unwrap();
    target.confirm(volume, &begun.described.token, "next").unwrap();
    target.confirm(volume, &begun.described.token, "next").unwrap();
    assert_eq!(target.base(volume).unwrap().as_deref(), Some(begun.described.token.as_str()));

    // The name of the pass is of the copy, not of the volume it becomes.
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

#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn copy_equals_one_snapshot_and_becomes_a_volume_that_takes_writes() {
    let (source, target) = (backend(), other_pool("pool-settled"));
    let volume = "pv-settled";
    let made = passport(volume, "ext4", 64 * MIB, &[]);
    ensure(&source, &made).unwrap();
    let (first, _) = pass(&source, &target, volume, true).unwrap();
    let copy = format!("{}/incoming.{volume}", group());

    // A pass that was stopped says that the copy equals its snapshot after the next pass has
    // opened the copy: what the next pass says in its turn is all that stays.
    lvm(&["lvchange", "-qq", "--addtag", "base=stale", &copy]);
    target.confirm(volume, &first.token, PASS).unwrap();
    let bases =
        |tags: String| tags.split(',').filter(|tag| tag.starts_with("base=")).map(str::to_string).collect::<Vec<_>>();
    assert_eq!(bases(tags_of_copy(volume)), [format!("base={}", first.token)]);
    assert_eq!(target.base(volume).unwrap().as_deref(), Some(first.token.as_str()));
    // Said twice, it is said once.
    target.confirm(volume, &first.token, PASS).unwrap();
    assert_eq!(bases(tags_of_copy(volume)), [format!("base={}", first.token)]);

    // An agent that was stopped while it tried the copy left it taking no writes; the copy is
    // sealed, and becomes the volume.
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

#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn copy_is_not_made_anew_while_the_pass_before_has_its_device_open() {
    use std::os::unix::fs::FileExt;

    let target = other_pool("pool-held");
    let volume = "pv-held";
    let size = 64 * MIB;
    // A pass opens the copy and its device, and starts on its stream. It is stopped, and the
    // thread that writes for it has not ended yet, or has not got to run: it has the device.
    let device = target.open(volume, size, true, "stopped").unwrap();
    let writer = fs::OpenOptions::new().write(true).open(&device).unwrap();
    // The copy equals no snapshot now, so the next pass brings everything and wants the copy
    // empty. It does not get it while the writer is there: nothing of the next pass is written
    // to a device that a late write of this one may still land on.
    assert_eq!(target.base(volume).unwrap(), None);
    let refused = target.open(volume, size, true, "next").unwrap_err();
    assert!(refused.to_string().contains("in use"), "{refused}");
    assert!(tags_of_copy(volume).contains("pass=stopped"), "the copy is the one of the pass before");

    // The late write lands and the writer ends. The copy of the next pass has nothing of it.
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

/// One pass of `volume` from `source` to `target` in `parts` parts that run at the same time,
/// the way two agents that copy in parts make it. Returns what the node with the volume said
/// of the pass, what the parts did to the copy, and how many chunks they brought.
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
    // Each part is a pipe between a thread that reads the snapshot and one that writes the copy.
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

/// Compares the whole of the copy of `volume` on `target` with the snapshot it equals on
/// `source`, in `parts` parts that run at the same time.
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
    // What the copy is larger by than the volume holds nothing.
    blocks::holds_nothing(&device, &copy.mapped, blocks::Range { offset: size, length: copy.size_bytes - size })?;
    Ok(compared)
}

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
    // More than two chunks of 64 MiB.
    let first = noise(1, 150 * MIB as usize);
    write_file(&at.join("first"), &first);

    // Everything the snapshot has, while a pod has the volume, over three parts.
    let (whole, brought, chunks) = pass_in_parts(&source, &target, volume, false, 3).unwrap();
    assert_eq!((whole.base.as_deref(), whole.size_bytes), (None, size));
    assert!(brought.written_bytes >= 150 * MIB && brought.written_bytes < size, "{brought:?}");
    assert!(chunks >= 3, "{chunks} chunks");
    assert_eq!(target.base(volume).unwrap().as_deref(), Some(whole.token.as_str()));
    let compared = compare_in_parts(&source, &target, volume, 3).unwrap();
    assert!(compared >= 150 * MIB, "{compared} bytes were compared");

    // A block of the copy changes under it: the first one, which every filesystem has, and
    // one in the last megabytes the volume has mapped.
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

    // The pod goes on: the next pass brings what differs, and lets go what the volume let go.
    let second = noise(2, 4 * MIB as usize);
    write_file(&at.join("second"), &second);
    fs::remove_file(at.join("first")).unwrap();
    assert!(Command::new("fstrim").arg(&at).status().unwrap().success());
    let (delta, changed, _) = pass_in_parts(&source, &target, volume, false, 3).unwrap();
    assert_eq!(delta.base.as_deref(), Some(whole.token.as_str()));
    assert!(changed.written_bytes >= 4 * MIB && changed.written_bytes < brought.written_bytes, "{changed:?}");
    assert!(changed.discarded_bytes >= 100 * MIB, "the blocks of the removed file: {changed:?}");
    compare_in_parts(&source, &target, volume, 3).unwrap();

    // The last pass, at rest, with more parts than it has chunks.
    write_file(&at.join("third"), b"written before the pod was gone");
    unpublish(&at);
    let (last, _, chunks) = pass_in_parts(&source, &target, volume, true, 8).unwrap();
    assert_eq!(last.base.as_deref(), Some(delta.token.as_str()));
    assert!(chunks < 8, "{chunks} chunks");

    // The copy becomes the volume, with what the volume held.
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

    // The next pass has two parts. One arrives whole; the connection of the other breaks in
    // the middle of a chunk.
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

    // Nobody confirmed the pass: the copy equals no snapshot, whatever of it was written.
    assert_eq!(target.base(volume).unwrap(), None);
    assert!(!tags_of_copy(volume).contains("base="), "{}", tags_of_copy(volume));
    // So the next pass brings everything, and the copy is what the volume holds.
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

/// A volume becomes one of a StorageClass with another `dirMode`: the root of its filesystem
/// gets the mode, once, whether a pod has the volume mounted or not.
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
    // What a pod makes of the root of its volume stays, pass after pass.
    fs::set_permissions(&at, fs::Permissions::from_mode(0o700)).unwrap();
    kept(&made, 0o750);
    assert_eq!(mode(&at), 0o700);

    // With the volume mounted by a pod.
    made.spec.dir_mode = "0711".into();
    kept(&made, 0o711);
    assert_eq!(mode(&at), 0o711);
    let read = api::Passport::parse(&backend.passport(volume).unwrap()).unwrap();
    assert_eq!(read.spec.dir_mode, "0711");
    // Once: the logical volume says the new mode from then on.
    fs::set_permissions(&at, fs::Permissions::from_mode(0o700)).unwrap();
    kept(&made, 0o711);
    assert_eq!(mode(&at), 0o700);
    unpublish(&at);

    // With nothing mounted.
    made.spec.dir_mode = "0770".into();
    kept(&made, 0o770);
    assert!(backend.mounted_at(&mountinfo(), volume).is_empty(), "the mount of the agent is over");
    publish(&backend, volume, &at, false, &[]).unwrap();
    assert_eq!(mode(&at), 0o770);
    unpublish(&at);
    backend.remove(volume).unwrap();
}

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

    // A warm pass under the pod, the trial of the copy, the comparison; then the last pass of
    // the volume at rest. One node has both ends.
    pass(&old, &new, volume, false).unwrap();
    assert_eq!(new.try_mount(volume, "ext4").unwrap().map(|refused| refused.to_string()), None);
    assert!(compare(&old, &new, volume).unwrap().compared_bytes >= 4 * MIB);
    write_file(&at.join("late"), b"written after the warm copy");
    unpublish(&at);
    pass(&old, &new, volume, true).unwrap();
    new.seal_incoming(volume, &made.to_json()).unwrap();
    assert!(new.arrived(volume).unwrap());

    // Both are in one group: while the data of before has the name of the volume, each pool
    // sees its own of the two and no more.
    assert!(old.exists(volume).unwrap() && !new.exists(volume).unwrap());
    assert_eq!(old.incoming().unwrap(), Vec::<String>::new());
    assert_eq!(new.incoming().unwrap(), [volume]);
    assert_eq!(reported(&format!("vol.{volume}"), "pool_lv").as_deref(), Some(THIN_POOL));

    // Handed over: what the volume was goes to the trash of its pool, with its snapshots, and
    // the copy takes its name.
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

/// One pass of rsync between two trees of one node, as the agent makes it; the last one of a
/// volume at rest when `last`. `Err` is what rsync ended with.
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

/// Files with everything rsync has to bring over: an owner, a mode, a time, a second name, an
/// extended attribute, a link that leads out of the tree.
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

/// The filesystem mounted at `at`, by the mounts of the kernel.
fn mounted_as(at: &Path) -> String {
    let mounts = mountinfo();
    let line = mounts.lines().find(|line| line.contains(&format!(" {} ", at.display()))).expect("mounted");
    line.split(" - ").nth(1).and_then(|after| after.split(' ').next()).unwrap().to_string()
}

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

    // The warm pass, under the pod: the tree is the one of a snapshot, mounted to be read only.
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

    // The copy is taken up by the next pass, with what it has; the volume in use is not given
    // as one at rest.
    let copy = backend.incoming_tree(volume, size, "xfs", 0o750).unwrap().unwrap();
    assert!(copy.join("goes").exists(), "the copy of the pass before");
    let refused = backend.tree(volume, true).expect_err("a pod has the volume");
    assert_eq!(refused.kind(), ErrorKind::ResourceBusy, "{refused}");
    fs::remove_file(at.join("goes")).unwrap();
    unpublish(&at);

    // The last pass, of the volume itself, at rest.
    let tree = backend.tree(volume, true).unwrap().unwrap();
    assert!(snapshots_of(volume).is_empty(), "nothing writes to it: no snapshot");
    tree_pass(&tree, &copy, (true, false), true).unwrap();
    backend.release_tree(volume).unwrap();
    backend.release_incoming_tree(volume).unwrap();
    let becomes = passport(volume, "xfs", size, &[]);
    backend.seal_incoming(volume, &becomes.to_json()).unwrap();
    assert!(backend.arrived(volume).unwrap() && backend.exists(volume).unwrap(), "both in one pool");

    // Handed over: what the volume was goes to the trash, the copy takes its name.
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

#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn directory_becomes_a_thin_volume_and_a_directory_again() {
    let backend = backend();
    let volume = "pv-totree";
    let size = 128 * MIB;
    let directory = target("totree-directory");
    plant(&directory);

    // Into the pool: a filesystem is made for the copy, and its lost+found stays whatever a pass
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

    // And out of it: the lost+found of the filesystem is not of the volume.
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

#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn tree_of_more_files_than_its_copy_holds_is_told_as_one_that_does_not_fit() {
    let backend = backend();
    let volume = "pv-nofiles";
    let directory = target("nofiles-directory");
    let copy = backend.incoming_tree(volume, 64 * MIB, "ext4", 0o750).unwrap().unwrap();
    // More files than the filesystem of the copy has to give, and next to no bytes in them.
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

    // A pass that fails the same way of rsync for another reason, into a copy with files to
    // give, is no lack of room.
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

#[test]
#[ignore = "needs root and a volume group with a thin pool"]
fn small_files_that_fill_an_xfs_are_told_as_a_tree_that_does_not_fit() {
    let backend = backend();
    let volume = "pv-smallfiles";
    let directory = target("smallfiles-directory");
    // 400 MiB in files of 4 KiB, and a copy of 320 MiB. An XFS makes no file once it has no
    // room for one, and has files to give all the same: no write of a file ever fails.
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

    // A source that is not there is a failure of another kind.
    let copy = backend.incoming_tree(volume, 64 * MIB, "ext4", 0o750).unwrap().unwrap();
    let failed = tree_pass(Path::new("/no/such/tree"), &copy, (false, true), false).expect_err("nothing to read");
    assert!(!app::transfer::Local::lacks_room(&failed), "{failed}");

    // A copy that is still mounted goes with its mount; one made with another filesystem is not
    // taken up.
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
