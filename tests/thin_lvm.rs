//! The thin-LVM backend against a real volume group.
//!
//! Needs root, the programs of LVM and of the filesystems, the `dm_thin_pool` module and a
//! volume group named in `$LOCAL_PATH_CSI_TEST_GROUP` with the thin pool `pool` in it, so the
//! tests are ignored by default; `e2e/thin-lvm.sh` prepares a loop device and runs them.

use std::fs;
use std::io::ErrorKind;
use std::os::unix::fs::{FileTypeExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::Command;

use local_path_csi as app;

use app::backend::thin_lvm::ThinLvm;
use app::backend::{Access, Backend, Params};
use app::{api, config, pool, quota};

const MIB: u64 = 1 << 20;
const THIN_POOL: &str = "pool";

fn group() -> String {
    std::env::var("LOCAL_PATH_CSI_TEST_GROUP").expect("LOCAL_PATH_CSI_TEST_GROUP is not set")
}

fn settings(thin_pool: &str) -> config::ThinPool {
    config::ThinPool { name: "fast".into(), volume_group: group(), thin_pool: thin_pool.into(), overcommit: 2.0 }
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
