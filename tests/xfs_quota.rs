//! Tests of the quota functions against a real filesystem.
//!
//! The tests need root and a filesystem that is mounted with project quota at
//! `$LOCAL_PATH_CSI_TEST_POOL`, so they are ignored by default. `e2e/xfs-quota.sh` prepares a loop
//! device and runs them.

use std::fs::{self, File};
use std::io::{ErrorKind, Write};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use local_path_csi as app;

use app::pool;
use app::quota;

const MIB: u64 = 1024 * 1024;

struct Pool {
    path: PathBuf,
}

fn test_pool() -> Pool {
    let path = PathBuf::from(std::env::var("LOCAL_PATH_CSI_TEST_POOL").expect("LOCAL_PATH_CSI_TEST_POOL is not set"));
    let mountinfo = fs::read_to_string("/proc/self/mountinfo").unwrap();
    pool::check(&mountinfo, &path, pool::Requirements { mountpoint: true, quota: true })
        .expect("the test pool must be a mountpoint with project quota");
    Pool { path }
}

/// Creates a new volume directory, puts it into its own project `project` and sets `limits` for
/// that project. Returns the directory.
fn volume(pool: &Pool, project: u32, limits: quota::Limits) -> PathBuf {
    let dir = pool.path.join(format!("volume-{project}"));
    fs::create_dir(&dir).unwrap();
    quota::set_project(&dir, project).unwrap();
    quota::set_limits(&pool.path, project, limits).unwrap();
    dir
}

/// Returns the bytes that the directory itself occupies, without the files in it. The project of
/// the directory is charged for these bytes too. On XFS this is 0, because XFS keeps the entries of
/// a small directory in the inode. On ext4 it is one block.
fn own_bytes(dir: &Path) -> u64 {
    fs::metadata(dir).unwrap().blocks() * 512
}

/// Writes `megabytes` MiB to `file`. Returns how many MiB were written before the first error, and
/// that error.
fn fill(file: &Path, megabytes: u64) -> (u64, Option<std::io::Error>) {
    let mut out = File::create(file).unwrap();
    let chunk = vec![0xA5_u8; MIB as usize];
    for written in 0..megabytes {
        if let Err(e) = out.write_all(&chunk).and_then(|()| out.sync_data()) {
            return (written, Some(e));
        }
    }
    (megabytes, None)
}

#[test]
#[ignore = "needs root and a pool with project quota"]
fn directory_gets_its_project_and_the_inherit_flag() {
    let pool = test_pool();
    let dir = volume(&pool, 2001, quota::Limits::default());
    assert_eq!(quota::project(&dir).unwrap(), quota::Project { id: 2001, inherit: true });

    fs::create_dir(dir.join("sub")).unwrap();
    File::create(dir.join("sub/file")).unwrap();
    assert_eq!(quota::project(&dir.join("sub")).unwrap(), quota::Project { id: 2001, inherit: true });
    assert_eq!(quota::project(&dir.join("sub/file")).unwrap().id, 2001);
}

#[test]
#[ignore = "needs root and a pool with project quota"]
fn volume_reports_its_limit_as_its_size() {
    let pool = test_pool();
    let dir = volume(&pool, 2002, quota::Limits { bytes: 100 * MIB, inodes: 0 });
    let stats = pool::stats(&dir).unwrap();
    assert_eq!(stats.total_bytes, 100 * MIB);
    assert_eq!(stats.available_bytes, 100 * MIB - own_bytes(&dir));
}

#[test]
#[ignore = "needs root and a pool with project quota"]
fn writes_stop_at_the_limit_even_for_root() {
    let pool = test_pool();
    let dir = volume(&pool, 2003, quota::Limits { bytes: 100 * MIB, inodes: 0 });
    let (written, error) = fill(&dir.join("big"), 200);
    let error = error.expect("200 MiB fitted into a 100 MiB volume");
    // When a project is over its quota, XFS returns ENOSPC and ext4 returns EDQUOT.
    assert!(matches!(error.raw_os_error(), Some(libc::ENOSPC | libc::EDQUOT)), "unexpected error {error}");
    assert!(written <= 100);

    let usage = quota::usage(&pool.path, 2003).unwrap();
    assert_eq!(usage.limit_bytes, 100 * MIB);
    assert!(usage.used_bytes <= 100 * MIB, "used {} bytes", usage.used_bytes);
    assert!(usage.used_bytes >= 99 * MIB, "used {} bytes", usage.used_bytes);
    let stats = pool::stats(&dir).unwrap();
    assert!(stats.available_bytes < MIB, "{} bytes still available", stats.available_bytes);
    assert_eq!(stats.used_bytes, usage.used_bytes);
}

#[test]
#[ignore = "needs root and a pool with project quota"]
fn raising_the_limit_takes_effect_at_once() {
    let pool = test_pool();
    let dir = volume(&pool, 2004, quota::Limits { bytes: 10 * MIB, inodes: 0 });
    assert!(fill(&dir.join("a"), 20).1.is_some());
    quota::set_limits(&pool.path, 2004, quota::Limits { bytes: 100 * MIB, inodes: 0 }).unwrap();
    assert!(fill(&dir.join("b"), 20).1.is_none());
    assert_eq!(pool::stats(&dir).unwrap().total_bytes, 100 * MIB);
}

#[test]
#[ignore = "needs root and a pool with project quota"]
fn inode_limit_caps_the_number_of_files() {
    let pool = test_pool();
    let dir = volume(&pool, 2005, quota::Limits { bytes: 0, inodes: 10 });
    let created = (0..20).take_while(|i| File::create(dir.join(format!("f{i}"))).is_ok()).count();
    // The volume directory itself uses one of the 10 inodes, so 9 files fit.
    assert_eq!(created, 9);
    assert_eq!(quota::usage(&pool.path, 2005).unwrap().used_inodes, 10);
}

#[test]
#[ignore = "needs root and a pool with project quota"]
fn usage_of_one_volume_does_not_count_against_another() {
    let pool = test_pool();
    let first = volume(&pool, 2006, quota::Limits { bytes: 50 * MIB, inodes: 0 });
    let second = volume(&pool, 2007, quota::Limits { bytes: 50 * MIB, inodes: 0 });
    assert!(fill(&first.join("data"), 30).1.is_none());
    assert!(fill(&second.join("data"), 30).1.is_none());
    assert_eq!(quota::usage(&pool.path, 2006).unwrap().used_bytes, 30 * MIB + own_bytes(&first));
    // The kernel refuses to rename a file into another project. Otherwise the usage would move from
    // one project to the other without notice.
    let error = fs::rename(first.join("data"), second.join("moved")).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::CrossesDevices);
}

mod volume_directories {
    use app::config;
    use app::volumes;

    use super::*;

    const BASE: u32 = 5000;

    fn quota_pool() -> config::Pool {
        let path = test_pool().path;
        config::Pool { name: "default".into(), path, quota: true, require_mountpoint: true, overcommit: 1.0 }
    }

    fn params(megabytes: u64) -> volumes::Params<'static> {
        volumes::Params { limits: quota::Limits { bytes: megabytes * MIB, inodes: 0 }, mode: 0o770, passport: "{}" }
    }

    #[test]
    #[ignore = "needs root and a pool with project quota"]
    fn every_volume_gets_a_project_of_its_own_and_its_size() {
        let pool = quota_pool();
        let pools = std::slice::from_ref(&pool);
        volumes::ensure(pools, BASE, &pool, "pv-a", &params(50)).unwrap();
        volumes::ensure(pools, BASE, &pool, "pv-b", &params(80)).unwrap();
        let (a, b) = (volumes::data_dir(&pool, "pv-a"), volumes::data_dir(&pool, "pv-b"));
        let (project_a, project_b) = (quota::project(&a).unwrap(), quota::project(&b).unwrap());
        assert!(project_a.inherit && project_b.inherit);
        assert!(project_a.id >= BASE && project_b.id >= BASE && project_a.id != project_b.id);
        assert_eq!(pool::stats(&a).unwrap().total_bytes, 50 * MIB);
        assert_eq!(pool::stats(&b).unwrap().total_bytes, 80 * MIB);

        // A second `ensure` with another size resizes the volume: the project is the same, the
        // limit is new, and the data is not touched.
        assert!(fill(&a.join("data"), 20).1.is_none());
        volumes::ensure(pools, BASE, &pool, "pv-a", &params(120)).unwrap();
        assert_eq!(quota::project(&a).unwrap(), project_a);
        assert_eq!(pool::stats(&a).unwrap().total_bytes, 120 * MIB);
        assert_eq!(volumes::used_bytes(&pool, "pv-a").unwrap(), Some(20 * MIB + own_bytes(&a)));

        volumes::remove(&pool, "pv-a").unwrap();
        volumes::remove(&pool, "pv-b").unwrap();
    }

    #[test]
    #[ignore = "needs root and a pool with project quota"]
    fn volume_is_published_measured_and_unpublished_as_the_kubelet_asks() {
        use app::controller;
        use app::csi;
        use app::csi::node_server::Node as _;
        use app::node;
        use tonic::{Code, Request};

        let pool = quota_pool();
        let pools = std::slice::from_ref(&pool);
        volumes::ensure(pools, BASE, &pool, "pv-s", &params(50)).unwrap();
        volumes::ensure(pools, BASE, &pool, "pv-t", &params(80)).unwrap();
        let config = config::Config {
            pools: vec![pool.clone()],
            project_id_base: BASE,
            transfer: Default::default(),
            thin_pools: Vec::new(),
        };
        let service = node::NodeService::new("a".into(), std::sync::Arc::new(config));
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let pods = std::env::temp_dir().join(format!("local-path-csi-pods-{}", std::process::id()));
        let target = pods.join("uid-1/mount");

        let publish = |volume: &str, readonly: bool| {
            let request = csi::NodePublishVolumeRequest {
                volume_id: volume.into(),
                target_path: target.display().to_string(),
                volume_context: [(controller::CONTEXT_POOL.to_string(), "default".to_string())].into(),
                readonly,
                ..Default::default()
            };
            runtime.block_on(service.node_publish_volume(Request::new(request))).map(|_| ())
        };
        let unpublish = || {
            let request =
                csi::NodeUnpublishVolumeRequest { volume_id: "pv-s".into(), target_path: target.display().to_string() };
            runtime.block_on(service.node_unpublish_volume(Request::new(request))).map(|_| ())
        };
        let size = |volume: &str, path: &Path| {
            let request = csi::NodeGetVolumeStatsRequest {
                volume_id: volume.into(),
                volume_path: path.display().to_string(),
                ..Default::default()
            };
            let answer = runtime.block_on(service.node_get_volume_stats(Request::new(request)));
            answer.map(|stats| stats.into_inner().usage[0].total as u64).map_err(|refusal| refusal.code())
        };
        let mounts = || {
            let mountinfo = fs::read_to_string("/proc/self/mountinfo").unwrap();
            mountinfo.lines().filter(|line| line.split(' ').nth(4) == target.to_str()).count()
        };

        publish("pv-s", false).unwrap();
        File::create(target.join("file")).unwrap();
        assert!(volumes::data_dir(&pool, "pv-s").join("file").exists(), "the path shows the volume");
        // The kubelet repeats NodePublishVolume. The call finds the mount of the first call and
        // does not add a second one.
        publish("pv-s", false).unwrap();
        assert_eq!(mounts(), 1);
        // The mount is writable, and the call asks for a read-only one. The call makes the mount
        // read-only.
        publish("pv-s", true).unwrap();
        assert_eq!(mounts(), 1);
        assert_eq!(File::create(target.join("other")).unwrap_err().raw_os_error(), Some(30), "EROFS");
        // The target path already shows `pv-s`, so a call that publishes `pv-t` there is refused.
        assert_eq!(publish("pv-t", false).unwrap_err().code(), Code::FailedPrecondition);

        // NodeGetVolumeStats reports the volume: the total size is the quota limit of the volume.
        assert_eq!(size("pv-s", &target), Ok(50 * MIB));
        let link = pods.join("link");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        assert_eq!(size("pv-s", &link), Ok(50 * MIB), "a path with a symbolic link in it");
        assert_eq!(size("pv-t", &target), Err(Code::NotFound), "the path shows another volume");

        unpublish().unwrap();
        assert!(!target.exists());
        unpublish().unwrap();
        // The volume is not published any more. The target path does not exist, or it is a
        // directory of the root filesystem. In both cases the call returns NotFound and not the
        // statistics of another filesystem.
        assert_eq!(size("pv-s", &target), Err(Code::NotFound));
        fs::create_dir_all(&target).unwrap();
        assert_eq!(size("pv-s", &target), Err(Code::NotFound));

        fs::remove_dir_all(&pods).unwrap();
        volumes::remove(&pool, "pv-s").unwrap();
        volumes::remove(&pool, "pv-t").unwrap();
    }

    #[test]
    #[ignore = "needs root and a pool with project quota"]
    fn directories_made_at_the_same_time_get_projects_of_their_own() {
        let pool = quota_pool();
        // In the agent, the main loop creates volumes (`ensure`) while the receiving tasks prepare
        // incoming copies (`prepare_incoming`). The threads below do both at the same time.
        let names: Vec<String> = (0..24).map(|i| format!("pv-race-{i}")).collect();
        let start = std::sync::Barrier::new(names.len());
        let projects: Vec<u32> = std::thread::scope(|scope| {
            let making: Vec<_> = names
                .iter()
                .enumerate()
                .map(|(i, name)| {
                    let (pool, start) = (&pool, &start);
                    scope.spawn(move || {
                        let pools = std::slice::from_ref(pool);
                        start.wait();
                        let data = match i % 2 {
                            0 => {
                                volumes::ensure(pools, BASE, pool, name, &params(10)).unwrap();
                                volumes::data_dir(pool, name)
                            }
                            _ => volumes::prepare_incoming(pools, BASE, pool, name, 0o770).unwrap(),
                        };
                        quota::project(&data).unwrap().id
                    })
                })
                .collect();
            making.into_iter().map(|thread| thread.join().unwrap()).collect()
        });
        let distinct: std::collections::BTreeSet<u32> = projects.iter().copied().collect();
        assert_eq!(distinct.len(), names.len(), "project ids: {projects:?}");
        assert!(projects.iter().all(|id| *id >= BASE));
        for (i, name) in names.iter().enumerate() {
            match i % 2 {
                0 => volumes::remove(&pool, name).unwrap(),
                _ => volumes::discard_incoming(&pool, name).unwrap(),
            }
        }
    }

    #[test]
    #[ignore = "needs root and a pool with project quota"]
    fn removed_volume_leaves_neither_data_nor_a_limit_behind() {
        let pool = quota_pool();
        let pools = std::slice::from_ref(&pool);
        volumes::ensure(pools, BASE, &pool, "pv-c", &params(10)).unwrap();
        let project = quota::project(&volumes::data_dir(&pool, "pv-c")).unwrap().id;
        assert!(fill(&volumes::data_dir(&pool, "pv-c").join("data"), 5).1.is_none());
        volumes::remove(&pool, "pv-c").unwrap();
        assert!(!volumes::exists(&pool, "pv-c"));
        let left = quota::usage(&pool.path, project).unwrap();
        assert_eq!((left.limit_bytes, left.used_bytes), (0, 0));

        // The next volume gets the freed project id. It must not get the limit of the removed
        // volume.
        volumes::ensure(pools, BASE, &pool, "pv-d", &params(200)).unwrap();
        assert_eq!(quota::project(&volumes::data_dir(&pool, "pv-d")).unwrap().id, project);
        assert!(fill(&volumes::data_dir(&pool, "pv-d").join("data"), 50).1.is_none());
        volumes::remove(&pool, "pv-d").unwrap();
    }

    #[test]
    #[ignore = "needs root and a pool with project quota"]
    fn trashed_volume_stays_charged_until_it_is_purged() {
        let pool = quota_pool();
        let pools = std::slice::from_ref(&pool);
        volumes::ensure(pools, BASE, &pool, "pv-t", &params(50)).unwrap();
        let project = quota::project(&volumes::data_dir(&pool, "pv-t")).unwrap().id;
        assert!(fill(&volumes::data_dir(&pool, "pv-t").join("data"), 20).1.is_none());
        volumes::trash(&pool, "pv-t", 100).unwrap();

        let entries = volumes::trashed(&pool).unwrap();
        let entry = entries.iter().find(|e| e.volume == "pv-t").expect("the volume is in the trash");
        assert_eq!(volumes::trashed_bytes(&pool, entry).unwrap(), Some(20 * MIB + own_bytes(&entry.path.join("data"))));
        assert_eq!(quota::project(&entry.path.join("data")).unwrap().id, project);
        // A new volume does not get the project id of a volume that is still in the trash.
        volumes::ensure(pools, BASE, &pool, "pv-u", &params(50)).unwrap();
        assert_ne!(quota::project(&volumes::data_dir(&pool, "pv-u")).unwrap().id, project);

        volumes::purge(&pool, entry).unwrap();
        assert!(volumes::trashed(&pool).unwrap().iter().all(|e| e.volume != "pv-t"));
        assert_eq!(quota::usage(&pool.path, project).unwrap().used_bytes, 0);
        volumes::remove(&pool, "pv-u").unwrap();
    }
}

#[test]
#[ignore = "needs root and a pool with project quota"]
fn read_only_bind_refuses_writes_and_a_mount_is_switched_between_the_two() {
    use app::mount;
    let pool = test_pool();
    let (source, target) = (pool.path.join("bind-source"), pool.path.join("bind-target"));
    fs::create_dir(&source).unwrap();
    fs::create_dir(&target).unwrap();
    let read_only = || {
        let mountinfo = fs::read_to_string("/proc/self/mountinfo").unwrap();
        pool::find_mount(&mountinfo, &target).expect("the bind is in mountinfo").read_only
    };

    mount::bind(&source, &target, true).unwrap();
    assert!(read_only());
    let refused = File::create(target.join("file")).unwrap_err();
    assert_eq!(refused.raw_os_error(), Some(30), "EROFS expected, got {refused}");
    // The source directory stays writable. Only the bind mount of it is read-only.
    File::create(source.join("written-beside")).unwrap();
    assert!(target.join("written-beside").exists());

    // NodePublishVolume switches a mount in this way when it finds the mount in the wrong state.
    mount::set_read_only(&target, false).unwrap();
    assert!(!read_only());
    File::create(target.join("file")).unwrap();
    mount::set_read_only(&target, true).unwrap();
    assert!(read_only());
    assert!(File::create(target.join("another")).is_err());

    mount::unmount(&target).unwrap();
    assert!(fs::read_dir(&target).unwrap().next().is_none(), "the target is an empty directory again");
    mount::bind(&source, &target, false).unwrap();
    assert!(!read_only());
    File::create(target.join("another")).unwrap();
    mount::unmount(&target).unwrap();
}

#[test]
#[ignore = "needs root and a pool with project quota"]
fn unmounting_what_is_not_mounted_or_not_there_succeeds() {
    use app::mount;
    let pool = test_pool();
    // The kubelet repeats NodeUnpublishVolume until it succeeds. So a path that an earlier call has
    // already unmounted and removed must not be an error. This test is here and not among the unit
    // tests, because it needs the permission to unmount: without it, the answer is "not permitted"
    // for any path.
    mount::unmount(&pool.path.join("never-was-there")).unwrap();
    let plain = pool.path.join("plain-directory");
    fs::create_dir(&plain).unwrap();
    mount::unmount(&plain).unwrap();
    assert!(plain.is_dir(), "a directory that is no mount is left as it is");
}
