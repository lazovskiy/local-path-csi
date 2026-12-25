//! A pool whose volumes are directories. A project quota limits the size of each volume. See
//! [`crate::volumes`].

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::{Backend, Params, Trashed};
use crate::{agent, api, config, pool, quota, volumes};

pub struct Directory {
    pool: config::Pool,
    /// All pools of the node. Project ids must be unique across all of them, because two pools may
    /// be on the same filesystem.
    all: Arc<[config::Pool]>,
    project_id_base: u32,
}

impl Directory {
    pub fn new(pool: config::Pool, all: Arc<[config::Pool]>, project_id_base: u32) -> Self {
        Self { pool, all, project_id_base }
    }
}

/// Returns whether `path` is a directory. Returns `Ok(false)` when the path does not exist, or when
/// a part of the path is not a directory. Returns `Err` only when the check itself fails.
fn is_directory(path: &Path) -> io::Result<bool> {
    match std::fs::metadata(path) {
        Ok(metadata) => Ok(metadata.is_dir()),
        Err(e) if matches!(e.kind(), io::ErrorKind::NotFound | io::ErrorKind::NotADirectory) => Ok(false),
        Err(e) => Err(e),
    }
}

impl Backend for Directory {
    fn pool(&self) -> &config::Pool {
        &self.pool
    }

    fn examine(&self, mountinfo: &str) -> api::PoolStatus {
        agent::pool_status(&self.pool, mountinfo)
    }

    fn valid_name(&self, volume: &str) -> bool {
        volumes::valid_name(volume)
    }

    fn exists(&self, volume: &str) -> io::Result<bool> {
        is_directory(&volumes::data_dir(&self.pool, volume))
    }

    fn list(&self) -> io::Result<Vec<String>> {
        volumes::list(&self.pool)
    }

    fn passport(&self, volume: &str) -> io::Result<String> {
        volumes::passport(&self.pool, volume)
    }

    fn ensure(&self, volume: &str, params: &Params) -> io::Result<()> {
        volumes::ensure(&self.all, self.project_id_base, &self.pool, volume, params)
    }

    fn remove(&self, volume: &str) -> io::Result<()> {
        volumes::remove(&self.pool, volume)
    }

    fn trash(&self, volume: &str, expires: u64) -> io::Result<()> {
        volumes::trash(&self.pool, volume, expires)
    }

    fn trashed(&self) -> io::Result<Vec<(Trashed, Option<u64>)>> {
        let mut trashed = Vec::new();
        for entry in volumes::trashed(&self.pool)? {
            let bytes = volumes::trashed_bytes(&self.pool, &entry)?;
            trashed.push((entry, bytes));
        }
        Ok(trashed)
    }

    fn purge(&self, entry: &Trashed) -> io::Result<()> {
        volumes::purge(&self.pool, entry)
    }

    fn usage(&self, volume: &str) -> io::Result<Option<quota::Usage>> {
        volumes::usage(&self.pool, volume)
    }

    fn source(&self, volume: &str) -> io::Result<Option<PathBuf>> {
        let data = volumes::data_dir(&self.pool, volume);
        Ok(is_directory(&data)?.then_some(data))
    }

    fn lists(&self) -> Option<PathBuf> {
        Some(volumes::lists_dir(&self.pool))
    }

    fn mounted_at(&self, mountinfo: &str, volume: &str) -> Vec<PathBuf> {
        pool::binds_of(mountinfo, &volumes::data_dir(&self.pool, volume))
    }

    fn prepare_incoming(&self, volume: &str, mode: u32) -> io::Result<PathBuf> {
        volumes::prepare_incoming(&self.all, self.project_id_base, &self.pool, volume, mode)
    }

    fn seal_incoming(&self, volume: &str, passport: &str) -> io::Result<()> {
        volumes::seal_incoming(&self.pool, volume, passport)
    }

    fn arrived(&self, volume: &str) -> io::Result<bool> {
        Ok(volumes::arrived(&self.pool, volume))
    }

    fn accept(&self, volume: &str) -> io::Result<()> {
        volumes::accept(&self.pool, volume)
    }

    fn discard_incoming(&self, volume: &str) -> io::Result<()> {
        volumes::discard_incoming(&self.pool, volume)
    }

    fn incoming(&self) -> io::Result<Vec<String>> {
        volumes::incoming(&self.pool)
    }

    fn received_bytes(&self, volume: &str) -> io::Result<Option<u64>> {
        volumes::received_bytes(&self.pool, volume)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Creates a pool without quota in the temporary directory. Such a pool works on any
    /// filesystem.
    fn plain(test: &str) -> Directory {
        let path = std::env::temp_dir().join(format!("local-path-csi-directory-{}-{test}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(path.join("volumes")).unwrap();
        let pool =
            config::Pool { name: "default".into(), path, quota: false, require_mountpoint: false, overcommit: 1.0 };
        Directory::new(pool.clone(), vec![pool].into(), 1000)
    }

    #[test]
    fn volume_is_there_only_with_its_data_directory() {
        let pool = plain("exists");
        let volumes = pool.pool().path.join("volumes");
        std::fs::create_dir_all(volumes.join("pv-1/data")).unwrap();
        std::fs::create_dir_all(volumes.join("pv-2")).unwrap();
        std::fs::write(volumes.join("pv-3"), "").unwrap();
        assert!(pool.exists("pv-1").unwrap());
        assert!(!pool.exists("pv-2").unwrap(), "a directory without data");
        assert!(!pool.exists("pv-3").unwrap(), "a file where the directory would be");
        assert!(!pool.exists("pv-4").unwrap());
        assert_eq!(pool.source("pv-1").unwrap(), Some(volumes.join("pv-1/data")));
        assert_eq!(pool.source("pv-3").unwrap(), None);
        std::fs::remove_dir_all(&pool.pool().path).unwrap();
    }

    #[test]
    fn pool_that_cannot_be_read_does_not_say_the_volume_is_gone() {
        use std::os::unix::fs::PermissionsExt;
        // Root can read a directory whatever its permissions are, so the test cannot run as root.
        if rustix::process::geteuid().is_root() {
            return;
        }
        let pool = plain("unreadable");
        let volumes = pool.pool().path.join("volumes");
        std::fs::create_dir_all(volumes.join("pv-1/data")).unwrap();
        std::fs::set_permissions(&volumes, std::fs::Permissions::from_mode(0o000)).unwrap();
        let exists = pool.exists("pv-1");
        let source = pool.source("pv-1");
        std::fs::set_permissions(&volumes, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::remove_dir_all(&pool.pool().path).unwrap();
        assert_eq!(exists.unwrap_err().kind(), io::ErrorKind::PermissionDenied);
        assert!(source.is_err());
    }
}
