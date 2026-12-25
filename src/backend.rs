//! How a pool stores its volumes on disk.
//!
//! The agent decides what must happen to a volume. The backend of the pool does the work on disk.
//! Every backend answers the same questions through the [`Backend`] trait: does the volume exist,
//! what is its passport, where is it mounted, is its copy complete. The agent uses the disk only
//! through this trait.
//!
//! Every method does blocking disk I/O. Call it through [`crate::blocking`].

pub mod directory;
pub mod thin_lvm;

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::{api, blocks, config, mount, quota};

// `Params` describes a volume to create, and `Trashed` is one trash entry. Every backend uses both.
pub use crate::volumes::{Params, Trashed};

/// How a pod gets access to a volume.
#[derive(Debug, Clone, Copy)]
pub struct Access<'a> {
    pub read_only: bool,
    /// The mount options of the PersistentVolume.
    pub options: &'a [String],
}

/// How full a thin pool is. Such a pool gives blocks to its volumes only when they write. When the
/// pool has no free block left, the writes of all its volumes fail. When its metadata is full, the
/// pool must be repaired while all its volumes are stopped.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Fill {
    /// The percent of the pool data that is used.
    pub data_percent: f64,
    /// The percent of the pool metadata that is used.
    pub metadata_percent: f64,
    /// The size of the pool metadata in bytes.
    pub metadata_bytes: u64,
}

// Compile-time checks: the default limits are below the highest values that are allowed, and each
// `SHORT_OF_*` limit is below its `FULL_OF_*` limit.
const _: () = assert!(Fill::FULL_OF_METADATA < config::FillLimits::MOST_METADATA);
const _: () = assert!(Fill::FULL_OF_DATA < config::FillLimits::MOST_DATA);
const _: () = assert!(Fill::SHORT_OF_METADATA < Fill::FULL_OF_METADATA && Fill::SHORT_OF_DATA < Fill::FULL_OF_DATA);

/// The resource that a pool does not have enough of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lack {
    Data,
    Metadata,
}

impl Fill {
    /// The default limits, for a pool that sets no limits of its own. See [`config::FillLimits`].
    pub const SHORT_OF_DATA: f64 = config::FillLimits::USUAL.short_of_data;
    pub const SHORT_OF_METADATA: f64 = config::FillLimits::USUAL.short_of_metadata;
    pub const FULL_OF_DATA: f64 = config::FillLimits::USUAL.full_of_data;
    pub const FULL_OF_METADATA: f64 = config::FillLimits::USUAL.full_of_metadata;

    fn over(&self, data: f64, metadata: f64) -> Option<Lack> {
        // Check the metadata first: full metadata cannot be repaired while the volumes are running.
        if self.metadata_percent >= metadata {
            Some(Lack::Metadata)
        } else if self.data_percent >= data {
            Some(Lack::Data)
        } else {
            None
        }
    }

    /// Returns what the pool is short of, by the `short_of_*` limits in `limits`, or `None`. In a
    /// pool that is short of space the agent removes trash entries before they expire and takes no
    /// new snapshot of a volume that is in use.
    pub fn short_by(&self, limits: &config::FillLimits) -> Option<Lack> {
        self.over(limits.short_of_data, limits.short_of_metadata)
    }

    /// Returns what the pool is full of, by the `full_of_*` limits in `limits`, or `None`. A full
    /// pool is closed: it takes no more volumes, and the agent removes the snapshots of the volumes
    /// that are in use.
    pub fn full_by(&self, limits: &config::FillLimits) -> Option<Lack> {
        self.over(limits.full_of_data, limits.full_of_metadata)
    }

    /// Returns why the pool is closed, or `None` when the pool is open and takes volumes. `was` is
    /// why the pool was closed until now, and `now` is how full it is now.
    ///
    /// The pool closes when it is full (`full_of_*`). It opens again only when it is below both
    /// `short_of_*` limits. The gap between the two limits keeps a pool that stays near a
    /// `full_of_*` limit from opening and closing with every write. While the pool is still short
    /// of what it was closed for, the function returns that same reason. Otherwise it returns what
    /// the pool is short of now. When `now` is `None` (the pool does not report how full it is),
    /// the function returns `was`.
    pub fn closed_by(limits: &config::FillLimits, was: Option<Lack>, now: Option<&Fill>) -> Option<Lack> {
        let Some(now) = now else { return was };
        let still = |was: Lack| match was {
            Lack::Data => now.data_percent >= limits.short_of_data,
            Lack::Metadata => now.metadata_percent >= limits.short_of_metadata,
        };
        now.full_by(limits).or_else(|| {
            let was = was?;
            if still(was) { Some(was) } else { now.short_by(limits) }
        })
    }

    /// [`Fill::short_by`] with the default limits.
    pub fn short(&self) -> Option<Lack> {
        self.short_by(&config::FillLimits::default())
    }

    /// [`Fill::full_by`] with the default limits.
    pub fn full(&self) -> Option<Lack> {
        self.full_by(&config::FillLimits::default())
    }

    /// [`Fill::closed_by`] with the default limits.
    pub fn closed(was: Option<Lack>, now: Option<&Fill>) -> Option<Lack> {
        Self::closed_by(&config::FillLimits::default(), was, now)
    }

    /// Returns the free bytes of the pool data, for a pool whose data size is `capacity_bytes`.
    pub fn data_available_bytes(&self, capacity_bytes: u64) -> u64 {
        let free = (100.0 - self.data_percent).clamp(0.0, 100.0) / 100.0;
        (capacity_bytes as f64 * free) as u64
    }

    /// Returns the free bytes of the pool metadata.
    pub fn metadata_available_bytes(&self) -> u64 {
        let free = (100.0 - self.metadata_percent).clamp(0.0, 100.0) / 100.0;
        (self.metadata_bytes as f64 * free) as u64
    }
}

/// One pool of the node and the way it stores its volumes.
pub trait Backend: Send + Sync {
    /// Returns the configuration of the pool.
    fn pool(&self) -> &config::Pool;

    /// Returns the state of the pool, its size and its free space. `mountinfo` is the content of
    /// `/proc/self/mountinfo` that the caller has just read.
    fn examine(&self, mountinfo: &str) -> api::PoolStatus;

    /// Returns how full the pool is, for a pool whose volumes all fail when it is full (a thin
    /// pool, see [`Fill`]). Returns `None` for a pool whose free space is the whole answer (a
    /// directory pool), and for a pool that does not report how full it is.
    fn fill(&self) -> io::Result<Option<Fill>> {
        Ok(None)
    }

    /// Returns the limits, in percent used, at which the pool is short of space and at which it is
    /// full. Only a pool that reports how full it is uses them.
    fn fill_limits(&self) -> config::FillLimits {
        config::FillLimits::default()
    }

    /// Returns whether the pool can store a volume with this name.
    fn valid_name(&self, volume: &str) -> bool;

    /// Returns whether the volume exists in the pool. Returns `Err` when the pool cannot be read:
    /// the caller must never treat a volume as deleted because of a read error.
    fn exists(&self, volume: &str) -> io::Result<bool>;

    /// Returns the names of the volumes in the pool.
    fn list(&self) -> io::Result<Vec<String>>;

    /// Returns the passport of the volume, a JSON document.
    fn passport(&self, volume: &str) -> io::Result<String>;

    /// Creates the volume if it does not exist. Then makes its limits and its passport match
    /// `params`. Safe to repeat.
    fn ensure(&self, volume: &str, params: &Params) -> io::Result<()>;

    /// Removes the volume and its data. Safe to repeat.
    fn remove(&self, volume: &str) -> io::Result<()>;

    /// Moves the volume to the trash, where it is kept until `expires` (Unix seconds). Safe to
    /// repeat.
    fn trash(&self, volume: &str, expires: u64) -> io::Result<()>;

    /// Returns the trash entries, the one that expires first coming first. Each entry comes with
    /// the bytes that it occupies, or `None` when the pool does not count them.
    fn trashed(&self) -> io::Result<Vec<(Trashed, Option<u64>)>>;

    /// Deletes a trash entry permanently.
    fn purge(&self, entry: &Trashed) -> io::Result<()>;

    /// Returns the space that the volume uses. Returns `None` when the pool does not count the
    /// usage of each volume.
    fn usage(&self, volume: &str) -> io::Result<Option<quota::Usage>>;

    /// Returns the path that a pod gets as the volume: the data directory in a directory pool, the
    /// device node in a thin pool. Returns `None` when the volume does not exist.
    fn source(&self, volume: &str) -> io::Result<Option<PathBuf>>;

    /// Returns the directory for the lists of file names that split a volume into parts for a copy
    /// in parts. The directory is in the pool but outside every volume. Only a pool whose volumes
    /// are trees of files has it. See [`crate::tree`].
    fn lists(&self) -> Option<PathBuf> {
        None
    }

    /// Returns the paths where the volume is mounted for pods. A volume that is mounted somewhere
    /// is in use.
    fn mounted_at(&self, mountinfo: &str, volume: &str) -> Vec<PathBuf>;

    /// Returns whether a pod must get the volume read-only. `requested` is the read-only flag of
    /// the volume mount of the pod, and `options` are the mount options of the PersistentVolume. A
    /// pool that does not mount a filesystem of its own ignores `options`.
    fn read_only(&self, requested: bool, _options: &[String]) -> bool {
        requested
    }

    /// Mounts the volume at `target`, where nothing is mounted yet. `source` is the path that
    /// [`Backend::source`] returned for the volume. The mount is either exactly as requested or
    /// absent: a call that fails leaves no mount at `target`.
    fn mount(&self, _volume: &str, source: &Path, target: &Path, access: &Access) -> io::Result<()> {
        mount::bind(source, target, access.read_only)
    }

    /// Bind-mounts the device of a block volume at the file `target`, where nothing is mounted yet.
    /// A pool whose volumes are directories has no block volumes and returns an error.
    fn attach(&self, volume: &str, _target: &Path, _read_only: bool) -> io::Result<()> {
        let what = format!("volume {volume} of pool {} is a directory and no block device", self.pool().name);
        Err(io::Error::new(io::ErrorKind::InvalidInput, what))
    }

    /// Makes the mount of a volume at `target` read-only, or writable again.
    fn remount(&self, target: &Path, access: &Access) -> io::Result<()> {
        mount::set_read_only(target, access.read_only)
    }

    /// Returns the pool as [`blocks::Volumes`] when its volumes are copied to another node as
    /// blocks. Returns `None` when its volumes are copied as trees of files, into the directory
    /// that [`Backend::prepare_incoming`] returns.
    fn blocks(&self) -> Option<&dyn blocks::Volumes> {
        None
    }

    /// Only for a pool whose volumes have a filesystem of their own. Makes the file tree of
    /// `volume` readable and returns its root directory. Without `at_rest` the tree is read from a
    /// new snapshot, because a pod may use the volume. With `at_rest` the volume itself is read, so
    /// nothing may have it mounted; if something does, the error names the mount point. The tree
    /// stays available until [`Backend::release_tree`]. Returns `None` for a pool that has no such
    /// trees.
    fn tree(&self, _volume: &str, _at_rest: bool) -> io::Result<Option<PathBuf>> {
        Ok(None)
    }

    /// Releases what [`Backend::tree`] prepared. Safe to repeat.
    fn release_tree(&self, _volume: &str) -> io::Result<()> {
        Ok(())
    }

    /// Only for a pool whose volumes have a filesystem of their own. Prepares a copy of `volume`
    /// that is written as a tree of files, and returns the root directory to write into. The copy
    /// is `size_bytes` large and has the filesystem `filesystem`. A copy that an earlier call
    /// prepared in the same way is reused. Any other copy is removed and created again, and the
    /// root of a new copy gets the mode `mode`. The root stays available until
    /// [`Backend::release_incoming_tree`], and the written data is safely on disk only after that
    /// call. Returns `None` for a pool that has no such trees.
    fn incoming_tree(
        &self,
        _volume: &str,
        _size_bytes: u64,
        _filesystem: &str,
        _mode: u32,
    ) -> io::Result<Option<PathBuf>> {
        Ok(None)
    }

    /// Releases what [`Backend::incoming_tree`] prepared. Safe to repeat.
    fn release_incoming_tree(&self, _volume: &str) -> io::Result<()> {
        Ok(())
    }

    /// Prepares the directory that receives a copy of the volume, and returns it. Safe to repeat. A
    /// copy that was marked complete is not complete any more after this call.
    fn prepare_incoming(&self, volume: &str, mode: u32) -> io::Result<PathBuf>;

    /// Marks the received copy as complete: its data is flushed to disk, and it has its passport.
    fn seal_incoming(&self, volume: &str, passport: &str) -> io::Result<()>;

    /// Returns whether a complete copy of the volume waits for the hand over.
    fn arrived(&self, volume: &str) -> io::Result<bool>;

    /// Makes the received copy the volume.
    fn accept(&self, volume: &str) -> io::Result<()>;

    /// Removes a received copy, whether it is complete or not. Safe to repeat.
    fn discard_incoming(&self, volume: &str) -> io::Result<()>;

    /// Returns the names of the volumes that have a copy in this pool, complete or not.
    fn incoming(&self) -> io::Result<Vec<String>>;

    /// Returns the bytes that the received copy occupies so far, or `None` when the pool does not
    /// count them.
    fn received_bytes(&self, volume: &str) -> io::Result<Option<u64>>;
}

/// The pools of the node, each with its backend.
#[derive(Clone)]
pub struct Pools(Arc<[Arc<dyn Backend>]>);

impl From<&config::Config> for Pools {
    fn from(config: &config::Config) -> Self {
        Self::new(config)
    }
}

impl Pools {
    pub fn new(config: &config::Config) -> Self {
        let all: Arc<[config::Pool]> = config.pools.clone().into();
        let directories = config.pools.iter().map(|pool| {
            let backend = directory::Directory::new(pool.clone(), all.clone(), config.project_id_base);
            Arc::new(backend) as Arc<dyn Backend>
        });
        let thin =
            config.thin_pools.iter().map(|pool| Arc::new(thin_lvm::ThinLvm::new(pool.clone())) as Arc<dyn Backend>);
        Self(directories.chain(thin).collect())
    }

    /// Returns the pool with this name.
    pub fn get(&self, name: &str) -> Option<&Arc<dyn Backend>> {
        self.0.iter().find(|backend| backend.pool().name == name)
    }

    pub fn iter(&self) -> impl Iterator<Item = &Arc<dyn Backend>> {
        self.0.iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fill(data_percent: f64, metadata_percent: f64) -> Fill {
        Fill { data_percent, metadata_percent, metadata_bytes: 16 << 20 }
    }

    #[test]
    fn pool_is_short_of_room_before_it_is_full_of_data_or_of_metadata() {
        assert_eq!((fill(89.99, 59.99).short(), fill(89.99, 59.99).full()), (None, None));
        assert_eq!((fill(90.0, 20.0).short(), fill(90.0, 20.0).full()), (Some(Lack::Data), None));
        assert_eq!((fill(30.0, 60.0).short(), fill(30.0, 60.0).full()), (Some(Lack::Metadata), None));
        assert_eq!(fill(95.0, 20.0).full(), Some(Lack::Data));
        assert_eq!(fill(30.0, 70.0).full(), Some(Lack::Metadata));
        // Metadata is reported first: full metadata cannot be repaired while the volumes are
        // running.
        assert_eq!((fill(100.0, 65.0).short(), fill(100.0, 65.0).full()), (Some(Lack::Metadata), Some(Lack::Data)));
        assert_eq!(fill(100.0, 100.0).full(), Some(Lack::Metadata));
    }

    #[test]
    fn what_is_left_is_counted_in_bytes() {
        assert_eq!(fill(0.0, 25.0).metadata_available_bytes(), 12 << 20);
        assert_eq!(fill(0.0, 100.0).metadata_available_bytes(), 0);
        assert_eq!(fill(75.0, 0.0).data_available_bytes(100 << 30), 25 << 30);
        assert_eq!(fill(100.0, 0.0).data_available_bytes(100 << 30), 0);
    }

    #[test]
    fn pool_that_was_closed_opens_when_it_is_short_of_nothing() {
        // The pool closes when it is full of data or of metadata.
        assert_eq!(Fill::closed(None, Some(&fill(94.9, 10.0))), None);
        assert_eq!(Fill::closed(None, Some(&fill(95.0, 10.0))), Some(Lack::Data));
        assert_eq!(Fill::closed(None, Some(&fill(10.0, 70.0))), Some(Lack::Metadata));
        // Between the two limits the pool keeps its state. It stays closed for the same reason
        // while it is still short of that resource. Otherwise it is closed for what it is short of
        // now.
        assert_eq!(Fill::closed(Some(Lack::Data), Some(&fill(92.0, 10.0))), Some(Lack::Data));
        assert_eq!(Fill::closed(Some(Lack::Data), Some(&fill(92.0, 65.0))), Some(Lack::Data));
        assert_eq!(Fill::closed(Some(Lack::Data), Some(&fill(50.0, 65.0))), Some(Lack::Metadata));
        assert_eq!(Fill::closed(Some(Lack::Metadata), Some(&fill(92.0, 65.0))), Some(Lack::Metadata));
        assert_eq!(Fill::closed(None, Some(&fill(92.0, 65.0))), None);
        // What the pool is full of now is reported before the reason it was closed for.
        assert_eq!(Fill::closed(Some(Lack::Data), Some(&fill(92.0, 70.0))), Some(Lack::Metadata));
        // The pool opens when more than 10% of the data and more than 40% of the metadata are free.
        assert_eq!(Fill::closed(Some(Lack::Data), Some(&fill(89.9, 59.9))), None);
        // A pool that does not report how full it is keeps its state.
        assert_eq!(Fill::closed(Some(Lack::Metadata), None), Some(Lack::Metadata));
        assert_eq!(Fill::closed(None, None), None);
    }

    #[test]
    fn pool_gives_way_at_the_levels_it_is_told() {
        let limits = config::FillLimits {
            short_of_data: 50.0,
            full_of_data: 80.0,
            short_of_metadata: 30.0,
            full_of_metadata: 40.0,
        };
        assert_eq!((fill(49.9, 29.9).short_by(&limits), fill(79.9, 39.9).full_by(&limits)), (None, None));
        assert_eq!((fill(50.0, 10.0).short_by(&limits), fill(50.0, 10.0).full_by(&limits)), (Some(Lack::Data), None));
        assert_eq!(fill(10.0, 30.0).short_by(&limits), Some(Lack::Metadata));
        assert_eq!(fill(80.0, 10.0).full_by(&limits), Some(Lack::Data));
        assert_eq!(fill(10.0, 40.0).full_by(&limits), Some(Lack::Metadata));
        assert!(limits.valid() && config::FillLimits::USUAL.valid());
        // With the default limits this pool still has enough space.
        assert_eq!((fill(80.0, 40.0).short(), fill(80.0, 40.0).full()), (None, None));

        // The pool closes at its own `full_of_*` limit and opens again below its own `short_of_*`
        // limit.
        assert_eq!(Fill::closed_by(&limits, None, Some(&fill(79.9, 10.0))), None);
        assert_eq!(Fill::closed_by(&limits, None, Some(&fill(80.0, 10.0))), Some(Lack::Data));
        assert_eq!(Fill::closed_by(&limits, Some(Lack::Data), Some(&fill(50.0, 10.0))), Some(Lack::Data));
        assert_eq!(Fill::closed_by(&limits, Some(Lack::Data), Some(&fill(49.9, 10.0))), None);
        assert_eq!(Fill::closed_by(&limits, Some(Lack::Metadata), Some(&fill(10.0, 30.0))), Some(Lack::Metadata));
        assert_eq!(Fill::closed_by(&limits, Some(Lack::Metadata), Some(&fill(10.0, 29.9))), None);
    }
}
