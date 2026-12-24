//! How a pool keeps its volumes on the disk.
//!
//! The agent decides what happens to a volume; the backend of its pool does it. Every way of
//! keeping volumes answers the same questions - is the volume there, what is its passport, is it
//! mounted somewhere, has its copy arrived - and the agent asks nothing else of the disk.
//!
//! Every method waits for a disk: it is called through [`crate::blocking`].

pub mod directory;
pub mod thin_lvm;

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::{api, blocks, config, mount, quota};

// A volume of any pool is created with these, and is put away as one of those.
pub use crate::volumes::{Params, Trashed};

/// How a pod is to see a volume.
#[derive(Debug, Clone, Copy)]
pub struct Access<'a> {
    pub read_only: bool,
    /// The mount options of the PersistentVolume.
    pub options: &'a [String],
}

/// How full a pool is that gives its volumes their blocks as they write. Such a pool fails the
/// writes of every volume once it has no block left, and one whose metadata is full has to be
/// repaired with all its volumes stopped.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Fill {
    /// Percent of the data of the pool that is written.
    pub data_percent: f64,
    /// Percent of the metadata of the pool that is written.
    pub metadata_percent: f64,
    /// Size of the metadata of the pool.
    pub metadata_bytes: u64,
}

// The usual limits are ones a pool can live by.
const _: () = assert!(Fill::FULL_OF_METADATA < config::FillLimits::MOST_METADATA);
const _: () = assert!(Fill::FULL_OF_DATA < config::FillLimits::MOST_DATA);
const _: () = assert!(Fill::SHORT_OF_METADATA < Fill::FULL_OF_METADATA && Fill::SHORT_OF_DATA < Fill::FULL_OF_DATA);

/// What a pool is short of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lack {
    Data,
    Metadata,
}

impl Fill {
    /// The limits of a pool that is told none: see [`config::FillLimits`].
    pub const SHORT_OF_DATA: f64 = config::FillLimits::USUAL.short_of_data;
    pub const SHORT_OF_METADATA: f64 = config::FillLimits::USUAL.short_of_metadata;
    pub const FULL_OF_DATA: f64 = config::FillLimits::USUAL.full_of_data;
    pub const FULL_OF_METADATA: f64 = config::FillLimits::USUAL.full_of_metadata;

    fn over(&self, data: f64, metadata: f64) -> Option<Lack> {
        // Metadata first: it is what cannot be mended while the volumes run.
        if self.metadata_percent >= metadata {
            Some(Lack::Metadata)
        } else if self.data_percent >= data {
            Some(Lack::Data)
        } else {
            None
        }
    }

    /// What the pool runs short of by `limits`, when what is put away in it has to go and
    /// nothing more is kept in it for a copy.
    pub fn short_by(&self, limits: &config::FillLimits) -> Option<Lack> {
        self.over(limits.short_of_data, limits.short_of_metadata)
    }

    /// What the pool has next to nothing left of by `limits`, when it is closed and gives up
    /// the snapshots of the volumes in use.
    pub fn full_by(&self, limits: &config::FillLimits) -> Option<Lack> {
        self.over(limits.full_of_data, limits.full_of_metadata)
    }

    /// What a pool lacks by `limits` that was closed for `was` and is now this full; `None` for
    /// a pool that takes volumes. A pool is closed when it is full, and opened when it is short
    /// of nothing any more: one that stays about where it closes does not open and close with
    /// every write. It is closed for what it was closed for, while it is short of that. A pool
    /// that does not say how full it is stays as it was.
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

    /// [`Fill::short_by`] the limits of a pool that is told none.
    pub fn short(&self) -> Option<Lack> {
        self.short_by(&config::FillLimits::default())
    }

    /// [`Fill::full_by`] the limits of a pool that is told none.
    pub fn full(&self) -> Option<Lack> {
        self.full_by(&config::FillLimits::default())
    }

    /// [`Fill::closed_by`] the limits of a pool that is told none.
    pub fn closed(was: Option<Lack>, now: Option<&Fill>) -> Option<Lack> {
        Self::closed_by(&config::FillLimits::default(), was, now)
    }

    /// Bytes of the data that are not written, in a pool with `capacity_bytes` of data.
    pub fn data_available_bytes(&self, capacity_bytes: u64) -> u64 {
        let free = (100.0 - self.data_percent).clamp(0.0, 100.0) / 100.0;
        (capacity_bytes as f64 * free) as u64
    }

    /// Bytes of the metadata that are not written.
    pub fn metadata_available_bytes(&self) -> u64 {
        let free = (100.0 - self.metadata_percent).clamp(0.0, 100.0) / 100.0;
        (self.metadata_bytes as f64 * free) as u64
    }
}

/// One pool of the node and the way it keeps its volumes.
pub trait Backend: Send + Sync {
    /// The pool as it is configured.
    fn pool(&self) -> &config::Pool;

    /// The state of the pool, its size and its free space. `mountinfo` is what
    /// `/proc/self/mountinfo` said a moment ago.
    fn examine(&self, mountinfo: &str) -> api::PoolStatus;

    /// How full the pool is, when it is one that fails all its volumes once it is full: see
    /// [`Fill`]. `None` for a pool whose free space says it all, and for one that does not say.
    fn fill(&self) -> io::Result<Option<Fill>> {
        Ok(None)
    }

    /// From what percent written the pool gives way, for a pool that says how full it is.
    fn fill_limits(&self) -> config::FillLimits {
        config::FillLimits::default()
    }

    /// Whether the pool can keep a volume of this name.
    fn valid_name(&self, volume: &str) -> bool;

    /// Whether the volume is in the pool. `Err` when the pool could not be looked at: a volume
    /// is never taken for gone on a doubt.
    fn exists(&self, volume: &str) -> io::Result<bool>;

    /// Names of the volumes of the pool.
    fn list(&self) -> io::Result<Vec<String>>;

    /// The passport the volume carries, a JSON document.
    fn passport(&self, volume: &str) -> io::Result<String>;

    /// Creates the volume if it is missing and brings its limits and passport in line with
    /// `params`. Safe to repeat.
    fn ensure(&self, volume: &str, params: &Params) -> io::Result<()>;

    /// Removes the volume and its data. Safe to repeat.
    fn remove(&self, volume: &str) -> io::Result<()>;

    /// Puts the volume away until `expires` (Unix seconds). Safe to repeat.
    fn trash(&self, volume: &str, expires: u64) -> io::Result<()>;

    /// What is put away with the bytes each entry occupies, when the pool accounts them; the
    /// entry that expires first comes first.
    fn trashed(&self) -> io::Result<Vec<(Trashed, Option<u64>)>>;

    /// Removes an entry of the trash for good.
    fn purge(&self, entry: &Trashed) -> io::Result<()>;

    /// What the volume occupies; `None` when the pool does not account volumes one by one.
    fn usage(&self, volume: &str) -> io::Result<Option<quota::Usage>>;

    /// What a pod is given of the volume, when the volume is there.
    fn source(&self, volume: &str) -> io::Result<Option<PathBuf>>;

    /// Where the lists of names are kept that the volumes of the pool are given out in parts by,
    /// when its volumes are trees of files: a directory of the pool outside every volume. See
    /// [`crate::tree`].
    fn lists(&self) -> Option<PathBuf> {
        None
    }

    /// Where the volume is mounted for pods: a volume mounted somewhere is in use.
    fn mounted_at(&self, mountinfo: &str, volume: &str) -> Vec<PathBuf>;

    /// Whether a pod is to see the volume read-only, when its volume mount says `requested` and
    /// the PersistentVolume has the mount options `options`. A pool that mounts nothing of its
    /// own does not look at the options.
    fn read_only(&self, requested: bool, _options: &[String]) -> bool {
        requested
    }

    /// Shows the volume at `target`, where nothing is mounted. `source` is what
    /// [`Backend::source`] gave for it. The mount is there as it was asked for, or it is not
    /// there.
    fn mount(&self, _volume: &str, source: &Path, target: &Path, access: &Access) -> io::Result<()> {
        mount::bind(source, target, access.read_only)
    }

    /// Shows the device of a volume that is a block device at the file `target`, where nothing
    /// is mounted. A pool whose volumes are directories has no such volume.
    fn attach(&self, volume: &str, _target: &Path, _read_only: bool) -> io::Result<()> {
        let what = format!("volume {volume} of pool {} is a directory and no block device", self.pool().name);
        Err(io::Error::new(io::ErrorKind::InvalidInput, what))
    }

    /// Makes the mount of a volume at `target` read-only, or writable again.
    fn remount(&self, target: &Path, access: &Access) -> io::Result<()> {
        mount::set_read_only(target, access.read_only)
    }

    /// The pool as one whose volumes travel to another node as blocks: see [`blocks`]. `None`
    /// for a pool whose volumes travel as trees of files, into the directory that
    /// [`Backend::prepare_incoming`] gives.
    fn blocks(&self) -> Option<&dyn blocks::Volumes> {
        None
    }

    /// Of a pool whose volumes have a filesystem of their own: gives the tree of `volume` to
    /// read, and returns its root. A volume in use is read from a snapshot of it, taken now; with
    /// `at_rest` nothing may have the volume mounted, and the error says where it is. The tree is
    /// there until [`Backend::release_tree`]. `None` for a pool that has no such trees.
    fn tree(&self, _volume: &str, _at_rest: bool) -> io::Result<Option<PathBuf>> {
        Ok(None)
    }

    /// Takes back what [`Backend::tree`] gave. Safe to repeat.
    fn release_tree(&self, _volume: &str) -> io::Result<()> {
        Ok(())
    }

    /// Of a pool whose volumes have a filesystem of their own: prepares a copy of `volume` that
    /// is written as a tree - `size_bytes` large, with `filesystem` - and returns the root to
    /// write into, of mode `mode` when the copy is new. A copy that was made so before is taken
    /// up; any other is made anew. The root is there until [`Backend::release_incoming_tree`],
    /// and what was written is on the disk only after it. `None` for a pool that has no such
    /// trees.
    fn incoming_tree(
        &self,
        _volume: &str,
        _size_bytes: u64,
        _filesystem: &str,
        _mode: u32,
    ) -> io::Result<Option<PathBuf>> {
        Ok(None)
    }

    /// Takes back what [`Backend::incoming_tree`] gave. Safe to repeat.
    fn release_incoming_tree(&self, _volume: &str) -> io::Result<()> {
        Ok(())
    }

    /// Prepares the place a copy of the volume is received into, and returns it. Safe to
    /// repeat; a copy that was complete is complete no more.
    fn prepare_incoming(&self, volume: &str, mode: u32) -> io::Result<PathBuf>;

    /// Declares the received copy complete: flushed, and with its passport.
    fn seal_incoming(&self, volume: &str, passport: &str) -> io::Result<()>;

    /// Whether a complete copy of the volume waits to be handed over.
    fn arrived(&self, volume: &str) -> io::Result<bool>;

    /// Makes the received copy the volume.
    fn accept(&self, volume: &str) -> io::Result<()>;

    /// Removes a received copy, complete or not. Safe to repeat.
    fn discard_incoming(&self, volume: &str) -> io::Result<()>;

    /// Names of the volumes that have a copy, complete or not, on its way here.
    fn incoming(&self) -> io::Result<Vec<String>>;

    /// Bytes the received copy occupies so far, when the pool accounts them.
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

    /// The pool of this name.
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
        // The metadata is told first: it is what cannot be mended with the volumes running.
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
        // Closed when full, of data or of metadata.
        assert_eq!(Fill::closed(None, Some(&fill(94.9, 10.0))), None);
        assert_eq!(Fill::closed(None, Some(&fill(95.0, 10.0))), Some(Lack::Data));
        assert_eq!(Fill::closed(None, Some(&fill(10.0, 70.0))), Some(Lack::Metadata));
        // Between the two levels it stays as it was: closed for what it was closed for, while
        // it is short of that, and else for what it is short of now.
        assert_eq!(Fill::closed(Some(Lack::Data), Some(&fill(92.0, 10.0))), Some(Lack::Data));
        assert_eq!(Fill::closed(Some(Lack::Data), Some(&fill(92.0, 65.0))), Some(Lack::Data));
        assert_eq!(Fill::closed(Some(Lack::Data), Some(&fill(50.0, 65.0))), Some(Lack::Metadata));
        assert_eq!(Fill::closed(Some(Lack::Metadata), Some(&fill(92.0, 65.0))), Some(Lack::Metadata));
        assert_eq!(Fill::closed(None, Some(&fill(92.0, 65.0))), None);
        // What it is full of now is told before what it was closed for.
        assert_eq!(Fill::closed(Some(Lack::Data), Some(&fill(92.0, 70.0))), Some(Lack::Metadata));
        // Open with a tenth of the data and four tenths of the metadata free.
        assert_eq!(Fill::closed(Some(Lack::Data), Some(&fill(89.9, 59.9))), None);
        // A pool that does not say how full it is stays as it was.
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
        // Where the usual levels see a pool with room.
        assert_eq!((fill(80.0, 40.0).short(), fill(80.0, 40.0).full()), (None, None));

        // Closed where it is told to close, and open again below where it is told to make room.
        assert_eq!(Fill::closed_by(&limits, None, Some(&fill(79.9, 10.0))), None);
        assert_eq!(Fill::closed_by(&limits, None, Some(&fill(80.0, 10.0))), Some(Lack::Data));
        assert_eq!(Fill::closed_by(&limits, Some(Lack::Data), Some(&fill(50.0, 10.0))), Some(Lack::Data));
        assert_eq!(Fill::closed_by(&limits, Some(Lack::Data), Some(&fill(49.9, 10.0))), None);
        assert_eq!(Fill::closed_by(&limits, Some(Lack::Metadata), Some(&fill(10.0, 30.0))), Some(Lack::Metadata));
        assert_eq!(Fill::closed_by(&limits, Some(Lack::Metadata), Some(&fill(10.0, 29.9))), None);
    }
}
