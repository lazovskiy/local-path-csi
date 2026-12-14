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

/// One pool of the node and the way it keeps its volumes.
pub trait Backend: Send + Sync {
    /// The pool as it is configured.
    fn pool(&self) -> &config::Pool;

    /// The state of the pool, its size and its free space. `mountinfo` is what
    /// `/proc/self/mountinfo` said a moment ago.
    fn examine(&self, mountinfo: &str) -> api::PoolStatus;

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
