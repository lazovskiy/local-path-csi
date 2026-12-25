//! Volume directories of a directory pool.
//!
//! ```text
//! <pool>/volumes/<volume>/data         the volume: the directory that is mounted into the pod
//! <pool>/volumes/<volume>/volume.json  the passport: the description of the volume
//! <pool>/trash/<volume>.<expiry>/      a removed volume, kept until `expiry` (Unix seconds)
//! <pool>/incoming/<volume>/            a copy of a volume that is being moved to this node
//! ```
//!
//! The `data` directory has the project id and the quota limit of the volume. The agent stores
//! this state nowhere else: it reads the project id from the directory and the limit from the
//! quota.

use std::collections::BTreeSet;
use std::fs;
use std::io;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use crate::{config, quota};

const VOLUMES: &str = "volumes";
const TRASH: &str = "trash";
const INCOMING: &str = "incoming";
const LISTS: &str = "lists";
const DATA: &str = "data";
const PASSPORT: &str = "volume.json";

/// Returns whether `name` can be the name of a volume. The name becomes a directory name, so it
/// must not lead outside the pool.
pub fn valid_name(name: &str) -> bool {
    !name.is_empty() && name != "." && name != ".." && !name.contains(['/', '\0']) && name.len() <= 253
}

fn volume_dir(pool: &config::Pool, volume: &str) -> PathBuf {
    pool.path.join(VOLUMES).join(volume)
}

/// Returns the directory for the file lists of the passes that serve the volumes of the pool in
/// parts. It is next to the volumes, so the lists are not charged to any volume.
pub fn lists_dir(pool: &config::Pool) -> PathBuf {
    pool.path.join(LISTS)
}

/// Returns the directory that is mounted into the pod.
pub fn data_dir(pool: &config::Pool, volume: &str) -> PathBuf {
    volume_dir(pool, volume).join(DATA)
}

pub fn exists(pool: &config::Pool, volume: &str) -> bool {
    data_dir(pool, volume).is_dir()
}

/// The parameters that a volume directory is created with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Params<'a> {
    pub limits: quota::Limits,
    /// Permissions of the `data` directory.
    pub mode: u32,
    /// The passport of the volume, as a JSON document.
    pub passport: &'a str,
}

fn subdirectories(dir: &Path) -> io::Result<Vec<PathBuf>> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let mut directories = Vec::new();
    for entry in entries {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            directories.push(entry.path());
        }
    }
    directories.sort();
    Ok(directories)
}

/// Returns the project ids of all volume directories of `pools`. The directories in the trash are
/// included: their data is still charged to their projects.
fn used_projects(pools: &[config::Pool]) -> io::Result<BTreeSet<u32>> {
    let mut used = BTreeSet::new();
    for pool in pools.iter().filter(|p| p.quota) {
        for parent in [VOLUMES, TRASH, INCOMING] {
            for directory in subdirectories(&pool.path.join(parent))? {
                match quota::project(&directory.join(DATA)) {
                    Ok(project) => {
                        used.insert(project.id);
                    }
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e),
                }
            }
        }
    }
    Ok(used)
}

/// Returns the lowest free project id that is not lower than `base`. Ids are unique across all
/// pools of the node, because two pools can share one filesystem.
fn free_project(pools: &[config::Pool], base: u32) -> io::Result<u32> {
    let used = used_projects(pools)?;
    (base.max(1)..=u32::MAX).find(|id| !used.contains(id)).ok_or_else(|| io::Error::other("no free project id"))
}

/// The lock for project ids. It is held while a free project id is picked and assigned, and while
/// [`accept`] renames a directory against the order in which the ids are searched. Only one agent
/// runs on a node, so a lock inside the process is a lock for the whole node.
static PROJECTS: Mutex<()> = Mutex::new(());

fn lock_projects() -> MutexGuard<'static, ()> {
    // The lock protects no data that a panic could leave half-written, so a poisoned lock is safe
    // to use.
    PROJECTS.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Returns the project id of the data directory `data`. If the directory has no project, the
/// function assigns the lowest free id to it.
///
/// The search for a free id and its assignment happen under one lock. The main loop of the agent
/// creates volumes while its receiving tasks prepare copies. Without the lock two directories could
/// find the same free id, and they would share their accounting and their limit.
fn assign_project(pools: &[config::Pool], base: u32, data: &Path) -> io::Result<u32> {
    let _picking = lock_projects();
    let current = quota::project(data)?.id;
    if current != 0 {
        return Ok(current);
    }
    let project = free_project(pools, base)?;
    quota::set_project(data, project)?;
    Ok(project)
}

/// Writes the passport next to the data, unless the file already has this content.
///
/// After a power loss the passport is either the old one or the new one. The function writes the
/// new content to a temporary file and syncs it to the disk. Then it renames the file to the name
/// of the passport and syncs the directory. Without the first sync, the rename could survive a
/// power loss while the content of the file did not. The passport would then be empty, and a sealed
/// copy with an empty passport is a volume that nobody can identify.
fn write_passport(dir: &Path, passport: &str) -> io::Result<()> {
    use std::io::Write;
    let path = dir.join(PASSPORT);
    if fs::read_to_string(&path).is_ok_and(|current| current == passport) {
        return Ok(());
    }
    let temporary = dir.join(format!(".{PASSPORT}.tmp"));
    let mut file = fs::File::create(&temporary)?;
    file.write_all(passport.as_bytes())?;
    file.sync_all()?;
    fs::rename(temporary, path)?;
    fs::File::open(dir)?.sync_all()
}

/// Returns whether the passport that the volume directory `dir` has now names another `dirMode`
/// than `passport`, the passport that the directory is about to get. Returns `false` when the
/// directory has no passport that can be read.
fn mode_changed(dir: &Path, passport: &str) -> bool {
    // Compare the modes, not their text: `770` and `0770` are the same mode.
    let mode = |passport: &str| crate::api::Passport::parse(passport).and_then(|passport| passport.spec.mode());
    let kept = fs::read_to_string(dir.join(PASSPORT)).ok().and_then(|kept| mode(&kept));
    matches!((kept, mode(passport)), (Some(kept), Some(wanted)) if kept != wanted)
}

/// Creates the volume directory if it is missing, and makes its limits and its passport match
/// `params`. It is safe to call again. A new project id is picked with `pools` and
/// `project_id_base`.
pub fn ensure(
    pools: &[config::Pool],
    project_id_base: u32,
    pool: &config::Pool,
    volume: &str,
    params: &Params,
) -> io::Result<()> {
    let dir = volume_dir(pool, volume);
    fs::DirBuilder::new().recursive(true).mode(0o700).create(&dir)?;
    let data = dir.join(DATA);
    if !data.is_dir() {
        fs::create_dir(&data)?;
        // `create_dir` applies the umask, so the mode is set explicitly: the pod relies on it.
        fs::set_permissions(&data, fs::Permissions::from_mode(params.mode))?;
    } else if mode_changed(&dir, params.passport) {
        // The new passport has another `dirMode`: the volume got another StorageClass. Only in this
        // case the agent sets the mode of a directory that exists. Otherwise it keeps the mode: a
        // pod may have changed the mode of the root of its volume, and that is its own decision.
        fs::set_permissions(&data, fs::Permissions::from_mode(params.mode))?;
    }
    if pool.quota {
        let project = assign_project(pools, project_id_base, &data)?;
        // The agent comes here on every pass, for every volume of the node. Setting a limit changes
        // the filesystem, and reading a limit does not. So the limit is set only when it differs
        // from the wanted one. If a filesystem rounds a limit to its own block size, the two never
        // match, and the limit is set on every pass.
        if quota::limits(&pool.path, project)? != params.limits.as_kept() {
            quota::set_limits(&pool.path, project, params.limits)?;
        }
    }
    write_passport(&dir, params.passport)
}

/// How long a removal waits until the filesystem has released the space of the removed files.
const RELEASE_TIMEOUT: Duration = Duration::from_secs(10);

/// Removes a volume directory (`<...>/<volume>` with `data` inside) and the limits of its project.
///
/// Returns only when the usage of the project is zero, and fails if that takes longer than
/// `RELEASE_TIMEOUT`. XFS frees the blocks of removed files in the background. If another volume
/// got the same project id before that, it would start with the usage of the removed volume.
fn remove_directory(pool: &config::Pool, dir: &Path) -> io::Result<()> {
    let project = match quota::project(&dir.join(DATA)) {
        Ok(project) if pool.quota => Some(project.id).filter(|id| *id != 0),
        _ => None,
    };
    match fs::remove_dir_all(dir) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    let Some(project) = project else { return Ok(()) };
    let deadline = Instant::now() + RELEASE_TIMEOUT;
    loop {
        let usage = quota::usage(&pool.path, project)?;
        if usage.used_bytes == 0 && usage.used_inodes == 0 {
            break;
        }
        if Instant::now() >= deadline {
            return Err(io::Error::other(format!(
                "project {project} of the removed volume is still charged {} bytes",
                usage.used_bytes
            )));
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    // Clear the limits: otherwise they would apply to the next volume that gets this project id.
    quota::set_limits(&pool.path, project, quota::Limits::default())
}

/// Removes the volume and its data. It is safe to call again.
pub fn remove(pool: &config::Pool, volume: &str) -> io::Result<()> {
    remove_directory(pool, &volume_dir(pool, volume))
}

/// Moves the volume to the trash of its pool, where it stays until `expires` (Unix seconds). The
/// data keeps its project, and its usage is still charged to that project. It is safe to call
/// again: if the volume directory does not exist, it was moved already.
pub fn trash(pool: &config::Pool, volume: &str, expires: u64) -> io::Result<()> {
    let from = volume_dir(pool, volume);
    if !from.exists() {
        return Ok(());
    }
    let trash = pool.path.join(TRASH);
    fs::DirBuilder::new().recursive(true).mode(0o700).create(&trash)?;
    // Two volumes with the same name can be removed in the same second. The second entry then gets
    // the next free second.
    let mut expires = expires;
    loop {
        let to = trash.join(format!("{volume}.{expires}"));
        if !to.exists() {
            return fs::rename(&from, to);
        }
        expires += 1;
    }
}

/// A removed volume that is kept in the trash.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Trashed {
    pub path: PathBuf,
    pub volume: String,
    /// The time, in Unix seconds, after which the data is removed.
    pub expires: u64,
}

/// Returns the entries of the trash of the pool. The entry that expires first comes first.
pub fn trashed(pool: &config::Pool) -> io::Result<Vec<Trashed>> {
    let mut entries = Vec::new();
    for path in subdirectories(&pool.path.join(TRASH))? {
        let name = path.file_name().and_then(|n| n.to_str()).unwrap_or_default();
        if let Some((volume, expires)) = name.rsplit_once('.')
            && let Ok(expires) = expires.parse()
        {
            entries.push(Trashed { volume: volume.to_string(), expires, path });
        }
    }
    entries.sort_by_key(|entry| entry.expires);
    Ok(entries)
}

/// Removes a trash entry and its data permanently.
pub fn purge(pool: &config::Pool, entry: &Trashed) -> io::Result<()> {
    remove_directory(pool, &entry.path)
}

/// Returns how many bytes a trash entry occupies, or `None` in a pool without quota, which does not
/// measure it.
pub fn trashed_bytes(pool: &config::Pool, entry: &Trashed) -> io::Result<Option<u64>> {
    if !pool.quota {
        return Ok(None);
    }
    let project = quota::project(&entry.path.join(DATA))?.id;
    Ok(Some(quota::usage(&pool.path, project)?.used_bytes))
}

/// Returns the trash entries to remove now. These are the expired entries. While the filesystem has
/// less free space than the volumes can still write (`unclaimed_bytes`), these are also the other
/// entries, in the order of `trashed`: the caller passes the entry that expires first at the start.
/// The trash does not count as used capacity, so it must give its space to the volumes.
pub fn purge_candidates(
    trashed: &[(Trashed, Option<u64>)],
    now: u64,
    available_bytes: u64,
    unclaimed_bytes: u64,
) -> Vec<Trashed> {
    let mut available = available_bytes;
    let mut candidates = Vec::new();
    for (entry, bytes) in trashed {
        let expired = entry.expires <= now;
        if expired || available < unclaimed_bytes {
            available = available.saturating_add(bytes.unwrap_or(0));
            candidates.push(entry.clone());
        }
    }
    candidates
}

fn incoming_dir(pool: &config::Pool, volume: &str) -> PathBuf {
    pool.path.join(INCOMING).join(volume)
}

/// Prepares the directory that receives a copy of the volume, and returns its `data` directory.
///
/// If the trash of the pool has an old copy of the volume (the volume was on this node before),
/// that copy becomes the start of the new one. Then only the changes since then must be
/// transferred. The copy gets a project of its own, so that its usage is measured. It gets no
/// limit: the limit is set when the volume is handed over. It is safe to call again. Every call
/// removes the passport, so a copy that was complete is not complete any more.
pub fn prepare_incoming(
    pools: &[config::Pool],
    project_id_base: u32,
    pool: &config::Pool,
    volume: &str,
    mode: u32,
) -> io::Result<PathBuf> {
    let dir = incoming_dir(pool, volume);
    let data = dir.join(DATA);
    if !data.is_dir() {
        fs::DirBuilder::new().recursive(true).mode(0o700).create(pool.path.join(INCOMING))?;
        let former = trashed(pool)?.into_iter().rfind(|e| e.volume == volume && e.path.join(DATA).is_dir());
        match former {
            Some(entry) => fs::rename(entry.path, &dir)?,
            None => {
                fs::DirBuilder::new().recursive(true).mode(0o700).create(&dir)?;
                fs::create_dir(&data)?;
                fs::set_permissions(&data, fs::Permissions::from_mode(mode))?;
            }
        }
    }
    match fs::remove_file(dir.join(PASSPORT)) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    if pool.quota {
        let project = assign_project(pools, project_id_base, &data)?;
        quota::set_limits(&pool.path, project, quota::Limits::default())?;
    }
    Ok(data)
}

/// Marks the received copy as complete: syncs its filesystem to the disk and writes its passport.
pub fn seal_incoming(pool: &config::Pool, volume: &str, passport: &str) -> io::Result<()> {
    let dir = incoming_dir(pool, volume);
    rustix::fs::syncfs(fs::File::open(dir.join(DATA))?)?;
    write_passport(&dir, passport)
}

/// Returns whether a complete copy of the volume waits to be handed over.
pub fn arrived(pool: &config::Pool, volume: &str) -> bool {
    let dir = incoming_dir(pool, volume);
    dir.join(DATA).is_dir() && dir.join(PASSPORT).is_file()
}

/// Makes the received copy the volume: renames `incoming/<volume>` to `volumes/<volume>`. Fails
/// when the pool already has a volume with this name.
pub fn accept(pool: &config::Pool, volume: &str) -> io::Result<()> {
    fs::DirBuilder::new().recursive(true).mode(0o700).create(pool.path.join(VOLUMES))?;
    // `used_projects` searches for ids in `volumes`, then in `trash`, then in `incoming`. Every
    // other rename moves a directory forward in that order, so a search that runs at the same time
    // sees the directory in the old place or in the new one. This rename moves a directory
    // backward. A search that runs at the same time could miss the directory in both places and
    // take its id for free. The lock prevents that.
    let _moving = lock_projects();
    fs::rename(incoming_dir(pool, volume), volume_dir(pool, volume))
}

/// Removes a received copy, complete or not. It is safe to call again.
pub fn discard_incoming(pool: &config::Pool, volume: &str) -> io::Result<()> {
    remove_directory(pool, &incoming_dir(pool, volume))
}

/// Returns the names of the volumes that have a copy in `incoming`, complete or not.
pub fn incoming(pool: &config::Pool) -> io::Result<Vec<String>> {
    let directories = subdirectories(&pool.path.join(INCOMING))?;
    Ok(directories.iter().filter_map(|d| d.file_name()?.to_str().map(str::to_string)).collect())
}

/// Returns how many bytes the received copy occupies so far, or `None` in a pool without quota.
pub fn received_bytes(pool: &config::Pool, volume: &str) -> io::Result<Option<u64>> {
    if !pool.quota {
        return Ok(None);
    }
    let project = quota::project(&incoming_dir(pool, volume).join(DATA))?.id;
    Ok(Some(quota::usage(&pool.path, project)?.used_bytes))
}

/// Returns the names of the volume directories of the pool.
pub fn list(pool: &config::Pool) -> io::Result<Vec<String>> {
    let directories = subdirectories(&pool.path.join(VOLUMES))?;
    Ok(directories.iter().filter_map(|d| d.file_name()?.to_str().map(str::to_string)).collect())
}

/// Returns the passport of the volume as it is stored next to its data.
pub fn passport(pool: &config::Pool, volume: &str) -> io::Result<String> {
    fs::read_to_string(volume_dir(pool, volume).join(PASSPORT))
}

/// Returns the usage of the volume, read from the quota. Returns `None` in a pool without quota:
/// there only the whole filesystem is measured.
pub fn usage(pool: &config::Pool, volume: &str) -> io::Result<Option<quota::Usage>> {
    if !pool.quota {
        return Ok(None);
    }
    let project = quota::project(&data_dir(pool, volume))?.id;
    Ok(Some(quota::usage(&pool.path, project)?))
}

/// Returns how many bytes the volume occupies, or `None` in a pool without quota.
pub fn used_bytes(pool: &config::Pool, volume: &str) -> io::Result<Option<u64>> {
    Ok(usage(pool, volume)?.map(|usage| usage.used_bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Creates a pool without quota. Such a pool works on any filesystem, also on the filesystem of
    /// the temporary directory.
    fn plain_pool(name: &str) -> config::Pool {
        let path = std::env::temp_dir().join(format!("local-path-csi-{}-{name}", std::process::id()));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        config::Pool { name: name.into(), path, quota: false, require_mountpoint: false, overcommit: 1.0 }
    }

    fn params(passport: &str) -> Params<'_> {
        Params { limits: quota::Limits::default(), mode: 0o770, passport }
    }

    #[test]
    fn names_that_would_escape_the_pool_are_invalid() {
        assert!(valid_name("pvc-0f6b0d9e-4f58-4c0a-9d0b-2a2a2f3b8c11"));
        for name in ["", ".", "..", "a/b", "../x", "a\0b"] {
            assert!(!valid_name(name), "{name:?}");
        }
    }

    #[test]
    fn volume_is_a_data_directory_with_the_requested_mode_and_a_passport() {
        let pool = plain_pool("create");
        ensure(std::slice::from_ref(&pool), 1000, &pool, "pv-1", &params("{\"pool\":\"create\"}")).unwrap();
        let data = data_dir(&pool, "pv-1");
        assert_eq!(data, pool.path.join("volumes/pv-1/data"));
        assert_eq!(fs::metadata(&data).unwrap().permissions().mode() & 0o7777, 0o770);
        assert_eq!(fs::read_to_string(pool.path.join("volumes/pv-1/volume.json")).unwrap(), "{\"pool\":\"create\"}");
        assert!(exists(&pool, "pv-1"));
        fs::remove_dir_all(&pool.path).unwrap();
    }

    /// Returns the passport of volume pv-1 with `dirMode` set to `dir_mode`.
    fn passport_with(dir_mode: &str) -> String {
        let spec = serde_json::json!({"pool": "mode", "sizeBytes": 1 << 30, "node": "a", "dirMode": dir_mode});
        crate::api::Passport { name: "pv-1".into(), spec: serde_json::from_value(spec).unwrap(), moves: 0 }.to_json()
    }

    #[test]
    fn mode_of_the_root_follows_a_dir_mode_that_has_changed_and_nothing_else() {
        let pool = plain_pool("mode");
        let pools = std::slice::from_ref(&pool);
        let mode = || fs::metadata(data_dir(&pool, "pv-1")).unwrap().permissions().mode() & 0o7777;
        let kept = |dir_mode: &str, mode: u32| {
            let passport = passport_with(dir_mode);
            ensure(pools, 1000, &pool, "pv-1", &Params { limits: quota::Limits::default(), mode, passport: &passport })
                .unwrap();
        };
        kept("0770", 0o770);
        assert_eq!(mode(), 0o770);
        // A pod changes the mode of the root of its volume. That mode stays on every next pass.
        fs::set_permissions(data_dir(&pool, "pv-1"), fs::Permissions::from_mode(0o700)).unwrap();
        kept("0770", 0o770);
        assert_eq!(mode(), 0o700);
        // The volume gets a StorageClass with another `dirMode`.
        kept("0750", 0o750);
        assert_eq!(mode(), 0o750);
        assert_eq!(passport(&pool, "pv-1").unwrap(), passport_with("0750"));
        // The mode is set only once: after that the passport has the new mode.
        fs::set_permissions(data_dir(&pool, "pv-1"), fs::Permissions::from_mode(0o700)).unwrap();
        kept("0750", 0o750);
        assert_eq!(mode(), 0o700);
        // The same mode written in another way is not another mode.
        kept("750", 0o750);
        assert_eq!(mode(), 0o700);
        fs::remove_dir_all(&pool.path).unwrap();
    }

    #[test]
    fn repeating_ensure_keeps_the_data_and_refreshes_the_passport() {
        let pool = plain_pool("repeat");
        let pools = std::slice::from_ref(&pool);
        ensure(pools, 1000, &pool, "pv-1", &params("one")).unwrap();
        fs::write(data_dir(&pool, "pv-1").join("file"), "payload").unwrap();
        ensure(pools, 1000, &pool, "pv-1", &params("two")).unwrap();
        assert_eq!(fs::read_to_string(data_dir(&pool, "pv-1").join("file")).unwrap(), "payload");
        assert_eq!(fs::read_to_string(pool.path.join("volumes/pv-1/volume.json")).unwrap(), "two");
        fs::remove_dir_all(&pool.path).unwrap();
    }

    #[test]
    fn remove_deletes_the_volume_and_may_be_repeated() {
        let pool = plain_pool("remove");
        ensure(std::slice::from_ref(&pool), 1000, &pool, "pv-1", &params("{}")).unwrap();
        fs::write(data_dir(&pool, "pv-1").join("file"), "payload").unwrap();
        remove(&pool, "pv-1").unwrap();
        assert!(!exists(&pool, "pv-1"));
        assert!(!pool.path.join("volumes/pv-1").exists());
        remove(&pool, "pv-1").unwrap();
        fs::remove_dir_all(&pool.path).unwrap();
    }

    #[test]
    fn trashed_volume_keeps_its_data_and_passport_until_it_is_purged() {
        let pool = plain_pool("trash");
        let pools = std::slice::from_ref(&pool);
        ensure(pools, 1000, &pool, "pv-1", &params("passport")).unwrap();
        fs::write(data_dir(&pool, "pv-1").join("file"), "payload").unwrap();
        trash(&pool, "pv-1", 5000).unwrap();
        assert!(!exists(&pool, "pv-1"));
        assert_eq!(list(&pool).unwrap(), Vec::<String>::new());
        // A second call, as in a retry of a deletion, changes nothing.
        trash(&pool, "pv-1", 6000).unwrap();

        let entries = trashed(&pool).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!((entries[0].volume.as_str(), entries[0].expires), ("pv-1", 5000));
        assert_eq!(entries[0].path, pool.path.join("trash/pv-1.5000"));
        assert_eq!(fs::read_to_string(entries[0].path.join("data/file")).unwrap(), "payload");
        assert_eq!(fs::read_to_string(entries[0].path.join("volume.json")).unwrap(), "passport");

        purge(&pool, &entries[0]).unwrap();
        assert!(trashed(&pool).unwrap().is_empty());
        fs::remove_dir_all(&pool.path).unwrap();
    }

    #[test]
    fn volumes_of_one_name_removed_in_the_same_second_do_not_collide() {
        let pool = plain_pool("collide");
        let pools = std::slice::from_ref(&pool);
        for content in ["first", "second"] {
            ensure(pools, 1000, &pool, "pv-1", &params("{}")).unwrap();
            fs::write(data_dir(&pool, "pv-1").join("file"), content).unwrap();
            trash(&pool, "pv-1", 5000).unwrap();
        }
        let entries = trashed(&pool).unwrap();
        assert_eq!(entries.iter().map(|e| e.expires).collect::<Vec<_>>(), [5000, 5001]);
        assert_eq!(fs::read_to_string(entries[0].path.join("data/file")).unwrap(), "first");
        assert_eq!(fs::read_to_string(entries[1].path.join("data/file")).unwrap(), "second");
        fs::remove_dir_all(&pool.path).unwrap();
    }

    #[test]
    fn list_and_passport_describe_what_is_on_the_disk() {
        let pool = plain_pool("list");
        let pools = std::slice::from_ref(&pool);
        assert_eq!(list(&pool).unwrap(), Vec::<String>::new());
        ensure(pools, 1000, &pool, "pv-b", &params("b")).unwrap();
        ensure(pools, 1000, &pool, "pv-a", &params("a")).unwrap();
        assert_eq!(list(&pool).unwrap(), ["pv-a", "pv-b"]);
        assert_eq!(passport(&pool, "pv-a").unwrap(), "a");
        assert!(passport(&pool, "pv-c").is_err());
        fs::remove_dir_all(&pool.path).unwrap();
    }

    #[test]
    fn received_copy_becomes_the_volume_only_when_it_is_sealed() {
        let pool = plain_pool("incoming");
        let pools = std::slice::from_ref(&pool);
        let data = prepare_incoming(pools, 1000, &pool, "pv-1", 0o750).unwrap();
        assert_eq!(data, pool.path.join("incoming/pv-1/data"));
        assert_eq!(fs::metadata(&data).unwrap().permissions().mode() & 0o7777, 0o750);
        fs::write(data.join("file"), "payload").unwrap();
        assert_eq!(incoming(&pool).unwrap(), ["pv-1"]);
        assert!(!arrived(&pool, "pv-1"), "a copy in progress is not a volume yet");
        assert_eq!(list(&pool).unwrap(), Vec::<String>::new());

        seal_incoming(&pool, "pv-1", "passport").unwrap();
        assert!(arrived(&pool, "pv-1"));
        // `prepare_incoming` on a sealed copy keeps the received data and removes the passport: the
        // copy is not complete any more.
        prepare_incoming(pools, 1000, &pool, "pv-1", 0o750).unwrap();
        assert!(!arrived(&pool, "pv-1"));
        assert_eq!(fs::read_to_string(data.join("file")).unwrap(), "payload");

        seal_incoming(&pool, "pv-1", "passport").unwrap();
        accept(&pool, "pv-1").unwrap();
        assert!(exists(&pool, "pv-1"));
        assert_eq!(fs::read_to_string(data_dir(&pool, "pv-1").join("file")).unwrap(), "payload");
        assert_eq!(passport(&pool, "pv-1").unwrap(), "passport");
        assert_eq!(incoming(&pool).unwrap(), Vec::<String>::new());
        fs::remove_dir_all(&pool.path).unwrap();
    }

    #[test]
    fn received_copy_never_replaces_a_volume_that_is_there() {
        let pool = plain_pool("incoming-clash");
        let pools = std::slice::from_ref(&pool);
        ensure(pools, 1000, &pool, "pv-1", &params("{}")).unwrap();
        fs::write(data_dir(&pool, "pv-1").join("file"), "mine").unwrap();
        let data = prepare_incoming(pools, 1000, &pool, "pv-1", 0o770).unwrap();
        fs::write(data.join("file"), "theirs").unwrap();
        seal_incoming(&pool, "pv-1", "{}").unwrap();
        assert!(accept(&pool, "pv-1").is_err());
        assert_eq!(fs::read_to_string(data_dir(&pool, "pv-1").join("file")).unwrap(), "mine");
        fs::remove_dir_all(&pool.path).unwrap();
    }

    #[test]
    fn copy_left_in_the_trash_is_the_start_of_the_next_one() {
        let pool = plain_pool("incoming-seed");
        let pools = std::slice::from_ref(&pool);
        ensure(pools, 1000, &pool, "pv-1", &params("old passport")).unwrap();
        fs::write(data_dir(&pool, "pv-1").join("file"), "as it was").unwrap();
        trash(&pool, "pv-1", 5000).unwrap();
        ensure(pools, 1000, &pool, "pv-2", &params("{}")).unwrap();
        trash(&pool, "pv-2", 6000).unwrap();

        let data = prepare_incoming(pools, 1000, &pool, "pv-1", 0o770).unwrap();
        assert_eq!(fs::read_to_string(data.join("file")).unwrap(), "as it was");
        assert!(!arrived(&pool, "pv-1"), "the passport of the old copy does not make the new one complete");
        let left: Vec<String> = trashed(&pool).unwrap().into_iter().map(|e| e.volume).collect();
        assert_eq!(left, ["pv-2"], "the trash of other volumes is not touched");
        fs::remove_dir_all(&pool.path).unwrap();
    }

    #[test]
    fn discarded_copy_leaves_nothing_behind() {
        let pool = plain_pool("incoming-discard");
        let data = prepare_incoming(std::slice::from_ref(&pool), 1000, &pool, "pv-1", 0o770).unwrap();
        fs::write(data.join("file"), "half").unwrap();
        discard_incoming(&pool, "pv-1").unwrap();
        assert_eq!(incoming(&pool).unwrap(), Vec::<String>::new());
        discard_incoming(&pool, "pv-1").unwrap();
        fs::remove_dir_all(&pool.path).unwrap();
    }

    fn entry(volume: &str, expires: u64, bytes: u64) -> (Trashed, Option<u64>) {
        (
            Trashed { path: PathBuf::from(format!("/pool/trash/{volume}.{expires}")), volume: volume.into(), expires },
            Some(bytes),
        )
    }

    fn names(candidates: &[Trashed]) -> Vec<&str> {
        candidates.iter().map(|c| c.volume.as_str()).collect()
    }

    #[test]
    fn expired_trash_is_purged_and_the_rest_is_kept_while_there_is_room() {
        let trash = [entry("old", 100, 10), entry("fresh", 900, 10)];
        assert_eq!(names(&purge_candidates(&trash, 500, 1000, 200)), ["old"]);
        assert_eq!(names(&purge_candidates(&trash, 50, 1000, 200)), Vec::<&str>::new());
        assert_eq!(names(&purge_candidates(&trash, 900, 1000, 200)), ["old", "fresh"]);
    }

    #[test]
    fn trash_gives_way_oldest_first_until_the_volumes_have_their_room() {
        // The volumes can still write 250 bytes, and 100 bytes are free. The two oldest entries
        // free 80 + 90 bytes.
        let trash = [entry("a", 1000, 80), entry("b", 2000, 90), entry("c", 3000, 500)];
        assert_eq!(names(&purge_candidates(&trash, 0, 100, 250)), ["a", "b"]);
        // In a pool without quota the size of an entry is unknown, so all entries are removed.
        let unknown: Vec<_> = trash.iter().cloned().map(|(e, _)| (e, None)).collect();
        assert_eq!(names(&purge_candidates(&unknown, 0, 100, 250)), ["a", "b", "c"]);
    }

    #[test]
    fn pool_without_quota_reports_no_usage_of_its_own() {
        let pool = plain_pool("usage");
        ensure(std::slice::from_ref(&pool), 1000, &pool, "pv-1", &params("{}")).unwrap();
        assert_eq!(used_bytes(&pool, "pv-1").unwrap(), None);
        fs::remove_dir_all(&pool.path).unwrap();
    }
}
