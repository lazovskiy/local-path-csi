//! Tests of the copy of a tree of files in parts: one agent sends the tree to another agent over
//! TLS. Several runs of a real rsync work at the same time, and each run copies the files of one
//! list that the node with the data wrote.
//!
//! The tests need the `rsync` binary. Set `LOCAL_PATH_CSI_RSYNC` to its path when it is not on the
//! PATH.

use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::fs;
use std::hash::{Hash, Hasher};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use local_path_csi as app;

use app::tls;
use app::transfer;
use tokio::net::TcpListener;

fn rsync() -> PathBuf {
    std::env::var_os("LOCAL_PATH_CSI_RSYNC").map(PathBuf::from).unwrap_or_else(|| "rsync".into())
}

fn scratch(name: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!("local-path-csi-tree-parts-{}-{name}", std::process::id()));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).unwrap();
    path
}

/// A callback that runs once, when the first part of a pass is requested. At that moment the node
/// with the data has already written the lists.
type Meanwhile = Box<dyn FnOnce() + Send>;

/// A gate that serves `directory` as volume `pv-1` to node `b`, as a whole or in parts. It counts
/// the requests of each kind.
struct InParts {
    directory: PathBuf,
    lists: PathBuf,
    plans: AtomicU32,
    parts: AtomicU32,
    whole: AtomicU32,
    meanwhile: Mutex<Option<Meanwhile>>,
}

impl transfer::Gate for InParts {
    type Refusal = String;

    async fn admit(&self, node: &str, _certificate: &[u8], volume: &str) -> Result<PathBuf, String> {
        if node != "b" || volume != "pv-1" {
            return Err(format!("volume {volume} is not on its way to node {node}"));
        }
        self.whole.fetch_add(1, Ordering::SeqCst);
        Ok(self.directory.clone())
    }

    async fn admit_tree(
        &self,
        node: &str,
        _certificate: &[u8],
        volume: &str,
        _operation: &str,
    ) -> Result<transfer::Tree, String> {
        if node != "b" || volume != "pv-1" {
            return Err(format!("volume {volume} is not on its way to node {node}"));
        }
        self.plans.fetch_add(1, Ordering::SeqCst);
        Ok(transfer::Tree { directory: self.directory.clone(), lists: self.lists.clone() })
    }

    async fn admit_part(&self, node: &str, _certificate: &[u8], volume: &str, _operation: &str) -> Result<(), String> {
        if node != "b" || volume != "pv-1" {
            return Err(format!("volume {volume} is not on its way to node {node}"));
        }
        self.parts.fetch_add(1, Ordering::SeqCst);
        if let Some(meanwhile) = self.meanwhile.lock().unwrap().take() {
            meanwhile();
        }
        Ok(())
    }
}

/// A gate that serves `directory` as volume `pv-1` and plans no pass. It behaves as an agent of a
/// version that does not know parts.
struct Whole(PathBuf);

impl transfer::Gate for Whole {
    type Refusal = String;

    async fn admit(&self, _node: &str, _certificate: &[u8], _volume: &str) -> Result<PathBuf, String> {
        Ok(self.0.clone())
    }
}

async fn serving<G: transfer::Gate>(gate: Arc<G>) -> transfer::Source {
    let (holder, receiver) = (tls::Identity::generate().unwrap(), tls::Identity::generate().unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let tls = holder.server_config(Arc::new(|_| true)).unwrap();
    tokio::spawn(transfer::serve(listener, tls, gate, rsync(), Some(1)));
    transfer::Source { address, tls: receiver.client_config(holder.certificate_pem()).unwrap() }
}

/// Starts the agent of the node with the data. It serves `directory` in parts. Returns the source
/// and the gate.
async fn node_in_parts(root: &Path, directory: &Path) -> (transfer::Source, Arc<InParts>) {
    let gate = Arc::new(InParts {
        directory: directory.to_path_buf(),
        lists: root.join("lists"),
        plans: AtomicU32::new(0),
        parts: AtomicU32::new(0),
        whole: AtomicU32::new(0),
        meanwhile: Mutex::new(None),
    });
    (serving(gate.clone()).await, gate)
}

fn request(destination: &Path) -> transfer::Pull {
    transfer::Pull {
        rsync: rsync(),
        rsh: env!("CARGO_BIN_EXE_local-path-csi").into(),
        node: "b".into(),
        volume: "pv-1".into(),
        destination: destination.to_path_buf(),
        bwlimit_kib: 0,
        traffic: Arc::default(),
    }
}

fn copying() -> transfer::Purpose {
    transfer::Purpose { operation: Some("pv-1-sync-1".into()), checksum: false }
}

fn comparing() -> transfer::Purpose {
    transfer::Purpose { operation: Some("pv-1-sync-1".into()), checksum: true }
}

/// Describes everything that rsync has to copy from the tree at `root`. For each entry, by its
/// relative path: the kind, the mode, the size, the modification time, a hash of the contents, the
/// target of a symbolic link, and the other names (hard links) of the same file.
fn picture(root: &Path) -> BTreeMap<PathBuf, String> {
    let mut seen = BTreeMap::new();
    let mut names_of: BTreeMap<u64, Vec<PathBuf>> = BTreeMap::new();
    let mut pending = vec![PathBuf::new()];
    while let Some(relative) = pending.pop() {
        let path = root.join(&relative);
        let metadata = fs::symlink_metadata(&path).unwrap();
        let kind = metadata.file_type();
        let mut said = format!("mode {:o}", metadata.mode());
        if kind.is_symlink() {
            said += &format!(" -> {:?}", fs::read_link(&path).unwrap());
        } else if kind.is_file() {
            said += &format!(" at {}.{}", metadata.mtime(), metadata.mtime_nsec());
        } else {
            // For an entry that is not a regular file (a directory, a pipe), rsync does not correct
            // the fraction of a second of the modification time when the second is already right.
            // It does so with parts and without them, so only the seconds are compared here.
            said += &format!(" at {}", metadata.mtime());
        }
        if kind.is_file() {
            let mut hasher = std::hash::DefaultHasher::new();
            fs::read(&path).unwrap().hash(&mut hasher);
            said += &format!(" size {} contents {:x}", metadata.len(), hasher.finish());
            if metadata.nlink() > 1 {
                names_of.entry(metadata.ino()).or_default().push(relative.clone());
            }
        }
        if kind.is_dir() {
            for entry in fs::read_dir(&path).unwrap() {
                pending.push(relative.join(entry.unwrap().file_name()));
            }
        }
        seen.insert(relative, said);
    }
    for mut names in names_of.into_values() {
        names.sort();
        for name in &names {
            *seen.get_mut(name).unwrap() += &format!(" one file with {names:?}");
        }
    }
    seen
}

/// Compares the trees `copy` and `source`. Panics with the list of the entries that differ.
#[track_caller]
fn same(copy: &Path, source: &Path) {
    let (copy, source) = (picture(copy), picture(source));
    let names: std::collections::BTreeSet<&PathBuf> = copy.keys().chain(source.keys()).collect();
    let differ: Vec<String> = names
        .into_iter()
        .filter(|name| copy.get(*name) != source.get(*name))
        .map(|name| format!("{name:?}\n  copy:   {:?}\n  source: {:?}", copy.get(name), source.get(name)))
        .collect();
    assert!(differ.is_empty(), "the copy is not as the source is:\n{}", differ.join("\n"));
}

/// Creates a tree with many kinds of entries: files of several sizes in many directories, symbolic
/// links and hard links, a pipe, empty directories, and a file name that is not valid UTF-8.
fn plant(root: &Path) {
    for directory in 0..12 {
        let path = root.join(format!("d{directory}/deep"));
        fs::create_dir_all(&path).unwrap();
        for file in 0..10 {
            let size = (file * 37 + directory * 911) * 113 % 150_000;
            fs::write(path.join(format!("f{file}")), vec![(directory * 16 + file) as u8; size]).unwrap();
        }
    }
    fs::write(root.join("large"), vec![9u8; 3 << 20]).unwrap();
    fs::write(root.join("nothing"), b"").unwrap();
    fs::set_permissions(root.join("d1/deep/f1"), fs::Permissions::from_mode(0o640)).unwrap();
    fs::set_permissions(root.join("d2"), fs::Permissions::from_mode(0o2770)).unwrap();
    fs::create_dir_all(root.join("hollow/and/deeper")).unwrap();
    for number in 0..6 {
        fs::hard_link(root.join(format!("d{number}/deep/f3")), root.join(format!("d{}/same-{number}", number + 6)))
            .unwrap();
    }
    symlink("large", root.join("to-large")).unwrap();
    symlink("d0/deep", root.join("to-a-directory")).unwrap();
    // A symbolic link that points out of the tree is copied as a link. Its target is not a part of
    // the tree.
    symlink("/etc", root.join("d3/out")).unwrap();
    fs::write(root.join(OsStr::from_bytes(b"caf\xe9\nand a line")), "odd name").unwrap();
    let made = std::process::Command::new("mkfifo").arg(root.join("d4/pipe")).status().unwrap();
    assert!(made.success(), "mkfifo");
    age(root);
}

/// Gives the tree at `root`, every directory in it and every pipe in it its own modification time,
/// far in the past. A part writes into directories that another part created, and this leaves them
/// with the time of the copy. Only the pass over the whole tree that follows the parts sets these
/// times. If all the times were the current time, the test could not tell whether that pass ran.
fn age(root: &Path) {
    let mut found = vec![root.to_path_buf()];
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(&directory).unwrap() {
            let entry = entry.unwrap();
            let kind = entry.file_type().unwrap();
            if kind.is_dir() {
                pending.push(entry.path());
            }
            if kind.is_dir() || !(kind.is_file() || kind.is_symlink()) {
                found.push(entry.path());
            }
        }
    }
    found.sort();
    // The deepest entries come first, so nothing is created in a directory after its time is set.
    for (number, path) in found.iter().enumerate().rev() {
        let then = format!("@{}", 1_600_000_000 + number as u64 * 61);
        let aged = std::process::Command::new("touch").arg("-d").arg(then).arg(path).status().unwrap();
        assert!(aged.success(), "touch {}", path.display());
    }
}

/// Waits until the node with the data has removed the lists of its passes. Panics after 5 seconds.
async fn lists_are_gone(root: &Path) {
    let lists = root.join("lists");
    for _ in 0..100 {
        let left = fs::read_dir(&lists).map(|entries| entries.count()).unwrap_or(0);
        if left == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the lists of a pass that is over are still there");
}

#[tokio::test(flavor = "multi_thread")]
async fn tree_that_comes_in_parts_is_the_tree_of_the_source() {
    let root = scratch("whole");
    let (from, to) = (root.join("from"), root.join("to"));
    fs::create_dir_all(&from).unwrap();
    fs::create_dir(&to).unwrap();
    plant(&from);
    let (source, gate) = node_in_parts(&root, &from).await;

    transfer::finish_in_parts(&request(&to), &source, &copying(), 4).await.unwrap();
    assert_eq!(gate.plans.load(Ordering::SeqCst), 1, "one pass was planned");
    assert_eq!(gate.parts.load(Ordering::SeqCst), 4, "and came in the four parts asked for");
    same(&to, &from);
    assert!(fs::symlink_metadata(to.join("d3/out")).unwrap().file_type().is_symlink());
    lists_are_gone(&root).await;

    // The copy is not empty now, so this second call does not use parts.
    fs::write(from.join("later"), "one more").unwrap();
    transfer::finish_in_parts(&request(&to), &source, &copying(), 4).await.unwrap();
    assert_eq!(gate.plans.load(Ordering::SeqCst), 1, "no pass was planned for a copy that is not empty");
    same(&to, &from);
    fs::remove_dir_all(&root).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn parts_that_compare_contents_find_what_size_and_time_do_not_tell() {
    let root = scratch("contents");
    let (from, to) = (root.join("from"), root.join("to"));
    fs::create_dir_all(&from).unwrap();
    fs::create_dir(&to).unwrap();
    plant(&from);
    let (source, gate) = node_in_parts(&root, &from).await;
    transfer::finish_in_parts(&request(&to), &source, &copying(), 4).await.unwrap();

    // Three changes after that copy: a file whose contents changed while its size and its
    // modification time stayed the same (a write through a memory mapping can leave a file like
    // that), a removed file, and a new file.
    let changed = from.join("d5/deep/f7");
    let before = fs::metadata(&changed).unwrap();
    let mut contents = fs::read(&changed).unwrap();
    assert!(contents.len() > 100);
    contents[100] ^= 0xff;
    fs::write(&changed, &contents).unwrap();
    let file = fs::File::options().write(true).open(&changed).unwrap();
    file.set_times(fs::FileTimes::new().set_modified(before.modified().unwrap())).unwrap();
    drop(file);
    fs::remove_file(from.join("d6/deep/f2")).unwrap();
    fs::write(from.join("d6/new"), "added").unwrap();

    // A pass that compares size and time does not see the first of the three changes.
    transfer::finish(&request(&to), &source, &copying()).await.unwrap();
    assert_ne!(fs::read(to.join("d5/deep/f7")).unwrap(), contents, "the test is about a change that passes unseen");

    let (planned, whole) = (gate.plans.load(Ordering::SeqCst), gate.whole.load(Ordering::SeqCst));
    transfer::finish_in_parts(&request(&to), &source, &comparing(), 4).await.unwrap();
    assert_eq!(gate.plans.load(Ordering::SeqCst), planned + 1, "the pass that compares was planned");
    // One pass over the whole tree runs before the parts and removes what the source has removed.
    // At least one more runs after the parts, and it must find nothing left to copy.
    assert!(gate.whole.load(Ordering::SeqCst) >= whole + 2, "the parts stood alone");
    assert_eq!(fs::read(to.join("d5/deep/f7")).unwrap(), contents);
    assert!(!to.join("d6/deep/f2").exists(), "what the source removed is removed");
    same(&to, &from);
    lists_are_gone(&root).await;
    fs::remove_dir_all(&root).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn directory_replaced_by_a_link_while_the_parts_run_brings_nothing_of_the_node() {
    let root = scratch("link");
    let (from, to, outside) = (root.join("from"), root.join("to"), root.join("of-the-node"));
    fs::create_dir_all(&from).unwrap();
    fs::create_dir(&to).unwrap();
    plant(&from);
    // A directory of the node, outside the volume. Its files have the same names as the files of a
    // directory of the volume.
    fs::create_dir(&outside).unwrap();
    for file in 0..10 {
        fs::write(outside.join(format!("f{file}")), "a secret of the node").unwrap();
    }
    let (source, gate) = node_in_parts(&root, &from).await;
    // After the node with the data has walked the tree, and before the first part reads its list, a
    // pod replaces one of its directories with a symbolic link to that directory of the node.
    *gate.meanwhile.lock().unwrap() = Some(Box::new({
        let (victim, outside) = (from.join("d7/deep"), outside.clone());
        move || {
            fs::remove_dir_all(&victim).unwrap();
            symlink(&outside, &victim).unwrap();
        }
    }));

    transfer::warm_in_parts(&request(&to), &source, &copying(), 2, 4).await.unwrap();
    assert_eq!(gate.parts.load(Ordering::SeqCst), 4, "the warm copy came in parts");
    // The last pass of a migration, when no pod writes to the volume.
    transfer::finish_in_parts(&request(&to), &source, &comparing(), 4).await.unwrap();

    assert!(fs::symlink_metadata(to.join("d7/deep")).unwrap().file_type().is_symlink(), "the link came as a link");
    same(&to, &from);
    let mut pending = vec![to.clone()];
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(&directory).unwrap() {
            let path = entry.unwrap().path();
            let kind = fs::symlink_metadata(&path).unwrap().file_type();
            if kind.is_dir() {
                pending.push(path);
            } else if kind.is_file() {
                assert_ne!(fs::read(&path).unwrap(), b"a secret of the node", "{} is of the node", path.display());
            }
        }
    }
    // Nothing was written into the directory that the link points to.
    let there: Vec<_> = fs::read_dir(&outside).unwrap().map(|entry| entry.unwrap().file_name()).collect();
    assert_eq!(there.len(), 10, "{there:?}");
    for file in 0..10 {
        assert_eq!(fs::read(outside.join(format!("f{file}"))).unwrap(), b"a secret of the node");
    }
    fs::remove_dir_all(&root).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn files_that_go_while_the_parts_of_a_warm_copy_run_do_not_fail_it() {
    let root = scratch("vanish");
    let (from, to) = (root.join("from"), root.join("to"));
    fs::create_dir_all(&from).unwrap();
    fs::create_dir(&to).unwrap();
    plant(&from);
    let (source, gate) = node_in_parts(&root, &from).await;
    *gate.meanwhile.lock().unwrap() = Some(Box::new({
        let from = from.clone();
        move || {
            fs::remove_dir_all(from.join("d8")).unwrap();
            fs::remove_file(from.join("large")).unwrap();
            fs::remove_file(from.join("to-large")).unwrap();
        }
    }));
    transfer::warm_in_parts(&request(&to), &source, &copying(), 2, 4).await.unwrap();
    same(&to, &from);
    fs::remove_dir_all(&root).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn part_of_a_tree_at_rest_that_could_not_bring_a_file_fails_the_copy() {
    // Root can read a file of any mode, so the test cannot make a file unreadable when it runs as
    // root.
    if rustix::process::geteuid().is_root() {
        return;
    }
    let root = scratch("unread");
    let (from, to) = (root.join("from"), root.join("to"));
    fs::create_dir_all(&from).unwrap();
    fs::create_dir(&to).unwrap();
    plant(&from);
    fs::set_permissions(from.join("d9/deep/f5"), fs::Permissions::from_mode(0o000)).unwrap();
    let (source, gate) = node_in_parts(&root, &from).await;

    let error = transfer::finish_in_parts(&request(&to), &source, &copying(), 4).await.unwrap_err();
    assert!(matches!(error, transfer::PullError::Failed { .. }), "{error}");
    assert_eq!(gate.plans.load(Ordering::SeqCst), 1, "it was the parts that failed");
    assert_eq!(gate.whole.load(Ordering::SeqCst), 0, "and no pass over the whole tree was made after them");
    lists_are_gone(&root).await;
    fs::set_permissions(from.join("d9/deep/f5"), fs::Permissions::from_mode(0o644)).unwrap();
    fs::remove_dir_all(&root).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn node_that_plans_no_pass_is_copied_from_as_before() {
    let root = scratch("before");
    let (from, to) = (root.join("from"), root.join("to"));
    fs::create_dir_all(&from).unwrap();
    plant(&from);
    let source = serving(Arc::new(Whole(from.clone()))).await;
    for (number, purpose) in [copying(), comparing()].into_iter().enumerate() {
        let to = to.join(number.to_string());
        fs::create_dir_all(&to).unwrap();
        transfer::finish_in_parts(&request(&to), &source, &purpose, 4).await.unwrap();
        same(&to, &from);
    }
    let warm = to.join("warm");
    fs::create_dir_all(&warm).unwrap();
    transfer::warm_in_parts(&request(&warm), &source, &copying(), 2, 4).await.unwrap();
    same(&warm, &from);
    fs::remove_dir_all(&root).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn one_part_is_the_copy_of_before() {
    let root = scratch("one");
    let (from, to) = (root.join("from"), root.join("to"));
    fs::create_dir_all(&from).unwrap();
    plant(&from);
    let (source, gate) = node_in_parts(&root, &from).await;
    for (number, purpose) in [copying(), comparing()].into_iter().enumerate() {
        let to = to.join(number.to_string());
        fs::create_dir_all(&to).unwrap();
        transfer::finish_in_parts(&request(&to), &source, &purpose, 1).await.unwrap();
        same(&to, &from);
    }
    let warm = to.join("warm");
    fs::create_dir_all(&warm).unwrap();
    transfer::warm_in_parts(&request(&warm), &source, &copying(), 2, 1).await.unwrap();
    assert_eq!(gate.plans.load(Ordering::SeqCst), 0, "nothing was planned");
    assert!(gate.whole.load(Ordering::SeqCst) > 0);
    fs::remove_dir_all(&root).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn tree_with_fewer_files_than_parts_comes_in_as_many_parts_as_it_has_files_for() {
    let root = scratch("few");
    let (from, to) = (root.join("from"), root.join("to"));
    fs::create_dir_all(from.join("only/directories")).unwrap();
    fs::create_dir(&to).unwrap();
    fs::write(from.join("one"), "1").unwrap();
    fs::write(from.join("two"), "2").unwrap();
    // The files get a modification time in the past: rsync looks twice at a file that is as new as
    // the copy.
    let earlier = SystemTime::now() - Duration::from_secs(3600);
    for name in ["one", "two"] {
        let file = fs::File::options().write(true).open(from.join(name)).unwrap();
        file.set_times(fs::FileTimes::new().set_modified(earlier)).unwrap();
    }
    let (source, gate) = node_in_parts(&root, &from).await;
    transfer::finish_in_parts(&request(&to), &source, &copying(), 8).await.unwrap();
    assert_eq!(gate.parts.load(Ordering::SeqCst), 2);
    same(&to, &from);
    fs::remove_dir_all(&root).unwrap();
}
