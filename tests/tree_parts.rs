//! A tree of files travels between two agents in parts: several runs of a real rsync at a
//! time, each over a list the node with the data wrote, TLS in between.
//!
//! Needs the `rsync` binary; `LOCAL_PATH_CSI_RSYNC` names it when it is not on the PATH.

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

/// What is done once, when the first part of a pass is asked for: the lists are written by then.
type Meanwhile = Box<dyn FnOnce() + Send>;

/// Gives `directory` out as volume `pv-1` to node `b`, whole or in parts, and counts what it
/// was asked for.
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

/// Gives `directory` out as volume `pv-1`, and plans no pass: an agent as before parts.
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

/// The agent of the node with the data, giving out `directory` in parts.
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

/// Everything rsync is to bring of the tree at `root`, by the name of each entry: its kind,
/// mode, size, time of change, contents, where a link leads, and the other names of its file.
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
            // Of what is no regular file - a directory, a pipe - rsync leaves the fraction of a
            // second of the time as it is when the second is right, with parts and without.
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

/// Fails with the entries that `copy` and `source` do not have alike.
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

/// A tree with a little of everything: files of several sizes in many directories, links of
/// both kinds, a pipe, directories with nothing in them, and a name that is no text.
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
    // A link out of the tree is a link, and what it leads to is none of the tree.
    symlink("/etc", root.join("d3/out")).unwrap();
    fs::write(root.join(OsStr::from_bytes(b"caf\xe9\nand a line")), "odd name").unwrap();
    let made = std::process::Command::new("mkfifo").arg(root.join("d4/pipe")).status().unwrap();
    assert!(made.success(), "mkfifo");
    age(root);
}

/// Gives every directory of the tree at `root`, the tree itself and its pipes a time of change
/// of their own, long ago. A part writes into directories that another part made, which leaves
/// them the time of the copy: only the pass over the whole tree that follows the parts sets
/// these times, and with all of them of this moment nobody could tell whether it ran.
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
    // The deepest first: nothing is made in a directory after its time is set.
    for (number, path) in found.iter().enumerate().rev() {
        let then = format!("@{}", 1_600_000_000 + number as u64 * 61);
        let aged = std::process::Command::new("touch").arg("-d").arg(then).arg(path).status().unwrap();
        assert!(aged.success(), "touch {}", path.display());
    }
}

/// Waits until the node with the data has put the lists of its passes away.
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

    // A copy that has something in it already is not what parts are for.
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

    // Since that copy: a file changed with its size and its time kept, as a write through a
    // mapping may leave it; a file removed; a file added.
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

    // By size and time nothing is seen of the first of the three.
    transfer::finish(&request(&to), &source, &copying()).await.unwrap();
    assert_ne!(fs::read(to.join("d5/deep/f7")).unwrap(), contents, "the test is about a change that passes unseen");

    let (planned, whole) = (gate.plans.load(Ordering::SeqCst), gate.whole.load(Ordering::SeqCst));
    transfer::finish_in_parts(&request(&to), &source, &comparing(), 4).await.unwrap();
    assert_eq!(gate.plans.load(Ordering::SeqCst), planned + 1, "the pass that compares was planned");
    // A pass over the whole tree before the parts, which removes what is gone, and at least
    // one after them, which has to find nothing left.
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
    // A directory of the node, with files named as those of a directory of the volume.
    fs::create_dir(&outside).unwrap();
    for file in 0..10 {
        fs::write(outside.join(format!("f{file}")), "a secret of the node").unwrap();
    }
    let (source, gate) = node_in_parts(&root, &from).await;
    // After the walk and before the first part reads its list, a pod puts a link to that
    // directory where its own was.
    *gate.meanwhile.lock().unwrap() = Some(Box::new({
        let (victim, outside) = (from.join("d7/deep"), outside.clone());
        move || {
            fs::remove_dir_all(&victim).unwrap();
            symlink(&outside, &victim).unwrap();
        }
    }));

    transfer::warm_in_parts(&request(&to), &source, &copying(), 2, 4).await.unwrap();
    assert_eq!(gate.parts.load(Ordering::SeqCst), 4, "the warm copy came in parts");
    // The last pass of a migration, with the volume at rest.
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
    // And nothing was written where the link leads.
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
    // A file that cannot be read stops no one who may read everything.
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
    // Not the time of now: a file as new as the copy is one rsync looks at twice.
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
