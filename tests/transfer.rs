//! Tests of the copy of a volume between two agents: a real rsync runs on both nodes, and the data
//! goes over TLS.
//!
//! The tests need the `rsync` binary. Set `LOCAL_PATH_CSI_RSYNC` to its path when it is not on the
//! PATH.

use std::fs;
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use local_path_csi as app;

use app::tls;
use app::transfer;
use tokio::net::TcpListener;

fn rsync() -> PathBuf {
    std::env::var_os("LOCAL_PATH_CSI_RSYNC").map(PathBuf::from).unwrap_or_else(|| "rsync".into())
}

fn scratch(name: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!("local-path-csi-transfer-{}-{name}", std::process::id()));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).unwrap();
    path
}

/// A gate that serves `directory` as volume `pv-1` to node `b`, and only when the node presents
/// `certificate`.
struct OneVolume {
    directory: PathBuf,
    certificate: Vec<u8>,
}

impl transfer::Gate for OneVolume {
    type Refusal = String;

    async fn admit(&self, node: &str, certificate: &[u8], volume: &str) -> Result<PathBuf, String> {
        if node != "b" || certificate != self.certificate.as_slice() {
            return Err(format!("node {node} is not the one its LocalPathNode describes"));
        }
        if volume != "pv-1" {
            return Err(format!("volume {volume} is not on its way to node {node}"));
        }
        Ok(self.directory.clone())
    }
}

struct Nodes {
    source: transfer::Source,
    /// The certificate of the node with the data.
    holder_certificate: String,
    receiver: tls::Identity,
}

/// Starts the agent of the node with the data. It serves `directory`.
async fn nodes(directory: &Path) -> Nodes {
    nodes_compressing(directory, Some(1)).await
}

/// The same as `nodes`, with the zstd level that the node with the data compresses at. `None` turns
/// compression off.
async fn nodes_compressing(directory: &Path, zstd_level: Option<i32>) -> Nodes {
    let (holder, receiver) = (tls::Identity::generate().unwrap(), tls::Identity::generate().unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let gate = Arc::new(OneVolume {
        directory: directory.to_path_buf(),
        certificate: tls::certificate(receiver.certificate_pem()).unwrap().to_vec(),
    });
    // The TLS handshake accepts any certificate, because these tests check what the gate decides.
    let tls = holder.server_config(Arc::new(|_| true)).unwrap();
    tokio::spawn(transfer::serve(listener, tls, gate, rsync(), zstd_level));
    let tls = receiver.client_config(holder.certificate_pem()).unwrap();
    Nodes {
        source: transfer::Source { address, tls },
        holder_certificate: holder.certificate_pem().to_string(),
        receiver,
    }
}

fn request(volume: &str, destination: &Path) -> transfer::Pull {
    transfer::Pull {
        rsync: rsync(),
        rsh: env!("CARGO_BIN_EXE_local-path-csi").into(),
        node: "b".into(),
        volume: volume.into(),
        destination: destination.to_path_buf(),
        bwlimit_kib: 0,
        traffic: Arc::default(),
    }
}

#[tokio::test]
async fn volume_arrives_whole_and_a_second_fetch_brings_only_the_changes() {
    let root = scratch("whole");
    let (from, to) = (root.join("from"), root.join("to"));
    fs::create_dir_all(from.join("dir/deep")).unwrap();
    fs::create_dir(&to).unwrap();
    fs::write(from.join("file"), "payload").unwrap();
    fs::write(from.join("dir/deep/big"), vec![7u8; 3 << 20]).unwrap();
    fs::set_permissions(from.join("file"), fs::Permissions::from_mode(0o640)).unwrap();
    fs::set_permissions(&from, fs::Permissions::from_mode(0o2770)).unwrap();
    symlink("file", from.join("link")).unwrap();
    fs::hard_link(from.join("file"), from.join("dir/same-file")).unwrap();

    let nodes = nodes(&from).await;
    let passes = transfer::pull(&request("pv-1", &to), &nodes.source).await.unwrap();
    assert_eq!(passes, 2, "one pass copies, the next one finds nothing left");

    assert_eq!(fs::read_to_string(to.join("file")).unwrap(), "payload");
    assert_eq!(fs::read(to.join("dir/deep/big")).unwrap(), vec![7u8; 3 << 20]);
    assert_eq!(fs::read_link(to.join("link")).unwrap(), Path::new("file"));
    let (file, same) = (fs::metadata(to.join("file")).unwrap(), fs::metadata(to.join("dir/same-file")).unwrap());
    assert_eq!(file.permissions().mode() & 0o7777, 0o640);
    assert_eq!(file.ino(), same.ino(), "hard links stay hard links");
    assert_eq!(file.mtime(), fs::metadata(from.join("file")).unwrap().mtime());
    assert_eq!(fs::metadata(&to).unwrap().permissions().mode() & 0o7777, 0o2770, "the volume directory itself");

    // The volume changes after the first copy: one file is changed, one is added, one is removed.
    fs::write(from.join("file"), "changed payload").unwrap();
    fs::write(from.join("new"), "new").unwrap();
    fs::remove_file(from.join("dir/deep/big")).unwrap();
    transfer::pull(&request("pv-1", &to), &nodes.source).await.unwrap();
    assert_eq!(fs::read_to_string(to.join("file")).unwrap(), "changed payload");
    assert_eq!(fs::read_to_string(to.join("new")).unwrap(), "new");
    assert!(!to.join("dir/deep/big").exists(), "what is gone from the volume is gone from the copy");

    // A copy that is already complete needs only one pass.
    assert_eq!(transfer::pull(&request("pv-1", &to), &nodes.source).await.unwrap(), 1);
    fs::remove_dir_all(&root).unwrap();
}

/// Returns the command that the local rsync sends to the remote side when it fetches a volume, one
/// argument per element.
fn asked_of_the_far_side(root: &Path, bwlimit_kib: u64, checksum: bool) -> Vec<String> {
    // A fake remote shell: it only writes the command that it gets to a file, one argument per
    // line, and fails.
    let (shell, asked) = (root.join("shell"), root.join("asked"));
    fs::write(&shell, format!("#!/bin/sh\nshift\nprintf '%s\\n' \"$@\" > '{}'\nexit 1\n", asked.display())).unwrap();
    fs::set_permissions(&shell, fs::Permissions::from_mode(0o755)).unwrap();
    fs::create_dir(root.join("to")).unwrap();
    let run = std::process::Command::new(rsync())
        .args(transfer::checking_options(bwlimit_kib, checksum))
        .arg("-e")
        .arg(&shell)
        .arg("source:volume/")
        .arg(root.join("to"))
        .output()
        .unwrap();
    assert!(!run.status.success(), "the far side never answered");
    fs::read_to_string(asked).unwrap().lines().map(str::to_string).collect()
}

#[test]
fn receiver_asks_the_far_side_for_nothing_but_what_the_holder_lets_through() {
    for (bwlimit_kib, checksum) in [(0, false), (1000, false), (0, true)] {
        let root = scratch(&format!("asked-{bwlimit_kib}-{checksum}"));
        let asked = asked_of_the_far_side(&root, bwlimit_kib, checksum);
        let command =
            transfer::sender_command(&asked, Path::new("/pool/volumes/pv-1/data")).unwrap_or_else(|refusal| {
                panic!("the holder would refuse what {} asks for: {asked:?}: {refusal}", rsync().display())
            });
        assert_eq!(command.last().unwrap(), "/pool/volumes/pv-1/data/");
        // `SENDER_FLAGS` allows no more flags than rsync really sends: every allowed flag widens
        // what a remote node can ask of the sender.
        let clusters = asked.iter().filter(|option| option.starts_with('-') && !option.starts_with("--"));
        let flags: String = clusters.map(|cluster| cluster[1..].split('e').next().unwrap()).collect();
        // rsync sends the flag `c` only for a copy that compares contents.
        let allowed = transfer::SENDER_FLAGS.chars().filter(|flag| checksum || *flag != 'c');
        let (mut sent, mut allowed): (Vec<char>, Vec<char>) = (flags.chars().collect(), allowed.collect());
        sent.sort_unstable();
        allowed.sort_unstable();
        assert_eq!(sent, allowed, "the short options {} sends: {asked:?}", rsync().display());
        fs::remove_dir_all(&root).unwrap();
    }
}

#[tokio::test]
async fn refusal_of_the_holder_is_what_the_receiver_reports() {
    let root = scratch("refused");
    let (from, to) = (root.join("from"), root.join("to"));
    fs::create_dir_all(&from).unwrap();
    fs::create_dir(&to).unwrap();
    fs::write(from.join("file"), "payload").unwrap();

    let nodes = nodes(&from).await;
    let error = transfer::pull(&request("pv-2", &to), &nodes.source).await.unwrap_err().to_string();
    assert_eq!(error, "volume pv-2 is not on its way to node b");
    assert_eq!(fs::read_dir(&to).unwrap().count(), 0, "nothing was copied");
    fs::remove_dir_all(&root).unwrap();
}

#[tokio::test]
async fn node_with_another_certificate_gets_nothing() {
    let root = scratch("stranger");
    let (from, to) = (root.join("from"), root.join("to"));
    fs::create_dir_all(&from).unwrap();
    fs::create_dir(&to).unwrap();
    fs::write(from.join("file"), "payload").unwrap();

    let nodes = nodes(&from).await;
    // An agent that claims to be node `b`, but has its own key and certificate.
    let stranger = tls::Identity::generate().unwrap();
    let source = transfer::Source {
        address: nodes.source.address.clone(),
        tls: stranger.client_config(&nodes.holder_certificate).unwrap(),
    };
    let error = transfer::pull(&request("pv-1", &to), &source).await.unwrap_err().to_string();
    assert_eq!(error, "node b is not the one its LocalPathNode describes");
    assert_eq!(fs::read_dir(&to).unwrap().count(), 0);
    fs::remove_dir_all(&root).unwrap();
}

#[tokio::test]
async fn holder_that_is_not_the_one_expected_is_not_talked_to() {
    let root = scratch("impostor");
    let (from, to) = (root.join("from"), root.join("to"));
    fs::create_dir_all(&from).unwrap();
    fs::create_dir(&to).unwrap();

    let nodes = nodes(&from).await;
    // The receiver expects another certificate from the node with the data.
    let other = tls::Identity::generate().unwrap();
    let source = transfer::Source {
        address: nodes.source.address.clone(),
        tls: nodes.receiver.client_config(other.certificate_pem()).unwrap(),
    };
    let error = transfer::pull(&request("pv-1", &to), &source).await.unwrap_err().to_string();
    assert!(error.contains("is not the agent its LocalPathNode describes"), "{error}");
    fs::remove_dir_all(&root).unwrap();
}

/// Returns 8 MiB of repeating text.
fn text() -> Vec<u8> {
    b"the quick brown fox jumps over the lazy dog\n".repeat((8 << 20) / 44)
}

#[tokio::test]
async fn data_that_repeats_crosses_the_network_compressed() {
    let root = scratch("compressed");
    let (from, to) = (root.join("from"), root.join("to"));
    fs::create_dir_all(&from).unwrap();
    fs::create_dir(&to).unwrap();
    fs::write(from.join("text"), text()).unwrap();

    let nodes = nodes_compressing(&from, Some(1)).await;
    let request = request("pv-1", &to);
    transfer::pull(&request, &nodes.source).await.unwrap();
    assert!(fs::read(to.join("text")).unwrap() == text(), "the file differs");

    let (uncompressed, compressed) = request.traffic.totals();
    let size = text().len() as u64;
    assert!(uncompressed >= size, "rsync sent the whole file: {uncompressed} of {size}");
    assert!(uncompressed < size + (1 << 20), "and little besides it: {uncompressed} of {size}");
    assert!(compressed > 0 && compressed * 10 < uncompressed, "{compressed} of {uncompressed}");
    fs::remove_dir_all(&root).unwrap();
}

#[tokio::test]
async fn holder_told_not_to_compress_sends_the_data_as_it_is() {
    let root = scratch("plain");
    let (from, to) = (root.join("from"), root.join("to"));
    fs::create_dir_all(&from).unwrap();
    fs::create_dir(&to).unwrap();
    fs::write(from.join("text"), text()).unwrap();

    let nodes = nodes_compressing(&from, None).await;
    let request = request("pv-1", &to);
    transfer::pull(&request, &nodes.source).await.unwrap();
    assert!(fs::read(to.join("text")).unwrap() == text(), "the file differs");

    let (uncompressed, compressed) = request.traffic.totals();
    assert!(uncompressed >= text().len() as u64, "rsync sent the whole file: {uncompressed}");
    assert_eq!(compressed, uncompressed, "what crossed the network is what rsync sent");
    fs::remove_dir_all(&root).unwrap();
}

/// A gate that serves `directory` to any node and counts the requests.
struct Counting {
    directory: PathBuf,
    asked: std::sync::atomic::AtomicU32,
}

impl transfer::Gate for Counting {
    type Refusal = String;

    async fn admit(&self, _node: &str, _certificate: &[u8], _volume: &str) -> Result<PathBuf, String> {
        self.asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(self.directory.clone())
    }
}

#[tokio::test]
async fn stranger_is_turned_away_in_the_handshake_before_anything_is_done_for_it() {
    let root = scratch("handshake");
    let (from, to) = (root.join("from"), root.join("to"));
    fs::create_dir_all(&from).unwrap();
    fs::create_dir(&to).unwrap();
    fs::write(from.join("file"), "payload").unwrap();

    let (holder, receiver, stranger) =
        (tls::Identity::generate().unwrap(), tls::Identity::generate().unwrap(), tls::Identity::generate().unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let gate = Arc::new(Counting { directory: from.clone(), asked: Default::default() });
    // The cluster knows one agent besides the holder: the receiver.
    let known = tls::certificate(receiver.certificate_pem()).unwrap().to_vec();
    let tls = holder.server_config(Arc::new(move |certificate| certificate == known.as_slice())).unwrap();
    tokio::spawn(transfer::serve(listener, tls, gate.clone(), rsync(), Some(1)));
    let asked = || gate.asked.load(std::sync::atomic::Ordering::SeqCst);

    let source =
        transfer::Source { address: address.clone(), tls: stranger.client_config(holder.certificate_pem()).unwrap() };
    let error = transfer::pull(&request("pv-1", &to), &source).await.unwrap_err().to_string();
    assert!(error.contains(&address), "the failure is one of the connection: {error}");
    assert_eq!(fs::read_dir(&to).unwrap().count(), 0, "nothing was copied");

    // An agent that the cluster knows passes the handshake and reaches the gate, once for every
    // pass.
    let source = transfer::Source { address, tls: receiver.client_config(holder.certificate_pem()).unwrap() };
    let passes = transfer::pull(&request("pv-1", &to), &source).await.unwrap();
    assert_eq!(fs::read_to_string(to.join("file")).unwrap(), "payload");
    assert_eq!(asked(), passes, "the gate was asked by the known agent only");
    fs::remove_dir_all(&root).unwrap();
}

/// Returns the pids of the senders that this process has started for `directory`: its child
/// processes whose command line contains `--sender` and the directory.
fn senders_of(directory: &Path) -> Vec<u32> {
    let mine = std::process::id().to_string();
    let mut found = Vec::new();
    for entry in fs::read_dir("/proc").unwrap().flatten() {
        let Some(pid) = entry.file_name().to_str().and_then(|name| name.parse::<u32>().ok()) else { continue };
        let stat = fs::read_to_string(entry.path().join("stat")).unwrap_or_default();
        // pid (comm) state ppid ...
        let parent = stat.rsplit_once(") ").and_then(|(_, rest)| rest.split(' ').nth(1).map(str::to_string));
        let command = fs::read(entry.path().join("cmdline")).unwrap_or_default();
        let command = String::from_utf8_lossy(&command).replace('\0', " ");
        if parent.as_deref() == Some(mine.as_str())
            && command.contains("--sender")
            && command.contains(directory.to_str().unwrap())
        {
            found.push(pid);
        }
    }
    found
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sender_does_not_outlive_the_node_it_was_sending_to() {
    let root = scratch("gone");
    let (from, to) = (root.join("from"), root.join("to"));
    fs::create_dir(&from).unwrap();
    fs::create_dir(&to).unwrap();
    // The data is random, so compression does not shrink it. With the bandwidth limit below, the
    // copy is slow enough for the test to interrupt it in the middle.
    let mut blob = vec![0u8; 48 << 20];
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    for chunk in blob.chunks_mut(8) {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        chunk.copy_from_slice(&state.to_le_bytes()[..chunk.len()]);
    }
    fs::write(from.join("blob"), &blob).unwrap();

    // The connection goes through a relay. The relay can imitate a node whose agent was killed: it
    // closes its side of the connection, and after that it neither accepts nor refuses what is
    // still sent to it, as when the pod and its address no longer exist.
    let nodes = nodes(&from).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let through = listener.local_addr().unwrap().to_string();
    let holder = nodes.source.address.clone();
    let killed = Arc::new(tokio::sync::Notify::new());
    let relay = tokio::spawn({
        let killed = killed.clone();
        async move {
            use tokio::io::AsyncWriteExt;
            let (mut near, _) = listener.accept().await.unwrap();
            let mut far = tokio::net::TcpStream::connect(holder).await.unwrap();
            tokio::select! {
                _ = tokio::io::copy_bidirectional(&mut near, &mut far) => {}
                _ = killed.notified() => {}
            }
            drop(near);
            let _ = far.shutdown().await;
            std::future::pending::<()>().await;
        }
    });
    let slow = transfer::Pull { bwlimit_kib: 1024, ..request("pv-1", &to) };
    let traffic = slow.traffic.clone();
    let source = transfer::Source { address: through, tls: nodes.source.tls.clone() };
    let copy = tokio::spawn(async move { transfer::pull(&slow, &source).await });
    for _ in 0..200 {
        if traffic.totals().0 > 2 << 20 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(traffic.totals().0 > 2 << 20, "the copy never got under way");
    assert_eq!(senders_of(&from).len(), 1, "the node with the data runs a sender for the copy");

    killed.notify_one();
    // The sender has to exit. The file may be replaced or removed now, and as long as the sender
    // has the old file open, that file stays on the disk and is charged to the volume.
    let mut left = senders_of(&from);
    for _ in 0..150 {
        if left.is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        left = senders_of(&from);
    }
    assert!(left.is_empty(), "the node it was sending to is long gone and the sender is still there: {left:?}");
    assert!(copy.await.unwrap().is_err(), "the copy fails on the node that was fetching");
    relay.abort();
    let _ = fs::remove_dir_all(&root);
}

/// Returns the pids of the processes that still run for the copy into `directory`: the rsync that
/// fetches, the receiver process that it forks (the command lines of both contain the directory),
/// and the processes that these two started, that is the remote shell. A process that has exited
/// and waits to be collected (a zombie) is not counted.
fn fetching_into(directory: &Path) -> Vec<u32> {
    let mut running = Vec::new();
    for entry in fs::read_dir("/proc").unwrap().flatten() {
        let Some(pid) = entry.file_name().to_str().and_then(|name| name.parse::<u32>().ok()) else { continue };
        let stat = fs::read_to_string(entry.path().join("stat")).unwrap_or_default();
        // pid (comm) state ppid ...
        let Some((_, rest)) = stat.rsplit_once(") ") else { continue };
        let mut fields = rest.split(' ');
        let (state, parent) = (fields.next().unwrap_or_default(), fields.next().unwrap_or_default());
        let command = fs::read(entry.path().join("cmdline")).unwrap_or_default();
        let command = String::from_utf8_lossy(&command).replace('\0', " ");
        if state != "Z" {
            running.push((pid, parent.parse::<u32>().unwrap_or_default(), command));
        }
    }
    let names = |command: &str| command.contains(directory.to_str().unwrap());
    let fetching: Vec<u32> = running.iter().filter(|(_, _, command)| names(command)).map(|(pid, ..)| *pid).collect();
    let started = running.iter().filter(|(pid, parent, _)| fetching.contains(parent) && !fetching.contains(pid));
    fetching.iter().copied().chain(started.map(|(pid, ..)| *pid)).collect()
}

/// Returns those of `processes` that still run. A process that does not exist any more, or that has
/// exited and waits to be collected, does not count.
fn still_running(processes: &[u32]) -> Vec<u32> {
    let runs = |pid: &&u32| {
        let stat = fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
        stat.rsplit_once(") ").is_some_and(|(_, rest)| !rest.starts_with('Z'))
    };
    processes.iter().filter(runs).copied().collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copy_that_is_given_up_leaves_nothing_running() {
    let root = scratch("given-up");
    let (from, to) = (root.join("from"), root.join("to"));
    fs::create_dir(&from).unwrap();
    fs::create_dir(&to).unwrap();
    // The data is random, so compression does not shrink it. With the bandwidth limit below, the
    // copy is slow enough for the test to interrupt it in the middle.
    let mut blob = vec![0u8; 48 << 20];
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    for chunk in blob.chunks_mut(8) {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        chunk.copy_from_slice(&state.to_le_bytes()[..chunk.len()]);
    }
    fs::write(from.join("blob"), &blob).unwrap();

    let nodes = nodes(&from).await;
    let slow = transfer::Pull { bwlimit_kib: 1024, ..request("pv-1", &to) };
    let traffic = slow.traffic.clone();
    let source = nodes.source.clone();
    let copy = tokio::spawn(async move { transfer::pull(&slow, &source).await });
    for _ in 0..200 {
        if traffic.totals().0 > 2 << 20 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(traffic.totals().0 > 2 << 20, "the copy never got under way");
    let processes = fetching_into(&to);
    assert!(processes.len() >= 3, "rsync, its receiver and its remote shell carry the copy: {processes:?}");

    // The agent does the same when the volume is no longer being moved to its node: it drops the
    // copy.
    copy.abort();
    let _ = copy.await;
    // If nobody stopped the receiver, it would keep writing until the node with the data gives the
    // copy up, five seconds later. During that time the directory of the copy could not be removed
    // for good.
    let given_up = std::time::Instant::now();
    let mut left = still_running(&processes);
    while !left.is_empty() && given_up.elapsed() < std::time::Duration::from_secs(3) {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        left = still_running(&processes);
    }
    assert!(left.is_empty(), "the copy was given up and its processes run on: {left:?}");
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn warm_passes_copy_the_volume_and_ask_nothing_of_the_last_one() {
    let root = scratch("warm");
    let (from, to) = (root.join("from"), root.join("to"));
    fs::create_dir_all(from.join("dir")).unwrap();
    fs::create_dir(&to).unwrap();
    fs::write(from.join("file"), "payload").unwrap();
    fs::write(from.join("dir/other"), "other").unwrap();

    let nodes = nodes(&from).await;
    transfer::warm(&request("pv-1", &to), &nodes.source, &transfer::Purpose::default(), 2).await.unwrap();
    assert_eq!(fs::read_to_string(to.join("file")).unwrap(), "payload");
    assert_eq!(fs::read_to_string(to.join("dir/other")).unwrap(), "other");

    // The final copy brings what changed after the warm passes. It takes two passes: one that
    // copies and one that finds nothing left.
    fs::write(from.join("file"), "changed payload").unwrap();
    assert_eq!(transfer::pull(&request("pv-1", &to), &nodes.source).await.unwrap(), 2);
    assert_eq!(fs::read_to_string(to.join("file")).unwrap(), "changed payload");
    fs::remove_dir_all(&root).unwrap();
}

#[tokio::test]
async fn final_copy_that_checks_contents_finds_a_file_changed_behind_its_time() {
    let root = scratch("checksum");
    let (from, to) = (root.join("from"), root.join("to"));
    fs::create_dir_all(&from).unwrap();
    fs::create_dir(&to).unwrap();
    fs::write(from.join("mapped"), "aaaa").unwrap();
    let nodes = nodes(&from).await;
    transfer::pull(&request("pv-1", &to), &nodes.source).await.unwrap();

    // A write through a memory mapping looks like this until the page is written back: the size and
    // the modification time are the same, and the contents differ.
    let modified = fs::metadata(from.join("mapped")).unwrap().modified().unwrap();
    fs::write(from.join("mapped"), "bbbb").unwrap();
    fs::File::options().write(true).open(from.join("mapped")).unwrap().set_modified(modified).unwrap();

    assert_eq!(
        transfer::pull(&request("pv-1", &to), &nodes.source).await.unwrap(),
        1,
        "size and time say nothing changed"
    );
    assert_eq!(fs::read_to_string(to.join("mapped")).unwrap(), "aaaa", "and the copy differs from the volume");

    let checking = transfer::Purpose { operation: None, checksum: true };
    assert_eq!(transfer::finish(&request("pv-1", &to), &nodes.source, &checking).await.unwrap(), 2);
    assert_eq!(fs::read_to_string(to.join("mapped")).unwrap(), "bbbb");
    fs::remove_dir_all(&root).unwrap();
}

/// A gate that serves `directory` and records the operation that each request named.
struct ByOperation {
    directory: PathBuf,
    named: std::sync::Mutex<Vec<Option<String>>>,
}

impl transfer::Gate for ByOperation {
    type Refusal = String;

    async fn admit(&self, _node: &str, _certificate: &[u8], _volume: &str) -> Result<PathBuf, String> {
        self.named.lock().unwrap().push(None);
        Ok(self.directory.clone())
    }

    async fn admit_operation(
        &self,
        _node: &str,
        _certificate: &[u8],
        _volume: &str,
        operation: &str,
    ) -> Result<PathBuf, String> {
        self.named.lock().unwrap().push(Some(operation.to_string()));
        Ok(self.directory.clone())
    }
}

#[tokio::test]
async fn holder_is_told_the_operation_a_copy_is_made_for() {
    let root = scratch("operation");
    let (from, to) = (root.join("from"), root.join("to"));
    fs::create_dir_all(&from).unwrap();
    fs::create_dir(&to).unwrap();
    fs::write(from.join("file"), "payload").unwrap();

    let (holder, receiver) = (tls::Identity::generate().unwrap(), tls::Identity::generate().unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let gate = Arc::new(ByOperation { directory: from.clone(), named: Default::default() });
    let tls = holder.server_config(Arc::new(|_| true)).unwrap();
    tokio::spawn(transfer::serve(listener, tls, gate.clone(), rsync(), None));
    let source = transfer::Source { address, tls: receiver.client_config(holder.certificate_pem()).unwrap() };

    let copy = transfer::Purpose { operation: Some("pv-1-copy".into()), checksum: false };
    transfer::warm(&request("pv-1", &to), &source, &copy, 1).await.unwrap();
    let sync = transfer::Purpose { operation: Some("pv-1-sync-3".into()), checksum: false };
    transfer::finish(&request("pv-1", &to), &source, &sync).await.unwrap();
    transfer::pull(&request("pv-1", &to), &source).await.unwrap();
    assert_eq!(
        *gate.named.lock().unwrap(),
        [Some("pv-1-copy".to_string()), Some("pv-1-sync-3".to_string()), None],
        "a copy without an operation goes by the volume alone"
    );
    fs::remove_dir_all(&root).unwrap();
}
