//! Tests of the stream of blocks: one agent sends the blocks of a volume to another agent over TLS.
//! Plain files stand in for the block devices. What a thin pool does on both nodes is tested in
//! `tests/thin_lvm.rs`.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use local_path_csi as app;

use app::blocks::{self, Change, Range};
use app::tls;
use app::transfer;
use tokio::net::TcpListener;

const MIB: u64 = 1 << 20;
const SIZE: u64 = 9 * MIB;

fn scratch(name: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!("local-path-csi-block-stream-{}-{name}", std::process::id()));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).unwrap();
    path
}

/// Returns `length` bytes that differ from offset to offset and depend on `seed`.
fn noise(seed: u64, length: u64) -> Vec<u8> {
    (0..length).map(|i| ((i + seed).wrapping_mul(2654435761) >> 9) as u8).collect()
}

/// A gate that serves the file `device` as the blocks of volume `pv-1` to node `b`:
///
/// - To a node that has no copy yet, it sends everything and names the snapshot `token-1`.
/// - To a node whose copy is the snapshot `token-1`, it sends `changes` and names the snapshot
///   `token-2`.
/// - For a comparison with the snapshot `token-2`, it sends everything again.
struct OneDevice {
    device: PathBuf,
    changes: Vec<Change>,
    /// The number of streams that have ended and whose `after` callback has run.
    rested: Arc<AtomicU32>,
}

impl transfer::Gate for OneDevice {
    type Refusal = String;

    async fn admit(&self, _node: &str, _certificate: &[u8], volume: &str) -> Result<PathBuf, String> {
        Err(format!("volume {volume} is not given out as files"))
    }

    async fn admit_blocks(
        &self,
        node: &str,
        _certificate: &[u8],
        volume: &str,
        operation: &str,
        asked: &blocks::Asked,
    ) -> Result<transfer::Outgoing, String> {
        if (node, volume, operation) != ("b", "pv-1", "pv-1-sync-1") {
            return Err(format!("volume {volume} is not on its way to node {node}"));
        }
        let whole = vec![Change::Write(Range { offset: 0, length: SIZE })];
        let (token, base, changes) = match asked.have.as_deref() {
            // A comparison covers everything that the snapshot contains, and it creates no new
            // snapshot.
            Some("token-2") if asked.compare => ("token-2", Some("token-2"), whole),
            Some(other) if asked.compare => return Err(format!("volume {volume} has no snapshot {other}")),
            None if asked.compare => return Err(format!("volume {volume}: a comparison names its snapshot")),
            Some("token-1") => ("token-2", Some("token-1"), self.changes.clone()),
            _ => ("token-1", None, whole),
        };
        let described = blocks::Described { token: token.into(), base: base.map(str::to_string), size_bytes: SIZE };
        let rested = self.rested.clone();
        Ok(transfer::Outgoing {
            pass: blocks::Pass { described, device: self.device.clone(), changes },
            after: Box::new(move || {
                rested.fetch_add(1, Ordering::SeqCst);
            }),
        })
    }
}

struct Nodes {
    source: transfer::Source,
    rested: Arc<AtomicU32>,
}

/// Starts the agent of the node with the data. It compresses the stream at `zstd_level`.
async fn nodes(device: &Path, changes: Vec<Change>, zstd_level: Option<i32>) -> Nodes {
    let (holder, receiver) = (tls::Identity::generate().unwrap(), tls::Identity::generate().unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let rested = Arc::new(AtomicU32::new(0));
    let gate = Arc::new(OneDevice { device: device.to_path_buf(), changes, rested: rested.clone() });
    let tls = holder.server_config(Arc::new(|_| true)).unwrap();
    // A stream of blocks runs no rsync, so the name of the rsync binary is not used.
    tokio::spawn(transfer::serve(listener, tls, gate, "rsync".into(), zstd_level));
    let tls = receiver.client_config(holder.certificate_pem()).unwrap();
    Nodes { source: transfer::Source { address, tls }, rested }
}

fn asking(volume: &str, have: Option<&str>, compare: bool) -> transfer::Blocks {
    transfer::Blocks {
        node: "b".into(),
        volume: volume.into(),
        operation: "pv-1-sync-1".into(),
        asked: blocks::Asked { have: have.map(str::to_string), compare, limit_kib: 0 },
        traffic: Arc::default(),
    }
}

/// Fetches the stream that the node with the data sends and applies it to the file `copy`. Returns
/// the description of the stream and what was received.
async fn fetch(
    nodes: &Nodes,
    asking: &transfer::Blocks,
    copy: &Path,
) -> Result<(blocks::Described, blocks::Received), transfer::PullError> {
    let stream = transfer::ask_blocks(asking, &nodes.source).await?;
    let described = stream.described.clone();
    let (copy, size, compare) = (copy.to_path_buf(), described.size_bytes, asking.asked.compare);
    let received = stream
        .read(move |from| {
            let mut from = from;
            let device = blocks::open(&copy, !compare)?;
            // The copy is a plain file, so its whole range counts as mapped.
            let mapped = [Range { offset: 0, length: size }];
            blocks::receive(&mut from, &device, size, compare.then_some(mapped.as_slice()))
        })
        .await?;
    Ok((described, received))
}

/// Waits until `count` streams have ended on the node with the data. Panics after 5 seconds.
async fn rested(nodes: &Nodes, count: u32) {
    for _ in 0..500 {
        if nodes.rested.load(Ordering::SeqCst) == count {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("{} streams are over, not {count}", nodes.rested.load(Ordering::SeqCst));
}

async fn travels(zstd_level: Option<i32>) {
    let root = scratch(&format!("travels-{zstd_level:?}"));
    let (from, to) = (root.join("from"), root.join("to"));
    let mut data = noise(1, SIZE);
    fs::write(&from, &data).unwrap();
    fs::write(&to, vec![0u8; SIZE as usize]).unwrap();
    // The changes of the volume after its first snapshot: two ranges are written, one is discarded.
    let changed = [Range { offset: MIB, length: 2 * MIB }, Range { offset: 7 * MIB + 4096, length: 8192 }];
    let gone = Range { offset: 4 * MIB, length: MIB };
    let changes = vec![Change::Write(changed[0]), Change::Discard(gone), Change::Write(changed[1])];
    let nodes = nodes(&from, changes, zstd_level).await;

    // A node that has no copy gets the whole volume.
    let asked = asking("pv-1", None, false);
    let (described, received) = fetch(&nodes, &asked, &to).await.unwrap();
    assert_eq!((described.token.as_str(), described.base.as_deref(), described.size_bytes), ("token-1", None, SIZE));
    assert_eq!((received.written_bytes, received.discarded_bytes), (SIZE, 0));
    assert_eq!(fs::read(&to).unwrap(), data, "the copy is the volume");
    rested(&nodes, 1).await;
    let (uncompressed, compressed) = asked.traffic.totals();
    assert!(uncompressed > SIZE, "the blocks and what frames them: {uncompressed}");
    match zstd_level {
        Some(_) => assert_ne!(compressed, uncompressed),
        None => assert_eq!(compressed, uncompressed),
    }

    // The volume changes. A node that has the first snapshot gets only the changes since it.
    for range in &changed {
        let (start, end) = (range.offset as usize, range.end() as usize);
        data[start..end].copy_from_slice(&noise(2, range.length));
    }
    data[gone.offset as usize..gone.end() as usize].fill(0);
    fs::write(&from, &data).unwrap();
    let (described, received) = fetch(&nodes, &asking("pv-1", Some("token-1"), false), &to).await.unwrap();
    assert_eq!((described.token.as_str(), described.base.as_deref()), ("token-2", Some("token-1")));
    assert_eq!((received.written_bytes, received.discarded_bytes), (2 * MIB + 8192, MIB));
    assert_eq!(fs::read(&to).unwrap(), data, "the copy is the volume again");
    rested(&nodes, 2).await;

    // The comparison reads the volume and the copy. Only hashes cross the network.
    let asked = asking("pv-1", Some("token-2"), true);
    let (described, received) = fetch(&nodes, &asked, &to).await.unwrap();
    assert_eq!((described.token.as_str(), described.base.as_deref()), ("token-2", Some("token-2")));
    assert_eq!((received.written_bytes, received.compared_bytes), (0, SIZE));
    assert!(asked.traffic.totals().0 < MIB, "{:?}", asked.traffic.totals());
    rested(&nodes, 3).await;

    // One byte of the copy differs from the volume. The comparison fails.
    let mut spoiled = data.clone();
    spoiled[5 * MIB as usize + 17] ^= 1;
    fs::write(&to, &spoiled).unwrap();
    let error = fetch(&nodes, &asking("pv-1", Some("token-2"), true), &to).await.unwrap_err();
    let transfer::PullError::Blocks(error) = error else { panic!("{error}") };
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData, "{error}");
    assert_eq!(fs::read(&to).unwrap(), spoiled, "a comparison writes nothing");
    // Nobody tells the node with the data about the failure. Its stream ends and `after` runs
    // anyway.
    rested(&nodes, 4).await;
    fs::remove_dir_all(&root).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn blocks_of_a_volume_travel_packed() {
    travels(Some(1)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn blocks_of_a_volume_travel_as_they_are() {
    travels(None).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn refusal_of_the_node_with_the_data_is_told_in_its_words() {
    let root = scratch("refusal");
    let from = root.join("from");
    fs::write(&from, noise(1, SIZE)).unwrap();
    let nodes = nodes(&from, Vec::new(), Some(1)).await;
    let Err(error) = transfer::ask_blocks(&asking("pv-2", None, false), &nodes.source).await else {
        panic!("a volume nobody sent here was given out")
    };
    assert!(matches!(error, transfer::PullError::Refused(_)), "{error}");
    assert_eq!(error.to_string(), "volume pv-2 is not on its way to node b");
    assert_eq!(nodes.rested.load(Ordering::SeqCst), 0, "nothing was made, and nothing is to be put away");
    fs::remove_dir_all(&root).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn node_that_stops_reading_lets_the_node_with_the_data_rest() {
    let root = scratch("cut");
    let from = root.join("from");
    fs::write(&from, noise(1, SIZE)).unwrap();
    // No compression: the noise compresses to almost nothing, and the node with the data would send
    // all of it before anybody reads.
    let nodes = nodes(&from, Vec::new(), None).await;
    let stream = transfer::ask_blocks(&asking("pv-1", None, false), &nodes.source).await.unwrap();
    let cut = stream
        .read(|from| {
            // The receiver fails after the first megabyte, as it does when its disk is full or when
            // it is restarted.
            let mut first = vec![0u8; MIB as usize];
            from.read_exact(&mut first)?;
            Err::<(), _>(std::io::Error::other("no room on the device"))
        })
        .await;
    let Err(transfer::PullError::Blocks(error)) = cut else { panic!("the stream was read to its end") };
    assert!(error.to_string().contains("no room on the device"), "{error}");
    rested(&nodes, 1).await;
    fs::remove_dir_all(&root).unwrap();
}

/// The size of a volume that needs more than one chunk. One chunk carries 64 MiB.
const LARGE: u64 = 200 * MIB;

/// A gate that serves the file `device` as the blocks of volume `pv-1` to node `b`, as one stream
/// or in parts. It always serves the whole volume, to write it or to compare it.
struct InParts {
    device: PathBuf,
    /// The number of passes that have ended and whose `after` callback has run.
    rested: Arc<AtomicU32>,
}

impl transfer::Gate for InParts {
    type Refusal = String;

    async fn admit(&self, _node: &str, _certificate: &[u8], volume: &str) -> Result<PathBuf, String> {
        Err(format!("volume {volume} is not given out as files"))
    }

    async fn admit_blocks(
        &self,
        node: &str,
        _certificate: &[u8],
        volume: &str,
        operation: &str,
        asked: &blocks::Asked,
    ) -> Result<transfer::Outgoing, String> {
        if (node, volume, operation) != ("b", "pv-1", "pv-1-sync-1") {
            return Err(format!("volume {volume} is not on its way to node {node}"));
        }
        let base = asked.compare.then(|| "token-1".to_string());
        let described = blocks::Described { token: "token-1".into(), base, size_bytes: LARGE };
        let changes = vec![Change::Write(Range { offset: 0, length: LARGE })];
        let rested = self.rested.clone();
        Ok(transfer::Outgoing {
            pass: blocks::Pass { described, device: self.device.clone(), changes },
            after: Box::new(move || {
                rested.fetch_add(1, Ordering::SeqCst);
            }),
        })
    }

    async fn admit_part(&self, node: &str, _certificate: &[u8], volume: &str, operation: &str) -> Result<(), String> {
        match (node, volume, operation) == ("b", "pv-1", "pv-1-sync-1") {
            true => Ok(()),
            false => Err(format!("volume {volume} is not on its way to node {node}")),
        }
    }
}

/// Starts an agent that serves `device` in parts. It compresses the stream at `zstd_level`.
async fn planning_nodes(device: &Path, zstd_level: Option<i32>) -> Nodes {
    let (holder, receiver) = (tls::Identity::generate().unwrap(), tls::Identity::generate().unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let rested = Arc::new(AtomicU32::new(0));
    let gate = Arc::new(InParts { device: device.to_path_buf(), rested: rested.clone() });
    let tls = holder.server_config(Arc::new(|_| true)).unwrap();
    tokio::spawn(transfer::serve(listener, tls, gate, "rsync".into(), zstd_level));
    let tls = receiver.client_config(holder.certificate_pem()).unwrap();
    Nodes { source: transfer::Source { address, tls }, rested }
}

/// Fetches all parts of `pass` at the same time and applies them to the file `copy`. Returns, for
/// each part, what was received and the chunks that the part brought.
async fn take(
    pass: &transfer::Pass,
    copy: &Path,
    compare: bool,
) -> Result<Vec<(blocks::Received, Vec<Range>)>, transfer::PullError> {
    let device = Arc::new(blocks::open(copy, !compare).unwrap());
    let size = pass.described.size_bytes;
    let parts = (0..pass.parts).map(|_| {
        let device = device.clone();
        async move {
            let part = pass.part().await?;
            part.read(move |from| {
                let mut from = from;
                let mapped = [Range { offset: 0, length: size }];
                blocks::receive_part(&mut from, &device, size, compare.then_some(mapped.as_slice()))
            })
            .await
        }
    });
    futures_util::future::try_join_all(parts).await
}

async fn travels_in_parts(zstd_level: Option<i32>) {
    let root = scratch(&format!("parts-{zstd_level:?}"));
    let (from, to) = (root.join("from"), root.join("to"));
    fs::write(&from, noise(1, LARGE)).unwrap();
    fs::write(&to, noise(2, LARGE)).unwrap();
    let nodes = planning_nodes(&from, zstd_level).await;

    // 200 MiB are four chunks. A node that asks for 16 parts gets 4: more parts would have no chunk
    // to carry.
    let traffic: Arc<app::compression::Traffic> = Arc::default();
    let whole = transfer::Blocks { traffic: traffic.clone(), ..asking("pv-1", None, false) };
    let pass = transfer::plan_blocks(&whole, 16, &nodes.source).await.unwrap();
    assert_eq!(pass.parts, 4);
    assert_eq!((pass.described.token.as_str(), pass.described.size_bytes), ("token-1", LARGE));
    let taken = take(&pass, &to, false).await.unwrap();
    let chunks: Vec<Range> = taken.iter().flat_map(|(_, chunks)| chunks.clone()).collect();
    assert_eq!(chunks.len(), 4);
    assert!(blocks::covers(&chunks, LARGE), "{chunks:?}");
    assert_eq!(taken.iter().map(|(received, _)| received.written_bytes).sum::<u64>(), LARGE);
    assert!(fs::read(&to).unwrap() == fs::read(&from).unwrap(), "the copy is not the volume");
    // The traffic counter of the volume includes the bytes of the parts.
    let (uncompressed, _) = traffic.totals();
    assert!(uncompressed >= LARGE, "{uncompressed} bytes were counted");
    // The node with the data keeps the snapshot as long as the receiver holds the planned pass.
    assert_eq!(nodes.rested.load(Ordering::SeqCst), 0);
    drop(pass);
    rested(&nodes, 1).await;

    // A comparison works in parts in the same way, and no data of the volume crosses the network.
    let traffic: Arc<app::compression::Traffic> = Arc::default();
    let comparing = transfer::Blocks { traffic: traffic.clone(), ..asking("pv-1", Some("token-1"), true) };
    let pass = transfer::plan_blocks(&comparing, 2, &nodes.source).await.unwrap();
    assert_eq!(pass.parts, 2);
    let taken = take(&pass, &to, true).await.unwrap();
    let chunks: Vec<Range> = taken.iter().flat_map(|(_, chunks)| chunks.clone()).collect();
    assert!(blocks::covers(&chunks, LARGE), "{chunks:?}");
    assert_eq!(taken.iter().map(|(received, _)| received.compared_bytes).sum::<u64>(), LARGE);
    assert!(traffic.totals().0 < MIB, "{:?}", traffic.totals());
    drop(pass);
    rested(&nodes, 2).await;

    // The copy differs from the volume in one byte of the last chunk. The comparison fails.
    let mut differs = fs::read(&to).unwrap();
    differs[(LARGE - 5) as usize] ^= 1;
    fs::write(&to, differs).unwrap();
    let pass = transfer::plan_blocks(&comparing, 2, &nodes.source).await.unwrap();
    let Err(transfer::PullError::Blocks(error)) = take(&pass, &to, true).await else {
        panic!("a copy that differs was taken for the volume")
    };
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData, "{error}");
    drop(pass);
    rested(&nodes, 3).await;
    fs::remove_dir_all(&root).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn pass_over_the_blocks_of_a_volume_travels_in_parts_packed() {
    travels_in_parts(Some(1)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn pass_over_the_blocks_of_a_volume_travels_in_parts_as_it_is() {
    travels_in_parts(None).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn plan_that_is_given_up_ends_its_parts_and_lets_the_node_with_the_data_rest() {
    let root = scratch("given-up");
    let from = root.join("from");
    fs::write(&from, noise(1, LARGE)).unwrap();
    // No compression: the noise compresses to almost nothing, and the node with the data would send
    // all of it before anybody reads.
    let nodes = planning_nodes(&from, None).await;
    let pass = transfer::plan_blocks(&asking("pv-1", None, false), 2, &nodes.source).await.unwrap();
    // Nobody reads this part. The node with the data sends a megabyte or two and then waits.
    let part = pass.part().await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert_eq!(nodes.rested.load(Ordering::SeqCst), 0, "the pass is not over while its plan is held");
    // The receiver drops the pass, as it does when it fails or is stopped.
    drop(pass);
    rested(&nodes, 1).await;
    // The rest of the part is not a complete part: it was cut off when the pass ended.
    let cut = part
        .read(|from| {
            let mut all = Vec::new();
            std::io::Read::read_to_end(from, &mut all).map(|_| all.len() as u64)
        })
        .await;
    match cut {
        Ok(read) => assert!(read < LARGE, "the whole of the volume was sent to nobody"),
        Err(error) => assert!(matches!(error, transfer::PullError::Blocks(_)), "{error}"),
    }
    fs::remove_dir_all(&root).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn pass_is_planned_and_given_out_only_by_who_may() {
    let root = scratch("who-may");
    let from = root.join("from");
    fs::write(&from, noise(1, SIZE)).unwrap();

    // `pv-2` is not being moved to node `b`. No pass is planned, so there is nothing to clean up.
    let planning = planning_nodes(&from, Some(1)).await;
    let Err(error) = transfer::plan_blocks(&asking("pv-2", None, false), 2, &planning.source).await else {
        panic!("a pass over a volume nobody sent here was planned")
    };
    assert!(matches!(error, transfer::PullError::Refused(_)), "{error}");
    assert_eq!(error.to_string(), "volume pv-2 is not on its way to node b");
    assert_eq!(planning.rested.load(Ordering::SeqCst), 0);

    // `OneDevice` does not implement `admit_part`. It plans a pass, because it serves blocks, but
    // it refuses every part.
    let nodes = nodes(&from, Vec::new(), Some(1)).await;
    let pass = transfer::plan_blocks(&asking("pv-1", None, false), 2, &nodes.source).await.unwrap();
    let Err(error) = pass.part().await else { panic!("a part was given out by a gate that gives none") };
    assert!(matches!(error, transfer::PullError::Refused(_)), "{error}");
    assert_eq!(error.to_string(), "volume pv-1 is not given out in parts");
    drop(pass);
    rested(&nodes, 1).await;
    fs::remove_dir_all(&root).unwrap();
}
