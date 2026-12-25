//! Transfer of the data of a volume from one node to another.
//!
//! Terms of this file:
//!
//! - The source node is the node that has the data. The receiving node makes the copy.
//! - A pass is one run over the whole volume. It transfers what the copy does not have yet.
//! - A part is one of several streams that together transfer one pass at the same time.
//!
//! The receiving node runs `rsync`. The source node runs `rsync --server --sender`. The two
//! rsync processes do not use a remote shell. They talk through a TLS connection between the
//! agents of the two nodes:
//!
//! ```text
//! receiving node                                         source node
//! rsync -e "local-path-csi rsh" ── unix socket ── agent ══ TLS ══ agent ── rsync --server --sender
//! ```
//!
//! rsync starts `local-path-csi rsh` as its "remote shell". This command only connects its
//! standard input and output to a socket of the agent on the same node. The TLS keys never
//! leave the agents.
//!
//! The agents compress the data of the volume on the connection when the source node is
//! configured to compress and the receiving agent can decompress. See [`crate::compression`].
//!
//! A volume that is a block device is not copied as files. The source node sends the blocks
//! that the copy does not have through the same kind of connection, and rsync runs on neither
//! node. [`crate::blocks`] describes the format of this stream. This file has the code of its
//! two ends.
//!
//! The serving side does not trust the request. The TLS certificate tells which node asks.
//! The [`Gate`] decides what the node gets. The agent replaces the path in the request with
//! the path that the gate returns.

use std::collections::HashMap;
use std::ffi::OsString;
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rustix::fs::OFlags;
use rustix::process::{Pid, Signal};
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ServerConfig};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::Command;
use tokio::runtime::Handle;
use tokio_rustls::{TlsAcceptor, TlsConnector};

use crate::{blocks, compression, tls, tree};

/// The environment variable that gives `local-path-csi rsh` the socket name of its agent.
pub const SOCKET_ENV: &str = "LOCAL_PATH_CSI_RSH_SOCKET";

/// The largest size, in bytes, of a message that the agents exchange before the data stream.
/// These messages are small.
const FRAME_LIMIT: u32 = 64 << 10;

/// How long an agent waits for the other side to identify itself and to send its request or
/// its reply.
const HANDSHAKE: Duration = Duration::from_secs(20);

/// rsync stops when it gets no byte from its peer for this many seconds. A copy must not wait
/// forever for a node that stopped responding. Each end of a stream of blocks waits for the
/// other end for the same time.
const IO_TIMEOUT_SECONDS: u64 = 300;

/// How long the source node may take to make a snapshot of the volume and to find what the
/// copy does not have. After that it must reply with a description of what it sends.
const PREPARATION: Duration = Duration::from_secs(180);

/// The size, in bytes, of the buffer of a stream of blocks. The buffer is between the task
/// that talks to the other node and the thread that reads or writes the device.
const PIPE: usize = 4 << 20;

/// The TCP keepalive settings of a connection between two agents: how long the connection may
/// be idle before the kernel sends the first probe, the interval between probes, and how many
/// probes without an answer close the connection. A node that lost power or network sends no
/// FIN. Without keepalive, the side that only reads would wait for the rsync timeout, which is
/// five minutes. With keepalive it waits a minute and a half.
const KEEPALIVE_IDLE: Duration = Duration::from_secs(60);
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
const KEEPALIVE_PROBES: u32 = 3;

/// Turns on TCP keepalive for `stream`, a connection to the agent of another node.
fn keep_alive(stream: &TcpStream) -> io::Result<()> {
    let keepalive = socket2::TcpKeepalive::new()
        .with_time(KEEPALIVE_IDLE)
        .with_interval(KEEPALIVE_INTERVAL)
        .with_retries(KEEPALIVE_PROBES);
    socket2::SockRef::from(stream).set_tcp_keepalive(&keepalive)
}

/// How long a sender may continue after the receiving node has closed the connection. At the
/// end of a copy the sender has nothing more to do and only has to exit.
const LAST_WORDS: Duration = Duration::from_secs(5);

/// The largest number of passes over a volume that is not in use. A copy is complete when a
/// pass finds nothing to transfer. If this many passes each found something, then something
/// still writes to the volume.
const PASSES: u32 = 5;

/// The rsync exit code "some files vanished before they could be transferred".
const VANISHED: i32 = 24;

/// The request that the receiving agent sends to the agent of the source node.
#[derive(Serialize, Deserialize, Debug)]
struct Request {
    /// The node that sends the request.
    node: String,
    volume: String,
    /// The command that rsync wants to run on the source node.
    args: Vec<String>,
    /// The compression methods that the receiving agent can decompress.
    #[serde(default)]
    compression: Vec<String>,
    /// The `LocalCSIAgentOperation` that the copy is made for. An agent of a version that has no
    /// operations sends none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    operation: Option<String>,
    /// The receiving agent asks for the volume as blocks. `args` is not used.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    blocks: Option<blocks::Asked>,
    /// The receiving agent asks the source node to prepare a pass and to serve it in parts. No
    /// data follows on this connection. The pass exists while this connection is open. `args`
    /// and `blocks` are not used.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    plan: Option<Plan>,
    /// The receiving agent asks for a part of the pass that has this name. `args` and `blocks`
    /// are not used.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    part: Option<String>,
}

/// The pass that the receiving agent asks the source node to prepare.
#[derive(Serialize, Deserialize, Debug, Clone)]
struct Plan {
    /// How many parts the receiving agent wants.
    parts: u32,
    /// Set when the volume is asked for as blocks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    blocks: Option<blocks::Asked>,
}

/// The pass that the agent of the source node has prepared.
#[derive(Serialize, Deserialize, Debug, Clone)]
struct Planned {
    /// The name of the pass. The receiving agent asks for the parts by this name.
    pass: String,
    /// How many parts the receiving agent should ask for. It is not more than it wanted.
    parts: u32,
}

/// The largest number of parts of one pass. A request for more parts gets this many.
pub const MOST_PARTS: u32 = 64;

#[derive(Serialize, Deserialize, Debug)]
struct Reply {
    /// Why the source node does not serve the volume.
    error: Option<String>,
    /// How the stream that follows is compressed: one of the methods in the request, or `None`
    /// for no compression.
    #[serde(default)]
    compression: Option<String>,
    /// The description of the stream of blocks that follows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    blocks: Option<blocks::Described>,
    /// The pass that the source node prepared.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    plan: Option<Planned>,
}

impl Reply {
    fn refusal(why: String) -> Self {
        Self { error: Some(why), compression: None, blocks: None, plan: None }
    }
}

/// A volume that the source node serves as blocks.
pub struct Outgoing {
    pub pass: blocks::Pass,
    /// The cleanup that must run when the stream has ended, successfully or not. It does disk
    /// I/O, so it must run on a blocking thread.
    pub after: Box<dyn FnOnce() + Send>,
}

async fn write_frame<W: AsyncWrite + Unpin>(writer: &mut W, message: &impl Serialize) -> io::Result<()> {
    let body = serde_json::to_vec(message)?;
    writer.write_all(&(body.len() as u32).to_be_bytes()).await?;
    writer.write_all(&body).await?;
    writer.flush().await
}

async fn read_frame<R: AsyncRead + Unpin, T: DeserializeOwned>(reader: &mut R) -> io::Result<T> {
    let mut length = [0u8; 4];
    reader.read_exact(&mut length).await?;
    let length = u32::from_be_bytes(length);
    if length > FRAME_LIMIT {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "the message is too large"));
    }
    let mut body = vec![0u8; length as usize];
    reader.read_exact(&mut body).await?;
    Ok(serde_json::from_slice(&body)?)
}

/// The short options that a receiving rsync of this driver sends to the source node. They are
/// what `-aHAXS --whole-file` and `--checksum` of [`fetch_options`] become there. None of them
/// takes a value. None of them makes the sender read anything except the directory that it is
/// given. These options must never be added:
///
/// - `s`: the sender would read its real arguments, including the path, from the connection.
/// - `L`, `k` and `K`: the sender would follow symbolic links out of the volume.
pub const SENDER_FLAGS: &str = "lWHogDtpAXrcS";

/// The short options of the sender of one part of a tree: [`SENDER_FLAGS`] with `R` instead of
/// `r`. The sender reads a list of names, each relative to the directory, and does not walk
/// the tree.
pub const PART_FLAGS: &str = "lWHogDtpAXRcS";

/// Returns whether `option` is a group of short options that a volume is fetched with. The
/// flag `e` takes the rest of the group as its value. That value is the capabilities of the
/// receiving rsync, not options.
fn known_cluster(option: &str) -> bool {
    cluster_of(option, SENDER_FLAGS).is_some()
}

/// Returns the flags of `option` when `option` is a group of short options that are all in
/// `known`. The capabilities of the receiving rsync after `e` are not included. Returns `None`
/// for anything else.
///
/// An `e` with nothing after it is refused. rsync would take the next argument as the value of
/// `e`, and the next argument is the dot before the directory. The sender would then read the
/// names of its list relative to the directory it was started in, not relative to the
/// directory of the volume.
fn cluster_of<'a>(option: &'a str, known: &str) -> Option<&'a str> {
    let cluster = option.strip_prefix('-').filter(|cluster| !cluster.is_empty() && !cluster.starts_with('-'))?;
    let (flags, capabilities) = match cluster.split_once('e') {
        Some((_, "")) => return None,
        Some((flags, capabilities)) => (flags, capabilities),
        None => (cluster, ""),
    };
    let fine = flags.bytes().all(|flag| known.as_bytes().contains(&flag))
        && capabilities.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'.');
    fine.then_some(flags)
}

/// Why the agent does not run the command that a node asks for.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum BadCommand {
    #[error("the request is not an rsync sender command")]
    NotASender,
    #[error("rsync option {0:?} is not one a volume is fetched with")]
    Option(String),
    #[error("the request names no list of a part")]
    NoList,
    #[error("the pass has no part {0}")]
    NoPart(u32),
}

/// Builds the command that the agent runs from the command that a receiving rsync asks for.
/// The agent only starts an rsync sender, and only with options that a receiving rsync of this
/// driver sends. The sender reads `directory`, not the path in the request. Returns an error
/// when the request is not such a command.
pub fn sender_command(args: &[String], directory: &Path) -> Result<Vec<OsString>, BadCommand> {
    let [program, server, sender, options @ .., dot, _path] = args else {
        return Err(BadCommand::NotASender);
    };
    if program != "rsync" || server != "--server" || sender != "--sender" || dot != "." {
        return Err(BadCommand::NotASender);
    }
    let number = |text: &str| !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit());
    for option in options {
        let known = match option.strip_prefix("--") {
            Some(long) => {
                long == "numeric-ids"
                    || long.strip_prefix("bwlimit=").is_some_and(number)
                    || long.strip_prefix("timeout=").is_some_and(number)
            }
            None => known_cluster(option),
        };
        if !known {
            return Err(BadCommand::Option(option.clone()));
        }
    }
    let mut command: Vec<OsString> = vec!["rsync".into(), "--server".into(), "--sender".into()];
    command.extend(options.iter().map(OsString::from));
    command.push(".".into());
    // The trailing slash makes rsync send the contents of the directory, not the directory.
    let mut source = directory.as_os_str().to_os_string();
    source.push("/");
    command.push(source);
    Ok(command)
}

/// Builds the command that the agent runs for one part of a pass from the command that a
/// receiving rsync asks for. The rules of [`sender_command`] apply: the agent only starts an
/// rsync sender, only with options that a receiving rsync of this driver sends, and the sender
/// reads `directory`, not the path in the request. From `--files-from` the agent takes only
/// the number of the part. `list` returns the path of the list of that part. The agent never
/// reads a path from the request. Returns an error when the request is not such a command.
pub fn part_command(
    args: &[String],
    directory: &Path,
    list: impl Fn(u32) -> Option<PathBuf>,
) -> Result<Vec<OsString>, BadCommand> {
    let [program, server, sender, options @ .., dot, _path] = args else {
        return Err(BadCommand::NotASender);
    };
    if program != "rsync" || server != "--server" || sender != "--sender" || dot != "." {
        return Err(BadCommand::NotASender);
    }
    let number = |text: &str| !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit());
    let mut command: Vec<OsString> = vec!["rsync".into(), "--server".into(), "--sender".into()];
    let (mut listed, mut ended_by_zero, mut relative) = (false, false, false);
    let mut options = options.iter();
    while let Some(option) = options.next() {
        let unknown = || BadCommand::Option(option.clone());
        match option.strip_prefix("--") {
            Some(long) if long == "files-from" || long.starts_with("files-from=") => {
                // The number of the part is the next argument, or follows an equals sign.
                let part = match long.strip_prefix("files-from=") {
                    Some(part) => Some(part),
                    None => options.next().map(String::as_str),
                };
                let part = part.filter(|part| number(part)).and_then(|part| part.parse::<u32>().ok());
                let part = part.filter(|_| !listed).ok_or(BadCommand::NoList)?;
                command.push("--files-from".into());
                command.push(list(part).ok_or(BadCommand::NoPart(part))?.into());
                listed = true;
            }
            Some(long) => {
                let known = long == "numeric-ids"
                    || long == "ignore-missing-args"
                    || long == "from0"
                    || long.strip_prefix("bwlimit=").is_some_and(number)
                    || long.strip_prefix("timeout=").is_some_and(number);
                if !known {
                    return Err(unknown());
                }
                ended_by_zero |= long == "from0";
                command.push(option.into());
            }
            None => {
                let flags = cluster_of(option, PART_FLAGS).ok_or_else(unknown)?;
                relative |= flags.contains('R');
                command.push(option.into());
            }
        }
    }
    // The request must name a list, the names in it must end with a zero byte (`--from0`), and
    // they must be relative to the directory (`R`). Anything else is refused.
    if !listed || !ended_by_zero || !relative {
        return Err(BadCommand::NoList);
    }
    command.push(".".into());
    let mut source = directory.as_os_str().to_os_string();
    source.push("/");
    command.push(source);
    Ok(command)
}

/// A volume that the source node serves as a tree of files, in parts.
pub struct Tree {
    /// The directory of the volume.
    pub directory: PathBuf,
    /// The directory that keeps the lists of the passes. It is outside the volume.
    pub lists: PathBuf,
}

/// Decides which node may fetch which volume.
pub trait Gate: Send + Sync + 'static {
    /// Why the gate does not serve a volume. The node that asked gets it as text.
    type Refusal: fmt::Display + Send;

    /// `node` presented `certificate` (DER) and asks for `volume`. Returns the directory to
    /// serve, or the reason for the refusal.
    fn admit(
        &self,
        node: &str,
        certificate: &[u8],
        volume: &str,
    ) -> impl Future<Output = Result<PathBuf, Self::Refusal>> + Send;

    /// Like [`Gate::admit`], for a copy that `node` makes for `operation`, a
    /// `LocalCSIAgentOperation`. The directory to serve may depend on what the operation asks
    /// for. The default implementation calls [`Gate::admit`].
    fn admit_operation(
        &self,
        node: &str,
        certificate: &[u8],
        volume: &str,
        operation: &str,
    ) -> impl Future<Output = Result<PathBuf, Self::Refusal>> + Send {
        let _ = operation;
        self.admit(node, certificate, volume)
    }

    /// Like [`Gate::admit`], for a volume that `node` asks for as blocks. Returns the snapshot
    /// to send and the changes that the copy does not have, or the text of the refusal for the
    /// node that asked. The default implementation refuses: it is for a gate that keeps no
    /// volume as a block device.
    fn admit_blocks(
        &self,
        node: &str,
        certificate: &[u8],
        volume: &str,
        operation: &str,
        asked: &blocks::Asked,
    ) -> impl Future<Output = Result<Outgoing, String>> + Send {
        let _ = (node, certificate, operation, asked);
        std::future::ready(Err(format!("volume {volume} is not given out as blocks")))
    }

    /// Like [`Gate::admit`], for a volume whose files `node` wants in parts. Returns the
    /// directory to serve and the directory that keeps the lists of the pass, or the text of
    /// the refusal for the node that asked. The default implementation refuses: it is for a
    /// gate that prepares no passes.
    fn admit_tree(
        &self,
        node: &str,
        certificate: &[u8],
        volume: &str,
        operation: &str,
    ) -> impl Future<Output = Result<Tree, String>> + Send {
        let _ = (node, certificate, operation);
        std::future::ready(Err(format!("no pass over the files of volume {volume} is planned here")))
    }

    /// Checks whether `node` may get a part of a pass over `volume` that was prepared for
    /// `operation`. It prepares nothing, because the pass was prepared when it was planned.
    /// The default implementation refuses: it is for a gate that prepares no passes.
    fn admit_part(
        &self,
        node: &str,
        certificate: &[u8],
        volume: &str,
        operation: &str,
    ) -> impl Future<Output = Result<(), String>> + Send {
        let _ = (node, certificate, operation);
        std::future::ready(Err(format!("volume {volume} is not given out in parts")))
    }
}

/// A pass that the agent serves in parts. It exists while the connection of its plan is open.
struct Planning {
    node: String,
    volume: String,
    operation: String,
    given: Given,
    /// Becomes `true` when the pass has ended. The parts then stop.
    over: tokio::sync::watch::Receiver<bool>,
    /// Dropped together with the last reference to this pass. The receiving end of the channel
    /// then learns that nothing reads the snapshot or the lists of this pass any more.
    _reading: tokio::sync::mpsc::Sender<()>,
}

/// What the parts of a pass send.
enum Given {
    /// Chunks from the queue of a snapshot.
    Blocks {
        /// The device of the snapshot.
        device: PathBuf,
        queue: blocks::Queue,
        compare: bool,
        /// The network limit of each part, in KiB per second. Zero means no limit.
        limit_kib: u64,
    },
    /// The files of a directory that the list of the part names. The lists are removed when the
    /// last reference to the pass is dropped.
    Tree { directory: PathBuf, lists: tree::Lists },
}

/// Returns the limit of each of `parts` parts of a copy, in KiB per second. `limit_kib` is the
/// limit of the whole copy. Zero means no limit, so the function returns zero only when
/// `limit_kib` is zero.
fn share_of(limit_kib: u64, parts: u32) -> u64 {
    match limit_kib {
        0 => 0,
        limit => (limit / u64::from(parts.max(1))).max(1),
    }
}

/// The passes that this agent serves in parts, by name.
type Passes = Arc<Mutex<HashMap<String, Arc<Planning>>>>;

fn passes_of(passes: &Passes) -> std::sync::MutexGuard<'_, HashMap<String, Arc<Planning>>> {
    passes.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Lets blocking code use an async stream of the runtime. The code runs on a thread that does
/// disk I/O. Every read and write blocks this thread until the runtime has moved the bytes. It
/// fails when the other end stays idle for [`IO_TIMEOUT_SECONDS`].
struct Waiting<T> {
    stream: T,
    runtime: Handle,
}

const SILENT: &str = "the other node has neither sent nor taken anything for too long";

impl<T: AsyncRead + Unpin> io::Read for Waiting<T> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let patience = Duration::from_secs(IO_TIMEOUT_SECONDS);
        let read = tokio::time::timeout(patience, self.stream.read(buffer));
        self.runtime.block_on(read).map_err(|_| io::Error::new(io::ErrorKind::TimedOut, SILENT))?
    }
}

impl<T: AsyncWrite + Unpin> io::Write for Waiting<T> {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        let patience = Duration::from_secs(IO_TIMEOUT_SECONDS);
        let written = tokio::time::timeout(patience, self.stream.write(buffer));
        self.runtime.block_on(written).map_err(|_| io::Error::new(io::ErrorKind::TimedOut, SILENT))?
    }

    fn flush(&mut self) -> io::Result<()> {
        self.runtime.block_on(self.stream.flush())
    }
}

/// Serves volumes to the agents of other nodes until the process stops. `zstd_level` is the
/// zstd level for the data on the connection. `None` sends the data without compression.
pub async fn serve<G: Gate>(
    listener: TcpListener,
    tls: Arc<ServerConfig>,
    gate: Arc<G>,
    rsync: PathBuf,
    zstd_level: Option<i32>,
) {
    let acceptor = TlsAcceptor::from(tls);
    let passes = Passes::default();
    loop {
        let (stream, peer) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(e) => {
                tracing::warn!(error = %e, "cannot accept a connection");
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
        };
        // The transfer works without keepalive too. The rsync timeout then finds a dead peer.
        if let Err(e) = keep_alive(&stream) {
            tracing::warn!(%peer, error = %e, "cannot have the connection watched over");
        }
        let (acceptor, gate, rsync, passes) = (acceptor.clone(), gate.clone(), rsync.clone(), passes.clone());
        tokio::spawn(async move {
            if let Err(e) = give_out(stream, acceptor, gate, passes, rsync, zstd_level).await {
                tracing::warn!(%peer, error = %e, "serving a volume failed");
            }
        });
    }
}

async fn give_out<G: Gate>(
    stream: TcpStream,
    acceptor: TlsAcceptor,
    gate: Arc<G>,
    passes: Passes,
    rsync: PathBuf,
    zstd_level: Option<i32>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let (request, mut stream) = tokio::time::timeout(HANDSHAKE, async {
        let mut stream = acceptor.accept(stream).await?;
        let request: Request = read_frame(&mut stream).await?;
        io::Result::Ok((request, stream))
    })
    .await
    .map_err(|_| "the peer did not say what it wants")??;
    let certificate = stream.get_ref().1.peer_certificates().and_then(|chain| chain.first()).map(|c| c.to_vec());
    let certificate = certificate.ok_or("the peer presented no certificate")?;

    if let Some(plan) = request.plan.clone() {
        return match plan.blocks.clone() {
            Some(asked) => give_out_plan(stream, gate, passes, request, plan, asked, &certificate).await,
            None => give_out_plan_of_tree(stream, gate, passes, request, plan, &certificate).await,
        };
    }
    if let Some(pass) = request.part.clone() {
        let with = Sending { rsync: &rsync, zstd_level };
        return give_out_part(stream, gate, passes, request, pass, &certificate, with).await;
    }
    if let Some(asked) = request.blocks.clone() {
        return give_out_blocks(stream, gate, request, asked, &certificate, zstd_level).await;
    }
    // The node that asked gets every refusal as text, whatever type it has here.
    let decided = match request.operation.as_deref() {
        Some(operation) => gate.admit_operation(&request.node, &certificate, &request.volume, operation).await,
        None => gate.admit(&request.node, &certificate, &request.volume).await,
    };
    let admitted = match decided {
        Ok(directory) => sender_command(&request.args, &directory).map_err(|bad| bad.to_string()),
        Err(refusal) => Err(refusal.to_string()),
    };
    let child = match admitted.and_then(|command| start_sender(&rsync, &command, None)) {
        Ok(child) => child,
        Err(refusal) => {
            tracing::warn!(node = %request.node, volume = %request.volume, %refusal, "volume not given out");
            write_frame(&mut stream, &Reply::refusal(refusal)).await?;
            stream.shutdown().await?;
            return Ok(());
        }
    };
    send_files(stream, child, &request, zstd_level, None).await
}

/// Starts the rsync sender `command` with pipes for its standard input, output and error. The
/// sender runs in the directory `within` when it is given. Returns the text of the error when
/// rsync cannot be started.
fn start_sender(rsync: &Path, command: &[OsString], within: Option<&Path>) -> Result<tokio::process::Child, String> {
    let mut sender = Command::new(rsync);
    if let Some(directory) = within {
        sender.current_dir(directory);
    }
    sender
        .args(&command[1..])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|e| format!("cannot start {}: {e}", rsync.display()))
}

/// Replies to the node that asked that its sender runs. Then relays data between the sender
/// `child` and that node until one of them ends, or until `over` reports that the pass of this
/// sender has ended.
async fn send_files(
    mut stream: tokio_rustls::server::TlsStream<TcpStream>,
    mut child: tokio::process::Child,
    request: &Request,
    zstd_level: Option<i32>,
    over: Option<tokio::sync::watch::Receiver<bool>>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // An agent that does not list zstd in its request cannot decompress it.
    let zstd_level = zstd_level.filter(|_| request.compression.iter().any(|way| way == compression::ZSTD));
    let reply =
        Reply { error: None, compression: zstd_level.map(|_| compression::ZSTD.to_string()), blocks: None, plan: None };
    write_frame(&mut stream, &reply).await?;
    tracing::info!(node = %request.node, volume = %request.volume, ?zstd_level, "giving out the volume");

    let (mut stdin, mut stdout) = (pipe(child.stdin.take())?, pipe(child.stdout.take())?);
    let complaints = tokio::spawn(tail(pipe(child.stderr.take())?));
    let (mut from_peer, mut to_peer) = tokio::io::split(stream);
    // This task ends when the peer closes its side, or when the sender exits.
    let mut upstream = tokio::spawn(async move {
        let _ = tokio::io::copy(&mut from_peer, &mut stdin).await;
    });
    let ended = async {
        match over {
            Some(mut over) => {
                let _ = over.wait_for(|over| *over).await;
            }
            None => std::future::pending().await,
        }
    };
    let traffic = compression::Traffic::default();
    let sent = {
        let passing = async {
            match zstd_level {
                Some(level) => compression::pack(&mut stdout, &mut to_peer, level, &traffic).await,
                None => compression::relay(&mut stdout, &mut to_peer, &traffic).await,
            }
        };
        tokio::pin!(passing);
        tokio::select! {
            sent = &mut passing => sent,
            // The peer has closed its side. At the end of a copy this is normal: the sender exits
            // when it gets the last message of the receiver, a moment before or after the peer
            // closes. So the sender gets `LAST_WORDS` to finish. A sender that still runs after
            // that sends to nobody. The agent cannot wait for a write error instead: when the pod
            // of the peer was deleted, nothing reads the data and nothing rejects it.
            _ = &mut upstream => match tokio::time::timeout(LAST_WORDS, &mut passing).await {
                Ok(sent) => sent,
                Err(_) => Err(io::Error::other("the other node closed the connection in the middle of the volume")),
            },
            _ = ended => Err(io::Error::other("the pass is over")),
        }
    };
    match sent {
        Ok(()) => {
            let _ = to_peer.shutdown().await;
        }
        // Nobody reads what the sender writes. Without the kill the sender would wait, until its
        // timeout, for space in a pipe that nobody reads. During this time it keeps files of the
        // volume open. A file that is replaced or deleted meanwhile would stay on the disk and
        // count against the volume until the sender exits.
        Err(_) => {
            let _ = child.start_kill();
        }
    }
    let status = child.wait().await?;
    upstream.abort();
    let complaints = complaints.await.unwrap_or_default();
    let (uncompressed, compressed) = traffic.totals();
    let (node, volume) = (&request.node, &request.volume);
    match (status.success(), sent) {
        (true, Ok(())) => tracing::info!(%node, %volume, uncompressed, compressed, "the volume was read to the end"),
        (true, Err(error)) => tracing::warn!(%node, %volume, %error, "the stream of the volume broke"),
        (false, _) => tracing::warn!(%node, %volume, %status, %complaints, "the sender failed"),
    }
    Ok(())
}

/// Serves a volume as blocks. [`Gate::admit_blocks`] returns the changes that the copy does
/// not have. A blocking thread reads them from the snapshot. This task compresses them and
/// sends them.
async fn give_out_blocks<G: Gate>(
    mut stream: tokio_rustls::server::TlsStream<TcpStream>,
    gate: Arc<G>,
    request: Request,
    asked: blocks::Asked,
    certificate: &[u8],
    zstd_level: Option<i32>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let (node, volume) = (&request.node, &request.volume);
    let operation = request.operation.as_deref().unwrap_or_default();
    let Outgoing { pass, after } = match gate.admit_blocks(node, certificate, volume, operation, &asked).await {
        Ok(outgoing) => outgoing,
        Err(refusal) => {
            tracing::warn!(%node, %volume, %refusal, "volume not given out");
            write_frame(&mut stream, &Reply::refusal(refusal)).await?;
            stream.shutdown().await?;
            return Ok(());
        }
    };
    let zstd_level = zstd_level.filter(|_| request.compression.iter().any(|way| way == compression::ZSTD));
    let described = pass.described.clone();
    let reply = Reply {
        error: None,
        compression: zstd_level.map(|_| compression::ZSTD.to_string()),
        blocks: Some(described.clone()),
        plan: None,
    };
    let sent = async {
        write_frame(&mut stream, &reply).await?;
        let (token, base, compare) = (&described.token, &described.base, asked.compare);
        tracing::info!(%node, %volume, %token, ?base, compare, ?zstd_level, "giving out the blocks of the volume");
        let reading = move |to_wire: &mut ToWire| {
            let device = blocks::open(&pass.device, false)?;
            blocks::send(&device, &pass.changes, &asked, to_wire)
        };
        send_blocks(&mut stream, zstd_level, reading).await
    };
    let sent: io::Result<(u64, (u64, u64))> = sent.await;
    crate::blocking(after).await;
    match sent {
        Ok((read, (uncompressed, compressed))) => {
            tracing::info!(%node, %volume, read, uncompressed, compressed, "the blocks of the volume were sent")
        }
        Err(error) => tracing::warn!(%node, %volume, %error, "the stream of the blocks of the volume broke"),
    }
    Ok(())
}

/// The writer that a thread that reads a device uses to send data to the other node.
type ToWire = io::BufWriter<Waiting<tokio::io::DuplexStream>>;

/// Runs `reading` on a blocking thread and sends what it writes, compressed in this task.
/// Returns the number that `reading` returned, which is how many bytes of the volume it read,
/// and the traffic totals: the bytes before compression and the bytes that were sent.
async fn send_blocks(
    stream: &mut tokio_rustls::server::TlsStream<TcpStream>,
    zstd_level: Option<i32>,
    reading: impl FnOnce(&mut ToWire) -> io::Result<u64> + Send + 'static,
) -> io::Result<(u64, (u64, u64))> {
    let (mut from_device, to_wire) = tokio::io::duplex(PIPE);
    let runtime = Handle::current();
    let reading = tokio::task::spawn_blocking(move || {
        let mut to_wire = io::BufWriter::with_capacity(blocks::PIECE, Waiting { stream: to_wire, runtime });
        reading(&mut to_wire)
    });
    let traffic = compression::Traffic::default();
    let passed = match zstd_level {
        Some(level) => compression::pack(&mut from_device, stream, level, &traffic).await,
        None => compression::relay(&mut from_device, stream, &traffic).await,
    };
    // Dropping this end tells the thread that reads the device that nobody takes its data.
    drop(from_device);
    let read = reading.await.map_err(io::Error::other)?;
    match (read, passed) {
        (Ok(read), Ok(())) => {
            let _ = stream.shutdown().await;
            Ok((read, traffic.totals()))
        }
        // The stream broke. If `reading` failed too, it failed because of that.
        (_, Err(error)) => Err(error),
        (Err(error), Ok(())) => Err(error),
    }
}

/// Prepares a pass over blocks that is served in parts. The changes that
/// [`Gate::admit_blocks`] returns become a queue, and the pass gets a name. The receiving node
/// asks for the parts by this name. This function sends no data. The pass exists until the
/// node that asked closes this connection or the connection breaks. Then the agent stops the
/// parts and runs the cleanup of the snapshot.
async fn give_out_plan<G: Gate>(
    mut stream: tokio_rustls::server::TlsStream<TcpStream>,
    gate: Arc<G>,
    passes: Passes,
    request: Request,
    plan: Plan,
    asked: blocks::Asked,
    certificate: &[u8],
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let (node, volume) = (&request.node, &request.volume);
    let operation = request.operation.as_deref().unwrap_or_default();
    let name = random_name()?;
    let Outgoing { pass, after } = match gate.admit_blocks(node, certificate, volume, operation, &asked).await {
        Ok(admitted) => admitted,
        Err(refusal) => {
            tracing::warn!(%node, %volume, %refusal, "no pass over the volume is planned");
            write_frame(&mut stream, &Reply::refusal(refusal)).await?;
            stream.shutdown().await?;
            return Ok(());
        }
    };
    let described = pass.described.clone();
    let queue = blocks::Queue::new(&pass.changes, described.size_bytes, asked.compare);
    // A part without a chunk would have nothing to send, so there are at most as many parts as
    // chunks.
    let parts = plan.parts.clamp(1, MOST_PARTS).min(queue.chunks().max(1) as u32);
    let limit_kib = share_of(asked.limit_kib, parts);
    let (stop, over) = tokio::sync::watch::channel(false);
    let (reading, mut read) = tokio::sync::mpsc::channel::<()>(1);
    let planning = Planning {
        node: node.clone(),
        volume: volume.clone(),
        operation: operation.to_string(),
        given: Given::Blocks { device: pass.device, queue, compare: asked.compare, limit_kib },
        over,
        _reading: reading,
    };
    passes_of(&passes).insert(name.clone(), Arc::new(planning));
    let (token, base, compare) = (&described.token, &described.base, asked.compare);
    tracing::info!(%node, %volume, pass = %name, parts, %token, ?base, compare, "a pass over the blocks of the volume is planned");
    let reply = Reply {
        error: None,
        compression: None,
        blocks: Some(described.clone()),
        plan: Some(Planned { pass: name.clone(), parts }),
    };
    let told = write_frame(&mut stream, &reply).await;
    if told.is_ok() {
        // The agent sends nothing more here. It reads the connection only to learn when it ends.
        let mut byte = [0u8; 1];
        let _ = stream.read(&mut byte).await;
    }
    passes_of(&passes).remove(&name);
    let _ = stop.send(true);
    // Wait until every part has dropped its reference to the pass, and so stopped reading the
    // snapshot.
    let _ = read.recv().await;
    crate::blocking(after).await;
    tracing::info!(%node, %volume, pass = %name, "the pass over the blocks of the volume is over");
    told.map_err(Into::into)
}

/// Prepares a pass over the files of a volume that is served in parts. The agent walks the
/// tree once and writes the names into one list per part. This function sends no data. The
/// pass exists until the node that asked closes this connection or the connection breaks.
/// Then the agent stops the walk if it still runs, stops the parts and removes the lists.
async fn give_out_plan_of_tree<G: Gate>(
    mut stream: tokio_rustls::server::TlsStream<TcpStream>,
    gate: Arc<G>,
    passes: Passes,
    request: Request,
    plan: Plan,
    certificate: &[u8],
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let (node, volume) = (&request.node, &request.volume);
    let operation = request.operation.as_deref().unwrap_or_default();
    let name = random_name()?;
    let mut byte = [0u8; 1];
    let walked = match gate.admit_tree(node, certificate, volume, operation).await {
        Ok(Tree { directory, lists }) => {
            let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let walk = {
                let (root, name, stop, parts) = (directory.clone(), name.clone(), stop.clone(), plan.parts);
                crate::blocking(move || tree::walk(&root, &lists, &name, parts.clamp(1, MOST_PARTS), &stop))
            };
            tokio::pin!(walk);
            tokio::select! {
                walked = &mut walk => walked.map(|lists| (directory, lists)).map_err(|e| format!("the files of volume {volume} cannot be listed: {e}")),
                // The node that asked stopped waiting or closed the connection. Nobody needs the
                // lists.
                _ = stream.read(&mut byte) => {
                    stop.store(true, std::sync::atomic::Ordering::Relaxed);
                    let _ = walk.await;
                    tracing::info!(%node, %volume, "the node that asked for a pass over the files of the volume did not wait for it");
                    return Ok(());
                }
            }
        }
        Err(refusal) => Err(refusal),
    };
    let (directory, lists) = match walked {
        Ok(walked) => walked,
        Err(refusal) => {
            tracing::warn!(%node, %volume, %refusal, "no pass over the volume is planned");
            write_frame(&mut stream, &Reply::refusal(refusal)).await?;
            stream.shutdown().await?;
            return Ok(());
        }
    };
    let parts = lists.parts();
    let (stop, over) = tokio::sync::watch::channel(false);
    let (reading, mut read) = tokio::sync::mpsc::channel::<()>(1);
    let planning = Planning {
        node: node.clone(),
        volume: volume.clone(),
        operation: operation.to_string(),
        given: Given::Tree { directory, lists },
        over,
        _reading: reading,
    };
    passes_of(&passes).insert(name.clone(), Arc::new(planning));
    tracing::info!(%node, %volume, pass = %name, parts, "a pass over the files of the volume is planned");
    let reply =
        Reply { error: None, compression: None, blocks: None, plan: Some(Planned { pass: name.clone(), parts }) };
    let told = write_frame(&mut stream, &reply).await;
    if told.is_ok() {
        // The agent sends nothing more here. It reads the connection only to learn when it ends.
        let _ = stream.read(&mut byte).await;
    }
    passes_of(&passes).remove(&name);
    let _ = stop.send(true);
    // Wait until every part has dropped its reference to the pass. The lists are removed when
    // the last reference is dropped.
    let _ = read.recv().await;
    tracing::info!(%node, %volume, pass = %name, "the pass over the files of the volume is over");
    told.map_err(Into::into)
}

/// What the agent needs to send a part: the rsync binary, for a part of a tree, and the zstd
/// level for the data on the connection.
struct Sending<'a> {
    rsync: &'a Path,
    zstd_level: Option<i32>,
}

/// Serves one part of a prepared pass. For a pass over blocks it sends chunks from the queue
/// of the pass until the queue is empty. For a pass over files it starts an rsync sender for
/// the list of the part.
async fn give_out_part<G: Gate>(
    mut stream: tokio_rustls::server::TlsStream<TcpStream>,
    gate: Arc<G>,
    passes: Passes,
    request: Request,
    name: String,
    certificate: &[u8],
    with: Sending<'_>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let Sending { rsync, zstd_level } = with;
    let (node, volume) = (&request.node, &request.volume);
    let operation = request.operation.as_deref().unwrap_or_default();
    let planning = passes_of(&passes).get(&name).cloned();
    let admitted = match planning {
        None => Err(format!("no pass {name} is planned here")),
        Some(planning) if planning.node != *node || planning.volume != *volume || planning.operation != operation => {
            Err(format!("the pass {name} was planned for another copy"))
        }
        Some(planning) => gate.admit_part(node, certificate, volume, operation).await.map(|()| planning),
    };
    // The sender of a part of a tree is started here, before the reply, because its command may
    // be refused too.
    let admitted = admitted.and_then(|planning| match &planning.given {
        Given::Blocks { .. } => Ok((planning, None)),
        Given::Tree { directory, lists } => part_command(&request.args, directory, |part| lists.list(part))
            .map_err(|bad| bad.to_string())
            // The sender starts in the directory of the volume. If a name of the list is not
            // found under the directory that the sender is given, rsync then cannot find it
            // anywhere else either.
            .and_then(|command| start_sender(rsync, &command, Some(directory)))
            .map(|child| (planning, Some(child))),
    });
    let (planning, sender) = match admitted {
        Ok(admitted) => admitted,
        Err(refusal) => {
            tracing::warn!(%node, %volume, pass = %name, %refusal, "no part of the pass is given out");
            write_frame(&mut stream, &Reply::refusal(refusal)).await?;
            stream.shutdown().await?;
            return Ok(());
        }
    };
    if let Some(child) = sender {
        // `planning` keeps the pass, and so its lists, until the sender has ended.
        let sent = send_files(stream, child, &request, zstd_level, Some(planning.over.clone())).await;
        drop(planning);
        return sent;
    }
    let zstd_level = zstd_level.filter(|_| request.compression.iter().any(|way| way == compression::ZSTD));
    let reply =
        Reply { error: None, compression: zstd_level.map(|_| compression::ZSTD.to_string()), blocks: None, plan: None };
    let mut over = planning.over.clone();
    let sent = async {
        write_frame(&mut stream, &reply).await?;
        let reading = move |to_wire: &mut ToWire| {
            // This thread owns a reference to the pass while it reads the snapshot.
            let planning = planning;
            let Given::Blocks { device, queue, compare, limit_kib } = &planning.given else {
                return Err(io::Error::other("the pass is not one over blocks"));
            };
            let device = blocks::open(device, false)?;
            blocks::send_part(&device, queue, *compare, *limit_kib, to_wire)
        };
        tokio::select! {
            sent = send_blocks(&mut stream, zstd_level, reading) => sent,
            _ = over.wait_for(|over| *over) => Err(io::Error::other("the pass is over")),
        }
    };
    match sent.await {
        Ok((read, (uncompressed, compressed))) => {
            tracing::info!(%node, %volume, pass = %name, read, uncompressed, compressed, "a part of the pass was sent")
        }
        Err(error) => tracing::warn!(%node, %volume, pass = %name, %error, "a part of the pass broke"),
    }
    Ok(())
}

/// Reads the standard error of a process to its end and returns its last lines. A line that
/// is not valid UTF-8 does not stop the reading: its invalid bytes are replaced. Such lines
/// occur because an error message about a file has the name of the file as it is.
async fn tail(stream: impl AsyncRead + Unpin) -> String {
    const KEEP: usize = 5;
    let mut stream = BufReader::new(stream);
    let mut last: Vec<String> = Vec::new();
    let mut line = Vec::new();
    while let Ok(1..) = stream.read_until(b'\n', &mut line).await {
        if last.len() == KEEP {
            last.remove(0);
        }
        last.push(String::from_utf8_lossy(&line).trim_end_matches(['\n', '\r']).to_string());
        line.clear();
    }
    last.join("; ")
}

/// Where a volume is fetched from.
#[derive(Clone)]
pub struct Source {
    /// `host:port` of the agent of the source node.
    pub address: String,
    /// A TLS configuration that accepts only that agent.
    pub tls: Arc<ClientConfig>,
}

/// What to fetch and how.
#[derive(Clone, Debug)]
pub struct Pull {
    /// The rsync binary.
    pub rsync: PathBuf,
    /// The path of this binary. rsync starts `<rsh> rsh` as its remote shell.
    pub rsh: PathBuf,
    /// The node that fetches.
    pub node: String,
    pub volume: String,
    /// The directory that the volume is copied into.
    pub destination: PathBuf,
    /// The network limit of the copy, in KiB per second. Zero means no limit.
    pub bwlimit_kib: u64,
    /// Counts the bytes as they arrive.
    pub traffic: Arc<compression::Traffic>,
}

/// Returns a pipe of a child process. The pipe was requested when the child was started, so
/// `None` is an error.
fn pipe<T>(end: Option<T>) -> io::Result<T> {
    end.ok_or_else(|| io::Error::other("the process was started without the pipe"))
}

fn random_name() -> io::Result<String> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).map_err(io::Error::other)?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

/// Opens a socket in the abstract namespace. Such a socket needs no file, and only the
/// containers of this pod share the namespace.
fn listen(name: &str) -> io::Result<tokio::net::UnixListener> {
    use std::os::linux::net::SocketAddrExt;
    let address = std::os::unix::net::SocketAddr::from_abstract_name(name)?;
    let listener = std::os::unix::net::UnixListener::bind_addr(&address)?;
    listener.set_nonblocking(true)?;
    tokio::net::UnixListener::from_std(listener)
}

/// Why a volume could not be fetched.
#[derive(Debug, thiserror::Error)]
pub enum PullError {
    #[error("cannot name a socket: {0}")]
    SocketName(#[source] io::Error),
    #[error("cannot open a socket for rsync: {0}")]
    Socket(#[source] io::Error),
    #[error("cannot start {}: {source}", .rsync.display())]
    Start { rsync: PathBuf, source: io::Error },
    #[error("rsync: {0}")]
    Rsync(#[source] io::Error),
    #[error("rsync: {status}: {complaints}")]
    Failed { status: std::process::ExitStatus, complaints: String },
    /// A copy inside one node failed because its destination cannot create more files.
    #[error("rsync: {status}: {complaints}: the copy takes no more files")]
    OutOfFiles { status: std::process::ExitStatus, complaints: String },
    /// A copy inside one node failed because its destination has almost no free space.
    #[error("rsync: {status}: {complaints}: the copy is full")]
    Full { status: std::process::ExitStatus, complaints: String },
    #[error("the data keeps changing on the node it is copied from: {0} passes each found something new")]
    KeepsChanging(u32),
    #[error("rsync did not start its transport: {0}")]
    NoTransport(#[source] io::Error),
    #[error("transport of rsync: {0}")]
    Transport(#[source] io::Error),
    #[error("cannot connect to {address}: {source}")]
    Connect { address: String, source: io::Error },
    #[error("{address} is not the agent its LocalPathNode describes: {source}")]
    Stranger { address: String, source: io::Error },
    #[error("{address}: {source}")]
    Exchange { address: String, source: io::Error },
    #[error("{0} does not answer")]
    Silent(String),
    #[error("{address} compresses with {way}, which this agent did not offer")]
    Compression { address: String, way: String },
    /// Why the agent of the source node refused to serve the volume, in its own words.
    #[error("{0}")]
    Refused(String),
    #[error("{0} did not say what blocks it sends")]
    NoBlocks(String),
    #[error("{0} did not say what pass it planned")]
    NoPlan(String),
    #[error("the stream of blocks: {0}")]
    Blocks(#[source] io::Error),
}

/// Connects to the agent of the source node and sends it `request`. Returns the connection,
/// whether the data on it is compressed, and the reply. Fails when the agent refuses.
async fn ask(
    source: &Source,
    request: &Request,
) -> Result<(tokio_rustls::client::TlsStream<TcpStream>, bool, Reply), PullError> {
    let address = &source.address;
    let at = || address.clone();
    let stream = TcpStream::connect(address).await.map_err(|source| PullError::Connect { address: at(), source })?;
    if let Err(e) = keep_alive(&stream) {
        tracing::warn!(%address, error = %e, "cannot have the connection watched over");
    }
    let name = ServerName::try_from(tls::AGENT_NAME)
        .map_err(|e| PullError::Stranger { address: at(), source: io::Error::other(e) })?;
    let mut stream = TlsConnector::from(source.tls.clone())
        .connect(name, stream)
        .await
        .map_err(|source| PullError::Stranger { address: at(), source })?;
    let exchange = |source| PullError::Exchange { address: at(), source };
    write_frame(&mut stream, request).await.map_err(exchange)?;
    let reply: Reply = read_frame(&mut stream).await.map_err(exchange)?;
    if let Some(refusal) = reply.error {
        return Err(PullError::Refused(refusal));
    }
    match reply.compression.as_deref() {
        None => Ok((stream, false, reply)),
        Some(compression::ZSTD) => Ok((stream, true, reply)),
        Some(other) => Err(PullError::Compression { address: at(), way: other.to_string() }),
    }
}

/// A volume that is fetched as blocks.
#[derive(Clone, Debug)]
pub struct Blocks {
    /// The node that fetches.
    pub node: String,
    pub volume: String,
    /// The `LocalCSIAgentOperation` that the copy is made for.
    pub operation: String,
    pub asked: blocks::Asked,
    /// Counts the bytes as they arrive.
    pub traffic: Arc<compression::Traffic>,
}

/// A stream of blocks that the source node has started to send.
pub struct Stream {
    /// The description of the stream.
    pub described: blocks::Described,
    remote: tokio_rustls::client::TlsStream<TcpStream>,
    packed: bool,
    traffic: Arc<compression::Traffic>,
}

/// Asks the source node for the blocks of the volume. When this function returns, the source
/// node has made its snapshot. The data that it sends waits in the connection until
/// [`Stream::read`] reads it.
pub async fn ask_blocks(blocks: &Blocks, source: &Source) -> Result<Stream, PullError> {
    let request = Request {
        node: blocks.node.clone(),
        volume: blocks.volume.clone(),
        args: Vec::new(),
        compression: vec![compression::ZSTD.to_string()],
        operation: Some(blocks.operation.clone()),
        blocks: Some(blocks.asked.clone()),
        plan: None,
        part: None,
    };
    let silent = |_| PullError::Silent(source.address.clone());
    let (remote, packed, reply) = tokio::time::timeout(PREPARATION, ask(source, &request)).await.map_err(silent)??;
    // An agent that does not support blocks refuses a request without an rsync command, so it
    // never sends a reply without `blocks`.
    let described = reply.blocks.ok_or_else(|| PullError::NoBlocks(source.address.clone()))?;
    Ok(Stream { described, remote, packed, traffic: blocks.traffic.clone() })
}

/// A pass over the blocks of a volume that the source node has prepared and that is fetched
/// in parts. Dropping this value closes the connection, which ends the pass on the source
/// node.
pub struct Pass {
    /// The description of the pass.
    pub described: blocks::Described,
    /// How many parts the source node serves.
    pub parts: u32,
    name: String,
    blocks: Blocks,
    source: Source,
    /// The connection of the plan. It stays open while the pass exists and carries no data.
    _remote: tokio_rustls::client::TlsStream<TcpStream>,
}

/// Asks the source node to prepare a pass over the blocks of the volume in `parts` parts.
/// When this function returns, the source node has made its snapshot. Call it only for a node
/// that reports that it prepares passes. Another node refuses the request: it takes it for a
/// request for files, and it serves no volume of blocks as files.
pub async fn plan_blocks(blocks: &Blocks, parts: u32, source: &Source) -> Result<Pass, PullError> {
    let request = Request {
        node: blocks.node.clone(),
        volume: blocks.volume.clone(),
        args: Vec::new(),
        compression: Vec::new(),
        operation: Some(blocks.operation.clone()),
        blocks: None,
        plan: Some(Plan { parts, blocks: Some(blocks.asked.clone()) }),
        part: None,
    };
    let silent = |_| PullError::Silent(source.address.clone());
    let (remote, _, reply) = tokio::time::timeout(PREPARATION, ask(source, &request)).await.map_err(silent)??;
    let described = reply.blocks.ok_or_else(|| PullError::NoBlocks(source.address.clone()))?;
    let planned = reply.plan.ok_or_else(|| PullError::NoPlan(source.address.clone()))?;
    Ok(Pass {
        described,
        // Whatever the reply says, use at least one part and not more than were asked for.
        parts: planned.parts.clamp(1, parts.max(1)),
        name: planned.pass,
        blocks: blocks.clone(),
        source: source.clone(),
        _remote: remote,
    })
}

impl Pass {
    /// Asks for one part of the pass. Each part is a separate stream. Read it with
    /// [`Stream::read`].
    pub async fn part(&self) -> Result<Stream, PullError> {
        let request = Request {
            node: self.blocks.node.clone(),
            volume: self.blocks.volume.clone(),
            args: Vec::new(),
            compression: vec![compression::ZSTD.to_string()],
            operation: Some(self.blocks.operation.clone()),
            blocks: None,
            plan: None,
            part: Some(self.name.clone()),
        };
        let silent = |_| PullError::Silent(self.source.address.clone());
        let (remote, packed, _) =
            tokio::time::timeout(PREPARATION, ask(&self.source, &request)).await.map_err(silent)??;
        Ok(Stream { described: self.described.clone(), remote, packed, traffic: self.blocks.traffic.clone() })
    }
}

impl Stream {
    /// Decompresses the stream and gives it to `work`, which runs on a blocking thread. Returns
    /// the result of `work`. When this future is dropped, `work` sees the end of its stream.
    pub async fn read<T: Send + 'static>(
        self,
        work: impl FnOnce(&mut dyn io::Read) -> io::Result<T> + Send + 'static,
    ) -> Result<T, PullError> {
        let (mut to_work, from_wire) = tokio::io::duplex(PIPE);
        let runtime = Handle::current();
        let working = tokio::task::spawn_blocking(move || {
            let mut from_wire = io::BufReader::with_capacity(blocks::PIECE, Waiting { stream: from_wire, runtime });
            work(&mut from_wire)
        });
        let mut remote = self.remote;
        let arrived = match self.packed {
            true => compression::unpack(&mut remote, &mut to_work, &self.traffic).await,
            false => compression::relay(&mut remote, &mut to_work, &self.traffic).await,
        };
        // Dropping this end is the end of the stream for `work`.
        drop(to_work);
        let made = working.await.map_err(|e| PullError::Blocks(io::Error::other(e)))?;
        match (made, arrived) {
            (Ok(made), _) => Ok(made),
            // The connection broke. `work` only saw a stream that ended too early, so return the
            // error of the connection.
            (Err(error), Err(broke)) if error.kind() == io::ErrorKind::UnexpectedEof => Err(PullError::Blocks(broke)),
            // `work` failed for its own reason: for example its device is full, or the copy differs
            // from what the sender has. If the connection broke too, it broke because nobody read
            // it any more.
            (Err(error), _) => Err(PullError::Blocks(error)),
        }
    }
}

/// Relays data between the rsync of this node and the agent of the source node. Returns `Err`
/// when that agent refused the request, or when the connection could not be set up.
async fn bridge(
    listener: tokio::net::UnixListener,
    source: Source,
    node: String,
    volume: String,
    operation: Option<String>,
    part: Option<String>,
    traffic: Arc<compression::Traffic>,
) -> Result<(), PullError> {
    let (mut local, _) = listener.accept().await.map_err(PullError::NoTransport)?;
    drop(listener);
    let hello = async {
        let args: Vec<String> = read_frame(&mut local).await.map_err(PullError::Transport)?;
        let compression = vec![compression::ZSTD.to_string()];
        let request =
            Request { node, volume: volume.clone(), args, compression, operation, blocks: None, plan: None, part };
        let (stream, packed, _) = ask(&source, &request).await?;
        Ok((stream, packed))
    };
    let (remote, packed) =
        tokio::time::timeout(HANDSHAKE, hello).await.map_err(|_| PullError::Silent(source.address.clone()))??;
    let (mut from_rsync, mut to_rsync) = local.into_split();
    let (mut from_holder, mut to_holder) = tokio::io::split(remote);
    let requests = async {
        let copied = tokio::io::copy(&mut from_rsync, &mut to_holder).await;
        let _ = to_holder.shutdown().await;
        copied.map(|_| ())
    };
    let data = async {
        let received = match packed {
            true => compression::unpack(&mut from_holder, &mut to_rsync, &traffic).await,
            false => compression::relay(&mut from_holder, &mut to_rsync, &traffic).await,
        };
        let _ = to_rsync.shutdown().await;
        received
    };
    // rsync detects a broken stream and reports it itself. This log line says why it broke.
    if let Err(error) = tokio::try_join!(requests, data) {
        tracing::warn!(%volume, source = %source.address, %error, "the stream of the volume broke");
    }
    Ok(())
}

/// Returns the options of the receiving rsync. From these options rsync builds the command
/// for the source node, and [`sender_command`] accepts that command and nothing else.
pub fn fetch_options(bwlimit_kib: u64) -> Vec<String> {
    checking_options(bwlimit_kib, false)
}

/// Like [`fetch_options`], with `--checksum` when `checksum` is true: rsync then compares
/// files by their contents.
pub fn checking_options(bwlimit_kib: u64, checksum: bool) -> Vec<String> {
    // `-aHAXS --numeric-ids` copies everything of a file: numeric owners, hard links, ACLs,
    // extended attributes and holes. `--whole-file` sends whole files: on a local network the
    // delta algorithm only costs CPU.
    let mut options: Vec<String> =
        ["-aHAXS", "--numeric-ids", "--delete", "--whole-file", "--itemize-changes"].map(String::from).into();
    options.push(format!("--timeout={IO_TIMEOUT_SECONDS}"));
    if bwlimit_kib > 0 {
        options.push(format!("--bwlimit={bwlimit_kib}"));
    }
    if checksum {
        options.push("--checksum".into());
    }
    options
}

/// Returns the options of the receiving rsync for `part` of a pass that is served in parts.
/// They are the options of [`checking_options`] with these differences:
///
/// - The source node reads the list of the part and does not walk the tree.
/// - rsync deletes nothing from the copy, because a list does not name what was deleted from
///   the source.
/// - rsync skips a name that was deleted after the list was written.
///
/// [`part_command`] accepts the command that rsync builds from these options.
pub fn part_options(bwlimit_kib: u64, checksum: bool, part: u32) -> Vec<String> {
    let mut options = checking_options(bwlimit_kib, checksum);
    options.retain(|option| option != "--delete");
    options.extend([format!("--files-from=:{part}"), "--from0".to_string(), "--ignore-missing-args".to_string()]);
    options
}

/// Reads `output` to its end and returns the number of its lines. It counts bytes, not text,
/// because rsync prints file names as they are, and a line may not be valid UTF-8. A reader of
/// text would stop at such a line as if the output had ended. The rest would stay unread and
/// uncounted. Then rsync would block on a full pipe until its timeout, or a pass that did
/// transfer files would look like a pass that found nothing to do.
async fn count_lines(mut output: impl AsyncRead + Unpin) -> u64 {
    let mut buffer = vec![0u8; 64 << 10];
    let (mut lines, mut last) = (0u64, b'\n');
    loop {
        match output.read(&mut buffer).await {
            Ok(0) | Err(_) => break,
            Ok(read) => {
                lines += buffer[..read].iter().filter(|byte| **byte == b'\n').count() as u64;
                last = buffer[read - 1];
            }
        }
    }
    // A last line without a line break is a line too.
    lines + u64::from(last != b'\n')
}

/// The process group of one run of rsync: rsync itself, the receiver process that it forks,
/// and the remote shell that it starts. If this value is dropped while they run, because the
/// copy was cancelled, it kills them all. Killing only rsync would leave the receiver process
/// running. It would write into the directory of the copy while the agent removes that
/// directory, until the source node closes the connection.
struct Group(Option<Pid>);

impl Drop for Group {
    fn drop(&mut self) {
        if let Some(leader) = self.0 {
            // Nobody has waited for the leader yet, so the kernel has not reused its PID.
            let _ = rustix::process::kill_process_group(leader, Signal::KILL);
        }
    }
}

/// What a copy is made for, besides the volume: the operation that the agent of the source
/// node is told, and how files are compared.
#[derive(Clone, Debug, Default)]
pub struct Purpose {
    /// The `LocalCSIAgentOperation` that the copy is made for.
    pub operation: Option<String>,
    /// Compare files by their contents on the first pass. See [`crate::api::Verify`].
    pub checksum: bool,
}

/// One part of a pass that the source node has prepared.
struct Part<'a> {
    /// The name of the pass.
    pass: &'a str,
    /// The number of the part, counted from 1.
    number: u32,
    /// The network limit of this part, in KiB per second. Zero means no limit.
    bwlimit_kib: u64,
    /// Something writes to the tree while it is copied. A name of the list may be deleted or
    /// replaced by now. The pass over the whole tree that follows copies what this part could
    /// not copy.
    in_use: bool,
}

/// The rsync exit code when it could not transfer some of the files.
const PARTIAL: i32 = 23;

/// Runs rsync once over the whole volume. Returns how many entries of the copy it changed.
async fn pass(pull: &Pull, source: &Source, purpose: &Purpose, checksum: bool) -> Result<u64, PullError> {
    run(pull, source, purpose, checksum, None).await
}

/// Runs rsync once: over the whole tree of the volume, or over the names of `part`. Returns
/// how many entries of the copy it changed.
async fn run(
    pull: &Pull,
    source: &Source,
    purpose: &Purpose,
    checksum: bool,
    part: Option<Part<'_>>,
) -> Result<u64, PullError> {
    let socket = random_name().map_err(PullError::SocketName)?;
    let listener = listen(&socket).map_err(PullError::Socket)?;
    let mut remote_shell = pull.rsh.as_os_str().to_os_string();
    remote_shell.push(" rsh");
    let mut destination = pull.destination.as_os_str().to_os_string();
    destination.push("/");
    let options = match &part {
        Some(part) => part_options(part.bwlimit_kib, checksum, part.number),
        None => checking_options(pull.bwlimit_kib, checksum),
    };
    let mut command = Command::new(&pull.rsync);
    command
        .args(options)
        .arg("-e")
        .arg(remote_shell)
        // The source node decides what it serves. The host and the path are placeholders.
        .arg("source:volume/")
        .arg(destination)
        .env(SOCKET_ENV, &socket)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        // rsync gets its own process group. It forks a receiver process and starts the remote
        // shell, and a signal to rsync alone does not stop those two.
        .process_group(0)
        .kill_on_drop(true);
    let mut child = command.spawn().map_err(|source| PullError::Start { rsync: pull.rsync.clone(), source })?;
    // Declared after `child`, so that it is dropped first: the group is killed while the PID of
    // its leader is still reserved.
    let mut group = Group(child.id().and_then(|leader| Pid::from_raw(leader as i32)));

    let refusal: Arc<Mutex<Option<PullError>>> = Arc::default();
    let transport = tokio::spawn({
        let (source, node, volume, refusal) = (source.clone(), pull.node.clone(), pull.volume.clone(), refusal.clone());
        let (operation, traffic) = (purpose.operation.clone(), pull.traffic.clone());
        let pass = part.as_ref().map(|part| part.pass.to_string());
        async move {
            if let Err(e) = bridge(listener, source, node, volume, operation, pass, traffic).await {
                *refusal.lock().unwrap() = Some(e);
            }
        }
    });
    let complaints = tokio::spawn(tail(pipe(child.stderr.take()).map_err(PullError::Rsync)?));
    // rsync prints one line per entry that differed. The lines are counted and not stored,
    // because a volume may have millions of files.
    let changed = count_lines(pipe(child.stdout.take()).map_err(PullError::Rsync)?).await;
    let status = child.wait().await.map_err(PullError::Rsync)?;
    // rsync exited by itself, so it has already waited for the processes that it started.
    // Nothing is left to kill.
    group.0 = None;
    transport.abort();
    let _ = transport.await;
    let complaints = complaints.await.unwrap_or_default();
    if let Some(refusal) = refusal.lock().unwrap().take() {
        return Err(refusal);
    }
    match status.code() {
        Some(0) => Ok(changed),
        // Files vanished while rsync copied them: something writes to the volume.
        Some(VANISHED) => Ok(changed.max(1)),
        Some(PARTIAL) if part.is_some_and(|part| part.in_use) => {
            tracing::info!(volume = %pull.volume, %complaints, "a part of the volume in use left something for the pass that follows");
            Ok(changed.max(1))
        }
        _ => Err(PullError::Failed { status, complaints }),
    }
}

/// A pass over the files of a volume that the source node serves in parts. The pass exists
/// while this value exists. Dropping it closes the connection, which ends the pass on the
/// source node.
struct Listed {
    name: String,
    parts: u32,
    _remote: tokio_rustls::client::TlsStream<TcpStream>,
}

/// Asks the source node to prepare a pass over the files of the volume in `parts` parts. The
/// source node walks the tree for that, so the time depends on the size of the tree.
async fn plan_tree(pull: &Pull, source: &Source, purpose: &Purpose, parts: u32) -> Result<Listed, PullError> {
    let request = Request {
        node: pull.node.clone(),
        volume: pull.volume.clone(),
        args: Vec::new(),
        compression: Vec::new(),
        operation: purpose.operation.clone(),
        blocks: None,
        plan: Some(Plan { parts, blocks: None }),
        part: None,
    };
    let silent = |_| PullError::Silent(source.address.clone());
    let (remote, _, reply) = tokio::time::timeout(PREPARATION, ask(source, &request)).await.map_err(silent)??;
    let planned = reply.plan.ok_or_else(|| PullError::NoPlan(source.address.clone()))?;
    Ok(Listed { name: planned.pass, parts: planned.parts.clamp(1, MOST_PARTS), _remote: remote })
}

/// Copies the files of the volume in `wanted` parts at the same time. Each part is one run of
/// rsync over the names of its list. The parts delete nothing from the copy and do not see
/// files that are on no list, so a pass over the whole tree must follow. Returns how many
/// parts the source node served. Returns `None` when the source node prepared no pass: the
/// caller then copies the tree without parts.
///
/// `in_use` means that something writes to the tree during the copy. A part that could not
/// copy some of its names has then not failed.
async fn bring_parts(
    pull: &Pull,
    source: &Source,
    purpose: &Purpose,
    checksum: bool,
    wanted: u32,
    in_use: bool,
) -> Result<Option<u32>, PullError> {
    let listed = match plan_tree(pull, source, purpose, wanted).await {
        Ok(listed) => listed,
        Err(error) => {
            tracing::warn!(volume = %pull.volume, %error, "no pass over the files of the volume was planned: it is copied without parts");
            return Ok(None);
        }
    };
    let parts = listed.parts;
    tracing::info!(volume = %pull.volume, parts, checksum, "the files of the volume come in parts");
    let bwlimit_kib = share_of(pull.bwlimit_kib, parts);
    let runs = (1..=parts).map(|number| {
        let part = Part { pass: &listed.name, number, bwlimit_kib, in_use };
        run(pull, source, purpose, checksum, Some(part))
    });
    // A part that fails stops the others: their futures are dropped, which kills their
    // processes.
    let changed: u64 = futures_util::future::try_join_all(runs).await?.into_iter().sum();
    tracing::info!(volume = %pull.volume, parts, changed, "the parts of the volume have ended");
    Ok(Some(parts))
}

/// Returns whether the directory that the volume is copied into is empty. Returns `false`
/// when the directory cannot be read.
async fn empty(directory: &Path) -> bool {
    let directory = directory.to_path_buf();
    crate::blocking(move || std::fs::read_dir(directory).is_ok_and(|mut entries| entries.next().is_none())).await
}

/// Copies the volume into `pull.destination` and makes sure that the copy is complete: the
/// last pass must find nothing to transfer. Returns the number of passes.
///
/// Dropping the future stops the copy and kills the rsync that it started.
pub async fn pull(pull: &Pull, source: &Source) -> Result<u32, PullError> {
    finish(pull, source, &Purpose::default()).await
}

/// Like [`pull`], for `purpose`. When `purpose.checksum` is set, only the first pass compares
/// contents. The first pass makes every file equal to the source. A later pass finds a
/// changed file only if something writes to the volume, and such a write also changes the
/// size or the modification time of the file.
pub async fn finish(pull: &Pull, source: &Source, purpose: &Purpose) -> Result<u32, PullError> {
    for number in 1..=PASSES {
        let changed = pass(pull, source, purpose, purpose.checksum && number == 1).await?;
        tracing::info!(volume = %pull.volume, pass = number, changed, "pass over the volume");
        if changed == 0 {
            return Ok(number);
        }
    }
    Err(PullError::KeepsChanging(PASSES))
}

/// Like [`finish`], but most of the volume is copied in `parts` parts at the same time when
/// the source node prepares them. See [`bring_parts`].
///
/// - A copy that compares contents starts with a pass over the whole tree. This pass deletes
///   from the copy what was deleted from the source since an earlier copy, so that the parts
///   have enough space. The parts then compare the contents of every file of the source. The
///   passes after them compare by size and modification time, like the later passes of
///   [`finish`].
/// - Any other copy uses parts only when the destination directory is empty. When it already
///   has data, the parts would copy little.
pub async fn finish_in_parts(pull: &Pull, source: &Source, purpose: &Purpose, parts: u32) -> Result<u32, PullError> {
    if !purpose.checksum {
        if parts > 1 && empty(&pull.destination).await {
            bring_parts(pull, source, purpose, false, parts, false).await?;
        }
        return finish(pull, source, purpose).await;
    }
    if parts <= 1 {
        return finish(pull, source, purpose).await;
    }
    let changed = pass(pull, source, purpose, false).await?;
    tracing::info!(volume = %pull.volume, changed, "pass over the volume before its parts");
    if bring_parts(pull, source, purpose, true, parts, false).await?.is_none() {
        return finish(pull, source, purpose).await;
    }
    // The parts compared the contents of every file of the source. The remaining passes
    // compare by size and modification time, like the passes of a copy without `checksum`.
    let by_size_and_time = Purpose { operation: purpose.operation.clone(), checksum: false };
    finish(pull, source, &by_size_and_time).await
}

/// Like [`warm`], but most of the volume is copied in `parts` parts at the same time when the
/// copy is still empty and the source node prepares them. See [`bring_parts`]. The parts
/// replace the first pass. A copy that is made this way must end with a pass that compares
/// contents. See the design of the copy in parts, `docs/design/parallel-copy.md`.
pub async fn warm_in_parts(
    pull: &Pull,
    source: &Source,
    purpose: &Purpose,
    passes: u32,
    parts: u32,
) -> Result<(), PullError> {
    if parts > 1
        && empty(&pull.destination).await
        && bring_parts(pull, source, purpose, false, parts, true).await?.is_some()
    {
        return warm(pull, source, purpose, passes.saturating_sub(1).max(1)).await;
    }
    warm(pull, source, purpose, passes).await
}

/// Copies the volume into `pull.destination` while the volume is in use. It runs `passes`
/// passes. Each pass copies what changed during the previous one, and no pass has to find
/// nothing to transfer. Files that vanish during a pass are not an error. The result is not a
/// complete copy of the volume: a later [`finish`] starts from it.
pub async fn warm(pull: &Pull, source: &Source, purpose: &Purpose, passes: u32) -> Result<(), PullError> {
    for number in 1..=passes {
        let changed = pass(pull, source, purpose, false).await?;
        tracing::info!(volume = %pull.volume, pass = number, changed, "warm pass over the volume");
    }
    Ok(())
}

/// A copy of a volume between two directories of one node. There is no network in between,
/// so there is no TLS, no compression and no bandwidth limit.
#[derive(Clone, Debug)]
pub struct Local {
    /// The rsync binary.
    pub rsync: PathBuf,
    pub volume: String,
    /// The directory of the volume.
    pub source: PathBuf,
    /// The directory that the volume is copied into.
    pub destination: PathBuf,
    /// The source is the root of its own ext4 filesystem. Its `lost+found` belongs to the
    /// filesystem, not to the volume, and is not copied.
    pub source_is_ext4: bool,
    /// The destination is the root of its own ext4 filesystem. No pass deletes its
    /// `lost+found`.
    pub destination_is_ext4: bool,
}

impl Local {
    /// Returns the rsync filters for the `lost+found` of the two roots: hide it in the source,
    /// protect it in the destination.
    fn filters(&self) -> Vec<&'static str> {
        let mut filters = Vec::new();
        if self.source_is_ext4 {
            filters.push("--filter=H /lost+found");
        }
        if self.destination_is_ext4 {
            filters.push("--filter=P /lost+found");
        }
        filters
    }

    /// Returns whether `failed` means that the copy does not fit into its destination: by its
    /// bytes or, as [`Local::out_of_files`] tells, by the number of its files.
    pub fn lacks_room(failed: &PullError) -> bool {
        match failed {
            // rsync exits with this code when a write to a file fails.
            PullError::Failed { status, .. } => status.code() == Some(FILE_IO),
            PullError::Full { .. } | PullError::OutOfFiles { .. } => true,
            _ => false,
        }
    }

    /// Returns whether `failed` means that the copy has more files than its destination can
    /// hold.
    pub fn out_of_files(failed: &PullError) -> bool {
        matches!(failed, PullError::OutOfFiles { .. })
    }

    /// Returns the error for a pass that rsync ended with [`PARTIAL`]. rsync uses this code
    /// when it could not create a file, and also for other failures, and it removes nothing
    /// that it created. The messages of rsync do not tell these cases apart, so the function
    /// looks at the filesystem of the copy:
    ///
    /// - An ext4 that cannot create a file has no free inodes: [`PullError::OutOfFiles`].
    /// - An XFS still has free inodes then, but almost no free bytes: [`PullError::Full`]. XFS
    ///   creates a file only when it has space for what the file needs besides its contents.
    ///   So files that are smaller than the free space fail when they are created, and no
    ///   write to a file fails.
    fn partial(&self, status: std::process::ExitStatus, complaints: String) -> PullError {
        match crate::pool::stats(&self.destination) {
            Ok(stats) if stats.available_bytes < NO_ROOM_BELOW => PullError::Full { status, complaints },
            Ok(stats) if stats.total_inodes > 0 && stats.free_inodes == 0 => {
                PullError::OutOfFiles { status, complaints }
            }
            _ => PullError::Failed { status, complaints },
        }
    }
}

/// A destination with less free space than this, in bytes, is full when a pass could not
/// create a file in it. An XFS of 320 MiB and an XFS of 2 GiB both stopped creating files of
/// 4 KiB when 200 to 240 KiB were free.
const NO_ROOM_BELOW: u64 = 1 << 20;

/// The rsync exit code for an error in file I/O.
const FILE_IO: i32 = 11;

/// Runs rsync once from the directory of the volume into its copy. Returns how many entries
/// of the copy it changed.
async fn local_pass(local: &Local, checksum: bool) -> Result<u64, PullError> {
    let (mut source, mut destination) =
        (local.source.as_os_str().to_os_string(), local.destination.as_os_str().to_os_string());
    source.push("/");
    destination.push("/");
    let mut command = Command::new(&local.rsync);
    command
        .args(checking_options(0, checksum))
        .args(local.filters())
        .arg(source)
        .arg(destination)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        // rsync gets its own process group. It forks a receiver process, and a signal to rsync
        // alone does not stop that process.
        .process_group(0)
        .kill_on_drop(true);
    let mut child = command.spawn().map_err(|source| PullError::Start { rsync: local.rsync.clone(), source })?;
    let mut group = Group(child.id().and_then(|leader| Pid::from_raw(leader as i32)));
    let complaints = tokio::spawn(tail(pipe(child.stderr.take()).map_err(PullError::Rsync)?));
    let changed = count_lines(pipe(child.stdout.take()).map_err(PullError::Rsync)?).await;
    let status = child.wait().await.map_err(PullError::Rsync)?;
    group.0 = None;
    let complaints = complaints.await.unwrap_or_default();
    match status.code() {
        Some(0) => Ok(changed),
        // Files vanished while rsync copied them: something writes to the volume.
        Some(VANISHED) => Ok(changed.max(1)),
        Some(PARTIAL) => Err(local.partial(status, complaints)),
        _ => Err(PullError::Failed { status, complaints }),
    }
}

/// Like [`warm`], between two directories of one node.
pub async fn local_warm(local: &Local, passes: u32) -> Result<(), PullError> {
    for number in 1..=passes {
        let changed = local_pass(local, false).await?;
        tracing::info!(volume = %local.volume, pass = number, changed, "warm pass over the volume, on its node");
    }
    Ok(())
}

/// Like [`finish`], between two directories of one node. The first pass compares contents
/// when `checksum` is true. The last pass must find nothing to transfer. Returns the number
/// of passes.
pub async fn local_finish(local: &Local, checksum: bool) -> Result<u32, PullError> {
    for number in 1..=PASSES {
        let changed = local_pass(local, checksum && number == 1).await?;
        tracing::info!(volume = %local.volume, pass = number, changed, "pass over the volume, on its node");
        if changed == 0 {
            return Ok(number);
        }
    }
    Err(PullError::KeepsChanging(PASSES))
}

/// Implements `local-path-csi rsh <host> <command...>`, which rsync runs as its remote shell.
/// It sends the command to the agent and relays standard input and output to it. Returns the
/// exit code.
pub fn rsh(args: &[String]) -> i32 {
    use std::fs::File;
    use std::io::Write;
    use std::os::fd::AsFd;
    use std::os::linux::net::SocketAddrExt;
    use std::os::unix::net::{SocketAddr, UnixStream};

    let run = || -> io::Result<()> {
        let name = std::env::var(SOCKET_ENV)
            .map_err(|_| io::Error::other(format!("{SOCKET_ENV} is not set: rsh is started by the agent only")))?;
        let mut socket = UnixStream::connect_addr(&SocketAddr::from_abstract_name(name)?)?;
        // The first argument is the host that rsync was given. It is a placeholder.
        let body = serde_json::to_vec(&args.iter().skip(1).collect::<Vec<_>>())?;
        socket.write_all(&(body.len() as u32).to_be_bytes())?;
        socket.write_all(&body)?;
        // Duplicate the descriptors and use the duplicates directly. The standard output of the
        // standard library holds bytes back until a line ends, and the stream of rsync has no
        // lines.
        let mut input = File::from(io::stdin().as_fd().try_clone_to_owned()?);
        let mut output = File::from(io::stdout().as_fd().try_clone_to_owned()?);
        // rsync gives its remote shell non-blocking pipes. A write to a full pipe would fail
        // instead of waiting until rsync reads. So make the pipes blocking.
        for descriptor in [&input, &output] {
            let flags = rustix::fs::fcntl_getfl(descriptor)?;
            rustix::fs::fcntl_setfl(descriptor, flags - OFlags::NONBLOCK)?;
        }
        let mut upstream = socket.try_clone()?;
        std::thread::spawn(move || {
            let _ = io::copy(&mut input, &mut upstream);
            let _ = upstream.shutdown(std::net::Shutdown::Write);
        });
        io::copy(&mut socket, &mut output)?;
        output.flush()
    };
    match run() {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("local-path-csi rsh: {e}");
            1
        }
    }
}

/// An agent that serves one file as the blocks of a volume, for the tests of this crate.
#[cfg(test)]
pub(crate) mod served {
    use super::*;

    /// Serves the whole file `device` as blocks, in one stream or in parts, to any node and
    /// for any volume name.
    pub(crate) struct OneFile {
        pub device: PathBuf,
        pub size_bytes: u64,
        /// One entry per pass whose cleanup ran: whether this process still had the file open at
        /// that moment.
        pub open_when_put_away: Arc<Mutex<Vec<bool>>>,
    }

    /// Returns whether this process has `path` open.
    pub(crate) fn has_open(path: &Path) -> bool {
        let open = std::fs::read_dir("/proc/self/fd").unwrap();
        open.filter_map(|entry| std::fs::read_link(entry.ok()?.path()).ok()).any(|file| file == path)
    }

    impl Gate for OneFile {
        type Refusal = String;

        async fn admit(&self, _node: &str, _certificate: &[u8], volume: &str) -> Result<PathBuf, String> {
            Err(format!("volume {volume} is not given out as files"))
        }

        async fn admit_blocks(
            &self,
            _node: &str,
            _certificate: &[u8],
            _volume: &str,
            _operation: &str,
            asked: &blocks::Asked,
        ) -> Result<Outgoing, String> {
            let base = asked.compare.then(|| "token".to_string());
            let described = blocks::Described { token: "token".into(), base, size_bytes: self.size_bytes };
            let changes = vec![blocks::Change::Write(blocks::Range { offset: 0, length: self.size_bytes })];
            let (device, put_away) = (self.device.clone(), self.open_when_put_away.clone());
            Ok(Outgoing {
                pass: blocks::Pass { described, device: self.device.clone(), changes },
                after: Box::new(move || put_away.lock().unwrap().push(has_open(&device))),
            })
        }

        async fn admit_part(
            &self,
            _node: &str,
            _certificate: &[u8],
            _volume: &str,
            _operation: &str,
        ) -> Result<(), String> {
            Ok(())
        }
    }

    /// Starts an agent that serves `device` without compression. Returns its address with its
    /// TLS configuration, and the list that it fills when the cleanup of a pass runs.
    pub(crate) async fn serve_file(device: &Path, size_bytes: u64) -> (Source, Arc<Mutex<Vec<bool>>>) {
        let (holder, receiver) = (tls::Identity::generate().unwrap(), tls::Identity::generate().unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let open_when_put_away = Arc::new(Mutex::new(Vec::new()));
        let gate = OneFile { device: device.to_path_buf(), size_bytes, open_when_put_away: open_when_put_away.clone() };
        let server = holder.server_config(Arc::new(|_| true)).unwrap();
        tokio::spawn(serve(listener, server, Arc::new(gate), "rsync".into(), None));
        let tls = receiver.client_config(holder.certificate_pem()).unwrap();
        (Source { address, tls }, open_when_put_away)
    }

    /// Creates a file of `size_bytes` whose bytes differ along the file, in its own directory.
    /// Returns its path.
    pub(crate) fn file(test: &str, size_bytes: u64) -> PathBuf {
        let directory = std::env::temp_dir().join(format!("local-path-csi-served-{}-{test}", std::process::id()));
        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory).unwrap();
        let bytes: Vec<u8> = (0..size_bytes).map(|i| (i.wrapping_mul(2654435761) >> 9) as u8 | 1).collect();
        std::fs::write(directory.join("volume"), bytes).unwrap();
        directory.join("volume")
    }

    /// Returns the request of node `b` for volume `pv-1` and operation `op-1`.
    pub(crate) fn asking(compare: bool) -> Blocks {
        Blocks {
            node: "b".into(),
            volume: "pv-1".into(),
            operation: "op-1".into(),
            asked: blocks::Asked { have: compare.then(|| "token".to_string()), compare, limit_kib: 0 },
            traffic: Arc::default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(text: &str) -> Vec<String> {
        text.split(' ').map(str::to_string).collect()
    }

    #[test]
    fn sender_is_started_with_the_directory_of_the_gate_not_of_the_request() {
        let asked =
            args("rsync --server --sender -lWHogDtpAXrSe.iLsfxCIvu --bwlimit=1000 --timeout=300 --numeric-ids . /etc/");
        let command = sender_command(&asked, Path::new("/mnt/pool/volumes/pv-1/data")).unwrap();
        let expected = args(
            "rsync --server --sender -lWHogDtpAXrSe.iLsfxCIvu --bwlimit=1000 --timeout=300 --numeric-ids . /mnt/pool/volumes/pv-1/data/",
        );
        assert_eq!(command, expected.iter().map(OsString::from).collect::<Vec<_>>());
    }

    #[test]
    fn anything_but_a_plain_sender_is_refused() {
        let directory = Path::new("/mnt/pool/volumes/pv-1/data");
        for asked in [
            // A receiver: it would write into the volume.
            "rsync --server -lWHogDtpAXrSe.iLsfxCIvu --numeric-ids . /x/",
            // Another program.
            "sh --server --sender -c . /x/",
            // Options that a fetch never uses.
            "rsync --server --sender -logDtpr --remove-source-files . /x/",
            "rsync --server --sender -logDtpr --files-from=/etc/shadow . /x/",
            "rsync --server --sender -logDtpr --bwlimit=1;reboot . /x/",
            "rsync --server --sender -logDtpr - . /x/",
            // The sender would read its real arguments, including the path, from the connection.
            "rsync --server --sender -s . /x/",
            "rsync --server --sender -se.LsfxCIvu . /x/",
            "rsync --server --sender -logDtprse.iLsfxCIvu . /x/",
            "rsync --server --sender -logDtpre.iLsfxCIvu -s . /x/",
            // It would follow symbolic links out of the volume.
            "rsync --server --sender -L . /x/",
            "rsync --server --sender -logDtprLe.iLsfxCIvu . /x/",
            "rsync --server --sender -logDtprk . /x/",
            "rsync --server --sender -logDtprK . /x/",
            // Any other short option that a fetch never uses.
            "rsync --server --sender -logDtprz . /x/",
            "rsync --server --sender -e.iLsfxCIvu;reboot . /x/",
            // No options at all, and an empty command.
            "rsync --server --sender",
            "",
        ] {
            assert!(sender_command(&args(asked), directory).is_err(), "{asked}");
        }
        for flag in ['s', 'L', 'k', 'K'] {
            assert!(!SENDER_FLAGS.contains(flag), "{flag}");
        }
    }

    #[tokio::test]
    async fn lines_are_counted_whatever_bytes_they_are_made_of() {
        assert_eq!(count_lines(&b""[..]).await, 0);
        assert_eq!(count_lines(&b">f+++++++++ a\n>f+++++++++ b\n"[..]).await, 2);
        // A Latin-1 file name between two ASCII names. It is not valid UTF-8 and is still one
        // line of three.
        assert_eq!(count_lines(&b">f+++++++++ a\n>f+++++++++ caf\xe9\xff\n>f+++++++++ b\n"[..]).await, 3);
        assert_eq!(count_lines(&b"a\nb"[..]).await, 2, "a last line without its end");
        // More data than one read returns.
        let many = b"cd+++++++++ directory/\n".repeat(100_000);
        assert_eq!(count_lines(&many[..]).await, 100_000);
    }

    #[tokio::test]
    async fn complaints_are_read_to_the_end_whatever_bytes_they_are_made_of() {
        assert_eq!(tail(&b""[..]).await, "");
        assert_eq!(tail(&b"one\ntwo\r\nthree"[..]).await, "one; two; three");
        // The file name is in Latin-1. The message after it must not be lost.
        let complaints = &b"rsync: open \"caf\xe9\" failed: Permission denied (13)\nrsync error: some files could not be transferred (code 23)\n"[..];
        assert_eq!(
            tail(complaints).await,
            "rsync: open \"caf\u{fffd}\" failed: Permission denied (13); rsync error: some files could not be transferred (code 23)"
        );
        let many: Vec<u8> = (1..=9).flat_map(|n| format!("line {n}\n").into_bytes()).collect();
        assert_eq!(tail(&many[..]).await, "line 5; line 6; line 7; line 8; line 9", "the last five");
    }

    #[tokio::test]
    async fn connection_between_two_agents_is_asked_whether_the_other_side_is_there() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let connecting = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (accepted, _) = listener.accept().await.unwrap();
        for stream in [&connecting, &accepted] {
            let socket = socket2::SockRef::from(stream);
            assert!(!socket.keepalive().unwrap(), "a socket is not kept alive unless asked");
            keep_alive(stream).unwrap();
            assert!(socket.keepalive().unwrap());
            // A dead peer is detected after 60 + 3 * 10 seconds without traffic.
            assert_eq!(socket.tcp_keepalive_time().unwrap(), Duration::from_secs(60));
            assert_eq!(socket.tcp_keepalive_interval().unwrap(), Duration::from_secs(10));
            assert_eq!(socket.tcp_keepalive_retries().unwrap(), 3);
        }
    }

    #[test]
    fn capabilities_of_the_receiver_are_not_options() {
        let directory = Path::new("/mnt/pool/volumes/pv-1/data");
        // After `e`, the letters `s` and `L` are capabilities of the receiver, not options.
        for asked in [
            "rsync --server --sender -lWHogDtpAXrSe.iLsfxCIvu . /x/",
            "rsync --server --sender -logDtpre.LsfxC . /x/",
            "rsync --server --sender -e31.14 --numeric-ids . /x/",
        ] {
            assert!(sender_command(&args(asked), directory).is_ok(), "{asked}");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn part_is_given_only_for_the_copy_its_pass_was_planned_for() {
        let device = served::file("planned-for", 1 << 20);
        let (source, _) = served::serve_file(&device, 1 << 20).await;
        let pass = plan_blocks(&served::asking(false), 1, &source).await.unwrap();
        // The gate of this test admits every request for a part. The refusals come from the
        // check against the pass.
        let part = |node: &str, volume: &str, operation: &str, pass: &str| Request {
            node: node.into(),
            volume: volume.into(),
            args: Vec::new(),
            compression: Vec::new(),
            operation: Some(operation.into()),
            blocks: None,
            plan: None,
            part: Some(pass.into()),
        };
        let refusal = |request: Request| {
            let source = source.clone();
            async move {
                match ask(&source, &request).await {
                    Err(PullError::Refused(refusal)) => refusal,
                    Err(other) => panic!("{other}"),
                    Ok(_) => panic!("a part was given out for {request:?}"),
                }
            }
        };
        let another = format!("the pass {} was planned for another copy", pass.name);
        assert_eq!(refusal(part("b", "pv-2", "op-1", &pass.name)).await, another);
        assert_eq!(refusal(part("b", "pv-1", "op-2", &pass.name)).await, another);
        assert_eq!(refusal(part("c", "pv-1", "op-1", &pass.name)).await, another);
        assert_eq!(refusal(part("b", "pv-1", "op-1", "no-such")).await, "no pass no-such is planned here");
        assert!(ask(&source, &part("b", "pv-1", "op-1", &pass.name)).await.is_ok());
        // A pass that has ended serves no part.
        let name = pass.name.clone();
        drop(pass);
        for _ in 0..500 {
            if matches!(ask(&source, &part("b", "pv-1", "op-1", &name)).await, Err(PullError::Refused(_))) {
                std::fs::remove_dir_all(device.parent().unwrap()).unwrap();
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("a part of a pass that is over is still given out");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn snapshot_is_put_away_only_when_no_part_reads_it_any_more() {
        // The file is larger than the buffers between the two nodes, so the part that sends it
        // has to wait for a reader.
        let size = 64 << 20;
        let device = served::file("put-away", size);
        let (source, put_away) = served::serve_file(&device, size).await;
        let pass = plan_blocks(&served::asking(false), 1, &source).await.unwrap();
        // Nobody reads this part, so the source node keeps the file open and waits.
        let part = pass.part().await.unwrap();
        for _ in 0..500 {
            if served::has_open(&device) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(served::has_open(&device), "the part does not read the snapshot");
        assert!(put_away.lock().unwrap().is_empty());
        // Drop the pass while its part still exists.
        drop(pass);
        for _ in 0..500 {
            if !put_away.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(*put_away.lock().unwrap(), [false], "once, and with nobody reading");
        drop(part);
        std::fs::remove_dir_all(device.parent().unwrap()).unwrap();
    }

    /// The command that rsync 3.5.2 sends to the source node for [`part_options`] of part 3.
    const PART: &str = "rsync --server --sender -lWHogDtpAXRSe.LsfxCIvu --timeout=300 --ignore-missing-args \
                        --numeric-ids --files-from 3 --from0 . volume/";

    fn list(part: u32) -> Option<PathBuf> {
        (1..=4).contains(&part).then(|| PathBuf::from(format!("/pool/lists/pass/{part}")))
    }

    #[test]
    fn sender_of_a_part_reads_the_list_of_the_pass_and_the_directory_of_the_gate() {
        let command = part_command(&args(PART), Path::new("/pool/volumes/pv-1/data"), list).unwrap();
        let command: Vec<&str> = command.iter().map(|word| word.to_str().unwrap()).collect();
        let expected = "rsync --server --sender -lWHogDtpAXRSe.LsfxCIvu --timeout=300 --ignore-missing-args \
                        --numeric-ids --files-from /pool/lists/pass/3 --from0 . /pool/volumes/pv-1/data/";
        assert_eq!(command, expected.split_whitespace().collect::<Vec<_>>());
        // With `--checksum`, a bandwidth limit, and the number after an equals sign.
        let checking = PART.replace("XRS", "XRcS").replace("--files-from 3", "--bwlimit=100 --files-from=4");
        let command = part_command(&args(&checking), Path::new("/d"), list).unwrap();
        assert!(command.windows(2).any(|pair| pair[0] == "--files-from" && pair[1] == "/pool/lists/pass/4"));
    }

    #[test]
    fn part_is_asked_for_by_its_number_and_by_nothing_else() {
        let refused = |command: &str| part_command(&args(command), Path::new("/d"), list).unwrap_err();
        // A path is never accepted, whatever it is.
        for path in ["/etc/shadow", "../1", "1/../../x", "", "-1", "+1", "1x"] {
            let asked = PART.replace("--files-from 3", &format!("--files-from={path}"));
            assert_eq!(refused(&asked), BadCommand::NoList, "{path:?}");
        }
        assert_eq!(refused(&PART.replace("--files-from 3", "--files-from /etc/shadow")), BadCommand::NoList);
        // A part that the pass does not have.
        assert_eq!(refused(&PART.replace("--files-from 3", "--files-from 5")), BadCommand::NoPart(5));
        assert_eq!(refused(&PART.replace("--files-from 3", "--files-from 0")), BadCommand::NoPart(0));
        // Exactly one list, with names that end with a zero byte and are relative to the directory.
        assert_eq!(refused(&PART.replace("--from0", "--files-from 2 --from0")), BadCommand::NoList);
        assert_eq!(refused(&PART.replace(" --from0", "")), BadCommand::NoList);
        assert_eq!(refused(&PART.replace(" --files-from 3", "")), BadCommand::NoList);
        assert_eq!(refused(&PART.replace("XRS", "XS")), BadCommand::NoList);
        // No walk of the tree, no arguments from the connection, no symbolic links followed.
        for (flag, cluster) in [("r", "-lWHogDtpAXRrSe.LsfxCIvu"), ("s", "-lWHogDtpAXRsS"), ("L", "-LlWHogDtpAXRS")] {
            let asked = PART.replace("-lWHogDtpAXRSe.LsfxCIvu", cluster);
            assert_eq!(refused(&asked), BadCommand::Option(cluster.to_string()), "{flag}");
        }
        assert_eq!(
            refused(&PART.replace("--from0", "--from0 --copy-links")),
            BadCommand::Option("--copy-links".into())
        );
        assert_eq!(refused("rsync --server -R --files-from 1 --from0 . x"), BadCommand::NotASender);
        // An option that takes the next argument as its value would take the dot. The sender
        // would then read the names of the list relative to the directory it was started in.
        for cluster in ["-e", "-lWHogDtpAXRSe"] {
            let asked = format!("{} {cluster} . volume/", PART.trim_end_matches(" . volume/"));
            assert_eq!(refused(&asked), BadCommand::Option(cluster.to_string()));
            let whole = format!("rsync --server --sender -lWHogDtpAXrSe.LsfxCIvu {cluster} . /x/");
            assert_eq!(sender_command(&args(&whole), Path::new("/d")), Err(BadCommand::Option(cluster.to_string())));
        }
        // A request for a whole tree must not have a list.
        assert!(sender_command(&args(PART), Path::new("/d")).is_err());
    }

    #[test]
    fn parts_share_the_limit_of_their_copy() {
        assert_eq!(share_of(0, 4), 0, "no limit is no limit for a part either");
        assert_eq!(share_of(10240, 4), 2560);
        assert_eq!(share_of(10240, 1), 10240);
        assert_eq!(share_of(3, 4), 1, "a share of zero would be no limit");
        assert_eq!(share_of(100, 0), 100);
    }

    #[test]
    fn part_is_fetched_with_what_its_sender_is_let_through_with() {
        let options = part_options(0, false, 3);
        assert!(!options.iter().any(|option| option == "--delete"), "a list names nothing that is gone: {options:?}");
        for expected in ["--files-from=:3", "--from0", "--ignore-missing-args", "-aHAXS", "--numeric-ids"] {
            assert!(options.iter().any(|option| option == expected), "{expected} is not among {options:?}");
        }
        assert!(part_options(50, true, 1).iter().any(|option| option == "--checksum"));
        assert!(part_options(50, true, 1).iter().any(|option| option == "--bwlimit=50"));
    }
}
