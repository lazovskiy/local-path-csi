//! How the data of a volume travels from one node to another.
//!
//! The node that receives runs `rsync`, the node that holds the data runs `rsync --server
//! --sender`, and the two talk through a TLS connection between the agents instead of a remote
//! shell:
//!
//! ```text
//! receiving node                                         node with the data
//! rsync -e "local-path-csi rsh" ── unix socket ── agent ══ TLS ══ agent ── rsync --server --sender
//! ```
//!
//! `local-path-csi rsh` is the "remote shell" rsync starts: it only joins its standard streams to a
//! socket of the agent on the same node. The keys never leave the agents.
//!
//! Between the agents the data of the volume is compressed, when the node that holds it is set
//! to and the receiving one can unpack it: see [`crate::compression`].
//!
//! A volume that is a block device does not travel as files: the node that holds it sends the
//! blocks its copy lacks through the same connection, and no rsync runs on either side. What
//! the stream is made of is in [`crate::blocks`]; here are its two ends.
//!
//! The serving side takes nothing on trust: who asks is settled by the certificate, what is
//! given out by the [`Gate`], and the path of the request is replaced by the one the gate names.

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

/// Environment variable that tells `local-path-csi rsh` the socket of its agent.
pub const SOCKET_ENV: &str = "LOCAL_PATH_CSI_RSH_SOCKET";

/// A message before the stream of rsync: nothing in it is large.
const FRAME_LIMIT: u32 = 64 << 10;

/// How long one side waits for the other to say who it is and what it wants.
const HANDSHAKE: Duration = Duration::from_secs(20);

/// Seconds without a byte after which rsync gives up on its peer: a node that went dark must not
/// hold a copy forever. An end of a stream of blocks waits as long for the other.
const IO_TIMEOUT_SECONDS: u64 = 300;

/// How long the node that holds a volume may take to make a snapshot of it and to learn what
/// the copy lacks, before it says what it sends.
const PREPARATION: Duration = Duration::from_secs(180);

/// Bytes of a stream of blocks that wait between the task that talks to the other node and
/// the thread that reads or writes the device.
const PIPE: usize = 4 << 20;

/// How long a connection between two agents may be silent before the kernel asks the other
/// side whether it is still there, how often it asks again, and how many questions without an
/// answer end the connection. A node that went dark sends no FIN: without the questions the
/// side that only reads would wait for the timeout of rsync, five minutes; with them, a minute
/// and a half.
const KEEPALIVE_IDLE: Duration = Duration::from_secs(60);
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
const KEEPALIVE_PROBES: u32 = 3;

/// Has the kernel watch over `stream`, a connection to the agent of another node.
fn keep_alive(stream: &TcpStream) -> io::Result<()> {
    let keepalive = socket2::TcpKeepalive::new()
        .with_time(KEEPALIVE_IDLE)
        .with_interval(KEEPALIVE_INTERVAL)
        .with_retries(KEEPALIVE_PROBES);
    socket2::SockRef::from(stream).set_tcp_keepalive(&keepalive)
}

/// How long a sender may go on after the node it sends to has closed the connection: at the end
/// of a copy it has nothing left but to end.
const LAST_WORDS: Duration = Duration::from_secs(5);

/// A copy is complete when a pass over it finds nothing to transfer. More passes than this over
/// a volume that is not in use mean that it is in use.
const PASSES: u32 = 5;

/// rsync exit code "some files vanished before they could be transferred".
const VANISHED: i32 = 24;

/// What the receiving agent asks of the agent that holds the data.
#[derive(Serialize, Deserialize, Debug)]
struct Request {
    /// Node that asks.
    node: String,
    volume: String,
    /// The command rsync wants to run on the far side.
    args: Vec<String>,
    /// The ways of compression the receiving agent can unpack.
    #[serde(default)]
    compression: Vec<String>,
    /// The LocalCSIAgentOperation the copy is made for. An agent before operations names none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    operation: Option<String>,
    /// The volume is asked for as blocks, and `args` are of no use.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    blocks: Option<blocks::Asked>,
    /// A pass is to be prepared and given out in parts: no data follows, and the pass lives
    /// for as long as this connection is open. `args` and `blocks` are of no use.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    plan: Option<Plan>,
    /// A part of the pass of this name is asked for. `args` and `blocks` are of no use.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    part: Option<String>,
}

/// What the receiving agent asks to be planned.
#[derive(Serialize, Deserialize, Debug, Clone)]
struct Plan {
    /// How many parts the receiving agent wants.
    parts: u32,
    /// The volume is asked for as blocks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    blocks: Option<blocks::Asked>,
}

/// What the agent that holds the data has planned.
#[derive(Serialize, Deserialize, Debug, Clone)]
struct Planned {
    /// The name the parts are asked for by.
    pass: String,
    /// How many parts are worth asking for: not more than was wanted.
    parts: u32,
}

/// The most parts a pass is given out in, whatever is asked for.
pub const MOST_PARTS: u32 = 64;

#[derive(Serialize, Deserialize, Debug)]
struct Reply {
    /// Why the volume is not given out.
    error: Option<String>,
    /// How the stream that follows is compressed: one of the ways the request named, or none.
    #[serde(default)]
    compression: Option<String>,
    /// What the stream of blocks that follows brings.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    blocks: Option<blocks::Described>,
    /// The pass that was planned.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    plan: Option<Planned>,
}

impl Reply {
    fn refusal(why: String) -> Self {
        Self { error: Some(why), compression: None, blocks: None, plan: None }
    }
}

/// A volume that is given out as blocks.
pub struct Outgoing {
    pub pass: blocks::Pass,
    /// What is to be done when the stream is over, however it ended. It waits for a disk.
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

/// The short options a receiver of this driver sends to the far side: what `-aHAXS --whole-file`
/// and `--checksum` of [`fetch_options`] come to there. None of them takes a value, and none of
/// them makes the sender read anything but the directory it is given. Not among them, and never to be:
/// `s` (the sender would read its real arguments, the path included, from the connection),
/// `L`, `k` and `K` (it would follow symbolic links out of the volume).
pub const SENDER_FLAGS: &str = "lWHogDtpAXrcS";

/// The short options the sender of a part of a tree is started with: those of [`SENDER_FLAGS`]
/// with `R` in place of `r`. The sender goes by a list of names, each relative to the
/// directory, and does not walk the tree.
pub const PART_FLAGS: &str = "lWHogDtpAXRcS";

/// Whether `option` is a cluster of short options a volume is fetched with. `e` takes the rest
/// of the cluster as its value: the capabilities of the receiver, which are not options.
fn known_cluster(option: &str) -> bool {
    cluster_of(option, SENDER_FLAGS).is_some()
}

/// The flags of `option` when it is a cluster of short options out of `known`, with the
/// capabilities of the receiver left out.
///
/// An `e` with nothing after it is no such cluster: rsync would take the next argument for its
/// value - the dot before the directory - and the sender would then read the names it is given
/// from where it was started, not from the directory.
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

/// Why the command a node asks for is not run.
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

/// Turns the command a receiving rsync asks for into the one that is run. Only a sender is ever
/// started, only with options a receiver of this driver sends, and the directory is not the
/// one of the request but `directory`.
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
    // The trailing slash: the contents of the directory, not the directory.
    let mut source = directory.as_os_str().to_os_string();
    source.push("/");
    command.push(source);
    Ok(command)
}

/// Turns the command a receiving rsync asks for a part of a pass with into the one that is run.
/// As with [`sender_command`], only a sender is started, only with options a receiver of this
/// driver sends, over `directory` and not the one of the request. Of the list the request
/// names only the number of its part is taken: `list` says where the list of that part is, and
/// a path of the request is never read.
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
                // The number comes as the next argument, or after an equals sign.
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
    // A list of names that are ended by a zero byte and relative to the directory, or nothing.
    if !listed || !ended_by_zero || !relative {
        return Err(BadCommand::NoList);
    }
    command.push(".".into());
    let mut source = directory.as_os_str().to_os_string();
    source.push("/");
    command.push(source);
    Ok(command)
}

/// A volume that is given out as a tree of files, in parts.
pub struct Tree {
    /// The directory of the volume.
    pub directory: PathBuf,
    /// The directory the lists of its passes are kept in: outside the volume.
    pub lists: PathBuf,
}

/// Decides who may fetch what.
pub trait Gate: Send + Sync + 'static {
    /// Why a volume is not given out. It is told, as a text, to the node that asked.
    type Refusal: fmt::Display + Send;

    /// `node` presented `certificate` (DER) and asks for `volume`. Returns the directory to give
    /// out, or the reason for the refusal.
    fn admit(
        &self,
        node: &str,
        certificate: &[u8],
        volume: &str,
    ) -> impl Future<Output = Result<PathBuf, Self::Refusal>> + Send;

    /// The same for a copy `node` makes for `operation`, a LocalCSIAgentOperation: what is given
    /// out may depend on what the operation asks for. Goes by [`Gate::admit`] unless a gate knows
    /// better.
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

    /// The same for a volume `node` asks for as blocks: the snapshot to send and what the copy
    /// lacks of it, or the reason for the refusal as the node that asked is told it. A gate
    /// that keeps no volume as a block device gives none out as one.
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

    /// The same for a volume `node` asks a pass over the files of to be planned for: the
    /// directory to give out and where the lists of the pass are kept, or the reason for the
    /// refusal as the node that asked is told it. A gate that plans no pass gives none.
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

    /// Whether `node` may have a part of a pass over `volume` that was planned for `operation`.
    /// Nothing is prepared: the pass was, when it was planned. A gate that plans no pass gives
    /// out no part of one.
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

/// A pass that is given out in parts, for as long as the connection of its plan is open.
struct Planning {
    node: String,
    volume: String,
    operation: String,
    given: Given,
    /// Becomes true when the pass is over: its parts stop.
    over: tokio::sync::watch::Receiver<bool>,
    /// Gone when nothing reads the snapshot for this pass any more.
    _reading: tokio::sync::mpsc::Sender<()>,
}

/// What the parts of a pass bring.
enum Given {
    /// Chunks of the queue of a snapshot.
    Blocks {
        /// The device of the snapshot.
        device: PathBuf,
        queue: blocks::Queue,
        compare: bool,
        /// KiB per second each part may take of the network; zero is no limit.
        limit_kib: u64,
    },
    /// The files of a directory that the list of the part names. The lists are removed when
    /// nothing holds the pass any more.
    Tree { directory: PathBuf, lists: tree::Lists },
}

/// What each of `parts` parts of a copy may take of `limit_kib`, the KiB per second of the whole
/// copy. Zero is no limit, so a share is never zero unless the limit is.
fn share_of(limit_kib: u64, parts: u32) -> u64 {
    match limit_kib {
        0 => 0,
        limit => (limit / u64::from(parts.max(1))).max(1),
    }
}

/// The passes this agent gives out in parts, by their names.
type Passes = Arc<Mutex<HashMap<String, Arc<Planning>>>>;

fn passes_of(passes: &Passes) -> std::sync::MutexGuard<'_, HashMap<String, Arc<Planning>>> {
    passes.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// An end of a stream of the runtime for code that waits for a disk: every call waits on the
/// runtime for the bytes, and gives up on an end that stays silent for too long.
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

/// Serves volumes to the agents of other nodes, until the process is stopped. `zstd_level` is
/// the level the data is compressed with on its way; `None` sends it as it is.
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
        // Without it the transfer still works, and ends on the timeout of rsync as before.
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
    // A refusal crosses the wire as a text, whatever it was here.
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

/// Starts the sender `command` of rsync, with its three streams kept; in the directory `within`
/// when one is given.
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

/// Tells the node that asked that its sender runs, and joins the sender `child` to it until
/// one of them ends, or until `over` says that the pass the sender is a part of has ended.
async fn send_files(
    mut stream: tokio_rustls::server::TlsStream<TcpStream>,
    mut child: tokio::process::Child,
    request: &Request,
    zstd_level: Option<i32>,
    over: Option<tokio::sync::watch::Receiver<bool>>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // An agent that does not name zstd is one that cannot unpack it.
    let zstd_level = zstd_level.filter(|_| request.compression.iter().any(|way| way == compression::ZSTD));
    let reply =
        Reply { error: None, compression: zstd_level.map(|_| compression::ZSTD.to_string()), blocks: None, plan: None };
    write_frame(&mut stream, &reply).await?;
    tracing::info!(node = %request.node, volume = %request.volume, ?zstd_level, "giving out the volume");

    let (mut stdin, mut stdout) = (pipe(child.stdin.take())?, pipe(child.stdout.take())?);
    let complaints = tokio::spawn(tail(pipe(child.stderr.take())?));
    let (mut from_peer, mut to_peer) = tokio::io::split(stream);
    // Ends when the peer closes its side, or with the sender.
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
            // The peer has closed its side. At the end of a copy the sender ends at the last
            // word of the receiver, before that happens or right after; a sender that goes on
            // sends to nobody. Writing to the peer may not even fail: a pod that is gone
            // neither takes what it is sent nor refuses it.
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
        // Nobody takes what the sender writes. Left alone it would wait for room in a pipe that
        // is not read any more, until its timeout, with the files of the volume open: one that
        // is replaced or removed meanwhile would stay on the disk, charged to the volume, for
        // as long.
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

/// Gives a volume out as blocks: what [`Gate::admit_blocks`] says the copy lacks, read from the
/// snapshot on a thread that may wait for the disk, packed here and sent.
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

/// Where a thread that reads a device writes what goes to the other node.
type ToWire = io::BufWriter<Waiting<tokio::io::DuplexStream>>;

/// Sends what `reading` writes, on a thread that may wait for a disk, packed here. Returns
/// what `reading` returned, the bytes of the volume it read, with the bytes that were to be
/// sent and the bytes that were.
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
    // Whoever reads the device learns here that nobody takes what it reads any more.
    drop(from_device);
    let read = reading.await.map_err(io::Error::other)?;
    match (read, passed) {
        (Ok(read), Ok(())) => {
            let _ = stream.shutdown().await;
            Ok((read, traffic.totals()))
        }
        // The stream broke: that is why nothing more could be handed to it.
        (_, Err(error)) => Err(error),
        (Err(error), Ok(())) => Err(error),
    }
}

/// Plans a pass that is given out in parts: what [`Gate::admit_blocks`] says the copy lacks
/// becomes a queue, and the pass has a name its parts are asked for by. Nothing is sent here.
/// The pass lives until the node that asked closes this connection, or the connection breaks:
/// then its parts are stopped and the snapshot is put to rest.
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
    // More parts than chunks would have nothing to send.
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
        // Nothing is said here any more: the connection is read until it ends.
        let mut byte = [0u8; 1];
        let _ = stream.read(&mut byte).await;
    }
    passes_of(&passes).remove(&name);
    let _ = stop.send(true);
    // Until every part has let go of the snapshot.
    let _ = read.recv().await;
    crate::blocking(after).await;
    tracing::info!(%node, %volume, pass = %name, "the pass over the blocks of the volume is over");
    told.map_err(Into::into)
}

/// Plans a pass over the files of a volume that is given out in parts: the tree is walked
/// once, and its names are written to one list per part. Nothing is sent here. The pass lives
/// until the node that asked closes this connection, or the connection breaks: then the walk
/// is stopped if it still goes on, the parts are stopped, and the lists are removed.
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
                // The node that asked has given up waiting, or is gone: nobody wants the lists.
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
        // Nothing is said here any more: the connection is read until it ends.
        let _ = stream.read(&mut byte).await;
    }
    passes_of(&passes).remove(&name);
    let _ = stop.send(true);
    // Until every part has let go of the lists: they are removed with the last of them.
    let _ = read.recv().await;
    tracing::info!(%node, %volume, pass = %name, "the pass over the files of the volume is over");
    told.map_err(Into::into)
}

/// What a part is sent with: the rsync binary, for a part of a tree, and the level the data is
/// compressed with on its way.
struct Sending<'a> {
    rsync: &'a Path,
    zstd_level: Option<i32>,
}

/// Gives out a part of a pass that was planned: chunks of its queue, as long as there are any.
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
    // The sender of a part of a tree is started here: what it is asked with may be refused too.
    let admitted = admitted.and_then(|planning| match &planning.given {
        Given::Blocks { .. } => Ok((planning, None)),
        Given::Tree { directory, lists } => part_command(&request.args, directory, |part| lists.list(part))
            .map_err(|bad| bad.to_string())
            // In the directory of the volume: a name of the list that is not found under the
            // directory the sender is given is then not found anywhere else either.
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
        // The pass, and with it its lists, is held until the sender has ended.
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
            // The pass is held by this thread for as long as it reads the snapshot.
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

/// The last lines of what a process wrote to its standard error, read to its end. A line that
/// is no UTF-8 - a complaint about a file names the file as it is - is kept with what cannot be
/// shown replaced, and does not end the reading.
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
    /// `host:port` of the agent that holds the data.
    pub address: String,
    /// TLS that accepts only that agent.
    pub tls: Arc<ClientConfig>,
}

/// What is fetched and how.
#[derive(Clone, Debug)]
pub struct Pull {
    /// The rsync binary.
    pub rsync: PathBuf,
    /// This binary: rsync starts `<rsh> rsh` as its remote shell.
    pub rsh: PathBuf,
    /// The node that fetches.
    pub node: String,
    pub volume: String,
    /// The directory the volume is copied into.
    pub destination: PathBuf,
    /// KiB per second the copy may take of the network; zero is no limit.
    pub bwlimit_kib: u64,
    /// Counts what arrives, while it arrives.
    pub traffic: Arc<compression::Traffic>,
}

/// An end of a child that was asked for when the child was started.
fn pipe<T>(end: Option<T>) -> io::Result<T> {
    end.ok_or_else(|| io::Error::other("the process was started without the pipe"))
}

fn random_name() -> io::Result<String> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).map_err(io::Error::other)?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

/// A socket in the abstract namespace: it needs no file, and only the containers of this pod
/// share the namespace.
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
    /// A copy inside a node that failed where no file can be made any more.
    #[error("rsync: {status}: {complaints}: the copy takes no more files")]
    OutOfFiles { status: std::process::ExitStatus, complaints: String },
    /// A copy inside a node that failed where next to nothing can be written any more.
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
    /// What the agent that holds the volume had against giving it out, in its words.
    #[error("{0}")]
    Refused(String),
    #[error("{0} did not say what blocks it sends")]
    NoBlocks(String),
    #[error("{0} did not say what pass it planned")]
    NoPlan(String),
    #[error("the stream of blocks: {0}")]
    Blocks(#[source] io::Error),
}

/// Connects to the agent that holds the data and asks it for `request`. Returns the connection
/// and whether what comes through it is packed, with what the agent said of a stream of blocks.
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
    /// The LocalCSIAgentOperation the copy is made for.
    pub operation: String,
    pub asked: blocks::Asked,
    /// Counts what arrives, while it arrives.
    pub traffic: Arc<compression::Traffic>,
}

/// A stream of blocks that the node with the data has started to send.
pub struct Stream {
    /// What the stream brings.
    pub described: blocks::Described,
    remote: tokio_rustls::client::TlsStream<TcpStream>,
    packed: bool,
    traffic: Arc<compression::Traffic>,
}

/// Asks the node that holds the volume for its blocks. The node has made its snapshot when
/// this returns, and what it sends waits in the connection until [`Stream::read`] takes it.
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
    // An agent that knows nothing of blocks would have refused a request without a command.
    let described = reply.blocks.ok_or_else(|| PullError::NoBlocks(source.address.clone()))?;
    Ok(Stream { described, remote, packed, traffic: blocks.traffic.clone() })
}

/// A pass over the blocks of a volume that the node with the data has planned, to be fetched
/// in parts. The pass is over, there, when this is dropped.
pub struct Pass {
    /// What the pass brings.
    pub described: blocks::Described,
    /// How many parts the node with the data gives.
    pub parts: u32,
    name: String,
    blocks: Blocks,
    source: Source,
    /// Open for as long as the pass lives; nothing comes through it.
    _remote: tokio_rustls::client::TlsStream<TcpStream>,
}

/// Asks the node that holds the volume to plan a pass over its blocks, for `parts` parts. The
/// node has made its snapshot when this returns. Only a node that says it plans is to be
/// asked: another one refuses, as it has no volume of blocks to give out as files.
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
        // Whatever it says: not more than was asked for, and one at the least.
        parts: planned.parts.clamp(1, parts.max(1)),
        name: planned.pass,
        blocks: blocks.clone(),
        source: source.clone(),
        _remote: remote,
    })
}

impl Pass {
    /// Asks for a part of the pass: a stream of its own, to be taken with [`Stream::read`].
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
    /// Hands the stream, unpacked, to `work`, which runs on a thread that may wait for a disk,
    /// and returns what it made of it. When the future is dropped `work` finds its stream at
    /// an end.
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
        // The end of the stream, for whoever reads it.
        drop(to_work);
        let made = working.await.map_err(|e| PullError::Blocks(io::Error::other(e)))?;
        match (made, arrived) {
            (Ok(made), _) => Ok(made),
            // The connection broke, and all the work knows of it is a stream cut short.
            (Err(error), Err(broke)) if error.kind() == io::ErrorKind::UnexpectedEof => Err(PullError::Blocks(broke)),
            // The work failed by itself - its device is full, the copy is not what the sender
            // has - and the connection, when it broke, did so because nobody read it any more.
            (Err(error), _) => Err(PullError::Blocks(error)),
        }
    }
}

/// Joins the rsync of this node to the agent that holds the data. `Err` is what that agent, or
/// the network, had against it.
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
    // rsync notices a stream that broke and says so itself; this is why it broke.
    if let Err(error) = tokio::try_join!(requests, data) {
        tracing::warn!(%volume, source = %source.address, %error, "the stream of the volume broke");
    }
    Ok(())
}

/// The options the receiving rsync is run with. What it asks of the far side for them is what
/// [`sender_command`] lets through, and nothing else.
pub fn fetch_options(bwlimit_kib: u64) -> Vec<String> {
    checking_options(bwlimit_kib, false)
}

/// [`fetch_options`], with `--checksum` when `checksum`: files are told apart by their contents.
pub fn checking_options(bwlimit_kib: u64, checksum: bool) -> Vec<String> {
    // Everything of the files: owners by number, hard links, ACLs, extended attributes, holes.
    // Whole files: on a local network the delta algorithm only costs CPU.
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

/// The options the receiving rsync is run with for `part` of a pass that is given out in
/// parts: those of [`checking_options`], but the far side reads the list of the part instead of
/// walking the tree, and nothing is removed - what is gone from the source is on no list. A
/// name that is gone since the list was written is passed over. What is asked of the far side
/// for them is what [`part_command`] lets through.
pub fn part_options(bwlimit_kib: u64, checksum: bool, part: u32) -> Vec<String> {
    let mut options = checking_options(bwlimit_kib, checksum);
    options.retain(|option| option != "--delete");
    options.extend([format!("--files-from=:{part}"), "--from0".to_string(), "--ignore-missing-args".to_string()]);
    options
}

/// Reads `output` to its end and returns how many lines it had. Bytes are counted, not text: a
/// line that is no UTF-8 - rsync prints the names of files as they are - is a line all the same.
/// Taken for the end of the output, it would leave the rest unread and uncounted: rsync would
/// stop at a full pipe until its timeout, or a pass that had brought files in line would count
/// as one that found nothing to do.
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
    // A last line that was not ended is a line too.
    lines + u64::from(last != b'\n')
}

/// The processes of one run of rsync: rsync itself, the receiver it splits off, the remote shell
/// it starts. Dropped while they run - the copy is given up - it kills them all. Killing rsync
/// alone would leave the receiver writing into the directory of the copy until the node with
/// the data ended the connection, with the directory being removed under it.
struct Group(Option<Pid>);

impl Drop for Group {
    fn drop(&mut self) {
        if let Some(leader) = self.0 {
            // The leader has not been waited for: the number is not given to anything else yet.
            let _ = rustix::process::kill_process_group(leader, Signal::KILL);
        }
    }
}

/// What a copy is made for, besides the volume: told to the agent that holds the data, and how
/// files are compared.
#[derive(Clone, Debug, Default)]
pub struct Purpose {
    /// The LocalCSIAgentOperation the copy is made for.
    pub operation: Option<String>,
    /// Tell files apart by their contents on the first pass: see [`crate::api::Verify`].
    pub checksum: bool,
}

/// A part of a pass that the node with the data has planned.
struct Part<'a> {
    /// The name of the pass.
    pass: &'a str,
    /// Which of its parts, counted from 1.
    number: u32,
    /// KiB per second this part may take of the network; zero is no limit.
    bwlimit_kib: u64,
    /// The tree is written to while it is copied: names of the list may lead elsewhere by now,
    /// and what could not be brought is left to the pass over the whole tree that follows.
    in_use: bool,
}

/// What rsync ends with when some of what it was to bring could not be brought.
const PARTIAL: i32 = 23;

/// One run of rsync over the volume; returns how many entries it had to bring in line.
async fn pass(pull: &Pull, source: &Source, purpose: &Purpose, checksum: bool) -> Result<u64, PullError> {
    run(pull, source, purpose, checksum, None).await
}

/// One run of rsync: over the whole tree of the volume, or over the names of `part`. Returns
/// how many entries it had to bring in line.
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
        // The far side decides what it gives out: host and path are placeholders.
        .arg("source:volume/")
        .arg(destination)
        .env(SOCKET_ENV, &socket)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        // A group of its own: rsync splits off a receiver and starts the remote shell, and a
        // signal to rsync alone leaves those two running.
        .process_group(0)
        .kill_on_drop(true);
    let mut child = command.spawn().map_err(|source| PullError::Start { rsync: pull.rsync.clone(), source })?;
    // After `child`, so that it goes first: the group is killed while its number is still taken.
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
    // One line per entry that differed: counted, not kept - a volume may hold millions of files.
    let changed = count_lines(pipe(child.stdout.take()).map_err(PullError::Rsync)?).await;
    let status = child.wait().await.map_err(PullError::Rsync)?;
    // An rsync that ended by itself has waited for what it had started.
    group.0 = None;
    transport.abort();
    let _ = transport.await;
    let complaints = complaints.await.unwrap_or_default();
    if let Some(refusal) = refusal.lock().unwrap().take() {
        return Err(refusal);
    }
    match status.code() {
        Some(0) => Ok(changed),
        // Files that vanished while they were being copied: the volume is being written to.
        Some(VANISHED) => Ok(changed.max(1)),
        Some(PARTIAL) if part.is_some_and(|part| part.in_use) => {
            tracing::info!(volume = %pull.volume, %complaints, "a part of the volume in use left something for the pass that follows");
            Ok(changed.max(1))
        }
        _ => Err(PullError::Failed { status, complaints }),
    }
}

/// A pass over the files of a volume that the node with the data gives out in parts, for as
/// long as it is kept: dropped, it ends the pass there.
struct Listed {
    name: String,
    parts: u32,
    _remote: tokio_rustls::client::TlsStream<TcpStream>,
}

/// Asks the node with the data to plan a pass over the files of the volume in `parts` parts.
/// It walks the tree for that, which takes as long as the tree is large.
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

/// Brings the files of the volume in `wanted` parts at a time, each a run of rsync over the
/// names of its list. Nothing is removed from the copy, and nothing is known of what is not
/// on a list: a pass over the whole tree has to follow. Returns how many parts the node with
/// the data gave, or `None` when it planned none: the tree is then copied as without parts.
///
/// With `in_use` the tree is written to meanwhile, and a part that could not bring some of
/// its names has not failed.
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
    // A part that fails ends the others: their runs are dropped, and with them their processes.
    let changed: u64 = futures_util::future::try_join_all(runs).await?.into_iter().sum();
    tracing::info!(volume = %pull.volume, parts, changed, "the parts of the volume have ended");
    Ok(Some(parts))
}

/// Whether the directory the volume is copied into has nothing in it yet.
async fn empty(directory: &Path) -> bool {
    let directory = directory.to_path_buf();
    crate::blocking(move || std::fs::read_dir(directory).is_ok_and(|mut entries| entries.next().is_none())).await
}

/// Copies the volume into `pull.destination`, and makes sure that the copy is complete: the
/// last pass over the data must find nothing left to transfer. Returns the number of passes.
///
/// Stops when the future is dropped: the rsync it started is killed.
pub async fn pull(pull: &Pull, source: &Source) -> Result<u32, PullError> {
    finish(pull, source, &Purpose::default()).await
}

/// [`pull`] for `purpose`. Only the first pass compares contents when asked to: it brings every
/// file in line, and a later one finds a file changed only if something writes to the volume,
/// which then shows in its size or time of change as well as anywhere.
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

/// [`finish`] with the bulk of the volume brought in `parts` parts at a time, when the node
/// with the data plans them: see [`bring_parts`].
///
/// - A copy that compares contents starts with a pass over the whole tree, which removes what
///   the source has removed since an earlier copy, so that the parts have the room. The parts
///   then compare the contents of every file of the source, and the passes after them go by
///   size and time as the later passes of [`finish`] do.
/// - Any other copy is brought in parts only into a directory with nothing in it: with
///   something there already, the parts would bring little.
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
    // Every file of the source has been compared by its contents: the rest is as the passes
    // of a copy that compares none.
    let by_size_and_time = Purpose { operation: purpose.operation.clone(), checksum: false };
    finish(pull, source, &by_size_and_time).await
}

/// [`warm`] with the bulk of the volume brought in `parts` parts at a time, when the copy has
/// nothing in it yet and the node with the data plans them: see [`bring_parts`]. The parts take
/// the place of the first pass. The copy has to end with a pass that compares contents: see
/// the design of the copy in parts.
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

/// Copies the volume into `pull.destination` while it is in use: `passes` passes, each bringing
/// over what changed during the one before, and none required to find nothing. Files that
/// vanish meanwhile are no failure. The copy is the start of a later [`finish`], not a copy of
/// the volume.
pub async fn warm(pull: &Pull, source: &Source, purpose: &Purpose, passes: u32) -> Result<(), PullError> {
    for number in 1..=passes {
        let changed = pass(pull, source, purpose, false).await?;
        tracing::info!(volume = %pull.volume, pass = number, changed, "warm pass over the volume");
    }
    Ok(())
}

/// A copy of a volume between two directories of one node: no network between, and so neither
/// TLS nor compression nor a limit of bandwidth.
#[derive(Clone, Debug)]
pub struct Local {
    /// The rsync binary.
    pub rsync: PathBuf,
    pub volume: String,
    /// The directory of the volume.
    pub source: PathBuf,
    /// The directory the volume is copied into.
    pub destination: PathBuf,
    /// The source is the root of an ext4 of its own: its `lost+found` is of the filesystem and
    /// not of the volume, and is not copied.
    pub source_is_ext4: bool,
    /// The destination is the root of an ext4 of its own: its `lost+found` stays whatever a
    /// pass removes.
    pub destination_is_ext4: bool,
}

impl Local {
    /// What rsync is told of the `lost+found` of the roots.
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

    /// Whether `failed` is of a copy that does not fit where it is written, by its bytes or, as
    /// [`Local::out_of_files`] tells, by the number of its files.
    pub fn lacks_room(failed: &PullError) -> bool {
        match failed {
            // rsync ends so when a write of a file fails.
            PullError::Failed { status, .. } => status.code() == Some(FILE_IO),
            PullError::Full { .. } | PullError::OutOfFiles { .. } => true,
            _ => false,
        }
    }

    /// Whether `failed` is of a copy that has more files than fit where it is written.
    pub fn out_of_files(failed: &PullError) -> bool {
        matches!(failed, PullError::OutOfFiles { .. })
    }

    /// What a pass that rsync ended with [`PARTIAL`] failed for. rsync ends so a pass that could
    /// not make a file, as it ends one that failed for any other reason, and removes nothing it
    /// has made: the filesystem of the copy tells them apart, not the words of rsync. An ext4
    /// has no file left to give then. An XFS has, and next to no bytes: it makes no file
    /// without room for what a file takes besides its contents, so files smaller than what is
    /// left never get to a write that fails.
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

/// A copy with less than this left to write, whose pass could not make a file, is full. An XFS
/// that made no more files of 4 KiB had 200 to 240 KiB left, of 320 MiB and of 2 GiB.
const NO_ROOM_BELOW: u64 = 1 << 20;

/// The exit code of rsync for an error in the input or the output of a file.
const FILE_IO: i32 = 11;

/// One run of rsync from the directory of the volume into its copy; returns how many entries
/// it had to bring in line.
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
        // A group of its own: rsync splits off a receiver, and a signal to rsync alone leaves
        // that one running.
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
        // Files that vanished while they were being copied: the volume is being written to.
        Some(VANISHED) => Ok(changed.max(1)),
        Some(PARTIAL) => Err(local.partial(status, complaints)),
        _ => Err(PullError::Failed { status, complaints }),
    }
}

/// [`warm`] between two directories of one node.
pub async fn local_warm(local: &Local, passes: u32) -> Result<(), PullError> {
    for number in 1..=passes {
        let changed = local_pass(local, false).await?;
        tracing::info!(volume = %local.volume, pass = number, changed, "warm pass over the volume, on its node");
    }
    Ok(())
}

/// [`finish`] between two directories of one node: the first pass compares contents when
/// `checksum`, and the last one finds nothing left to bring. Returns the number of passes.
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

/// `local-path-csi rsh <host> <command...>`: what rsync runs as its remote shell. Hands the command
/// to the agent and joins standard input and output to it. Returns the exit code.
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
        // The first argument is the host rsync was told, a placeholder.
        let body = serde_json::to_vec(&args.iter().skip(1).collect::<Vec<_>>())?;
        socket.write_all(&(body.len() as u32).to_be_bytes())?;
        socket.write_all(&body)?;
        // The descriptors themselves, by a second number each: the standard output of the
        // library holds bytes back until a line ends, and the stream of rsync has no lines.
        let mut input = File::from(io::stdin().as_fd().try_clone_to_owned()?);
        let mut output = File::from(io::stdout().as_fd().try_clone_to_owned()?);
        // rsync hands its remote shell non-blocking pipes: a write to a full one would fail
        // instead of waiting for rsync to read.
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

/// An agent that gives one file out as the blocks of a volume, for the tests of this crate.
#[cfg(test)]
pub(crate) mod served {
    use super::*;

    /// Gives the file `device` out as blocks, whole or in parts, to whoever asks for whatever
    /// volume: everything of it.
    pub(crate) struct OneFile {
        pub device: PathBuf,
        pub size_bytes: u64,
        /// For every pass that was put away: whether this process had the file open then.
        pub open_when_put_away: Arc<Mutex<Vec<bool>>>,
    }

    /// Whether this process has `path` open.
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

    /// Starts an agent that gives `device` out, not packed. Returns where it is asked, and
    /// what it noted when it put its passes away.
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

    /// A file of `size_bytes` whose bytes differ from place to place, in a directory of its own.
    pub(crate) fn file(test: &str, size_bytes: u64) -> PathBuf {
        let directory = std::env::temp_dir().join(format!("local-path-csi-served-{}-{test}", std::process::id()));
        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory).unwrap();
        let bytes: Vec<u8> = (0..size_bytes).map(|i| (i.wrapping_mul(2654435761) >> 9) as u8 | 1).collect();
        std::fs::write(directory.join("volume"), bytes).unwrap();
        directory.join("volume")
    }

    /// What node `b` asks with for volume `pv-1` and operation `op-1`.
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
            // Options a fetch never uses.
            "rsync --server --sender -logDtpr --remove-source-files . /x/",
            "rsync --server --sender -logDtpr --files-from=/etc/shadow . /x/",
            "rsync --server --sender -logDtpr --bwlimit=1;reboot . /x/",
            "rsync --server --sender -logDtpr - . /x/",
            // The sender would take its real arguments, path and all, from the connection.
            "rsync --server --sender -s . /x/",
            "rsync --server --sender -se.LsfxCIvu . /x/",
            "rsync --server --sender -logDtprse.iLsfxCIvu . /x/",
            "rsync --server --sender -logDtpre.iLsfxCIvu -s . /x/",
            // It would follow symbolic links out of the volume.
            "rsync --server --sender -L . /x/",
            "rsync --server --sender -logDtprLe.iLsfxCIvu . /x/",
            "rsync --server --sender -logDtprk . /x/",
            "rsync --server --sender -logDtprK . /x/",
            // Any other short option a fetch never uses.
            "rsync --server --sender -logDtprz . /x/",
            "rsync --server --sender -e.iLsfxCIvu;reboot . /x/",
            // No options at all, and not even a command.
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
        // A file name in Latin-1 between two in ASCII: not UTF-8, and still one line of three.
        assert_eq!(count_lines(&b">f+++++++++ a\n>f+++++++++ caf\xe9\xff\n>f+++++++++ b\n"[..]).await, 3);
        assert_eq!(count_lines(&b"a\nb"[..]).await, 2, "a last line without its end");
        // More than is read at once.
        let many = b"cd+++++++++ directory/\n".repeat(100_000);
        assert_eq!(count_lines(&many[..]).await, 100_000);
    }

    #[tokio::test]
    async fn complaints_are_read_to_the_end_whatever_bytes_they_are_made_of() {
        assert_eq!(tail(&b""[..]).await, "");
        assert_eq!(tail(&b"one\ntwo\r\nthree"[..]).await, "one; two; three");
        // The name of the file is in Latin-1: the complaint after it must not be lost.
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
            // A peer that is gone is noticed after 60 + 3 * 10 seconds of silence.
            assert_eq!(socket.tcp_keepalive_time().unwrap(), Duration::from_secs(60));
            assert_eq!(socket.tcp_keepalive_interval().unwrap(), Duration::from_secs(10));
            assert_eq!(socket.tcp_keepalive_retries().unwrap(), 3);
        }
    }

    #[test]
    fn capabilities_of_the_receiver_are_not_options() {
        let directory = Path::new("/mnt/pool/volumes/pv-1/data");
        // After `e` the letters `s` and `L` say what the receiver can do, and ask for nothing.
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
        // The gate of this test lets everybody have a part: what refuses is the pass.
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
        // A pass that is over gives out no part.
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
        // More than waits between two nodes unread: the part that sends it has to wait.
        let size = 64 << 20;
        let device = served::file("put-away", size);
        let (source, put_away) = served::serve_file(&device, size).await;
        let pass = plan_blocks(&served::asking(false), 1, &source).await.unwrap();
        // A part that nobody reads: the node with the data holds the file open and waits.
        let part = pass.part().await.unwrap();
        for _ in 0..500 {
            if served::has_open(&device) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(served::has_open(&device), "the part does not read the snapshot");
        assert!(put_away.lock().unwrap().is_empty());
        // The pass is given up while its part is still held.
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

    /// What rsync 3.5.2 asks of the far side for [`part_options`] of part 3.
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
        // With contents compared, a limit, and the number after an equals sign.
        let checking = PART.replace("XRS", "XRcS").replace("--files-from 3", "--bwlimit=100 --files-from=4");
        let command = part_command(&args(&checking), Path::new("/d"), list).unwrap();
        assert!(command.windows(2).any(|pair| pair[0] == "--files-from" && pair[1] == "/pool/lists/pass/4"));
    }

    #[test]
    fn part_is_asked_for_by_its_number_and_by_nothing_else() {
        let refused = |command: &str| part_command(&args(command), Path::new("/d"), list).unwrap_err();
        // A path is never read, whatever it is.
        for path in ["/etc/shadow", "../1", "1/../../x", "", "-1", "+1", "1x"] {
            let asked = PART.replace("--files-from 3", &format!("--files-from={path}"));
            assert_eq!(refused(&asked), BadCommand::NoList, "{path:?}");
        }
        assert_eq!(refused(&PART.replace("--files-from 3", "--files-from /etc/shadow")), BadCommand::NoList);
        // A part the pass does not have.
        assert_eq!(refused(&PART.replace("--files-from 3", "--files-from 5")), BadCommand::NoPart(5));
        assert_eq!(refused(&PART.replace("--files-from 3", "--files-from 0")), BadCommand::NoPart(0));
        // One list, of names ended by a zero byte and relative to the directory.
        assert_eq!(refused(&PART.replace("--from0", "--files-from 2 --from0")), BadCommand::NoList);
        assert_eq!(refused(&PART.replace(" --from0", "")), BadCommand::NoList);
        assert_eq!(refused(&PART.replace(" --files-from 3", "")), BadCommand::NoList);
        assert_eq!(refused(&PART.replace("XRS", "XS")), BadCommand::NoList);
        // No walk of the tree, no arguments read from the connection, no link followed.
        for (flag, cluster) in [("r", "-lWHogDtpAXRrSe.LsfxCIvu"), ("s", "-lWHogDtpAXRsS"), ("L", "-LlWHogDtpAXRS")] {
            let asked = PART.replace("-lWHogDtpAXRSe.LsfxCIvu", cluster);
            assert_eq!(refused(&asked), BadCommand::Option(cluster.to_string()), "{flag}");
        }
        assert_eq!(
            refused(&PART.replace("--from0", "--from0 --copy-links")),
            BadCommand::Option("--copy-links".into())
        );
        assert_eq!(refused("rsync --server -R --files-from 1 --from0 . x"), BadCommand::NotASender);
        // An option that takes the next argument for its value would take the dot, and the
        // sender would read the names of the list from where it was started.
        for cluster in ["-e", "-lWHogDtpAXRSe"] {
            let asked = format!("{} {cluster} . volume/", PART.trim_end_matches(" . volume/"));
            assert_eq!(refused(&asked), BadCommand::Option(cluster.to_string()));
            let whole = format!("rsync --server --sender -lWHogDtpAXrSe.LsfxCIvu {cluster} . /x/");
            assert_eq!(sender_command(&args(&whole), Path::new("/d")), Err(BadCommand::Option(cluster.to_string())));
        }
        // And a whole tree is not asked for with a list.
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
