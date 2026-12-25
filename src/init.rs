//! The supervisor: the process that the agent runs under.
//!
//! In its container the agent is process 1. Every process there that loses its parent becomes a
//! child of process 1. A copy that is abandoned leaves such processes: its rsync is killed, and the
//! receiver and the remote shell that rsync started outlive it. Nobody waited for them when they
//! exited, so they stayed as zombies for as long as the agent ran.
//!
//! The agent cannot wait for them itself. A wait for any child also takes the exit status of the
//! processes that the runtime waits for, and a copy that succeeded would be reported as failed. So
//! the agent is two processes. The first one, the supervisor, only waits: for the agent, and for
//! every process that lost its parent. The second one is the agent: the same program, started again
//! by the first.

use std::ffi::OsStr;
use std::io;
use std::os::unix::process::CommandExt;
use std::process::Command;

use rustix::process::{Pid, Signal, WaitOptions, WaitStatus};
use tokio::signal::unix::{SignalKind, signal};

/// The environment variable that tells a process that it is the agent. Its value is the process id
/// of the supervisor.
const SUPERVISOR: &str = "LOCAL_PATH_CSI_SUPERVISOR";

/// Makes two processes of the one that was started, and returns in the one that continues as the
/// agent. The other one, the process that was started, is the supervisor and never returns. It
/// starts the program again as the agent, waits for every process that lost its parent, and passes
/// on the signals that stop the agent. It exits when the agent exits: with the exit code of the
/// agent, or with 128 plus the number of the signal that killed the agent.
///
/// Call it before the process has an async runtime: the supervisor creates its own.
pub fn supervise() -> io::Result<()> {
    if let Some(supervisor) = std::env::var_os(SUPERVISOR) {
        return supervised(&supervisor);
    }
    // A process below this one that loses its parent becomes a child of this process, even when
    // this process is not process 1.
    rustix::process::set_child_subreaper(Some(rustix::process::getpid()))?;
    // Run on the calling thread. The agent gets its parent-death signal when the thread that
    // started it exits, and the calling thread lives as long as the process.
    let runtime = tokio::runtime::Builder::new_current_thread().enable_io().build()?;
    let code = runtime.block_on(watch())?;
    std::process::exit(code)
}

/// Runs in the agent. Makes sure that the agent does not outlive its supervisor.
fn supervised(supervisor: &OsStr) -> io::Result<()> {
    // An agent that nobody waits for must not keep running: it gets SIGTERM when the supervisor
    // exits.
    rustix::process::set_parent_process_death_signal(Some(Signal::TERM))?;
    // The supervisor may have exited before the signal was requested, so check the parent.
    let parent = rustix::process::getppid().map(|parent| parent.as_raw_nonzero().to_string());
    if parent.as_deref() != supervisor.to_str() {
        return Err(io::Error::other("the process the agent runs under is gone"));
    }
    Ok(())
}

/// Returns the exit code of the supervisor for an agent that ended with `status`.
fn code(status: WaitStatus) -> i32 {
    match (status.exit_status(), status.terminating_signal()) {
        (Some(code), _) => code,
        (None, Some(signal)) => 128 + signal,
        (None, None) => 1,
    }
}

/// Starts the agent and waits. Returns the exit code to end with after the agent has exited.
async fn watch() -> io::Result<i32> {
    // Install the handlers before the agent starts, so that no signal for the agent and no notice
    // of its exit is missed.
    let mut ended = signal(SignalKind::child())?;
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut arguments = std::env::args_os();
    let name = arguments.next().unwrap_or_else(|| "local-path-csi".into());
    // Run the program of this process, even if the file it was started from was replaced or
    // removed.
    let agent = Command::new("/proc/self/exe")
        .arg0(name)
        .args(arguments)
        .env(SUPERVISOR, std::process::id().to_string())
        .spawn()?;
    let agent = Pid::from_child(&agent);
    loop {
        // One SIGCHLD may stand for several processes that have exited, so wait in a loop. A child
        // that is not the agent is a process that lost its parent, and the wait is all it needed.
        while let Some((process, status)) = rustix::process::wait(WaitOptions::NOHANG)? {
            if process == agent {
                return Ok(code(status));
            }
        }
        let stopping = tokio::select! {
            _ = ended.recv() => continue,
            _ = terminate.recv() => Signal::TERM,
            _ = interrupt.recv() => Signal::INT,
        };
        // The agent has not been waited for yet, so its process id still belongs to it.
        rustix::process::kill_process(agent, stopping)?;
    }
}
