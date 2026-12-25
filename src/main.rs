//! local-path-csi: `controller` runs next to the CSI sidecars, `agent` runs on every storage node.

#![forbid(unsafe_code)]

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use local_path_csi as app;

#[cfg(feature = "heap-profiling")]
use app::heap;
use app::{
    agent, api, config, controller, csi, events, http, identity, init, leader, metrics, moving, node, objects, restore,
    server, store, tls, transfer,
};

use clap::builder::NonEmptyStringValueParser;
use clap::{Args, Parser, Subcommand};
use tonic::transport::Server;

/// The allocator is jemalloc, not mallocng of musl. With mallocng the memory of the process grew
/// for as long as it ran, although the amount of memory that the program held stayed the same.
#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// The name of the Lease that the leading replica of the controller holds. The Lease is in the
/// namespace of the release.
const LEASE: &str = "local-path-csi-controller";

type Error = Box<dyn std::error::Error + Send + Sync>;

#[derive(Parser)]
#[command(version, about = "CSI driver for node-local directory volumes")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Runs next to the CSI sidecars. Chooses nodes for volumes and moves volumes between nodes.
    Controller {
        #[command(flatten)]
        common: Common,
        /// Namespace of the release. The leader election Lease is created there.
        #[arg(long, value_name = "NAMESPACE", env = "POD_NAMESPACE", value_parser = NonEmptyStringValueParser::new())]
        namespace: String,
        /// If the agent of a node has not reported for this long, no volume is created or resized there.
        #[arg(long, value_name = "SECONDS", default_value_t = controller::DEFAULT_AGENT_TIMEOUT.as_secs())]
        agent_timeout: u64,
    },
    /// Runs on every storage node and manages the volumes of that node.
    Agent {
        #[command(flatten)]
        common: Common,
        /// Name of the node the agent runs on.
        #[arg(long, value_name = "NAME", env = "NODE_NAME")]
        node_name: Option<String>,
        /// JSON file with the pools of the storage nodes.
        #[arg(long, value_name = "FILE", default_value = "/etc/local-path-csi/config.json")]
        config: PathBuf,
        /// Address at which the agents of other nodes reach this agent. Without it the node does
        /// not send or receive volumes.
        #[arg(long, value_name = "ADDRESS", env = "POD_IP")]
        pod_ip: Option<String>,
        /// The rsync binary.
        #[arg(long, value_name = "PATH", default_value = "rsync")]
        rsync: PathBuf,
    },
    /// Writes the CustomResourceDefinitions of the driver.
    Crds {
        /// Directory to write the definitions to.
        #[arg(long, value_name = "DIR")]
        out: PathBuf,
        /// API group of the definitions.
        #[arg(long, value_name = "GROUP", default_value = app::DEFAULT_API_GROUP)]
        api_group: String,
    },
}

/// The options that the controller and the agent share.
#[derive(Args)]
struct Common {
    /// CSI socket to listen on.
    #[arg(long, value_name = "unix://PATH", default_value = "unix:///csi/csi.sock")]
    endpoint: String,
    /// Address of /metrics and /healthz.
    #[arg(long, value_name = "ADDR", default_value = "0.0.0.0:9753")]
    metrics_address: SocketAddr,
    /// API group of LocalPathVolume and LocalPathNode.
    #[arg(long, value_name = "GROUP", default_value = app::DEFAULT_API_GROUP)]
    api_group: String,
    /// Driver name. It is reported to the kubelet and written into every PersistentVolume.
    #[arg(long, value_name = "NAME", default_value = app::DEFAULT_DRIVER_NAME)]
    driver_name: String,
}

/// Returns `None` for a value that is not set or is empty: an environment variable that is set but
/// empty is treated as not set.
fn given(value: Option<String>) -> Option<String> {
    value.filter(|value| !value.is_empty())
}

/// Serves /metrics and /healthz. If the endpoint cannot start, the error is logged and the driver
/// keeps running.
async fn serve_metrics(address: SocketAddr, render: http::Render) {
    #[cfg(feature = "heap-profiling")]
    let render: http::Render = Arc::new(move || {
        let page = render();
        Box::pin(async move { page.await + &heap::metrics() })
    });
    if let Err(e) = http::serve(address, render).await {
        tracing::error!(%address, error = %e, "cannot serve metrics");
    }
}

fn main() -> Result<(), Error> {
    // rsync runs this binary as its remote shell: `local-path-csi rsh <host> <command...>`. The
    // arguments after `rsh` are a command for the remote side, not options of this program, so they
    // are handled before the options are parsed.
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    if arguments.first().is_some_and(|command| command == "rsh") {
        std::process::exit(transfer::rsh(&arguments[1..]));
    }
    let cli = Cli::parse();
    if matches!(cli.command, Command::Agent { .. }) {
        // The agent starts child processes, and some of them outlive the process that started them.
        // So `init::supervise` makes two processes: the process that was started stays behind and
        // collects those orphaned processes, and the agent continues in a second process. This is
        // done before the runtime is created, because the process that stays behind creates its own
        // runtime.
        init::supervise().map_err(|e| format!("agent: cannot start the process that collects its children: {e}"))?;
    }
    tokio::runtime::Builder::new_multi_thread().enable_all().build()?.block_on(run(cli.command))
}

async fn run(command: Command) -> Result<(), Error> {
    tracing_subscriber::fmt().with_ansi(false).init();
    match command {
        Command::Controller { common, namespace, agent_timeout } => {
            let agent_timeout = Duration::from_secs(agent_timeout);
            app::configure(&common.api_group, &common.driver_name)?;
            let client = kube::Client::try_default().await?;
            // The name of the pod. It identifies the replica in the Lease and in the events. Two
            // replicas with the same name would both think that the Lease is theirs.
            let instance = std::env::var("HOSTNAME")
                .ok()
                .filter(|name| !name.is_empty())
                .unwrap_or_else(|| rustix::system::uname().nodename().to_string_lossy().into_owned());
            let events =
                Arc::new(events::Events::new(client.clone(), "local-path-csi-controller", Some(instance.clone())));
            let stopping = server::stopping();
            // The loops that decide about volumes on their own, not in answer to a CSI call, work
            // only in one replica: the leader.
            let (leads, leading) = tokio::sync::watch::channel(false);
            let lease = leader::LeaseRef { name: LEASE.into(), namespace, identity: instance };
            let stopped = {
                let mut stopping = stopping.clone();
                async move {
                    let _ = stopping.wait_for(|stopping| *stopping).await;
                }
            };
            let election = tokio::spawn(leader::run(client.clone(), lease, leader::Timings::default(), leads, stopped));
            tokio::spawn(restore::run(client.clone(), events.clone(), leading.clone()));
            let store = Arc::new(store::KubeStore::start(client.clone()).await);
            tokio::spawn(objects::run(client.clone(), store.watched(), events.clone(), leading.clone()));
            let service = controller::ControllerService::new(store)
                .with_agent_timeout(agent_timeout)
                .with_events(events)
                .with_stopping(stopping.clone());
            let service = Arc::new(service);
            tokio::spawn(service.clone().relocate(leading.clone()));
            tokio::spawn(service.clone().place(leading.clone()));
            tokio::spawn(service.clone().migrate(leading));
            let render: http::Render = Arc::new({
                let service = service.clone();
                move || {
                    let service = service.clone();
                    Box::pin(async move { service.metrics().await + &service.migration_metrics().await })
                }
            });
            tokio::spawn(serve_metrics(common.metrics_address, render));
            let router = Server::builder()
                .add_service(csi::identity_server::IdentityServer::new(identity::IdentityService))
                .add_service(csi::controller_server::ControllerServer::from_arc(service));
            let served = server::serve(router, &common.endpoint).await;
            // Wait for the leader to release the Lease before the process ends. Then the other
            // replica gets the Lease immediately, and not one lease duration later.
            let _ = tokio::time::timeout(Duration::from_secs(5), election).await;
            Ok(served?)
        }
        Command::Agent { common, node_name, config, pod_ip, rsync } => {
            app::configure(&common.api_group, &common.driver_name)?;
            let node_name = given(node_name).ok_or("agent: --node-name or NODE_NAME is required")?;
            let text = std::fs::read_to_string(&config).map_err(|e| format!("read {}: {e}", config.display()))?;
            let config = config::Config::parse(&text).map_err(|e| format!("{}: {e}", config.display()))?;
            let config = Arc::new(config.on_node(&node_name));
            let counters = Arc::new(metrics::AgentCounters::default());
            let client = kube::Client::try_default().await?;
            // The agent generates a new key every time it starts. The other agents read its
            // certificate from the `LocalPathNode` of this node.
            let identity = Arc::new(tls::Identity::generate().map_err(|e| format!("cannot make a key: {e}"))?);
            let address = match &given(pod_ip) {
                Some(ip) => {
                    let ip: IpAddr = ip.parse().map_err(|e| format!("pod IP {ip:?}: {e}"))?;
                    let any = if ip.is_ipv6() {
                        IpAddr::V6(Ipv6Addr::UNSPECIFIED)
                    } else {
                        IpAddr::V4(Ipv4Addr::UNSPECIFIED)
                    };
                    let listener = tokio::net::TcpListener::bind(SocketAddr::new(any, config.transfer.port)).await?;
                    let known = moving::known_agents(client.clone());
                    let tls = identity.server_config(known).map_err(|e| format!("TLS: {e}"))?;
                    let holder = Arc::new(moving::Holder::new(client.clone(), node_name.clone(), config.clone()));
                    let zstd_level = config.transfer.zstd_level();
                    tokio::spawn(transfer::serve(listener, tls, holder, rsync.clone(), zstd_level));
                    Some(SocketAddr::new(ip, config.transfer.port).to_string())
                }
                None => {
                    tracing::warn!("no pod IP given: this node neither gives out nor receives volumes");
                    None
                }
            };
            let transport = Arc::new(agent::Transport { address, identity, rsync });
            let node_client = client.clone();
            let agent = agent::Agent::new(client, node_name.clone(), config.clone(), counters.clone(), transport);
            tokio::spawn(agent.run());
            let render: http::Render = Arc::new({
                let (node_name, config) = (node_name.clone(), config.clone());
                move || {
                    let (node_name, config, counters) = (node_name.clone(), config.clone(), counters.clone());
                    Box::pin(async move {
                        // The values are read from the disk and the quota each time the page is
                        // requested.
                        let read = tokio::task::spawn_blocking(move || {
                            let (pools, volumes, trash) = agent::samples(&config);
                            let page = metrics::agent(&node_name, &pools, &volumes, &trash, &counters);
                            page + &metrics::fills(&node_name, &agent::fill_samples(&config))
                        });
                        read.await.unwrap_or_default()
                    })
                }
            });
            tokio::spawn(serve_metrics(common.metrics_address, render));
            let router = Server::builder()
                .add_service(csi::identity_server::IdentityServer::new(identity::IdentityService))
                .add_service(csi::node_server::NodeServer::new(
                    node::NodeService::new(node_name, config).fenced(kube::Api::all(node_client)),
                ));
            Ok(server::serve(router, &common.endpoint).await?)
        }
        Command::Crds { out, api_group } => {
            app::configure(&api_group, app::DEFAULT_DRIVER_NAME)?;
            std::fs::create_dir_all(&out)?;
            for (file, text) in api::crds() {
                std::fs::write(out.join(file), text)?;
            }
            Ok(())
        }
    }
}
