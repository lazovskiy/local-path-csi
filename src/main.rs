//! local-path-csi: `controller` runs next to the CSI sidecars, `agent` runs on every storage node.

#![forbid(unsafe_code)]

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::{Args, Parser, Subcommand};
use local_path_csi::agent::{Agent, Transport};
use local_path_csi::config::Config;
use local_path_csi::controller::{ControllerService, DEFAULT_AGENT_TIMEOUT};
use local_path_csi::csi::controller_server::ControllerServer;
use local_path_csi::csi::identity_server::IdentityServer;
use local_path_csi::csi::node_server::NodeServer;
use local_path_csi::events::Events;
use local_path_csi::http::Render;
use local_path_csi::identity::IdentityService;
use local_path_csi::leader::{LeaseRef, Timings};
use local_path_csi::metrics::AgentCounters;
use local_path_csi::moving::Holder;
use local_path_csi::node::NodeService;
use local_path_csi::server::serve;
use local_path_csi::store::KubeStore;
use local_path_csi::tls::Identity;
use local_path_csi::webhook::Registration;
use tonic::transport::Server;

/// jemalloc, not mallocng of musl: under mallocng the memory of the process grew all the time it
/// ran, while what the program held stayed the same.
#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// The Lease of the replica of the controller that leads, in the namespace of the release.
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
    /// Runs next to the CSI sidecars: places volumes on nodes and moves them.
    Controller {
        #[command(flatten)]
        common: Common,
        /// A node whose agent has not reported for this long takes no new volumes and no resizes.
        #[arg(long, value_name = "SECONDS", default_value_t = DEFAULT_AGENT_TIMEOUT.as_secs())]
        agent_timeout: u64,
        /// Serve the pod webhook there, over TLS; needs POD_NAMESPACE. Without the option there is
        /// no webhook.
        #[arg(long, value_name = "ADDR")]
        webhook_address: Option<SocketAddr>,
        /// Service the API server calls the webhook through.
        #[arg(long, value_name = "NAME", default_value = "local-path-csi-webhook")]
        webhook_service: String,
        /// Secret that keeps the certificate of the webhook.
        #[arg(long, value_name = "NAME", default_value = "local-path-csi-webhook")]
        webhook_secret: String,
        /// MutatingWebhookConfiguration that is told the certificate.
        #[arg(long, value_name = "NAME", default_value = "local-path-csi")]
        webhook_configuration: String,
    },
    /// Runs on every storage node: keeps the volumes of the node.
    Agent {
        #[command(flatten)]
        common: Common,
        /// Name of the node the agent runs on.
        #[arg(long, value_name = "NAME", env = "NODE_NAME")]
        node_name: Option<String>,
        /// Pools of the storage nodes, JSON.
        #[arg(long, value_name = "FILE", default_value = "/etc/local-path-csi/config.json")]
        config: PathBuf,
        /// Address the agents of other nodes reach this one at; without it the node neither gives
        /// out nor receives volumes.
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
        #[arg(long, value_name = "GROUP", default_value = local_path_csi::DEFAULT_API_GROUP)]
        api_group: String,
    },
}

/// The options of both the controller and the agent.
#[derive(Args)]
struct Common {
    /// CSI socket to listen on.
    #[arg(long, value_name = "unix://PATH", default_value = "unix:///csi/csi.sock")]
    endpoint: String,
    /// Address of /metrics and /healthz.
    #[arg(long, value_name = "ADDR", default_value = "0.0.0.0:9753")]
    metrics_address: SocketAddr,
    /// API group of LocalPathVolume and LocalPathNode.
    #[arg(long, value_name = "GROUP", default_value = local_path_csi::DEFAULT_API_GROUP)]
    api_group: String,
    /// Name reported to the kubelet and written into every PersistentVolume.
    #[arg(long, value_name = "NAME", default_value = local_path_csi::DEFAULT_DRIVER_NAME)]
    driver_name: String,
}

/// An environment variable that is set but empty is taken for one that is not set.
fn given(value: Option<String>) -> Option<String> {
    value.filter(|value| !value.is_empty())
}

/// The webhook only helps the scheduler: when it cannot start, the driver works without it.
async fn serve_webhook(
    client: kube::Client,
    registration: Registration,
    address: SocketAddr,
    store: Arc<KubeStore>,
    agent_timeout: Duration,
) {
    let started = async {
        let serving = local_path_csi::webhook::certificate(&client, &registration).await?;
        let tls = serving.server_config()?;
        tokio::spawn(local_path_csi::webhook::keep_trusted(client, registration, serving.authority));
        local_path_csi::webhook::serve(address, tls, store, agent_timeout.as_secs()).await?;
        Ok::<(), local_path_csi::tls::Error>(())
    };
    if let Err(e) = started.await {
        tracing::error!(%address, error = %e, "cannot serve the pod webhook: pods are scheduled without its advice");
    }
}

/// A metrics endpoint that cannot start is reported and does not stop the driver.
async fn serve_metrics(address: SocketAddr, render: Render) {
    #[cfg(feature = "heap-profiling")]
    let render: Render = Arc::new(move || {
        let page = render();
        Box::pin(async move { page.await + &local_path_csi::heap::metrics() })
    });
    if let Err(e) = local_path_csi::http::serve(address, render).await {
        tracing::error!(%address, error = %e, "cannot serve metrics");
    }
}

fn main() -> Result<(), Error> {
    // The remote shell of rsync: its arguments are a command for the far side, not options.
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    if arguments.first().is_some_and(|command| command == "rsh") {
        std::process::exit(local_path_csi::transfer::rsh(&arguments[1..]));
    }
    let cli = Cli::parse();
    if matches!(cli.command, Command::Agent { .. }) {
        // The agent starts processes, and some of them outlive the one that started them: the
        // process that was started stays behind to collect those, and the agent goes on in
        // another. Before the runtime: the process that stays behind has one of its own.
        local_path_csi::init::supervise()
            .map_err(|e| format!("agent: cannot start the process that collects its children: {e}"))?;
    }
    tokio::runtime::Builder::new_multi_thread().enable_all().build()?.block_on(run(cli.command))
}

async fn run(command: Command) -> Result<(), Error> {
    tracing_subscriber::fmt().with_ansi(false).init();
    match command {
        Command::Controller {
            common,
            agent_timeout,
            webhook_address,
            webhook_service,
            webhook_secret,
            webhook_configuration,
        } => {
            let agent_timeout = Duration::from_secs(agent_timeout);
            local_path_csi::configure(&common.api_group, &common.driver_name)?;
            let client = kube::Client::try_default().await?;
            let instance = std::env::var("HOSTNAME").ok();
            let events = Arc::new(Events::new(client.clone(), "local-path-csi-controller", instance.clone()));
            let stopping = local_path_csi::server::stopping();
            // What decides about volumes on its own, with no call to answer, runs in one replica.
            let namespace = std::env::var("POD_NAMESPACE").ok().filter(|namespace| !namespace.is_empty());
            let (leads, leading) = tokio::sync::watch::channel(namespace.is_none());
            let election = namespace.clone().map(|namespace| {
                let identity = instance.unwrap_or_else(|| format!("local-path-csi-{}", std::process::id()));
                let lease = LeaseRef { name: LEASE.into(), namespace, identity };
                let mut stopping = stopping.clone();
                let stopped = async move {
                    let _ = stopping.wait_for(|stopping| *stopping).await;
                };
                tokio::spawn(local_path_csi::leader::run(client.clone(), lease, Timings::default(), leads, stopped))
            });
            if election.is_none() {
                tracing::warn!("no POD_NAMESPACE: this process takes itself for the only controller");
            }
            tokio::spawn(local_path_csi::restore::run(client.clone(), events.clone(), leading.clone()));
            let webhook = webhook_address.map(|_| webhook_configuration.clone());
            let store = Arc::new(KubeStore::start(client.clone()).await.with_webhook(webhook));
            if let Some(address) = webhook_address {
                let registration = Registration {
                    namespace: namespace.ok_or("controller: the webhook needs POD_NAMESPACE")?,
                    secret: webhook_secret,
                    service: webhook_service,
                    configuration: webhook_configuration,
                };
                tokio::spawn(serve_webhook(client, registration, address, store.clone(), agent_timeout));
            }
            let service = ControllerService::new(store)
                .with_agent_timeout(agent_timeout)
                .with_events(events)
                .with_stopping(stopping.clone());
            let service = Arc::new(service);
            tokio::spawn(service.clone().relocate(leading.clone()));
            tokio::spawn(service.clone().migrate(leading));
            let render: Render = Arc::new({
                let service = service.clone();
                move || {
                    let service = service.clone();
                    Box::pin(async move { service.metrics().await + &service.migration_metrics().await })
                }
            });
            tokio::spawn(serve_metrics(common.metrics_address, render));
            let router = Server::builder()
                .add_service(IdentityServer::new(IdentityService))
                .add_service(ControllerServer::from_arc(service));
            let served = serve(router, &common.endpoint).await;
            // The leader gives the Lease up before the process ends: the other replica has it at
            // once then, and not a lease duration later.
            if let Some(election) = election {
                let _ = tokio::time::timeout(Duration::from_secs(5), election).await;
            }
            Ok(served?)
        }
        Command::Agent { common, node_name, config, pod_ip, rsync } => {
            local_path_csi::configure(&common.api_group, &common.driver_name)?;
            let node_name = given(node_name).ok_or("agent: --node-name or NODE_NAME is required")?;
            let text = std::fs::read_to_string(&config).map_err(|e| format!("read {}: {e}", config.display()))?;
            let config = Arc::new(Config::parse(&text).map_err(|e| format!("{}: {e}", config.display()))?);
            let counters = Arc::new(AgentCounters::default());
            let client = kube::Client::try_default().await?;
            // A key of its own every time the agent starts: the other agents learn the
            // certificate from the LocalPathNode of this node.
            let identity = Arc::new(Identity::generate().map_err(|e| format!("cannot make a key: {e}"))?);
            let address = match &given(pod_ip) {
                Some(ip) => {
                    let ip: IpAddr = ip.parse().map_err(|e| format!("pod IP {ip:?}: {e}"))?;
                    let any = if ip.is_ipv6() {
                        IpAddr::V6(Ipv6Addr::UNSPECIFIED)
                    } else {
                        IpAddr::V4(Ipv4Addr::UNSPECIFIED)
                    };
                    let listener = tokio::net::TcpListener::bind(SocketAddr::new(any, config.transfer.port)).await?;
                    let known = local_path_csi::moving::known_agents(client.clone());
                    let tls = identity.server_config(known).map_err(|e| format!("TLS: {e}"))?;
                    let holder = Arc::new(Holder::new(client.clone(), node_name.clone(), config.clone()));
                    let zstd_level = config.transfer.zstd_level();
                    tokio::spawn(local_path_csi::transfer::serve(listener, tls, holder, rsync.clone(), zstd_level));
                    Some(SocketAddr::new(ip, config.transfer.port).to_string())
                }
                None => {
                    tracing::warn!("no pod IP given: this node neither gives out nor receives volumes");
                    None
                }
            };
            let transport = Arc::new(Transport { address, identity, rsync });
            let node_client = client.clone();
            let agent = Agent::new(client, node_name.clone(), config.clone(), counters.clone(), transport);
            tokio::spawn(agent.run());
            let render: Render = Arc::new({
                let (node_name, config) = (node_name.clone(), config.clone());
                move || {
                    let (node_name, config, counters) = (node_name.clone(), config.clone(), counters.clone());
                    Box::pin(async move {
                        // The values are read from the disk and the quota when the page is asked for.
                        let read = tokio::task::spawn_blocking(move || {
                            let (pools, volumes, trash) = local_path_csi::agent::samples(&config);
                            local_path_csi::metrics::agent(&node_name, &pools, &volumes, &trash, &counters)
                        });
                        read.await.unwrap_or_default()
                    })
                }
            });
            tokio::spawn(serve_metrics(common.metrics_address, render));
            let router = Server::builder()
                .add_service(IdentityServer::new(IdentityService))
                .add_service(NodeServer::new(NodeService::new(node_name, config).fenced(kube::Api::all(node_client))));
            Ok(serve(router, &common.endpoint).await?)
        }
        Command::Crds { out, api_group } => {
            local_path_csi::configure(&api_group, local_path_csi::DEFAULT_DRIVER_NAME)?;
            std::fs::create_dir_all(&out)?;
            for (file, text) in local_path_csi::api::crds() {
                std::fs::write(out.join(file), text)?;
            }
            Ok(())
        }
    }
}
