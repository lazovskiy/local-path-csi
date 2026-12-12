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
    agent, api, config, controller, csi, events, http, identity, init, leader, metrics, moving, node, restore, server,
    store, tls, transfer, webhook,
};

use clap::builder::NonEmptyStringValueParser;
use clap::{Args, Parser, Subcommand};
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
        /// Namespace of the release: the Lease of the leading replica and the Secret of the
        /// webhook are there.
        #[arg(long, value_name = "NAMESPACE", env = "POD_NAMESPACE", value_parser = NonEmptyStringValueParser::new())]
        namespace: String,
        /// A node whose agent has not reported for this long takes no new volumes and no resizes.
        #[arg(long, value_name = "SECONDS", default_value_t = controller::DEFAULT_AGENT_TIMEOUT.as_secs())]
        agent_timeout: u64,
        /// Serve the pod webhook there, over TLS. Without the option there is no webhook.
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
        #[arg(long, value_name = "GROUP", default_value = app::DEFAULT_API_GROUP)]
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
    #[arg(long, value_name = "GROUP", default_value = app::DEFAULT_API_GROUP)]
    api_group: String,
    /// Name reported to the kubelet and written into every PersistentVolume.
    #[arg(long, value_name = "NAME", default_value = app::DEFAULT_DRIVER_NAME)]
    driver_name: String,
}

/// An environment variable that is set but empty is taken for one that is not set.
fn given(value: Option<String>) -> Option<String> {
    value.filter(|value| !value.is_empty())
}

/// A metrics endpoint that cannot start is reported and does not stop the driver.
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
    // The remote shell of rsync: its arguments are a command for the far side, not options.
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    if arguments.first().is_some_and(|command| command == "rsh") {
        std::process::exit(transfer::rsh(&arguments[1..]));
    }
    let cli = Cli::parse();
    if matches!(cli.command, Command::Agent { .. }) {
        // The agent starts processes, and some of them outlive the one that started them: the
        // process that was started stays behind to collect those, and the agent goes on in
        // another. Before the runtime: the process that stays behind has one of its own.
        init::supervise().map_err(|e| format!("agent: cannot start the process that collects its children: {e}"))?;
    }
    tokio::runtime::Builder::new_multi_thread().enable_all().build()?.block_on(run(cli.command))
}

async fn run(command: Command) -> Result<(), Error> {
    tracing_subscriber::fmt().with_ansi(false).init();
    match command {
        Command::Controller {
            common,
            namespace,
            agent_timeout,
            webhook_address,
            webhook_service,
            webhook_secret,
            webhook_configuration,
        } => {
            let agent_timeout = Duration::from_secs(agent_timeout);
            app::configure(&common.api_group, &common.driver_name)?;
            let client = kube::Client::try_default().await?;
            // The name of the pod: it tells the replicas apart in the Lease and in the events. Two replicas
            // under one name would both take the Lease for their own.
            let instance = std::env::var("HOSTNAME")
                .ok()
                .filter(|name| !name.is_empty())
                .unwrap_or_else(|| rustix::system::uname().nodename().to_string_lossy().into_owned());
            // Before anything is started: a webhook that cannot be registered stops the controller.
            let webhook_served = match webhook_address {
                Some(address) => {
                    let registration = webhook::Registration {
                        client: client.clone(),
                        namespace: namespace.clone(),
                        secret: webhook_secret,
                        service: webhook_service,
                        configuration: webhook_configuration.clone(),
                    };
                    Some((address, registration.register().await.map_err(|e| format!("webhook: {e}"))?))
                }
                None => None,
            };
            let events =
                Arc::new(events::Events::new(client.clone(), "local-path-csi-controller", Some(instance.clone())));
            let stopping = server::stopping();
            // What decides about volumes on its own, with no call to answer, runs in one replica.
            let (leads, leading) = tokio::sync::watch::channel(false);
            let lease = leader::LeaseRef { name: LEASE.into(), namespace: namespace.clone(), identity: instance };
            let stopped = {
                let mut stopping = stopping.clone();
                async move {
                    let _ = stopping.wait_for(|stopping| *stopping).await;
                }
            };
            let election = tokio::spawn(leader::run(client.clone(), lease, leader::Timings::default(), leads, stopped));
            tokio::spawn(restore::run(client.clone(), events.clone(), leading.clone()));
            let webhook = webhook_address.map(|_| webhook_configuration.clone());
            let store = Arc::new(store::KubeStore::start(client.clone()).await.with_webhook(webhook));
            let webhook_served = {
                let store = store.clone();
                async move {
                    let Some((address, tls)) = webhook_served else { return std::future::pending().await };
                    let webhook = webhook::Webhook::new(store).with_agent_timeout(agent_timeout);
                    webhook.serve(address, tls).await.map_err(|e| format!("{address}: {e}"))
                }
            };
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
            // The webhook is served beside the CSI calls: when it cannot be, the controller stops.
            let served = tokio::select! {
                served = server::serve(router, &common.endpoint) => served,
                Err(e) = webhook_served => return Err(format!("webhook: cannot serve on {e}").into()),
            };
            // The leader gives the Lease up before the process ends: the other replica has it at
            // once then, and not a lease duration later.
            let _ = tokio::time::timeout(Duration::from_secs(5), election).await;
            Ok(served?)
        }
        Command::Agent { common, node_name, config, pod_ip, rsync } => {
            app::configure(&common.api_group, &common.driver_name)?;
            let node_name = given(node_name).ok_or("agent: --node-name or NODE_NAME is required")?;
            let text = std::fs::read_to_string(&config).map_err(|e| format!("read {}: {e}", config.display()))?;
            let config = Arc::new(config::Config::parse(&text).map_err(|e| format!("{}: {e}", config.display()))?);
            let counters = Arc::new(metrics::AgentCounters::default());
            let client = kube::Client::try_default().await?;
            // A key of its own every time the agent starts: the other agents learn the
            // certificate from the LocalPathNode of this node.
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
                        // The values are read from the disk and the quota when the page is asked for.
                        let read = tokio::task::spawn_blocking(move || {
                            let (pools, volumes, trash) = agent::samples(&config);
                            metrics::agent(&node_name, &pools, &volumes, &trash, &counters)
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
