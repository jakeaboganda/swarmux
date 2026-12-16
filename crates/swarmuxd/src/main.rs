use std::{net::SocketAddr, path::PathBuf};

use anyhow::Context;
use clap::Parser;
use swarmux_proto::tls::{Identity, TrustAnchors};
use swarmuxd::{Node, NodeOptions};

/// Swarmux node daemon.
#[derive(Parser)]
#[command(version)]
struct Args {
    /// This node's id; must match the DNS name in its certificate.
    #[arg(long)]
    node_id: String,
    /// UDP address to listen on.
    #[arg(long, default_value = "0.0.0.0:7422")]
    listen: SocketAddr,
    /// Node certificate (PEM).
    #[arg(long)]
    cert: PathBuf,
    /// Node private key (PEM).
    #[arg(long)]
    key: PathBuf,
    /// CA certificate that orchestrator certificates must chain to (PEM).
    #[arg(long)]
    ca: PathBuf,
    /// Directory for session records and output logs.
    #[arg(long, default_value = "/var/lib/swarmuxd")]
    data_dir: PathBuf,
    /// Recent output kept in memory per session for replay, in bytes.
    #[arg(long, default_value_t = 10 * 1024 * 1024)]
    ring_bytes: usize,
    /// Program used for sessions in Docker containers (e.g. `podman`).
    #[arg(long, default_value = "docker")]
    docker_bin: String,
    /// Program used for sessions in devcontainers.
    #[arg(long, default_value = "devcontainer")]
    devcontainer_bin: String,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt().with_writer(std::io::stderr).init();
    let args = Args::parse();

    let identity = Identity::from_files(&args.cert, &args.key).context("loading node identity")?;
    let roots = TrustAnchors::from_file(&args.ca).context("loading CA")?;
    let mut opts = NodeOptions::new(args.node_id, &args.data_dir);
    opts.sessions.ring_capacity = args.ring_bytes;
    opts.sessions.drivers.docker_bin = args.docker_bin;
    opts.sessions.drivers.devcontainer_bin = args.devcontainer_bin;
    let node = Node::bind(args.listen, &identity, &roots, opts)
        .with_context(|| format!("starting on {} with data in {}", args.listen, args.data_dir.display()))?;

    // If the daemon was started from a login shell that then goes away, it
    // must keep running. A handler (rather than ignoring the signal) is used
    // because ignored signals stay ignored in the agents we spawn.
    let mut hup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())?;
    tokio::spawn(async move { while hup.recv().await.is_some() {} });

    // systemd stops services with SIGTERM; close connections cleanly on either
    // signal so orchestrators see the drop at once instead of timing out.
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        _ = node.serve() => {}
        _ = tokio::signal::ctrl_c() => node.shutdown().await,
        _ = term.recv() => node.shutdown().await,
    }
    Ok(())
}
