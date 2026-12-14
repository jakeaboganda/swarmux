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
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt().with_writer(std::io::stderr).init();
    let args = Args::parse();

    let identity = Identity::from_files(&args.cert, &args.key).context("loading node identity")?;
    let roots = TrustAnchors::from_file(&args.ca).context("loading CA")?;
    let node = Node::bind(args.listen, &identity, &roots, NodeOptions::new(args.node_id))
        .with_context(|| format!("binding {}", args.listen))?;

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
