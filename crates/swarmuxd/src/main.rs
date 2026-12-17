use std::{
    io::Read,
    net::SocketAddr,
    path::{Path, PathBuf},
};

use anyhow::{bail, Context};
use clap::Parser;
use swarmux_proto::tls::{Identity, TrustAnchors};
use swarmuxd::{
    bootstrap::{self, DataDirLock},
    Node, NodeOptions,
};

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
    #[arg(long, required_unless_present = "bootstrap")]
    cert: Option<PathBuf>,
    /// Node private key (PEM).
    #[arg(long, required_unless_present = "bootstrap")]
    key: Option<PathBuf>,
    /// CA certificate that orchestrator certificates must chain to (PEM).
    #[arg(long, required_unless_present = "bootstrap")]
    ca: Option<PathBuf>,
    /// Directory for session records and output logs.
    /// [default: /var/lib/swarmuxd, or ~/.local/state/swarmuxd with --bootstrap]
    #[arg(long)]
    data_dir: Option<PathBuf>,
    /// Recent output kept in memory per session for replay, in bytes.
    #[arg(long, default_value_t = 10 * 1024 * 1024)]
    ring_bytes: usize,
    /// Program used for sessions in Docker containers (e.g. `podman`).
    #[arg(long, default_value = "docker")]
    docker_bin: String,
    /// Program used for sessions in devcontainers.
    #[arg(long, default_value = "devcontainer")]
    devcontainer_bin: String,
    /// Read a certificate bundle from standard input, install it in the data
    /// directory and leave a daemon running in the background. This is what
    /// `swarmux` runs over SSH for nodes configured with `ssh = ...`.
    #[arg(long, conflicts_with_all = ["cert", "key", "ca"])]
    bootstrap: bool,
}

fn user_state_dir() -> anyhow::Result<PathBuf> {
    if let Some(xdg) = std::env::var_os("XDG_STATE_HOME").filter(|v| !v.is_empty()) {
        return Ok(PathBuf::from(xdg).join("swarmuxd"));
    }
    let home = std::env::var_os("HOME").context("HOME is not set; pass --data-dir")?;
    Ok(PathBuf::from(home).join(".local/state/swarmuxd"))
}

fn bootstrap(args: &Args) -> anyhow::Result<()> {
    let data_dir = match &args.data_dir {
        Some(dir) => dir.clone(),
        None => user_state_dir()?,
    };
    let mut bundle = String::new();
    std::io::stdin()
        .read_to_string(&mut bundle)
        .context("reading the certificate bundle from standard input")?;
    let daemon_args = [
        "--node-id".to_owned(),
        args.node_id.clone(),
        "--listen".to_owned(),
        args.listen.to_string(),
        "--ring-bytes".to_owned(),
        args.ring_bytes.to_string(),
        "--docker-bin".to_owned(),
        args.docker_bin.clone(),
        "--devcontainer-bin".to_owned(),
        args.devcontainer_bin.clone(),
    ];
    println!("{}", bootstrap::run(&data_dir, &bundle, &daemon_args)?);
    Ok(())
}

async fn serve(args: Args, cert: &Path, key: &Path, ca: &Path) -> anyhow::Result<()> {
    let data_dir = args.data_dir.unwrap_or_else(|| "/var/lib/swarmuxd".into());
    let Some(_lock) = DataDirLock::acquire(&data_dir).with_context(|| format!("locking {}", data_dir.display()))?
    else {
        bail!("another swarmuxd is already using {}", data_dir.display());
    };

    let identity = Identity::from_files(cert, key).context("loading node identity")?;
    let roots = TrustAnchors::from_file(ca).context("loading CA")?;
    let mut opts = NodeOptions::new(args.node_id, &data_dir);
    opts.sessions.ring_capacity = args.ring_bytes;
    opts.sessions.drivers.docker_bin = args.docker_bin;
    opts.sessions.drivers.devcontainer_bin = args.devcontainer_bin;
    let node = Node::bind(args.listen, &identity, &roots, opts)
        .with_context(|| format!("starting on {} with data in {}", args.listen, data_dir.display()))?;
    bootstrap::write_info(&data_dir, node.local_addr())?;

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

fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(std::io::stderr)
        .init();
    let args = Args::parse();
    if args.bootstrap {
        return bootstrap(&args);
    }
    let (Some(cert), Some(key), Some(ca)) = (args.cert.clone(), args.key.clone(), args.ca.clone()) else {
        bail!("--cert, --key and --ca are required");
    };
    tokio::runtime::Runtime::new()?.block_on(serve(args, &cert, &key, &ca))
}
