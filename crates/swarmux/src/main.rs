use std::{
    fs::OpenOptions,
    io::Write,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::{bail, Context};
use clap::{Parser, Subcommand};
use swarmux::{
    audit::Audit,
    bootstrap::{bootstrap_node, BootstrapPki},
    config::Config,
    store::Store,
    supervise,
    swarm::{Credentials, Swarm},
    tui, NodeEvent, NodeTarget, SupervisorOptions,
};
use swarmux_proto::{
    pki::{Ca, CertifiedKey, DEFAULT_LEAF_VALIDITY_DAYS},
    tls::{Identity, TrustAnchors},
    NodeMsg,
};

/// Swarmux orchestrator. With no subcommand, opens the terminal interface.
#[derive(Parser)]
#[command(version)]
struct Args {
    /// Configuration file.
    #[arg(long, default_value = "swarmux.toml")]
    config: PathBuf,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// Manage the swarm's certificate authority.
    Pki {
        /// Directory holding ca.pem and ca.key.
        #[arg(long, default_value = "pki")]
        dir: PathBuf,
        #[command(subcommand)]
        command: PkiCommand,
    },
    /// Set up the nodes configured with `ssh = ...` and exit. The interface
    /// does the same every time it starts.
    Bootstrap {
        /// Nodes to set up. Default: every node with `ssh = ...`.
        nodes: Vec<String>,
    },
    /// Connect to nodes and print link events until interrupted.
    Ping {
        /// Node to connect to, as `<node-id>=<host:port>`. Repeatable.
        #[arg(long = "node", required = true, value_parser = parse_node)]
        nodes: Vec<NodeTarget>,
        /// Orchestrator certificate (PEM).
        #[arg(long)]
        cert: PathBuf,
        /// Orchestrator private key (PEM).
        #[arg(long)]
        key: PathBuf,
        /// CA certificate that node certificates must chain to (PEM).
        #[arg(long)]
        ca: PathBuf,
    },
}

#[derive(Subcommand)]
enum PkiCommand {
    /// Create a new CA (ca.pem, ca.key).
    Init {
        #[arg(long, default_value = "swarmux")]
        name: String,
    },
    /// Issue a node certificate (<node-id>.pem, <node-id>.key).
    IssueNode {
        node_id: String,
        #[arg(long, default_value_t = DEFAULT_LEAF_VALIDITY_DAYS)]
        days: i64,
    },
    /// Issue an orchestrator certificate (<name>.pem, <name>.key).
    IssueClient {
        name: String,
        #[arg(long, default_value_t = DEFAULT_LEAF_VALIDITY_DAYS)]
        days: i64,
    },
}

fn parse_node(s: &str) -> Result<NodeTarget, String> {
    let (name, addr) = s.split_once('=').ok_or("expected <node-id>=<host:port>")?;
    if name.is_empty() || addr.is_empty() {
        return Err("expected <node-id>=<host:port>".into());
    }
    Ok(NodeTarget {
        name: name.to_owned(),
        addr: addr.to_owned(),
    })
}

/// Create `path` with `mode`, refusing to overwrite: clobbering a key is not recoverable.
fn write_new(path: &Path, contents: &str, mode: u32) -> anyhow::Result<()> {
    let mut f = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(mode)
        .open(path)
        .with_context(|| format!("creating {}", path.display()))?;
    f.write_all(contents.as_bytes())?;
    Ok(())
}

fn write_pair(dir: &Path, stem: &str, pair: &CertifiedKey) -> anyhow::Result<()> {
    if stem.is_empty() || stem.contains(['/', '\\']) || stem.starts_with('.') {
        bail!("{stem:?} cannot be used as a file name");
    }
    write_new(&dir.join(format!("{stem}.key")), &pair.key_pem, 0o600)?;
    write_new(&dir.join(format!("{stem}.pem")), &pair.cert_pem, 0o644)?;
    println!("wrote {0}/{stem}.pem and {0}/{stem}.key", dir.display());
    Ok(())
}

fn pki(dir: &Path, command: PkiCommand) -> anyhow::Result<()> {
    let load_ca = || -> anyhow::Result<Ca> {
        let cert = std::fs::read_to_string(dir.join("ca.pem")).context("reading ca.pem (run `pki init` first)")?;
        let key = std::fs::read_to_string(dir.join("ca.key")).context("reading ca.key")?;
        Ok(Ca::from_pem(&cert, &key)?)
    };
    match command {
        PkiCommand::Init { name } => {
            std::fs::create_dir_all(dir)?;
            let ca = Ca::generate(&name)?;
            let pair = CertifiedKey {
                cert_pem: ca.cert_pem().to_owned(),
                key_pem: ca.key_pem(),
            };
            write_pair(dir, "ca", &pair)
        }
        PkiCommand::IssueNode { node_id, days } => write_pair(dir, &node_id, &load_ca()?.issue_node(&node_id, days)?),
        PkiCommand::IssueClient { name, days } => write_pair(dir, &name, &load_ca()?.issue_client(&name, days)?),
    }
}

async fn ping(nodes: Vec<NodeTarget>, cert: &Path, key: &Path, ca: &Path) -> anyhow::Result<()> {
    let identity = Arc::new(Identity::from_files(cert, key).context("loading orchestrator identity")?);
    let roots = TrustAnchors::from_file(ca).context("loading CA")?;

    let mut handles = Vec::new();
    for target in nodes {
        let name = target.name.clone();
        let (handle, mut events) = supervise(target, identity.clone(), roots.clone(), SupervisorOptions::default());
        handles.push(handle);
        tokio::spawn(async move {
            while let Some(event) = events.recv().await {
                match event {
                    NodeEvent::Connected { boot_id, rebooted } => {
                        println!("{name}: online (boot {boot_id}, rebooted: {rebooted})")
                    }
                    NodeEvent::Disconnected { reason } => println!("{name}: OFFLINE - RECONNECTING ({reason})"),
                    NodeEvent::Rtt(rtt) => println!("{name}: rtt {rtt:?}"),
                    NodeEvent::Message(NodeMsg::Heartbeat {
                        uptime_ms,
                        live_sessions,
                    }) => {
                        println!("{name}: heartbeat (up {}s, {live_sessions} sessions)", uptime_ms / 1000)
                    }
                    NodeEvent::Message(other) => println!("{name}: {other:?}"),
                }
            }
        });
    }
    tokio::signal::ctrl_c().await?;
    Ok(())
}

/// The orchestrator's private state: registry, audit log, bootstrap CA.
fn open_state(cfg: &Config) -> anyhow::Result<(PathBuf, Audit)> {
    // Private: the audit log and registry describe everything this user ran.
    let state = cfg.state_dir().map_err(anyhow::Error::msg)?;
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&state)
        .with_context(|| format!("creating {}", state.display()))?;
    let audit = Audit::open(&state.join("audit.log"), &cfg.orchestrator.name).context("opening the audit log")?;
    Ok((state, audit))
}

/// Set up over SSH every node that asks for it (or only those in `only`).
/// Returns the credentials for talking to them, and what went wrong.
fn bootstrap(
    cfg: &Config,
    state: &Path,
    audit: &mut Audit,
    only: &[String],
) -> anyhow::Result<(Option<Credentials>, Vec<String>)> {
    if let Some(unknown) = only
        .iter()
        .find(|name| !cfg.nodes.iter().any(|n| n.ssh.is_some() && n.name == **name))
    {
        bail!("{unknown:?} is not a node with ssh = ... in the config");
    }
    if !cfg.nodes.iter().any(|n| n.ssh.is_some()) {
        return Ok((None, Vec::new()));
    }
    let o = &cfg.orchestrator;
    let pki = BootstrapPki::load_or_create(&state.join("bootstrap"), &o.name).context("opening the bootstrap CA")?;
    let mut failures = Vec::new();
    for node in cfg.nodes.iter().filter(|n| only.is_empty() || only.contains(&n.name)) {
        let Some(target) = &node.ssh else { continue };
        println!("{}: setting up over ssh ({target}) ...", node.name);
        let result = audit
            .record("bootstrap", &node.name, None, serde_json::json!({"ssh": target}))
            .context("refused: audit log is not writable")
            .and_then(|()| bootstrap_node(&o.ssh_bin, node, &pki));
        match result {
            Ok(done) if done.started => println!("{}: daemon started, listening on {}", node.name, done.listen),
            Ok(done) => println!("{}: daemon already running on {}", node.name, done.listen),
            Err(e) => {
                println!("{}: FAILED: {e:#}", node.name);
                failures.push(format!("{}: ssh setup failed: {e:#}", node.name));
            }
        }
    }
    Ok((Some(pki.credentials(&o.name)?), failures))
}

/// Open the interface described by `config_path` and run it until the user quits.
async fn interface(config_path: &Path) -> anyhow::Result<()> {
    let cfg = Config::load(config_path).map_err(anyhow::Error::msg)?;
    let o = &cfg.orchestrator;
    let configured = match (&o.cert, &o.key, &o.ca) {
        (Some(cert), Some(key), Some(ca)) => Some(Credentials {
            identity: Arc::new(Identity::from_files(cert, key).context("loading orchestrator identity")?),
            roots: TrustAnchors::from_file(ca).context("loading CA")?,
        }),
        _ => None,
    };
    let (state, mut audit) = open_state(&cfg)?;
    let store = Store::open(&state.join("swarmux.db")).context("opening the session registry")?;
    // A node that could not be set up is not fatal: it shows as offline, and
    // the others work.
    let (bootstrapped, failures) = bootstrap(&cfg, &state, &mut audit, &[])?;

    // The terminal belongs to the interface, so diagnostics go to a file.
    let log = OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .open(state.join("swarmux.log"))?;
    tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(std::sync::Mutex::new(log))
        .init();

    let (mut swarm, events) = Swarm::connect(
        &cfg,
        configured,
        bootstrapped,
        SupervisorOptions::default(),
        store,
        audit,
    );
    if !failures.is_empty() {
        swarm.notify(failures.join("; "));
    }
    tui::run(swarm, events).await?;
    println!("Detached. Sessions keep running on their nodes; run swarmux again to return to them.");
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let Some(command) = args.command else {
        return interface(&args.config).await;
    };
    tracing_subscriber::fmt().with_writer(std::io::stderr).init();
    match command {
        Command::Pki { dir, command } => pki(&dir, command),
        Command::Bootstrap { nodes } => {
            let cfg = Config::load(&args.config).map_err(anyhow::Error::msg)?;
            let (state, mut audit) = open_state(&cfg)?;
            let (_, failures) = bootstrap(&cfg, &state, &mut audit, &nodes)?;
            if !failures.is_empty() {
                bail!("{} of the nodes could not be set up", failures.len());
            }
            Ok(())
        }
        Command::Ping { nodes, cert, key, ca } => ping(nodes, &cert, &key, &ca).await,
    }
}
