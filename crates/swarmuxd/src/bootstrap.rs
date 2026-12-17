//! Setting a node up over SSH: the orchestrator pipes a certificate bundle to
//! `swarmuxd --bootstrap`, which installs it and leaves a daemon running
//! after the SSH session has gone.

use std::{
    fs::{DirBuilder, File, OpenOptions},
    io::Write,
    os::unix::{
        fs::{DirBuilderExt, OpenOptionsExt},
        process::CommandExt,
    },
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::{Duration, Instant},
};

use anyhow::{bail, Context};
use rustix::fs::{flock, FlockOperation};
use swarmux_proto::{
    pki::NodeBundle,
    tls::{Identity, TrustAnchors},
};

const READY_TIMEOUT: Duration = Duration::from_secs(10);

/// Held by the one daemon that owns a data directory. A second daemon on the
/// same directory would declare the first one's sessions dead.
pub struct DataDirLock(#[allow(dead_code)] File);

impl DataDirLock {
    /// Take the lock, or return `None` if a running daemon has it.
    pub fn acquire(data_dir: &Path) -> std::io::Result<Option<DataDirLock>> {
        DirBuilder::new().recursive(true).mode(0o700).create(data_dir)?;
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .mode(0o600)
            .open(data_dir.join("lock"))?;
        match flock(&file, FlockOperation::NonBlockingLockExclusive) {
            Ok(()) => Ok(Some(DataDirLock(file))),
            Err(rustix::io::Errno::WOULDBLOCK) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }
}

/// Where a bootstrapped daemon keeps its certificates.
pub struct TlsPaths {
    pub cert: PathBuf,
    pub key: PathBuf,
    pub ca: PathBuf,
}

impl TlsPaths {
    pub fn under(data_dir: &Path) -> TlsPaths {
        let dir = data_dir.join("tls");
        TlsPaths {
            cert: dir.join("node.pem"),
            key: dir.join("node.key"),
            ca: dir.join("ca.pem"),
        }
    }
}

fn info_path(data_dir: &Path) -> PathBuf {
    data_dir.join("daemon.info")
}

/// Record that this process is serving on `addr`, for a later bootstrap to find.
pub fn write_info(data_dir: &Path, addr: std::net::SocketAddr) -> std::io::Result<()> {
    write_private(&info_path(data_dir), &format!("{}\n{addr}\n", std::process::id()))
}

/// The running daemon's pid and listen address.
pub fn read_info(data_dir: &Path) -> Option<(u32, String)> {
    let text = std::fs::read_to_string(info_path(data_dir)).ok()?;
    let mut lines = text.lines();
    Some((lines.next()?.parse().ok()?, lines.next()?.to_owned()))
}

/// Write `contents` to `path`, readable by this user only, replacing it whole.
fn write_private(path: &Path, contents: &str) -> std::io::Result<()> {
    let tmp = path.with_extension("tmp");
    let _ = std::fs::remove_file(&tmp);
    let mut f = OpenOptions::new().write(true).create_new(true).mode(0o600).open(&tmp)?;
    f.write_all(contents.as_bytes())?;
    std::fs::rename(tmp, path)
}

#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
    /// A daemon was started and is listening on this address.
    Started(String),
    /// A daemon that trusts the same CA was already running.
    Running(String),
}

impl std::fmt::Display for Outcome {
    /// The line the orchestrator reads from the SSH session.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Outcome::Started(addr) => write!(f, "SWARMUXD STARTED {addr}"),
            Outcome::Running(addr) => write!(f, "SWARMUXD RUNNING {addr}"),
        }
    }
}

/// Install `bundle` under `data_dir` and make sure a daemon is serving it.
///
/// `daemon_args` are passed to the daemon on top of its certificate and data
/// directory flags. A daemon that is already running is left alone if it
/// trusts the same CA, and is an error otherwise: its trust is never swapped
/// underneath it.
pub fn run(data_dir: &Path, bundle: &str, daemon_args: &[String]) -> anyhow::Result<Outcome> {
    let bundle = NodeBundle::from_pem(bundle)?;
    Identity::from_pem(&bundle.node.cert_pem, &bundle.node.key_pem).context("the node certificate and key")?;
    TrustAnchors::from_pem(&bundle.ca_pem).context("the CA certificate")?;
    let tls = TlsPaths::under(data_dir);

    let Some(lock) = DataDirLock::acquire(data_dir)? else {
        let trusted = std::fs::read_to_string(&tls.ca).unwrap_or_default();
        if trusted.trim() != bundle.ca_pem.trim() {
            bail!(
                "a daemon that trusts a different orchestrator is already running on {}; stop it first",
                data_dir.display()
            );
        }
        let (_, addr) = read_info(data_dir).context("a daemon is running but has not said where it listens")?;
        return Ok(Outcome::Running(addr));
    };

    DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(data_dir.join("tls"))?;
    write_private(&tls.cert, &bundle.node.cert_pem)?;
    write_private(&tls.key, &bundle.node.key_pem)?;
    write_private(&tls.ca, &bundle.ca_pem)?;
    let _ = std::fs::remove_file(info_path(data_dir));

    let log_path = data_dir.join("swarmuxd.log");
    let log = OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .open(&log_path)?;
    // The daemon takes the lock itself.
    drop(lock);
    let mut child = Command::new(std::env::current_exe()?)
        .args(daemon_args)
        .arg("--cert")
        .arg(&tls.cert)
        .arg("--key")
        .arg(&tls.key)
        .arg("--ca")
        .arg(&tls.ca)
        .arg("--data-dir")
        .arg(data_dir)
        // Nothing may tie the daemon to the SSH session that started it.
        .stdin(Stdio::null())
        .stdout(log.try_clone()?)
        .stderr(log)
        .process_group(0)
        .spawn()
        .context("starting the daemon")?;

    let deadline = Instant::now() + READY_TIMEOUT;
    loop {
        if let Some((pid, addr)) = read_info(data_dir) {
            if pid == child.id() {
                return Ok(Outcome::Started(addr));
            }
        }
        let exited = child.try_wait()?;
        if exited.is_some() || Instant::now() >= deadline {
            if exited.is_none() {
                let _ = child.kill();
            }
            let log = std::fs::read_to_string(&log_path).unwrap_or_default();
            let tail: Vec<&str> = log.lines().rev().take(5).collect();
            let tail: Vec<&str> = tail.into_iter().rev().collect();
            bail!(
                "the daemon did not start; {} ends:\n{}",
                log_path.display(),
                tail.join("\n")
            );
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}
