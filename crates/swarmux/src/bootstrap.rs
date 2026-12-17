//! Setting nodes up over SSH instead of provisioning certificates by hand.
//!
//! The orchestrator keeps a certificate authority of its own in its state
//! directory. For a node configured with `ssh = ...` it issues a node
//! certificate, pipes it through `ssh` to `swarmuxd --bootstrap`, and from
//! then on talks to that daemon over QUIC like any other. The node trusts
//! only this orchestrator's CA, and the CA key never leaves this machine.

use std::{
    fs::{DirBuilder, OpenOptions},
    io::Write,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::Path,
    process::{Command, Stdio},
    sync::Arc,
};

use anyhow::{bail, Context};
use swarmux_proto::{
    pki::{Ca, NodeBundle},
    tls::{Identity, TrustAnchors},
};

use crate::{config::NodeConfig, swarm::Credentials};

/// Bootstrapped daemons are not re-issued certificates while they run, so
/// theirs last as long as the CA does.
const VALIDITY_DAYS: i64 = 3650;
/// Give up on an unreachable host instead of stalling startup.
const CONNECT_TIMEOUT_SECS: u32 = 10;

pub struct BootstrapPki {
    ca: Ca,
}

impl BootstrapPki {
    /// Load the CA kept in `dir`, creating both on first use.
    pub fn load_or_create(dir: &Path, name: &str) -> anyhow::Result<BootstrapPki> {
        DirBuilder::new().recursive(true).mode(0o700).create(dir)?;
        let (cert_path, key_path) = (dir.join("ca.pem"), dir.join("ca.key"));
        if !key_path.exists() {
            let ca = Ca::generate(&format!("{name} bootstrap"))?;
            let write = |path: &Path, text: &str| -> std::io::Result<()> {
                // Never overwrite: nodes already set up trust the existing key.
                let mut f = OpenOptions::new().write(true).create_new(true).mode(0o600).open(path)?;
                f.write_all(text.as_bytes())
            };
            write(&key_path, &ca.key_pem()).with_context(|| format!("creating {}", key_path.display()))?;
            let _ = std::fs::remove_file(&cert_path);
            write(&cert_path, ca.cert_pem())?;
        }
        let cert = std::fs::read_to_string(&cert_path).with_context(|| format!("reading {}", cert_path.display()))?;
        let key = std::fs::read_to_string(&key_path).with_context(|| format!("reading {}", key_path.display()))?;
        Ok(BootstrapPki {
            ca: Ca::from_pem(&cert, &key)?,
        })
    }

    /// A client identity for this run. It exists only in memory.
    pub fn credentials(&self, name: &str) -> anyhow::Result<Credentials> {
        let client = self.ca.issue_client(name, VALIDITY_DAYS)?;
        Ok(Credentials {
            identity: Arc::new(Identity::from_pem(&client.cert_pem, &client.key_pem)?),
            roots: TrustAnchors::from_pem(self.ca.cert_pem())?,
        })
    }

    fn bundle(&self, node_id: &str) -> anyhow::Result<NodeBundle> {
        Ok(NodeBundle {
            node: self.ca.issue_node(node_id, VALIDITY_DAYS)?,
            ca_pem: self.ca.cert_pem().to_owned(),
        })
    }
}

/// Quote `arg` for the shell that runs the command on the node.
fn quote(arg: &str) -> String {
    format!("'{}'", arg.replace('\'', "'\\''"))
}

/// The command run on the node.
fn remote_command(node: &NodeConfig) -> String {
    let mut words = vec![
        "exec".to_owned(),
        quote(node.remote_bin.as_deref().unwrap_or("swarmuxd")),
        "--bootstrap".to_owned(),
        "--node-id".to_owned(),
        quote(&node.name),
        "--listen".to_owned(),
        quote(&node.listen_addr()),
    ];
    if let Some(dir) = &node.data_dir {
        words.extend(["--data-dir".to_owned(), quote(dir)]);
    }
    words.join(" ")
}

/// What the node reported.
#[derive(Debug, PartialEq, Eq)]
pub struct Bootstrapped {
    /// False if a daemon was already running there.
    pub started: bool,
    /// The address the daemon listens on, as the node sees it.
    pub listen: String,
}

/// Make sure a daemon that trusts `pki` is running on `node`, over SSH.
/// A daemon already running there, and its sessions, are left untouched.
pub fn bootstrap_node(ssh_bin: &str, node: &NodeConfig, pki: &BootstrapPki) -> anyhow::Result<Bootstrapped> {
    let target = node.ssh.as_deref().context("node has no ssh target")?;
    let bundle = pki.bundle(&node.name)?.to_pem();
    let mut child = Command::new(ssh_bin)
        .arg("-T")
        .arg("-o")
        .arg(format!("ConnectTimeout={CONNECT_TIMEOUT_SECS}"))
        .args(&node.ssh_args)
        .arg("--")
        .arg(target)
        .arg(remote_command(node))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .with_context(|| format!("running {ssh_bin}"))?;
    // The private key travels inside the SSH session and nowhere else.
    if let Some(mut stdin) = child.stdin.take() {
        // A failure here shows up as the command's own error below.
        let _ = stdin.write_all(bundle.as_bytes());
    }
    let out = child.wait_with_output()?;
    let stdout = String::from_utf8_lossy(&out.stdout);
    let report = stdout.lines().find_map(|line| line.strip_prefix("SWARMUXD "));
    match report.and_then(|r| r.split_once(' ')) {
        Some((state @ ("STARTED" | "RUNNING"), listen)) if out.status.success() => Ok(Bootstrapped {
            started: state == "STARTED",
            listen: listen.to_owned(),
        }),
        _ => {
            let stderr = String::from_utf8_lossy(&out.stderr);
            let why = stderr.trim().lines().last().unwrap_or("no output").to_owned();
            bail!("{ssh_bin} {target}: {why} ({})", out.status)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;
    use crate::config::Config;

    fn node(extra: &str) -> NodeConfig {
        let text =
            format!("[orchestrator]\n[[node]]\nname='node-a'\naddr='gpu.example:7500'\nssh='dev@gpu.example'\n{extra}");
        Config::parse(&text).unwrap().nodes.remove(0)
    }

    /// A stand-in SSH client: records its arguments and input, then runs `body`.
    fn fake_ssh(dir: &Path, body: &str) -> String {
        let path = dir.join("ssh");
        let script = format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > {0}/args\ncat > {0}/stdin\n{body}\n",
            dir.display()
        );
        std::fs::write(&path, script).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path.to_str().unwrap().to_owned()
    }

    #[test]
    fn the_ca_is_created_once_private_and_reused() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("bootstrap");
        let first = BootstrapPki::load_or_create(&state, "laptop").unwrap();
        let again = BootstrapPki::load_or_create(&state, "laptop").unwrap();
        assert_eq!(first.ca.cert_pem(), again.ca.cert_pem());
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!((mode(&state), mode(&state.join("ca.key"))), (0o700, 0o600));

        // A node set up by the first run accepts a client from a later run.
        let bundle = first.bundle("node-a").unwrap();
        let node_identity = Identity::from_pem(&bundle.node.cert_pem, &bundle.node.key_pem).unwrap();
        let node_roots = TrustAnchors::from_pem(&bundle.ca_pem).unwrap();
        swarmux_proto::tls::server_config(&node_identity, &node_roots).unwrap();
        let creds = again.credentials("laptop").unwrap();
        swarmux_proto::tls::client_config(Some(&creds.identity), &creds.roots).unwrap();
    }

    #[test]
    fn the_bundle_goes_over_ssh_on_stdin_and_the_command_is_quoted() {
        let dir = tempfile::tempdir().unwrap();
        let pki = BootstrapPki::load_or_create(&dir.path().join("pki"), "laptop").unwrap();
        let ssh = fake_ssh(dir.path(), "echo motd; echo 'SWARMUXD STARTED 0.0.0.0:7500'");
        let node = node("ssh_args=['-p','2222']\ndata_dir=\"/srv/it's here\"\n");

        let got = bootstrap_node(&ssh, &node, &pki).unwrap();
        assert_eq!(
            got,
            Bootstrapped {
                started: true,
                listen: "0.0.0.0:7500".into()
            }
        );
        let args = std::fs::read_to_string(dir.path().join("args")).unwrap();
        assert_eq!(
            args.lines().collect::<Vec<_>>(),
            [
                "-T",
                "-o",
                "ConnectTimeout=10",
                "-p",
                "2222",
                "--",
                "dev@gpu.example",
                r"exec 'swarmuxd' --bootstrap --node-id 'node-a' --listen '0.0.0.0:7500' --data-dir '/srv/it'\''s here'",
            ]
        );
        assert!(!args.contains("PRIVATE KEY"), "keys never go on a command line");
        let sent = NodeBundle::from_pem(&std::fs::read_to_string(dir.path().join("stdin")).unwrap()).unwrap();
        assert_eq!(sent.ca_pem.trim(), pki.ca.cert_pem().trim());
        assert!(
            !sent.node.key_pem.contains(pki.ca.key_pem().trim()),
            "the CA key stays here"
        );
    }

    #[test]
    fn an_already_running_daemon_and_a_failure_are_told_apart() {
        let dir = tempfile::tempdir().unwrap();
        let pki = BootstrapPki::load_or_create(&dir.path().join("pki"), "laptop").unwrap();

        let ssh = fake_ssh(dir.path(), "echo 'SWARMUXD RUNNING 0.0.0.0:7500'");
        assert!(!bootstrap_node(&ssh, &node(""), &pki).unwrap().started);

        let ssh = fake_ssh(dir.path(), "echo 'sh: swarmuxd: command not found' >&2; exit 127");
        let err = bootstrap_node(&ssh, &node(""), &pki).unwrap_err().to_string();
        assert!(
            err.contains("command not found") && err.contains("dev@gpu.example"),
            "{err}"
        );

        // Success claimed on stdout does not outweigh a failing exit status.
        let ssh = fake_ssh(dir.path(), "echo 'SWARMUXD STARTED x'; exit 1");
        assert!(bootstrap_node(&ssh, &node(""), &pki).is_err());
    }
}
