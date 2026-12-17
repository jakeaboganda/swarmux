//! `swarmuxd --bootstrap` as the orchestrator uses it over SSH: certificates
//! arrive on standard input and a daemon is left running in the background.

use std::{
    io::Write,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
    time::Duration,
};

use swarmux_proto::{
    frame::{read_frame, write_frame},
    pki::{Ca, NodeBundle},
    tls::{Identity, TrustAnchors},
    transport::{client_endpoint, Tuning},
    ClientMsg, NodeMsg, PROTOCOL_VERSION,
};
use swarmuxd::bootstrap::read_info;

const BIN: &str = env!("CARGO_BIN_EXE_swarmuxd");

/// Stops the background daemon when the test ends, however it ends.
struct Cleanup(PathBuf);

impl Drop for Cleanup {
    fn drop(&mut self) {
        if let Some((pid, _)) = read_info(&self.0) {
            let _ = Command::new("kill").arg(pid.to_string()).status();
        }
    }
}

fn bundle(ca: &Ca, node_id: &str) -> String {
    NodeBundle {
        node: ca.issue_node(node_id, 30).unwrap(),
        ca_pem: ca.cert_pem().to_owned(),
    }
    .to_pem()
}

fn bootstrap(data_dir: &Path, bundle: &str) -> Output {
    let mut child = Command::new(BIN)
        .args([
            "--bootstrap",
            "--node-id",
            "node-a",
            "--listen",
            "127.0.0.1:0",
            "--data-dir",
        ])
        .arg(data_dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(bundle.as_bytes()).unwrap();
    child.wait_with_output().unwrap()
}

/// Complete a handshake as an orchestrator holding a certificate from `ca`.
async fn hello(addr: &str, ca: &Ca) -> Result<String, String> {
    let client = ca.issue_client("laptop", 30).unwrap();
    let identity = Identity::from_pem(&client.cert_pem, &client.key_pem).unwrap();
    let roots = TrustAnchors::from_pem(ca.cert_pem()).unwrap();
    let remote = addr.parse().unwrap();
    let endpoint = client_endpoint(remote, Some(&identity), &roots, &Tuning::default()).unwrap();
    let attempt = async {
        let conn = endpoint
            .connect(remote, "node-a")
            .map_err(|e| e.to_string())?
            .await
            .map_err(|e| e.to_string())?;
        let (mut send, mut recv) = conn.open_bi().await.map_err(|e| e.to_string())?;
        let hello = ClientMsg::Hello {
            protocol_version: PROTOCOL_VERSION,
            client_name: "test".into(),
        };
        write_frame(&mut send, &hello).await.map_err(|e| e.to_string())?;
        match read_frame::<_, NodeMsg>(&mut recv).await {
            Ok(Some(NodeMsg::Welcome { node_id, .. })) => Ok(node_id),
            other => Err(format!("{other:?}")),
        }
    };
    tokio::time::timeout(Duration::from_secs(5), attempt)
        .await
        .map_err(|_| "timed out".to_owned())?
}

#[tokio::test(flavor = "multi_thread")]
async fn bootstrap_installs_certificates_and_leaves_a_daemon_running() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("state");
    let _cleanup = Cleanup(data.clone());
    let ca = Ca::generate("laptop bootstrap").unwrap();

    let out = bootstrap(&data, &bundle(&ca, "node-a"));
    let line = String::from_utf8_lossy(&out.stdout).trim().to_owned();
    assert!(out.status.success(), "{line} {}", String::from_utf8_lossy(&out.stderr));
    let addr = line
        .strip_prefix("SWARMUXD STARTED ")
        .unwrap_or_else(|| panic!("unexpected output {line:?}"))
        .to_owned();

    // The bootstrap process has exited; the daemon it started has not.
    assert_eq!(hello(&addr, &ca).await.as_deref(), Ok("node-a"));
    let mode = |name: &str| std::fs::metadata(data.join(name)).unwrap().permissions().mode() & 0o777;
    assert_eq!((mode("tls/node.key"), mode("tls"), mode("")), (0o600, 0o700, 0o700));

    // Again, as on every orchestrator start: the daemon and its sessions are left alone.
    let (pid, _) = read_info(&data).unwrap();
    let out = bootstrap(&data, &bundle(&ca, "node-a"));
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).trim(),
        format!("SWARMUXD RUNNING {addr}")
    );
    assert_eq!(read_info(&data).unwrap().0, pid);

    // Someone else's CA must not take over a running daemon.
    let other = Ca::generate("someone else").unwrap();
    let out = bootstrap(&data, &bundle(&other, "node-a"));
    assert!(!out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("different orchestrator"),
        "{out:?}"
    );
    assert!(
        hello(&addr, &other).await.is_err(),
        "the other CA's client is not trusted"
    );
    assert_eq!(hello(&addr, &ca).await.as_deref(), Ok("node-a"));

    // A second daemon on the same data directory would declare live sessions dead.
    let tls = data.join("tls");
    let second = Command::new(BIN)
        .args(["--node-id", "node-a", "--listen", "127.0.0.1:0", "--data-dir"])
        .arg(&data)
        .arg("--cert")
        .arg(tls.join("node.pem"))
        .arg("--key")
        .arg(tls.join("node.key"))
        .arg("--ca")
        .arg(tls.join("ca.pem"))
        .output()
        .unwrap();
    assert!(!second.status.success());
    assert!(
        String::from_utf8_lossy(&second.stderr).contains("already using"),
        "{second:?}"
    );
}

#[test]
fn a_broken_bundle_starts_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("state");
    let _cleanup = Cleanup(data.clone());
    let ca = Ca::generate("laptop bootstrap").unwrap();
    let text = bundle(&ca, "node-a");

    let out = bootstrap(&data, &text[..text.len() / 2]);
    assert!(!out.status.success());
    assert!(read_info(&data).is_none());
    assert!(!data.join("tls/node.key").exists());
}
