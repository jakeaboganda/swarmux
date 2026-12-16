//! Shared fixtures: a throwaway CA, real `swarmuxd` nodes on loopback, and a
//! bare protocol client.
#![allow(dead_code)]

use std::{
    net::SocketAddr,
    ops::Deref,
    path::{Path, PathBuf},
    time::Duration,
};

use swarmux::{connect, Link, LinkOptions, NodeTarget};
use swarmux_proto::{
    frame::{read_frame, write_frame},
    pki::{Ca, CertifiedKey},
    tls::{Identity, TrustAnchors},
    transport::Tuning,
    ClientMsg, DetectionRules, DriverSpec, NodeMsg, ReqId, SessionId, SessionInfo, SpawnSpec,
};
use swarmuxd::{Node, NodeOptions, SessionOptions};
use tempfile::TempDir;
use tokio::time::timeout;

pub const NODE: &str = "node-a";
pub const WAIT: Duration = Duration::from_secs(10);

pub fn identity(pair: &CertifiedKey) -> Identity {
    Identity::from_pem(&pair.cert_pem, &pair.key_pem).unwrap()
}

pub fn roots(ca: &Ca) -> TrustAnchors {
    TrustAnchors::from_pem(ca.cert_pem()).unwrap()
}

pub fn fast_tuning() -> Tuning {
    Tuning {
        keep_alive: Duration::from_millis(200),
        idle_timeout: Duration::from_secs(2),
    }
}

pub fn link_options() -> LinkOptions {
    LinkOptions {
        connect_timeout: Duration::from_secs(3),
        tuning: fast_tuning(),
        ..LinkOptions::default()
    }
}

pub fn loopback() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

/// A running node plus the temporary directory holding its data.
pub struct TestNode {
    node: Node,
    pub data: TempDir,
}

impl Deref for TestNode {
    type Target = Node;
    fn deref(&self) -> &Node {
        &self.node
    }
}

/// Start a node for `NODE` trusting `ca`, on `addr` (port 0 picks a free one).
pub async fn start_node(ca: &Ca, addr: SocketAddr) -> TestNode {
    start_node_with(ca, addr, tempfile::tempdir().unwrap(), SessionOptions::default()).await
}

pub async fn start_node_with(ca: &Ca, addr: SocketAddr, data: TempDir, sessions: SessionOptions) -> TestNode {
    let mut opts = NodeOptions::new(NODE, data.path());
    opts.heartbeat_interval = Duration::from_millis(100);
    opts.tuning = fast_tuning();
    opts.sessions = sessions;
    let id = identity(&ca.issue_node(NODE, 1).unwrap());
    // A just-released port can take a moment to become bindable again.
    let deadline = tokio::time::Instant::now() + WAIT;
    let node = loop {
        match Node::bind(addr, &id, &roots(ca), opts.clone()) {
            Ok(node) => break node,
            Err(e) if tokio::time::Instant::now() > deadline => panic!("bind {addr}: {e}"),
            Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
        }
    };
    let serving = node.clone();
    tokio::spawn(async move { serving.serve().await });
    TestNode { node, data }
}

pub fn target(node: &Node) -> NodeTarget {
    NodeTarget {
        name: NODE.into(),
        addr: node.local_addr().to_string(),
    }
}

/// A `sh -c <script>` session, 24x80, native driver.
pub fn sh(script: &str) -> SpawnSpec {
    SpawnSpec {
        name: "test".into(),
        profile: "shell".into(),
        driver: DriverSpec::Native,
        argv: vec!["sh".into(), "-c".into(), script.into()],
        cwd: None,
        env: Vec::new(),
        stdin_secret: None,
        rows: 24,
        cols: 80,
        rules: DetectionRules::default(),
    }
}

/// An authenticated orchestrator connection speaking the raw protocol.
pub struct Client {
    pub link: Link,
    next_req: u32,
}

impl Client {
    pub async fn connect(node: &Node, ca: &Ca) -> Client {
        let id = identity(&ca.issue_client("laptop", 1).unwrap());
        let link = connect(&target(node), Some(&id), &roots(ca), &link_options())
            .await
            .unwrap();
        Client { link, next_req: 0 }
    }

    pub fn req(&mut self) -> ReqId {
        self.next_req += 1;
        ReqId(self.next_req)
    }

    pub async fn send(&mut self, msg: ClientMsg) {
        write_frame(&mut self.link.send, &msg).await.unwrap();
    }

    /// Next message that is not a heartbeat. Fails after `WAIT` overall:
    /// heartbeats keep arriving and must not extend the deadline.
    pub async fn recv(&mut self) -> NodeMsg {
        let recv = &mut self.link.recv;
        let next = async {
            loop {
                let msg = read_frame::<_, NodeMsg>(recv)
                    .await
                    .unwrap()
                    .expect("node closed the stream");
                if !matches!(msg, NodeMsg::Heartbeat { .. }) {
                    return msg;
                }
            }
        };
        timeout(WAIT, next).await.expect("timed out waiting for the node")
    }

    /// Skip messages until `pick` accepts one.
    pub async fn until<T>(&mut self, mut pick: impl FnMut(NodeMsg) -> Option<T>) -> T {
        loop {
            if let Some(found) = pick(self.recv().await) {
                return found;
            }
        }
    }

    pub async fn spawn(&mut self, spec: SpawnSpec) -> SessionInfo {
        let req = self.req();
        self.send(ClientMsg::Spawn {
            req,
            spec: Box::new(spec),
        })
        .await;
        self.until(|m| match m {
            NodeMsg::Spawned { req: r, session } if r == req => Some(session),
            NodeMsg::Error { message, .. } => panic!("spawn failed: {message}"),
            _ => None,
        })
        .await
    }

    pub async fn list(&mut self) -> Vec<SessionInfo> {
        let req = self.req();
        self.send(ClientMsg::ListSessions { req }).await;
        self.until(|m| match m {
            NodeMsg::Sessions { req: r, sessions } if r == req => Some(sessions),
            _ => None,
        })
        .await
    }

    pub async fn attach(&mut self, session: SessionId, last_ack_seq: Option<swarmux_proto::Seq>) {
        self.send(ClientMsg::Attach { session, last_ack_seq }).await;
    }

    pub async fn stdin(&mut self, session: SessionId, data: &str) {
        self.send(ClientMsg::Stdin {
            session,
            data: data.as_bytes().to_vec(),
        })
        .await;
    }
}

/// Every regular file under `dir`.
pub fn files_under(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            out.extend(files_under(&path));
        } else {
            out.push(path);
        }
    }
    out
}

pub fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let path = entry.unwrap().path();
        let dest = to.join(path.file_name().unwrap());
        if path.is_dir() {
            copy_dir(&path, &dest);
        } else {
            std::fs::copy(&path, &dest).unwrap();
        }
    }
}
