//! Shared fixtures: a throwaway CA, real `swarmuxd` nodes on loopback, and a
//! bare protocol client.
#![allow(dead_code)]

use std::{
    collections::HashMap,
    net::SocketAddr,
    ops::Deref,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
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
use tokio::{net::UdpSocket, time::timeout};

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
    start_named(ca, NODE, addr, data, sessions).await
}

pub async fn start_named(ca: &Ca, name: &str, addr: SocketAddr, data: TempDir, sessions: SessionOptions) -> TestNode {
    let mut opts = NodeOptions::new(name, data.path());
    opts.heartbeat_interval = Duration::from_millis(100);
    opts.tuning = fast_tuning();
    opts.sessions = sessions;
    let id = identity(&ca.issue_node(name, 1).unwrap());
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
        Client::connect_named(node, NODE, ca).await
    }

    pub async fn connect_named(node: &Node, name: &str, ca: &Ca) -> Client {
        let id = identity(&ca.issue_client("laptop", 1).unwrap());
        let target = NodeTarget {
            name: name.into(),
            addr: node.local_addr().to_string(),
        };
        let link = connect(&target, Some(&id), &roots(ca), &link_options()).await.unwrap();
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

/// A UDP relay in front of a node, with a switch that silently drops every
/// packet in both directions: a network outage the node itself never sees.
pub struct Relay {
    pub addr: SocketAddr,
    blackhole: Arc<AtomicBool>,
    task: tokio::task::JoinHandle<()>,
}

impl Relay {
    pub async fn start(upstream: SocketAddr) -> Relay {
        let front = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let addr = front.local_addr().unwrap();
        let blackhole = Arc::new(AtomicBool::new(false));
        let dropping = blackhole.clone();
        let task = tokio::spawn(async move {
            // One upstream socket per client address, so the node can tell clients apart.
            let mut clients: HashMap<SocketAddr, Arc<UdpSocket>> = HashMap::new();
            let mut buf = vec![0u8; 65536];
            loop {
                let Ok((n, client)) = front.recv_from(&mut buf).await else {
                    break;
                };
                if dropping.load(Ordering::Relaxed) {
                    continue;
                }
                let up = match clients.get(&client) {
                    Some(up) => up.clone(),
                    None => {
                        let up = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
                        up.connect(upstream).await.unwrap();
                        clients.insert(client, up.clone());
                        let (back, front, dropping) = (up.clone(), front.clone(), dropping.clone());
                        tokio::spawn(async move {
                            let mut buf = vec![0u8; 65536];
                            while let Ok(n) = back.recv(&mut buf).await {
                                if !dropping.load(Ordering::Relaxed) {
                                    let _ = front.send_to(&buf[..n], client).await;
                                }
                            }
                        });
                        up
                    }
                };
                let _ = up.send(&buf[..n]).await;
            }
        });
        Relay { addr, blackhole, task }
    }

    pub fn set_blackhole(&self, on: bool) {
        self.blackhole.store(on, Ordering::Relaxed);
    }
}

impl Drop for Relay {
    fn drop(&mut self) {
        self.task.abort();
    }
}
