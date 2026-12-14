//! Accept loop and per-connection control stream handling.

use std::{
    net::SocketAddr,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

use swarmux_proto::{
    close,
    frame::{read_frame, write_frame},
    tls::{Identity, TrustAnchors},
    transport::{self, Tuning},
    BootId, ClientMsg, Error, ErrorCode, NodeMsg, Result, PROTOCOL_VERSION,
};
use tokio::{sync::mpsc, task::JoinSet, time::timeout};
use tracing::{debug, info, warn};

/// Outbound messages queued per connection before the sender is made to wait.
const OUTBOUND_QUEUE: usize = 256;

#[derive(Clone, Debug)]
pub struct NodeOptions {
    /// Must match the DNS name in this node's certificate.
    pub node_id: String,
    pub heartbeat_interval: Duration,
    /// How long an authenticated client has to open the control stream and say `Hello`.
    pub hello_timeout: Duration,
    pub tuning: Tuning,
}

impl NodeOptions {
    pub fn new(node_id: impl Into<String>) -> Self {
        NodeOptions {
            node_id: node_id.into(),
            heartbeat_interval: Duration::from_secs(2),
            hello_timeout: Duration::from_secs(5),
            tuning: Tuning::default(),
        }
    }
}

#[derive(Default)]
struct Stats {
    authenticated: AtomicU64,
    rejected: AtomicU64,
}

/// Handshake counters since the daemon started.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct StatsSnapshot {
    /// Connections whose client certificate was accepted.
    pub authenticated: u64,
    /// Connections that failed the handshake.
    pub rejected: u64,
}

struct Shared {
    opts: NodeOptions,
    boot_id: BootId,
    started: Instant,
    stats: Stats,
}

/// A bound node daemon. Cheap to clone.
#[derive(Clone)]
pub struct Node {
    endpoint: quinn::Endpoint,
    shared: Arc<Shared>,
}

impl Node {
    pub fn bind(listen: SocketAddr, identity: &Identity, roots: &TrustAnchors, opts: NodeOptions) -> Result<Node> {
        let endpoint = transport::server_endpoint(listen, identity, roots, &opts.tuning)?;
        let boot_id = BootId(u128::from(fastrand::u64(..)) << 64 | u128::from(fastrand::u64(..)));
        let shared = Arc::new(Shared {
            opts,
            boot_id,
            started: Instant::now(),
            stats: Stats::default(),
        });
        Ok(Node { endpoint, shared })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.endpoint.local_addr().expect("bound endpoint has a local address")
    }

    pub fn boot_id(&self) -> BootId {
        self.shared.boot_id
    }

    pub fn stats(&self) -> StatsSnapshot {
        StatsSnapshot {
            authenticated: self.shared.stats.authenticated.load(Ordering::Relaxed),
            rejected: self.shared.stats.rejected.load(Ordering::Relaxed),
        }
    }

    /// Accept connections until [`Node::shutdown`] is called.
    pub async fn serve(&self) {
        info!(node = %self.shared.opts.node_id, addr = %self.local_addr(), boot = %self.shared.boot_id, "listening");
        let mut conns = JoinSet::new();
        while let Some(incoming) = self.endpoint.accept().await {
            let shared = self.shared.clone();
            conns.spawn(async move {
                let remote = incoming.remote_address();
                // Resolves only once the client certificate has been verified.
                let conn = match incoming.await {
                    Ok(conn) => conn,
                    Err(e) => {
                        shared.stats.rejected.fetch_add(1, Ordering::Relaxed);
                        warn!(%remote, error = %e, "handshake rejected");
                        return;
                    }
                };
                shared.stats.authenticated.fetch_add(1, Ordering::Relaxed);
                let peer = transport::peer_fingerprint(&conn).unwrap_or_default();
                info!(%remote, %peer, "orchestrator authenticated");
                match serve_connection(&shared, &conn).await {
                    Ok(()) => info!(%remote, "orchestrator disconnected"),
                    Err(e) => info!(%remote, error = %e, "connection ended"),
                }
            });
            // Reap finished connection tasks so the set does not grow without bound.
            while conns.try_join_next().is_some() {}
        }
        conns.shutdown().await;
    }

    /// Close every connection and stop accepting.
    pub async fn shutdown(&self) {
        self.endpoint.close(close::SHUTDOWN.into(), b"shutdown");
        self.endpoint.wait_idle().await;
    }
}

async fn serve_connection(shared: &Arc<Shared>, conn: &quinn::Connection) -> Result<()> {
    let hello_timeout = shared.opts.hello_timeout;
    let (mut send, mut recv) = timeout(hello_timeout, conn.accept_bi())
        .await
        .map_err(|_| Error::Timeout("waiting for control stream"))??;
    let hello = timeout(hello_timeout, read_frame::<_, ClientMsg>(&mut recv))
        .await
        .map_err(|_| Error::Timeout("waiting for Hello"))??;

    let client_name = match hello {
        Some(ClientMsg::Hello {
            protocol_version,
            client_name,
        }) if protocol_version == PROTOCOL_VERSION => client_name,
        Some(ClientMsg::Hello { protocol_version, .. }) => {
            let message = format!("node speaks protocol {PROTOCOL_VERSION}, client sent {protocol_version}");
            let reply = NodeMsg::Error {
                req: None,
                code: ErrorCode::VersionMismatch,
                message: message.clone(),
            };
            write_frame(&mut send, &reply).await?;
            let _ = send.finish();
            let _ = timeout(Duration::from_secs(1), send.stopped()).await;
            conn.close(close::VERSION_MISMATCH.into(), b"version mismatch");
            return Err(Error::Protocol(message));
        }
        _ => {
            conn.close(close::PROTOCOL_VIOLATION.into(), b"expected Hello");
            return Err(Error::Protocol("first frame was not Hello".into()));
        }
    };
    debug!(client = %client_name, "hello");

    // Everything bound for the orchestrator funnels through one writer task,
    // so frames from different producers never interleave.
    let (tx, mut rx) = mpsc::channel::<NodeMsg>(OUTBOUND_QUEUE);
    let mut tasks = JoinSet::new();
    tasks.spawn(async move {
        while let Some(msg) = rx.recv().await {
            if write_frame(&mut send, &msg).await.is_err() {
                break;
            }
        }
    });

    let welcome = NodeMsg::Welcome {
        protocol_version: PROTOCOL_VERSION,
        node_id: shared.opts.node_id.clone(),
        boot_id: shared.boot_id,
        daemon_version: env!("CARGO_PKG_VERSION").to_owned(),
    };
    if tx.send(welcome).await.is_err() {
        return Err(Error::Protocol("control stream closed during handshake".into()));
    }

    {
        let tx = tx.clone();
        let shared = shared.clone();
        tasks.spawn(async move {
            let mut tick = tokio::time::interval(shared.opts.heartbeat_interval);
            loop {
                tick.tick().await;
                let beat = NodeMsg::Heartbeat {
                    uptime_ms: shared.started.elapsed().as_millis() as u64,
                    live_sessions: 0,
                };
                if tx.send(beat).await.is_err() {
                    break;
                }
            }
        });
    }

    // Dropping `tasks` on any exit path aborts the writer and heartbeat.
    while let Some(msg) = read_frame::<_, ClientMsg>(&mut recv).await? {
        if let Some(reply) = dispatch(msg) {
            if tx.send(reply).await.is_err() {
                break;
            }
        }
    }
    Ok(())
}

/// Handle one request. Session requests are answered `Unsupported` until the
/// PTY layer lands.
fn dispatch(msg: ClientMsg) -> Option<NodeMsg> {
    let unsupported = |req| {
        Some(NodeMsg::Error {
            req,
            code: ErrorCode::Unsupported,
            message: "sessions are not implemented on this node yet".into(),
        })
    };
    match msg {
        ClientMsg::Ping { nonce } => Some(NodeMsg::Pong { nonce }),
        ClientMsg::ListSessions { req } => Some(NodeMsg::Sessions {
            req,
            sessions: Vec::new(),
        }),
        ClientMsg::Hello { .. } => Some(NodeMsg::Error {
            req: None,
            code: ErrorCode::BadRequest,
            message: "Hello is only valid as the first frame".into(),
        }),
        ClientMsg::Spawn { req, .. } | ClientMsg::Kill { req, .. } | ClientMsg::Forget { req, .. } => {
            unsupported(Some(req))
        }
        ClientMsg::Attach { .. } | ClientMsg::Stdin { .. } | ClientMsg::Resize { .. } => unsupported(None),
        ClientMsg::Detach { .. } | ClientMsg::Ack { .. } => None,
    }
}
