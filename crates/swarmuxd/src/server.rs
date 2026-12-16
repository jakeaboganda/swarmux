//! Accept loop and per-connection control stream handling.

use std::{
    collections::HashMap,
    net::SocketAddr,
    path::PathBuf,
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
    BootId, ClientMsg, Error, ErrorCode, NodeMsg, ReqId, Result, Seq, SessionId, PROTOCOL_VERSION,
};
use tokio::{
    sync::{broadcast, mpsc},
    task::{AbortHandle, JoinSet},
    time::timeout,
};
use tracing::{debug, info, warn};

use crate::{
    session::{Batch, Session, SessionOptions},
    sessions::Sessions,
};

/// Outbound messages queued per connection before the sender is made to wait.
const OUTBOUND_QUEUE: usize = 256;
/// Output bytes an attachment takes from a session per turn.
const PUMP_BATCH_BYTES: usize = 256 * 1024;

#[derive(Clone, Debug)]
pub struct NodeOptions {
    /// Must match the DNS name in this node's certificate.
    pub node_id: String,
    /// Where session records and output logs are kept.
    pub data_dir: PathBuf,
    pub sessions: SessionOptions,
    pub heartbeat_interval: Duration,
    /// How long an authenticated client has to open the control stream and say `Hello`.
    pub hello_timeout: Duration,
    pub tuning: Tuning,
}

impl NodeOptions {
    pub fn new(node_id: impl Into<String>, data_dir: impl Into<PathBuf>) -> Self {
        NodeOptions {
            node_id: node_id.into(),
            data_dir: data_dir.into(),
            sessions: SessionOptions::default(),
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
    sessions: Sessions,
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
        let sessions = Sessions::open(&opts.data_dir, opts.sessions.clone())?;
        let shared = Arc::new(Shared {
            opts,
            boot_id,
            started: Instant::now(),
            stats: Stats::default(),
            sessions,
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
                    live_sessions: shared.sessions.live_count(),
                };
                if tx.send(beat).await.is_err() {
                    break;
                }
            }
        });
    }

    // State changes reach every connected orchestrator, attached or not.
    {
        let tx = tx.clone();
        let mut events = shared.sessions.subscribe();
        tasks.spawn(async move {
            loop {
                match events.recv().await {
                    Ok(event) => {
                        if tx.send(event).await.is_err() {
                            break;
                        }
                    }
                    // Missed events are recoverable: the orchestrator can list sessions.
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        });
    }

    // Dropping `tasks` on any exit path aborts the writer, the heartbeat and
    // every attachment. Sessions are not owned by the connection and live on.
    let mut attached: HashMap<SessionId, AbortHandle> = HashMap::new();
    while let Some(msg) = read_frame::<_, ClientMsg>(&mut recv).await? {
        let reply = match msg {
            ClientMsg::Attach { session, last_ack_seq } => match shared.sessions.get(session) {
                Some(found) => {
                    let pump = tasks.spawn(pump(found, last_ack_seq.unwrap_or(Seq::ZERO), tx.clone()));
                    if let Some(previous) = attached.insert(session, pump) {
                        previous.abort();
                    }
                    None
                }
                None => Some(error(None, ErrorCode::UnknownSession, format!("no session {session}"))),
            },
            ClientMsg::Detach { session } => {
                if let Some(pump) = attached.remove(&session) {
                    pump.abort();
                }
                None
            }
            other => dispatch(&shared.sessions, other),
        };
        if let Some(reply) = reply {
            if tx.send(reply).await.is_err() {
                break;
            }
        }
        while tasks.try_join_next().is_some() {}
    }
    Ok(())
}

fn error(req: Option<ReqId>, code: ErrorCode, message: String) -> NodeMsg {
    NodeMsg::Error { req, code, message }
}

/// Stream one session to one connection, starting after `cursor`.
///
/// The attachment pulls from the session at the pace the network allows. A
/// client too slow to keep up falls out of the ring buffer and is brought
/// back with a snapshot; the PTY is never made to wait for it.
async fn pump(session: Arc<Session>, mut cursor: Seq, tx: mpsc::Sender<NodeMsg>) {
    let id = session.id();
    let mut progress = session.watch();
    loop {
        // Mark the current version seen before reading, so a change that
        // lands during the read wakes the wait below.
        progress.borrow_and_update();
        let (batch, status) = session.read_after(cursor, PUMP_BATCH_BYTES);
        match batch {
            Batch::Chunks(chunks) if chunks.is_empty() => {
                if status != swarmux_proto::SessionStatus::Live {
                    let _ = tx.send(NodeMsg::Exited { session: id, status }).await;
                    return;
                }
                if progress.changed().await.is_err() {
                    return;
                }
            }
            Batch::Chunks(chunks) => {
                for (seq, data) in chunks {
                    if tx
                        .send(NodeMsg::Output {
                            session: id,
                            seq,
                            data: data.to_vec(),
                        })
                        .await
                        .is_err()
                    {
                        return;
                    }
                    cursor = seq;
                }
            }
            Batch::Snapshot {
                seq,
                rows,
                cols,
                contents,
            } => {
                if tx
                    .send(NodeMsg::Snapshot {
                        session: id,
                        seq,
                        rows,
                        cols,
                        contents,
                    })
                    .await
                    .is_err()
                {
                    return;
                }
                cursor = seq;
            }
        }
    }
}

/// Handle a request that needs no per-connection state.
fn dispatch(sessions: &Sessions, msg: ClientMsg) -> Option<NodeMsg> {
    let unknown = |req, session: SessionId| error(req, ErrorCode::UnknownSession, format!("no session {session}"));
    match msg {
        ClientMsg::Ping { nonce } => Some(NodeMsg::Pong { nonce }),
        ClientMsg::ListSessions { req } => Some(NodeMsg::Sessions {
            req,
            sessions: sessions.list(),
        }),
        ClientMsg::Hello { .. } => Some(error(
            None,
            ErrorCode::BadRequest,
            "Hello is only valid as the first frame".into(),
        )),
        ClientMsg::Spawn { req, spec } => Some(match sessions.spawn(*spec) {
            Ok(session) => NodeMsg::Spawned { req, session },
            Err(message) => error(Some(req), ErrorCode::SpawnFailed, message),
        }),
        ClientMsg::Stdin { session, data } => match sessions.get(session) {
            Some(s) => s.write_stdin(data).err().map(|m| error(None, ErrorCode::BadRequest, m)),
            None => Some(unknown(None, session)),
        },
        ClientMsg::Resize { session, rows, cols } => match sessions.get(session) {
            Some(s) => s
                .resize(rows, cols)
                .err()
                .map(|m| error(None, ErrorCode::BadRequest, m)),
            None => Some(unknown(None, session)),
        },
        ClientMsg::Kill { req, session } => Some(match sessions.get(session) {
            Some(s) => match s.kill() {
                Ok(()) => NodeMsg::Ok { req },
                Err(m) => error(Some(req), ErrorCode::BadRequest, m),
            },
            None => unknown(Some(req), session),
        }),
        ClientMsg::Forget { req, session } => Some(match sessions.forget(session) {
            Ok(()) => NodeMsg::Ok { req },
            Err(m) if sessions.get(session).is_none() => error(Some(req), ErrorCode::UnknownSession, m),
            Err(m) => error(Some(req), ErrorCode::BadRequest, m),
        }),
        // Retention is by ring size, so acknowledgements need no action yet.
        ClientMsg::Ack { .. } => None,
        // Handled by the connection loop, which owns the attachments.
        ClientMsg::Attach { .. } | ClientMsg::Detach { .. } => None,
    }
}
