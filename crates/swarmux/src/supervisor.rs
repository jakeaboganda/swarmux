//! Per-node supervisor: keeps one [`Link`] up, redialling with backoff when it drops.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use swarmux_proto::{
    frame::{read_frame, write_frame},
    tls::{Identity, TrustAnchors},
    BootId, ClientMsg, NodeMsg,
};
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
    time::{interval, sleep, sleep_until, MissedTickBehavior},
};
use tracing::{debug, info, warn};

use crate::{
    backoff::Backoff,
    link::{connect, Link, LinkOptions, NodeTarget},
};

const COMMAND_QUEUE: usize = 256;
const EVENT_QUEUE: usize = 1024;

#[derive(Clone, Debug)]
pub struct SupervisorOptions {
    pub link: LinkOptions,
    pub backoff_base: Duration,
    pub backoff_max: Duration,
    pub ping_interval: Duration,
    /// With nothing received for this long the link is treated as dead, even
    /// if QUIC has not noticed yet. Should span several node heartbeats.
    pub liveness_timeout: Duration,
}

impl Default for SupervisorOptions {
    fn default() -> Self {
        SupervisorOptions {
            link: LinkOptions::default(),
            backoff_base: Duration::from_millis(250),
            backoff_max: Duration::from_secs(30),
            ping_interval: Duration::from_secs(5),
            liveness_timeout: Duration::from_secs(6),
        }
    }
}

/// Connectivity of one node, as shown in the UI.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LinkState {
    /// Dialling. `attempt` counts failures since the link was last up.
    Connecting {
        attempt: u32,
    },
    Online {
        boot_id: BootId,
    },
    /// Down; the next dial happens after `retry_in`.
    Offline {
        reason: String,
        retry_in: Duration,
    },
}

impl LinkState {
    pub fn is_online(&self) -> bool {
        matches!(self, LinkState::Online { .. })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum NodeEvent {
    /// The link came up. `rebooted` is true if the daemon is a different
    /// process from the one we last talked to, so its old PTYs are gone.
    Connected {
        boot_id: BootId,
        rebooted: bool,
    },
    Disconnected {
        reason: String,
    },
    /// Round-trip time measured by a ping.
    Rtt(Duration),
    /// Any other message from the node.
    Message(NodeMsg),
}

#[derive(Debug, PartialEq, Eq)]
pub enum SendError {
    /// The node is unreachable; the message was not sent and is not queued.
    Offline,
    /// The node is online but not draining its command queue fast enough.
    Busy,
    /// The supervisor has stopped.
    Closed,
}

/// Handle to a supervised node. Dropping it stops the supervisor and closes the link.
pub struct NodeHandle {
    pub name: String,
    state: watch::Receiver<LinkState>,
    commands: mpsc::Sender<ClientMsg>,
    task: JoinHandle<()>,
}

impl NodeHandle {
    pub fn state(&self) -> LinkState {
        self.state.borrow().clone()
    }

    /// A receiver that can be awaited for state changes.
    pub fn watch_state(&self) -> watch::Receiver<LinkState> {
        self.state.clone()
    }

    /// Send a message to the node if, and only if, it is online right now.
    ///
    /// Nothing is buffered across an outage: input typed at a screen the user
    /// can no longer see must not arrive later.
    pub fn send(&self, msg: ClientMsg) -> Result<(), SendError> {
        if !self.state.borrow().is_online() {
            return Err(SendError::Offline);
        }
        self.commands.try_send(msg).map_err(|e| match e {
            mpsc::error::TrySendError::Full(_) => SendError::Busy,
            mpsc::error::TrySendError::Closed(_) => SendError::Closed,
        })
    }
}

impl Drop for NodeHandle {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Start supervising `target`. Events arrive on the returned receiver.
pub fn supervise(
    target: NodeTarget,
    identity: Arc<Identity>,
    roots: TrustAnchors,
    opts: SupervisorOptions,
) -> (NodeHandle, mpsc::Receiver<NodeEvent>) {
    let (state_tx, state_rx) = watch::channel(LinkState::Connecting { attempt: 0 });
    let (cmd_tx, cmd_rx) = mpsc::channel(COMMAND_QUEUE);
    let (event_tx, event_rx) = mpsc::channel(EVENT_QUEUE);
    let name = target.name.clone();
    let task = tokio::spawn(run(target, identity, roots, opts, state_tx, cmd_rx, event_tx));
    (
        NodeHandle {
            name,
            state: state_rx,
            commands: cmd_tx,
            task,
        },
        event_rx,
    )
}

async fn run(
    target: NodeTarget,
    identity: Arc<Identity>,
    roots: TrustAnchors,
    opts: SupervisorOptions,
    state: watch::Sender<LinkState>,
    mut commands: mpsc::Receiver<ClientMsg>,
    events: mpsc::Sender<NodeEvent>,
) {
    let mut backoff = Backoff::new(opts.backoff_base, opts.backoff_max);
    let mut last_boot: Option<BootId> = None;
    loop {
        state.send_replace(LinkState::Connecting {
            attempt: backoff.attempt(),
        });
        let reason = match connect(&target, Some(&identity), &roots, &opts.link).await {
            Ok(link) => {
                backoff.reset();
                let boot_id = link.boot_id;
                let rebooted = last_boot.is_some_and(|b| b != boot_id);
                last_boot = Some(boot_id);
                info!(node = %target.name, remote = %link.remote, boot = %boot_id, rebooted, "node online");
                state.send_replace(LinkState::Online { boot_id });
                if events.send(NodeEvent::Connected { boot_id, rebooted }).await.is_err() {
                    link.close();
                    return;
                }
                let Some(reason) = drive(link, &opts, &mut commands, &events).await else {
                    return;
                };
                reason
            }
            Err(e) => e.to_string(),
        };

        let retry_in = backoff.next_delay();
        warn!(node = %target.name, %reason, ?retry_in, "node offline");
        let was_online = state.borrow().is_online();
        state.send_replace(LinkState::Offline {
            reason: reason.clone(),
            retry_in,
        });
        // Anything accepted just before the drop is stale now.
        while commands.try_recv().is_ok() {}
        if was_online && events.send(NodeEvent::Disconnected { reason }).await.is_err() {
            return;
        }
        sleep(retry_in).await;
    }
}

/// Pump one link until it fails. Returns the failure reason, or `None` if the
/// owner went away and the supervisor should stop.
async fn drive(
    link: Link,
    opts: &SupervisorOptions,
    commands: &mut mpsc::Receiver<ClientMsg>,
    events: &mpsc::Sender<NodeEvent>,
) -> Option<String> {
    let Link {
        mut send,
        mut recv,
        connection,
        endpoint: _endpoint,
        ..
    } = link;

    // `read_frame` is not cancel-safe, so it gets a task of its own instead of
    // being a `select!` branch.
    let (in_tx, mut inbound) = mpsc::channel::<Result<NodeMsg, String>>(64);
    let reader = tokio::spawn(async move {
        loop {
            let item = match read_frame::<_, NodeMsg>(&mut recv).await {
                Ok(Some(msg)) => Ok(msg),
                Ok(None) => Err("node closed the control stream".to_owned()),
                Err(e) => Err(e.to_string()),
            };
            let stop = item.is_err();
            if in_tx.send(item).await.is_err() || stop {
                break;
            }
        }
    });

    let mut ping = interval(opts.ping_interval);
    ping.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut pending_ping: Option<(u64, Instant)> = None;
    let mut next_nonce = 0u64;
    let mut last_heard = Instant::now();

    let outcome = loop {
        tokio::select! {
            item = inbound.recv() => {
                let msg = match item {
                    Some(Ok(msg)) => msg,
                    Some(Err(e)) => break Some(describe(&connection, e)),
                    None => break Some(describe(&connection, "reader stopped".into())),
                };
                last_heard = Instant::now();
                let event = match msg {
                    NodeMsg::Pong { nonce } => match pending_ping.take() {
                        Some((expected, sent)) if expected == nonce => NodeEvent::Rtt(sent.elapsed()),
                        other => { pending_ping = other; continue }
                    },
                    other => NodeEvent::Message(other),
                };
                if events.send(event).await.is_err() {
                    break None;
                }
            }
            cmd = commands.recv() => {
                let Some(cmd) = cmd else { break None };
                if let Err(e) = write_frame(&mut send, &cmd).await {
                    break Some(describe(&connection, e.to_string()));
                }
            }
            _ = ping.tick() => {
                next_nonce += 1;
                pending_ping = Some((next_nonce, Instant::now()));
                if let Err(e) = write_frame(&mut send, &ClientMsg::Ping { nonce: next_nonce }).await {
                    break Some(describe(&connection, e.to_string()));
                }
            }
            _ = sleep_until((last_heard + opts.liveness_timeout).into()) => {
                break Some(format!("no heartbeat for {:?}", opts.liveness_timeout));
            }
        }
    };

    reader.abort();
    connection.close(swarmux_proto::close::CLIENT_GONE.into(), b"link dropped");
    debug!(?outcome, "link finished");
    outcome
}

/// Prefer QUIC's own account of why the connection died over the stream error it caused.
fn describe(connection: &quinn::Connection, fallback: String) -> String {
    connection.close_reason().map(|r| r.to_string()).unwrap_or(fallback)
}
