//! Wire messages, identifiers and state enums.
//!
//! Encoding is `postcard`, which is not self-describing: fields and variants
//! must only ever be appended, and any incompatible change must bump
//! [`PROTOCOL_VERSION`].

use std::fmt;

use serde::{Deserialize, Serialize};

/// Bumped on any incompatible wire change. Checked in the `Hello`/`Welcome` exchange.
pub const PROTOCOL_VERSION: u16 = 1;

/// ALPN protocol id; a peer speaking anything else fails the TLS handshake.
pub const ALPN: &[u8] = b"swarmux/1";

/// QUIC application close codes.
pub mod close {
    pub const SHUTDOWN: u32 = 0;
    pub const VERSION_MISMATCH: u32 = 1;
    pub const PROTOCOL_VIOLATION: u32 = 2;
    pub const CLIENT_GONE: u32 = 3;
}

/// Sequence number of a PTY output chunk within one session.
///
/// Assigned by the node, strictly increasing by one per chunk, starting at 1.
/// `Seq(0)` means "nothing received yet".
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Seq(pub u64);

impl Seq {
    pub const ZERO: Seq = Seq(0);

    pub fn next(self) -> Seq {
        Seq(self.0 + 1)
    }
}

impl fmt::Display for Seq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Identifies a session on a node. Random, so it stays unique across daemon restarts.
#[derive(Copy, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct SessionId(pub u128);

impl fmt::Display for SessionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:032x}", self.0)
    }
}

impl fmt::Debug for SessionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SessionId({self})")
    }
}

/// Random id chosen by a daemon at process start. A changed boot id tells the
/// orchestrator that every PTY it knew on that node is gone.
#[derive(Copy, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct BootId(pub u128);

impl fmt::Display for BootId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:032x}", self.0)
    }
}

impl fmt::Debug for BootId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "BootId({self})")
    }
}

/// Correlates a request with its reply. Chosen by the orchestrator.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ReqId(pub u32);

/// A value that must never reach a log or a disk: `Debug` and `Display` are redacted.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Secret(String);

impl Secret {
    pub fn new(value: impl Into<String>) -> Self {
        Secret(value.into())
    }

    /// The raw value. Call only where it is handed to the child process.
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

impl fmt::Display for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

/// An environment variable injected at spawn time. The value is a [`Secret`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EnvVar {
    pub name: String,
    pub value: Secret,
}

/// What the agent in a session is doing, as classified on the node.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum AgentState {
    /// Producing output or working.
    Running,
    /// Blocked on human approval or input.
    Waiting,
    /// Exited successfully.
    Done,
    /// Exited with a failure, or matched an error rule.
    Error,
}

/// Lifecycle of the session's process.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SessionStatus {
    Live,
    Exited {
        code: Option<i32>,
    },
    /// The session was live when the daemon last ran; the host or daemon
    /// restarted and its process is gone.
    TerminatedHostReboot,
}

/// How the node launches the session's process.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DriverSpec {
    /// Directly in a PTY on the node.
    Native,
    /// `docker exec -it <container>` in a PTY on the node.
    Docker { container: String, user: Option<String> },
    /// `devcontainer exec --workspace-folder <dir>` in a PTY on the node.
    Devcontainer { workspace_folder: String },
}

/// Per-profile rules the node uses to classify [`AgentState`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DetectionRules {
    /// Regexes over the visible screen that mean the agent needs a human.
    pub waiting_patterns: Vec<String>,
    /// Regexes over the visible screen that mean the agent is working,
    /// even if output is momentarily quiet.
    pub running_patterns: Vec<String>,
    /// Regexes over the visible screen that mean the agent hit an error.
    pub error_patterns: Vec<String>,
    /// With no output for this long, a session is considered `Waiting`.
    pub idle_waiting_ms: Option<u32>,
}

/// Everything a node needs to start a session.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpawnSpec {
    /// Human label shown in the TUI.
    pub name: String,
    /// Agent profile name, e.g. `claude`.
    pub profile: String,
    pub driver: DriverSpec,
    pub argv: Vec<String>,
    pub cwd: Option<String>,
    /// Injected into the child only; never logged or persisted.
    pub env: Vec<EnvVar>,
    /// Written to the child's stdin right after spawn; never logged or persisted.
    pub stdin_secret: Option<Secret>,
    pub rows: u16,
    pub cols: u16,
    pub rules: DetectionRules,
}

/// A node's description of one session.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionInfo {
    pub id: SessionId,
    pub name: String,
    pub profile: String,
    pub driver: DriverSpec,
    pub status: SessionStatus,
    pub agent_state: AgentState,
    pub rows: u16,
    pub cols: u16,
    pub created_at_unix_ms: u64,
    /// Oldest chunk still replayable from the ring buffer.
    pub first_seq: Seq,
    /// Newest chunk produced so far.
    pub last_seq: Seq,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ErrorCode {
    VersionMismatch,
    BadRequest,
    UnknownSession,
    SpawnFailed,
    Unsupported,
    Internal,
}

/// Orchestrator → node. The only messages a node will decode.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ClientMsg {
    /// First frame on the control stream.
    Hello {
        protocol_version: u16,
        client_name: String,
    },
    Ping {
        nonce: u64,
    },
    ListSessions {
        req: ReqId,
    },
    Spawn {
        req: ReqId,
        spec: Box<SpawnSpec>,
    },
    /// Start streaming a session. `last_ack_seq` is the newest chunk the
    /// orchestrator already has; the node replays from there, or sends a
    /// snapshot if that point has left the ring buffer.
    Attach {
        session: SessionId,
        last_ack_seq: Option<Seq>,
    },
    Detach {
        session: SessionId,
    },
    /// Lets the node know how far the orchestrator has durably received.
    Ack {
        session: SessionId,
        seq: Seq,
    },
    Stdin {
        session: SessionId,
        data: Vec<u8>,
    },
    Resize {
        session: SessionId,
        rows: u16,
        cols: u16,
    },
    Kill {
        req: ReqId,
        session: SessionId,
    },
    /// Drop a finished session's record and logs.
    Forget {
        req: ReqId,
        session: SessionId,
    },
}

/// Node → orchestrator. The only messages an orchestrator will decode.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodeMsg {
    /// Reply to `Hello`.
    Welcome {
        protocol_version: u16,
        node_id: String,
        boot_id: BootId,
        daemon_version: String,
    },
    Pong {
        nonce: u64,
    },
    Heartbeat {
        uptime_ms: u64,
        live_sessions: u32,
    },
    Sessions {
        req: ReqId,
        sessions: Vec<SessionInfo>,
    },
    Spawned {
        req: ReqId,
        session: SessionInfo,
    },
    /// One PTY output chunk, live or replayed.
    Output {
        session: SessionId,
        seq: Seq,
        data: Vec<u8>,
    },
    /// Full terminal state, sent when replay is impossible. `contents` are
    /// escape sequences that reproduce the screen; `seq` is the last chunk
    /// they include.
    Snapshot {
        session: SessionId,
        seq: Seq,
        rows: u16,
        cols: u16,
        contents: Vec<u8>,
    },
    StateChanged {
        session: SessionId,
        state: AgentState,
    },
    Exited {
        session: SessionId,
        status: SessionStatus,
    },
    /// Positive reply to `Kill` and `Forget`.
    Ok {
        req: ReqId,
    },
    Error {
        req: Option<ReqId>,
        code: ErrorCode,
        message: String,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn secrets_are_redacted_in_debug_output() {
        let spec = SpawnSpec {
            name: "a".into(),
            profile: "claude".into(),
            driver: DriverSpec::Native,
            argv: vec!["claude".into()],
            cwd: None,
            env: vec![EnvVar {
                name: "ANTHROPIC_API_KEY".into(),
                value: Secret::new("sk-hunter2"),
            }],
            stdin_secret: Some(Secret::new("pass-hunter3")),
            rows: 24,
            cols: 80,
            rules: DetectionRules::default(),
        };
        let dbg = format!(
            "{:?}",
            ClientMsg::Spawn {
                req: ReqId(1),
                spec: Box::new(spec)
            }
        );
        assert!(!dbg.contains("hunter"), "{dbg}");
        assert!(dbg.contains("ANTHROPIC_API_KEY"));
        assert!(dbg.contains("[REDACTED]"));
    }

    #[test]
    fn seq_orders_and_increments() {
        assert_eq!(Seq::ZERO.next(), Seq(1));
        assert!(Seq(2) > Seq(1));
    }
}
