//! The control plane: every node link and every pane, with no terminal
//! attached. The TUI renders this and feeds it key presses; tests drive it
//! directly.

use std::{
    collections::{BTreeMap, HashMap},
    num::NonZeroU16,
    sync::Arc,
    time::Duration,
};

use serde_json::json;
use swarmux_proto::{
    tls::{Identity, TrustAnchors},
    AgentState, ClientMsg, NodeMsg, ReqId, Seq, SessionId, SessionInfo, SessionStatus,
};
use tokio::sync::mpsc;

use crate::{
    audit::Audit,
    config::{AuditInput, Config, OfflineInput, Profile},
    link::NodeTarget,
    store::{PaneRecord, Store},
    supervisor::{supervise, NodeEvent, NodeHandle, SendError, SupervisorOptions},
};

/// Lines of history kept per pane for scrolling back.
const SCROLLBACK_LINES: usize = 5000;
/// Most input held for an offline pane under the `queue` policy.
const MAX_QUEUED_INPUT: usize = 64 * 1024;
/// Input is audited per line; a line longer than this is split.
const AUDIT_INPUT_CHUNK: usize = 1024;

/// Somewhere to send requests for one node.
pub trait Outbound: Send {
    fn send(&self, msg: ClientMsg) -> Result<(), SendError>;
}

impl Outbound for NodeHandle {
    fn send(&self, msg: ClientMsg) -> Result<(), SendError> {
        NodeHandle::send(self, msg)
    }
}

/// What an orchestrator presents to a node, and what it trusts in return.
#[derive(Clone)]
pub struct Credentials {
    pub identity: Arc<Identity>,
    pub roots: TrustAnchors,
}

pub struct NodeView {
    pub name: String,
    pub online: bool,
    pub rtt: Option<Duration>,
    out: Box<dyn Outbound>,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum PaneState {
    /// Remembered from a previous run; the node has not confirmed it yet.
    Pending,
    /// As last reported by the node.
    Session(SessionStatus),
    /// The node no longer has any record of it.
    Lost,
}

pub struct Pane {
    pub node: usize,
    pub session: SessionId,
    pub name: String,
    pub profile: String,
    pub state: PaneState,
    pub agent_state: AgentState,
    /// Local copy of the remote terminal.
    pub parser: vt100::Parser,
    /// Newest chunk applied to `parser`; where replay resumes from.
    last_seq: Option<Seq>,
    /// Attached on the current link.
    streaming: bool,
    queued: Vec<u8>,
    audit_buf: Vec<u8>,
    /// Some of `audit_buf` was typed while the agent was waiting for a human.
    audit_approval: bool,
    /// `audit_buf` was typed once for this many sessions at the same time.
    audit_broadcast: Option<usize>,
    /// Chosen as a broadcast target.
    pub marked: bool,
}

impl Pane {
    pub fn is_live(&self) -> bool {
        self.state == PaneState::Session(SessionStatus::Live)
    }

    pub fn queued_bytes(&self) -> usize {
        self.queued.len()
    }

    pub fn last_seq(&self) -> Option<Seq> {
        self.last_seq
    }

    /// The visible text, for tests and diagnostics.
    pub fn text(&self) -> String {
        self.parser.screen().contents()
    }
}

/// What became of a keystroke.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InputOutcome {
    Sent,
    /// Held until the pane is streaming again.
    Queued,
    /// Not delivered and not kept; the reason is for the status line.
    Dropped(&'static str),
}

enum Pending {
    List,
    Spawn { replace: Option<SessionId> },
    Other,
}

pub struct Swarm {
    nodes: Vec<NodeView>,
    panes: Vec<Pane>,
    focus: usize,
    profiles: BTreeMap<String, Profile>,
    offline_input: OfflineInput,
    audit_input: AuditInput,
    store: Store,
    audit: Audit,
    size: (u16, u16),
    next_req: u32,
    pending: HashMap<(usize, ReqId), Pending>,
    notice: Option<String>,
    /// Keystrokes go to every broadcast target instead of the focused pane.
    broadcast: bool,
}

fn parser(rows: u16, cols: u16) -> vt100::Parser {
    let one = NonZeroU16::MIN;
    vt100::Parser::new(
        NonZeroU16::new(rows).unwrap_or(one),
        NonZeroU16::new(cols).unwrap_or(one),
        SCROLLBACK_LINES,
    )
}

impl Swarm {
    /// Build the control plane over already-created node links and restore
    /// the panes remembered in `store`.
    pub fn new(cfg: &Config, links: Vec<(String, Box<dyn Outbound>)>, store: Store, audit: Audit) -> Swarm {
        let nodes: Vec<NodeView> = links
            .into_iter()
            .map(|(name, out)| NodeView {
                name,
                online: false,
                rtt: None,
                out,
            })
            .collect();
        let mut swarm = Swarm {
            nodes,
            panes: Vec::new(),
            focus: 0,
            profiles: cfg.profiles.clone(),
            offline_input: cfg.orchestrator.offline_input,
            audit_input: cfg.orchestrator.audit_input,
            store,
            audit,
            size: (24, 80),
            next_req: 0,
            pending: HashMap::new(),
            notice: None,
            broadcast: false,
        };

        let remembered = swarm.store.panes().unwrap_or_else(|e| {
            swarm.notice = Some(format!("could not read the session registry: {e}"));
            Vec::new()
        });
        let focused = swarm.store.ui("focus").ok().flatten();
        for record in remembered {
            // Panes of nodes removed from the config are not shown; their
            // sessions keep running and reappear if the node is added back.
            let Some(node) = swarm.nodes.iter().position(|n| n.name == record.node) else {
                continue;
            };
            if focused.as_deref() == Some(&focus_key(&record.node, record.session)) {
                swarm.focus = swarm.panes.len();
            }
            swarm.panes.push(Pane {
                node,
                session: record.session,
                name: record.name,
                profile: record.profile,
                state: PaneState::Pending,
                agent_state: AgentState::Running,
                parser: parser(24, 80),
                last_seq: None,
                streaming: false,
                queued: Vec::new(),
                audit_buf: Vec::new(),
                audit_approval: false,
                audit_broadcast: None,
                marked: false,
            });
        }
        swarm
    }

    /// Start a supervisor per configured node and build the control plane on
    /// top. Node events arrive on the returned receiver, tagged with the node's index.
    ///
    /// Nodes set up over SSH are dialled with `bootstrapped`, all others with
    /// `configured`. Panics if the one a node needs is missing.
    pub fn connect(
        cfg: &Config,
        configured: Option<Credentials>,
        bootstrapped: Option<Credentials>,
        opts: SupervisorOptions,
        store: Store,
        audit: Audit,
    ) -> (Swarm, mpsc::Receiver<(usize, NodeEvent)>) {
        let (tx, rx) = mpsc::channel(1024);
        let mut links: Vec<(String, Box<dyn Outbound>)> = Vec::new();
        for (index, node) in cfg.nodes.iter().enumerate() {
            let target = NodeTarget {
                name: node.name.clone(),
                addr: node.addr.clone(),
            };
            let mut opts = opts.clone();
            opts.link.client_name = cfg.orchestrator.name.clone();
            let creds = if node.ssh.is_some() { &bootstrapped } else { &configured };
            let creds = creds
                .as_ref()
                .unwrap_or_else(|| panic!("no credentials for node {:?}", node.name));
            let (handle, mut events) = supervise(target, creds.identity.clone(), creds.roots.clone(), opts);
            let tx = tx.clone();
            tokio::spawn(async move {
                while let Some(event) = events.recv().await {
                    if tx.send((index, event)).await.is_err() {
                        break;
                    }
                }
            });
            links.push((node.name.clone(), Box::new(handle)));
        }
        (Swarm::new(cfg, links, store, audit), rx)
    }

    // ---- read access for rendering ----

    pub fn nodes(&self) -> &[NodeView] {
        &self.nodes
    }

    pub fn panes(&self) -> &[Pane] {
        &self.panes
    }

    pub fn focus(&self) -> usize {
        self.focus
    }

    pub fn focused(&self) -> Option<&Pane> {
        self.panes.get(self.focus)
    }

    pub fn profiles(&self) -> impl Iterator<Item = &str> {
        self.profiles.keys().map(String::as_str)
    }

    /// Whether the pane's node is reachable and the pane is receiving output.
    /// When false, what is on screen may be stale and input is frozen.
    pub fn pane_online(&self, index: usize) -> bool {
        self.panes
            .get(index)
            .is_some_and(|p| self.nodes[p.node].online && p.streaming)
    }

    fn is_waiting(&self, index: usize) -> bool {
        let pane = &self.panes[index];
        // A state last heard before an outage may no longer be true.
        pane.is_live() && pane.agent_state == AgentState::Waiting && self.pane_online(index)
    }

    /// How many agents are waiting for a human right now.
    pub fn waiting_count(&self) -> usize {
        (0..self.panes.len()).filter(|&i| self.is_waiting(i)).count()
    }

    /// The latest message for the status line.
    pub fn notice(&self) -> Option<&str> {
        self.notice.as_deref()
    }

    /// Put a message on the status line.
    pub fn notify(&mut self, message: String) {
        self.notice = Some(message);
    }

    pub fn clear_notice(&mut self) {
        self.notice = None;
    }

    // ---- plumbing ----

    fn req(&mut self, node: usize, pending: Pending) -> ReqId {
        self.next_req += 1;
        let req = ReqId(self.next_req);
        self.pending.insert((node, req), pending);
        req
    }

    fn send(&self, node: usize, msg: ClientMsg) -> bool {
        self.nodes[node].online && self.nodes[node].out.send(msg).is_ok()
    }

    /// Record a human action. Returns false, with a notice, if it could not
    /// be recorded; the caller must then not perform it.
    fn audit(&mut self, action: &str, node: usize, session: Option<SessionId>, detail: serde_json::Value) -> bool {
        match self.audit.record(action, &self.nodes[node].name, session, detail) {
            Ok(()) => true,
            Err(e) => {
                self.notice = Some(format!("refused: audit log is not writable ({e})"));
                false
            }
        }
    }

    fn persist(&mut self) {
        let records: Vec<PaneRecord> = self
            .panes
            .iter()
            .map(|p| PaneRecord {
                node: self.nodes[p.node].name.clone(),
                session: p.session,
                name: p.name.clone(),
                profile: p.profile.clone(),
            })
            .collect();
        if let Err(e) = self.store.save_panes(&records) {
            self.notice = Some(format!("could not save the session registry: {e}"));
        }
        self.persist_focus();
    }

    fn persist_focus(&mut self) {
        if let Some(p) = self.panes.get(self.focus) {
            let _ = self
                .store
                .set_ui("focus", &focus_key(&self.nodes[p.node].name, p.session));
        }
    }

    fn pane_index(&self, node: usize, session: SessionId) -> Option<usize> {
        self.panes.iter().position(|p| p.node == node && p.session == session)
    }

    fn new_pane(&self, node: usize, info: &SessionInfo) -> Pane {
        Pane {
            node,
            session: info.id,
            name: info.name.clone(),
            profile: info.profile.clone(),
            state: PaneState::Session(info.status),
            agent_state: info.agent_state,
            parser: parser(self.size.0, self.size.1),
            last_seq: None,
            streaming: false,
            queued: Vec::new(),
            audit_buf: Vec::new(),
            audit_approval: false,
            audit_broadcast: None,
            marked: false,
        }
    }

    /// Start (or resume) streaming a pane on the current link.
    fn attach(&mut self, index: usize) {
        let (node, session, last, live) = {
            let p = &self.panes[index];
            (p.node, p.session, p.last_seq, p.is_live())
        };
        if !self.send(
            node,
            ClientMsg::Attach {
                session,
                last_ack_seq: last,
            },
        ) {
            return;
        }
        self.panes[index].streaming = true;
        if live {
            let (rows, cols) = self.size;
            self.send(node, ClientMsg::Resize { session, rows, cols });
            let queued = std::mem::take(&mut self.panes[index].queued);
            if !queued.is_empty()
                && self.send(
                    node,
                    ClientMsg::Stdin {
                        session,
                        data: queued.clone(),
                    },
                )
            {
                self.note_input(index, &queued);
            }
        } else {
            self.panes[index].queued.clear();
        }
    }

    // ---- node events ----

    pub fn handle(&mut self, node: usize, event: NodeEvent) {
        match event {
            NodeEvent::Connected { .. } => {
                self.nodes[node].online = true;
                // Whatever was attached on the old link is not on this one.
                for p in self.panes.iter_mut().filter(|p| p.node == node) {
                    p.streaming = false;
                }
                let req = self.req(node, Pending::List);
                self.send(node, ClientMsg::ListSessions { req });
            }
            NodeEvent::Disconnected { .. } => {
                self.nodes[node].online = false;
                self.nodes[node].rtt = None;
                for p in self.panes.iter_mut().filter(|p| p.node == node) {
                    p.streaming = false;
                }
                // Replies to requests on the dead link will never come.
                self.pending.retain(|(n, _), _| *n != node);
            }
            NodeEvent::Rtt(rtt) => self.nodes[node].rtt = Some(rtt),
            NodeEvent::Message(msg) => self.on_message(node, msg),
        }
    }

    fn on_message(&mut self, node: usize, msg: NodeMsg) {
        match msg {
            NodeMsg::Sessions { req, sessions } => {
                self.pending.remove(&(node, req));
                self.reconcile(node, sessions);
            }
            NodeMsg::Spawned { req, session } => {
                let replace = match self.pending.remove(&(node, req)) {
                    Some(Pending::Spawn { replace }) => replace,
                    _ => None,
                };
                // The request was audited before the id existed; tie the two together.
                self.audit(
                    "spawned",
                    node,
                    Some(session.id),
                    json!({"name": session.name, "profile": session.profile}),
                );
                let pane = self.new_pane(node, &session);
                let index = match replace.and_then(|old| self.pane_index(node, old)) {
                    Some(old_index) => {
                        let old = &self.panes[old_index];
                        if old.state != PaneState::Lost {
                            let (old_session, req) = (old.session, self.req(node, Pending::Other));
                            self.send(
                                node,
                                ClientMsg::Forget {
                                    req,
                                    session: old_session,
                                },
                            );
                        }
                        self.panes[old_index] = pane;
                        old_index
                    }
                    None => {
                        self.panes.push(pane);
                        self.panes.len() - 1
                    }
                };
                self.focus = index;
                self.attach(index);
                self.persist();
            }
            NodeMsg::Output { session, seq, data } => {
                let Some(index) = self.pane_index(node, session) else {
                    return;
                };
                let pane = &mut self.panes[index];
                match pane.last_seq {
                    // Already applied; a replay overlapped what we had.
                    Some(last) if seq <= last => {}
                    // A hole would corrupt the screen. Ask again from what we have.
                    Some(last) if seq != last.next() => {
                        pane.streaming = false;
                        self.attach(index);
                    }
                    _ => {
                        pane.parser.process(&data);
                        pane.last_seq = Some(seq);
                    }
                }
            }
            NodeMsg::Snapshot {
                session,
                seq,
                rows,
                cols,
                contents,
            } => {
                let Some(index) = self.pane_index(node, session) else {
                    return;
                };
                let (want_rows, want_cols) = self.size;
                let pane = &mut self.panes[index];
                pane.parser = parser(rows, cols);
                pane.parser.process(&contents);
                if let (Some(r), Some(c)) = (NonZeroU16::new(want_rows), NonZeroU16::new(want_cols)) {
                    pane.parser.set_size(r, c);
                }
                pane.last_seq = Some(seq);
            }
            NodeMsg::StateChanged { session, state } => {
                if let Some(index) = self.pane_index(node, session) {
                    self.panes[index].agent_state = state;
                }
            }
            NodeMsg::Exited { session, status } => {
                if let Some(index) = self.pane_index(node, session) {
                    let pane = &mut self.panes[index];
                    pane.state = PaneState::Session(status);
                    pane.queued.clear();
                }
            }
            NodeMsg::Ok { req } => {
                self.pending.remove(&(node, req));
            }
            NodeMsg::Error { req, message, .. } => {
                let what = match req.and_then(|r| self.pending.remove(&(node, r))) {
                    Some(Pending::Spawn { .. }) => "spawn failed: ",
                    _ => "",
                };
                self.notice = Some(format!("{}: {what}{message}", self.nodes[node].name));
            }
            NodeMsg::Welcome { .. } | NodeMsg::Pong { .. } | NodeMsg::Heartbeat { .. } => {}
        }
    }

    /// Bring our panes for `node` in line with what the node says it has.
    fn reconcile(&mut self, node: usize, sessions: Vec<SessionInfo>) {
        let mut changed = false;
        for info in &sessions {
            match self.pane_index(node, info.id) {
                Some(index) => {
                    let pane = &mut self.panes[index];
                    pane.state = PaneState::Session(info.status);
                    pane.agent_state = info.agent_state;
                }
                None => {
                    // Started by another orchestrator, or our registry was lost.
                    let pane = self.new_pane(node, info);
                    self.panes.push(pane);
                    changed = true;
                }
            }
        }
        for index in 0..self.panes.len() {
            if self.panes[index].node != node {
                continue;
            }
            if sessions.iter().any(|s| s.id == self.panes[index].session) {
                if !self.panes[index].streaming {
                    self.attach(index);
                }
            } else {
                let pane = &mut self.panes[index];
                pane.state = PaneState::Lost;
                pane.queued.clear();
            }
        }
        if changed {
            self.persist();
        }
    }

    // ---- human actions ----

    /// Launch `profile` on `node`. The pane appears when the node confirms.
    pub fn spawn(&mut self, node: usize, profile: &str) {
        let n = self.panes.iter().filter(|p| p.profile == profile).count() + 1;
        let name = format!("{profile}-{n}");
        self.spawn_named(node, profile, &name, None);
    }

    fn spawn_named(&mut self, node: usize, profile: &str, name: &str, replace: Option<SessionId>) {
        if !self.nodes[node].online {
            self.notice = Some(format!("{} is offline", self.nodes[node].name));
            return;
        }
        let Some(p) = self.profiles.get(profile) else {
            self.notice = Some(format!("profile {profile:?} is not in the config"));
            return;
        };
        let spec = match p.spawn_spec(profile, name, self.size, |k| std::env::var(k).ok()) {
            Ok(spec) => spec,
            Err(e) => {
                self.notice = Some(e);
                return;
            }
        };
        let action = if replace.is_some() { "respawn" } else { "spawn" };
        // The command is recorded; the environment never is.
        if !self.audit(
            action,
            node,
            replace,
            json!({"profile": profile, "name": name, "command": spec.argv}),
        ) {
            return;
        }
        let req = self.req(node, Pending::Spawn { replace });
        self.send(
            node,
            ClientMsg::Spawn {
                req,
                spec: Box::new(spec),
            },
        );
    }

    /// Whether keystrokes currently go to several sessions at once.
    pub fn broadcasting(&self) -> bool {
        self.broadcast
    }

    /// The panes a broadcast reaches right now: the marked ones, or every
    /// pane if none is marked, less any that is not running or not reachable.
    pub fn broadcast_targets(&self) -> Vec<usize> {
        let any_marked = self.panes.iter().any(|p| p.marked);
        (0..self.panes.len())
            .filter(|&i| !any_marked || self.panes[i].marked)
            .filter(|&i| self.panes[i].is_live() && self.pane_online(i))
            .collect()
    }

    /// Mark or unmark the focused pane as a broadcast target.
    pub fn toggle_mark(&mut self) {
        if let Some(pane) = self.panes.get_mut(self.focus) {
            pane.marked = !pane.marked;
        }
    }

    pub fn toggle_broadcast(&mut self) {
        // Keep what was typed to one session apart from what went to many.
        for index in 0..self.panes.len() {
            self.flush_input_audit(index);
        }
        self.broadcast = !self.broadcast;
    }

    /// Send the same keystrokes to every broadcast target. Sessions that are
    /// unreachable are skipped, never queued: by the time they return, what
    /// they show may have nothing to do with what was typed.
    fn broadcast_input(&mut self, bytes: &[u8]) -> InputOutcome {
        let targets = self.broadcast_targets();
        let mut sent = false;
        for &index in &targets {
            let pane = &mut self.panes[index];
            let (node, session) = (pane.node, pane.session);
            pane.parser.screen_mut().set_scrollback(0);
            if self.send(
                node,
                ClientMsg::Stdin {
                    session,
                    data: bytes.to_vec(),
                },
            ) {
                self.panes[index].audit_broadcast = Some(targets.len());
                self.note_input(index, bytes);
                sent = true;
            }
        }
        if sent {
            InputOutcome::Sent
        } else {
            InputOutcome::Dropped("broadcast: no running, reachable session to send to")
        }
    }

    /// Send keystrokes to the focused pane, subject to the offline policy, or
    /// to every broadcast target while broadcasting.
    pub fn input(&mut self, bytes: &[u8]) -> InputOutcome {
        if self.broadcast {
            return self.broadcast_input(bytes);
        }
        let index = self.focus;
        let Some(pane) = self.panes.get_mut(index) else {
            return InputOutcome::Dropped("no session selected");
        };
        if !pane.is_live() && pane.state != PaneState::Pending {
            return InputOutcome::Dropped("session is not running");
        }
        let (node, session) = (pane.node, pane.session);
        // Typing returns the view to the live screen.
        pane.parser.screen_mut().set_scrollback(0);
        if self.pane_online(index)
            && self.send(
                node,
                ClientMsg::Stdin {
                    session,
                    data: bytes.to_vec(),
                },
            )
        {
            self.note_input(index, bytes);
            return InputOutcome::Sent;
        }
        let pane = &mut self.panes[index];
        match self.offline_input {
            OfflineInput::Queue if pane.queued.len() + bytes.len() <= MAX_QUEUED_INPUT => {
                pane.queued.extend_from_slice(bytes);
                InputOutcome::Queued
            }
            OfflineInput::Queue => InputOutcome::Dropped("offline input queue is full"),
            OfflineInput::Discard => InputOutcome::Dropped("node is offline; input is frozen"),
        }
    }

    /// Accumulate delivered input and write an audit entry per line.
    fn note_input(&mut self, index: usize, bytes: &[u8]) {
        let pane = &mut self.panes[index];
        // Input given to an agent that asked for a human is an approval.
        pane.audit_approval |= pane.agent_state == AgentState::Waiting;
        let buf = &mut pane.audit_buf;
        buf.extend_from_slice(bytes);
        if bytes.iter().any(|b| matches!(b, b'\r' | b'\n')) || buf.len() >= AUDIT_INPUT_CHUNK {
            self.flush_input_audit(index);
        }
    }

    fn flush_input_audit(&mut self, index: usize) {
        let Some(pane) = self.panes.get_mut(index) else { return };
        if pane.audit_buf.is_empty() {
            return;
        }
        let bytes = std::mem::take(&mut pane.audit_buf);
        let approval = std::mem::take(&mut pane.audit_approval);
        let broadcast = pane.audit_broadcast.take();
        let action = match (broadcast, approval) {
            (Some(_), _) => "broadcast",
            (None, true) => "approval",
            (None, false) => "input",
        };
        let (node, session) = (pane.node, pane.session);
        let mut detail = json!({"bytes": bytes.len()});
        if self.audit_input == AuditInput::Full {
            detail["text"] = json!(String::from_utf8_lossy(&bytes));
        }
        if let Some(targets) = broadcast {
            // One entry per session reached; this ties them together.
            detail["targets"] = json!(targets);
            if approval {
                detail["approval"] = json!(true);
            }
        }
        self.audit(action, node, Some(session), detail);
    }

    pub fn kill_focused(&mut self) {
        let Some(pane) = self.panes.get(self.focus) else { return };
        let (node, session) = (pane.node, pane.session);
        if !pane.is_live() {
            self.notice = Some("session is not running".into());
        } else if !self.nodes[node].online {
            self.notice = Some(format!("{} is offline", self.nodes[node].name));
        } else if self.audit("kill", node, Some(session), json!({})) {
            let req = self.req(node, Pending::Other);
            self.send(node, ClientMsg::Kill { req, session });
        }
    }

    /// Start a fresh session in place of the focused one, which must have ended.
    pub fn respawn_focused(&mut self) {
        let Some(pane) = self.panes.get(self.focus) else { return };
        if pane.is_live() || pane.state == PaneState::Pending {
            self.notice = Some("only an ended session can be respawned".into());
            return;
        }
        let (node, session, profile, name) = (pane.node, pane.session, pane.profile.clone(), pane.name.clone());
        self.spawn_named(node, &profile, &name, Some(session));
    }

    /// Remove the focused pane, which must have ended, and have the node
    /// delete its record and log.
    pub fn dismiss_focused(&mut self) {
        let index = self.focus;
        let Some(pane) = self.panes.get(index) else { return };
        let (node, session, state) = (pane.node, pane.session, pane.state);
        match state {
            PaneState::Session(SessionStatus::Live) => {
                self.notice = Some("session is still running; kill it first".into());
                return;
            }
            PaneState::Pending => {
                self.notice = Some("waiting to hear from its node".into());
                return;
            }
            PaneState::Session(_) => {
                if !self.nodes[node].online {
                    self.notice = Some(format!("{} is offline", self.nodes[node].name));
                    return;
                }
                if !self.audit("forget", node, Some(session), json!({})) {
                    return;
                }
                let req = self.req(node, Pending::Other);
                self.send(node, ClientMsg::Forget { req, session });
            }
            PaneState::Lost => {}
        }
        self.panes.remove(index);
        if self.focus >= self.panes.len() {
            self.focus = self.panes.len().saturating_sub(1);
        }
        self.persist();
    }

    pub fn focus_index(&mut self, index: usize) {
        if index < self.panes.len() && index != self.focus {
            self.flush_input_audit(self.focus);
            self.focus = index;
            self.persist_focus();
        }
    }

    /// The approval queue: focus the next agent, on any node, that is waiting
    /// for a human. Returns false if none is.
    pub fn focus_next_waiting(&mut self) -> bool {
        let count = self.panes.len();
        let next = (1..=count)
            .map(|step| (self.focus + step) % count)
            .find(|&i| self.is_waiting(i));
        match next {
            Some(index) => {
                self.focus_index(index);
                true
            }
            None => {
                self.notice = Some("no agent is waiting".into());
                false
            }
        }
    }

    pub fn focus_next(&mut self) {
        if !self.panes.is_empty() {
            self.focus_index((self.focus + 1) % self.panes.len());
        }
    }

    pub fn focus_prev(&mut self) {
        if !self.panes.is_empty() {
            self.focus_index((self.focus + self.panes.len() - 1) % self.panes.len());
        }
    }

    /// Scroll the focused pane's history; positive is back in time.
    pub fn scroll(&mut self, lines: isize) {
        if let Some(pane) = self.panes.get_mut(self.focus) {
            let screen = pane.parser.screen_mut();
            let now = screen.scrollback() as isize;
            screen.set_scrollback((now + lines).max(0) as usize);
        }
    }

    /// Set the size every pane is shown at.
    pub fn resize(&mut self, rows: u16, cols: u16) {
        let (Some(r), Some(c)) = (NonZeroU16::new(rows), NonZeroU16::new(cols)) else {
            return;
        };
        if self.size == (rows, cols) {
            return;
        }
        self.size = (rows, cols);
        for index in 0..self.panes.len() {
            self.panes[index].parser.set_size(r, c);
            let pane = &self.panes[index];
            if pane.is_live() && pane.streaming {
                self.send(
                    pane.node,
                    ClientMsg::Resize {
                        session: pane.session,
                        rows,
                        cols,
                    },
                );
            }
        }
    }

    /// A small interface setting remembered across restarts.
    pub fn setting(&self, key: &str) -> Option<String> {
        self.store.ui(key).ok().flatten()
    }

    pub fn set_setting(&mut self, key: &str, value: &str) {
        let _ = self.store.set_ui(key, value);
    }

    /// Write out anything still buffered. Call before exiting.
    pub fn shutdown(&mut self) {
        for index in 0..self.panes.len() {
            self.flush_input_audit(index);
        }
        self.persist_focus();
    }
}

fn focus_key(node: &str, session: SessionId) -> String {
    format!("{node}/{session}")
}

/// Fixtures for driving a [`Swarm`] without a network.
#[cfg(test)]
pub(crate) mod testing {
    use std::{path::Path, sync::Mutex};

    use swarmux_proto::{BootId, DriverSpec};

    pub(crate) use super::*;

    /// Records what would have gone to a node.
    #[derive(Clone, Default)]
    pub(crate) struct Wire(Arc<Mutex<Vec<ClientMsg>>>);

    impl Outbound for Wire {
        fn send(&self, msg: ClientMsg) -> Result<(), SendError> {
            self.0.lock().unwrap().push(msg);
            Ok(())
        }
    }

    impl Wire {
        pub(crate) fn take(&self) -> Vec<ClientMsg> {
            std::mem::take(&mut self.0.lock().unwrap())
        }
    }

    pub(crate) fn config(extra: &str) -> Config {
        Config::parse(&format!(
            "[orchestrator]\ncert='c'\nkey='k'\nca='a'\n{extra}\n\
             [[node]]\nname='a'\naddr='h:1'\n[[node]]\nname='b'\naddr='h:2'\n"
        ))
        .unwrap()
    }

    pub(crate) fn swarm_at(dir: &Path, cfg: &Config) -> (Swarm, Vec<Wire>) {
        let wires = vec![Wire::default(), Wire::default()];
        let links = vec![
            ("a".to_owned(), Box::new(wires[0].clone()) as Box<dyn Outbound>),
            ("b".to_owned(), Box::new(wires[1].clone()) as Box<dyn Outbound>),
        ];
        let store = Store::open(&dir.join("swarmux.db")).unwrap();
        let audit = Audit::open(&dir.join("audit.log"), "tester").unwrap();
        (Swarm::new(cfg, links, store, audit), wires)
    }

    pub(crate) fn info(id: u128, status: SessionStatus) -> SessionInfo {
        SessionInfo {
            id: SessionId(id),
            name: format!("s{id}"),
            profile: "shell".into(),
            driver: DriverSpec::Native,
            status,
            agent_state: AgentState::Running,
            rows: 24,
            cols: 80,
            created_at_unix_ms: 0,
            first_seq: Seq(1),
            last_seq: Seq::ZERO,
        }
    }

    /// Bring `node` online and answer its session listing with `sessions`.
    pub(crate) fn connect(swarm: &mut Swarm, wire: &Wire, node: usize, sessions: Vec<SessionInfo>) {
        wire.take();
        swarm.handle(
            node,
            NodeEvent::Connected {
                boot_id: BootId(1),
                rebooted: false,
            },
        );
        let req = match wire.take().as_slice() {
            [ClientMsg::ListSessions { req }] => *req,
            other => panic!("expected only a session listing on connect, got {other:?}"),
        };
        swarm.handle(node, NodeEvent::Message(NodeMsg::Sessions { req, sessions }));
    }

    pub(crate) fn disconnect(swarm: &mut Swarm, node: usize) {
        swarm.handle(node, NodeEvent::Disconnected { reason: "test".into() });
    }

    pub(crate) fn output(swarm: &mut Swarm, node: usize, id: u128, seq: u64, data: &str) {
        let msg = NodeMsg::Output {
            session: SessionId(id),
            seq: Seq(seq),
            data: data.as_bytes().to_vec(),
        };
        swarm.handle(node, NodeEvent::Message(msg));
    }

    pub(crate) fn audit_lines(dir: &Path) -> Vec<serde_json::Value> {
        let text = std::fs::read_to_string(dir.join("audit.log")).unwrap();
        text.lines().map(|l| serde_json::from_str(l).unwrap()).collect()
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::testing::*;

    #[test]
    fn input_to_an_offline_pane_is_discarded_by_default() {
        let dir = tempfile::tempdir().unwrap();
        let (mut swarm, wires) = swarm_at(dir.path(), &config(""));
        connect(&mut swarm, &wires[0], 0, vec![info(1, SessionStatus::Live)]);
        assert!(swarm.pane_online(0));
        assert_eq!(swarm.input(b"x"), InputOutcome::Sent);

        disconnect(&mut swarm, 0);
        wires[0].take();
        assert!(!swarm.pane_online(0));
        assert!(matches!(swarm.input(b"rm -rf /\r"), InputOutcome::Dropped(_)));

        connect(&mut swarm, &wires[0], 0, vec![info(1, SessionStatus::Live)]);
        let sent = wires[0].take();
        assert!(
            !sent.iter().any(|m| matches!(m, ClientMsg::Stdin { .. })),
            "nothing typed blind may arrive: {sent:?}"
        );
    }

    #[test]
    fn queued_input_is_sent_in_order_after_reattaching() {
        let dir = tempfile::tempdir().unwrap();
        let (mut swarm, wires) = swarm_at(dir.path(), &config("offline_input='queue'"));
        connect(&mut swarm, &wires[0], 0, vec![info(1, SessionStatus::Live)]);
        output(&mut swarm, 0, 1, 1, "hello");
        disconnect(&mut swarm, 0);
        wires[0].take();

        assert_eq!(swarm.input(b"ab"), InputOutcome::Queued);
        assert_eq!(swarm.input(b"c\r"), InputOutcome::Queued);
        assert_eq!(swarm.panes()[0].queued_bytes(), 4);
        assert!(wires[0].take().is_empty());

        connect(&mut swarm, &wires[0], 0, vec![info(1, SessionStatus::Live)]);
        let sent = wires[0].take();
        assert!(
            matches!(
                sent.as_slice(),
                [ClientMsg::Attach { last_ack_seq: Some(Seq(1)), .. }, ClientMsg::Resize { .. }, ClientMsg::Stdin { data, .. }]
                    if data == b"abc\r"
            ),
            "{sent:?}"
        );
        assert_eq!(swarm.panes()[0].queued_bytes(), 0);
    }

    #[test]
    fn queued_input_is_dropped_if_the_session_died_meanwhile() {
        let dir = tempfile::tempdir().unwrap();
        let (mut swarm, wires) = swarm_at(dir.path(), &config("offline_input='queue'"));
        connect(&mut swarm, &wires[0], 0, vec![info(1, SessionStatus::Live)]);
        disconnect(&mut swarm, 0);
        assert_eq!(swarm.input(b"y\r"), InputOutcome::Queued);
        connect(
            &mut swarm,
            &wires[0],
            0,
            vec![info(1, SessionStatus::TerminatedHostReboot)],
        );
        let sent = wires[0].take();
        assert!(!sent.iter().any(|m| matches!(m, ClientMsg::Stdin { .. })), "{sent:?}");
        assert_eq!(swarm.panes()[0].queued_bytes(), 0);
    }

    #[test]
    fn duplicate_chunks_are_ignored_and_a_gap_triggers_a_reattach() {
        let dir = tempfile::tempdir().unwrap();
        let (mut swarm, wires) = swarm_at(dir.path(), &config(""));
        connect(&mut swarm, &wires[0], 0, vec![info(1, SessionStatus::Live)]);
        wires[0].take();

        output(&mut swarm, 0, 1, 1, "a");
        output(&mut swarm, 0, 1, 1, "a");
        output(&mut swarm, 0, 1, 2, "b");
        assert_eq!(swarm.panes()[0].text(), "ab");
        assert!(wires[0].take().is_empty());

        output(&mut swarm, 0, 1, 4, "d");
        assert_eq!(
            swarm.panes()[0].text(),
            "ab",
            "a chunk after a hole must not be applied"
        );
        let sent = wires[0].take();
        assert!(
            matches!(
                sent.first(),
                Some(ClientMsg::Attach {
                    last_ack_seq: Some(Seq(2)),
                    ..
                })
            ),
            "{sent:?}"
        );
    }

    #[test]
    fn snapshot_replaces_the_screen_and_sets_the_resume_point() {
        let dir = tempfile::tempdir().unwrap();
        let (mut swarm, wires) = swarm_at(dir.path(), &config(""));
        connect(&mut swarm, &wires[0], 0, vec![info(1, SessionStatus::Live)]);
        output(&mut swarm, 0, 1, 1, "stale");
        let snap = NodeMsg::Snapshot {
            session: SessionId(1),
            seq: Seq(90),
            rows: 24,
            cols: 80,
            contents: b"fresh".to_vec(),
        };
        swarm.handle(0, NodeEvent::Message(snap));
        assert_eq!(swarm.panes()[0].text(), "fresh");
        assert_eq!(swarm.panes()[0].last_seq(), Some(Seq(90)));
        output(&mut swarm, 0, 1, 91, "!");
        assert_eq!(swarm.panes()[0].text(), "fresh!");
    }

    #[test]
    fn panes_order_and_focus_are_restored_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = config("");
        {
            let (mut swarm, wires) = swarm_at(dir.path(), &cfg);
            connect(&mut swarm, &wires[1], 1, vec![info(7, SessionStatus::Live)]);
            connect(
                &mut swarm,
                &wires[0],
                0,
                vec![info(3, SessionStatus::Live), info(4, SessionStatus::Live)],
            );
            swarm.focus_index(1);
            // No shutdown call: this is a crash.
        }
        let (mut swarm, wires) = swarm_at(dir.path(), &cfg);
        let seen: Vec<(usize, u128, PaneState)> =
            swarm.panes().iter().map(|p| (p.node, p.session.0, p.state)).collect();
        assert_eq!(
            seen,
            [
                (1, 7, PaneState::Pending),
                (0, 3, PaneState::Pending),
                (0, 4, PaneState::Pending)
            ]
        );
        assert_eq!(swarm.focus(), 1);
        assert!(!swarm.pane_online(0));

        connect(&mut swarm, &wires[1], 1, vec![info(7, SessionStatus::Live)]);
        assert_eq!(swarm.panes()[0].state, PaneState::Session(SessionStatus::Live));
        let sent = wires[1].take();
        assert!(
            matches!(sent.first(), Some(ClientMsg::Attach { last_ack_seq: None, .. })),
            "{sent:?}"
        );
        assert_eq!(swarm.panes().len(), 3, "known sessions are matched, not duplicated");
    }

    #[test]
    fn unknown_sessions_are_adopted_and_vanished_ones_marked_lost() {
        let dir = tempfile::tempdir().unwrap();
        let (mut swarm, wires) = swarm_at(dir.path(), &config(""));
        connect(&mut swarm, &wires[0], 0, vec![info(1, SessionStatus::Live)]);
        disconnect(&mut swarm, 0);
        connect(
            &mut swarm,
            &wires[0],
            0,
            vec![info(2, SessionStatus::Exited { code: Some(0) })],
        );

        assert_eq!(swarm.panes()[0].state, PaneState::Lost);
        assert_eq!(swarm.panes()[1].session, SessionId(2));
        assert!(matches!(swarm.input(b"x"), InputOutcome::Dropped(_)));

        swarm.dismiss_focused();
        assert_eq!(swarm.panes().len(), 1);
        assert_eq!(swarm.panes()[0].session, SessionId(2));
    }

    #[test]
    fn respawn_replaces_an_ended_pane_in_place() {
        let dir = tempfile::tempdir().unwrap();
        let (mut swarm, wires) = swarm_at(dir.path(), &config(""));
        connect(
            &mut swarm,
            &wires[0],
            0,
            vec![
                info(1, SessionStatus::TerminatedHostReboot),
                info(2, SessionStatus::Live),
            ],
        );
        wires[0].take();
        swarm.focus_index(1);
        swarm.respawn_focused();
        assert!(
            swarm.notice().unwrap().contains("ended"),
            "a live session must not be respawned"
        );
        assert!(wires[0].take().is_empty());

        swarm.focus_index(0);
        swarm.respawn_focused();
        let req = match wires[0].take().as_slice() {
            [ClientMsg::Spawn { req, spec }] => {
                assert_eq!((spec.name.as_str(), spec.profile.as_str()), ("s1", "shell"));
                *req
            }
            other => panic!("{other:?}"),
        };
        swarm.handle(
            0,
            NodeEvent::Message(NodeMsg::Spawned {
                req,
                session: info(9, SessionStatus::Live),
            }),
        );

        let ids: Vec<u128> = swarm.panes().iter().map(|p| p.session.0).collect();
        assert_eq!(ids, [9, 2], "the new session takes the old one's place");
        assert_eq!(swarm.focus(), 0);
        let sent = wires[0].take();
        assert!(
            sent.iter().any(|m| matches!(
                m,
                ClientMsg::Forget {
                    session: SessionId(1),
                    ..
                }
            )),
            "{sent:?}"
        );
        assert!(
            sent.iter().any(|m| matches!(
                m,
                ClientMsg::Attach {
                    session: SessionId(9),
                    ..
                }
            )),
            "{sent:?}"
        );

        let actions: Vec<String> = audit_lines(dir.path())
            .iter()
            .map(|l| l["action"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(actions, ["respawn", "spawned"]);
        assert_eq!(audit_lines(dir.path())[1]["session"], SessionId(9).to_string());
    }

    #[test]
    fn human_actions_are_audited_without_input_text_by_default() {
        let dir = tempfile::tempdir().unwrap();
        let (mut swarm, wires) = swarm_at(dir.path(), &config(""));
        connect(&mut swarm, &wires[0], 0, vec![info(1, SessionStatus::Live)]);
        swarm.spawn(0, "shell");
        for key in ["p", "w", "\r"] {
            swarm.input(key.as_bytes());
        }
        swarm.input(b"partial");
        swarm.kill_focused();
        swarm.shutdown();

        let lines = audit_lines(dir.path());
        let actions: Vec<&str> = lines.iter().map(|l| l["action"].as_str().unwrap()).collect();
        assert_eq!(actions, ["spawn", "input", "kill", "input"]);
        assert_eq!(lines[0]["node"], "a");
        assert_eq!(lines[0]["command"], json!(["sh"]));
        assert_eq!(lines[1]["bytes"], 3, "keystrokes are grouped per line");
        assert_eq!(lines[1]["session"], SessionId(1).to_string());
        assert!(lines.iter().all(|l| l.get("text").is_none()));
        assert_eq!(lines[3]["bytes"], 7, "unfinished input is recorded at shutdown");
    }

    #[test]
    fn full_input_auditing_records_the_text() {
        let dir = tempfile::tempdir().unwrap();
        let (mut swarm, wires) = swarm_at(dir.path(), &config("audit_input='full'"));
        connect(&mut swarm, &wires[0], 0, vec![info(1, SessionStatus::Live)]);
        swarm.input(b"yes\r");
        assert_eq!(audit_lines(dir.path())[0]["text"], "yes\r");
    }

    #[test]
    fn actions_are_refused_when_the_audit_log_cannot_be_written() {
        let dir = tempfile::tempdir().unwrap();
        let wire = Wire::default();
        let links = vec![("a".to_owned(), Box::new(wire.clone()) as Box<dyn Outbound>)];
        let store = Store::open(&dir.path().join("swarmux.db")).unwrap();
        // Every write to /dev/full fails with "no space left on device".
        let audit = Audit::open(Path::new("/dev/full"), "tester").unwrap();
        let mut swarm = Swarm::new(&config(""), links, store, audit);
        connect(&mut swarm, &wire, 0, vec![info(1, SessionStatus::Live)]);
        wire.take();

        swarm.kill_focused();
        swarm.spawn(0, "shell");
        assert!(
            wire.take().is_empty(),
            "an action that cannot be audited must not be performed"
        );
        assert!(swarm.notice().unwrap().contains("audit"));
    }

    fn set_state(swarm: &mut Swarm, node: usize, id: u128, state: AgentState) {
        swarm.handle(
            node,
            NodeEvent::Message(NodeMsg::StateChanged {
                session: SessionId(id),
                state,
            }),
        );
    }

    #[test]
    fn approval_queue_cycles_through_waiting_agents_on_every_node() {
        let dir = tempfile::tempdir().unwrap();
        let (mut swarm, wires) = swarm_at(dir.path(), &config(""));
        let live = |id| info(id, SessionStatus::Live);
        connect(&mut swarm, &wires[0], 0, vec![live(1), live(2)]);
        connect(&mut swarm, &wires[1], 1, vec![live(3), live(4)]);

        assert!(!swarm.focus_next_waiting());
        assert_eq!(swarm.focus(), 0);
        assert!(swarm.notice().unwrap().contains("no agent is waiting"));

        set_state(&mut swarm, 0, 2, AgentState::Waiting);
        set_state(&mut swarm, 1, 4, AgentState::Waiting);
        assert_eq!(swarm.waiting_count(), 2);
        let mut visited = Vec::new();
        for _ in 0..4 {
            assert!(swarm.focus_next_waiting());
            visited.push(swarm.focused().unwrap().session.0);
        }
        assert_eq!(
            visited,
            [2, 4, 2, 4],
            "wraps around, skipping agents that are not waiting"
        );

        // Answered: it leaves the queue.
        set_state(&mut swarm, 1, 4, AgentState::Running);
        assert_eq!(swarm.waiting_count(), 1);
        swarm.focus_index(0);
        assert!(swarm.focus_next_waiting());
        assert_eq!(swarm.focused().unwrap().session.0, 2);
        assert!(
            swarm.focus_next_waiting(),
            "the only waiting agent is still offered when already focused"
        );
        assert_eq!(swarm.focused().unwrap().session.0, 2);
    }

    #[test]
    fn agents_on_an_unreachable_node_are_not_in_the_approval_queue() {
        let dir = tempfile::tempdir().unwrap();
        let (mut swarm, wires) = swarm_at(dir.path(), &config(""));
        connect(&mut swarm, &wires[0], 0, vec![info(1, SessionStatus::Live)]);
        connect(&mut swarm, &wires[1], 1, vec![info(2, SessionStatus::Live)]);
        set_state(&mut swarm, 1, 2, AgentState::Waiting);
        assert_eq!(swarm.waiting_count(), 1);

        disconnect(&mut swarm, 1);
        assert_eq!(swarm.waiting_count(), 0, "it cannot be answered, and may have moved on");
        assert!(!swarm.focus_next_waiting());

        // The session list on reconnect carries the current state.
        let mut waiting = info(2, SessionStatus::Live);
        waiting.agent_state = AgentState::Waiting;
        connect(&mut swarm, &wires[1], 1, vec![waiting]);
        assert!(swarm.focus_next_waiting());
        assert_eq!(swarm.focused().unwrap().session.0, 2);
    }

    #[test]
    fn input_to_a_waiting_agent_is_audited_as_an_approval() {
        let dir = tempfile::tempdir().unwrap();
        let (mut swarm, wires) = swarm_at(dir.path(), &config(""));
        connect(&mut swarm, &wires[0], 0, vec![info(1, SessionStatus::Live)]);
        swarm.input(b"ls\r");
        set_state(&mut swarm, 0, 1, AgentState::Waiting);
        swarm.input(b"y");
        set_state(&mut swarm, 0, 1, AgentState::Running);
        swarm.input(b"\r");
        swarm.input(b"pwd\r");

        let lines = audit_lines(dir.path());
        let actions: Vec<&str> = lines.iter().map(|l| l["action"].as_str().unwrap()).collect();
        assert_eq!(actions, ["input", "approval", "input"]);
        assert_eq!(lines[1]["node"], "a");
        assert_eq!(lines[1]["session"], SessionId(1).to_string());
        assert_eq!(lines[1]["bytes"], 2);
    }

    #[test]
    fn broadcast_reaches_every_reachable_live_session_and_is_audited_per_target() {
        let dir = tempfile::tempdir().unwrap();
        let (mut swarm, wires) = swarm_at(dir.path(), &config("audit_input='full'"));
        connect(
            &mut swarm,
            &wires[0],
            0,
            vec![
                info(1, SessionStatus::Live),
                info(3, SessionStatus::Exited { code: Some(0) }),
            ],
        );
        connect(&mut swarm, &wires[1], 1, vec![info(2, SessionStatus::Live)]);
        for w in &wires {
            w.take();
        }
        set_state(&mut swarm, 1, 2, AgentState::Waiting);

        swarm.toggle_broadcast();
        assert_eq!(swarm.broadcast_targets().len(), 2, "the ended session is not a target");
        assert_eq!(swarm.input(b"git pull\r"), InputOutcome::Sent);
        for (wire, id) in [(&wires[0], 1), (&wires[1], 2)] {
            let sent = wire.take();
            assert!(
                matches!(sent.as_slice(), [ClientMsg::Stdin { session, data }] if session.0 == id && data == b"git pull\r"),
                "{sent:?}"
            );
        }

        swarm.toggle_broadcast();
        swarm.input(b"x\r");
        assert!(wires[1].take().is_empty(), "broadcast is off: only the focused pane");
        assert_eq!(wires[0].take().len(), 1);

        let lines = audit_lines(dir.path());
        let got: Vec<(&str, &str)> = lines
            .iter()
            .map(|l| (l["action"].as_str().unwrap(), l["node"].as_str().unwrap()))
            .collect();
        assert_eq!(got, [("broadcast", "a"), ("broadcast", "b"), ("input", "a")]);
        assert_eq!(lines[0]["session"], SessionId(1).to_string());
        assert_eq!(lines[1]["session"], SessionId(2).to_string());
        assert_eq!(
            (&lines[0]["targets"], &lines[0]["text"]),
            (&json!(2), &json!("git pull\r"))
        );
        assert_eq!(lines[1]["approval"], true, "it answered a waiting agent");
        assert!(lines[0].get("approval").is_none());
    }

    #[test]
    fn broadcast_goes_only_to_marked_sessions_and_never_queues_for_offline_ones() {
        let dir = tempfile::tempdir().unwrap();
        let (mut swarm, wires) = swarm_at(dir.path(), &config("offline_input='queue'"));
        connect(
            &mut swarm,
            &wires[0],
            0,
            vec![info(1, SessionStatus::Live), info(3, SessionStatus::Live)],
        );
        connect(&mut swarm, &wires[1], 1, vec![info(2, SessionStatus::Live)]);
        // Panes are ordered 1, 3, 2. Mark 3 (node a) and 2 (node b).
        swarm.focus_index(1);
        swarm.toggle_mark();
        swarm.focus_index(2);
        swarm.toggle_mark();
        swarm.toggle_broadcast();
        for w in &wires {
            w.take();
        }

        swarm.input(b"y");
        assert!(matches!(wires[0].take().as_slice(), [ClientMsg::Stdin { session, .. }] if session.0 == 3));
        assert_eq!(wires[1].take().len(), 1);

        disconnect(&mut swarm, 1);
        wires[1].take();
        assert_eq!(swarm.broadcast_targets(), [1]);
        assert_eq!(swarm.input(b"y"), InputOutcome::Sent);
        assert_eq!(
            swarm.panes()[2].queued_bytes(),
            0,
            "a broadcast is never held for later"
        );

        disconnect(&mut swarm, 0);
        assert!(matches!(swarm.input(b"y"), InputOutcome::Dropped(_)));
    }
}
