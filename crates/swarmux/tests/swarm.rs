//! The orchestrator's control plane against real nodes: several nodes at
//! once, a network outage, an orchestrator crash, and a node reboot.

mod common;

use std::{path::Path, sync::Arc, time::Duration};

use common::*;
use swarmux::{
    audit::Audit,
    config::Config,
    store::Store,
    swarm::{Credentials, InputOutcome, PaneState, Swarm},
    NodeEvent, SupervisorOptions,
};
use swarmux_proto::{pki::Ca, SessionStatus};
use swarmuxd::SessionOptions;
use tokio::{sync::mpsc, time::Instant};

type Events = mpsc::Receiver<(usize, NodeEvent)>;

/// Counts upward forever, and answers each input line with `got:<line>`.
const AGENT: &str =
    "(i=0; while :; do echo tick-$i; i=$((i+1)); sleep 0.05; done) & while read l; do echo \"got:$l\"; done";

fn config(nodes: &[(&str, String)], extra: &str) -> Config {
    let mut text = format!("[orchestrator]\nname='laptop'\ncert='c'\nkey='k'\nca='a'\n{extra}\n");
    for (name, addr) in nodes {
        text.push_str(&format!("[[node]]\nname='{name}'\naddr='{addr}'\n"));
    }
    text.push_str("[profile.agent]\ncommand=['sh','-c','''");
    text.push_str(AGENT);
    text.push_str("''']\n");
    // Asks one question, then reports the answer.
    text.push_str(
        "[profile.asker]\ncommand=['sh','-c','sleep 0.3; printf \"Deploy? (y/n) \"; read a; echo \"answer:$a\"; sleep 600']\n\
         [profile.asker.detect]\nwaiting=['\\(y/n\\)\\s*$']\n",
    );
    Config::parse(&text).unwrap()
}

fn fast_supervisor() -> SupervisorOptions {
    let mut link = link_options();
    // Short, so redial attempts into a dead network fail quickly.
    link.connect_timeout = Duration::from_millis(500);
    SupervisorOptions {
        link,
        backoff_base: Duration::from_millis(50),
        backoff_max: Duration::from_millis(200),
        ping_interval: Duration::from_millis(100),
        liveness_timeout: Duration::from_millis(600),
    }
}

/// Start an orchestrator whose registry and audit log live in `state`.
fn orchestrator(cfg: &Config, ca: &Ca, state: &Path) -> (Swarm, Events) {
    let id = Arc::new(identity(&ca.issue_client("laptop", 1).unwrap()));
    let store = Store::open(&state.join("swarmux.db")).unwrap();
    let audit = Audit::open(&state.join("audit.log"), "laptop").unwrap();
    let creds = Credentials {
        identity: id,
        roots: roots(ca),
    };
    Swarm::connect(cfg, Some(creds), None, fast_supervisor(), store, audit)
}

/// Feed node events to the swarm until `done`, failing after `WAIT`.
async fn settle(swarm: &mut Swarm, events: &mut Events, what: &str, mut done: impl FnMut(&Swarm) -> bool) {
    let deadline = Instant::now() + WAIT;
    while !done(swarm) {
        match tokio::time::timeout_at(deadline, events.recv()).await {
            Ok(Some((node, event))) => swarm.handle(node, event),
            Ok(None) => panic!("supervisors stopped while waiting for {what}"),
            Err(_) => panic!("timed out waiting for {what}"),
        }
    }
}

/// Keep feeding events for `duration`.
async fn run_for(swarm: &mut Swarm, events: &mut Events, duration: Duration) {
    let deadline = Instant::now() + duration;
    while let Ok(Some((node, event))) = tokio::time::timeout_at(deadline, events.recv()).await {
        swarm.handle(node, event);
    }
}

/// The tick numbers visible on a pane, top to bottom.
fn visible_ticks(text: &str) -> Vec<u64> {
    text.lines()
        .filter_map(|l| l.trim().strip_prefix("tick-")?.parse().ok())
        .collect()
}

fn newest_tick(swarm: &Swarm, pane: usize) -> u64 {
    visible_ticks(&swarm.panes()[pane].text()).last().copied().unwrap_or(0)
}

#[tokio::test]
async fn network_outage_freezes_one_node_and_recovers_without_losing_output() {
    let ca = Ca::generate("swarm").unwrap();
    let a = start_named(
        &ca,
        "node-a",
        loopback(),
        tempfile::tempdir().unwrap(),
        SessionOptions::default(),
    )
    .await;
    let b = start_named(
        &ca,
        "node-b",
        loopback(),
        tempfile::tempdir().unwrap(),
        SessionOptions::default(),
    )
    .await;
    // node-b is reached through a relay we can cut.
    let relay = Relay::start(b.local_addr()).await;
    let cfg = config(
        &[
            ("node-a", a.local_addr().to_string()),
            ("node-b", relay.addr.to_string()),
        ],
        "",
    );
    let state = tempfile::tempdir().unwrap();
    let (mut swarm, mut events) = orchestrator(&cfg, &ca, state.path());
    swarm.resize(30, 100);

    settle(&mut swarm, &mut events, "both nodes online", |s| {
        s.nodes().iter().all(|n| n.online)
    })
    .await;
    swarm.spawn(0, "agent");
    swarm.spawn(1, "agent");
    settle(&mut swarm, &mut events, "output from both agents", |s| {
        s.panes().len() == 2 && (0..2).all(|i| newest_tick(s, i) >= 3)
    })
    .await;
    let on_b = swarm.panes().iter().position(|p| p.node == 1).unwrap();
    let on_a = 1 - on_b;
    swarm.focus_index(on_b);
    assert_eq!(swarm.input(b"before\r"), InputOutcome::Sent);
    settle(&mut swarm, &mut events, "the agent's reply", |s| {
        s.panes()[on_b].text().contains("got:before")
    })
    .await;
    let session_before = swarm.panes()[on_b].session;

    // Cut the network to node-b only.
    relay.set_blackhole(true);
    settle(&mut swarm, &mut events, "node-b to be seen as offline", |s| {
        !s.nodes()[1].online
    })
    .await;
    assert!(!swarm.pane_online(on_b));
    assert!(swarm.pane_online(on_a), "node-a must be unaffected");
    assert!(
        matches!(swarm.input(b"blind\r"), InputOutcome::Dropped(_)),
        "input is frozen while offline"
    );
    let stale = newest_tick(&swarm, on_b);
    let a_before = newest_tick(&swarm, on_a);
    run_for(&mut swarm, &mut events, Duration::from_millis(700)).await;
    assert!(
        newest_tick(&swarm, on_a) > a_before,
        "node-a kept streaming during node-b's outage"
    );
    assert_eq!(newest_tick(&swarm, on_b), stale, "nothing can arrive from node-b");

    // Heal it. The same session must come back, having never stopped.
    relay.set_blackhole(false);
    settle(&mut swarm, &mut events, "node-b to resume streaming", |s| {
        s.pane_online(on_b) && newest_tick(s, on_b) > stale + 10
    })
    .await;
    let pane = &swarm.panes()[on_b];
    assert_eq!(pane.session, session_before);
    assert_eq!(pane.state, PaneState::Session(SessionStatus::Live));
    assert_eq!(swarm.panes().len(), 2);
    let ticks = visible_ticks(&pane.text());
    assert!(ticks.len() > 10, "{ticks:?}");
    assert!(
        ticks.windows(2).all(|w| w[1] == w[0] + 1),
        "replayed output must have no holes or repeats: {ticks:?}"
    );
    assert!(
        !pane.text().contains("got:blind"),
        "input typed during the outage must never arrive"
    );

    assert_eq!(swarm.input(b"after\r"), InputOutcome::Sent);
    settle(&mut swarm, &mut events, "input to work again", |s| {
        s.panes()[on_b].text().contains("got:after")
    })
    .await;

    swarm.shutdown();
    let audit = std::fs::read_to_string(state.path().join("audit.log")).unwrap();
    let entries: Vec<serde_json::Value> = audit.lines().map(|l| serde_json::from_str(l).unwrap()).collect();
    let summary: Vec<(&str, &str)> = entries
        .iter()
        .map(|e| (e["action"].as_str().unwrap(), e["node"].as_str().unwrap()))
        .collect();
    type Entry<'a> = (&'a str, &'a str);
    let (spawns, rest): (Vec<Entry>, Vec<Entry>) = summary
        .iter()
        .copied()
        .partition(|(action, _)| action.starts_with("spawn"));
    assert_eq!(spawns.len(), 4, "a request and a confirmation per session: {summary:?}");
    assert_eq!(rest, [("input", "node-b"), ("input", "node-b")]);
    assert!(entries.iter().all(|e| e["ts"].is_string() && e["operator"] == "laptop"));
    let confirmed = entries
        .iter()
        .find(|e| e["action"] == "spawned" && e["node"] == "node-b")
        .unwrap();
    assert_eq!(confirmed["session"], session_before.to_string());
    assert_eq!(entries.last().unwrap()["session"], session_before.to_string());
    assert!(!audit.contains("blind"));
}

#[tokio::test]
async fn orchestrator_crash_recovery_reattaches_every_pane_in_place() {
    let ca = Ca::generate("swarm").unwrap();
    let a = start_named(
        &ca,
        "node-a",
        loopback(),
        tempfile::tempdir().unwrap(),
        SessionOptions::default(),
    )
    .await;
    let b = start_named(
        &ca,
        "node-b",
        loopback(),
        tempfile::tempdir().unwrap(),
        SessionOptions::default(),
    )
    .await;
    let cfg = config(
        &[
            ("node-a", a.local_addr().to_string()),
            ("node-b", b.local_addr().to_string()),
        ],
        "",
    );
    let state = tempfile::tempdir().unwrap();

    let order_before = {
        let (mut swarm, mut events) = orchestrator(&cfg, &ca, state.path());
        settle(&mut swarm, &mut events, "both nodes online", |s| {
            s.nodes().iter().all(|n| n.online)
        })
        .await;
        // Interleave nodes so order is not just "grouped by node".
        for (count, node) in [0, 1, 0].into_iter().enumerate() {
            swarm.spawn(node, "agent");
            settle(&mut swarm, &mut events, "the new pane", |s| {
                s.panes().len() == count + 1
            })
            .await;
            assert_eq!(swarm.input(format!("pane-{count}\r").as_bytes()), InputOutcome::Sent);
        }
        settle(&mut swarm, &mut events, "each pane's reply", |s| {
            (0..3).all(|i| s.panes()[i].text().contains(&format!("got:pane-{i}")))
        })
        .await;
        swarm.focus_index(1);
        swarm.panes().iter().map(|p| (p.node, p.session)).collect::<Vec<_>>()
        // Dropped here without `shutdown`: the orchestrator has crashed.
    };

    let (mut swarm, mut events) = orchestrator(&cfg, &ca, state.path());
    let restored: Vec<_> = swarm.panes().iter().map(|p| (p.node, p.session)).collect();
    assert_eq!(
        restored, order_before,
        "layout comes back from the registry before any node answers"
    );
    assert_eq!(swarm.focus(), 1);
    assert!(swarm.panes().iter().all(|p| p.state == PaneState::Pending));

    settle(
        &mut swarm,
        &mut events,
        "every pane to be reattached with its screen",
        |s| (0..3).all(|i| s.pane_online(i) && s.panes()[i].text().contains(&format!("got:pane-{i}"))),
    )
    .await;
    assert_eq!(swarm.panes().len(), 3, "surviving sessions are matched, not duplicated");
    assert!(swarm
        .panes()
        .iter()
        .all(|p| p.state == PaneState::Session(SessionStatus::Live)));
    let before: Vec<u64> = (0..3).map(|i| newest_tick(&swarm, i)).collect();
    settle(&mut swarm, &mut events, "live output after recovery", |s| {
        (0..3).all(|i| newest_tick(s, i) > before[i])
    })
    .await;

    // The agents were never restarted: the nodes still have exactly these sessions.
    let mut on_a = Client::connect(&a, &ca).await.list().await;
    on_a.extend(Client::connect_named(&b, "node-b", &ca).await.list().await);
    assert_eq!(on_a.len(), 3);
    assert!(on_a.iter().all(|s| s.status == SessionStatus::Live));
}

#[tokio::test]
async fn node_reboot_marks_the_pane_terminated_and_respawn_replaces_it() {
    let ca = Ca::generate("swarm").unwrap();
    let before = start_named(
        &ca,
        "node-a",
        loopback(),
        tempfile::tempdir().unwrap(),
        SessionOptions::default(),
    )
    .await;
    let addr = before.local_addr();
    let cfg = config(&[("node-a", addr.to_string())], "");
    let state = tempfile::tempdir().unwrap();
    let (mut swarm, mut events) = orchestrator(&cfg, &ca, state.path());

    settle(&mut swarm, &mut events, "node online", |s| s.nodes()[0].online).await;
    swarm.spawn(0, "agent");
    settle(&mut swarm, &mut events, "agent output", |s| {
        s.panes().len() == 1 && newest_tick(s, 0) >= 3
    })
    .await;
    let old_session = swarm.panes()[0].session;

    // The host goes down with the session live, and a fresh daemon comes up
    // on what was on disk.
    let disk = tempfile::tempdir().unwrap();
    copy_dir(before.data.path(), disk.path());
    before.shutdown().await;
    drop(before);
    let after = start_named(&ca, "node-a", addr, disk, SessionOptions::default()).await;

    settle(
        &mut swarm,
        &mut events,
        "the pane to be reported as terminated by reboot",
        |s| s.nodes()[0].online && s.panes()[0].state == PaneState::Session(SessionStatus::TerminatedHostReboot),
    )
    .await;
    assert_eq!(swarm.panes()[0].session, old_session);
    assert!(newest_tick(&swarm, 0) >= 3, "the last screen is kept for reading");
    assert!(matches!(swarm.input(b"x"), InputOutcome::Dropped(_)));

    swarm.respawn_focused();
    settle(&mut swarm, &mut events, "the respawned agent", |s| {
        s.panes().len() == 1 && s.panes()[0].is_live() && s.panes()[0].session != old_session && s.pane_online(0)
    })
    .await;
    settle(&mut swarm, &mut events, "fresh output", |s| {
        s.panes()[0].text().contains("tick-2")
    })
    .await;
    assert_eq!(swarm.panes()[0].name, "agent-1", "the pane keeps its name");

    let listed = Client::connect(&after, &ca).await.list().await;
    assert_eq!(
        listed.len(),
        1,
        "the dead session was cleared from the node: {listed:?}"
    );
    assert_eq!(listed[0].id, swarm.panes()[0].session);
}

/// The approval queue end to end: a rule in the profile, detection on the
/// node, the jump on the orchestrator, and the answer in the audit log.
#[tokio::test]
async fn approval_queue_finds_a_waiting_agent_on_another_node() {
    let ca = Ca::generate("swarm").unwrap();
    let a = start_named(
        &ca,
        "node-a",
        loopback(),
        tempfile::tempdir().unwrap(),
        SessionOptions::default(),
    )
    .await;
    let b = start_named(
        &ca,
        "node-b",
        loopback(),
        tempfile::tempdir().unwrap(),
        SessionOptions::default(),
    )
    .await;
    let cfg = config(
        &[
            ("node-a", a.local_addr().to_string()),
            ("node-b", b.local_addr().to_string()),
        ],
        "",
    );
    let state = tempfile::tempdir().unwrap();
    let (mut swarm, mut events) = orchestrator(&cfg, &ca, state.path());

    settle(&mut swarm, &mut events, "both nodes online", |s| {
        s.nodes().iter().all(|n| n.online)
    })
    .await;
    swarm.spawn(1, "asker");
    settle(&mut swarm, &mut events, "the asker pane", |s| s.panes().len() == 1).await;
    swarm.spawn(0, "agent");
    settle(&mut swarm, &mut events, "the agent pane", |s| s.panes().len() == 2).await;
    assert_eq!(
        swarm.focused().unwrap().node,
        0,
        "we are looking at the busy agent on node-a"
    );

    settle(&mut swarm, &mut events, "node-b's agent to be reported waiting", |s| {
        s.waiting_count() == 1
    })
    .await;
    assert!(swarm.focus_next_waiting());
    let focused = swarm.focused().unwrap();
    assert_eq!((focused.node, focused.profile.as_str()), (1, "asker"));
    assert!(focused.text().contains("Deploy? (y/n)"), "{}", focused.text());
    let asker = focused.session;

    assert_eq!(swarm.input(b"y\r"), InputOutcome::Sent);
    settle(&mut swarm, &mut events, "the answer to take effect", |s| {
        s.focused().unwrap().text().contains("answer:y") && s.waiting_count() == 0
    })
    .await;
    assert!(!swarm.focus_next_waiting(), "the queue is empty again");

    swarm.shutdown();
    let audit = std::fs::read_to_string(state.path().join("audit.log")).unwrap();
    let approvals: Vec<serde_json::Value> = audit
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .filter(|e: &serde_json::Value| e["action"] == "approval")
        .collect();
    assert_eq!(approvals.len(), 1, "{audit}");
    assert_eq!(approvals[0]["node"], "node-b");
    assert_eq!(approvals[0]["session"], asker.to_string());
    assert!(approvals[0]["ts"].is_string());
}
