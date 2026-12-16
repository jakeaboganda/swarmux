//! Session lifecycle, replay and recovery against a real `swarmuxd` node.

mod common;

use std::{num::NonZeroU16, time::Duration};

use common::*;
use swarmux_proto::{
    pki::Ca, AgentState, ClientMsg, DetectionRules, DriverSpec, EnvVar, ErrorCode, NodeMsg, Secret, Seq, SessionId,
    SessionStatus,
};
use swarmuxd::{DriverOptions, SessionOptions};

/// Collects one session's stream and checks that chunk numbers never skip or repeat.
struct Stream {
    session: SessionId,
    last: Option<Seq>,
    text: String,
}

impl Stream {
    fn new(session: SessionId, last: Option<Seq>) -> Stream {
        Stream {
            session,
            last,
            text: String::new(),
        }
    }

    /// Record `msg` if it is output for this session. Returns whether it was.
    fn take(&mut self, msg: &NodeMsg) -> bool {
        match msg {
            NodeMsg::Output { session, seq, data } if *session == self.session => {
                if let Some(last) = self.last {
                    assert_eq!(*seq, last.next(), "chunk numbers must be contiguous");
                }
                self.last = Some(*seq);
                self.text.push_str(&String::from_utf8_lossy(data));
                true
            }
            _ => false,
        }
    }

    /// Read until the collected text contains `needle`.
    async fn read_until(&mut self, client: &mut Client, needle: &str) {
        while !self.text.contains(needle) {
            let msg = client.recv().await;
            if let NodeMsg::Snapshot { .. } | NodeMsg::Exited { .. } = msg {
                panic!(
                    "expected output containing {needle:?}, got {msg:?}; so far: {:?}",
                    self.text
                );
            }
            self.take(&msg);
        }
    }
}

/// The numbers following each "tick-" in `text`, ignoring a trailing partial line.
fn ticks(text: &str) -> Vec<u64> {
    let complete = &text[..text.rfind('\n').map_or(0, |i| i + 1)];
    complete
        .lines()
        .filter_map(|l| l.trim().strip_prefix("tick-")?.parse().ok())
        .collect()
}

const TICKER: &str = "i=0; while :; do echo tick-$i; i=$((i+1)); sleep 0.02; done";

#[tokio::test]
async fn output_is_numbered_from_one_and_stdin_reaches_the_process() {
    let ca = Ca::generate("swarm").unwrap();
    let node = start_node(&ca, loopback()).await;
    let mut client = Client::connect(&node, &ca).await;

    let info = client.spawn(sh("echo ready; read line; echo \"got:$line\"")).await;
    assert_eq!(info.status, SessionStatus::Live);
    assert_eq!(info.agent_state, AgentState::Running);

    client.attach(info.id, None).await;
    let mut stream = Stream::new(info.id, Some(Seq::ZERO));
    stream.read_until(&mut client, "ready").await;
    client.stdin(info.id, "hello\n").await;
    stream.read_until(&mut client, "got:hello").await;

    let status = client
        .until(|m| {
            if let NodeMsg::Exited { status, .. } = m {
                Some(status)
            } else {
                None
            }
        })
        .await;
    assert_eq!(status, SessionStatus::Exited { code: Some(0) });
}

/// The core promise: losing the connection neither kills the agent nor loses
/// or duplicates a byte of its output.
#[tokio::test]
async fn reattach_after_disconnect_replays_exactly_what_was_missed() {
    let ca = Ca::generate("swarm").unwrap();
    let node = start_node(&ca, loopback()).await;

    let mut first = Client::connect(&node, &ca).await;
    let info = first.spawn(sh(TICKER)).await;
    first.attach(info.id, None).await;
    let mut stream = Stream::new(info.id, Some(Seq::ZERO));
    stream.read_until(&mut first, "tick-5\r\n").await;
    let seen = stream.last.unwrap();

    // Drop the network without any goodbye to the session.
    first.link.close();
    drop(first);
    tokio::time::sleep(Duration::from_millis(400)).await;

    let mut second = Client::connect(&node, &ca).await;
    let listed = second.list().await;
    assert_eq!(listed.len(), 1);
    assert_eq!(
        listed[0].status,
        SessionStatus::Live,
        "the agent must survive the disconnect"
    );
    assert!(
        listed[0].last_seq > seen,
        "the agent kept producing output while nobody was connected"
    );

    second.attach(info.id, Some(seen)).await;
    let first_msg = second.recv().await;
    assert!(
        matches!(first_msg, NodeMsg::Output { seq, .. } if seq == seen.next()),
        "replay must resume right after the last chunk we had, got {first_msg:?}"
    );
    assert!(stream.take(&first_msg));
    let resumed_at = ticks(&stream.text).len() as u64;
    stream
        .read_until(&mut second, &format!("tick-{}\r\n", resumed_at + 20))
        .await;

    let all = ticks(&stream.text);
    let expected: Vec<u64> = (0..all.len() as u64).collect();
    assert_eq!(all, expected, "every tick exactly once, in order, across the reconnect");
}

#[tokio::test]
async fn gap_beyond_the_ring_buffer_gets_a_snapshot_then_live_output() {
    let ca = Ca::generate("swarm").unwrap();
    let small = SessionOptions {
        ring_capacity: 512,
        ..SessionOptions::default()
    };
    let node = start_node_with(&ca, loopback(), tempfile::tempdir().unwrap(), small).await;

    let mut client = Client::connect(&node, &ca).await;
    let info = client.spawn(sh("seq 1 3000; echo MARKER-END; exec cat")).await;

    // Wait, unattached, for the burst to finish.
    let settled = loop {
        let now = client.list().await.remove(0);
        tokio::time::sleep(Duration::from_millis(150)).await;
        let later = client.list().await.remove(0);
        if now.last_seq == later.last_seq && later.last_seq > Seq(1) {
            break later;
        }
    };
    assert!(
        settled.first_seq > Seq(2),
        "the ring must have evicted early output for this test to mean anything"
    );

    client.attach(info.id, Some(Seq(1))).await;
    let (seq, rows, cols, contents) = match client.recv().await {
        NodeMsg::Snapshot {
            session,
            seq,
            rows,
            cols,
            contents,
        } if session == info.id => (seq, rows, cols, contents),
        other => panic!("expected a snapshot, got {other:?}"),
    };
    assert_eq!(seq, settled.last_seq);
    assert_eq!((rows, cols), (24, 80));

    // The snapshot alone must rebuild the screen in a fresh terminal.
    let mut term = vt100::Parser::new(NonZeroU16::new(rows).unwrap(), NonZeroU16::new(cols).unwrap(), 0);
    term.process(&contents);
    let screen = term.screen().contents();
    assert!(screen.contains("3000\nMARKER-END"), "{screen}");
    assert!(
        !screen.contains("\n1\n"),
        "only the visible screen is sent, not history"
    );

    // And streaming resumes with the very next chunk.
    client.stdin(info.id, "after-snapshot\n").await;
    let mut stream = Stream::new(info.id, Some(seq));
    stream.read_until(&mut client, "after-snapshot").await;
}

#[tokio::test]
async fn exit_code_is_reported_after_the_last_output_and_session_can_be_forgotten() {
    let ca = Ca::generate("swarm").unwrap();
    let node = start_node(&ca, loopback()).await;
    let mut client = Client::connect(&node, &ca).await;

    let info = client.spawn(sh("echo last-words; exit 3")).await;
    client.attach(info.id, None).await;

    let mut stream = Stream::new(info.id, Some(Seq::ZERO));
    let mut state = None;
    let status = loop {
        let msg = client.recv().await;
        if stream.take(&msg) {
            continue;
        }
        match msg {
            NodeMsg::StateChanged { state: s, .. } => state = Some(s),
            NodeMsg::Exited { status, .. } => break status,
            other => panic!("unexpected {other:?}"),
        }
    };
    assert_eq!(status, SessionStatus::Exited { code: Some(3) });
    assert!(
        stream.text.contains("last-words"),
        "all output must arrive before the exit notice"
    );
    if state.is_none() {
        state = Some(
            client
                .until(|m| {
                    if let NodeMsg::StateChanged { state, .. } = m {
                        Some(state)
                    } else {
                        None
                    }
                })
                .await,
        );
    }
    assert_eq!(state, Some(AgentState::Error));

    let listed = client.list().await;
    assert_eq!(listed[0].status, SessionStatus::Exited { code: Some(3) });

    let req = client.req();
    client.send(ClientMsg::Forget { req, session: info.id }).await;
    client
        .until(|m| matches!(m, NodeMsg::Ok { req: r } if r == req).then_some(()))
        .await;
    assert!(client.list().await.is_empty());
    assert!(
        files_under(node.data.path()).is_empty(),
        "forgetting deletes the record and log"
    );
}

#[tokio::test]
async fn kill_ends_a_session_and_live_sessions_cannot_be_forgotten() {
    let ca = Ca::generate("swarm").unwrap();
    let node = start_node(&ca, loopback()).await;
    let mut client = Client::connect(&node, &ca).await;

    let info = client.spawn(sh("sleep 600")).await;
    client.attach(info.id, None).await;

    let req = client.req();
    client.send(ClientMsg::Forget { req, session: info.id }).await;
    let code = client
        .until(|m| {
            if let NodeMsg::Error { req: Some(r), code, .. } = m {
                (r == req).then_some(code)
            } else {
                None
            }
        })
        .await;
    assert_eq!(code, ErrorCode::BadRequest);

    let req = client.req();
    client.send(ClientMsg::Kill { req, session: info.id }).await;
    let status = client
        .until(|m| {
            if let NodeMsg::Exited { status, .. } = m {
                Some(status)
            } else {
                None
            }
        })
        .await;
    assert!(matches!(status, SessionStatus::Exited { .. }), "{status:?}");
    assert_ne!(status, SessionStatus::Exited { code: Some(0) });
}

#[tokio::test]
async fn resize_reaches_the_terminal() {
    let ca = Ca::generate("swarm").unwrap();
    let node = start_node(&ca, loopback()).await;
    let mut client = Client::connect(&node, &ca).await;

    let info = client.spawn(sh("read go; stty size")).await;
    client.attach(info.id, None).await;
    client
        .send(ClientMsg::Resize {
            session: info.id,
            rows: 40,
            cols: 100,
        })
        .await;
    client.stdin(info.id, "\n").await;
    let mut stream = Stream::new(info.id, Some(Seq::ZERO));
    stream.read_until(&mut client, "40 100").await;
    let listed = client.list().await;
    assert_eq!((listed[0].rows, listed[0].cols), (40, 100));
}

#[tokio::test]
async fn requests_for_unknown_sessions_and_bad_commands_are_errors() {
    let ca = Ca::generate("swarm").unwrap();
    let node = start_node(&ca, loopback()).await;
    let mut client = Client::connect(&node, &ca).await;

    client.attach(SessionId(42), None).await;
    let code = client
        .until(|m| {
            if let NodeMsg::Error { code, .. } = m {
                Some(code)
            } else {
                None
            }
        })
        .await;
    assert_eq!(code, ErrorCode::UnknownSession);

    let req = client.req();
    let mut spec = sh("true");
    spec.argv = vec!["/nonexistent/swarmux-test-binary".into()];
    client
        .send(ClientMsg::Spawn {
            req,
            spec: Box::new(spec),
        })
        .await;
    let code = client
        .until(|m| {
            if let NodeMsg::Error { req: Some(r), code, .. } = m {
                (r == req).then_some(code)
            } else {
                None
            }
        })
        .await;
    assert_eq!(code, ErrorCode::SpawnFailed);
    assert!(client.list().await.is_empty());
    assert!(
        files_under(node.data.path()).is_empty(),
        "a failed spawn leaves nothing behind"
    );
}

/// Secrets reach the process but never the disk, not even via terminal echo.
#[tokio::test]
async fn spawn_secrets_reach_the_process_but_not_the_disk() {
    const ENV_SECRET: &str = "tok-s3cr3t-env-9f2";
    const STDIN_SECRET: &str = "pw-s3cr3t-stdin-7c1";

    let ca = Ca::generate("swarm").unwrap();
    let node = start_node(&ca, loopback()).await;
    let mut client = Client::connect(&node, &ca).await;

    let mut spec = sh("read line; echo \"env=${#SWARMUX_TEST_TOKEN} stdin=${#line}\"");
    spec.env = vec![EnvVar {
        name: "SWARMUX_TEST_TOKEN".into(),
        value: Secret::new(ENV_SECRET),
    }];
    spec.stdin_secret = Some(Secret::new(format!("{STDIN_SECRET}\n")));
    let info = client.spawn(spec).await;
    client.attach(info.id, None).await;

    let mut stream = Stream::new(info.id, Some(Seq::ZERO));
    stream
        .read_until(
            &mut client,
            &format!("env={} stdin={}", ENV_SECRET.len(), STDIN_SECRET.len()),
        )
        .await;
    client
        .until(|m| matches!(m, NodeMsg::Exited { .. }).then_some(()))
        .await;

    assert!(
        !stream.text.contains(STDIN_SECRET),
        "the stdin secret was echoed: {:?}",
        stream.text
    );
    let files = files_under(node.data.path());
    assert!(files.len() >= 2, "expected a record and a log, found {files:?}");
    for file in files {
        let bytes = std::fs::read(&file).unwrap();
        for secret in [ENV_SECRET, STDIN_SECRET] {
            let found = bytes.windows(secret.len()).any(|w| w == secret.as_bytes());
            assert!(!found, "{} contains a secret", file.display());
        }
    }
}

/// Simulates the host going down mid-session: a second daemon starts on the
/// disk state the first one had while the session was still live.
#[tokio::test]
async fn sessions_live_at_a_crash_are_reported_as_terminated_by_reboot() {
    let ca = Ca::generate("swarm").unwrap();
    let before = start_node(&ca, loopback()).await;
    let mut client = Client::connect(&before, &ca).await;
    let info = client.spawn(sh("echo before-crash; sleep 600")).await;
    client.attach(info.id, None).await;
    let mut stream = Stream::new(info.id, Some(Seq::ZERO));
    stream.read_until(&mut client, "before-crash").await;
    let seen = stream.last.unwrap();

    let disk = tempfile::tempdir().unwrap();
    copy_dir(before.data.path(), disk.path());

    let after = start_node_with(&ca, loopback(), disk, SessionOptions::default()).await;
    assert_ne!(after.boot_id(), before.boot_id());
    let mut client = Client::connect(&after, &ca).await;

    let listed = client.list().await;
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, info.id);
    assert_eq!(listed[0].name, info.name);
    assert_eq!(listed[0].status, SessionStatus::TerminatedHostReboot);
    assert_eq!(listed[0].agent_state, AgentState::Error);
    assert_eq!(listed[0].last_seq, seen, "chunk numbering survives in the log");

    // Its final output is still there to read.
    client.attach(info.id, None).await;
    let mut replay = Stream::new(info.id, Some(Seq::ZERO));
    let status = loop {
        let msg = client.recv().await;
        if replay.take(&msg) {
            continue;
        }
        match msg {
            NodeMsg::Exited { status, .. } => break status,
            other => panic!("unexpected {other:?}"),
        }
    };
    assert_eq!(status, SessionStatus::TerminatedHostReboot);
    assert_eq!(replay.text, stream.text);

    // It takes no input, and can be cleared away.
    client.stdin(info.id, "x").await;
    let code = client
        .until(|m| {
            if let NodeMsg::Error { code, .. } = m {
                Some(code)
            } else {
                None
            }
        })
        .await;
    assert_eq!(code, ErrorCode::BadRequest);
    let req = client.req();
    client.send(ClientMsg::Forget { req, session: info.id }).await;
    client
        .until(|m| matches!(m, NodeMsg::Ok { req: r } if r == req).then_some(()))
        .await;
    assert!(client.list().await.is_empty());

    // A further restart on the same disk must not resurrect it.
    let disk = tempfile::tempdir().unwrap();
    copy_dir(after.data.path(), disk.path());
    let listed_again = {
        let again = start_node_with(&ca, loopback(), disk, SessionOptions::default()).await;
        Client::connect(&again, &ca).await.list().await
    };
    assert!(listed_again.is_empty());
}

fn waiting_on(patterns: &[&str]) -> DetectionRules {
    DetectionRules {
        waiting_patterns: patterns.iter().map(|p| p.to_string()).collect(),
        ..DetectionRules::default()
    }
}

/// Agent state is worked out on the node and pushed to every connected
/// orchestrator, attached to the session or not.
#[tokio::test]
async fn node_reports_waiting_then_running_then_done_without_being_attached() {
    let ca = Ca::generate("swarm").unwrap();
    let node = start_node(&ca, loopback()).await;
    let mut client = Client::connect(&node, &ca).await;

    let mut spec =
        sh("echo working; sleep 0.4; printf 'Proceed? (y/n) '; read a; echo \"ok:$a\"; sleep 0.7; echo finished");
    spec.rules = waiting_on(&[r"\(y/n\)\s*$"]);
    let info = client.spawn(spec).await;
    assert_eq!(info.agent_state, AgentState::Running);

    let next_state = |m| {
        if let NodeMsg::StateChanged { session, state } = m {
            (session == info.id).then_some(state)
        } else {
            None
        }
    };
    assert_eq!(client.until(next_state).await, AgentState::Waiting);
    assert_eq!(
        client.list().await[0].agent_state,
        AgentState::Waiting,
        "also visible to an orchestrator that connects later"
    );

    client.stdin(info.id, "y\n").await;
    assert_eq!(
        client.until(next_state).await,
        AgentState::Running,
        "answering the prompt ends the wait"
    );
    assert_eq!(client.until(next_state).await, AgentState::Done);
}

#[tokio::test]
async fn silence_past_the_idle_limit_is_reported_as_waiting() {
    let ca = Ca::generate("swarm").unwrap();
    let node = start_node(&ca, loopback()).await;
    let mut client = Client::connect(&node, &ca).await;

    let mut spec = sh("echo started; read line; echo resumed; sleep 600");
    spec.rules = DetectionRules {
        idle_waiting_ms: Some(300),
        ..DetectionRules::default()
    };
    let info = client.spawn(spec).await;
    let next_state = |m| {
        if let NodeMsg::StateChanged { state, .. } = m {
            Some(state)
        } else {
            None
        }
    };
    assert_eq!(client.until(next_state).await, AgentState::Waiting);
    client.stdin(info.id, "go\n").await;
    assert_eq!(
        client.until(next_state).await,
        AgentState::Running,
        "new output ends the idle wait"
    );
}

#[tokio::test]
async fn a_profile_with_a_broken_rule_does_not_start() {
    let ca = Ca::generate("swarm").unwrap();
    let node = start_node(&ca, loopback()).await;
    let mut client = Client::connect(&node, &ca).await;

    let mut spec = sh("sleep 600");
    spec.rules = waiting_on(&["(unclosed"]);
    let req = client.req();
    client
        .send(ClientMsg::Spawn {
            req,
            spec: Box::new(spec),
        })
        .await;
    let (code, message) = client
        .until(|m| {
            if let NodeMsg::Error { code, message, .. } = m {
                Some((code, message))
            } else {
                None
            }
        })
        .await;
    assert_eq!(code, ErrorCode::SpawnFailed);
    assert!(message.contains("invalid waiting pattern"), "{message}");
    assert!(client.list().await.is_empty());
}

/// Write an executable script standing in for a container CLI.
fn fake_cli(dir: &std::path::Path, name: &str, body: &str) -> String {
    use std::os::unix::fs::PermissionsExt;
    let path = dir.join(name);
    std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    path.to_string_lossy().into_owned()
}

/// The container drivers through a real PTY, with a stand-in for the docker
/// client that records how it was called and then runs the command locally.
#[tokio::test]
async fn docker_driver_streams_output_and_exit_code_and_keeps_secrets_off_the_command_line() {
    const SECRET: &str = "sk-s3cr3t-docker";
    let tools = tempfile::tempdir().unwrap();
    let log = tools.path().join("docker-args");
    let docker = fake_cli(
        tools.path(),
        "docker",
        &format!(
            "echo \"$@\" > {}\n\
             shift 2\n\
             while :; do case \"$1\" in -u|-w|-e) shift 2;; *) break;; esac; done\n\
             shift\n\
             exec \"$@\"",
            log.display()
        ),
    );
    let ca = Ca::generate("swarm").unwrap();
    let opts = SessionOptions {
        drivers: DriverOptions {
            docker_bin: docker,
            ..DriverOptions::default()
        },
        ..SessionOptions::default()
    };
    let node = start_node_with(&ca, loopback(), tempfile::tempdir().unwrap(), opts).await;
    let mut client = Client::connect(&node, &ca).await;

    let mut spec = sh("echo \"in-container tty=$(tty >/dev/null && echo yes) token=${#TOKEN}\"; exit 7");
    spec.driver = DriverSpec::Docker {
        container: "devbox".into(),
        user: Some("vscode".into()),
    };
    spec.cwd = Some("/workspace".into());
    spec.env = vec![EnvVar {
        name: "TOKEN".into(),
        value: Secret::new(SECRET),
    }];
    let info = client.spawn(spec).await;
    assert!(matches!(info.driver, DriverSpec::Docker { .. }));
    client.attach(info.id, None).await;

    let mut stream = Stream::new(info.id, Some(Seq::ZERO));
    stream
        .read_until(&mut client, &format!("in-container tty=yes token={}", SECRET.len()))
        .await;
    let status = client
        .until(|m| {
            if let NodeMsg::Exited { status, .. } = m {
                Some(status)
            } else {
                None
            }
        })
        .await;
    assert_eq!(
        status,
        SessionStatus::Exited { code: Some(7) },
        "the container command's exit code comes through"
    );

    let called = std::fs::read_to_string(&log).unwrap();
    assert!(
        called.starts_with("exec -it -u vscode -w /workspace -e TERM -e TOKEN devbox sh -c "),
        "{called}"
    );
    assert!(
        !called.contains(SECRET),
        "the secret must not be on the docker command line: {called}"
    );
}

#[tokio::test]
async fn devcontainer_driver_runs_in_the_workspace_with_env_and_working_directory() {
    let tools = tempfile::tempdir().unwrap();
    let log = tools.path().join("devcontainer-args");
    let devcontainer = fake_cli(
        tools.path(),
        "devcontainer",
        &format!(
            "echo \"$1 $2 $3\" > {}\n\
             shift 3\n\
             while [ \"$1\" = --remote-env ]; do export \"$2\"; shift 2; done\n\
             exec \"$@\"",
            log.display()
        ),
    );
    let ca = Ca::generate("swarm").unwrap();
    let opts = SessionOptions {
        drivers: DriverOptions {
            devcontainer_bin: devcontainer,
            ..DriverOptions::default()
        },
        ..SessionOptions::default()
    };
    let node = start_node_with(&ca, loopback(), tempfile::tempdir().unwrap(), opts).await;
    let mut client = Client::connect(&node, &ca).await;

    let inside = tools.path().join("sub");
    std::fs::create_dir(&inside).unwrap();
    let mut spec = sh("echo \"cwd=$(pwd) token=$TOKEN term=$TERM\"");
    spec.driver = DriverSpec::Devcontainer {
        workspace_folder: "/home/dev/project".into(),
    };
    spec.cwd = Some(inside.to_string_lossy().into_owned());
    spec.env = vec![EnvVar {
        name: "TOKEN".into(),
        value: Secret::new("abc"),
    }];
    let info = client.spawn(spec).await;
    client.attach(info.id, None).await;

    let mut stream = Stream::new(info.id, Some(Seq::ZERO));
    stream
        .read_until(
            &mut client,
            &format!("cwd={} token=abc term=xterm-256color", inside.display()),
        )
        .await;
    let status = client
        .until(|m| {
            if let NodeMsg::Exited { status, .. } = m {
                Some(status)
            } else {
                None
            }
        })
        .await;
    assert_eq!(status, SessionStatus::Exited { code: Some(0) });
    assert_eq!(
        std::fs::read_to_string(&log).unwrap().trim(),
        "exec --workspace-folder /home/dev/project"
    );
}

#[tokio::test]
async fn a_missing_container_cli_is_a_spawn_failure() {
    let ca = Ca::generate("swarm").unwrap();
    let missing = DriverOptions {
        docker_bin: "/nonexistent/docker".into(),
        ..DriverOptions::default()
    };
    let opts = SessionOptions {
        drivers: missing,
        ..SessionOptions::default()
    };
    let node = start_node_with(&ca, loopback(), tempfile::tempdir().unwrap(), opts).await;
    let mut client = Client::connect(&node, &ca).await;

    let mut spec = sh("true");
    spec.driver = DriverSpec::Docker {
        container: "devbox".into(),
        user: None,
    };
    let req = client.req();
    client
        .send(ClientMsg::Spawn {
            req,
            spec: Box::new(spec),
        })
        .await;
    let code = client
        .until(|m| {
            if let NodeMsg::Error { code, .. } = m {
                Some(code)
            } else {
                None
            }
        })
        .await;
    assert_eq!(code, ErrorCode::SpawnFailed);
}
