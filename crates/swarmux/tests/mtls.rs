//! End-to-end checks of the secure transport against a real `swarmuxd` node on loopback.

use std::{net::SocketAddr, sync::Arc, time::Duration};

use swarmux::{connect, supervise, LinkOptions, LinkState, NodeEvent, NodeTarget, SendError, SupervisorOptions};
use swarmux_proto::{
    frame::{read_frame, write_frame},
    pki::{Ca, CertifiedKey},
    tls::{Identity, TrustAnchors},
    transport::Tuning,
    ClientMsg, Error, NodeMsg, ReqId, PROTOCOL_VERSION,
};
use swarmuxd::{Node, NodeOptions};
use tokio::{sync::mpsc, time::timeout};

const NODE: &str = "node-a";
const WAIT: Duration = Duration::from_secs(10);

fn identity(pair: &CertifiedKey) -> Identity {
    Identity::from_pem(&pair.cert_pem, &pair.key_pem).unwrap()
}

fn roots(ca: &Ca) -> TrustAnchors {
    TrustAnchors::from_pem(ca.cert_pem()).unwrap()
}

fn fast_tuning() -> Tuning {
    Tuning {
        keep_alive: Duration::from_millis(200),
        idle_timeout: Duration::from_secs(2),
    }
}

fn link_options() -> LinkOptions {
    LinkOptions {
        connect_timeout: Duration::from_secs(3),
        tuning: fast_tuning(),
        ..LinkOptions::default()
    }
}

/// Start a node for `NODE` trusting `ca`, on `addr` (port 0 picks a free one).
async fn start_node(ca: &Ca, addr: SocketAddr) -> Node {
    let mut opts = NodeOptions::new(NODE);
    opts.heartbeat_interval = Duration::from_millis(100);
    opts.tuning = fast_tuning();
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
    node
}

fn target(node: &Node) -> NodeTarget {
    NodeTarget {
        name: NODE.into(),
        addr: node.local_addr().to_string(),
    }
}

fn loopback() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

/// Poll until the node has counted a rejected handshake.
async fn wait_for_rejection(node: &Node) {
    timeout(WAIT, async {
        while node.stats().rejected == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("node never recorded a rejected handshake");
}

async fn next_event(events: &mut mpsc::Receiver<NodeEvent>) -> NodeEvent {
    timeout(WAIT, events.recv())
        .await
        .expect("timed out waiting for a node event")
        .expect("supervisor stopped")
}

/// Skip events until one matches.
async fn wait_for<T>(events: &mut mpsc::Receiver<NodeEvent>, mut pick: impl FnMut(NodeEvent) -> Option<T>) -> T {
    loop {
        if let Some(found) = pick(next_event(events).await) {
            return found;
        }
    }
}

#[tokio::test]
async fn authorized_client_completes_handshake_and_exchanges_messages() {
    let ca = Ca::generate("swarm").unwrap();
    let node = start_node(&ca, loopback()).await;
    let client = identity(&ca.issue_client("laptop", 1).unwrap());

    let mut link = connect(&target(&node), Some(&client), &roots(&ca), &link_options())
        .await
        .unwrap();
    assert_eq!(link.boot_id, node.boot_id());
    assert_eq!(node.stats().authenticated, 1);
    assert_eq!(node.stats().rejected, 0);

    write_frame(&mut link.send, &ClientMsg::Ping { nonce: 99 })
        .await
        .unwrap();
    write_frame(&mut link.send, &ClientMsg::ListSessions { req: ReqId(5) })
        .await
        .unwrap();
    let (mut pong, mut sessions, mut heartbeat) = (false, false, false);
    timeout(WAIT, async {
        while !(pong && sessions && heartbeat) {
            match read_frame::<_, NodeMsg>(&mut link.recv).await.unwrap().unwrap() {
                NodeMsg::Pong { nonce: 99 } => pong = true,
                NodeMsg::Sessions {
                    req: ReqId(5),
                    sessions: list,
                } if list.is_empty() => sessions = true,
                NodeMsg::Heartbeat { .. } => heartbeat = true,
                other => panic!("unexpected {other:?}"),
            }
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn client_without_certificate_is_rejected() {
    let ca = Ca::generate("swarm").unwrap();
    let node = start_node(&ca, loopback()).await;

    let err = connect(&target(&node), None, &roots(&ca), &link_options())
        .await
        .err()
        .expect("must be rejected");
    assert!(matches!(err, Error::Connection(_)), "{err}");
    wait_for_rejection(&node).await;
    assert_eq!(node.stats().authenticated, 0);
}

#[tokio::test]
async fn client_certificate_from_another_ca_is_rejected() {
    let ca = Ca::generate("swarm").unwrap();
    let node = start_node(&ca, loopback()).await;
    let rogue_ca = Ca::generate("swarm").unwrap();
    let rogue = identity(&rogue_ca.issue_client("laptop", 1).unwrap());

    let err = connect(&target(&node), Some(&rogue), &roots(&ca), &link_options())
        .await
        .err()
        .expect("must be rejected");
    assert!(matches!(err, Error::Connection(_)), "{err}");
    wait_for_rejection(&node).await;
    assert_eq!(node.stats().authenticated, 0);
}

#[tokio::test]
async fn self_signed_client_certificate_is_rejected() {
    let ca = Ca::generate("swarm").unwrap();
    let node = start_node(&ca, loopback()).await;
    // A CA certificate presented directly as the client identity.
    let own_ca = Ca::generate("laptop").unwrap();
    let rogue = Identity::from_pem(own_ca.cert_pem(), &own_ca.key_pem()).unwrap();

    assert!(connect(&target(&node), Some(&rogue), &roots(&ca), &link_options())
        .await
        .is_err());
    wait_for_rejection(&node).await;
    assert_eq!(node.stats().authenticated, 0);
}

/// A compromised node must not be able to act as an orchestrator towards its
/// peers: node certificates carry `serverAuth` only.
#[tokio::test]
async fn node_certificate_cannot_be_used_as_a_client() {
    let ca = Ca::generate("swarm").unwrap();
    let node = start_node(&ca, loopback()).await;
    let other_node = identity(&ca.issue_node("node-b", 1).unwrap());

    assert!(connect(&target(&node), Some(&other_node), &roots(&ca), &link_options())
        .await
        .is_err());
    wait_for_rejection(&node).await;
    assert_eq!(node.stats().authenticated, 0);
}

#[tokio::test]
async fn expired_client_certificate_is_rejected() {
    let ca = Ca::generate("swarm").unwrap();
    let node = start_node(&ca, loopback()).await;
    let expired = identity(&ca.issue_client("laptop", -1).unwrap());

    assert!(connect(&target(&node), Some(&expired), &roots(&ca), &link_options())
        .await
        .is_err());
    wait_for_rejection(&node).await;
    assert_eq!(node.stats().authenticated, 0);
}

#[tokio::test]
async fn client_rejects_node_from_another_ca() {
    let ca = Ca::generate("swarm").unwrap();
    let impostor_ca = Ca::generate("swarm").unwrap();
    let impostor = start_node(&impostor_ca, loopback()).await;
    let client = identity(&ca.issue_client("laptop", 1).unwrap());

    let err = connect(&target(&impostor), Some(&client), &roots(&ca), &link_options())
        .await
        .err()
        .expect("must refuse");
    assert!(matches!(err, Error::Connection(_)), "{err}");
    assert_eq!(impostor.stats().authenticated, 0);
}

#[tokio::test]
async fn client_rejects_node_with_a_different_identity() {
    let ca = Ca::generate("swarm").unwrap();
    let node = start_node(&ca, loopback()).await;
    let client = identity(&ca.issue_client("laptop", 1).unwrap());

    // Same CA, right address, but we expected a different node there.
    let wrong = NodeTarget {
        name: "node-b".into(),
        addr: node.local_addr().to_string(),
    };
    assert!(connect(&wrong, Some(&client), &roots(&ca), &link_options())
        .await
        .is_err());
    assert_eq!(node.stats().authenticated, 0);
}

#[tokio::test]
async fn protocol_version_mismatch_is_refused() {
    let ca = Ca::generate("swarm").unwrap();
    let node = start_node(&ca, loopback()).await;
    let client = identity(&ca.issue_client("laptop", 1).unwrap());

    let endpoint =
        swarmux_proto::transport::client_endpoint(node.local_addr(), Some(&client), &roots(&ca), &fast_tuning())
            .unwrap();
    let conn = endpoint.connect(node.local_addr(), NODE).unwrap().await.unwrap();
    let (mut send, mut recv) = conn.open_bi().await.unwrap();
    let hello = ClientMsg::Hello {
        protocol_version: PROTOCOL_VERSION + 1,
        client_name: "future".into(),
    };
    write_frame(&mut send, &hello).await.unwrap();

    let reply = timeout(WAIT, read_frame::<_, NodeMsg>(&mut recv))
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(
            reply,
            Some(NodeMsg::Error {
                code: swarmux_proto::ErrorCode::VersionMismatch,
                ..
            })
        ),
        "{reply:?}"
    );
    timeout(WAIT, conn.closed())
        .await
        .expect("node should close the connection");
}

#[tokio::test]
async fn supervisor_reports_heartbeats_and_rtt() {
    let ca = Ca::generate("swarm").unwrap();
    let node = start_node(&ca, loopback()).await;
    let client = Arc::new(identity(&ca.issue_client("laptop", 1).unwrap()));

    let opts = SupervisorOptions {
        link: link_options(),
        ping_interval: Duration::from_millis(100),
        ..Default::default()
    };
    let (handle, mut events) = supervise(target(&node), client, roots(&ca), opts);

    assert_eq!(
        next_event(&mut events).await,
        NodeEvent::Connected {
            boot_id: node.boot_id(),
            rebooted: false
        }
    );
    assert_eq!(
        handle.state(),
        LinkState::Online {
            boot_id: node.boot_id()
        }
    );
    wait_for(&mut events, |e| {
        matches!(e, NodeEvent::Message(NodeMsg::Heartbeat { .. })).then_some(())
    })
    .await;
    let rtt = wait_for(&mut events, |e| if let NodeEvent::Rtt(d) = e { Some(d) } else { None }).await;
    assert!(rtt < Duration::from_secs(1), "{rtt:?}");

    handle.send(ClientMsg::ListSessions { req: ReqId(1) }).unwrap();
    wait_for(&mut events, |e| {
        matches!(e, NodeEvent::Message(NodeMsg::Sessions { req: ReqId(1), .. })).then_some(())
    })
    .await;
}

#[tokio::test]
async fn supervisor_reconnects_after_the_node_restarts() {
    let ca = Ca::generate("swarm").unwrap();
    let first = start_node(&ca, loopback()).await;
    let addr = first.local_addr();
    let client = Arc::new(identity(&ca.issue_client("laptop", 1).unwrap()));

    let opts = SupervisorOptions {
        link: link_options(),
        backoff_base: Duration::from_millis(50),
        backoff_max: Duration::from_millis(400),
        ping_interval: Duration::from_millis(100),
        liveness_timeout: Duration::from_secs(1),
    };
    let (handle, mut events) = supervise(target(&first), client, roots(&ca), opts);
    assert_eq!(
        next_event(&mut events).await,
        NodeEvent::Connected {
            boot_id: first.boot_id(),
            rebooted: false
        }
    );

    let first_boot = first.boot_id();
    first.shutdown().await;
    drop(first);
    wait_for(&mut events, |e| {
        matches!(e, NodeEvent::Disconnected { .. }).then_some(())
    })
    .await;
    assert!(!handle.state().is_online());
    // Input must not be accepted, let alone queued, while the node is away.
    assert_eq!(handle.send(ClientMsg::Ping { nonce: 1 }), Err(SendError::Offline));

    // Stay down long enough for several failed redials.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!handle.state().is_online());

    let second = start_node(&ca, addr).await;
    assert_ne!(second.boot_id(), first_boot);
    let connected = wait_for(&mut events, |e| matches!(e, NodeEvent::Connected { .. }).then_some(e)).await;
    assert_eq!(
        connected,
        NodeEvent::Connected {
            boot_id: second.boot_id(),
            rebooted: true
        }
    );
    assert!(handle.state().is_online());
}

/// A node that goes silent without closing the connection (frozen host, dead
/// path) is detected by the missing heartbeats.
#[tokio::test]
async fn supervisor_detects_a_silent_node() {
    let ca = Ca::generate("swarm").unwrap();
    let node = start_node(&ca, loopback()).await;
    let client = Arc::new(identity(&ca.issue_client("laptop", 1).unwrap()));

    // Simulate silence by making the liveness window shorter than the node's
    // 100ms heartbeat, with pings effectively off.
    let opts = SupervisorOptions {
        link: link_options(),
        ping_interval: Duration::from_secs(60),
        liveness_timeout: Duration::from_millis(30),
        backoff_base: Duration::from_secs(60),
        backoff_max: Duration::from_secs(60),
    };
    let (handle, mut events) = supervise(target(&node), client, roots(&ca), opts);
    let reason = wait_for(&mut events, |e| {
        if let NodeEvent::Disconnected { reason } = e {
            Some(reason)
        } else {
            None
        }
    })
    .await;
    assert!(reason.contains("no heartbeat"), "{reason}");
    assert!(matches!(handle.state(), LinkState::Offline { .. }));
}
