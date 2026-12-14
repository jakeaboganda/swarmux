//! One authenticated connection to a node: dial, mTLS handshake, `Hello`/`Welcome`.

use std::{net::SocketAddr, time::Duration};

use swarmux_proto::{
    close,
    frame::{read_frame, write_frame},
    tls::{Identity, TrustAnchors},
    transport::{self, Tuning},
    BootId, ClientMsg, Error, NodeMsg, Result, PROTOCOL_VERSION,
};
use tokio::time::timeout;

/// Where a node lives and who it must prove to be.
#[derive(Clone, Debug)]
pub struct NodeTarget {
    /// The node id. Verified against the node's certificate as the TLS server name.
    pub name: String,
    /// `host:port`, resolved again on every connection attempt.
    pub addr: String,
}

#[derive(Clone, Debug)]
pub struct LinkOptions {
    /// Name this orchestrator announces in `Hello`. Informational; identity comes from the certificate.
    pub client_name: String,
    /// Budget for resolve + QUIC handshake + `Hello`/`Welcome`.
    pub connect_timeout: Duration,
    pub tuning: Tuning,
}

impl Default for LinkOptions {
    fn default() -> Self {
        LinkOptions {
            client_name: "swarmux".into(),
            connect_timeout: Duration::from_secs(8),
            tuning: Tuning::default(),
        }
    }
}

/// An established control channel to a node.
pub struct Link {
    pub boot_id: BootId,
    pub daemon_version: String,
    pub remote: SocketAddr,
    pub send: quinn::SendStream,
    pub recv: quinn::RecvStream,
    pub connection: quinn::Connection,
    /// Owns the UDP socket; must live as long as the connection.
    pub endpoint: quinn::Endpoint,
}

impl Link {
    /// Tell the node we are leaving on purpose.
    pub fn close(&self) {
        self.connection.close(close::CLIENT_GONE.into(), b"client closed");
    }
}

/// Dial `target` and complete the handshake, or fail within `opts.connect_timeout`.
///
/// Each call binds a fresh UDP socket, so a reconnect after the local network
/// changed never reuses a stale source address.
///
/// With `identity: None` no client certificate is offered; every node rejects that.
pub async fn connect(
    target: &NodeTarget,
    identity: Option<&Identity>,
    roots: &TrustAnchors,
    opts: &LinkOptions,
) -> Result<Link> {
    timeout(opts.connect_timeout, connect_inner(target, identity, roots, opts))
        .await
        .map_err(|_| Error::Timeout("connecting to node"))?
}

async fn connect_inner(
    target: &NodeTarget,
    identity: Option<&Identity>,
    roots: &TrustAnchors,
    opts: &LinkOptions,
) -> Result<Link> {
    let remote = tokio::net::lookup_host(&target.addr)
        .await?
        .next()
        .ok_or_else(|| Error::Protocol(format!("{} resolved to no addresses", target.addr)))?;
    let endpoint = transport::client_endpoint(remote, identity, roots, &opts.tuning)?;
    let connection = endpoint.connect(remote, &target.name)?.await?;

    let (mut send, mut recv) = connection.open_bi().await?;
    let hello = ClientMsg::Hello {
        protocol_version: PROTOCOL_VERSION,
        client_name: opts.client_name.clone(),
    };
    write_frame(&mut send, &hello).await?;

    // In TLS 1.3 the client finishes its side of the handshake before the node
    // has judged the client certificate, so a rejection surfaces here.
    let reply = match read_frame::<_, NodeMsg>(&mut recv).await {
        Ok(reply) => reply,
        Err(e) => {
            return Err(match connection.close_reason() {
                Some(reason) => Error::Connection(reason),
                None => e.into(),
            })
        }
    };
    match reply {
        Some(NodeMsg::Welcome {
            protocol_version,
            node_id,
            boot_id,
            daemon_version,
        }) => {
            if protocol_version != PROTOCOL_VERSION {
                return Err(Error::Protocol(format!(
                    "node speaks protocol {protocol_version}, we speak {PROTOCOL_VERSION}"
                )));
            }
            if node_id != target.name {
                return Err(Error::Protocol(format!(
                    "dialled node {:?} but it identifies as {node_id:?}",
                    target.name
                )));
            }
            Ok(Link {
                boot_id,
                daemon_version,
                remote,
                send,
                recv,
                connection,
                endpoint,
            })
        }
        Some(NodeMsg::Error { message, .. }) => Err(Error::Protocol(format!("node refused: {message}"))),
        Some(other) => Err(Error::Protocol(format!("expected Welcome, got {other:?}"))),
        None => Err(match connection.close_reason() {
            Some(reason) => Error::Connection(reason),
            None => Error::Protocol("node closed the control stream before Welcome".into()),
        }),
    }
}
