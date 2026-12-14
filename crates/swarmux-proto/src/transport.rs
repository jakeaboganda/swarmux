//! QUIC endpoints built on the mTLS configs in [`crate::tls`].

use std::{net::SocketAddr, sync::Arc, time::Duration};

use quinn::{
    crypto::rustls::{QuicClientConfig, QuicServerConfig},
    Endpoint, IdleTimeout, TransportConfig, VarInt,
};
use rustls::pki_types::CertificateDer;

use crate::{
    tls::{self, Identity, TrustAnchors},
    Error, Result,
};

/// Keep-alive and idle-timeout settings shared by both ends.
#[derive(Clone, Debug)]
pub struct Tuning {
    /// How often an otherwise idle connection sends a keep-alive.
    pub keep_alive: Duration,
    /// Silence after which the connection is declared dead.
    pub idle_timeout: Duration,
}

impl Default for Tuning {
    fn default() -> Self {
        Tuning {
            keep_alive: Duration::from_secs(5),
            idle_timeout: Duration::from_secs(20),
        }
    }
}

impl Tuning {
    fn transport(&self, peer_bidi_streams: u32) -> Result<TransportConfig> {
        let mut t = TransportConfig::default();
        let idle = IdleTimeout::try_from(self.idle_timeout)
            .map_err(|_| Error::Protocol("idle timeout out of range".into()))?;
        t.max_idle_timeout(Some(idle));
        t.keep_alive_interval(Some(self.keep_alive));
        t.max_concurrent_bidi_streams(VarInt::from_u32(peer_bidi_streams));
        t.max_concurrent_uni_streams(VarInt::from_u32(0));
        Ok(t)
    }
}

/// Bind a node endpoint that accepts only mutually authenticated orchestrators.
pub fn server_endpoint(
    listen: SocketAddr,
    identity: &Identity,
    roots: &TrustAnchors,
    tuning: &Tuning,
) -> Result<Endpoint> {
    let crypto =
        QuicServerConfig::try_from(tls::server_config(identity, roots)?).map_err(|e| Error::Tls(e.to_string()))?;
    let mut cfg = quinn::ServerConfig::with_crypto(Arc::new(crypto));
    // The orchestrator opens one control stream; leave a little headroom.
    cfg.transport_config(Arc::new(tuning.transport(4)?));
    Ok(Endpoint::server(cfg, listen)?)
}

/// Create an orchestrator endpoint suitable for dialling `remote`.
///
/// The node is not allowed to open any stream towards the orchestrator.
pub fn client_endpoint(
    remote: SocketAddr,
    identity: Option<&Identity>,
    roots: &TrustAnchors,
    tuning: &Tuning,
) -> Result<Endpoint> {
    let crypto =
        QuicClientConfig::try_from(tls::client_config(identity, roots)?).map_err(|e| Error::Tls(e.to_string()))?;
    let mut cfg = quinn::ClientConfig::new(Arc::new(crypto));
    cfg.transport_config(Arc::new(tuning.transport(0)?));
    let bind: SocketAddr = if remote.is_ipv6() { "[::]:0" } else { "0.0.0.0:0" }.parse().unwrap();
    let mut endpoint = Endpoint::client(bind)?;
    endpoint.set_default_client_config(cfg);
    Ok(endpoint)
}

/// SHA-256 fingerprint of the certificate the peer authenticated with.
pub fn peer_fingerprint(conn: &quinn::Connection) -> Option<String> {
    let certs = conn.peer_identity()?.downcast::<Vec<CertificateDer<'static>>>().ok()?;
    certs.first().map(tls::fingerprint)
}
