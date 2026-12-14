//! rustls configuration: TLS 1.3 only, mutual authentication mandatory.

use std::{path::Path, sync::Arc};

use rustls::{
    crypto::CryptoProvider,
    pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer},
    server::WebPkiClientVerifier,
    RootCertStore,
};
use sha2::{Digest, Sha256};

use crate::{msg::ALPN, Error, Result};

fn provider() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

/// A certificate chain and its private key.
pub struct Identity {
    certs: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
}

impl Identity {
    pub fn from_pem(cert_pem: &str, key_pem: &str) -> Result<Identity> {
        let certs = CertificateDer::pem_slice_iter(cert_pem.as_bytes())
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| Error::Tls(format!("certificate: {e}")))?;
        if certs.is_empty() {
            return Err(Error::Tls("no certificate found in PEM".into()));
        }
        let key =
            PrivateKeyDer::from_pem_slice(key_pem.as_bytes()).map_err(|e| Error::Tls(format!("private key: {e}")))?;
        Ok(Identity { certs, key })
    }

    pub fn from_files(cert: &Path, key: &Path) -> Result<Identity> {
        Identity::from_pem(&read(cert)?, &read(key)?)
    }

    /// SHA-256 fingerprint of the leaf certificate.
    pub fn fingerprint(&self) -> String {
        fingerprint(&self.certs[0])
    }
}

/// The CA certificates a peer's certificate must chain to.
#[derive(Clone)]
pub struct TrustAnchors(Arc<RootCertStore>);

impl TrustAnchors {
    pub fn from_pem(ca_pem: &str) -> Result<TrustAnchors> {
        let mut store = RootCertStore::empty();
        for cert in CertificateDer::pem_slice_iter(ca_pem.as_bytes()) {
            let cert = cert.map_err(|e| Error::Tls(format!("CA certificate: {e}")))?;
            store.add(cert)?;
        }
        if store.is_empty() {
            return Err(Error::Tls("no CA certificate found in PEM".into()));
        }
        Ok(TrustAnchors(Arc::new(store)))
    }

    pub fn from_file(path: &Path) -> Result<TrustAnchors> {
        TrustAnchors::from_pem(&read(path)?)
    }
}

fn read(path: &Path) -> Result<String> {
    std::fs::read_to_string(path)
        .map_err(|e| Error::Io(std::io::Error::new(e.kind(), format!("{}: {e}", path.display()))))
}

/// Lowercase hex SHA-256 of a DER certificate.
pub fn fingerprint(cert: &CertificateDer<'_>) -> String {
    Sha256::digest(cert.as_ref())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// Node-side config. A client that presents no certificate, or one that does
/// not chain to `roots` with the `clientAuth` usage, fails the handshake.
pub fn server_config(identity: &Identity, roots: &TrustAnchors) -> Result<rustls::ServerConfig> {
    let verifier = WebPkiClientVerifier::builder_with_provider(roots.0.clone(), provider())
        .build()
        .map_err(|e| Error::Tls(e.to_string()))?;
    let mut cfg = rustls::ServerConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .with_client_cert_verifier(verifier)
        .with_single_cert(identity.certs.clone(), identity.key.clone_key())?;
    cfg.alpn_protocols = vec![ALPN.to_vec()];
    Ok(cfg)
}

/// Orchestrator-side config. The node's certificate must chain to `roots`
/// and name the node id the orchestrator dialled.
///
/// `identity` is optional only so tests can show that nodes turn away
/// clients without one; no node accepts such a connection.
pub fn client_config(identity: Option<&Identity>, roots: &TrustAnchors) -> Result<rustls::ClientConfig> {
    let builder = rustls::ClientConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .with_root_certificates(roots.0.clone());
    let mut cfg = match identity {
        Some(id) => builder.with_client_auth_cert(id.certs.clone(), id.key.clone_key())?,
        None => builder.with_no_client_auth(),
    };
    cfg.alpn_protocols = vec![ALPN.to_vec()];
    Ok(cfg)
}
