//! Ed25519 certificate authority for a swarm.
//!
//! One CA signs two kinds of leaf certificate, told apart by extended key usage:
//!
//! * node certificates (`serverAuth` only), whose DNS SAN is the node id;
//! * client certificates (`clientAuth` only) for orchestrators.
//!
//! Because the usages are disjoint, a stolen node certificate cannot be used to
//! connect to other nodes as an orchestrator.

use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    KeyUsagePurpose, PKCS_ED25519,
};
use time::{Duration, OffsetDateTime};

use crate::Result;

const CA_VALIDITY_DAYS: i64 = 3650;
pub const DEFAULT_LEAF_VALIDITY_DAYS: i64 = 365;

/// A certificate and its private key, both PEM.
#[derive(Clone)]
pub struct CertifiedKey {
    pub cert_pem: String,
    pub key_pem: String,
}

/// Everything a node daemon needs to serve one swarm: its own certificate
/// and key, and the CA its orchestrators must chain to. Sent to a node when
/// it is set up over SSH.
#[derive(Clone)]
pub struct NodeBundle {
    pub node: CertifiedKey,
    pub ca_pem: String,
}

impl NodeBundle {
    /// The bundle as PEM text: node certificate, CA certificate, node key.
    pub fn to_pem(&self) -> String {
        let mut out = String::new();
        for part in [&self.node.cert_pem, &self.ca_pem, &self.node.key_pem] {
            out.push_str(part.trim_end());
            out.push('\n');
        }
        out
    }

    /// Parse what [`NodeBundle::to_pem`] wrote.
    pub fn from_pem(text: &str) -> Result<NodeBundle> {
        let bad = |what: &str| crate::Error::Protocol(format!("certificate bundle: {what}"));
        let (mut certs, mut keys) = (Vec::new(), Vec::new());
        let mut block: Option<(bool, String)> = None;
        for line in text.lines() {
            if let Some(label) = line.strip_prefix("-----BEGIN ") {
                block = Some((label.contains("PRIVATE KEY"), String::new()));
            }
            let Some((is_key, body)) = block.as_mut() else { continue };
            body.push_str(line);
            body.push('\n');
            // A complete closing line, so a cut-off bundle is never accepted.
            if line.starts_with("-----END ") && line.ends_with("-----") {
                let (is_key, body) = (*is_key, std::mem::take(body));
                if is_key { &mut keys } else { &mut certs }.push(body);
                block = None;
            }
        }
        if block.is_some() {
            return Err(bad("ends in the middle of a block"));
        }
        let [cert_pem, ca_pem]: [String; 2] = certs
            .try_into()
            .map_err(|_| bad("expected a node certificate followed by a CA certificate"))?;
        let [key_pem]: [String; 1] = keys.try_into().map_err(|_| bad("expected exactly one private key"))?;
        Ok(NodeBundle {
            node: CertifiedKey { cert_pem, key_pem },
            ca_pem,
        })
    }
}

pub struct Ca {
    issuer: Issuer<'static, KeyPair>,
    cert_pem: String,
}

impl Ca {
    /// Create a new self-signed CA.
    pub fn generate(name: &str) -> Result<Ca> {
        let key = KeyPair::generate_for(&PKCS_ED25519)?;
        let mut params = CertificateParams::default();
        params.distinguished_name = common_name(name);
        // Path length 0: this CA signs leaves only, never other CAs.
        params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        set_validity(&mut params, CA_VALIDITY_DAYS);
        let cert_pem = params.self_signed(&key)?.pem();
        Ok(Ca {
            issuer: Issuer::new(params, key),
            cert_pem,
        })
    }

    /// Load a CA previously saved with [`Ca::cert_pem`] and [`Ca::key_pem`].
    pub fn from_pem(cert_pem: &str, key_pem: &str) -> Result<Ca> {
        let key = KeyPair::from_pem(key_pem)?;
        let issuer = Issuer::from_ca_cert_pem(cert_pem, key)?;
        Ok(Ca {
            issuer,
            cert_pem: cert_pem.to_owned(),
        })
    }

    pub fn cert_pem(&self) -> &str {
        &self.cert_pem
    }

    pub fn key_pem(&self) -> String {
        self.issuer.key().serialize_pem()
    }

    /// Issue a certificate for the node daemon known as `node_id`.
    ///
    /// Orchestrators verify the node id as the TLS server name, so it must be
    /// a valid DNS name (or an IP address).
    pub fn issue_node(&self, node_id: &str, validity_days: i64) -> Result<CertifiedKey> {
        self.issue(
            node_id,
            vec![node_id.to_owned()],
            ExtendedKeyUsagePurpose::ServerAuth,
            validity_days,
        )
    }

    /// Issue a certificate for an orchestrator.
    pub fn issue_client(&self, name: &str, validity_days: i64) -> Result<CertifiedKey> {
        self.issue(name, Vec::new(), ExtendedKeyUsagePurpose::ClientAuth, validity_days)
    }

    fn issue(
        &self,
        name: &str,
        sans: Vec<String>,
        usage: ExtendedKeyUsagePurpose,
        validity_days: i64,
    ) -> Result<CertifiedKey> {
        let key = KeyPair::generate_for(&PKCS_ED25519)?;
        let mut params = CertificateParams::new(sans)?;
        params.distinguished_name = common_name(name);
        params.is_ca = IsCa::ExplicitNoCa;
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        params.extended_key_usages = vec![usage];
        params.use_authority_key_identifier_extension = true;
        set_validity(&mut params, validity_days);
        let cert = params.signed_by(&key, &self.issuer)?;
        Ok(CertifiedKey {
            cert_pem: cert.pem(),
            key_pem: key.serialize_pem(),
        })
    }
}

fn common_name(name: &str) -> DistinguishedName {
    let mut dn = DistinguishedName::new();
    dn.push(DnType::CommonName, name);
    dn
}

fn set_validity(params: &mut CertificateParams, days: i64) {
    let now = OffsetDateTime::now_utc();
    // Backdated a day to tolerate clock skew between hosts.
    params.not_before = now - Duration::days(1);
    params.not_after = now + Duration::days(days);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reloaded_ca_issues_certs_the_original_trusts() {
        let ca = Ca::generate("swarm").unwrap();
        let reloaded = Ca::from_pem(ca.cert_pem(), &ca.key_pem()).unwrap();
        let node = reloaded.issue_node("node-a", 30).unwrap();
        let client = reloaded.issue_client("laptop", 30).unwrap();

        let roots = crate::tls::TrustAnchors::from_pem(ca.cert_pem()).unwrap();
        let node_id = crate::tls::Identity::from_pem(&node.cert_pem, &node.key_pem).unwrap();
        let client_id = crate::tls::Identity::from_pem(&client.cert_pem, &client.key_pem).unwrap();
        crate::tls::server_config(&node_id, &roots).unwrap();
        crate::tls::client_config(Some(&client_id), &roots).unwrap();
    }

    #[test]
    fn a_node_bundle_survives_the_trip_and_truncation_is_caught() {
        let ca = Ca::generate("swarm").unwrap();
        let bundle = NodeBundle {
            node: ca.issue_node("node-a", 30).unwrap(),
            ca_pem: ca.cert_pem().to_owned(),
        };
        let text = bundle.to_pem();
        let back = NodeBundle::from_pem(&text).unwrap();
        assert_eq!(back.node.cert_pem.trim(), bundle.node.cert_pem.trim());
        assert_eq!(back.node.key_pem.trim(), bundle.node.key_pem.trim());
        assert_eq!(back.ca_pem.trim(), bundle.ca_pem.trim());
        crate::tls::Identity::from_pem(&back.node.cert_pem, &back.node.key_pem).unwrap();

        assert!(NodeBundle::from_pem(&text[..text.len() / 2]).is_err());
        assert!(NodeBundle::from_pem(&text[..text.len() - 10]).is_err());
        assert!(NodeBundle::from_pem("").is_err());
    }
}
