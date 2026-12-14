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
}
