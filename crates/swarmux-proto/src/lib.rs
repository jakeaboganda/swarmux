//! Shared wire protocol and secure transport for Swarmux.
//!
//! * [`msg`]: the messages exchanged between the orchestrator (`swarmux`) and
//!   a node daemon (`swarmuxd`), plus ids, sequence numbers and state enums.
//! * [`frame`]: length-prefixed `postcard` framing over any byte stream.
//! * [`pki`]: Ed25519 CA and leaf certificate issuance.
//! * [`tls`] / [`transport`]: mTLS-only QUIC endpoints.
//!
//! The protocol is asymmetric by construction: a node only ever decodes
//! [`msg::ClientMsg`] and only ever encodes [`msg::NodeMsg`], so it has no way
//! to express a spawn, kill or stdin request towards the orchestrator.

pub mod frame;
pub mod msg;
pub mod pki;
pub mod tls;
pub mod transport;

pub use msg::*;

/// Errors from the TLS, PKI and transport layers.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("tls: {0}")]
    Tls(String),
    #[error("pki: {0}")]
    Pki(String),
    #[error("frame: {0}")]
    Frame(#[from] frame::FrameError),
    #[error("connect: {0}")]
    Connect(#[from] quinn::ConnectError),
    #[error("connection: {0}")]
    Connection(#[from] quinn::ConnectionError),
    #[error("protocol: {0}")]
    Protocol(String),
    #[error("timed out: {0}")]
    Timeout(&'static str),
}

impl From<rustls::Error> for Error {
    fn from(e: rustls::Error) -> Self {
        Error::Tls(e.to_string())
    }
}

impl From<rcgen::Error> for Error {
    fn from(e: rcgen::Error) -> Self {
        Error::Pki(e.to_string())
    }
}

pub type Result<T, E = Error> = std::result::Result<T, E>;
