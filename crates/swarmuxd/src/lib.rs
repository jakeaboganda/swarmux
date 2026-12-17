//! The Swarmux node daemon: owns PTY sessions and serves them to mutually
//! authenticated orchestrators over QUIC.

pub mod bootstrap;
pub mod detect;
pub mod driver;
pub mod ring;
pub mod server;
pub mod session;
pub mod sessions;
pub mod wal;

pub use driver::DriverOptions;
pub use server::{Node, NodeOptions, StatsSnapshot};
pub use session::SessionOptions;
