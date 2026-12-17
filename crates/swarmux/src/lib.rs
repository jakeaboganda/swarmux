//! The Swarmux orchestrator: connects to node daemons and keeps the links alive.

pub mod audit;
pub mod backoff;
pub mod bootstrap;
pub mod config;
pub mod keys;
pub mod link;
pub mod store;
pub mod supervisor;
pub mod swarm;
pub mod tui;

pub use backoff::Backoff;
pub use link::{connect, Link, LinkOptions, NodeTarget};
pub use supervisor::{supervise, LinkState, NodeEvent, NodeHandle, SendError, SupervisorOptions};
