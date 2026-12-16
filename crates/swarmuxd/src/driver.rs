//! Execution drivers: turn a [`SpawnSpec`] into the command run in the PTY.

use portable_pty::CommandBuilder;
use swarmux_proto::{DriverSpec, SpawnSpec};

/// Builds the process a session runs. The PTY, logging and state tracking are
/// the same whichever driver launched it.
pub trait Driver: Send + Sync {
    fn command(&self, spec: &SpawnSpec) -> Result<CommandBuilder, String>;
}

/// Runs the command directly on the node.
pub struct NativeDriver;

impl Driver for NativeDriver {
    fn command(&self, spec: &SpawnSpec) -> Result<CommandBuilder, String> {
        if spec.argv.is_empty() || spec.argv[0].is_empty() {
            return Err("empty command".into());
        }
        let mut cmd = CommandBuilder::from_argv(spec.argv.iter().map(Into::into).collect());
        if let Some(cwd) = &spec.cwd {
            cmd.cwd(cwd);
        }
        // The daemon usually has no terminal of its own to inherit this from.
        cmd.env("TERM", "xterm-256color");
        for var in &spec.env {
            cmd.env(&var.name, var.value.expose());
        }
        Ok(cmd)
    }
}

/// The driver for `spec`, or why this node cannot provide it.
pub fn for_spec(spec: &DriverSpec) -> Result<Box<dyn Driver>, String> {
    match spec {
        DriverSpec::Native => Ok(Box::new(NativeDriver)),
        DriverSpec::Docker { .. } | DriverSpec::Devcontainer { .. } => {
            Err("container drivers are not implemented on this node yet".into())
        }
    }
}
