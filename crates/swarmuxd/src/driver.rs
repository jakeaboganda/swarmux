//! Execution drivers: turn a [`SpawnSpec`] into the command run in the PTY.
//!
//! Whichever driver launches it, the process runs in a PTY owned by the
//! daemon, so output capture, replay, state detection and exit codes work
//! the same for containers as for local commands.

use portable_pty::CommandBuilder;
use swarmux_proto::{DriverSpec, SpawnSpec};

/// The terminal type sessions are told they have. The daemon usually has no
/// terminal of its own to inherit one from.
const TERM: &str = "xterm-256color";

/// Programs the container drivers invoke; overridable for unusual installs.
#[derive(Clone, Debug)]
pub struct DriverOptions {
    pub docker_bin: String,
    pub devcontainer_bin: String,
}

impl Default for DriverOptions {
    fn default() -> Self {
        DriverOptions {
            docker_bin: "docker".into(),
            devcontainer_bin: "devcontainer".into(),
        }
    }
}

/// Builds the process a session runs.
pub trait Driver: Send + Sync {
    fn command(&self, spec: &SpawnSpec) -> Result<CommandBuilder, String>;
}

fn check_argv(spec: &SpawnSpec) -> Result<(), String> {
    if spec.argv.first().is_none_or(|a| a.is_empty()) {
        return Err("empty command".into());
    }
    Ok(())
}

/// Runs the command directly on the node.
pub struct NativeDriver;

impl Driver for NativeDriver {
    fn command(&self, spec: &SpawnSpec) -> Result<CommandBuilder, String> {
        check_argv(spec)?;
        let mut cmd = CommandBuilder::from_argv(spec.argv.iter().map(Into::into).collect());
        if let Some(cwd) = &spec.cwd {
            cmd.cwd(cwd);
        }
        cmd.env("TERM", TERM);
        for var in &spec.env {
            cmd.env(&var.name, var.value.expose());
        }
        Ok(cmd)
    }
}

/// Runs the command in an already-running container via `docker exec -it`.
pub struct DockerDriver {
    pub bin: String,
    pub container: String,
    pub user: Option<String>,
}

impl Driver for DockerDriver {
    fn command(&self, spec: &SpawnSpec) -> Result<CommandBuilder, String> {
        check_argv(spec)?;
        if self.container.is_empty() || self.container.starts_with('-') {
            return Err(format!("invalid container name {:?}", self.container));
        }
        let mut argv: Vec<String> = vec![self.bin.clone(), "exec".into(), "-it".into()];
        if let Some(user) = &self.user {
            argv.extend(["-u".into(), user.clone()]);
        }
        if let Some(cwd) = &spec.cwd {
            argv.extend(["-w".into(), cwd.clone()]);
        }
        let mut cmd_env = vec![("TERM", TERM)];
        cmd_env.extend(spec.env.iter().map(|v| (v.name.as_str(), v.value.expose())));
        // `-e NAME` with no value copies it from the docker client's own
        // environment, which keeps secrets off the command line where any
        // local user could read them.
        for (name, _) in &cmd_env {
            if name.is_empty() || name.contains('=') {
                return Err(format!("invalid environment variable name {name:?}"));
            }
            argv.extend(["-e".into(), (*name).to_owned()]);
        }
        argv.push(self.container.clone());
        argv.extend(spec.argv.iter().cloned());

        let mut cmd = CommandBuilder::from_argv(argv.into_iter().map(Into::into).collect());
        for (name, value) in cmd_env {
            cmd.env(name, value);
        }
        Ok(cmd)
    }
}

/// Runs the command in a devcontainer via `devcontainer exec`.
pub struct DevcontainerDriver {
    pub bin: String,
    pub workspace_folder: String,
}

impl Driver for DevcontainerDriver {
    fn command(&self, spec: &SpawnSpec) -> Result<CommandBuilder, String> {
        check_argv(spec)?;
        let mut argv: Vec<String> = vec![
            self.bin.clone(),
            "exec".into(),
            "--workspace-folder".into(),
            self.workspace_folder.clone(),
        ];
        // The devcontainer CLI only takes variables as NAME=VALUE arguments,
        // so unlike the other drivers their values are visible in the node's
        // process list while the session runs.
        argv.extend(["--remote-env".into(), format!("TERM={TERM}")]);
        for var in &spec.env {
            if var.name.is_empty() || var.name.contains('=') {
                return Err(format!("invalid environment variable name {:?}", var.name));
            }
            argv.extend(["--remote-env".into(), format!("{}={}", var.name, var.value.expose())]);
        }
        // There is no working-directory flag; change into it inside.
        if let Some(cwd) = &spec.cwd {
            argv.extend([
                "sh".into(),
                "-c".into(),
                "cd \"$1\" && shift && exec \"$@\"".into(),
                "sh".into(),
            ]);
            argv.push(cwd.clone());
        }
        argv.extend(spec.argv.iter().cloned());
        Ok(CommandBuilder::from_argv(argv.into_iter().map(Into::into).collect()))
    }
}

/// The driver for `spec`.
pub fn for_spec(spec: &DriverSpec, opts: &DriverOptions) -> Box<dyn Driver> {
    match spec {
        DriverSpec::Native => Box::new(NativeDriver),
        DriverSpec::Docker { container, user } => Box::new(DockerDriver {
            bin: opts.docker_bin.clone(),
            container: container.clone(),
            user: user.clone(),
        }),
        DriverSpec::Devcontainer { workspace_folder } => Box::new(DevcontainerDriver {
            bin: opts.devcontainer_bin.clone(),
            workspace_folder: workspace_folder.clone(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use swarmux_proto::{DetectionRules, EnvVar, Secret};

    use super::*;

    fn spec(driver: DriverSpec, cwd: Option<&str>) -> SpawnSpec {
        SpawnSpec {
            name: "t".into(),
            profile: "claude".into(),
            driver,
            argv: vec!["claude".into(), "--resume".into()],
            cwd: cwd.map(Into::into),
            env: vec![EnvVar {
                name: "API_KEY".into(),
                value: Secret::new("sk-hunter2"),
            }],
            stdin_secret: None,
            rows: 24,
            cols: 80,
            rules: DetectionRules::default(),
        }
    }

    fn argv(cmd: &CommandBuilder) -> Vec<String> {
        cmd.get_argv()
            .iter()
            .map(|a| a.to_string_lossy().into_owned())
            .collect()
    }

    fn build(spec: &SpawnSpec) -> CommandBuilder {
        for_spec(&spec.driver, &DriverOptions::default()).command(spec).unwrap()
    }

    #[test]
    fn native_runs_the_command_with_its_environment() {
        let cmd = build(&spec(DriverSpec::Native, Some("/work")));
        assert_eq!(argv(&cmd), ["claude", "--resume"]);
        assert_eq!(cmd.get_env("API_KEY").unwrap(), "sk-hunter2");
        assert_eq!(cmd.get_env("TERM").unwrap(), TERM);
        assert_eq!(cmd.get_cwd().unwrap(), "/work");
    }

    #[test]
    fn docker_passes_secrets_by_name_not_on_the_command_line() {
        let driver = DriverSpec::Docker {
            container: "dev".into(),
            user: Some("vscode".into()),
        };
        let cmd = build(&spec(driver, Some("/work")));
        assert_eq!(
            argv(&cmd),
            [
                "docker", "exec", "-it", "-u", "vscode", "-w", "/work", "-e", "TERM", "-e", "API_KEY", "dev", "claude",
                "--resume"
            ]
        );
        assert_eq!(
            cmd.get_env("API_KEY").unwrap(),
            "sk-hunter2",
            "the docker client forwards it from its own environment"
        );
        assert!(!argv(&cmd).join(" ").contains("hunter2"));
    }

    #[test]
    fn docker_rejects_a_container_name_that_would_parse_as_a_flag() {
        let s = spec(
            DriverSpec::Docker {
                container: "--privileged".into(),
                user: None,
            },
            None,
        );
        let err = for_spec(&s.driver, &DriverOptions::default())
            .command(&s)
            .err()
            .unwrap();
        assert!(err.contains("invalid container name"), "{err}");
    }

    #[test]
    fn devcontainer_execs_in_the_workspace_and_changes_directory_inside() {
        let driver = DriverSpec::Devcontainer {
            workspace_folder: "/home/dev/proj".into(),
        };
        assert_eq!(
            argv(&build(&spec(driver.clone(), None))),
            [
                "devcontainer",
                "exec",
                "--workspace-folder",
                "/home/dev/proj",
                "--remote-env",
                "TERM=xterm-256color",
                "--remote-env",
                "API_KEY=sk-hunter2",
                "claude",
                "--resume"
            ]
        );
        let with_cwd = argv(&build(&spec(driver, Some("/workspaces/proj/sub"))));
        assert_eq!(
            with_cwd[8..],
            [
                "sh",
                "-c",
                "cd \"$1\" && shift && exec \"$@\"",
                "sh",
                "/workspaces/proj/sub",
                "claude",
                "--resume"
            ]
        );
    }

    #[test]
    fn empty_commands_are_rejected_by_every_driver() {
        for driver in [
            DriverSpec::Native,
            DriverSpec::Docker {
                container: "c".into(),
                user: None,
            },
            DriverSpec::Devcontainer {
                workspace_folder: "/w".into(),
            },
        ] {
            let mut s = spec(driver, None);
            s.argv.clear();
            assert!(for_spec(&s.driver, &DriverOptions::default()).command(&s).is_err());
        }
    }

    #[test]
    fn binaries_are_configurable() {
        let opts = DriverOptions {
            docker_bin: "/opt/bin/podman".into(),
            devcontainer_bin: "dc".into(),
        };
        let s = spec(
            DriverSpec::Docker {
                container: "c".into(),
                user: None,
            },
            None,
        );
        assert_eq!(
            argv(&for_spec(&s.driver, &opts).command(&s).unwrap())[0],
            "/opt/bin/podman"
        );
    }
}
