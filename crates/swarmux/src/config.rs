//! `swarmux.toml`: who this orchestrator is, which nodes it drives, and the
//! agent profiles it can launch.

use std::{
    collections::{BTreeMap, HashSet},
    path::{Path, PathBuf},
};

use serde::Deserialize;
use swarmux_proto::{DetectionRules, DriverSpec, EnvVar, Secret, SpawnSpec};

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub orchestrator: Orchestrator,
    #[serde(default, rename = "node")]
    pub nodes: Vec<NodeConfig>,
    #[serde(default, rename = "profile")]
    pub profiles: BTreeMap<String, Profile>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Orchestrator {
    /// Name announced to nodes and written to the audit log.
    #[serde(default = "default_name")]
    pub name: String,
    pub cert: PathBuf,
    pub key: PathBuf,
    pub ca: PathBuf,
    /// Holds the session registry, audit log and debug log.
    /// Defaults to `$XDG_STATE_HOME/swarmux` or `~/.local/state/swarmux`.
    pub state_dir: Option<PathBuf>,
    #[serde(default)]
    pub offline_input: OfflineInput,
    #[serde(default)]
    pub audit_input: AuditInput,
}

fn default_name() -> String {
    "swarmux".into()
}

/// What happens to keystrokes aimed at a pane whose node is unreachable.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OfflineInput {
    /// Drop them. Nothing typed blind ever reaches an agent.
    #[default]
    Discard,
    /// Hold them and send them when the pane is streaming again.
    Queue,
}

/// How much of what the human typed goes into the audit log.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AuditInput {
    /// When, where and how many bytes, but not the text: typed input can
    /// include passwords.
    #[default]
    Metadata,
    /// The text as well.
    Full,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeConfig {
    /// The node id; must match the node's certificate.
    pub name: String,
    /// `host:port`.
    pub addr: String,
}

/// How to launch one kind of agent.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Profile {
    pub command: Vec<String>,
    /// Working directory on the node.
    pub cwd: Option<String>,
    /// Variables set for the agent. Prefer `env_from` for secrets, so they
    /// stay out of this file.
    #[serde(default)]
    pub env: BTreeMap<String, Secret>,
    /// Variables copied from the orchestrator's own environment at spawn time.
    #[serde(default)]
    pub env_from: Vec<String>,
}

impl Profile {
    /// Build the spawn request for a session of this profile. `lookup`
    /// resolves `env_from` names, normally from the process environment.
    pub fn spawn_spec(
        &self,
        profile: &str,
        name: &str,
        (rows, cols): (u16, u16),
        lookup: impl Fn(&str) -> Option<String>,
    ) -> Result<SpawnSpec, String> {
        let mut env: Vec<EnvVar> = self
            .env
            .iter()
            .map(|(name, value)| EnvVar {
                name: name.clone(),
                value: value.clone(),
            })
            .collect();
        for var in &self.env_from {
            let value = lookup(var)
                .ok_or_else(|| format!("profile {profile:?} needs {var} from the environment, but it is not set"))?;
            env.push(EnvVar {
                name: var.clone(),
                value: Secret::new(value),
            });
        }
        Ok(SpawnSpec {
            name: name.to_owned(),
            profile: profile.to_owned(),
            driver: DriverSpec::Native,
            argv: self.command.clone(),
            cwd: self.cwd.clone(),
            env,
            stdin_secret: None,
            rows,
            cols,
            rules: DetectionRules::default(),
        })
    }
}

impl Config {
    pub fn load(path: &Path) -> Result<Config, String> {
        let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
        let mut cfg = Config::parse(&text).map_err(|e| format!("{}: {e}", path.display()))?;
        // Paths in the file are relative to the file.
        let base = path.parent().unwrap_or(Path::new("."));
        let o = &mut cfg.orchestrator;
        for p in [&mut o.cert, &mut o.key, &mut o.ca] {
            *p = base.join(&*p);
        }
        o.state_dir = o.state_dir.take().map(|p| base.join(p));
        Ok(cfg)
    }

    pub fn parse(text: &str) -> Result<Config, String> {
        let mut cfg: Config = toml::from_str(text).map_err(|e| e.to_string())?;
        if cfg.nodes.is_empty() {
            return Err("no [[node]] entries: there is nothing to connect to".into());
        }
        let mut seen = HashSet::new();
        for node in &cfg.nodes {
            if node.name.is_empty() || node.addr.is_empty() {
                return Err("every [[node]] needs a name and an addr".into());
            }
            if !seen.insert(&node.name) {
                return Err(format!("node {:?} is listed twice", node.name));
            }
        }
        for (name, profile) in &cfg.profiles {
            if profile.command.first().is_none_or(|c| c.is_empty()) {
                return Err(format!("profile {name:?} has an empty command"));
            }
        }
        if cfg.profiles.is_empty() {
            cfg.profiles.insert(
                "shell".into(),
                Profile {
                    command: vec!["sh".into()],
                    cwd: None,
                    env: BTreeMap::new(),
                    env_from: Vec::new(),
                },
            );
        }
        Ok(cfg)
    }

    pub fn state_dir(&self) -> Result<PathBuf, String> {
        if let Some(dir) = &self.orchestrator.state_dir {
            return Ok(dir.clone());
        }
        if let Some(xdg) = std::env::var_os("XDG_STATE_HOME").filter(|v| !v.is_empty()) {
            return Ok(PathBuf::from(xdg).join("swarmux"));
        }
        let home = std::env::var_os("HOME").ok_or("HOME is not set; set orchestrator.state_dir")?;
        Ok(PathBuf::from(home).join(".local/state/swarmux"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FULL: &str = r#"
        [orchestrator]
        name = "laptop"
        cert = "pki/laptop.pem"
        key = "pki/laptop.key"
        ca = "pki/ca.pem"
        offline_input = "queue"

        [[node]]
        name = "node-a"
        addr = "10.0.0.5:7422"

        [[node]]
        name = "node-b"
        addr = "gpu.example:7422"

        [profile.claude]
        command = ["claude", "--verbose"]
        cwd = "/work"
        env = { TERM_PROGRAM = "swarmux" }
        env_from = ["ANTHROPIC_API_KEY"]
    "#;

    #[test]
    fn parses_nodes_profiles_and_defaults() {
        let cfg = Config::parse(FULL).unwrap();
        assert_eq!(cfg.nodes.len(), 2);
        assert_eq!(cfg.nodes[1].addr, "gpu.example:7422");
        assert_eq!(cfg.orchestrator.offline_input, OfflineInput::Queue);
        assert_eq!(cfg.orchestrator.audit_input, AuditInput::Metadata);
        assert_eq!(cfg.profiles["claude"].command, ["claude", "--verbose"]);
    }

    #[test]
    fn a_shell_profile_exists_when_none_is_configured() {
        let cfg = Config::parse("[orchestrator]\ncert='c'\nkey='k'\nca='a'\n[[node]]\nname='n'\naddr='h:1'\n").unwrap();
        assert_eq!(cfg.orchestrator.offline_input, OfflineInput::Discard);
        assert_eq!(cfg.profiles["shell"].command, ["sh"]);
    }

    #[test]
    fn rejects_mistakes() {
        let base = "[orchestrator]\ncert='c'\nkey='k'\nca='a'\n";
        assert!(Config::parse(base).unwrap_err().contains("no [[node]]"));
        let dup = format!("{base}[[node]]\nname='n'\naddr='h:1'\n[[node]]\nname='n'\naddr='h:2'\n");
        assert!(Config::parse(&dup).unwrap_err().contains("twice"));
        let typo = format!("{base}offline_inptu='queue'\n[[node]]\nname='n'\naddr='h:1'\n");
        assert!(
            Config::parse(&typo).is_err(),
            "unknown keys are errors, not silently ignored"
        );
        let empty = format!("{base}[[node]]\nname='n'\naddr='h:1'\n[profile.x]\ncommand=[]\n");
        assert!(Config::parse(&empty).unwrap_err().contains("empty command"));
    }

    #[test]
    fn spawn_spec_takes_secrets_from_the_environment_and_never_prints_them() {
        let cfg = Config::parse(FULL).unwrap();
        let profile = &cfg.profiles["claude"];
        let spec = profile
            .spawn_spec("claude", "fix-bug", (30, 100), |k| {
                (k == "ANTHROPIC_API_KEY").then(|| "sk-hunter2".into())
            })
            .unwrap();
        assert_eq!((spec.rows, spec.cols), (30, 100));
        assert_eq!(spec.cwd.as_deref(), Some("/work"));
        let key = spec.env.iter().find(|v| v.name == "ANTHROPIC_API_KEY").unwrap();
        assert_eq!(key.value.expose(), "sk-hunter2");
        assert!(!format!("{spec:?}{profile:?}").contains("hunter2"));

        let err = profile.spawn_spec("claude", "x", (1, 1), |_| None).unwrap_err();
        assert!(err.contains("ANTHROPIC_API_KEY"), "{err}");
    }
}
