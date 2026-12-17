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
    /// This orchestrator's certificate, key and CA, for nodes provisioned by
    /// hand. Not needed when every node is set up over SSH.
    pub cert: Option<PathBuf>,
    pub key: Option<PathBuf>,
    pub ca: Option<PathBuf>,
    /// The SSH client used for nodes with `ssh = ...`.
    #[serde(default = "default_ssh")]
    pub ssh_bin: String,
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

fn default_ssh() -> String {
    "ssh".into()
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
    /// Set the node up over SSH: `user@host`, or a host alias from your SSH
    /// config. The daemon is started there with certificates that swarmux
    /// generates, so nothing is provisioned by hand.
    pub ssh: Option<String>,
    /// With `ssh`: extra arguments for the SSH client, e.g. `["-p", "2222"]`.
    #[serde(default)]
    pub ssh_args: Vec<String>,
    /// With `ssh`: the daemon binary on the node. Default `swarmuxd`.
    pub remote_bin: Option<String>,
    /// With `ssh`: the address the daemon listens on. Default: every
    /// interface, on the port in `addr`.
    pub listen: Option<String>,
    /// With `ssh`: the daemon's data directory on the node.
    /// Default `~/.local/state/swarmuxd`.
    pub data_dir: Option<String>,
}

impl NodeConfig {
    /// Where the bootstrapped daemon should listen.
    pub fn listen_addr(&self) -> String {
        self.listen.clone().unwrap_or_else(|| {
            let port = self.addr.rsplit_once(':').map_or("7422", |(_, port)| port);
            format!("0.0.0.0:{port}")
        })
    }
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
    /// Run inside this already-running Docker container on the node.
    pub container: Option<String>,
    /// With `container`: the user to run as inside it.
    pub user: Option<String>,
    /// Run inside the devcontainer for this workspace folder on the node.
    pub devcontainer: Option<String>,
    /// How to tell what the agent is doing. Without this section, a profile
    /// named after a built-in preset uses that preset.
    pub detect: Option<Detect>,
}

/// Rules for classifying an agent from its screen, evaluated on the node.
/// Patterns are regular expressions matched per line.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Detect {
    /// Start from a built-in rule set: one of [`PRESETS`], or `"none"`.
    pub preset: Option<String>,
    /// Near the bottom of the screen: the agent needs a human.
    #[serde(default)]
    pub waiting: Vec<String>,
    /// Anywhere on screen: the agent is working, whatever else is visible.
    #[serde(default)]
    pub running: Vec<String>,
    /// Near the bottom of the screen: the agent has failed.
    #[serde(default)]
    pub error: Vec<String>,
    /// Treat this many milliseconds without output as waiting. 0 disables.
    pub idle_ms: Option<u32>,
}

/// Names of the built-in rule sets.
pub const PRESETS: &[&str] = &["claude", "pi", "aider", "codex", "gemini", "generic"];

/// Confirmation prompts common to most command-line tools.
const GENERIC_WAITING: &[&str] = &[
    r"(?i)\(y/n\)\s*:?\s*$",
    r"(?i)\[y/n\]\s*:?\s*$",
    r"(?i)\(yes/no\)\s*:?\s*$",
    r"(?i)press enter to continue",
];

/// A built-in rule set. These are starting points written from each tool's
/// usual prompts, not guarantees: agents change their wording between
/// releases, so check them against the version you run and override in
/// `[profile.<name>.detect]` where they miss.
fn preset(name: &str) -> Option<DetectionRules> {
    let (waiting, running, idle_ms): (&[&str], &[&str], u32) = match name {
        "claude" => (
            &[r"Do you want to .*\?", r"Would you like to proceed", r"❯\s*1\.\s*Yes"],
            &[r"esc to interrupt"],
            4000,
        ),
        "codex" => (
            &[r"(?i)allow .*\?\s*$", r"(?i)approve .*\?\s*$"],
            &[r"(?i)esc to interrupt"],
            4000,
        ),
        "gemini" => (
            &[r"Allow execution", r"Apply this change\?"],
            &[r"(?i)esc to cancel"],
            4000,
        ),
        "aider" => (&[r"\(Y\)es/\(N\)o.*:\s*$", r"^>\s*$"], &[], 4000),
        "pi" => (&[], &[], 4000),
        "generic" => (&[], &[], 0),
        _ => return None,
    };
    let own = |patterns: &[&str]| patterns.iter().map(|p| (*p).to_owned()).collect::<Vec<_>>();
    let mut waiting_patterns = own(waiting);
    waiting_patterns.extend(own(GENERIC_WAITING));
    Some(DetectionRules {
        waiting_patterns,
        running_patterns: own(running),
        error_patterns: Vec::new(),
        idle_waiting_ms: (idle_ms > 0).then_some(idle_ms),
    })
}

impl Profile {
    /// The state rules sent to the node for a profile called `name`.
    pub fn rules(&self, name: &str) -> Result<DetectionRules, String> {
        let base =
            match self.detect.as_ref().map(|d| d.preset.as_deref()) {
                // No section at all: a well-known profile name implies its preset.
                None => preset(name),
                Some(None) => None,
                Some(Some("none")) => None,
                Some(Some(chosen)) => Some(preset(chosen).ok_or_else(|| {
                    format!("unknown detect preset {chosen:?}; choose one of {PRESETS:?} or \"none\"")
                })?),
            };
        let mut rules = base.unwrap_or_default();
        if let Some(d) = &self.detect {
            rules.waiting_patterns.extend(d.waiting.iter().cloned());
            rules.running_patterns.extend(d.running.iter().cloned());
            rules.error_patterns.extend(d.error.iter().cloned());
            if let Some(ms) = d.idle_ms {
                rules.idle_waiting_ms = (ms > 0).then_some(ms);
            }
        }
        for (kind, patterns) in [
            ("waiting", &rules.waiting_patterns),
            ("running", &rules.running_patterns),
            ("error", &rules.error_patterns),
        ] {
            for pattern in patterns {
                regex::Regex::new(pattern).map_err(|e| format!("bad {kind} pattern {pattern:?}: {e}"))?;
            }
        }
        Ok(rules)
    }

    /// Where the node should run this profile.
    pub fn driver(&self) -> Result<DriverSpec, String> {
        match (&self.container, &self.devcontainer, &self.user) {
            (Some(_), Some(_), _) => Err("set either container or devcontainer, not both".into()),
            (Some(container), None, user) => Ok(DriverSpec::Docker {
                container: container.clone(),
                user: user.clone(),
            }),
            (None, _, Some(_)) => Err("user only applies together with container".into()),
            (None, Some(folder), None) => Ok(DriverSpec::Devcontainer {
                workspace_folder: folder.clone(),
            }),
            (None, None, None) => Ok(DriverSpec::Native),
        }
    }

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
            driver: self.driver()?,
            argv: self.command.clone(),
            cwd: self.cwd.clone(),
            env,
            stdin_secret: None,
            rows,
            cols,
            rules: self.rules(profile)?,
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
        for p in [&mut o.cert, &mut o.key, &mut o.ca].into_iter().flatten() {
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
            let ssh_only = !node.ssh_args.is_empty()
                || node.remote_bin.is_some()
                || node.listen.is_some()
                || node.data_dir.is_some();
            if node.ssh.is_none() && ssh_only {
                return Err(format!(
                    "node {:?}: ssh_args, remote_bin, listen and data_dir only apply together with ssh",
                    node.name
                ));
            }
            // It becomes an argument of the SSH client; it must not look like an option.
            if node.ssh.as_ref().is_some_and(|t| t.is_empty() || t.starts_with('-')) {
                return Err(format!("node {:?}: ssh must be a host or user@host", node.name));
            }
        }
        let o = &cfg.orchestrator;
        if cfg.nodes.iter().any(|n| n.ssh.is_none()) && (o.cert.is_none() || o.key.is_none() || o.ca.is_none()) {
            return Err("[orchestrator] needs cert, key and ca unless every node has ssh = ...".into());
        }
        for (name, profile) in &cfg.profiles {
            if profile.command.first().is_none_or(|c| c.is_empty()) {
                return Err(format!("profile {name:?} has an empty command"));
            }
            // Surface mistakes when the file is read, not at the first spawn.
            profile.driver().map_err(|e| format!("profile {name:?}: {e}"))?;
            profile.rules(name).map_err(|e| format!("profile {name:?}: {e}"))?;
        }
        if cfg.profiles.is_empty() {
            cfg.profiles.insert(
                "shell".into(),
                Profile {
                    command: vec!["sh".into()],
                    cwd: None,
                    env: BTreeMap::new(),
                    env_from: Vec::new(),
                    container: None,
                    user: None,
                    devcontainer: None,
                    detect: None,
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

    fn with_profiles(profiles: &str) -> Result<Config, String> {
        Config::parse(&format!(
            "[orchestrator]\ncert='c'\nkey='k'\nca='a'\n[[node]]\nname='n'\naddr='h:1'\n{profiles}"
        ))
    }

    #[test]
    fn profiles_choose_a_driver() {
        let cfg = with_profiles(
            "[profile.a]\ncommand=['x']\n\
             [profile.b]\ncommand=['x']\ncontainer='dev'\nuser='vscode'\n\
             [profile.c]\ncommand=['x']\ndevcontainer='/home/dev/proj'\n",
        )
        .unwrap();
        assert_eq!(cfg.profiles["a"].driver().unwrap(), DriverSpec::Native);
        assert_eq!(
            cfg.profiles["b"].driver().unwrap(),
            DriverSpec::Docker {
                container: "dev".into(),
                user: Some("vscode".into())
            }
        );
        assert_eq!(
            cfg.profiles["c"].driver().unwrap(),
            DriverSpec::Devcontainer {
                workspace_folder: "/home/dev/proj".into()
            }
        );
        let spec = cfg.profiles["b"].spawn_spec("b", "s", (24, 80), |_| None).unwrap();
        assert!(matches!(spec.driver, DriverSpec::Docker { .. }));

        let both = with_profiles("[profile.x]\ncommand=['x']\ncontainer='a'\ndevcontainer='/b'\n").unwrap_err();
        assert!(both.contains("not both"), "{both}");
        let stray = with_profiles("[profile.x]\ncommand=['x']\nuser='root'\n").unwrap_err();
        assert!(stray.contains("user only applies"), "{stray}");
    }

    #[test]
    fn well_known_profile_names_get_their_preset_and_custom_ones_get_nothing() {
        let cfg = with_profiles("[profile.claude]\ncommand=['claude']\n[profile.mytool]\ncommand=['x']\n").unwrap();
        let claude = cfg.profiles["claude"].rules("claude").unwrap();
        assert!(claude.running_patterns.iter().any(|p| p.contains("esc to interrupt")));
        assert!(claude.waiting_patterns.len() > GENERIC_WAITING.len());
        assert!(claude.idle_waiting_ms.is_some());
        assert_eq!(
            cfg.profiles["mytool"].rules("mytool").unwrap(),
            DetectionRules::default()
        );
    }

    #[test]
    fn detect_section_extends_a_preset_or_stands_alone() {
        let cfg = with_profiles(
            "[profile.claude]\ncommand=['claude']\n[profile.claude.detect]\npreset='none'\n\
             [profile.custom]\ncommand=['x']\n\
             [profile.custom.detect]\npreset='generic'\nwaiting=['^Continue\\?']\nerror=['FATAL']\nidle_ms=1500\n\
             [profile.own]\ncommand=['x']\n[profile.own.detect]\nwaiting=['^\\$ $']\n\
             [profile.quiet]\ncommand=['pi']\n[profile.quiet.detect]\npreset='pi'\nidle_ms=0\n",
        )
        .unwrap();
        assert_eq!(
            cfg.profiles["claude"].rules("claude").unwrap(),
            DetectionRules::default(),
            "preset can be switched off"
        );

        let custom = cfg.profiles["custom"].rules("custom").unwrap();
        assert_eq!(custom.waiting_patterns.len(), GENERIC_WAITING.len() + 1);
        assert_eq!(custom.error_patterns, ["FATAL"]);
        assert_eq!(custom.idle_waiting_ms, Some(1500));

        let own = cfg.profiles["own"].rules("own").unwrap();
        assert_eq!(
            own.waiting_patterns,
            [r"^\$ $"],
            "a section without a preset uses only what it lists"
        );
        assert_eq!(
            cfg.profiles["quiet"].rules("quiet").unwrap().idle_waiting_ms,
            None,
            "idle_ms = 0 disables"
        );
    }

    #[test]
    fn every_preset_compiles_and_bad_rules_are_caught_when_loading() {
        for name in PRESETS {
            let profile = with_profiles(&format!(
                "[profile.p]\ncommand=['x']\n[profile.p.detect]\npreset='{name}'\n"
            ));
            profile.unwrap().profiles["p"].rules("p").unwrap();
        }
        let bad = with_profiles("[profile.p]\ncommand=['x']\n[profile.p.detect]\nwaiting=['(unclosed']\n").unwrap_err();
        assert!(
            bad.contains("profile \"p\"") && bad.contains("bad waiting pattern"),
            "{bad}"
        );
        let unknown = with_profiles("[profile.p]\ncommand=['x']\n[profile.p.detect]\npreset='hal9000'\n").unwrap_err();
        assert!(unknown.contains("unknown detect preset"), "{unknown}");
    }

    #[test]
    fn the_shipped_example_config_is_valid() {
        let cfg = Config::parse(include_str!("../../../swarmux.example.toml")).unwrap();
        assert!(matches!(
            cfg.profiles["aider-in-container"].driver().unwrap(),
            DriverSpec::Docker { .. }
        ));
        assert!(!cfg.profiles["deploy-bot"]
            .rules("deploy-bot")
            .unwrap()
            .waiting_patterns
            .is_empty());
    }

    #[test]
    fn ssh_nodes_need_no_certificates_and_get_a_listen_address() {
        let cfg = Config::parse(
            "[orchestrator]\n[[node]]\nname='n'\naddr='gpu.example:7500'\nssh='dev@gpu.example'\nssh_args=['-p','2222']\n",
        )
        .unwrap();
        assert_eq!(cfg.nodes[0].listen_addr(), "0.0.0.0:7500");
        assert_eq!(cfg.orchestrator.ssh_bin, "ssh");

        let mixed = "[orchestrator]\n[[node]]\nname='n'\naddr='h:1'\nssh='h'\n[[node]]\nname='m'\naddr='h:2'\n";
        assert!(Config::parse(mixed).unwrap_err().contains("cert, key and ca"));
        let stray = "[orchestrator]\ncert='c'\nkey='k'\nca='a'\n[[node]]\nname='n'\naddr='h:1'\nlisten='0.0.0.0:1'\n";
        assert!(Config::parse(stray)
            .unwrap_err()
            .contains("only apply together with ssh"));
        let option = "[orchestrator]\n[[node]]\nname='n'\naddr='h:1'\nssh='-oProxyCommand=evil'\n";
        assert!(Config::parse(option).unwrap_err().contains("user@host"));
    }
}
