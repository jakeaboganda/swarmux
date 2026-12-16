//! Append-only audit log of everything a human made the orchestrator do.
//!
//! One JSON object per line: `ts` (UTC, RFC 3339), `operator`, `action`,
//! `node`, `session`, plus action-specific fields.

use std::{
    fs::{File, OpenOptions},
    io::Write,
    os::unix::fs::OpenOptionsExt,
    path::Path,
};

use serde_json::{json, Map, Value};
use swarmux_proto::SessionId;
use time::{format_description::well_known::Rfc3339, OffsetDateTime};

pub struct Audit {
    file: File,
    operator: String,
}

impl Audit {
    /// Open (or create, private to this user) the log at `path`.
    pub fn open(path: &Path, operator: &str) -> std::io::Result<Audit> {
        let file = OpenOptions::new().create(true).append(true).mode(0o600).open(path)?;
        Ok(Audit {
            file,
            operator: operator.to_owned(),
        })
    }

    /// Append one entry. `detail` must be a JSON object; its fields are
    /// merged into the entry.
    pub fn record(
        &mut self,
        action: &str,
        node: &str,
        session: Option<SessionId>,
        detail: Value,
    ) -> std::io::Result<()> {
        let ts = OffsetDateTime::now_utc().format(&Rfc3339).unwrap_or_default();
        let mut entry = Map::new();
        entry.insert("ts".into(), json!(ts));
        entry.insert("operator".into(), json!(self.operator));
        entry.insert("action".into(), json!(action));
        entry.insert("node".into(), json!(node));
        entry.insert("session".into(), json!(session.map(|s| s.to_string())));
        if let Value::Object(fields) = detail {
            entry.extend(fields);
        }
        let mut line = Value::Object(entry).to_string();
        line.push('\n');
        // One write per entry, so concurrent orchestrators never interleave lines.
        self.file.write_all(line.as_bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entries_are_appended_as_json_lines() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit.log");
        {
            let mut audit = Audit::open(&path, "laptop").unwrap();
            audit
                .record("spawn", "node-a", Some(SessionId(0xab)), json!({"profile": "claude"}))
                .unwrap();
        }
        let mut audit = Audit::open(&path, "laptop").unwrap();
        audit.record("kill", "node-b", None, json!({})).unwrap();

        let text = std::fs::read_to_string(&path).unwrap();
        let lines: Vec<Value> = text.lines().map(|l| serde_json::from_str(l).unwrap()).collect();
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0]["action"], "spawn");
        assert_eq!(lines[0]["node"], "node-a");
        assert_eq!(lines[0]["session"], "000000000000000000000000000000ab");
        assert_eq!(lines[0]["profile"], "claude");
        assert_eq!(lines[0]["operator"], "laptop");
        assert!(lines[0]["ts"].as_str().unwrap().ends_with('Z'));
        assert_eq!(lines[1]["session"], Value::Null);
    }
}
