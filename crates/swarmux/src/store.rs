//! SQLite registry of the orchestrator's panes, so a restart can find its
//! sessions again and put them back where they were.

use std::path::Path;

use rusqlite::{params, Connection};
use swarmux_proto::SessionId;

/// One pane as remembered across restarts. Its position is its index in the
/// list given to [`Store::save_panes`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PaneRecord {
    pub node: String,
    pub session: SessionId,
    pub name: String,
    pub profile: String,
}

pub struct Store {
    conn: Connection,
}

impl Store {
    pub fn open(path: &Path) -> rusqlite::Result<Store> {
        let store = Store::init(Connection::open(path)?)?;
        // Session names and layout are nobody else's business. Best effort:
        // the containing directory is already private when we created it.
        let _ = std::fs::set_permissions(path, std::os::unix::fs::PermissionsExt::from_mode(0o600));
        Ok(store)
    }

    pub fn open_in_memory() -> rusqlite::Result<Store> {
        Store::init(Connection::open_in_memory()?)
    }

    fn init(conn: Connection) -> rusqlite::Result<Store> {
        // WAL keeps the registry intact if the orchestrator dies mid-write.
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS panes (
                 node     TEXT NOT NULL,
                 session  TEXT NOT NULL,
                 name     TEXT NOT NULL,
                 profile  TEXT NOT NULL,
                 position INTEGER NOT NULL,
                 PRIMARY KEY (node, session)
             );
             CREATE TABLE IF NOT EXISTS ui (
                 key   TEXT PRIMARY KEY,
                 value TEXT NOT NULL
             );",
        )?;
        Ok(Store { conn })
    }

    /// The remembered panes, in display order.
    pub fn panes(&self) -> rusqlite::Result<Vec<PaneRecord>> {
        let mut stmt = self
            .conn
            .prepare("SELECT node, session, name, profile FROM panes ORDER BY position")?;
        let rows = stmt.query_map([], |row| {
            let session: String = row.get(1)?;
            Ok((row.get(0)?, session, row.get(2)?, row.get(3)?))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (node, session, name, profile): (String, String, String, String) = row?;
            // An id we cannot parse is a record we cannot use; skip it.
            if let Ok(id) = u128::from_str_radix(&session, 16) {
                out.push(PaneRecord {
                    node,
                    session: SessionId(id),
                    name,
                    profile,
                });
            }
        }
        Ok(out)
    }

    /// Replace the remembered panes with `panes`, atomically.
    pub fn save_panes(&mut self, panes: &[PaneRecord]) -> rusqlite::Result<()> {
        let tx = self.conn.transaction()?;
        tx.execute("DELETE FROM panes", [])?;
        for (position, p) in panes.iter().enumerate() {
            tx.execute(
                "INSERT INTO panes (node, session, name, profile, position) VALUES (?1, ?2, ?3, ?4, ?5)",
                params![p.node, p.session.to_string(), p.name, p.profile, position as i64],
            )?;
        }
        tx.commit()
    }

    pub fn ui(&self, key: &str) -> rusqlite::Result<Option<String>> {
        let mut stmt = self.conn.prepare("SELECT value FROM ui WHERE key = ?1")?;
        let mut rows = stmt.query([key])?;
        rows.next()?.map(|row| row.get(0)).transpose()
    }

    pub fn set_ui(&self, key: &str, value: &str) -> rusqlite::Result<()> {
        self.conn.execute(
            "INSERT INTO ui (key, value) VALUES (?1, ?2) ON CONFLICT(key) DO UPDATE SET value = ?2",
            params![key, value],
        )?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pane(node: &str, id: u128) -> PaneRecord {
        PaneRecord {
            node: node.into(),
            session: SessionId(id),
            name: format!("s{id}"),
            profile: "shell".into(),
        }
    }

    #[test]
    fn panes_and_ui_state_survive_reopening_in_order() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("swarmux.db");
        let wanted = vec![pane("b", u128::MAX), pane("a", 7), pane("b", 1)];
        {
            let mut store = Store::open(&path).unwrap();
            store.save_panes(&[pane("zz", 9)]).unwrap();
            store.save_panes(&wanted).unwrap();
            store.set_ui("focus", "1").unwrap();
            store.set_ui("focus", "2").unwrap();
        }
        let store = Store::open(&path).unwrap();
        assert_eq!(store.panes().unwrap(), wanted);
        assert_eq!(store.ui("focus").unwrap().as_deref(), Some("2"));
        assert_eq!(store.ui("missing").unwrap(), None);
    }
}
