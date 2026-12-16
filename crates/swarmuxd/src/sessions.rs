//! The set of sessions a daemon owns, including those found on disk at startup.

use std::{
    collections::HashMap,
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard},
};

use swarmux_proto::{NodeMsg, SessionId, SessionInfo, SpawnSpec};
use tokio::sync::broadcast;
use tracing::{info, warn};

use crate::session::{Session, SessionOptions};

pub struct Sessions {
    root: PathBuf,
    opts: SessionOptions,
    map: Mutex<HashMap<SessionId, Arc<Session>>>,
    events: broadcast::Sender<NodeMsg>,
}

impl Sessions {
    /// Open `data_dir`, creating it private to this user, and load every
    /// session a previous daemon process left there.
    pub fn open(data_dir: &Path, opts: SessionOptions) -> std::io::Result<Sessions> {
        let root = data_dir.join("sessions");
        // Output logs can hold anything an agent printed.
        std::fs::DirBuilder::new().recursive(true).mode(0o700).create(&root)?;

        let mut map = HashMap::new();
        for entry in std::fs::read_dir(&root)? {
            let dir = entry?.path();
            if !dir.is_dir() {
                continue;
            }
            match Session::recover(dir.clone(), &opts) {
                Ok(session) => {
                    let found = session.info();
                    info!(session = %found.id, name = %found.name, status = ?found.status, "recovered session record");
                    map.insert(session.id(), session);
                }
                Err(e) => warn!(dir = %dir.display(), error = %e, "ignoring unreadable session directory"),
            }
        }
        Ok(Sessions {
            root,
            opts,
            map: Mutex::new(map),
            events: broadcast::channel(256).0,
        })
    }

    fn map(&self) -> MutexGuard<'_, HashMap<SessionId, Arc<Session>>> {
        self.map.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn spawn(&self, spec: SpawnSpec) -> Result<SessionInfo, String> {
        let id = SessionId(u128::from(fastrand::u64(..)) << 64 | u128::from(fastrand::u64(..)));
        let session = Session::spawn(
            id,
            spec,
            self.root.join(id.to_string()),
            &self.opts,
            self.events.clone(),
        )?;
        let info = session.info();
        self.map().insert(id, session);
        Ok(info)
    }

    pub fn get(&self, id: SessionId) -> Option<Arc<Session>> {
        self.map().get(&id).cloned()
    }

    /// Every known session, oldest first.
    pub fn list(&self) -> Vec<SessionInfo> {
        let mut all: Vec<SessionInfo> = self.map().values().map(|s| s.info()).collect();
        all.sort_by_key(|s| (s.created_at_unix_ms, s.id));
        all
    }

    pub fn live_count(&self) -> u32 {
        self.map().values().filter(|s| s.is_live()).count() as u32
    }

    /// Drop a finished session and delete its record and output log.
    pub fn forget(&self, id: SessionId) -> Result<(), String> {
        let mut map = self.map();
        match map.get(&id) {
            None => return Err("no such session".into()),
            Some(s) if s.is_live() => return Err("session is still running; kill it first".into()),
            Some(_) => {}
        }
        if let Some(session) = map.remove(&id) {
            if let Err(e) = std::fs::remove_dir_all(session.dir()) {
                warn!(session = %id, error = %e, "could not delete session directory");
            }
        }
        Ok(())
    }

    /// State changes of every session, for forwarding to connected orchestrators.
    pub fn subscribe(&self) -> broadcast::Receiver<NodeMsg> {
        self.events.subscribe()
    }
}
