//! One PTY session: the process, its terminal state, and its output history.
//!
//! A session belongs to the daemon, not to any connection. Orchestrators
//! attach and detach freely; the process only ends when it exits by itself or
//! is explicitly killed.

use std::{
    io::{Read, Write},
    num::NonZeroU16,
    os::fd::{AsFd, BorrowedFd, OwnedFd},
    path::{Path, PathBuf},
    sync::{
        mpsc::{sync_channel, SyncSender, TrySendError},
        Arc, Mutex, MutexGuard,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use portable_pty::{native_pty_system, ChildKiller, MasterPty, PtySize};
use rustix::termios::{tcgetattr, tcsetattr, LocalModes, OptionalActions};
use swarmux_proto::{AgentState, NodeMsg, Secret, Seq, SessionId, SessionInfo, SessionStatus, SpawnSpec};
use tokio::sync::{broadcast, watch};
use tracing::{info, warn};

use crate::{
    detect::Detector,
    driver::{self, DriverOptions},
    ring::Ring,
    wal::Wal,
};

const META: &str = "meta.bin";
const READ_CHUNK: usize = 8 * 1024;
/// Stdin writes queued for a child that is not reading before new ones are refused.
const STDIN_QUEUE: usize = 1024;
/// How long echo stays off after a spawn-time secret is written, so the
/// terminal has consumed it before echo returns.
const SECRET_ECHO_GUARD: Duration = Duration::from_millis(150);
/// How often a live session's agent state is re-evaluated.
const CLASSIFY_INTERVAL: Duration = Duration::from_millis(200);

#[derive(Clone, Debug)]
pub struct SessionOptions {
    /// Bytes of recent output kept in memory per session for replay.
    pub ring_capacity: usize,
    /// Size of one on-disk log segment; two are kept per session.
    pub wal_segment_bytes: u64,
    pub drivers: DriverOptions,
}

impl Default for SessionOptions {
    fn default() -> Self {
        SessionOptions {
            ring_capacity: 10 * 1024 * 1024,
            wal_segment_bytes: 16 * 1024 * 1024,
            drivers: DriverOptions::default(),
        }
    }
}

struct Core {
    info: SessionInfo,
    ring: Ring,
    parser: vt100::Parser,
    wal: Option<Wal>,
    /// When the process last wrote to its terminal.
    last_output: Instant,
}

/// Handles to a live process. Absent for sessions recovered from disk.
struct Io {
    master: Mutex<Box<dyn MasterPty + Send>>,
    stdin: SyncSender<Vec<u8>>,
    killer: Mutex<Box<dyn ChildKiller + Send + Sync>>,
}

pub struct Session {
    id: SessionId,
    dir: PathBuf,
    core: Mutex<Core>,
    /// Bumped on every new chunk and every status change.
    progress: watch::Sender<u64>,
    io: Option<Io>,
    /// The profile's state rules. Absent for sessions recovered from disk.
    detector: Option<Detector>,
}

/// What an attached client should be sent next.
pub enum Batch {
    /// The chunks following the client's cursor; empty if it is up to date.
    Chunks(Vec<(Seq, Arc<[u8]>)>),
    /// The cursor cannot be replayed from; this is the whole screen as of `seq`.
    Snapshot {
        seq: Seq,
        rows: u16,
        cols: u16,
        contents: Vec<u8>,
    },
}

fn size(rows: u16, cols: u16) -> Result<(NonZeroU16, NonZeroU16), String> {
    match (NonZeroU16::new(rows), NonZeroU16::new(cols)) {
        (Some(r), Some(c)) => Ok((r, c)),
        _ => Err(format!("invalid terminal size {rows}x{cols}")),
    }
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// Write the session record atomically. It never contains environment
/// variables or spawn-time secrets: [`SessionInfo`] has no field for them.
fn write_meta(dir: &Path, info: &SessionInfo) -> std::io::Result<()> {
    let bytes = postcard::to_stdvec(info).map_err(std::io::Error::other)?;
    let tmp = dir.join(format!("{META}.tmp"));
    std::fs::write(&tmp, bytes)?;
    std::fs::rename(tmp, dir.join(META))
}

fn set_echo(fd: BorrowedFd<'_>, on: bool) -> rustix::io::Result<()> {
    let mut termios = tcgetattr(fd)?;
    termios.local_modes.set(LocalModes::ECHO, on);
    tcsetattr(fd, OptionalActions::Now, &termios)
}

impl Session {
    /// Start `spec` in a new PTY and begin recording its output under `dir`.
    pub fn spawn(
        id: SessionId,
        spec: SpawnSpec,
        dir: PathBuf,
        opts: &SessionOptions,
        events: broadcast::Sender<NodeMsg>,
    ) -> Result<Arc<Session>, String> {
        let (rows, cols) = size(spec.rows, spec.cols)?;
        let cmd = driver::for_spec(&spec.driver, &opts.drivers).command(&spec)?;
        // Checked before anything is started: a profile with a broken rule
        // would otherwise run with no state detection at all.
        let detector = Detector::new(&spec.rules)?;

        let pair = native_pty_system()
            .openpty(PtySize {
                rows: spec.rows,
                cols: spec.cols,
                pixel_width: 0,
                pixel_height: 0,
            })
            .map_err(|e| format!("opening pty: {e}"))?;

        // A secret typed into a PTY is echoed back like any keystroke, which
        // would put it in the output log. Keep echo off until it is consumed.
        let echo_guard: Option<OwnedFd> = match (&spec.stdin_secret, pair.master.as_raw_fd()) {
            (None, _) => None,
            (Some(_), Some(raw)) => {
                // SAFETY: `raw` is the master's open descriptor and `pair.master` outlives this borrow.
                let fd = unsafe { BorrowedFd::borrow_raw(raw) };
                set_echo(fd, false).map_err(|e| format!("disabling echo for stdin secret: {e}"))?;
                Some(
                    fd.try_clone_to_owned()
                        .map_err(|e| format!("duplicating pty descriptor: {e}"))?,
                )
            }
            (Some(_), None) => return Err("this pty cannot hide a stdin secret from the output log".into()),
        };

        let mut reader = pair.master.try_clone_reader().map_err(|e| format!("pty reader: {e}"))?;
        let mut writer = pair.master.take_writer().map_err(|e| format!("pty writer: {e}"))?;

        std::fs::create_dir_all(&dir).map_err(|e| format!("creating {}: {e}", dir.display()))?;
        let wal = Wal::open(&dir, opts.wal_segment_bytes).map_err(|e| format!("opening output log: {e}"))?;
        let info = SessionInfo {
            id,
            name: spec.name.clone(),
            profile: spec.profile.clone(),
            driver: spec.driver.clone(),
            status: SessionStatus::Live,
            agent_state: AgentState::Running,
            rows: spec.rows,
            cols: spec.cols,
            created_at_unix_ms: now_unix_ms(),
            first_seq: Seq(1),
            last_seq: Seq::ZERO,
        };
        write_meta(&dir, &info).map_err(|e| format!("writing session record: {e}"))?;

        let mut child = match pair.slave.spawn_command(cmd) {
            Ok(child) => child,
            Err(e) => {
                let _ = std::fs::remove_dir_all(&dir);
                return Err(format!("spawning {:?}: {e}", spec.argv[0]));
            }
        };
        // Our copy of the slave must close, or the reader never sees EOF.
        drop(pair.slave);
        info!(session = %id, name = %spec.name, profile = %spec.profile, program = %spec.argv[0], "session spawned");

        let (stdin_tx, stdin_rx) = sync_channel::<Vec<u8>>(STDIN_QUEUE);
        let session = Arc::new(Session {
            id,
            dir,
            core: Mutex::new(Core {
                info,
                ring: Ring::new(opts.ring_capacity),
                parser: vt100::Parser::new(rows, cols, 0),
                wal: Some(wal),
                last_output: Instant::now(),
            }),
            progress: watch::channel(0).0,
            io: Some(Io {
                master: Mutex::new(pair.master),
                stdin: stdin_tx,
                killer: Mutex::new(child.clone_killer()),
            }),
            detector: Some(detector),
        });

        // Blocking PTY writes get their own thread so a child that stops
        // reading can never stall the daemon's async tasks.
        let secret: Option<Secret> = spec.stdin_secret;
        std::thread::spawn(move || {
            if let Some(secret) = secret {
                let _ = writer
                    .write_all(secret.expose().as_bytes())
                    .and_then(|()| writer.flush());
                std::thread::sleep(SECRET_ECHO_GUARD);
                if let Some(fd) = &echo_guard {
                    let _ = set_echo(fd.as_fd(), true);
                }
            }
            drop(echo_guard);
            while let Ok(data) = stdin_rx.recv() {
                if writer.write_all(&data).and_then(|()| writer.flush()).is_err() {
                    break;
                }
            }
        });

        // Re-evaluate the agent's state on a timer rather than per chunk:
        // "idle" is a property of time passing, and a burst of output needs
        // no more than one look.
        let watching = session.clone();
        let state_events = events.clone();
        std::thread::spawn(move || {
            while watching.is_live() {
                std::thread::sleep(CLASSIFY_INTERVAL);
                watching.classify(&state_events);
            }
        });

        let reading = session.clone();
        std::thread::spawn(move || {
            let mut buf = [0u8; READ_CHUNK];
            loop {
                match reader.read(&mut buf) {
                    Ok(0) => break,
                    Ok(n) => reading.on_output(&buf[..n]),
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    // Linux reports EIO once every slave descriptor is closed.
                    Err(_) => break,
                }
            }
            // Only after the output is drained, so the exit never overtakes it.
            let code = match child.wait() {
                Ok(status) if status.signal().is_some() => None,
                Ok(status) => Some(status.exit_code() as i32),
                Err(_) => None,
            };
            reading.on_exit(code, &events);
        });

        Ok(session)
    }

    /// Load a session left on disk by a previous daemon process. If it was
    /// live then, its process died with that daemon.
    pub fn recover(dir: PathBuf, opts: &SessionOptions) -> Result<Arc<Session>, String> {
        let bytes = std::fs::read(dir.join(META)).map_err(|e| format!("reading session record: {e}"))?;
        let mut info: SessionInfo =
            postcard::from_bytes(&bytes).map_err(|e| format!("decoding session record: {e}"))?;
        let (rows, cols) = size(info.rows, info.cols)?;
        if info.status == SessionStatus::Live {
            info.status = SessionStatus::TerminatedHostReboot;
            info.agent_state = AgentState::Error;
            write_meta(&dir, &info).map_err(|e| format!("updating session record: {e}"))?;
        }

        let mut ring = Ring::new(opts.ring_capacity);
        let mut parser = vt100::Parser::new(rows, cols, 0);
        Wal::replay(&dir, |seq, data| {
            ring.restore(seq, data.into());
            parser.process(data);
        })
        .map_err(|e| format!("reading output log: {e}"))?;

        Ok(Arc::new(Session {
            id: info.id,
            dir,
            core: Mutex::new(Core {
                info,
                ring,
                parser,
                wal: None,
                last_output: Instant::now(),
            }),
            progress: watch::channel(0).0,
            io: None,
            detector: None,
        }))
    }

    fn core(&self) -> MutexGuard<'_, Core> {
        // A panic while holding the lock leaves plain data behind, still usable.
        self.core.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn on_output(&self, data: &[u8]) {
        {
            let mut core = self.core();
            let seq = core.ring.push(data.into());
            core.parser.process(data);
            core.last_output = Instant::now();
            if let Some(wal) = &mut core.wal {
                if let Err(e) = wal.append(seq, data) {
                    warn!(session = %self.id, error = %e, "output log write failed; logging stopped for this session");
                    core.wal = None;
                }
            }
        }
        self.progress.send_modify(|n| *n += 1);
    }

    /// Apply the profile's rules to the current screen and announce a change.
    fn classify(&self, events: &broadcast::Sender<NodeMsg>) {
        let Some(detector) = &self.detector else { return };
        let state = {
            let mut core = self.core();
            // The exit path owns the state once the process is gone.
            if core.info.status != SessionStatus::Live {
                return;
            }
            let state = detector.classify(&core.parser.screen().contents(), core.last_output.elapsed());
            if state == core.info.agent_state {
                return;
            }
            core.info.agent_state = state;
            state
        };
        let _ = events.send(NodeMsg::StateChanged {
            session: self.id,
            state,
        });
    }

    fn on_exit(&self, code: Option<i32>, events: &broadcast::Sender<NodeMsg>) {
        let state = if code == Some(0) {
            AgentState::Done
        } else {
            AgentState::Error
        };
        {
            let mut core = self.core();
            core.info.status = SessionStatus::Exited { code };
            core.info.agent_state = state;
            core.wal = None;
            if let Err(e) = write_meta(&self.dir, &core.info) {
                warn!(session = %self.id, error = %e, "could not record session exit");
            }
        }
        info!(session = %self.id, ?code, "session exited");
        self.progress.send_modify(|n| *n += 1);
        let _ = events.send(NodeMsg::StateChanged {
            session: self.id,
            state,
        });
    }

    pub fn id(&self) -> SessionId {
        self.id
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn info(&self) -> SessionInfo {
        let core = self.core();
        SessionInfo {
            first_seq: core.ring.first_seq(),
            last_seq: core.ring.last_seq(),
            ..core.info.clone()
        }
    }

    pub fn is_live(&self) -> bool {
        self.core().info.status == SessionStatus::Live
    }

    /// A receiver that changes whenever [`Session::read_after`] may return something new.
    pub fn watch(&self) -> watch::Receiver<u64> {
        self.progress.subscribe()
    }

    /// What a client whose newest chunk is `cursor` should receive next, and
    /// the session status as of the same instant.
    pub fn read_after(&self, cursor: Seq, max_bytes: usize) -> (Batch, SessionStatus) {
        let core = self.core();
        let batch = match core.ring.after(cursor, max_bytes) {
            Some(chunks) => Batch::Chunks(chunks),
            None => {
                let screen = core.parser.screen();
                let (rows, cols) = screen.size();
                let mut contents = Vec::new();
                // `state_formatted` redraws the visible cells but does not say
                // which screen they are on.
                if screen.alternate_screen() {
                    contents.extend_from_slice(b"\x1b[?1049h");
                }
                contents.extend_from_slice(screen.state_formatted().as_bytes());
                Batch::Snapshot {
                    seq: core.ring.last_seq(),
                    rows: rows.get(),
                    cols: cols.get(),
                    contents,
                }
            }
        };
        (batch, core.info.status)
    }

    fn live_io(&self) -> Result<&Io, String> {
        match &self.io {
            Some(io) if self.is_live() => Ok(io),
            _ => Err("session is not running".into()),
        }
    }

    pub fn write_stdin(&self, data: Vec<u8>) -> Result<(), String> {
        match self.live_io()?.stdin.try_send(data) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(_)) => Err("session is not reading its input; keystrokes dropped".into()),
            Err(TrySendError::Disconnected(_)) => Err("session input is closed".into()),
        }
    }

    pub fn resize(&self, rows: u16, cols: u16) -> Result<(), String> {
        let (r, c) = size(rows, cols)?;
        let io = self.live_io()?;
        io.master
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .resize(PtySize {
                rows,
                cols,
                pixel_width: 0,
                pixel_height: 0,
            })
            .map_err(|e| format!("resizing pty: {e}"))?;
        let mut core = self.core();
        core.parser.set_size(r, c);
        core.info.rows = rows;
        core.info.cols = cols;
        Ok(())
    }

    /// Ask the process to die. The exit is reported like any other.
    pub fn kill(&self) -> Result<(), String> {
        let io = self.live_io()?;
        io.killer
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .kill()
            .map_err(|e| format!("killing session: {e}"))
    }
}
