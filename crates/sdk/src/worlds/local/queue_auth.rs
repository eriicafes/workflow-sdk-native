//! The app's queue key, as the Workflow SDK's Local World keeps it: the
//! process that serves the flow route writes a new key to a file of the data
//! directory when it starts, and senders read it from there.

use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use crate::worlds::flow_route::{new_key, same_key};

/// The key's file in the data directory.
const KEY_FILE: &str = "queue-auth-key";

/// How often a refused key reloads the file at most.
const RELOAD_INTERVAL: Duration = Duration::from_millis(250);

/// The queue key of a data directory.
pub(crate) struct QueueKey {
    dir: PathBuf,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// The key this process holds: generated, or last read from the file.
    key: String,
    /// Whether this process wrote the file's key, so it writes it again when
    /// the file is gone.
    writer: bool,
    reloaded: Option<Instant>,
    write_failed: bool,
}

impl QueueKey {
    /// The key of the data directory `dir`, which the process's Worlds on it
    /// share.
    pub(crate) fn of(dir: &Path) -> Arc<Self> {
        static KEYS: LazyLock<Mutex<HashMap<PathBuf, Arc<QueueKey>>>> =
            LazyLock::new(Mutex::default);
        let dir = std::path::absolute(dir).unwrap_or_else(|_| dir.to_owned());
        KEYS.lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(dir.clone())
            .or_insert_with(|| {
                Arc::new(QueueKey {
                    dir,
                    state: Mutex::default(),
                })
            })
            .clone()
    }

    /// Writes a new key to the file, once per process.
    pub(super) fn regenerate(&self) {
        let mut state = self.lock();
        if !state.writer {
            state.writer = true;
            state.key = new_key();
            self.write(&mut state);
        }
    }

    /// The key to send: the one in memory, or the file's.
    pub(crate) fn current(&self) -> String {
        let mut state = self.lock();
        if state.key.is_empty() {
            self.reload(&mut state);
        }
        state.key.clone()
    }

    /// Reads the file again after the flow route refused the key, since the
    /// app may have written a new one.
    pub(crate) fn refresh(&self) {
        self.reload(&mut self.lock());
    }

    /// Reports whether `presented` is the key. On a mismatch it reads the
    /// file again, since another process of the app may have written a new
    /// key.
    pub(super) fn verify(&self, presented: &str) -> bool {
        let mut state = self.lock();
        if same_key(presented, &state.key) {
            return true;
        }
        if state
            .reloaded
            .is_some_and(|at| at.elapsed() < RELOAD_INTERVAL)
        {
            return false;
        }
        state.reloaded = Some(Instant::now());
        self.reload(&mut state);
        same_key(presented, &state.key)
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn reload(&self, state: &mut State) {
        let file = std::fs::read_to_string(self.dir.join(KEY_FILE)).unwrap_or_default();
        let key = file.trim();
        let well_formed = key.len() == 43
            && key
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_');
        if well_formed {
            state.key = key.to_owned();
        } else if state.writer {
            self.write(state);
        }
    }

    fn write(&self, state: &mut State) {
        if let Err(error) = write_key(&self.dir, &state.key)
            && !state.write_failed
        {
            state.write_failed = true;
            tracing::warn!(dir = %self.dir.display(), %error, "writing the queue key failed");
        }
    }
}

/// Writes the key's file, readable by its owner only, through a temporary
/// file so that no reader sees part of a key.
fn write_key(dir: &Path, key: &str) -> io::Result<()> {
    use std::io::Write;

    std::fs::create_dir_all(dir)?;
    let temporary = dir.join(format!(".{KEY_FILE}.{}.tmp", new_key()));
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let written = options
        .open(&temporary)
        .and_then(|mut file| writeln!(file, "{key}"))
        .and_then(|()| std::fs::rename(&temporary, dir.join(KEY_FILE)));
    if written.is_err() {
        let _ = std::fs::remove_file(&temporary);
    }
    written
}
