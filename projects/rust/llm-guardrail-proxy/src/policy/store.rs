// Author: Animesh Kumar Dubey

//! The running policy set and its hot reload. Requests take an `Arc` of the current set
//! once, so a reload never changes the rules half way through a request. A reload is
//! triggered by SIGHUP, by a change of the file's modification time or size (polled), or
//! by `POST /admin/policies/reload`; a file that fails validation is reported and the
//! previous set stays in force.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use parking_lot::{Mutex, RwLock};
use serde::Serialize;
use tokio::sync::watch;
use tracing::{error, info};

use super::{PolicyError, PolicySet};

/// Result of a reload attempt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ReloadOutcome {
    /// The version now in force.
    pub version: String,
    /// Whether the version changed.
    pub changed: bool,
}

/// Holds the current [`PolicySet`].
#[derive(Debug)]
pub struct PolicyStore {
    current: RwLock<Arc<PolicySet>>,
    path: Option<PathBuf>,
    last_stamp: Mutex<Option<(SystemTime, u64)>>,
    last_error: Mutex<Option<String>>,
}

fn stamp(path: &Path) -> Option<(SystemTime, u64)> {
    let md = std::fs::metadata(path).ok()?;
    Some((md.modified().ok()?, md.len()))
}

impl PolicyStore {
    /// Loads `path`, or the compiled example file when `path` is `None`.
    pub fn load(path: Option<&Path>) -> Result<Self, PolicyError> {
        let set = match path {
            None => PolicySet::example(),
            Some(p) => Self::read(p)?,
        };
        Ok(Self {
            current: RwLock::new(Arc::new(set)),
            path: path.map(Path::to_path_buf),
            last_stamp: Mutex::new(path.and_then(stamp)),
            last_error: Mutex::new(None),
        })
    }

    /// A store around an already compiled set (tests, benchmarks).
    pub fn fixed(set: PolicySet) -> Self {
        Self {
            current: RwLock::new(Arc::new(set)),
            path: None,
            last_stamp: Mutex::new(None),
            last_error: Mutex::new(None),
        }
    }

    fn read(path: &Path) -> Result<PolicySet, PolicyError> {
        let yaml = std::fs::read_to_string(path).map_err(|e| PolicyError(format!("{}: {e}", path.display())))?;
        PolicySet::from_yaml(&yaml, &path.display().to_string())
    }

    /// The set in force.
    pub fn current(&self) -> Arc<PolicySet> {
        self.current.read().clone()
    }

    /// The last reload error, if the most recent attempt failed.
    pub fn last_error(&self) -> Option<String> {
        self.last_error.lock().clone()
    }

    /// The file path, if the set came from a file.
    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    /// Reads the file again and swaps it in if it is valid.
    pub fn reload(&self) -> Result<ReloadOutcome, PolicyError> {
        let Some(path) = &self.path else {
            let v = self.current().version.clone();
            return Ok(ReloadOutcome { version: v, changed: false });
        };
        *self.last_stamp.lock() = stamp(path);
        match Self::read(path) {
            Ok(set) => {
                let old = self.current().version.clone();
                let changed = old != set.version;
                let version = set.version.clone();
                *self.current.write() = Arc::new(set);
                *self.last_error.lock() = None;
                if changed {
                    info!(from = %old, to = %version, "policies reloaded");
                }
                Ok(ReloadOutcome { version, changed })
            }
            Err(e) => {
                error!(error = %e, "policy reload failed; keeping the previous version");
                *self.last_error.lock() = Some(e.0.clone());
                Err(e)
            }
        }
    }

    /// Whether the file's modification time or size differs from the last read.
    pub fn file_changed(&self) -> bool {
        match &self.path {
            None => false,
            Some(p) => stamp(p) != *self.last_stamp.lock(),
        }
    }

    /// Reloads on SIGHUP and when the file changes, until `shutdown` turns true.
    pub async fn watch(self: Arc<Self>, poll: Duration, mut shutdown: watch::Receiver<bool>) {
        if self.path.is_none() {
            return;
        }
        #[cfg(unix)]
        let mut hup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup()).ok();
        let mut tick = tokio::time::interval(poll.max(Duration::from_millis(100)));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            #[cfg(unix)]
            let hup_recv = async {
                match hup.as_mut() {
                    Some(h) => h.recv().await,
                    None => std::future::pending().await,
                }
            };
            #[cfg(not(unix))]
            let hup_recv = std::future::pending::<Option<()>>();
            tokio::select! {
                _ = shutdown.changed() => return,
                _ = hup_recv => {
                    info!("SIGHUP: reloading policies");
                    let _ = self.reload();
                }
                _ = tick.tick() => {
                    if self.file_changed() {
                        let _ = self.reload();
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::policy::EXAMPLE_POLICIES;

    #[test]
    fn reload_swaps_valid_files_and_keeps_the_old_set_on_errors() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("policies.yaml");
        std::fs::write(&path, EXAMPLE_POLICIES).unwrap();
        let store = PolicyStore::load(Some(&path)).unwrap();
        let v1 = store.current().version.clone();
        assert!(!store.file_changed());

        let edited = EXAMPLE_POLICIES.replace("threshold: 0.35", "threshold: 0.4");
        std::fs::write(&path, &edited).unwrap();
        let out = store.reload().unwrap();
        assert!(out.changed && out.version != v1);
        let strict = store.current().policy("strict").unwrap();
        assert!((strict.spec.input.injection.threshold - 0.4).abs() < 1e-9);

        std::fs::write(&path, "version: 1\npolicies: [").unwrap();
        assert!(store.reload().is_err());
        assert_eq!(store.current().version, out.version, "the previous set stays in force");
        assert!(store.last_error().is_some());
    }

    #[test]
    fn builtin_store_does_not_reload() {
        let store = PolicyStore::load(None).unwrap();
        assert!(store.path().is_none());
        assert!(!store.reload().unwrap().changed);
        assert!(!store.file_changed());
    }

    #[tokio::test]
    async fn the_watcher_picks_up_file_changes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("p.yaml");
        std::fs::write(&path, EXAMPLE_POLICIES).unwrap();
        let store = Arc::new(PolicyStore::load(Some(&path)).unwrap());
        let v1 = store.current().version.clone();
        let (tx, rx) = watch::channel(false);
        let task = tokio::spawn(store.clone().watch(Duration::from_millis(100), rx));
        // Different length, so the change is seen even with a coarse mtime.
        std::fs::write(&path, format!("{EXAMPLE_POLICIES}\n# edited\n")).unwrap();
        let mut changed = false;
        for _ in 0..50 {
            tokio::time::sleep(Duration::from_millis(50)).await;
            if store.current().version != v1 {
                changed = true;
                break;
            }
        }
        tx.send(true).unwrap();
        task.await.unwrap();
        assert!(changed);
    }
}
