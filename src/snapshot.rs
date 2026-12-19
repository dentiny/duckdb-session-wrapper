//! Long-lived, periodically refreshed read-only access to a database written elsewhere.

use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use crate::{
    config::{AccessMode, ConnectionOptions, DatabaseTarget},
    connection::ManagedConnection,
    error::{Error, Result},
    pool::{ConnectionPool, OwnedPooledConnection},
};

const DEFAULT_MAX_IDLE: usize = 16;

/// Read-only handle to a database published by another writer, such as a
/// `duckdb_objfs://` snapshot written by a batch job.
///
/// Opening a connection loads extensions, applies secrets, and attaches catalogs,
/// which is slow against remote object storage. A `SnapshotReader` opens the
/// database once and serves pooled clones of that connection. Once
/// `refresh_interval` has elapsed, the next [`Self::get`] reopens the database so
/// readers pick up checkpoints published since the last open; connections checked
/// out earlier keep using the previous instance until they are dropped.
///
/// Only the caller that triggers a refresh waits for the reopen; concurrent callers
/// keep receiving connections from the previous instance. If a refresh fails, the
/// previous instance keeps serving, the error goes to the
/// [refresh error handler](Self::with_refresh_error_handler) if one is set, and
/// the reopen is retried after another `refresh_interval`. The first open happens
/// lazily and its error is returned.
pub struct SnapshotReader {
    target: DatabaseTarget,
    options: ConnectionOptions,
    refresh_interval: Duration,
    max_idle: usize,
    on_refresh_error: Option<Box<dyn Fn(&Error) + Send + Sync>>,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    current: Option<Generation>,
    refreshing: bool,
}

#[derive(Clone)]
struct Generation {
    pool: Arc<ConnectionPool>,
    /// `None` when `refresh_interval` overflows `Instant`, i.e. never refresh.
    refresh_at: Option<Instant>,
}

impl SnapshotReader {
    /// Create a reader for `target`, forcing the object storage mount and a local
    /// `target` to read-only.
    ///
    /// The database is opened on the first [`Self::get`].
    #[must_use]
    pub fn new(
        target: DatabaseTarget,
        options: ConnectionOptions,
        refresh_interval: Duration,
    ) -> Self {
        let mut options = options.mount_read_only(true);
        if matches!(target, DatabaseTarget::Local(_)) {
            options = options.access_mode(AccessMode::ReadOnly);
        }
        Self {
            target,
            options,
            refresh_interval,
            max_idle: DEFAULT_MAX_IDLE,
            on_refresh_error: None,
            state: Mutex::new(State::default()),
        }
    }

    /// Retain at most `max_idle` idle connections per opened instance (default 16).
    #[must_use]
    pub const fn with_max_idle(mut self, max_idle: usize) -> Self {
        self.max_idle = max_idle;
        self
    }

    /// Call `handler` with the error of each failed reopen triggered by
    /// [`Self::get`], e.g. to log it. [`Self::get`] still succeeds with the
    /// previous instance, so the error is otherwise dropped. Runs on the thread
    /// that triggered the reopen, without holding the reader's lock, and must
    /// not panic: the reader would then never refresh again.
    #[must_use]
    pub fn with_refresh_error_handler(
        mut self,
        handler: impl Fn(&Error) + Send + Sync + 'static,
    ) -> Self {
        self.on_refresh_error = Some(Box::new(handler));
        self
    }

    /// Check out a read-only connection, reopening the database first if
    /// `refresh_interval` has elapsed.
    ///
    /// # Errors
    ///
    /// Returns an error if the first open fails, the internal lock is poisoned,
    /// or cloning a pooled connection fails.
    pub fn get(&self) -> Result<OwnedPooledConnection> {
        self.pool()?.get_owned()
    }

    /// Reopen the database now so subsequent [`Self::get`] calls see the latest
    /// published state.
    ///
    /// # Errors
    ///
    /// Returns an error if reopening fails; the previous instance keeps serving.
    pub fn refresh(&self) -> Result<()> {
        let generation = self.open()?;
        self.lock()?.current = Some(generation);
        Ok(())
    }

    fn pool(&self) -> Result<Arc<ConnectionPool>> {
        let mut state = self.lock()?;
        let Some(current) = state.current.clone() else {
            // Nothing to serve yet, so callers wait for the first open.
            let generation = self.open()?;
            state.current = Some(generation.clone());
            return Ok(generation.pool);
        };
        if state.refreshing || current.refresh_at.is_none_or(|at| Instant::now() < at) {
            return Ok(current.pool);
        }
        state.refreshing = true;
        drop(state);

        let opened = self.open();
        if let (Err(e), Some(handler)) = (&opened, &self.on_refresh_error) {
            handler(e);
        }
        let mut state = self.lock()?;
        state.refreshing = false;
        let generation = opened.unwrap_or_else(|_| Generation {
            refresh_at: self.next_refresh(),
            ..current
        });
        state.current = Some(generation.clone());
        Ok(generation.pool)
    }

    fn open(&self) -> Result<Generation> {
        let owner = ManagedConnection::open(&self.target, &self.options)?;
        Ok(Generation {
            pool: Arc::new(ConnectionPool::with_max_idle(owner, self.max_idle)),
            refresh_at: self.next_refresh(),
        })
    }

    fn next_refresh(&self) -> Option<Instant> {
        Instant::now().checked_add(self.refresh_interval)
    }

    fn lock(&self) -> Result<std::sync::MutexGuard<'_, State>> {
        self.state.lock().map_err(|_| Error::pool_poisoned())
    }
}

#[cfg(all(test, feature = "bundled"))]
mod tests {
    use super::*;

    fn count(conn: &ManagedConnection) -> i64 {
        conn.query_row("SELECT count(*) FROM t", [], |r| r.get(0))
            .unwrap()
    }

    #[test]
    fn reuses_instance_until_refresh_interval_elapses() {
        let options = ConnectionOptions::new().init_sql("CREATE TABLE t (v INT);");
        let cached = SnapshotReader::new(
            DatabaseTarget::InMemory,
            options.clone(),
            Duration::from_hours(1),
        );
        cached
            .get()
            .unwrap()
            .execute_batch("INSERT INTO t VALUES (1);")
            .unwrap();
        assert_eq!(count(&cached.get().unwrap()), 1);
        cached.refresh().unwrap();
        assert_eq!(count(&cached.get().unwrap()), 0);

        let always = SnapshotReader::new(DatabaseTarget::InMemory, options, Duration::ZERO);
        let held = always.get().unwrap();
        held.execute_batch("INSERT INTO t VALUES (1);").unwrap();
        assert_eq!(count(&always.get().unwrap()), 0);
        // Connections checked out before a refresh keep the previous instance.
        assert_eq!(count(&held), 1);
    }

    #[test]
    fn picks_up_published_changes_and_keeps_serving_when_refresh_fails() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("snapshot.duckdb");
        let publish = |sql: &str| {
            let writer = ManagedConnection::open_local(&path, &ConnectionOptions::new()).unwrap();
            writer.execute_batch(sql).unwrap();
            writer.close().unwrap();
        };
        publish("CREATE TABLE t (v INT); INSERT INTO t VALUES (1);");
        let reader = SnapshotReader::new(
            DatabaseTarget::Local(path.clone()),
            ConnectionOptions::new(),
            Duration::from_hours(1),
        );
        assert_eq!(count(&reader.get().unwrap()), 1);

        publish("INSERT INTO t VALUES (2);");
        reader.refresh().unwrap();
        assert_eq!(count(&reader.get().unwrap()), 2);

        // Replace the file (new inode) so the open instance keeps its own copy.
        let corrupt = dir.path().join("corrupt.duckdb");
        std::fs::write(&corrupt, b"not a duckdb file").unwrap();
        std::fs::rename(&corrupt, &path).unwrap();
        assert!(reader.refresh().is_err());
        assert_eq!(count(&reader.get().unwrap()), 2);
    }

    #[test]
    fn reports_failed_refreshes_triggered_by_get() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("snapshot.duckdb");
        let writer = ManagedConnection::open_local(&path, &ConnectionOptions::new()).unwrap();
        writer
            .execute_batch("CREATE TABLE t (v INT); INSERT INTO t VALUES (1);")
            .unwrap();
        writer.close().unwrap();
        let failures = Arc::new(AtomicUsize::new(0));
        let reader = SnapshotReader::new(
            DatabaseTarget::Local(path.clone()),
            ConnectionOptions::new(),
            Duration::ZERO,
        )
        .with_refresh_error_handler({
            let failures = Arc::clone(&failures);
            move |_| {
                failures.fetch_add(1, Ordering::Relaxed);
            }
        });
        assert_eq!(count(&reader.get().unwrap()), 1);
        assert_eq!(failures.load(Ordering::Relaxed), 0);

        let corrupt = dir.path().join("corrupt.duckdb");
        std::fs::write(&corrupt, b"not a duckdb file").unwrap();
        std::fs::rename(&corrupt, &path).unwrap();
        assert_eq!(count(&reader.get().unwrap()), 1);
        assert_eq!(failures.load(Ordering::Relaxed), 1);
    }
}
