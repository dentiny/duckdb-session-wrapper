//! Bounded idle connection pool sharing a single [`ManagedConnection`] database.

use std::{
    collections::VecDeque,
    ops::{Deref, DerefMut},
    sync::Mutex,
};

use crate::{
    connection::ManagedConnection,
    error::{Error, Result},
};

const DEFAULT_MAX_IDLE: usize = 16;

/// Reuse cloned `DuckDB` connections and their prepared-statement caches while
/// sharing one underlying database instance.
///
/// Active checkouts grow on demand; retained idle connections are bounded by
/// `max_idle`. Evicted connections are dropped outside the pool mutex so
/// closing a connection never blocks other checkouts.
pub struct ConnectionPool {
    connections: Mutex<PoolState>,
    max_idle: usize,
}

struct PoolState {
    owner: ManagedConnection,
    idle: VecDeque<ManagedConnection>,
}

impl ConnectionPool {
    /// Create a pool retaining at most 16 idle connections.
    #[must_use]
    pub fn new(owner: ManagedConnection) -> Self {
        Self::with_max_idle(owner, DEFAULT_MAX_IDLE)
    }

    /// Create a pool retaining at most `max_idle` idle connections.
    ///
    /// Passing `0` disables idle retention while still cloning from `owner` on demand.
    #[must_use]
    pub fn with_max_idle(owner: ManagedConnection, max_idle: usize) -> Self {
        Self {
            connections: Mutex::new(PoolState {
                owner,
                idle: VecDeque::new(),
            }),
            max_idle,
        }
    }

    /// Return the maximum number of idle connections retained by this pool.
    #[must_use]
    pub const fn max_idle(&self) -> usize {
        self.max_idle
    }

    /// Check out the most recently returned connection, or clone a new one if none is idle.
    ///
    /// The returned [`PooledConnection`] automatically returns the connection to the
    /// pool on drop. No pool lock is held while callers execute queries.
    ///
    /// # Errors
    ///
    /// Returns [`Error::PoolPoisoned`] if the pool mutex is poisoned, or a `DuckDB`
    /// error if cloning a new connection fails.
    pub fn get(&self) -> Result<PooledConnection<'_>> {
        let mut state = self
            .connections
            .lock()
            .map_err(|_| Error::pool_poisoned())?;
        let connection = match state.idle.pop_back() {
            Some(conn) => conn,
            None => state.owner.try_clone()?,
        };
        Ok(PooledConnection {
            pool: self,
            connection: Some(connection),
        })
    }
}

/// A checked-out [`ManagedConnection`] that returns to its [`ConnectionPool`] on drop.
pub struct PooledConnection<'a> {
    pool: &'a ConnectionPool,
    connection: Option<ManagedConnection>,
}

impl Deref for PooledConnection<'_> {
    type Target = ManagedConnection;

    fn deref(&self) -> &Self::Target {
        self.connection
            .as_ref()
            .expect("pooled connection is present until drop")
    }
}

impl DerefMut for PooledConnection<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.connection
            .as_mut()
            .expect("pooled connection is present until drop")
    }
}

impl Drop for PooledConnection<'_> {
    fn drop(&mut self) {
        let Some(connection) = self.connection.take() else {
            return;
        };
        if self.pool.max_idle == 0 {
            return;
        }
        let evicted = {
            let Ok(mut state) = self.pool.connections.lock() else {
                return;
            };
            let evicted = if state.idle.len() == self.pool.max_idle {
                state.idle.pop_front()
            } else {
                None
            };
            state.idle.push_back(connection);
            evicted
        };
        // Closing a connection must not block other checkouts behind the pool lock.
        drop(evicted);
    }
}
