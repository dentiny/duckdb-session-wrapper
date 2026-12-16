//! Bounded idle connection pool sharing a single `DuckDB` database instance.

use std::{
    collections::VecDeque,
    ops::{Deref, DerefMut},
    sync::{Arc, Mutex},
};

use crate::{
    connection::ManagedConnection,
    error::{Error, Result},
};

const DEFAULT_MAX_IDLE: usize = 16;

/// A `DuckDB` connection handle that can be cloned on demand by [`ConnectionPool`].
///
/// Implemented out of the box for [`ManagedConnection`]. Downstream crates wrapping
/// [`ManagedConnection`] (for example, a domain-specific database handle) can implement
/// this trait to pool their own wrapper type directly without duplicating pool logic.
pub trait PoolableConnection: Sized {
    /// Error type returned by [`ConnectionPool::get`].
    type Error;

    /// Clone this connection against the same underlying `DuckDB` instance.
    ///
    /// # Errors
    ///
    /// Returns an error if cloning the underlying connection fails.
    fn try_clone_connection(&self) -> std::result::Result<Self, Self::Error>;

    /// Construct the error returned when the pool's internal mutex is poisoned.
    fn pool_poisoned_error() -> Self::Error;
}

impl PoolableConnection for ManagedConnection {
    type Error = Error;

    fn try_clone_connection(&self) -> Result<Self> {
        self.try_clone()
    }

    fn pool_poisoned_error() -> Self::Error {
        Error::pool_poisoned()
    }
}

/// Reuse cloned `DuckDB` connections and their prepared-statement caches while
/// sharing one underlying database instance.
///
/// Defaults to pooling [`ManagedConnection`], and can pool any [`PoolableConnection`].
/// Active checkouts grow on demand; retained idle connections are bounded by
/// `max_idle`. Evicted connections are dropped outside the pool mutex so
/// closing a connection never blocks other checkouts.
pub struct ConnectionPool<C = ManagedConnection> {
    connections: Mutex<PoolState<C>>,
    max_idle: usize,
}

struct PoolState<C> {
    owner: C,
    idle: VecDeque<C>,
}

impl<C> ConnectionPool<C> {
    /// Create a pool retaining at most 16 idle connections.
    #[must_use]
    pub fn new(owner: C) -> Self {
        Self::with_max_idle(owner, DEFAULT_MAX_IDLE)
    }

    /// Create a pool retaining at most `max_idle` idle connections.
    ///
    /// Passing `0` disables idle retention while still cloning from `owner` on demand.
    #[must_use]
    pub fn with_max_idle(owner: C, max_idle: usize) -> Self {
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

    fn put_back(&self, connection: C) {
        if self.max_idle == 0 {
            return;
        }
        let evicted = {
            let Ok(mut state) = self.connections.lock() else {
                return;
            };
            let evicted = if state.idle.len() == self.max_idle {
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

impl<C: PoolableConnection> ConnectionPool<C> {
    /// Check out the most recently returned connection, or clone a new one if none is idle.
    ///
    /// The returned [`PooledConnection`] automatically returns the connection to the
    /// pool on drop. No pool lock is held while callers execute queries.
    ///
    /// # Errors
    ///
    /// Returns [`PoolableConnection::pool_poisoned_error`] if the pool mutex is poisoned,
    /// or the error from [`PoolableConnection::try_clone_connection`] if cloning fails.
    pub fn get(&self) -> std::result::Result<PooledConnection<'_, C>, C::Error> {
        Ok(PooledConnection {
            pool: self,
            connection: Some(self.checkout()?),
        })
    }

    /// Like [`Self::get`], but the checkout holds an [`Arc`] to the pool instead of a
    /// borrow, so it can outlive the caller's reference (for example across `await`
    /// points or after the pool is replaced).
    ///
    /// # Errors
    ///
    /// Same as [`Self::get`].
    pub fn get_owned(self: &Arc<Self>) -> std::result::Result<OwnedPooledConnection<C>, C::Error> {
        Ok(OwnedPooledConnection {
            pool: Arc::clone(self),
            connection: Some(self.checkout()?),
        })
    }

    fn checkout(&self) -> std::result::Result<C, C::Error> {
        let mut state = self
            .connections
            .lock()
            .map_err(|_| C::pool_poisoned_error())?;
        match state.idle.pop_back() {
            Some(conn) => Ok(conn),
            None => state.owner.try_clone_connection(),
        }
    }
}

/// A checked-out connection that returns to its [`ConnectionPool`] on drop.
pub struct PooledConnection<'a, C = ManagedConnection> {
    pool: &'a ConnectionPool<C>,
    connection: Option<C>,
}

impl<C> Deref for PooledConnection<'_, C> {
    type Target = C;

    fn deref(&self) -> &Self::Target {
        self.connection
            .as_ref()
            .expect("pooled connection is present until drop")
    }
}

impl<C> DerefMut for PooledConnection<'_, C> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.connection
            .as_mut()
            .expect("pooled connection is present until drop")
    }
}

impl<C> Drop for PooledConnection<'_, C> {
    fn drop(&mut self) {
        if let Some(connection) = self.connection.take() {
            self.pool.put_back(connection);
        }
    }
}

/// A checked-out connection that owns an [`Arc`] to its [`ConnectionPool`] and
/// returns to it on drop.
pub struct OwnedPooledConnection<C = ManagedConnection> {
    pool: Arc<ConnectionPool<C>>,
    connection: Option<C>,
}

impl<C> Deref for OwnedPooledConnection<C> {
    type Target = C;

    fn deref(&self) -> &Self::Target {
        self.connection
            .as_ref()
            .expect("pooled connection is present until drop")
    }
}

impl<C> DerefMut for OwnedPooledConnection<C> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.connection
            .as_mut()
            .expect("pooled connection is present until drop")
    }
}

impl<C> Drop for OwnedPooledConnection<C> {
    fn drop(&mut self) {
        if let Some(connection) = self.connection.take() {
            self.pool.put_back(connection);
        }
    }
}

#[cfg(all(test, feature = "bundled"))]
mod tests {
    use super::*;
    use crate::config::ConnectionOptions;

    #[test]
    fn checks_out_reuses_and_evicts_connections() {
        let owner = ManagedConnection::open_in_memory(&ConnectionOptions::new()).unwrap();
        owner
            .execute_batch("CREATE TABLE nums (n INT); INSERT INTO nums VALUES (10), (20);")
            .unwrap();
        let pool = ConnectionPool::with_max_idle(owner, 1);
        assert_eq!(pool.max_idle(), 1);

        let c1 = pool.get().unwrap();
        let c2 = pool.get().unwrap();
        let sum1: i64 = c1
            .query_row("SELECT sum(n) FROM nums", [], |r| r.get(0))
            .unwrap();
        let sum2: i64 = c2
            .query_row("SELECT sum(n) FROM nums", [], |r| r.get(0))
            .unwrap();
        assert_eq!((sum1, sum2), (30, 30));
        // Returning two connections to a pool with max_idle = 1 evicts the oldest.
        drop(c1);
        drop(c2);

        let c3 = pool.get().unwrap();
        let count: i64 = c3
            .query_row("SELECT count(*) FROM nums", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 2);
    }

    #[test]
    fn owned_checkout_outlives_pool_handle_and_returns_on_drop() {
        let owner = ManagedConnection::open_in_memory(&ConnectionOptions::new()).unwrap();
        owner.execute_batch("CREATE TABLE t (v INT);").unwrap();
        let pool = Arc::new(ConnectionPool::with_max_idle(owner, 1));
        let conn = pool.get_owned().unwrap();
        let weak = Arc::downgrade(&pool);
        drop(pool);
        conn.execute_batch("INSERT INTO t VALUES (1);").unwrap();
        // The checkout keeps the pool alive and returns to it on drop.
        let pool = weak.upgrade().unwrap();
        drop(conn);
        assert_eq!(pool.connections.lock().unwrap().idle.len(), 1);
    }

    #[test]
    fn supports_custom_poolable_wrapper() {
        struct CustomDb(ManagedConnection);

        impl PoolableConnection for CustomDb {
            type Error = Error;

            fn try_clone_connection(&self) -> Result<Self> {
                Ok(Self(self.0.try_clone()?))
            }

            fn pool_poisoned_error() -> Self::Error {
                Error::pool_poisoned()
            }
        }

        let owner = CustomDb(ManagedConnection::open_in_memory(&ConnectionOptions::new()).unwrap());
        let pool = ConnectionPool::with_max_idle(owner, 0);
        let guard = pool.get().unwrap();
        let one: i32 = guard.0.query_row("SELECT 1", [], |r| r.get(0)).unwrap();
        assert_eq!(one, 1);
    }
}
