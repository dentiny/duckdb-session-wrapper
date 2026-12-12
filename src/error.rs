//! Error types for `duckdb-session-wrapper`.

use std::io;

use thiserror::Error;

/// Result type returned by `duckdb-session-wrapper` operations.
pub type Result<T> = std::result::Result<T, Error>;

/// Errors produced when configuring or operating `DuckDB` sessions.
#[derive(Debug, Error)]
pub enum Error {
    /// Underlying `DuckDB` binding error.
    #[error("duckdb error: {0}")]
    DuckDb(#[from] duckdb::Error),

    /// Filesystem I/O error (e.g. creating temporary spill or cache directories).
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),

    /// Caller supplied an invalid configuration value.
    #[error("invalid duckdb configuration: {0}")]
    InvalidConfig(String),

    /// Failed to install or load a `DuckDB` extension.
    #[error("failed to load duckdb extension `{name}`: {source}")]
    ExtensionLoad {
        /// Name of the extension that failed to install or load.
        name: String,
        /// Underlying `DuckDB` error.
        #[source]
        source: duckdb::Error,
    },

    /// Executing initialization or secret SQL failed; SQL text is omitted to
    /// avoid leaking credentials into logs or error chains.
    #[error("failed to execute duckdb initialization SQL")]
    InitSql,

    /// Attaching an external database failed; SQL text is omitted to avoid
    /// leaking credentials or signed URLs.
    #[error("failed to attach duckdb database")]
    Attach,

    /// Internal mutex protecting a connection pool was poisoned.
    #[error("duckdb connection pool lock poisoned")]
    PoolPoisoned,
}
