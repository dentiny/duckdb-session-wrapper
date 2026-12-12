//! Error types for `duckdb-session-wrapper`.

use std::{fmt, io};

use crate::error_struct::{ErrorStatus, ErrorStruct};

/// Result type returned by `duckdb-session-wrapper` operations.
pub type Result<T> = std::result::Result<T, Error>;

/// Errors produced when configuring or operating `DuckDB` sessions.
#[derive(Clone, Debug)]
pub enum Error {
    /// Underlying `DuckDB` binding error.
    DuckDb(ErrorStruct),

    /// Filesystem I/O error (e.g. creating temporary spill or cache directories).
    Io(ErrorStruct),

    /// Caller supplied an invalid configuration value.
    InvalidConfig(ErrorStruct),

    /// Failed to install or load a `DuckDB` extension.
    ExtensionLoad {
        /// Name of the extension that failed to install or load.
        name: String,
        /// Shared error payload.
        inner: ErrorStruct,
    },

    /// Executing initialization SQL failed; SQL text is omitted to
    /// avoid leaking credentials into logs or error chains.
    InitSql(ErrorStruct),

    /// Creating a `DuckDB` secret failed; SQL text is omitted to avoid
    /// leaking credentials into logs or error chains.
    Secret(ErrorStruct),

    /// Attaching an external database failed; SQL text is omitted to avoid
    /// leaking credentials or signed URLs.
    Attach(ErrorStruct),

    /// Internal mutex protecting a connection pool was poisoned.
    PoolPoisoned(ErrorStruct),
}

impl Error {
    /// Construct an [`Error::InvalidConfig`] capturing the caller's location.
    #[must_use]
    #[track_caller]
    pub fn invalid_config(message: impl Into<String>) -> Self {
        Self::InvalidConfig(ErrorStruct::new(message, ErrorStatus::Permanent))
    }

    /// Construct an [`Error::ExtensionLoad`] capturing the caller's location.
    #[must_use]
    #[track_caller]
    pub fn extension_load(name: &str, source: duckdb::Error) -> Self {
        Self::ExtensionLoad {
            name: name.to_owned(),
            inner: ErrorStruct::new(
                format!("failed to load duckdb extension `{name}`"),
                ErrorStatus::Permanent,
            )
            .with_source(source),
        }
    }

    /// Construct a credential-safe [`Error::InitSql`] capturing the caller's location.
    #[must_use]
    #[track_caller]
    pub fn init_sql() -> Self {
        Self::InitSql(ErrorStruct::new(
            "failed to execute duckdb initialization SQL",
            ErrorStatus::Permanent,
        ))
    }

    /// Construct a credential-safe [`Error::Secret`] capturing the caller's location.
    #[must_use]
    #[track_caller]
    pub fn secret() -> Self {
        Self::Secret(ErrorStruct::new(
            "failed to create duckdb secret",
            ErrorStatus::Permanent,
        ))
    }

    /// Construct a credential-safe [`Error::Attach`] capturing the caller's location.
    #[must_use]
    #[track_caller]
    pub fn attach() -> Self {
        Self::Attach(ErrorStruct::new(
            "failed to attach duckdb database",
            ErrorStatus::Permanent,
        ))
    }

    /// Construct an [`Error::PoolPoisoned`] capturing the caller's location.
    #[must_use]
    #[track_caller]
    pub fn pool_poisoned() -> Self {
        Self::PoolPoisoned(ErrorStruct::new(
            "duckdb connection pool lock poisoned",
            ErrorStatus::Permanent,
        ))
    }

    /// Return the shared [`ErrorStruct`] payload for this error.
    #[must_use]
    pub const fn inner(&self) -> &ErrorStruct {
        match self {
            Self::DuckDb(inner)
            | Self::Io(inner)
            | Self::InvalidConfig(inner)
            | Self::ExtensionLoad { inner, .. }
            | Self::InitSql(inner)
            | Self::Secret(inner)
            | Self::Attach(inner)
            | Self::PoolPoisoned(inner) => inner,
        }
    }

    /// Return the extension name if this is an [`Error::ExtensionLoad`].
    #[must_use]
    pub fn extension_name(&self) -> Option<&str> {
        match self {
            Self::ExtensionLoad { name, .. } => Some(name),
            _ => None,
        }
    }

    /// Downcast the underlying cause to [`duckdb::Error`], if present.
    #[must_use]
    pub fn as_duckdb_error(&self) -> Option<&duckdb::Error> {
        self.inner().source()?.downcast_ref::<duckdb::Error>()
    }

    /// Downcast the underlying cause to [`io::Error`], if present.
    #[must_use]
    pub fn as_io_error(&self) -> Option<&io::Error> {
        self.inner().source()?.downcast_ref::<io::Error>()
    }

    /// Return whether retrying the failed operation could succeed.
    #[must_use]
    pub const fn status(&self) -> ErrorStatus {
        self.inner().status
    }

    /// Return the captured `file:line:column` location, if present.
    #[must_use]
    pub fn location(&self) -> Option<&str> {
        self.inner().location.as_deref()
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.inner())
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.inner().source()
    }
}

impl From<duckdb_util::Error> for Error {
    #[track_caller]
    fn from(source: duckdb_util::Error) -> Self {
        match source {
            duckdb_util::Error::InvalidConfig(message) => Self::invalid_config(message),
        }
    }
}

impl From<duckdb::Error> for Error {
    #[track_caller]
    fn from(source: duckdb::Error) -> Self {
        Self::DuckDb(ErrorStruct::new("duckdb error", ErrorStatus::Permanent).with_source(source))
    }
}

impl From<io::Error> for Error {
    #[track_caller]
    fn from(source: io::Error) -> Self {
        let status = match source.kind() {
            io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut => {
                ErrorStatus::Temporary
            }
            _ => ErrorStatus::Permanent,
        };
        Self::Io(ErrorStruct::new("io error", status).with_source(source))
    }
}
