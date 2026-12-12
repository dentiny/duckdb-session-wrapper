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
    ExtensionLoad(ErrorStruct),

    /// Executing initialization or secret SQL failed; SQL text is omitted to
    /// avoid leaking credentials into logs or error chains.
    InitSql(ErrorStruct),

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
        Self::ExtensionLoad(
            ErrorStruct::new(
                format!("failed to load duckdb extension `{name}`"),
                ErrorStatus::Permanent,
            )
            .with_source(source),
        )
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
            | Self::ExtensionLoad(inner)
            | Self::InitSql(inner)
            | Self::Attach(inner)
            | Self::PoolPoisoned(inner) => inner,
        }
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

#[cfg(test)]
mod tests {
    use std::error::Error as _;

    use super::*;

    #[test]
    fn invalid_config_captures_caller_location() {
        let error = Error::invalid_config("bad memory limit");

        assert!(matches!(error, Error::InvalidConfig(_)));
        assert_eq!(error.status(), ErrorStatus::Permanent);
        assert!(error.location().is_some_and(|loc| loc.contains("error.rs")));
        assert!(
            error
                .to_string()
                .contains("bad memory limit (permanent) at ")
        );
    }

    #[test]
    fn interrupted_io_errors_are_temporary() {
        let error = Error::from(io::Error::new(io::ErrorKind::Interrupted, "try again"));

        assert!(matches!(error, Error::Io(_)));
        assert_eq!(error.status(), ErrorStatus::Temporary);
        assert!(error.to_string().contains("io error (temporary)"));
        assert!(
            error
                .source()
                .and_then(|src| src.downcast_ref::<io::Error>())
                .is_some_and(|io_err| io_err.kind() == io::ErrorKind::Interrupted)
        );
    }

    #[test]
    fn not_found_io_errors_are_permanent() {
        let error = Error::from(io::Error::new(io::ErrorKind::NotFound, "missing"));

        assert!(matches!(error, Error::Io(_)));
        assert_eq!(error.status(), ErrorStatus::Permanent);
    }

    #[test]
    fn init_sql_and_attach_omit_source_details() {
        let init = Error::init_sql();
        assert!(matches!(init, Error::InitSql(_)));
        assert!(init.source().is_none());

        let attach = Error::attach();
        assert!(matches!(attach, Error::Attach(_)));
        assert!(attach.source().is_none());
    }
}
