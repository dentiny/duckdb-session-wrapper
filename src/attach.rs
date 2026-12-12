//! Remote or external `DuckDB` database `ATTACH` configuration.

use std::fmt::Write as _;

use duckdb::Connection;

use crate::{
    error::{Error, Result},
    sql::{quote_ident, quote_str},
};

/// Default catalog alias used when attaching an external database via [`RemoteAttachConfig`].
pub const DEFAULT_REMOTE_ATTACH_ALIAS: &str = "source_database";

/// Configuration for attaching an existing local or remote (HTTP/S3) `DuckDB` database.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RemoteAttachConfig {
    /// Local path or `DuckDB`-supported remote URL (e.g. `https://...`, `s3://...`).
    pub location: String,
    /// `DuckDB` catalog alias used in `ATTACH ... AS <alias>`.
    pub alias: String,
    /// Attach in `READ_ONLY` mode (defaults to `true`).
    pub read_only: bool,
    /// Run `USE <alias>;` after attaching (defaults to `true`).
    pub use_catalog: bool,
}

impl RemoteAttachConfig {
    /// Create a read-only `ATTACH` configuration for `location` using the default alias.
    #[must_use]
    pub fn new(location: impl Into<String>) -> Self {
        Self {
            location: location.into(),
            alias: DEFAULT_REMOTE_ATTACH_ALIAS.to_owned(),
            read_only: true,
            use_catalog: true,
        }
    }

    /// Override the `DuckDB` catalog alias (defaults to `"source_database"`).
    #[must_use]
    pub fn with_alias(mut self, alias: impl Into<String>) -> Self {
        self.alias = alias.into();
        self
    }

    /// Toggle `READ_ONLY` mode on the `ATTACH` statement.
    #[must_use]
    pub const fn read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    /// Toggle whether `USE <alias>;` is executed after `ATTACH`.
    #[must_use]
    pub const fn use_catalog(mut self, use_catalog: bool) -> Self {
        self.use_catalog = use_catalog;
        self
    }

    /// Render the `ATTACH` (and optional `USE`) SQL statements.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `location` or `alias` is empty or contains NUL.
    pub fn attach_sql(&self) -> Result<String> {
        if self.location.trim().is_empty() || self.location.contains('\0') {
            return Err(Error::invalid_config(
                "remote attach location must be non-empty and contain no NUL",
            ));
        }
        if self.alias.trim().is_empty() || self.alias.contains('\0') {
            return Err(Error::invalid_config(
                "remote attach alias must be non-empty and contain no NUL",
            ));
        }
        let alias = quote_ident(&self.alias);
        let opts = if self.read_only { " (READ_ONLY)" } else { "" };
        let mut sql = format!("ATTACH '{}' AS {alias}{opts};\n", quote_str(&self.location));
        if self.use_catalog {
            let _ = writeln!(sql, "USE {alias};");
        }
        Ok(sql)
    }

    /// Render the SQL to switch away from and detach this catalog.
    #[must_use]
    pub fn detach_sql(&self) -> String {
        format!("USE memory; DETACH {};", quote_ident(&self.alias))
    }

    /// Execute `ATTACH` (and optional `USE`) on `conn`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if the configuration is invalid, or
    /// [`Error::Attach`] if `DuckDB` fails to attach (omitting the SQL text
    /// so signed URLs or credentials cannot leak into error logs).
    pub fn attach(&self, conn: &Connection) -> Result<()> {
        let sql = self.attach_sql()?;
        conn.execute_batch(&sql).map_err(|_| Error::attach())
    }
}
