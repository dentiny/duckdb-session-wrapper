//! Object store secret configuration for `DuckDB` sessions.

use duckdb::Connection;
pub use duckdb_util::secret::{
    DuckDbSecret, S3Credentials, S3SecretConfig, S3UrlStyle, parse_endpoint,
};

use crate::error::{Error, Result};

/// Object store secret to create on a `DuckDB` session.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ObjectStoreSecret {
    /// S3 or S3-compatible object storage secret (`TYPE S3`).
    S3(S3SecretConfig),
}

impl ObjectStoreSecret {
    /// Wrap an [`S3SecretConfig`] as an [`ObjectStoreSecret`].
    #[must_use]
    pub const fn s3(config: S3SecretConfig) -> Self {
        Self::S3(config)
    }

    /// Render the `CREATE OR REPLACE [TEMP] SECRET ...` SQL statement.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if the secret configuration is invalid.
    pub fn to_sql(&self) -> Result<String> {
        match self {
            Self::S3(config) => Ok(config.to_sql()?),
        }
    }

    /// Execute this secret definition on `conn`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if the configuration is invalid, or
    /// [`Error::Secret`] if executing the secret SQL fails (omitting SQL text
    /// so credentials cannot leak into error logs).
    pub fn apply(&self, conn: &Connection) -> Result<()> {
        match self {
            Self::S3(config) => apply_secret(conn, config),
        }
    }
}

impl From<S3SecretConfig> for ObjectStoreSecret {
    fn from(config: S3SecretConfig) -> Self {
        Self::S3(config)
    }
}

/// Execute any [`DuckDbSecret`] definition on `conn`.
///
/// # Errors
///
/// Returns [`Error::InvalidConfig`] if the configuration is invalid, or
/// [`Error::Secret`] if executing the secret SQL fails (omitting SQL text
/// so credentials cannot leak into error logs).
pub fn apply_secret(conn: &Connection, secret: &impl DuckDbSecret) -> Result<()> {
    let sql = secret.to_sql()?;
    conn.execute_batch(&sql).map_err(|_| Error::secret())
}
