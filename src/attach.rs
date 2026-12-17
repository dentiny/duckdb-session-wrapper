//! `DuckDB` database `ATTACH` configuration.

use duckdb::Connection;
pub use duckdb_util::attach::AttachConfig;

use crate::error::{Error, Result};

/// Execute `ATTACH` (and optional `USE`) for `config` on `conn`.
///
/// # Errors
///
/// Returns [`Error::InvalidConfig`] if the configuration is invalid, or
/// [`Error::Attach`] if `DuckDB` fails to attach (omitting the SQL text
/// so signed URLs or credentials cannot leak into error logs).
pub fn attach_database(conn: &Connection, config: &AttachConfig) -> Result<()> {
    let sql = config.attach_sql()?;
    conn.execute_batch(&sql).map_err(|_| Error::attach())
}
