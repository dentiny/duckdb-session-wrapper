//! `DuckDB` extension installation and loading helpers.

use duckdb::Connection;
pub use duckdb_util::extension::{
    ExtensionInstallMode, ExtensionSource, ExtensionSpec, install_and_load_sql,
    validate_extension_name,
};

use crate::error::{Error, Result};

/// Check whether a `DuckDB` extension is currently loaded on `conn`.
///
/// # Errors
///
/// Returns [`Error::InvalidConfig`] if `name` is not a valid extension name, or
/// [`Error::DuckDb`] if querying `duckdb_extensions()` fails.
pub fn is_extension_loaded(conn: &Connection, name: &str) -> Result<bool> {
    validate_extension_name(name)?;
    let loaded: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM duckdb_extensions() WHERE extension_name = ? AND loaded)",
        [name],
        |row| row.get(0),
    )?;
    Ok(loaded)
}

/// Install and load a `DuckDB` extension according to `spec`.
///
/// # Errors
///
/// Returns [`Error::InvalidConfig`] if `spec` is invalid, or
/// [`Error::ExtensionLoad`] if `DuckDB` fails to install or load the extension.
pub fn load_extension(conn: &Connection, spec: &ExtensionSpec) -> Result<()> {
    let sql = install_and_load_sql(spec)?;
    conn.execute_batch(&sql)
        .map_err(|source| Error::extension_load(&spec.name, source))
}

/// Install and load a `DuckDB` extension only if it is not already loaded on `conn`.
///
/// # Errors
///
/// Returns [`Error::InvalidConfig`] if `spec` is invalid, [`Error::DuckDb`] if
/// checking `duckdb_extensions()` fails, or [`Error::ExtensionLoad`] if installing
/// or loading the extension fails.
pub fn load_extension_if_needed(conn: &Connection, spec: &ExtensionSpec) -> Result<()> {
    if is_extension_loaded(conn, &spec.name)? {
        return Ok(());
    }
    load_extension(conn, spec)
}

/// Convenience wrapper for force-installing and loading a core extension.
///
/// # Errors
///
/// Returns an error if the extension name is invalid or `DuckDB` fails to load it.
pub fn load_core_extension(conn: &Connection, name: &str) -> Result<()> {
    load_extension(conn, &ExtensionSpec::core(name))
}

/// Convenience wrapper for force-installing and loading a community extension.
///
/// # Errors
///
/// Returns an error if the extension name is invalid or `DuckDB` fails to load it.
pub fn load_community_extension(conn: &Connection, name: &str) -> Result<()> {
    load_extension(conn, &ExtensionSpec::community(name))
}
