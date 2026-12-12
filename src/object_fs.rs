//! `duckdb_object_storage` (`duckdb_objfs://`, `SlateDB`-backed) mount configuration.
//!
//! Object store credentials, endpoints, and `cache_httpfs` policies are configured
//! orthogonally on [`crate::ConnectionOptions`] via
//! [`crate::ConnectionOptions::with_object_store_secret`] and
//! [`crate::ConnectionOptions::with_cache_policy`].

use duckdb::Connection;
pub use duckdb_util::object_fs::{
    DEFAULT_ATTACH_ALIAS, ObjectFsBackend, ObjectStorageMount, ObjfsCacheConfig,
};

use crate::{
    error::Result,
    extension::{ExtensionSpec, load_extension_if_needed},
};

/// Ensure `duckdb_object_storage` is loaded (force-installing if not yet loaded),
/// then attach `mount` on `conn`.
///
/// # Errors
///
/// Returns an error if extension loading or attaching fails.
pub fn attach_object_storage(
    conn: &Connection,
    mount: &ObjectStorageMount,
    read_only: bool,
) -> Result<()> {
    load_extension_if_needed(conn, &ExtensionSpec::community("duckdb_object_storage"))?;
    let sql = mount.setup_sql(read_only)?;
    conn.execute_batch(&sql)?;
    Ok(())
}
