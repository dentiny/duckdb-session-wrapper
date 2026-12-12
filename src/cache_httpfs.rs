//! Opt-in `cache_httpfs` configuration for remote object-storage and HTTP reads.

use std::path::Path;

use duckdb::Connection;
pub use duckdb_util::cache_httpfs::CachePolicy;

use crate::error::Result;

/// Apply `policy` for `cache_httpfs` on `conn`.
///
/// Callers are responsible for installing and loading `cache_httpfs` beforehand
/// (for example via [`crate::load_community_extension`], [`crate::ConnectionOptions::with_extension`],
/// or [`crate::ConnectionOptions::init_sql`]).
///
/// # Errors
///
/// Returns an error if validating `policy`, creating the cache directory,
/// or applying the settings fails.
pub fn configure_cache_httpfs(
    conn: &Connection,
    policy: &CachePolicy,
    default_directory: &Path,
) -> Result<()> {
    policy.validate()?;
    if let CachePolicy::OnDisk { directory, .. } = policy {
        let dir = directory.as_deref().unwrap_or(default_directory);
        std::fs::create_dir_all(dir)?;
    }
    let sql = policy.to_sql(default_directory)?;
    conn.execute_batch(&sql)?;
    Ok(())
}
