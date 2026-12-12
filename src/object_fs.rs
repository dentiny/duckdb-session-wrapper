//! `duckdb_object_storage` (`duckdb_objfs://`, `SlateDB`-backed) mount configuration.
//!
//! Object store credentials, endpoints, and `cache_httpfs` policies are configured
//! orthogonally on [`crate::ConnectionOptions`] via
//! [`crate::ConnectionOptions::with_object_store_secret`] and
//! [`crate::ConnectionOptions::with_cache_policy`].

use std::{
    fmt::{self, Write as _},
    path::PathBuf,
};

use duckdb::Connection;

use crate::{
    error::{Error, Result},
    extension::{ExtensionSpec, load_extension_if_needed},
    sql::{quote_ident, quote_path, quote_str},
};

/// Default catalog alias used when attaching a `duckdb_objfs://` database.
pub const DEFAULT_ATTACH_ALIAS: &str = "obj";

/// Storage backend for a `duckdb_object_storage` (`SlateDB`) database.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ObjectFsBackend {
    /// S3 or S3-compatible object storage backend.
    ///
    /// Configure credentials, region, and endpoint via
    /// [`crate::ConnectionOptions::with_object_store_secret`].
    S3 {
        /// Object storage bucket name.
        bucket: String,
        /// Key prefix inside the bucket (empty string for bucket root).
        root: String,
    },
    /// Local filesystem directory backend (useful for local development and tests).
    Local {
        /// Root directory on the local filesystem.
        root: PathBuf,
    },
}

/// Mount specification for a `duckdb_object_storage` (`duckdb_objfs://`) database.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ObjectStorageMount {
    /// Logical `DuckDB` filename inside `duckdb_objfs://` (e.g. `metadata.duckdb`).
    pub db_name: String,
    /// `DuckDB` catalog alias used in `ATTACH ... AS <alias>; USE <alias>;`.
    pub attach_alias: String,
    /// Underlying object store backend.
    pub backend: ObjectFsBackend,
}

impl ObjectStorageMount {
    /// Create a mount using the default catalog alias (`"obj"`).
    #[must_use]
    pub fn new(db_name: impl Into<String>, backend: ObjectFsBackend) -> Self {
        Self {
            db_name: db_name.into(),
            attach_alias: DEFAULT_ATTACH_ALIAS.to_owned(),
            backend,
        }
    }

    /// Override the `DuckDB` catalog alias used when attaching (defaults to `"obj"`).
    #[must_use]
    pub fn with_attach_alias(mut self, alias: impl Into<String>) -> Self {
        self.attach_alias = alias.into();
        self
    }

    /// Return the matching `s3://...` secret `SCOPE` for an [`ObjectFsBackend::S3`] mount.
    ///
    /// Returns `None` for [`ObjectFsBackend::Local`] mounts or if the S3 bucket name is blank.
    #[must_use]
    pub fn s3_scope(&self) -> Option<String> {
        match &self.backend {
            ObjectFsBackend::S3 { bucket, root } => {
                if bucket.trim().is_empty() {
                    return None;
                }
                let trimmed = root.trim_matches('/');
                if trimmed.is_empty() {
                    Some(format!("s3://{bucket}"))
                } else {
                    Some(format!("s3://{bucket}/{trimmed}"))
                }
            }
            ObjectFsBackend::Local { .. } => None,
        }
    }

    /// Render the `SET duckdb_objfs_*` and `ATTACH`/`USE` SQL statements.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `db_name`, `attach_alias`, or `bucket` is invalid.
    pub fn setup_sql(&self, read_only: bool) -> Result<String> {
        let db_name = self.db_name.trim_start_matches('/');
        if db_name.is_empty() {
            return Err(Error::invalid_config(
                "object storage db_name must be non-empty",
            ));
        }
        if self.attach_alias.trim().is_empty() || self.attach_alias.contains('\0') {
            return Err(Error::invalid_config(
                "object storage attach_alias must be non-empty and contain no NUL",
            ));
        }

        let mut sql = String::new();
        match &self.backend {
            ObjectFsBackend::Local { root } => {
                let _ = writeln!(sql, "SET duckdb_objfs_backend = 'local';");
                let _ = writeln!(sql, "SET duckdb_objfs_root = '{}';", quote_path(root));
            }
            ObjectFsBackend::S3 { bucket, root } => {
                if bucket.trim().is_empty() {
                    return Err(Error::invalid_config(
                        "object storage S3 bucket must be non-empty",
                    ));
                }
                let trimmed_root = root.trim_matches('/');
                let _ = writeln!(sql, "SET duckdb_objfs_backend = 's3';");
                let _ = writeln!(sql, "SET duckdb_objfs_bucket = '{}';", quote_str(bucket));
                if !trimmed_root.is_empty() {
                    let _ = writeln!(
                        sql,
                        "SET duckdb_objfs_root = '{}';",
                        quote_str(trimmed_root)
                    );
                }
            }
        }

        let alias = quote_ident(&self.attach_alias);
        let opts = if read_only { " (READ_ONLY)" } else { "" };
        let _ = writeln!(
            sql,
            "ATTACH 'duckdb_objfs://{}' AS {alias}{opts};",
            quote_str(db_name)
        );
        let _ = writeln!(sql, "USE {alias};");
        Ok(sql)
    }

    /// Render the SQL to cleanly switch away from and detach this database.
    #[must_use]
    pub fn detach_sql(&self) -> String {
        format!("USE memory; DETACH {};", quote_ident(&self.attach_alias))
    }

    /// Ensure `duckdb_object_storage` is loaded (force-installing if not yet loaded),
    /// then attach this database on `conn`.
    ///
    /// # Errors
    ///
    /// Returns an error if extension loading or attaching fails.
    pub fn attach(&self, conn: &Connection, read_only: bool) -> Result<()> {
        load_extension_if_needed(conn, &ExtensionSpec::community("duckdb_object_storage"))?;
        let sql = self.setup_sql(read_only)?;
        conn.execute_batch(&sql)?;
        Ok(())
    }
}

impl fmt::Display for ObjectStorageMount {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.backend {
            ObjectFsBackend::Local { root } => {
                write!(
                    f,
                    "duckdb_objfs://{} (local:{})",
                    self.db_name,
                    root.display()
                )
            }
            ObjectFsBackend::S3 { bucket, root } => {
                let trimmed = root.trim_matches('/');
                if trimmed.is_empty() {
                    write!(f, "duckdb_objfs://{} (s3://{bucket})", self.db_name)
                } else {
                    write!(
                        f,
                        "duckdb_objfs://{} (s3://{bucket}/{trimmed})",
                        self.db_name
                    )
                }
            }
        }
    }
}
