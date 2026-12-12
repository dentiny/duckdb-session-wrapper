//! `duckdb_object_storage` (`duckdb_objfs://`, `SlateDB`-backed) configuration.

use std::{
    fmt::{self, Write as _},
    path::{Path, PathBuf},
};

use duckdb::Connection;

use crate::{
    cache::{CachePolicy, configure_cache_httpfs},
    error::{Error, Result},
    extension::load_community_extension,
    secret::{S3Credentials, S3SecretConfig},
    sql::{quote_ident, quote_path, quote_str},
};

/// Default catalog alias used when attaching a `duckdb_objfs://` database.
pub const DEFAULT_ATTACH_ALIAS: &str = "obj";

/// Storage backend for a `duckdb_object_storage` (`SlateDB`) database.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ObjectFsBackend {
    /// S3 or S3-compatible object storage backend.
    S3 {
        /// Object storage bucket name.
        bucket: String,
        /// Key prefix inside the bucket (empty string for bucket root).
        root: String,
        /// S3 region (e.g. `us-east-1`, `us-ashburn-1`).
        region: String,
        /// Optional S3-compatible endpoint URL or host.
        endpoint: Option<String>,
        /// Credential provider configuration.
        credentials: S3Credentials,
    },
    /// Local filesystem directory backend (useful for local development and tests).
    Local {
        /// Root directory on the local filesystem.
        root: PathBuf,
    },
}

/// Configuration for a `DuckDB` database stored via `duckdb_object_storage` (`duckdb_objfs://`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ObjectStorageConfig {
    /// Logical `DuckDB` filename inside `duckdb_objfs://` (e.g. `metadata.duckdb`).
    pub db_name: String,
    /// `DuckDB` catalog alias used in `ATTACH ... AS <alias>; USE <alias>;`.
    pub attach_alias: String,
    /// Underlying object store backend.
    pub backend: ObjectFsBackend,
    /// Optional `cache_httpfs` policy applied when using an S3 backend.
    pub cache_policy: Option<CachePolicy>,
}

impl ObjectStorageConfig {
    /// Create an S3-backed `duckdb_object_storage` configuration.
    #[must_use]
    pub fn s3(
        db_name: impl Into<String>,
        bucket: impl Into<String>,
        root: impl Into<String>,
        region: impl Into<String>,
    ) -> Self {
        Self {
            db_name: db_name.into(),
            attach_alias: DEFAULT_ATTACH_ALIAS.to_owned(),
            backend: ObjectFsBackend::S3 {
                bucket: bucket.into(),
                root: root.into(),
                region: region.into(),
                endpoint: None,
                credentials: S3Credentials::aws_env(),
            },
            cache_policy: None,
        }
    }

    /// Create a local-directory-backed `duckdb_object_storage` configuration.
    #[must_use]
    pub fn local(db_name: impl Into<String>, root: impl Into<PathBuf>) -> Self {
        Self {
            db_name: db_name.into(),
            attach_alias: DEFAULT_ATTACH_ALIAS.to_owned(),
            backend: ObjectFsBackend::Local { root: root.into() },
            cache_policy: None,
        }
    }

    /// Set the S3-compatible endpoint (no-op if backend is [`ObjectFsBackend::Local`]).
    #[must_use]
    pub fn with_endpoint(mut self, endpoint: impl Into<String>) -> Self {
        if let ObjectFsBackend::S3 {
            endpoint: ref mut ep,
            ..
        } = self.backend
        {
            *ep = Some(endpoint.into());
        }
        self
    }

    /// Override S3 credentials (no-op if backend is [`ObjectFsBackend::Local`]).
    #[must_use]
    pub fn with_credentials(mut self, credentials: S3Credentials) -> Self {
        if let ObjectFsBackend::S3 {
            credentials: ref mut creds,
            ..
        } = self.backend
        {
            *creds = credentials;
        }
        self
    }

    /// Override the `DuckDB` catalog alias used when attaching (defaults to `"obj"`).
    #[must_use]
    pub fn with_attach_alias(mut self, alias: impl Into<String>) -> Self {
        self.attach_alias = alias.into();
        self
    }

    /// Configure a `cache_httpfs` policy for S3-backed object storage reads.
    #[must_use]
    pub fn with_cache_policy(mut self, policy: CachePolicy) -> Self {
        self.cache_policy = Some(policy);
        self
    }

    /// Render the SQL required to configure secrets, `duckdb_objfs_*` settings,
    /// and `ATTACH`/`USE` the target database.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `db_name`, `attach_alias`, `bucket`,
    /// or `region` is invalid.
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
            ObjectFsBackend::S3 {
                bucket,
                root,
                region,
                endpoint,
                credentials,
            } => {
                if bucket.trim().is_empty() {
                    return Err(Error::invalid_config(
                        "object storage S3 bucket must be non-empty",
                    ));
                }
                let trimmed_root = root.trim_matches('/');
                let scope = if trimmed_root.is_empty() {
                    format!("s3://{bucket}")
                } else {
                    format!("s3://{bucket}/{trimmed_root}")
                };
                let mut secret = S3SecretConfig::new("duckdb_objfs_s3", region)
                    .with_scope(scope)
                    .with_credentials(credentials.clone());
                if let Some(ep) = endpoint.as_deref().filter(|s| !s.is_empty()) {
                    secret = secret.with_endpoint(ep);
                }
                sql.push_str(&secret.to_sql()?);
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

    /// Force-install and load `duckdb_object_storage` (and apply any configured
    /// `cache_httpfs` policy for S3 backends), then attach this database on `conn`.
    ///
    /// # Errors
    ///
    /// Returns an error if extension loading, cache configuration, or attaching fails.
    pub fn attach(
        &self,
        conn: &Connection,
        read_only: bool,
        default_cache_dir: &Path,
    ) -> Result<()> {
        if matches!(self.backend, ObjectFsBackend::S3 { .. })
            && let Some(policy) = &self.cache_policy
        {
            configure_cache_httpfs(conn, policy, default_cache_dir)?;
        }
        load_community_extension(conn, "duckdb_object_storage")?;
        let sql = self.setup_sql(read_only)?;
        conn.execute_batch(&sql).map_err(|source| {
            // Avoid leaking static secret credentials if any were embedded.
            if matches!(
                self.backend,
                ObjectFsBackend::S3 {
                    credentials: S3Credentials::Static { .. },
                    ..
                }
            ) {
                Error::init_sql()
            } else {
                Error::from(source)
            }
        })?;
        Ok(())
    }
}

impl fmt::Display for ObjectStorageConfig {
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
            ObjectFsBackend::S3 { bucket, root, .. } => {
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
