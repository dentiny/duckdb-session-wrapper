//! Target and connection option builders for opening `DuckDB` sessions.

use std::{fmt, path::PathBuf};

use crate::{
    attach::AttachConfig,
    cache_httpfs::CachePolicy,
    extension::ExtensionSpec,
    object_fs::{ObjectFsBackend, ObjectStorageMount},
    secret::{ObjectStoreSecret, S3SecretConfig},
};

/// Community extensions an S3-backed `duckdb_object_storage` mount needs:
/// `cache_httpfs` provides the `S3` secret type, `duckdb_object_storage` the filesystem.
const S3_OBJECT_STORAGE_EXTENSIONS: [&str; 2] = ["cache_httpfs", "duckdb_object_storage"];

/// Where a `DuckDB` database is stored.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DatabaseTarget {
    /// In-memory `DuckDB` instance (`:memory:`).
    InMemory,
    /// Local filesystem `DuckDB` file.
    Local(PathBuf),
    /// Disposable on-disk `DuckDB` database inside a private temporary directory,
    /// removed automatically when the connection and all of its clones are dropped.
    Temporary,
}

impl fmt::Display for DatabaseTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InMemory => write!(f, ":memory:"),
            Self::Local(path) => write!(f, "{}", path.display()),
            Self::Temporary => write!(f, ":temporary:"),
        }
    }
}

/// Access mode of the database instance a [`crate::ManagedConnection`] opens.
///
/// This covers the primary database only. Attached catalogs set their own mode via
/// [`ConnectionOptions::mount_read_only`] and [`AttachConfig::read_only`].
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum AccessMode {
    /// Open the database for reads and writes.
    #[default]
    ReadWrite,
    /// Open the database read-only. Only valid for [`DatabaseTarget::Local`], since
    /// in-memory and temporary databases are created on open.
    ReadOnly,
}

/// Memory and thread budget of a `DuckDB` instance. Unset fields keep `DuckDB`'s
/// defaults.
///
/// Kept apart from the rest of [`ConnectionOptions`] so applications can expose it
/// as user configuration and apply it to every connection they open.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ResourceLimits {
    /// `DuckDB` `max_memory` setting (e.g. `"512MB"`, `"4GB"`).
    pub memory_limit: Option<String>,
    /// `DuckDB` `threads` setting.
    pub threads: Option<i64>,
}

impl ResourceLimits {
    /// Create limits that keep `DuckDB`'s defaults.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Set `DuckDB` `max_memory` (e.g. `"512MB"`, `"4GB"`).
    #[must_use]
    pub fn memory_limit(mut self, limit: impl Into<String>) -> Self {
        self.memory_limit = Some(limit.into());
        self
    }

    /// Set `DuckDB` worker thread count.
    #[must_use]
    pub const fn threads(mut self, threads: i64) -> Self {
        self.threads = Some(threads);
        self
    }
}

/// Options applied when opening a [`crate::ManagedConnection`].
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ConnectionOptions {
    /// Access mode of the primary database.
    pub access_mode: AccessMode,
    /// Attach [`Self::object_storage`] in `READ_ONLY` mode.
    pub mount_read_only: bool,
    /// `DuckDB` memory and thread budget.
    pub resource_limits: ResourceLimits,
    /// Explicit spill directory. When `None`, [`crate::ManagedConnection`] creates
    /// and retains a private temporary directory for the lifetime of the connection
    /// and its clones.
    pub temp_directory: Option<PathBuf>,
    /// Optional `enable_external_file_cache` `DuckDB` config toggle.
    pub enable_external_file_cache: Option<bool>,
    /// When `true`, runs `SET errors_as_json = true` on the opened connection and
    /// re-applies it on every [`crate::ManagedConnection::try_clone`].
    pub errors_as_json: bool,
    /// Additional `DuckDB` extensions to install and load after opening.
    pub extensions: Vec<ExtensionSpec>,
    /// Object store secrets to create on the connection.
    pub object_store_secrets: Vec<ObjectStoreSecret>,
    /// Optional `cache_httpfs` policy applied on the connection.
    ///
    /// Expects `cache_httpfs` to be installed and loaded beforehand (for example
    /// via [`Self::with_extension`] or [`Self::init_sql`]).
    pub cache_policy: Option<CachePolicy>,
    /// Optional `duckdb_object_storage` database attached after opening.
    pub object_storage: Option<ObjectStorageMount>,
    /// Databases attached in order after `init_sql` and `object_storage`.
    pub attachments: Vec<AttachConfig>,
    /// Additional raw `DuckDB` `Config` key-value pairs applied before opening
    /// (e.g. `storage_compatibility_version`, `extension_directory`).
    pub config_options: Vec<(String, String)>,
    /// Optional trusted SQL executed after session options and before
    /// extensions, `cache_httpfs`, object store secrets, and attachments.
    pub init_sql: Option<String>,
    /// Optional trusted SQL executed on initial open (after attachments) and
    /// replayed on every [`crate::ManagedConnection::try_clone`] after restoring
    /// `search_path`.
    ///
    /// Useful for session-scoped `SET` options, temporary macros, or temporary
    /// views that `DuckDB` does not carry across cloned connections.
    pub session_init_sql: Option<String>,
}

impl ConnectionOptions {
    /// Create default writable connection options.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the access mode of the primary database.
    #[must_use]
    pub const fn access_mode(mut self, access_mode: AccessMode) -> Self {
        self.access_mode = access_mode;
        self
    }

    /// Attach the `duckdb_object_storage` mount in `READ_ONLY` mode.
    #[must_use]
    pub const fn mount_read_only(mut self, read_only: bool) -> Self {
        self.mount_read_only = read_only;
        self
    }

    /// Replace the memory and thread budget.
    #[must_use]
    pub fn resource_limits(mut self, limits: ResourceLimits) -> Self {
        self.resource_limits = limits;
        self
    }

    /// Set `DuckDB` `max_memory` (e.g. `"512MB"`, `"4GB"`).
    #[must_use]
    pub fn memory_limit(mut self, limit: impl Into<String>) -> Self {
        self.resource_limits.memory_limit = Some(limit.into());
        self
    }

    /// Set `DuckDB` worker thread count.
    #[must_use]
    pub const fn threads(mut self, threads: i64) -> Self {
        self.resource_limits.threads = Some(threads);
        self
    }

    /// Set an explicit spill `temp_directory`.
    #[must_use]
    pub fn temp_directory(mut self, dir: impl Into<PathBuf>) -> Self {
        self.temp_directory = Some(dir.into());
        self
    }

    /// Set `DuckDB`'s `enable_external_file_cache` configuration option.
    #[must_use]
    pub const fn enable_external_file_cache(mut self, enable: bool) -> Self {
        self.enable_external_file_cache = Some(enable);
        self
    }

    /// Enable structured JSON errors (`SET errors_as_json = true`).
    #[must_use]
    pub const fn errors_as_json(mut self, enable: bool) -> Self {
        self.errors_as_json = enable;
        self
    }

    /// Append an extension to install and load when opening the connection.
    #[must_use]
    pub fn with_extension(mut self, spec: ExtensionSpec) -> Self {
        self.extensions.push(spec);
        self
    }

    /// Append an object store secret to create on the connection.
    #[must_use]
    pub fn with_object_store_secret(mut self, secret: impl Into<ObjectStoreSecret>) -> Self {
        self.object_store_secrets.push(secret.into());
        self
    }

    /// Configure a `cache_httpfs` policy on the connection.
    #[must_use]
    pub fn with_cache_policy(mut self, policy: CachePolicy) -> Self {
        self.cache_policy = Some(policy);
        self
    }

    /// Attach a `duckdb_object_storage` (`duckdb_objfs://`) database when opening.
    #[must_use]
    pub fn with_object_storage(
        mut self,
        db_name: impl Into<String>,
        backend: ObjectFsBackend,
    ) -> Self {
        self.object_storage = Some(ObjectStorageMount::new(db_name, backend));
        self
    }

    /// Attach a `duckdb_object_storage` database using an explicit [`ObjectStorageMount`]
    /// (for example, to customize the catalog alias).
    #[must_use]
    pub fn with_object_storage_mount(mut self, mount: ObjectStorageMount) -> Self {
        self.object_storage = Some(mount);
        self
    }

    /// Attach an S3-backed `duckdb_object_storage` `mount` together with everything it
    /// needs: `secret` is scoped to the mount's `s3://bucket/root` (unless it already
    /// has a scope) and the `cache_httpfs` and `duckdb_object_storage` extensions are
    /// registered unless already present.
    #[must_use]
    pub fn with_s3_object_storage(
        mut self,
        mount: ObjectStorageMount,
        mut secret: S3SecretConfig,
    ) -> Self {
        if secret.scope.is_none() {
            secret.scope = mount.s3_scope();
        }
        for name in S3_OBJECT_STORAGE_EXTENSIONS {
            if !self.extensions.iter().any(|spec| spec.name == name) {
                self.extensions.push(ExtensionSpec::community(name));
            }
        }
        self.with_object_store_secret(secret)
            .with_object_storage_mount(mount)
    }

    /// Append a database to `ATTACH` after opening; may be called repeatedly.
    #[must_use]
    pub fn with_attachment(mut self, config: impl Into<AttachConfig>) -> Self {
        self.attachments.push(config.into());
        self
    }

    /// Append a raw `DuckDB` `Config` option applied before opening the database.
    #[must_use]
    pub fn with_config(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.config_options.push((key.into(), value.into()));
        self
    }

    /// Set optional trusted initialization SQL executed before extensions,
    /// `cache_httpfs`, object store secrets, and attachments.
    #[must_use]
    pub fn init_sql(mut self, sql: impl Into<String>) -> Self {
        self.init_sql = Some(sql.into());
        self
    }

    /// Set optional trusted session SQL executed on initial open (after attachments)
    /// and replayed on every [`crate::ManagedConnection::try_clone`].
    #[must_use]
    pub fn session_init_sql(mut self, sql: impl Into<String>) -> Self {
        self.session_init_sql = Some(sql.into());
        self
    }
}
