//! Managed `DuckDB` connection lifecycle with owned scratch storage and safe cloning.

use std::{
    ops::{Deref, DerefMut},
    path::{Path, PathBuf},
    sync::Arc,
};

use duckdb::{Config, Connection};

use crate::{
    attach::{AttachConfig, attach_database},
    cache_httpfs::{CachePolicy, configure_cache_httpfs},
    config::{AccessMode, ConnectionOptions, DatabaseTarget},
    error::{Error, Result},
    extension::load_extension,
    object_fs::{ObjectStorageMount, attach_object_storage},
    sql::{quote_ident, quote_str},
};

/// A `DuckDB` [`Connection`] paired with optional owned scratch storage.
///
/// Cloning via [`Self::try_clone`] preserves `DuckDB`'s `search_path` (which `DuckDB`
/// resets on clone), re-applies session-level settings such as `errors_as_json`,
/// and shares ownership of any temporary scratch directory so spill and temporary
/// database files remain valid until the last cloned connection closes.
pub struct ManagedConnection {
    // Drop order matters: close the DuckDB connection before removing temp files.
    connection: Connection,
    scratch_dir: Option<Arc<tempfile::TempDir>>,
    default_cache_dir: PathBuf,
    primary_catalog: String,
    attached_aliases: Vec<String>,
    options: ConnectionOptions,
}

impl ManagedConnection {
    /// Open a connection to any [`DatabaseTarget`].
    ///
    /// # Errors
    ///
    /// Returns an error if configuration, scratch directory creation, opening the
    /// database, loading extensions, or running `init_sql` fails.
    pub fn open(target: &DatabaseTarget, options: &ConnectionOptions) -> Result<Self> {
        match target {
            DatabaseTarget::InMemory => Self::open_in_memory(options),
            DatabaseTarget::Local(path) => Self::open_local(path, options),
            DatabaseTarget::Temporary => Self::open_temporary(options),
        }
    }

    /// Open an in-memory `DuckDB` database.
    ///
    /// # Errors
    ///
    /// Returns an error if opening the database or running post-open setup fails.
    pub fn open_in_memory(options: &ConnectionOptions) -> Result<Self> {
        require_read_write(options, "in-memory")?;
        let prepared = build_duckdb_config(options)?;
        let connection = Connection::open_in_memory_with_flags(prepared.config)?;
        let primary_catalog = query_current_database(&connection)?;
        let default_cache_dir = prepared.scratch_root.join("cache");

        apply_common_setup(&connection, options, &default_cache_dir)?;
        let attached_aliases = apply_attachments(&connection, options)?;
        apply_session_init_sql(&connection, options)?;

        Ok(Self {
            connection,
            scratch_dir: prepared.scratch_dir,
            default_cache_dir,
            primary_catalog,
            attached_aliases,
            options: options.clone(),
        })
    }

    /// Open a local filesystem `DuckDB` database.
    ///
    /// # Errors
    ///
    /// Returns an error if opening the database or running post-open setup fails.
    pub fn open_local(path: impl AsRef<Path>, options: &ConnectionOptions) -> Result<Self> {
        let prepared = build_duckdb_config(options)?;
        let connection = Connection::open_with_flags(path, prepared.config)?;
        let primary_catalog = query_current_database(&connection)?;
        let default_cache_dir = prepared.scratch_root.join("cache");

        apply_common_setup(&connection, options, &default_cache_dir)?;
        let attached_aliases = apply_attachments(&connection, options)?;
        apply_session_init_sql(&connection, options)?;

        Ok(Self {
            connection,
            scratch_dir: prepared.scratch_dir,
            default_cache_dir,
            primary_catalog,
            attached_aliases,
            options: options.clone(),
        })
    }

    /// Open a disposable on-disk `DuckDB` database inside a private temporary directory.
    ///
    /// Both the database file and spill files are automatically deleted when this
    /// connection and all of its clones are dropped.
    ///
    /// # Errors
    ///
    /// Returns an error if creating the temporary directory or opening `DuckDB` fails.
    pub fn open_temporary(options: &ConnectionOptions) -> Result<Self> {
        require_read_write(options, "temporary")?;
        let scratch = Arc::new(tempfile::tempdir()?);
        let mut opts = options.clone();
        let has_custom_temp_dir = opts.temp_directory.is_some();
        if !has_custom_temp_dir {
            opts.temp_directory = Some(scratch.path().join("spill"));
        }
        let prepared = build_duckdb_config(&opts)?;
        let db_path = scratch.path().join("temporary.duckdb");
        let connection = Connection::open_with_flags(db_path, prepared.config)?;
        let primary_catalog = query_current_database(&connection)?;
        let default_cache_dir = if has_custom_temp_dir {
            prepared.scratch_root.join("cache")
        } else {
            scratch.path().join("cache")
        };

        apply_common_setup(&connection, &opts, &default_cache_dir)?;
        let attached_aliases = apply_attachments(&connection, &opts)?;
        apply_session_init_sql(&connection, &opts)?;

        Ok(Self {
            connection,
            scratch_dir: Some(scratch),
            default_cache_dir,
            primary_catalog,
            attached_aliases,
            options: opts,
        })
    }

    /// Return the [`ConnectionOptions`] used to open this connection.
    #[must_use]
    pub const fn options(&self) -> &ConnectionOptions {
        &self.options
    }

    /// Return the owned temporary scratch directory path, if this connection created one.
    #[must_use]
    pub fn scratch_dir(&self) -> Option<&Path> {
        self.scratch_dir.as_deref().map(tempfile::TempDir::path)
    }

    /// Return the default on-disk `cache_httpfs` directory associated with this connection.
    #[must_use]
    pub fn default_cache_dir(&self) -> &Path {
        &self.default_cache_dir
    }

    /// Apply `policy` for `cache_httpfs` on this connection.
    ///
    /// Expects `cache_httpfs` to be installed and loaded beforehand.
    ///
    /// # Errors
    ///
    /// Returns an error if validating `policy`, creating the cache directory,
    /// or applying the settings fails.
    pub fn configure_cache_httpfs(&self, policy: &CachePolicy) -> Result<()> {
        configure_cache_httpfs(&self.connection, policy, &self.default_cache_dir)
    }

    /// Attach a `duckdb_object_storage` (`duckdb_objfs://`) catalog on this connection.
    ///
    /// The alias is recorded so [`Self::detach_and_close`] cleanly detaches it.
    ///
    /// # Errors
    ///
    /// Returns an error if extension loading or attaching fails.
    pub fn attach_object_storage(
        &mut self,
        mount: &ObjectStorageMount,
        read_only: bool,
    ) -> Result<()> {
        attach_object_storage(&self.connection, mount, read_only)?;
        self.attached_aliases.push(mount.attach_alias.clone());
        Ok(())
    }

    /// `ATTACH` a database described by `config` on this connection.
    ///
    /// The alias is recorded so [`Self::detach_and_close`] cleanly detaches it.
    ///
    /// # Errors
    ///
    /// Returns an error if `config` is invalid or `DuckDB` fails to attach.
    pub fn attach(&mut self, config: &AttachConfig) -> Result<()> {
        attach_database(&self.connection, config)?;
        self.attached_aliases.push(config.alias.clone());
        Ok(())
    }

    /// `DETACH` the catalog `alias`, switching back to the primary catalog first
    /// if `alias` is the current one.
    ///
    /// # Errors
    ///
    /// Returns an error if switching catalogs or detaching fails.
    pub fn detach(&mut self, alias: &str) -> Result<()> {
        if query_current_database(&self.connection)? == alias {
            self.connection
                .execute_batch(&format!("USE {};", quote_ident(&self.primary_catalog)))?;
        }
        self.connection
            .execute_batch(&format!("DETACH {};", quote_ident(alias)))?;
        self.attached_aliases.retain(|attached| attached != alias);
        Ok(())
    }

    /// Clone this connection against the same underlying `DuckDB` instance.
    ///
    /// Preserves the current `search_path`, re-applies session-level options
    /// (such as `errors_as_json`), and retains the shared temporary scratch directory.
    /// Clones do not inherit ownership of `attached_aliases` so calling
    /// [`Self::detach_and_close`] on a clone will not detach catalogs still in use
    /// by the original connection or sibling clones.
    ///
    /// # Errors
    ///
    /// Returns an error if `DuckDB` fails to query `search_path` or clone the connection.
    pub fn try_clone(&self) -> Result<Self> {
        let search_path: String =
            self.connection
                .query_row("SELECT current_setting('search_path')", [], |row| {
                    row.get(0)
                })?;
        let connection = self.connection.try_clone()?;
        let options = self.options.clone();
        apply_session_options(&connection, &options)?;
        connection.execute_batch(&format!("SET search_path = '{}';", quote_str(&search_path)))?;
        apply_session_init_sql(&connection, &options)?;
        Ok(Self {
            connection,
            scratch_dir: self.scratch_dir.clone(),
            default_cache_dir: self.default_cache_dir.clone(),
            primary_catalog: self.primary_catalog.clone(),
            attached_aliases: Vec::new(),
            options,
        })
    }

    /// Switch back to the primary catalog and `DETACH` any catalogs attached by this connection before closing.
    ///
    /// # Errors
    ///
    /// Returns an error if detaching or closing the `DuckDB` connection fails.
    pub fn detach_and_close(self) -> Result<()> {
        if !self.attached_aliases.is_empty() {
            self.connection
                .execute_batch(&format!("USE {};", quote_ident(&self.primary_catalog)))?;
            for alias in self.attached_aliases.iter().rev() {
                self.connection
                    .execute_batch(&format!("DETACH {};", quote_ident(alias)))?;
            }
        }
        self.close()
    }

    /// Explicitly close the `DuckDB` connection and release any owned scratch directory.
    ///
    /// # Errors
    ///
    /// Returns an error if `DuckDB` reports an error while closing.
    pub fn close(self) -> Result<()> {
        let result = self
            .connection
            .close()
            .map_err(|(_, source)| Error::from(source));
        drop(self.scratch_dir);
        result
    }

    /// Open a streaming Arrow [`ArrowAppender`](crate::appender::ArrowAppender)
    /// targeting `target`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `target` is invalid, or
    /// [`Error::DuckDb`] if opening the appender fails.
    #[cfg(feature = "appender-arrow")]
    pub fn arrow_appender<'a>(
        &self,
        target: impl Into<crate::appender::TableTarget<'a>>,
    ) -> Result<crate::appender::ArrowAppender<'_>> {
        crate::appender::ArrowAppender::new(&self.connection, target)
    }

    /// Append a single Arrow `RecordBatch` into `target` and flush explicitly,
    /// returning the number of rows written.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `target` is invalid, or
    /// [`Error::DuckDb`] if opening the appender, appending the batch, or
    /// flushing fails.
    #[cfg(feature = "appender-arrow")]
    pub fn append_record_batch<'a>(
        &self,
        target: impl Into<crate::appender::TableTarget<'a>>,
        batch: duckdb::arrow::record_batch::RecordBatch,
    ) -> Result<usize> {
        crate::appender::append_record_batch(&self.connection, target, batch)
    }

    /// Append every Arrow `RecordBatch` from `batches` into `target` on a
    /// single appender and flush explicitly, returning the total number of rows
    /// written.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `target` is invalid, or
    /// [`Error::DuckDb`] if opening the appender, appending any batch, or
    /// flushing fails.
    #[cfg(feature = "appender-arrow")]
    pub fn append_record_batches<'a>(
        &self,
        target: impl Into<crate::appender::TableTarget<'a>>,
        batches: impl IntoIterator<Item = duckdb::arrow::record_batch::RecordBatch>,
    ) -> Result<usize> {
        crate::appender::append_record_batches(&self.connection, target, batches)
    }
}

impl Deref for ManagedConnection {
    type Target = Connection;

    fn deref(&self) -> &Self::Target {
        &self.connection
    }
}

impl DerefMut for ManagedConnection {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.connection
    }
}

struct PreparedConfig {
    config: Config,
    scratch_dir: Option<Arc<tempfile::TempDir>>,
    scratch_root: PathBuf,
}

fn require_read_write(options: &ConnectionOptions, kind: &str) -> Result<()> {
    if options.access_mode == AccessMode::ReadOnly {
        return Err(Error::invalid_config(format!(
            "a {kind} database cannot be opened with read-only access mode"
        )));
    }
    Ok(())
}

fn build_duckdb_config(options: &ConnectionOptions) -> Result<PreparedConfig> {
    let mut config = Config::default();

    if let Some(limit) = &options.resource_limits.memory_limit {
        config = config.max_memory(limit)?;
    }
    if let Some(threads) = options.resource_limits.threads {
        config = config.threads(threads)?;
    }
    if options.access_mode == AccessMode::ReadOnly {
        config = config.access_mode(duckdb::AccessMode::ReadOnly)?;
    }
    if let Some(enable) = options.enable_external_file_cache {
        config = config.with("enable_external_file_cache", enable.to_string())?;
    }
    for (key, value) in &options.config_options {
        config = config.with(key, value)?;
    }

    let (scratch_dir, scratch_root) = if let Some(dir) = &options.temp_directory {
        std::fs::create_dir_all(dir)?;
        config = config.with("temp_directory", dir.to_string_lossy().as_ref())?;
        (None, dir.clone())
    } else {
        let dir = Arc::new(tempfile::tempdir()?);
        let spill = dir.path().join("spill");
        config = config.with("temp_directory", spill.to_string_lossy().as_ref())?;
        let root = dir.path().to_path_buf();
        (Some(dir), root)
    };

    Ok(PreparedConfig {
        config,
        scratch_dir,
        scratch_root,
    })
}

/// Apply session-level [`ConnectionOptions`] to a `DuckDB` connection.
///
/// Called both on initial open and when cloning a connection via
/// [`ManagedConnection::try_clone`].
fn apply_session_options(conn: &Connection, options: &ConnectionOptions) -> Result<()> {
    if options.errors_as_json {
        conn.execute_batch("SET errors_as_json = true;")?;
    }
    Ok(())
}

fn apply_common_setup(
    conn: &Connection,
    options: &ConnectionOptions,
    default_cache_dir: &Path,
) -> Result<()> {
    apply_session_options(conn, options)?;
    // Run init_sql before installing extensions, configuring cache_httpfs, or
    // creating secrets so caller-configured network/repository settings take effect first.
    apply_init_sql(conn, options)?;
    for spec in &options.extensions {
        load_extension(conn, spec)?;
    }
    if let Some(policy) = &options.cache_policy {
        configure_cache_httpfs(conn, policy, default_cache_dir)?;
    }
    for secret in &options.object_store_secrets {
        secret.apply(conn)?;
    }
    Ok(())
}

fn apply_init_sql(conn: &Connection, options: &ConnectionOptions) -> Result<()> {
    if let Some(sql) = &options.init_sql {
        // DuckDB errors may echo SQL containing credentials; omit raw SQL text.
        conn.execute_batch(sql).map_err(|_| Error::init_sql())?;
    }
    Ok(())
}

fn apply_session_init_sql(conn: &Connection, options: &ConnectionOptions) -> Result<()> {
    if let Some(sql) = &options.session_init_sql {
        // DuckDB errors may echo SQL containing credentials; omit raw SQL text.
        conn.execute_batch(sql).map_err(|_| Error::init_sql())?;
    }
    Ok(())
}

fn query_current_database(conn: &Connection) -> Result<String> {
    let catalog: String = conn.query_row("SELECT current_database()", [], |row| row.get(0))?;
    Ok(catalog)
}

fn apply_attachments(conn: &Connection, options: &ConnectionOptions) -> Result<Vec<String>> {
    let mut aliases = Vec::new();
    if let Some(mount) = &options.object_storage {
        attach_object_storage(conn, mount, options.mount_read_only)?;
        aliases.push(mount.attach_alias.clone());
    }
    for cfg in &options.attachments {
        attach_database(conn, cfg)?;
        aliases.push(cfg.alias.clone());
    }
    Ok(aliases)
}

#[cfg(all(test, feature = "bundled"))]
mod tests {
    use super::*;
    use crate::config::ResourceLimits;

    #[test]
    fn open_in_memory_and_clone_preserve_session_state() {
        let options = ConnectionOptions::new()
            .errors_as_json(true)
            .enable_external_file_cache(false)
            .init_sql("CREATE SCHEMA app; CREATE TABLE app.items (id INT); INSERT INTO app.items VALUES (42);")
            .session_init_sql("SET VARIABLE session_tag = 'cloned_ok';");

        let conn = ManagedConnection::open(&DatabaseTarget::InMemory, &options).unwrap();
        conn.execute_batch("SET search_path = 'app';").unwrap();

        let ext_cache: bool = conn
            .query_row(
                "SELECT current_setting('enable_external_file_cache')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(!ext_cache);

        let clone = conn.try_clone().unwrap();
        let val: i32 = clone
            .query_row("SELECT id FROM items", [], |r| r.get(0))
            .unwrap();
        assert_eq!(val, 42);

        let tag: String = clone
            .query_row("SELECT getvariable('session_tag')", [], |r| r.get(0))
            .unwrap();
        assert_eq!(tag, "cloned_ok");

        let json_err: bool = clone
            .query_row("SELECT current_setting('errors_as_json')", [], |r| r.get(0))
            .unwrap();
        assert!(json_err);
    }

    #[test]
    fn resource_limits_reach_duckdb() {
        let limits = ResourceLimits::new().memory_limit("256MB").threads(3);
        let options = ConnectionOptions::new().resource_limits(limits.clone());
        assert_eq!(
            options,
            ConnectionOptions::new().memory_limit("256MB").threads(3)
        );

        let conn = ManagedConnection::open(&DatabaseTarget::InMemory, &options).unwrap();
        let threads: i64 = conn
            .query_row("SELECT current_setting('threads')", [], |r| r.get(0))
            .unwrap();
        assert_eq!(threads, 3);
        let max_memory: String = conn
            .query_row("SELECT current_setting('max_memory')", [], |r| r.get(0))
            .unwrap();
        assert!(max_memory.contains("MiB"), "{max_memory}");
    }

    #[test]
    fn open_temporary_retains_scratch_until_last_clone_drops() {
        let conn = ManagedConnection::open_temporary(&ConnectionOptions::new()).unwrap();
        let scratch = conn.scratch_dir().unwrap().to_path_buf();
        assert!(scratch.exists());

        let clone = conn.try_clone().unwrap();
        drop(conn);
        assert!(scratch.exists());

        drop(clone);
        assert!(!scratch.exists());
    }

    #[test]
    fn detach_and_close_works_for_in_memory_local_and_temporary() {
        let dir = tempfile::tempdir().unwrap();
        let attached_path = dir.path().join("attached.duckdb");
        {
            let seed =
                ManagedConnection::open_local(&attached_path, &ConnectionOptions::new()).unwrap();
            seed.execute_batch("CREATE TABLE t (v INT); INSERT INTO t VALUES (7);")
                .unwrap();
            seed.close().unwrap();
        }

        let attach_cfg = AttachConfig::new(attached_path.to_string_lossy(), "attached")
            .read_only(true)
            .use_catalog(true);

        // 1. InMemory primary catalog
        let mem = ManagedConnection::open_in_memory(
            &ConnectionOptions::new().with_attachment(attach_cfg.clone()),
        )
        .unwrap();
        let v: i32 = mem.query_row("SELECT v FROM t", [], |r| r.get(0)).unwrap();
        assert_eq!(v, 7);
        // Clone must not detach the owner's catalog when detach_and_close is called on it.
        let mem_clone = mem.try_clone().unwrap();
        mem_clone.detach_and_close().unwrap();
        let v_after: i32 = mem.query_row("SELECT v FROM t", [], |r| r.get(0)).unwrap();
        assert_eq!(v_after, 7);
        mem.detach_and_close().unwrap();

        // 2. Local primary catalog (not named `memory`)
        let local_path = dir.path().join("primary_local.duckdb");
        let local = ManagedConnection::open_local(
            &local_path,
            &ConnectionOptions::new().with_attachment(attach_cfg.clone()),
        )
        .unwrap();
        let v: i32 = local
            .query_row("SELECT v FROM t", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, 7);
        local.detach_and_close().unwrap();

        // 3. Temporary primary catalog (named `temporary`, not `memory`)
        let temp = ManagedConnection::open_temporary(
            &ConnectionOptions::new().with_attachment(attach_cfg),
        )
        .unwrap();
        let v: i32 = temp.query_row("SELECT v FROM t", [], |r| r.get(0)).unwrap();
        assert_eq!(v, 7);
        temp.detach_and_close().unwrap();
    }

    #[test]
    fn attaches_multiple_databases_and_detaches_individually() {
        let dir = tempfile::tempdir().unwrap();
        let source_path = dir.path().join("source.duckdb");
        let target_path = dir.path().join("target.duckdb");
        {
            let seed =
                ManagedConnection::open_local(&source_path, &ConnectionOptions::new()).unwrap();
            seed.execute_batch("CREATE TABLE t (v INT); INSERT INTO t VALUES (1), (2);")
                .unwrap();
            seed.close().unwrap();
        }

        let source = AttachConfig::new(source_path.to_string_lossy(), "src").read_only(true);
        let mut conn = ManagedConnection::open_in_memory(
            &ConnectionOptions::new()
                .with_attachment(source)
                .with_attachment(AttachConfig::new(target_path.to_string_lossy(), "dst")),
        )
        .unwrap();
        assert!(conn.execute_batch("INSERT INTO src.t VALUES (3);").is_err());
        conn.execute_batch("CREATE TABLE dst.t AS SELECT v * 10 AS v FROM src.t;")
            .unwrap();
        conn.detach("dst").unwrap();
        assert!(conn.execute_batch("SELECT * FROM dst.t;").is_err());

        let scratch = AttachConfig::new(
            dir.path().join("scratch.duckdb").to_string_lossy(),
            "scratch",
        )
        .use_catalog(true);
        conn.attach(&scratch).unwrap();
        conn.execute_batch("CREATE TABLE s (v INT);").unwrap();
        conn.detach("scratch").unwrap();
        let current: String = conn
            .query_row("SELECT current_database()", [], |r| r.get(0))
            .unwrap();
        assert_eq!(current, "memory");
        conn.detach_and_close().unwrap();

        let target = ManagedConnection::open_local(
            &target_path,
            &ConnectionOptions::new().access_mode(AccessMode::ReadOnly),
        )
        .unwrap();
        let sum: i64 = target
            .query_row("SELECT sum(v) FROM t", [], |r| r.get(0))
            .unwrap();
        assert_eq!(sum, 30);
    }

    #[test]
    fn read_only_access_mode_is_local_only_and_leaves_attachments_writable() {
        let read_only = ConnectionOptions::new().access_mode(AccessMode::ReadOnly);
        assert!(matches!(
            ManagedConnection::open_in_memory(&read_only),
            Err(Error::InvalidConfig(_))
        ));
        assert!(matches!(
            ManagedConnection::open_temporary(&read_only),
            Err(Error::InvalidConfig(_))
        ));

        let dir = tempfile::tempdir().unwrap();
        let primary_path = dir.path().join("primary.duckdb");
        ManagedConnection::open_local(&primary_path, &ConnectionOptions::new())
            .unwrap()
            .close()
            .unwrap();
        let out = AttachConfig::new(dir.path().join("out.duckdb").to_string_lossy(), "out")
            .read_only(false);
        let conn =
            ManagedConnection::open_local(&primary_path, &read_only.with_attachment(out)).unwrap();
        assert!(conn.execute_batch("CREATE TABLE t (v INT);").is_err());
        conn.execute_batch("CREATE TABLE out.t AS SELECT 1 AS v;")
            .unwrap();
        conn.detach_and_close().unwrap();
    }

    #[test]
    fn attachment_options_reach_duckdb() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("typed.duckdb");
        let conn = ManagedConnection::open_in_memory(
            &ConnectionOptions::new().with_attachment(
                AttachConfig::new(path.to_string_lossy(), "typed")
                    .read_only(false)
                    .db_type("duckdb")
                    .option("BLOCK_SIZE", "16384"),
            ),
        )
        .unwrap();
        let block_size: i64 = conn
            .query_row(
                "SELECT block_size FROM pragma_database_size() WHERE database_name = 'typed'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(block_size, 16384);
        conn.detach_and_close().unwrap();
    }
}
