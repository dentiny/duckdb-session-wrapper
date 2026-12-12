//! Managed `DuckDB` connection lifecycle with owned scratch storage and safe cloning.

use std::{
    ops::{Deref, DerefMut},
    path::Path,
    sync::Arc,
};

use duckdb::{AccessMode, Config, Connection};

use crate::{
    config::{ConnectionOptions, DatabaseTarget},
    error::{Error, Result},
    extension::load_extension,
    sql::quote_str,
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
        let prepared = build_duckdb_config(options, false)?;
        let connection = Connection::open_in_memory_with_flags(prepared.config)?;

        apply_common_setup(&connection, options)?;
        apply_init_sql(&connection, options)?;

        Ok(Self {
            connection,
            scratch_dir: prepared.scratch_dir,
            options: options.clone(),
        })
    }

    /// Open a local filesystem `DuckDB` database.
    ///
    /// # Errors
    ///
    /// Returns an error if opening the database or running post-open setup fails.
    pub fn open_local(path: impl AsRef<Path>, options: &ConnectionOptions) -> Result<Self> {
        let prepared = build_duckdb_config(options, options.read_only)?;
        let connection = Connection::open_with_flags(path, prepared.config)?;

        apply_common_setup(&connection, options)?;
        apply_init_sql(&connection, options)?;

        Ok(Self {
            connection,
            scratch_dir: prepared.scratch_dir,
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
        let scratch = Arc::new(tempfile::tempdir()?);
        let mut opts = options.clone();
        if opts.temp_directory.is_none() {
            opts.temp_directory = Some(scratch.path().join("spill"));
        }
        let prepared = build_duckdb_config(&opts, false)?;
        let db_path = scratch.path().join("temporary.duckdb");
        let connection = Connection::open_with_flags(db_path, prepared.config)?;

        apply_common_setup(&connection, &opts)?;
        apply_init_sql(&connection, &opts)?;

        Ok(Self {
            connection,
            scratch_dir: Some(scratch),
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

    /// Clone this connection against the same underlying `DuckDB` instance.
    ///
    /// Preserves the current `search_path`, re-applies session-level options
    /// (such as `errors_as_json`), and retains the shared temporary scratch directory.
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
        Ok(Self {
            connection,
            scratch_dir: self.scratch_dir.clone(),
            options,
        })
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
}

fn build_duckdb_config(options: &ConnectionOptions, read_only: bool) -> Result<PreparedConfig> {
    let mut config = Config::default();

    if let Some(limit) = &options.memory_limit {
        config = config.max_memory(limit)?;
    }
    if let Some(threads) = options.threads {
        config = config.threads(threads)?;
    }
    if read_only {
        config = config.access_mode(AccessMode::ReadOnly)?;
    }
    if let Some(enable) = options.enable_external_file_cache {
        config = config.with("enable_external_file_cache", enable.to_string())?;
    }
    for (key, value) in &options.config_options {
        config = config.with(key, value)?;
    }

    let scratch_dir = if let Some(dir) = &options.temp_directory {
        std::fs::create_dir_all(dir)?;
        config = config.with("temp_directory", dir.to_string_lossy().as_ref())?;
        None
    } else {
        let dir = Arc::new(tempfile::tempdir()?);
        let spill = dir.path().join("spill");
        config = config.with("temp_directory", spill.to_string_lossy().as_ref())?;
        Some(dir)
    };

    Ok(PreparedConfig {
        config,
        scratch_dir,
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

fn apply_common_setup(conn: &Connection, options: &ConnectionOptions) -> Result<()> {
    apply_session_options(conn, options)?;
    for spec in &options.extensions {
        load_extension(conn, spec)?;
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
