//! `DuckDB` extension installation and loading helpers.

use duckdb::Connection;

use crate::{
    error::{Error, Result},
    sql::sql_literal,
};

/// Repository where a `DuckDB` extension is hosted.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ExtensionSource {
    /// Official `DuckDB` core extension repository.
    Core,
    /// `DuckDB` community extension repository (`FROM community`).
    Community,
    /// Custom extension repository URL or alias (`FROM '<repository>'`).
    Repository(String),
}

/// How a `DuckDB` extension is installed prior to `LOAD`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ExtensionInstallMode {
    /// Emit `FORCE INSTALL ...; LOAD ...;` (the default).
    #[default]
    ForceInstall,
    /// Emit `INSTALL ...; LOAD ...;`.
    Install,
    /// Emit `LOAD ...;` only, without attempting to install from a repository.
    /// Useful for offline environments or container images with pre-installed extensions.
    LoadOnly,
}

/// Specification for a `DuckDB` extension to install and/or load on a connection.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExtensionSpec {
    /// Extension name (ASCII alphanumeric, `_`, or `-`).
    pub name: String,
    /// Repository hosting the extension (ignored when `install_mode` is [`ExtensionInstallMode::LoadOnly`]).
    pub source: ExtensionSource,
    /// Whether to `FORCE INSTALL`, `INSTALL`, or only `LOAD` the extension.
    pub install_mode: ExtensionInstallMode,
}

impl ExtensionSpec {
    /// Core `DuckDB` extension (with `FORCE INSTALL` enabled by default).
    #[must_use]
    pub fn core(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            source: ExtensionSource::Core,
            install_mode: ExtensionInstallMode::ForceInstall,
        }
    }

    /// Community `DuckDB` extension (with `FORCE INSTALL` enabled by default).
    #[must_use]
    pub fn community(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            source: ExtensionSource::Community,
            install_mode: ExtensionInstallMode::ForceInstall,
        }
    }

    /// Extension hosted in a custom repository URL or alias.
    #[must_use]
    pub fn from_repository(name: impl Into<String>, repository: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            source: ExtensionSource::Repository(repository.into()),
            install_mode: ExtensionInstallMode::ForceInstall,
        }
    }

    /// Pre-installed `DuckDB` extension loaded via `LOAD` only (no `INSTALL`).
    #[must_use]
    pub fn load_only(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            source: ExtensionSource::Core,
            install_mode: ExtensionInstallMode::LoadOnly,
        }
    }

    /// Set the [`ExtensionInstallMode`] (`ForceInstall`, `Install`, or `LoadOnly`).
    #[must_use]
    pub const fn install_mode(mut self, mode: ExtensionInstallMode) -> Self {
        self.install_mode = mode;
        self
    }

    /// Toggle whether `FORCE INSTALL` (`true`) or `INSTALL` (`false`) is used.
    #[must_use]
    pub const fn force_install(mut self, force: bool) -> Self {
        self.install_mode = if force {
            ExtensionInstallMode::ForceInstall
        } else {
            ExtensionInstallMode::Install
        };
        self
    }
}

pub(crate) fn validate_extension_name(name: &str) -> Result<()> {
    if name.is_empty()
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(Error::invalid_config(format!(
            "invalid duckdb extension name: {name:?}"
        )));
    }
    Ok(())
}

/// Render the `[FORCE ]INSTALL ...; LOAD ...;` (or `LOAD ...;`) SQL for an extension specification.
///
/// # Errors
///
/// Returns [`Error::InvalidConfig`] if `spec.name` contains invalid characters, or
/// if a custom repository string is empty or contains a NUL byte.
pub fn install_and_load_sql(spec: &ExtensionSpec) -> Result<String> {
    validate_extension_name(&spec.name)?;
    let install_verb = match spec.install_mode {
        ExtensionInstallMode::ForceInstall => "FORCE INSTALL",
        ExtensionInstallMode::Install => "INSTALL",
        ExtensionInstallMode::LoadOnly => return Ok(format!("LOAD {};", spec.name)),
    };
    let from_clause = match &spec.source {
        ExtensionSource::Core => String::new(),
        ExtensionSource::Community => " FROM community".to_owned(),
        ExtensionSource::Repository(repo) => {
            if repo.trim().is_empty() || repo.contains('\0') {
                return Err(Error::invalid_config(
                    "extension repository must be non-empty and contain no NUL",
                ));
            }
            format!(" FROM {}", sql_literal(repo))
        }
    };
    Ok(format!(
        "{install_verb} {name}{from_clause}; LOAD {name};",
        name = spec.name
    ))
}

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
