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

/// Specification for a `DuckDB` extension to install and load on a connection.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExtensionSpec {
    /// Extension name (ASCII alphanumeric, `_`, or `-`).
    pub name: String,
    /// Repository hosting the extension.
    pub source: ExtensionSource,
    /// When `true` (the default), emits `FORCE INSTALL`; otherwise emits `INSTALL`.
    pub force_install: bool,
}

impl ExtensionSpec {
    /// Core `DuckDB` extension (with `FORCE INSTALL` enabled by default).
    #[must_use]
    pub fn core(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            source: ExtensionSource::Core,
            force_install: true,
        }
    }

    /// Community `DuckDB` extension (with `FORCE INSTALL` enabled by default).
    #[must_use]
    pub fn community(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            source: ExtensionSource::Community,
            force_install: true,
        }
    }

    /// Extension hosted in a custom repository URL or alias.
    #[must_use]
    pub fn from_repository(name: impl Into<String>, repository: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            source: ExtensionSource::Repository(repository.into()),
            force_install: true,
        }
    }

    /// Toggle whether `FORCE INSTALL` (`true`) or `INSTALL` (`false`) is used.
    #[must_use]
    pub const fn force_install(mut self, force: bool) -> Self {
        self.force_install = force;
        self
    }
}

pub(crate) fn validate_extension_name(name: &str) -> Result<()> {
    if name.is_empty()
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(Error::InvalidConfig(format!(
            "invalid duckdb extension name: {name:?}"
        )));
    }
    Ok(())
}

/// Render the `[FORCE ]INSTALL ...; LOAD ...;` SQL for an extension specification.
///
/// # Errors
///
/// Returns [`Error::InvalidConfig`] if `spec.name` contains invalid characters, or
/// if a custom repository string is empty or contains a NUL byte.
pub fn install_and_load_sql(spec: &ExtensionSpec) -> Result<String> {
    validate_extension_name(&spec.name)?;
    let install_verb = if spec.force_install {
        "FORCE INSTALL"
    } else {
        "INSTALL"
    };
    let from_clause = match &spec.source {
        ExtensionSource::Core => String::new(),
        ExtensionSource::Community => " FROM community".to_owned(),
        ExtensionSource::Repository(repo) => {
            if repo.trim().is_empty() || repo.contains('\0') {
                return Err(Error::InvalidConfig(
                    "extension repository must be non-empty and contain no NUL".to_owned(),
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

/// Install and load a `DuckDB` extension according to `spec`.
///
/// # Errors
///
/// Returns [`Error::InvalidConfig`] if `spec` is invalid, or
/// [`Error::ExtensionLoad`] if `DuckDB` fails to install or load the extension.
pub fn load_extension(conn: &Connection, spec: &ExtensionSpec) -> Result<()> {
    let sql = install_and_load_sql(spec)?;
    conn.execute_batch(&sql)
        .map_err(|source| Error::ExtensionLoad {
            name: spec.name.clone(),
            source,
        })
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_core_community_and_custom_repo_sql() {
        let core = ExtensionSpec::core("httpfs");
        assert_eq!(
            install_and_load_sql(&core).unwrap(),
            "FORCE INSTALL httpfs; LOAD httpfs;"
        );

        let community = ExtensionSpec::community("cache_httpfs");
        assert_eq!(
            install_and_load_sql(&community).unwrap(),
            "FORCE INSTALL cache_httpfs FROM community; LOAD cache_httpfs;"
        );

        let non_force = ExtensionSpec::community("duck_schema").force_install(false);
        assert_eq!(
            install_and_load_sql(&non_force).unwrap(),
            "INSTALL duck_schema FROM community; LOAD duck_schema;"
        );

        let custom = ExtensionSpec::from_repository("my-ext", "https://example.com/o'hare/ext");
        assert_eq!(
            install_and_load_sql(&custom).unwrap(),
            "FORCE INSTALL my-ext FROM 'https://example.com/o''hare/ext'; LOAD my-ext;"
        );
    }

    #[test]
    fn rejects_invalid_extension_names_and_repositories() {
        for bad in ["", "http fs", "httpfs; DROP TABLE x", "a/b", "ext\0name"] {
            assert!(
                matches!(
                    install_and_load_sql(&ExtensionSpec::core(bad)),
                    Err(Error::InvalidConfig(_))
                ),
                "expected InvalidConfig for {bad:?}"
            );
        }

        for bad_repo in ["", "   ", "https://example.com/\0bad"] {
            assert!(
                matches!(
                    install_and_load_sql(&ExtensionSpec::from_repository("httpfs", bad_repo)),
                    Err(Error::InvalidConfig(_))
                ),
                "expected InvalidConfig for repo {bad_repo:?}"
            );
        }
    }
}
