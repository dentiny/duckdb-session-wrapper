//! Object store secret configuration for `DuckDB` sessions.

use std::fmt;

use duckdb::Connection;

use crate::{
    error::{Error, Result},
    sql::{quote_ident, sql_literal},
};

/// Object store secret to create on a `DuckDB` session.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ObjectStoreSecret {
    /// S3 or S3-compatible object storage secret (`TYPE S3`).
    S3(S3SecretConfig),
}

impl ObjectStoreSecret {
    /// Wrap an [`S3SecretConfig`] as an [`ObjectStoreSecret`].
    #[must_use]
    pub const fn s3(config: S3SecretConfig) -> Self {
        Self::S3(config)
    }

    /// Render the `CREATE OR REPLACE [TEMP] SECRET ...` SQL statement.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if the secret configuration is invalid.
    pub fn to_sql(&self) -> Result<String> {
        match self {
            Self::S3(config) => config.to_sql(),
        }
    }

    /// Execute this secret definition on `conn`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if the configuration is invalid, or
    /// [`Error::Secret`] if executing the secret SQL fails (omitting SQL text
    /// so credentials cannot leak into error logs).
    pub fn apply(&self, conn: &Connection) -> Result<()> {
        match self {
            Self::S3(config) => config.apply(conn),
        }
    }
}

impl From<S3SecretConfig> for ObjectStoreSecret {
    fn from(config: S3SecretConfig) -> Self {
        Self::S3(config)
    }
}

/// URL addressing style for S3-compatible object storage endpoints.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum S3UrlStyle {
    /// Path-style (`https://endpoint/bucket/key`), required by most S3-compatible stores.
    Path,
    /// Virtual-host style (`https://bucket.s3.region.amazonaws.com/key`).
    Vhost,
}

impl S3UrlStyle {
    const fn as_sql(self) -> &'static str {
        match self {
            Self::Path => "'path'",
            Self::Vhost => "'vhost'",
        }
    }
}

/// How `DuckDB` obtains credentials for an S3 secret.
#[derive(Clone, Eq, PartialEq)]
pub enum S3Credentials {
    /// Use `DuckDB`'s AWS `credential_chain` provider (e.g. `env`, instance metadata).
    CredentialChain {
        /// Optional explicit chain string such as `"env"`.
        chain: Option<String>,
    },
    /// Read static credentials from environment variables via `DuckDB` `getenv(...)`.
    EnvVars {
        /// Environment variable holding the access key ID.
        access_key_env: String,
        /// Environment variable holding the secret access key.
        secret_key_env: String,
    },
    /// Supply explicit static credentials.
    Static {
        /// Static access key ID.
        access_key_id: String,
        /// Static secret access key.
        secret_access_key: String,
        /// Optional temporary session token.
        session_token: Option<String>,
    },
}

impl fmt::Debug for S3Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CredentialChain { chain } => f
                .debug_struct("CredentialChain")
                .field("chain", chain)
                .finish(),
            Self::EnvVars {
                access_key_env,
                secret_key_env,
            } => f
                .debug_struct("EnvVars")
                .field("access_key_env", access_key_env)
                .field("secret_key_env", secret_key_env)
                .finish(),
            Self::Static {
                access_key_id,
                session_token,
                ..
            } => f
                .debug_struct("Static")
                .field("access_key_id", access_key_id)
                .field("secret_access_key", &"<REDACTED>")
                .field(
                    "session_token",
                    &session_token.as_ref().map(|_| "<REDACTED>"),
                )
                .finish(),
        }
    }
}

impl Default for S3Credentials {
    fn default() -> Self {
        Self::CredentialChain { chain: None }
    }
}

impl S3Credentials {
    /// Default AWS environment variables (`AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`).
    #[must_use]
    pub fn aws_env() -> Self {
        Self::EnvVars {
            access_key_env: "AWS_ACCESS_KEY_ID".to_owned(),
            secret_key_env: "AWS_SECRET_ACCESS_KEY".to_owned(),
        }
    }

    /// Use `PROVIDER credential_chain` restricted to environment variables (`CHAIN 'env'`).
    #[must_use]
    pub fn credential_chain_env() -> Self {
        Self::CredentialChain {
            chain: Some("env".to_owned()),
        }
    }
}

/// Configuration for a `DuckDB` `CREATE OR REPLACE [TEMP] SECRET (... TYPE S3 ...)`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct S3SecretConfig {
    /// Secret name (must be a non-empty SQL identifier without NUL).
    pub name: String,
    /// Whether the secret is temporary (connection/database lifetime only).
    pub temporary: bool,
    /// S3 region (e.g. `us-east-1`, `us-ashburn-1`).
    pub region: String,
    /// Optional S3-compatible endpoint URL or host.
    pub endpoint: Option<String>,
    /// Override URL style; defaults to [`S3UrlStyle::Path`] when `endpoint` is set.
    pub url_style: Option<S3UrlStyle>,
    /// Optional `SCOPE` prefix (e.g. `s3://my-bucket/prefix`).
    pub scope: Option<String>,
    /// Credential provider configuration.
    pub credentials: S3Credentials,
    /// When `true`, emits `VALIDATION 'none'`.
    pub disable_validation: bool,
}

impl S3SecretConfig {
    /// Create a temporary S3 secret using the default credential chain.
    #[must_use]
    pub fn new(name: impl Into<String>, region: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            temporary: true,
            region: region.into(),
            endpoint: None,
            url_style: None,
            scope: None,
            credentials: S3Credentials::default(),
            disable_validation: false,
        }
    }

    /// Toggle whether the secret is temporary (`TEMP SECRET`) or persistent.
    #[must_use]
    pub const fn temporary(mut self, temporary: bool) -> Self {
        self.temporary = temporary;
        self
    }

    /// Set the S3-compatible endpoint URL or hostname.
    #[must_use]
    pub fn with_endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.endpoint = Some(endpoint.into());
        self
    }

    /// Set the secret `SCOPE` (e.g. `s3://bucket/prefix`).
    #[must_use]
    pub fn with_scope(mut self, scope: impl Into<String>) -> Self {
        self.scope = Some(scope.into());
        self
    }

    /// Set the credential provider.
    #[must_use]
    pub fn with_credentials(mut self, credentials: S3Credentials) -> Self {
        self.credentials = credentials;
        self
    }

    /// Override the URL addressing style.
    #[must_use]
    pub const fn with_url_style(mut self, style: S3UrlStyle) -> Self {
        self.url_style = Some(style);
        self
    }

    /// Toggle `VALIDATION 'none'`.
    #[must_use]
    pub const fn disable_validation(mut self, disable: bool) -> Self {
        self.disable_validation = disable;
        self
    }

    /// Render the `CREATE OR REPLACE [TEMP] SECRET ...` SQL statement.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `name` or `region` is blank or contains NUL.
    pub fn to_sql(&self) -> Result<String> {
        if self.name.trim().is_empty() || self.name.contains('\0') {
            return Err(Error::invalid_config(
                "S3 secret name must be non-empty and contain no NUL",
            ));
        }
        if self.region.trim().is_empty() {
            return Err(Error::invalid_config("S3 secret region must be non-empty"));
        }

        let mut clauses = vec!["TYPE S3".to_owned()];
        match &self.credentials {
            S3Credentials::CredentialChain { chain } => {
                clauses.push("PROVIDER credential_chain".to_owned());
                if let Some(chain) = chain.as_deref().filter(|c| !c.is_empty()) {
                    clauses.push(format!("CHAIN {}", sql_literal(chain)));
                }
            }
            S3Credentials::EnvVars {
                access_key_env,
                secret_key_env,
            } => {
                clauses.push("PROVIDER CONFIG".to_owned());
                clauses.push(format!("KEY_ID getenv({})", sql_literal(access_key_env)));
                clauses.push(format!("SECRET getenv({})", sql_literal(secret_key_env)));
            }
            S3Credentials::Static {
                access_key_id,
                secret_access_key,
                session_token,
            } => {
                clauses.push("PROVIDER CONFIG".to_owned());
                clauses.push(format!("KEY_ID {}", sql_literal(access_key_id)));
                clauses.push(format!("SECRET {}", sql_literal(secret_access_key)));
                if let Some(token) = session_token.as_deref().filter(|t| !t.is_empty()) {
                    clauses.push(format!("SESSION_TOKEN {}", sql_literal(token)));
                }
            }
        }

        if self.disable_validation {
            clauses.push("VALIDATION 'none'".to_owned());
        }

        clauses.push(format!("REGION {}", sql_literal(&self.region)));

        if let Some(ep) = self.endpoint.as_deref().filter(|s| !s.is_empty()) {
            let (use_ssl, host) = parse_endpoint(ep);
            clauses.push(format!("ENDPOINT {}", sql_literal(host)));
            clauses.push(format!("USE_SSL {use_ssl}"));
            let style = self.url_style.unwrap_or(S3UrlStyle::Path);
            clauses.push(format!("URL_STYLE {}", style.as_sql()));
        } else if let Some(style) = self.url_style {
            clauses.push(format!("URL_STYLE {}", style.as_sql()));
        }

        if let Some(scope) = self.scope.as_deref().filter(|s| !s.is_empty()) {
            clauses.push(format!("SCOPE {}", sql_literal(scope)));
        }

        let temp = if self.temporary { "TEMP " } else { "" };
        let body = clauses
            .into_iter()
            .map(|c| format!("    {c}"))
            .collect::<Vec<_>>()
            .join(",\n");
        Ok(format!(
            "CREATE OR REPLACE {temp}SECRET {} (\n{body}\n);\n",
            quote_ident(&self.name)
        ))
    }

    /// Execute this secret definition on `conn`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if the configuration is invalid, or
    /// [`Error::Secret`] if executing the secret SQL fails (omitting SQL text
    /// so credentials cannot leak into error logs).
    pub fn apply(&self, conn: &Connection) -> Result<()> {
        let sql = self.to_sql()?;
        conn.execute_batch(&sql).map_err(|_| Error::secret())
    }
}

pub(crate) fn parse_endpoint(endpoint: &str) -> (bool, &str) {
    let (use_ssl, host) = if let Some(h) = endpoint.strip_prefix("http://") {
        (false, h)
    } else if let Some(h) = endpoint.strip_prefix("https://") {
        (true, h)
    } else {
        (true, endpoint)
    };
    (use_ssl, host.trim_end_matches('/'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_static_credentials_in_debug_output() {
        let secret =
            S3SecretConfig::new("prod_s3", "us-east-1").with_credentials(S3Credentials::Static {
                access_key_id: "AKIAEXAMPLE".to_owned(),
                secret_access_key: "top-secret-value".to_owned(),
                session_token: Some("top-secret-token".to_owned()),
            });
        let debug = format!("{secret:?}");
        assert!(debug.contains("AKIAEXAMPLE"));
        assert!(!debug.contains("top-secret-value"));
        assert!(!debug.contains("top-secret-token"));
        assert!(debug.contains("<REDACTED>"));
    }
}
