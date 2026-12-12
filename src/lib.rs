//! A thin, general-purpose session wrapper around [`duckdb`].
//!
//! # Feature Flags
//!
//! - `default`: Intentionally empty. Does **not** enable `duckdb/bundled` so
//!   consumers that dynamically link a prebuilt `DuckDB` C runtime or run inside
//!   an extension host can depend on this crate safely.
//! - `bundled`: Enables `duckdb/bundled` for standalone binaries and tests.

pub mod config;
pub mod connection;
pub mod error;
pub mod error_struct;
pub mod extension;
pub mod pool;
pub mod sql;

pub use config::{ConnectionOptions, DatabaseTarget};
pub use connection::ManagedConnection;
pub use duckdb;
pub use error::{Error, Result};
pub use error_struct::{ErrorStatus, ErrorStruct};
pub use extension::{
    ExtensionSource, ExtensionSpec, install_and_load_sql, load_community_extension,
    load_core_extension, load_extension,
};
pub use pool::{ConnectionPool, PooledConnection};
pub use sql::{quote_ident, quote_path, quote_str, sql_literal};
