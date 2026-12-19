//! A thin, general-purpose session wrapper around [`duckdb`].
//!
//! # Feature Flags
//!
//! - `default`: Intentionally empty. Does **not** enable `duckdb/bundled` so
//!   consumers that dynamically link a prebuilt `DuckDB` C runtime or run inside
//!   an extension host can depend on this crate safely.
//! - `bundled`: Enables `duckdb/bundled` for standalone binaries and tests.
//! - `appender-arrow`: Enables `duckdb/appender-arrow` and exposes [`appender`]
//!   helpers for appending Arrow `RecordBatch`es with explicit flushing.

#[cfg(feature = "appender-arrow")]
pub mod appender;
pub mod attach;
pub mod cache_httpfs;
pub mod config;
pub mod connection;
pub mod error;
pub mod error_struct;
pub mod extension;
pub mod migrate;
pub mod object_fs;
pub mod pool;
pub mod secret;
pub mod snapshot;

#[cfg(feature = "appender-arrow")]
pub use appender::{ArrowAppender, TableTarget, append_record_batch, append_record_batches};
pub use attach::{AttachConfig, attach_database};
pub use cache_httpfs::{CachePolicy, configure_cache_httpfs};
pub use config::{AccessMode, ConnectionOptions, DatabaseTarget, ResourceLimits};
pub use connection::ManagedConnection;
pub use duckdb;
pub use duckdb_util;
pub use duckdb_util::sql;
pub use error::{Error, Result};
pub use error_struct::{ErrorStatus, ErrorStruct};
pub use extension::{
    ExtensionInstallMode, ExtensionSource, ExtensionSpec, install_and_load_sql,
    is_extension_loaded, load_community_extension, load_core_extension, load_extension,
    load_extension_if_needed,
};
pub use migrate::{Migration, migrate};
pub use object_fs::{
    DEFAULT_ATTACH_ALIAS, ObjectFsBackend, ObjectStorageMount, ObjfsCacheConfig,
    attach_object_storage,
};
pub use pool::{ConnectionPool, OwnedPooledConnection, PoolableConnection, PooledConnection};
pub use secret::{
    DuckDbSecret, ObjectStoreSecret, S3Credentials, S3SecretConfig, S3UrlStyle, apply_secret,
};
pub use snapshot::SnapshotReader;
pub use sql::{quote_ident, quote_path, quote_str, sql_literal};
