# duckdb-session-wrapper

A thin, general-purpose Rust session wrapper around [`duckdb`](https://crates.io/crates/duckdb) (`duckdb-rs`).

`duckdb-session-wrapper` layers connection lifecycle management, session-preserving cloning, bounded pooling, extension loading, object-store secrets, `cache_httpfs` configuration, and catalog attachments on top of `duckdb-rs` while exposing the underlying `duckdb::Connection` via `Deref` / `DerefMut` and re-exporting `duckdb`.

## Features

- **Managed connection lifecycle (`ManagedConnection`)**: Open `InMemory`, `Local`, or disposable `Temporary` databases with automatic temporary spill directory management and cleanup when the last clone drops.
- **Session-preserving cloning (`try_clone`)**: Preserves DuckDB's `search_path` (which DuckDB resets on clone), re-applies session-level settings such as `errors_as_json`, replays `session_init_sql`, and shares ownership of temporary scratch storage.
- **Bounded connection pooling (`ConnectionPool`)**: Reuses cloned connections and their prepared-statement caches against a single shared DuckDB instance, with configurable `max_idle` (default `16`), lock-free query execution, and a `PoolableConnection` trait for custom wrapper types.
- **Refreshing read-only snapshots (`SnapshotReader`)**: Opens a database published by another writer (for example a `duckdb_objfs://` snapshot) once, serves pooled read-only connections, and reopens after a configurable interval so readers see new checkpoints without paying extension loading, secret setup, and attach on every request.
- **Extension management (`ExtensionSpec`)**: Declarative installation and loading for core, community, and custom-repository extensions, supporting `ForceInstall`, `Install`, and `LoadOnly` (for offline/pre-installed environments), plus `is_extension_loaded` and `load_extension_if_needed`.
- **Object store secrets (`ObjectStoreSecret`, `S3SecretConfig`)**: Typed S3 / S3-compatible `CREATE OR REPLACE [TEMP] SECRET` builder supporting `CredentialChain`, `EnvVars` (`getenv`), and `Static` credentials (redacted in `Debug` output).
- **Remote & object-storage catalog attachments (`RemoteAttachConfig`, `ObjectStorageMount`)**: Attach external local/HTTP/S3 DuckDB databases or `duckdb_object_storage` (`duckdb_objfs://`, SlateDB-backed local or S3) mounts, with clean teardown via `detach_and_close()`. `with_s3_object_storage` wires an S3 mount in one call: it scopes the secret to the mount's bucket/root and registers the required extensions.
- **`cache_httpfs` configuration (`CachePolicy`)**: Opt-in `InMemory` or `OnDisk` block caching for remote HTTP and object-storage reads with validation and managed default cache directories.
- **Structured, credential-safe errors (`Error`, `ErrorStruct`, `ErrorStatus`)**: `Clone`-able errors capturing caller locations, `Temporary`/`Permanent` retryability status, and source downcasting (`as_duckdb_error`, `as_io_error`), while omitting raw SQL on init/secret/attach failures so credentials do not leak into logs.
- **Safe & host-friendly**: `#![forbid(unsafe_code)]`, SQL quoting helpers (`quote_ident`, `quote_str`, `quote_path`, `sql_literal`), and no `duckdb/bundled` feature enabled by default.

## Installation

Add `duckdb-session-wrapper` to your `Cargo.toml`:

```toml
[dependencies]
# For standalone binaries and tests (compiles and bundles DuckDB):
duckdb-session-wrapper = { git = "https://github.com/dentiny/duckdb-session-wrapper", features = ["bundled"] }
```

### Feature Flags

| Feature   | Description |
| --------- | ----------- |
| `default` | Intentionally empty. Does **not** enable `duckdb/bundled`, so consumers dynamically linking a prebuilt DuckDB C runtime or running inside an extension host can depend on this crate safely. |
| `bundled` | Enables `duckdb/bundled` for standalone binaries and tests. |

## Example Usage

### Basic Connection & Session-Preserving Clone

`ManagedConnection` implements `Deref<Target = duckdb::Connection>` and `DerefMut`, so you can call all standard `duckdb-rs` methods directly on it.

```rust
use duckdb_session_wrapper::{ConnectionOptions, DatabaseTarget, ManagedConnection, Result};

fn main() -> Result<()> {
    let options = ConnectionOptions::new()
        .memory_limit("512MB")
        .threads(4)
        .errors_as_json(true)
        .init_sql("CREATE SCHEMA app; CREATE TABLE app.items (id INT); INSERT INTO app.items VALUES (42);")
        .session_init_sql("SET VARIABLE session_tag = 'ready';");

    let conn = ManagedConnection::open(&DatabaseTarget::InMemory, &options)?;
    conn.execute_batch("SET search_path = 'app';")?;

    // Cloning preserves search_path, errors_as_json, and replays session_init_sql.
    let clone = conn.try_clone()?;
    let id: i32 = clone.query_row("SELECT id FROM items", [], |row| row.get(0))?;
    assert_eq!(id, 42);

    clone.close()?;
    conn.close()?;
    Ok(())
}
```

### Connection Pooling

Share a single DuckDB instance across multiple checked-out connections while bounding idle retention:

```rust
use duckdb_session_wrapper::{ConnectionOptions, ConnectionPool, ManagedConnection, Result};

fn main() -> Result<()> {
    let owner = ManagedConnection::open_in_memory(&ConnectionOptions::new())?;
    owner.execute_batch("CREATE TABLE nums (n INT); INSERT INTO nums VALUES (10), (20);")?;

    let pool = ConnectionPool::with_max_idle(owner, 8);

    // Connections are checked out on demand and automatically returned on drop.
    let conn = pool.get()?;
    let sum: i64 = conn.query_row("SELECT sum(n) FROM nums", [], |row| row.get(0))?;
    assert_eq!(sum, 30);

    Ok(())
}
```

### Extensions, S3 Secrets, `cache_httpfs`, and Remote Attach

Configure extensions, object-store credentials, block caching, and external catalog attachments declaratively through `ConnectionOptions`:

```rust
use duckdb_session_wrapper::{
    CachePolicy, ConnectionOptions, ExtensionSpec, ManagedConnection, RemoteAttachConfig, Result,
    S3Credentials, S3SecretConfig,
};

fn main() -> Result<()> {
    let s3_secret = S3SecretConfig::new("analytics_s3", "us-east-1")
        .with_credentials(S3Credentials::aws_env())
        .with_scope("s3://my-bucket");

    let options = ConnectionOptions::new()
        .with_extension(ExtensionSpec::core("httpfs"))
        .with_extension(ExtensionSpec::community("cache_httpfs"))
        .with_cache_policy(CachePolicy::on_disk())
        .with_object_store_secret(s3_secret)
        .with_remote_attach(
            RemoteAttachConfig::new("s3://my-bucket/warehouse.duckdb").with_alias("warehouse"),
        );

    let conn = ManagedConnection::open_temporary(&options)?;
    let count: i64 = conn.query_row("SELECT count(*) FROM events", [], |row| row.get(0))?;
    println!("events: {count}");

    // Cleanly switches back to the primary catalog and detaches attached catalogs before closing.
    conn.detach_and_close()?;
    Ok(())
}
```

### Attaching a `duckdb_object_storage` (`duckdb_objfs://`) Database

```rust
use std::path::PathBuf;

use duckdb_session_wrapper::{ConnectionOptions, ManagedConnection, ObjectFsBackend, Result};

fn main() -> Result<()> {
    let options = ConnectionOptions::new().with_object_storage(
        "metadata.duckdb",
        ObjectFsBackend::Local {
            root: PathBuf::from("/tmp/my-objfs"),
        },
    );

    let conn = ManagedConnection::open_in_memory(&options)?;
    // Queries run against the attached `obj` catalog by default.
    conn.detach_and_close()?;
    Ok(())
}
```

For an S3 backend, `with_s3_object_storage` also creates the secret (scoped to `s3://<bucket>/<root>`) and registers `cache_httpfs` and `duckdb_object_storage`:

```rust
use duckdb_session_wrapper::{
    ConnectionOptions, ManagedConnection, ObjectFsBackend, ObjectStorageMount, Result,
    S3Credentials, S3SecretConfig,
};

fn main() -> Result<()> {
    let mount = ObjectStorageMount::new(
        "metadata.duckdb",
        ObjectFsBackend::S3 {
            bucket: "my-bucket".to_owned(),
            root: "duckdb/metadata".to_owned(),
        },
    );
    let secret = S3SecretConfig::new("duckdb_objfs_s3", "us-east-1")
        .with_credentials(S3Credentials::aws_env());

    let options = ConnectionOptions::new().with_s3_object_storage(mount, secret);
    let conn = ManagedConnection::open_in_memory(&options)?;
    conn.detach_and_close()?;
    Ok(())
}
```

### Reading a Published Snapshot (`SnapshotReader`)

Keep one read-only instance open and refresh it periodically instead of reopening per request:

```rust
use std::{path::PathBuf, time::Duration};

use duckdb_session_wrapper::{
    ConnectionOptions, DatabaseTarget, ObjectFsBackend, Result, SnapshotReader,
};

fn main() -> Result<()> {
    let options = ConnectionOptions::new().with_object_storage(
        "metadata.duckdb",
        ObjectFsBackend::Local {
            root: PathBuf::from("/tmp/my-objfs"),
        },
    );
    let reader =
        SnapshotReader::new(DatabaseTarget::InMemory, options, Duration::from_secs(300));

    // The first call opens the database; later calls reuse pooled connections until
    // the refresh interval elapses, then the next call reopens to pick up new checkpoints.
    let conn = reader.get()?;
    let rows: i64 = conn.query_row("SELECT count(*) FROM dir_metadata", [], |row| row.get(0))?;
    println!("rows: {rows}");
    Ok(())
}
```

## Development

Run the test suite with the `bundled` feature enabled:

```bash
cargo test --features bundled
```

## License

Licensed under the [MIT License](LICENSE).
