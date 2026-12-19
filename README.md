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
- **Catalog attachments (`AttachConfig`, `ObjectStorageMount`)**: Attach any number of databases `ATTACH` accepts (local, HTTP, or S3 DuckDB files, or other storage `TYPE`s, with access mode and arbitrary options), or `duckdb_object_storage` (`duckdb_objfs://`, SlateDB-backed local or S3) mounts, with clean teardown via `detach_and_close()`. `with_s3_object_storage` wires an S3 mount in one call: it scopes the secret to the mount's bucket/root and registers the required extensions.
- **Table migrations (`migrate`, `Migration`)**: Evolves a table through the roll-forward/rollback SQL pairs it has not applied yet, with versions tracked by the [`duck_schema`](https://duckdb.org/community_extensions/extensions/duck_schema) community extension, and refuses a table at a newer version than the code knows.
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

| Feature          | Description |
| ---------------- | ----------- |
| `default`        | Intentionally empty. Does **not** enable `duckdb/bundled`, so consumers dynamically linking a prebuilt DuckDB C runtime or running inside an extension host can depend on this crate safely. |
| `bundled`        | Enables `duckdb/bundled` for standalone binaries and tests. |
| `appender-arrow` | Enables `duckdb/appender-arrow` and exposes `ArrowAppender`, `TableTarget`, `append_record_batch`, and `append_record_batches` for Arrow `RecordBatch` ingestion with explicit flushing. |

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

### Resource Limits

`ResourceLimits` groups `max_memory` and `threads` so an application can take them
as user configuration (with its own defaults) and apply them to every connection it
opens. Unset fields keep `DuckDB`'s defaults.

```rust
use duckdb_session_wrapper::{ConnectionOptions, ResourceLimits};

let limits = ResourceLimits::new().memory_limit("4GB").threads(4);
let options = ConnectionOptions::new()
    .resource_limits(limits)
    .mount_read_only(true);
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

### Extensions, S3 Secrets, `cache_httpfs`, and Attach

Configure extensions, object-store credentials, block caching, and external catalog attachments declaratively through `ConnectionOptions`:

```rust
use duckdb_session_wrapper::{
    AttachConfig, CachePolicy, ConnectionOptions, ExtensionSpec, ManagedConnection, Result,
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
        .with_attachment(
            AttachConfig::new("s3://my-bucket/warehouse.duckdb", "warehouse")
                .read_only(true)
                .use_catalog(true),
        );

    let conn = ManagedConnection::open_temporary(&options)?;
    let count: i64 = conn.query_row("SELECT count(*) FROM events", [], |row| row.get(0))?;
    println!("events: {count}");

    // Cleanly switches back to the primary catalog and detaches attached catalogs before closing.
    conn.detach_and_close()?;
    Ok(())
}
```

### Attaching Multiple Databases

`AttachConfig` maps onto `ATTACH '<location>' AS <alias> (...)`: an optional `READ_ONLY` / `READ_WRITE` mode (unset follows `DuckDB`'s default), an optional storage `TYPE`, and any other `KEY 'value'` options. Attach any number of databases at open time with `with_attachment`, or later with `ManagedConnection::attach`; `detach` releases one early, and `detach_and_close` releases the rest:

```rust
use duckdb_session_wrapper::{AttachConfig, ConnectionOptions, ManagedConnection, Result};

fn main() -> Result<()> {
    let options = ConnectionOptions::new()
        .with_attachment(AttachConfig::new("/tmp/stage.duckdb", "stage").read_only(true))
        .with_attachment(AttachConfig::new("/tmp/out.duckdb", "out"));

    let mut conn = ManagedConnection::open_in_memory(&options)?;
    conn.execute_batch("CREATE TABLE out.rows AS SELECT * FROM stage.rows;")?;
    // Release the file so another connection can open it.
    conn.detach("out")?;

    conn.attach(&AttachConfig::new("app.db", "app").db_type("sqlite"))?;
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

### Read-only Access

Each database in a session has its own access mode:

- `access_mode(AccessMode::ReadOnly)` opens the primary database read-only. Only local databases accept it; in-memory and temporary databases are created on open, so `open_in_memory` and `open_temporary` reject it.
- `mount_read_only(true)` attaches the `duckdb_object_storage` mount read-only.
- `AttachConfig::read_only` sets the mode of each extra attachment.

To read a published snapshot while writing results to a local file, open the primary in memory, mount the snapshot read-only, and attach the output file read-write:

```rust
use duckdb_session_wrapper::{AttachConfig, ConnectionOptions, ObjectFsBackend};

let options = ConnectionOptions::new()
    .with_object_storage("metadata.duckdb", ObjectFsBackend::Local { root: "/tmp/my-objfs".into() })
    .mount_read_only(true)
    .with_attachment(AttachConfig::new("/tmp/out.duckdb", "out").read_only(false));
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
        SnapshotReader::new(DatabaseTarget::InMemory, options, Duration::from_secs(300))
            .with_refresh_error_handler(|e| eprintln!("warn: snapshot refresh failed: {e}"));

    // The first call opens the database; later calls reuse pooled connections until
    // the refresh interval elapses, then the next call reopens to pick up new checkpoints.
    // A failed reopen keeps serving the previous instance and reports to the handler.
    let conn = reader.get()?;
    let rows: i64 = conn.query_row("SELECT count(*) FROM dir_metadata", [], |row| row.get(0))?;
    println!("rows: {rows}");
    Ok(())
}
```

### Table Migrations (`migrate`)

Keep each version of a table as roll-forward and rollback SQL, and apply the ones the table has not seen yet through `duck_schema`:

```rust
use duckdb_session_wrapper::{
    ConnectionOptions, ExtensionSpec, ManagedConnection, Migration, Result, migrate,
};

const USERS: &[Migration<'static>] = &[
    Migration {
        roll_forward: "CREATE TABLE users (id INTEGER, name VARCHAR);",
        rollback: "DROP TABLE users;",
    },
    Migration {
        roll_forward: "ALTER TABLE users ADD COLUMN email VARCHAR;",
        rollback: "ALTER TABLE users DROP COLUMN email;",
    },
];

fn main() -> Result<()> {
    let options =
        ConnectionOptions::new().with_extension(ExtensionSpec::community("duck_schema"));
    let conn = ManagedConnection::open_local("app.duckdb", &options)?;
    migrate(&conn, "users", USERS)?;
    Ok(())
}
```

### Appending Arrow `RecordBatch`es (`appender-arrow` feature)

Enable the optional `appender-arrow` feature to ingest Arrow `RecordBatch`es through DuckDB's native Arrow appender with explicit flushing (`duckdb::Appender::drop` silently ignores flush errors):

```rust
use duckdb_session_wrapper::{
    ConnectionOptions, ManagedConnection, Result, TableTarget,
};

fn ingest(conn: &ManagedConnection, batches: Vec<duckdb::arrow::record_batch::RecordBatch>) -> Result<usize> {
    // One-shot into the default catalog and `main` schema:
    let rows = conn.append_record_batches("events", batches)?;

    // Or stream into a temp table / custom schema / subset of columns:
    let mut appender = conn.arrow_appender(
        TableTarget::new("publish_batch").catalog("temp").schema("main"),
    )?;
    // appender.append_batch(batch)?;
    let _ = appender.finish()?;
    Ok(rows)
}
```

## Development

Run the test suite with the `bundled` feature enabled:

```bash
cargo test --features bundled,appender-arrow
```

## License

Licensed under the [MIT License](LICENSE).
