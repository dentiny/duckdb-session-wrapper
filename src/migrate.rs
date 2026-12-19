//! Versioned table migrations through the `duck_schema` community extension.

use duckdb::Connection;

use crate::{
    error::{Error, Result},
    sql::sql_literal,
};

/// One version of a table.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Migration<'a> {
    /// SQL taking the table from the previous version to this one.
    pub roll_forward: &'a str,
    /// SQL undoing [`Self::roll_forward`].
    pub rollback: &'a str,
}

/// Evolve `table` through each of `migrations` it has not applied yet, where
/// `migrations[i]` takes it from version `i` to `i + 1`. Versions are tracked
/// by `duck_schema`, which must be loaded (e.g.
/// `ExtensionSpec::community("duck_schema")`) and applies each version in its
/// own transaction.
///
/// # Errors
///
/// Returns [`Error::InvalidConfig`] if `table` is at a newer version than
/// `migrations` reach, or [`Error::DuckDb`] if a migration fails.
pub fn migrate(conn: &Connection, table: &str, migrations: &[Migration<'_>]) -> Result<()> {
    let table = sql_literal(table);
    let applied: i64 = conn.query_row(
        &format!("SELECT current_version FROM duck_schema_version({table})"),
        [],
        |row| row.get(0),
    )?;
    let pending = usize::try_from(applied)
        .ok()
        .and_then(|applied| migrations.get(applied..))
        .ok_or_else(|| {
            Error::invalid_config(format!(
                "{table} is at schema version {applied}, past the {} migrations given",
                migrations.len()
            ))
        })?;
    for migration in pending {
        conn.execute_batch(&format!(
            "CALL duck_schema_evolve({table}, {}, {});",
            sql_literal(migration.roll_forward),
            sql_literal(migration.rollback)
        ))?;
    }
    Ok(())
}
