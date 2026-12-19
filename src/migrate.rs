//! Versioned schema migrations recorded in the database they migrate.

use duckdb::Connection;

use crate::{
    error::{Error, Result},
    error_struct::{ErrorStatus, ErrorStruct},
    sql::quote_ident,
};

/// Apply each of `migrations` newer than the latest version recorded in
/// `table`, recording its version there, all in one transaction.
///
/// `migrations` are `(version, sql)` pairs in strictly ascending order of
/// positive versions, typically built with `include_str!`. `table` is created
/// if missing.
///
/// # Errors
///
/// Returns [`Error::InvalidConfig`] if the versions are not positive and
/// strictly ascending, or if `table` records a version newer than the last
/// migration (the database was written by a newer schema). Returns
/// [`Error::DuckDb`] if a migration or the bookkeeping fails; nothing is applied
/// then.
pub fn migrate(conn: &mut Connection, table: &str, migrations: &[(i32, &str)]) -> Result<()> {
    if migrations.first().is_some_and(|&(version, _)| version <= 0)
        || migrations.windows(2).any(|w| w[0].0 >= w[1].0)
    {
        return Err(Error::invalid_config(
            "migration versions must be positive and strictly ascending",
        ));
    }
    let table = quote_ident(table);
    let tx = conn.transaction()?;
    tx.execute_batch(&format!(
        "CREATE TABLE IF NOT EXISTS {table} (version INTEGER PRIMARY KEY CHECK (version > 0))"
    ))?;
    let applied: i32 = tx.query_row(
        &format!("SELECT coalesce(max(version), 0) FROM {table}"),
        [],
        |row| row.get(0),
    )?;
    let latest = migrations.last().map_or(0, |&(version, _)| version);
    if applied > latest {
        return Err(Error::invalid_config(format!(
            "database schema version {applied} is newer than the latest migration {latest}"
        )));
    }
    for &(version, sql) in migrations.iter().filter(|&&(version, _)| version > applied) {
        tx.execute_batch(sql).map_err(|source| {
            Error::DuckDb(
                ErrorStruct::new(
                    format!("failed to apply migration {version}"),
                    ErrorStatus::Permanent,
                )
                .with_source(source),
            )
        })?;
        tx.execute(&format!("INSERT INTO {table} VALUES (?)"), [version])?;
    }
    tx.commit()?;
    Ok(())
}

#[cfg(all(test, feature = "bundled"))]
mod tests {
    use super::*;

    fn versions(conn: &Connection) -> Vec<i32> {
        let mut stmt = conn
            .prepare("SELECT version FROM migrations ORDER BY version")
            .unwrap();
        stmt.query_map([], |row| row.get(0))
            .unwrap()
            .collect::<duckdb::Result<_>>()
            .unwrap()
    }

    #[test]
    fn applies_only_new_migrations() {
        let mut conn = Connection::open_in_memory().unwrap();
        let first = [(1, "CREATE TABLE t (a INT);")];
        migrate(&mut conn, "migrations", &first).unwrap();
        migrate(&mut conn, "migrations", &first).unwrap();
        assert_eq!(versions(&conn), [1]);

        let second = [(1, first[0].1), (2, "ALTER TABLE t ADD COLUMN b INT;")];
        migrate(&mut conn, "migrations", &second).unwrap();
        assert_eq!(versions(&conn), [1, 2]);
        conn.execute_batch("INSERT INTO t VALUES (1, 2);").unwrap();
    }

    #[test]
    fn rolls_back_a_failed_migration() {
        let mut conn = Connection::open_in_memory().unwrap();
        let migrations = [(1, "CREATE TABLE t (a INT);"), (2, "NOT SQL;")];
        let err = migrate(&mut conn, "migrations", &migrations).unwrap_err();
        assert!(err.to_string().contains("migration 2"), "{err}");
        let tables: i64 = conn
            .query_row(
                "SELECT count(*) FROM duckdb_tables() WHERE table_name IN ('t', 'migrations')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(tables, 0);
    }

    #[test]
    fn rejects_unordered_versions_and_newer_databases() {
        let mut conn = Connection::open_in_memory().unwrap();
        let unordered = [(2, "SELECT 1;"), (1, "SELECT 1;")];
        assert!(matches!(
            migrate(&mut conn, "migrations", &unordered),
            Err(Error::InvalidConfig(_))
        ));

        migrate(
            &mut conn,
            "migrations",
            &[(1, "SELECT 1;"), (2, "SELECT 1;")],
        )
        .unwrap();
        assert!(matches!(
            migrate(&mut conn, "migrations", &[(1, "SELECT 1;")]),
            Err(Error::InvalidConfig(_))
        ));
    }
}
