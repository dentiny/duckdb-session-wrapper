//! Arrow [`RecordBatch`] ingestion built on `DuckDB`'s native Arrow appender.
//!
//! Available when the `appender-arrow` feature is enabled. Wrapping
//! [`duckdb::Appender`] in [`ArrowAppender`] keeps catalog/schema/column
//! selection in one [`TableTarget`] value and makes [`ArrowAppender::finish`]
//! flush explicitly instead of letting [`Drop`] swallow write errors.

use duckdb::{Connection, arrow::record_batch::RecordBatch};

use crate::error::{Error, Result};

/// Destination table for [`ArrowAppender`], [`append_record_batch`], and
/// [`append_record_batches`].
///
/// Implements [`From<&str>`] so callers targeting a table in the default
/// catalog and `main` schema can pass `"my_table"` directly.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TableTarget<'a> {
    /// Target table name.
    pub table: &'a str,
    /// Optional catalog (database) name, such as `"temp"` or an attached alias.
    pub catalog: Option<&'a str>,
    /// Optional schema name; defaults to `"main"` when unset.
    pub schema: Option<&'a str>,
    /// Optional explicit subset and order of columns to append into; omitted
    /// columns receive their `DuckDB` `DEFAULT` value (or `NULL`).
    pub columns: Option<&'a [&'a str]>,
}

impl<'a> TableTarget<'a> {
    /// Target `table` in the current catalog's `main` schema.
    #[must_use]
    pub const fn new(table: &'a str) -> Self {
        Self {
            table,
            catalog: None,
            schema: None,
            columns: None,
        }
    }

    /// Target a table in a specific catalog (e.g. `"temp"` or an attached alias).
    #[must_use]
    pub const fn catalog(mut self, catalog: &'a str) -> Self {
        self.catalog = Some(catalog);
        self
    }

    /// Target a table in a specific schema (defaults to `"main"` when unset).
    #[must_use]
    pub const fn schema(mut self, schema: &'a str) -> Self {
        self.schema = Some(schema);
        self
    }

    /// Restrict appending to `columns` in the given order.
    #[must_use]
    pub const fn columns(mut self, columns: &'a [&'a str]) -> Self {
        self.columns = Some(columns);
        self
    }

    fn validate(self) -> Result<()> {
        if self.table.is_empty() {
            return Err(Error::invalid_config(
                "appender table name must not be empty",
            ));
        }
        if matches!(self.catalog, Some("")) {
            return Err(Error::invalid_config(
                "appender catalog name must not be empty",
            ));
        }
        if matches!(self.schema, Some("")) {
            return Err(Error::invalid_config(
                "appender schema name must not be empty",
            ));
        }
        if let Some(columns) = self.columns {
            if columns.is_empty() {
                return Err(Error::invalid_config(
                    "appender column list must not be empty",
                ));
            }
            if columns.iter().copied().any(str::is_empty) {
                return Err(Error::invalid_config(
                    "appender column name must not be empty",
                ));
            }
        }
        Ok(())
    }
}

impl<'a> From<&'a str> for TableTarget<'a> {
    fn from(table: &'a str) -> Self {
        Self::new(table)
    }
}

/// Streaming Arrow [`RecordBatch`] appender around [`duckdb::Appender`].
///
/// Call [`Self::finish`] when done so any buffered rows are flushed and flush
/// errors are returned instead of being discarded by [`duckdb::Appender`]'s
/// `Drop` implementation.
pub struct ArrowAppender<'conn> {
    appender: duckdb::Appender<'conn>,
    rows: usize,
}

impl<'conn> ArrowAppender<'conn> {
    /// Open an Arrow appender targeting `target` on `conn`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `target` contains empty identifiers
    /// or an empty column slice, or [`Error::DuckDb`] if `DuckDB` cannot open
    /// the appender (for example if the table or a column does not exist).
    pub fn new<'a>(conn: &'conn Connection, target: impl Into<TableTarget<'a>>) -> Result<Self> {
        let target = target.into();
        target.validate()?;
        let schema = target.schema.unwrap_or("main");
        let appender = match (target.catalog, target.columns) {
            (Some(catalog), Some(columns)) => conn.appender_with_columns_to_catalog_and_db(
                target.table,
                catalog,
                schema,
                columns,
            )?,
            (Some(catalog), None) => {
                conn.appender_to_catalog_and_db(target.table, catalog, schema)?
            }
            (None, Some(columns)) => {
                conn.appender_with_columns_to_db(target.table, schema, columns)?
            }
            (None, None) => conn.appender_to_db(target.table, schema)?,
        };
        Ok(Self { appender, rows: 0 })
    }

    /// Append a single [`RecordBatch`], returning the number of rows appended.
    ///
    /// Empty batches are accepted as a no-op and return `0`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::DuckDb`] if converting the Arrow batch or appending it
    /// to `DuckDB` fails.
    pub fn append_batch(&mut self, batch: RecordBatch) -> Result<usize> {
        let num_rows = batch.num_rows();
        if num_rows == 0 {
            return Ok(0);
        }
        self.appender.append_record_batch(batch)?;
        self.rows += num_rows;
        Ok(num_rows)
    }

    /// Append every [`RecordBatch`] yielded by `batches`, returning the total
    /// number of rows appended by this call.
    ///
    /// # Errors
    ///
    /// Returns [`Error::DuckDb`] if appending any batch fails.
    pub fn append_batches(
        &mut self,
        batches: impl IntoIterator<Item = RecordBatch>,
    ) -> Result<usize> {
        let mut added = 0;
        for batch in batches {
            added += self.append_batch(batch)?;
        }
        Ok(added)
    }

    /// Total number of rows appended through this appender so far.
    #[must_use]
    pub const fn rows_appended(&self) -> usize {
        self.rows
    }

    /// Flush buffered rows to `DuckDB` without consuming the appender.
    ///
    /// # Errors
    ///
    /// Returns [`Error::DuckDb`] if `DuckDB` rejects buffered rows during flush.
    pub fn flush(&mut self) -> Result<()> {
        self.appender.flush()?;
        Ok(())
    }

    /// Flush all buffered rows and close the appender, returning the total
    /// number of rows appended.
    ///
    /// # Errors
    ///
    /// Returns [`Error::DuckDb`] if flushing buffered rows fails.
    pub fn finish(mut self) -> Result<usize> {
        self.appender.flush()?;
        Ok(self.rows)
    }
}

/// Append a single [`RecordBatch`] into `target` and flush explicitly,
/// returning the number of rows written.
///
/// # Errors
///
/// Returns [`Error::InvalidConfig`] if `target` is invalid, or [`Error::DuckDb`]
/// if opening the appender, appending the batch, or flushing fails.
pub fn append_record_batch<'a>(
    conn: &Connection,
    target: impl Into<TableTarget<'a>>,
    batch: RecordBatch,
) -> Result<usize> {
    let mut appender = ArrowAppender::new(conn, target)?;
    appender.append_batch(batch)?;
    appender.finish()
}

/// Append every [`RecordBatch`] from `batches` into `target` on a single
/// appender and flush explicitly, returning the total number of rows written.
///
/// # Errors
///
/// Returns [`Error::InvalidConfig`] if `target` is invalid, or [`Error::DuckDb`]
/// if opening the appender, appending any batch, or flushing fails.
pub fn append_record_batches<'a>(
    conn: &Connection,
    target: impl Into<TableTarget<'a>>,
    batches: impl IntoIterator<Item = RecordBatch>,
) -> Result<usize> {
    let mut appender = ArrowAppender::new(conn, target)?;
    appender.append_batches(batches)?;
    appender.finish()
}

#[cfg(all(test, feature = "bundled"))]
mod tests {
    use std::sync::Arc;

    use duckdb::arrow::{
        array::{ArrayRef, Int64Array, StringArray, StructArray},
        datatypes::{DataType, Field, Fields, Schema},
        record_batch::RecordBatch,
    };

    use super::*;
    use crate::{ConnectionOptions, ManagedConnection};

    fn make_event_batch(ids: &[i64], names: &[Option<&str>]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(ids.to_vec())) as ArrayRef,
                Arc::new(StringArray::from(names.to_vec())) as ArrayRef,
            ],
        )
        .unwrap()
    }

    #[test]
    fn append_record_batch_and_batches_round_trip() {
        let conn = ManagedConnection::open_in_memory(&ConnectionOptions::new()).unwrap();
        conn.execute_batch("CREATE TABLE events (id BIGINT NOT NULL, name VARCHAR);")
            .unwrap();

        let single = make_event_batch(&[1, 2], &[Some("alpha"), None]);
        assert_eq!(conn.append_record_batch("events", single).unwrap(), 2);

        let empty = make_event_batch(&[], &[]);
        let more = make_event_batch(&[3, 4], &[Some("gamma"), Some("delta")]);
        assert_eq!(
            conn.append_record_batches("events", [empty, more]).unwrap(),
            2
        );

        let mut stmt = conn
            .prepare("SELECT id, name FROM events ORDER BY id")
            .unwrap();
        let rows: Vec<(i64, Option<String>)> = stmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .map(std::result::Result::unwrap)
            .collect();
        assert_eq!(
            rows,
            vec![
                (1, Some("alpha".into())),
                (2, None),
                (3, Some("gamma".into())),
                (4, Some("delta".into())),
            ]
        );
    }

    #[test]
    fn target_supports_temp_catalog_custom_schema_and_partial_columns() {
        let conn = ManagedConnection::open_in_memory(&ConnectionOptions::new()).unwrap();
        conn.execute_batch(
            "CREATE TEMP TABLE staging (id BIGINT NOT NULL, name VARCHAR);
             CREATE SCHEMA analytics;
             CREATE TABLE analytics.users (
                 id BIGINT DEFAULT 99,
                 name VARCHAR NOT NULL
             );",
        )
        .unwrap();

        let written = append_record_batch(
            &conn,
            TableTarget::new("staging").catalog("temp"),
            make_event_batch(&[10], &[Some("temp_row")]),
        )
        .unwrap();
        assert_eq!(written, 1);
        let temp_name: String = conn
            .query_row(
                "SELECT name FROM temp.main.staging WHERE id = 10",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(temp_name, "temp_row");

        let names_only = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("name", DataType::Utf8, false)])),
            vec![Arc::new(StringArray::from(vec!["alice", "bob"])) as ArrayRef],
        )
        .unwrap();
        let written = conn
            .append_record_batch(
                TableTarget::new("users")
                    .schema("analytics")
                    .columns(&["name"]),
                names_only,
            )
            .unwrap();
        assert_eq!(written, 2);

        let rows: Vec<(i64, String)> = conn
            .prepare("SELECT id, name FROM analytics.users ORDER BY name")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .map(std::result::Result::unwrap)
            .collect();
        assert_eq!(rows, vec![(99, "alice".into()), (99, "bob".into())]);
    }

    #[test]
    fn streaming_appender_handles_nullable_structs() {
        let conn = ManagedConnection::open_in_memory(&ConnectionOptions::new()).unwrap();
        conn.execute_batch(
            "CREATE TABLE items (k VARCHAR NOT NULL, meta STRUCT(tag VARCHAR, n BIGINT));",
        )
        .unwrap();

        let struct_fields = Fields::from(vec![
            Field::new("tag", DataType::Utf8, true),
            Field::new("n", DataType::Int64, true),
        ]);
        let meta = StructArray::try_new(
            struct_fields.clone(),
            vec![
                Arc::new(StringArray::from(vec![Some("hot"), Some("ignored")])) as ArrayRef,
                Arc::new(Int64Array::from(vec![Some(7), Some(0)])) as ArrayRef,
            ],
            Some(vec![true, false].into()),
        )
        .unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("k", DataType::Utf8, false),
                Field::new("meta", DataType::Struct(struct_fields), true),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef,
                Arc::new(meta) as ArrayRef,
            ],
        )
        .unwrap();

        let mut appender = conn.arrow_appender("items").unwrap();
        assert_eq!(appender.append_batch(batch).unwrap(), 2);
        assert_eq!(appender.rows_appended(), 2);
        assert_eq!(appender.finish().unwrap(), 2);

        let a_tag: Option<String> = conn
            .query_row("SELECT meta.tag FROM items WHERE k = 'a'", [], |r| r.get(0))
            .unwrap();
        let b_is_null: bool = conn
            .query_row("SELECT meta IS NULL FROM items WHERE k = 'b'", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(a_tag.as_deref(), Some("hot"));
        assert!(b_is_null);
    }

    #[test]
    fn rejects_invalid_targets_and_missing_tables() {
        let conn = ManagedConnection::open_in_memory(&ConnectionOptions::new()).unwrap();

        assert!(matches!(
            ArrowAppender::new(&conn, ""),
            Err(Error::InvalidConfig(_))
        ));
        assert!(matches!(
            ArrowAppender::new(&conn, TableTarget::new("t").catalog("")),
            Err(Error::InvalidConfig(_))
        ));
        assert!(matches!(
            ArrowAppender::new(&conn, TableTarget::new("t").schema("")),
            Err(Error::InvalidConfig(_))
        ));
        assert!(matches!(
            ArrowAppender::new(&conn, TableTarget::new("t").columns(&[])),
            Err(Error::InvalidConfig(_))
        ));
        assert!(matches!(
            ArrowAppender::new(&conn, TableTarget::new("t").columns(&[""])),
            Err(Error::InvalidConfig(_))
        ));
        assert!(matches!(
            ArrowAppender::new(&conn, "does_not_exist"),
            Err(Error::DuckDb(_))
        ));
    }
}
