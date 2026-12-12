//! SQL quoting helpers for `DuckDB` DDL and configuration statements.

use std::path::Path;

/// Escape single quotes inside a SQL string literal (without surrounding quotes).
#[must_use]
pub fn quote_str(value: &str) -> String {
    value.replace('\'', "''")
}

/// Format a value as a single-quoted SQL string literal.
#[must_use]
pub fn sql_literal(value: &str) -> String {
    format!("'{}'", quote_str(value))
}

/// Escape a filesystem path for embedding inside a single-quoted SQL string literal.
#[must_use]
pub fn quote_path(path: &Path) -> String {
    quote_str(&path.to_string_lossy())
}

/// Format an identifier as a double-quoted `DuckDB` SQL identifier.
#[must_use]
pub fn quote_ident(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quotes_strings_and_literals() {
        assert_eq!(quote_str("plain"), "plain");
        assert_eq!(quote_str("a'b'c"), "a''b''c");
        assert_eq!(quote_str(""), "");

        assert_eq!(sql_literal("plain"), "'plain'");
        assert_eq!(sql_literal("a'b"), "'a''b'");
        assert_eq!(sql_literal(""), "''");
    }

    #[test]
    fn quotes_paths() {
        assert_eq!(quote_path(Path::new("/tmp/o'hara/db")), "/tmp/o''hara/db");
        assert_eq!(quote_path(Path::new("simple.duckdb")), "simple.duckdb");
    }

    #[test]
    fn quotes_identifiers() {
        assert_eq!(quote_ident("my_table"), "\"my_table\"");
        assert_eq!(quote_ident("my\"table"), "\"my\"\"table\"");
        assert_eq!(quote_ident("a\"\"b"), "\"a\"\"\"\"b\"");
    }
}
