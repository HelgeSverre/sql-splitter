//! Regression tests for parser, row parser, COPY, and PK hashing audit findings.

use sql_splitter::copy_data::trim_copy_data;
use sql_splitter::parser::mysql_insert::{
    hash_pk_tuple, parse_insert_rows, parse_mysql_insert_rows_raw, ParsedValue, PkTuple, PkValue,
};
use sql_splitter::parser::postgres_copy::{
    decode_copy_escapes, parse_copy_columns, parse_postgres_copy_rows,
};
use sql_splitter::parser::{Parser, SqlDialect, StatementType};
use sql_splitter::pk::hash_pk_values;
use sql_splitter::schema::SchemaBuilder;
use std::io::{Cursor, Read};

struct ChunkedReader<'a> {
    data: &'a [u8],
    pos: usize,
    chunk_size: usize,
}

impl<'a> Read for ChunkedReader<'a> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.pos >= self.data.len() {
            return Ok(0);
        }
        let n = (self.data.len() - self.pos)
            .min(buf.len())
            .min(self.chunk_size);
        buf[..n].copy_from_slice(&self.data[self.pos..self.pos + n]);
        self.pos += n;
        Ok(n)
    }
}

#[test]
fn mysql_delimiter_double_slash_and_double_dash() {
    let sql =
        b"DELIMITER //\nCREATE PROCEDURE p() BEGIN SELECT 1; END //\nDELIMITER ;\nSELECT 2;\n";
    let mut parser = Parser::with_dialect(Cursor::new(sql), 64, SqlDialect::MySql);

    let s1 = parser.read_statement().unwrap().expect("procedure stmt");
    let s1_str = String::from_utf8_lossy(&s1);
    assert!(s1_str.contains("CREATE PROCEDURE p()"), "got: {s1_str}");
    assert!(s1_str.contains("END //"), "got: {s1_str}");

    let s2 = parser.read_statement().unwrap().expect("select 2 stmt");
    assert_eq!(String::from_utf8_lossy(&s2).trim(), "SELECT 2;");
    if let Some(tail) = parser.read_statement().unwrap() {
        assert!(String::from_utf8_lossy(&tail).trim().is_empty());
    }
}

#[test]
fn postgres_lone_dollar_does_not_buffer_across_statements() {
    // Use tiny 8-byte chunks so a broken dollar-tag scan would have to buffer
    // the whole stream looking for a second `$`.
    let sql = b"EXECUTE my_plan($1);\nINSERT INTO t VALUES (1);\n";
    let reader = ChunkedReader {
        data: sql,
        pos: 0,
        chunk_size: 8,
    };
    let mut parser = Parser::with_dialect(reader, 8, SqlDialect::Postgres);

    let s1 = parser.read_statement().unwrap().expect("execute stmt");
    assert_eq!(String::from_utf8_lossy(&s1).trim(), "EXECUTE my_plan($1);");

    let s2 = parser.read_statement().unwrap().expect("insert stmt");
    assert_eq!(
        String::from_utf8_lossy(&s2).trim(),
        "INSERT INTO t VALUES (1);"
    );
}

#[test]
fn postgres_escape_string_preserves_escape_state_after_doubled_quote() {
    let sql = b"INSERT INTO t VALUES (E'it''s a \\'test; still string\\'');\nSELECT 2;\n";
    let mut parser = Parser::with_dialect(Cursor::new(sql), 64, SqlDialect::Postgres);

    let s1 = parser.read_statement().unwrap().expect("insert stmt");
    assert_eq!(
        String::from_utf8_lossy(&s1).trim(),
        "INSERT INTO t VALUES (E'it''s a \\'test; still string\\'');"
    );
    let s2 = parser.read_statement().unwrap().expect("select stmt");
    assert_eq!(String::from_utf8_lossy(&s2).trim(), "SELECT 2;");
}

#[test]
fn nested_block_comments_postgres_and_mssql() {
    let sql = b"SELECT /* outer /* inner */ ; */ 1;\nSELECT 2;\n";
    for dialect in [SqlDialect::Postgres, SqlDialect::Mssql] {
        let mut parser = Parser::with_dialect(Cursor::new(sql), 64, dialect);
        let s1 = parser.read_statement().unwrap().expect("stmt 1");
        assert!(
            String::from_utf8_lossy(&s1).trim().ends_with("1;"),
            "dialect {dialect:?} split nested block comment: {}",
            String::from_utf8_lossy(&s1)
        );
        let s2 = parser.read_statement().unwrap().expect("stmt 2");
        assert_eq!(String::from_utf8_lossy(&s2).trim(), "SELECT 2;");
    }
}

#[test]
fn mssql_double_quoted_identifiers_with_semicolon_and_apostrophe() {
    let sql = b"CREATE TABLE \"a;b\" (id INT);\nINSERT INTO \"o'brien\" VALUES (1);\n";
    let mut parser = Parser::with_dialect(Cursor::new(sql), 64, SqlDialect::Mssql);

    let s1 = parser.read_statement().unwrap().expect("create stmt");
    assert_eq!(
        String::from_utf8_lossy(&s1).trim(),
        "CREATE TABLE \"a;b\" (id INT);"
    );
    let s2 = parser.read_statement().unwrap().expect("insert stmt");
    assert_eq!(
        String::from_utf8_lossy(&s2).trim(),
        "INSERT INTO \"o'brien\" VALUES (1);"
    );
}

#[test]
fn statement_classification_variants_and_create_index() {
    assert_eq!(
        Parser::<&[u8]>::parse_statement_with_dialect(
            b"INSERT IGNORE INTO `users` VALUES (1);",
            SqlDialect::MySql
        ),
        (StatementType::Insert, "users".to_string())
    );
    assert_eq!(
        Parser::<&[u8]>::parse_statement_with_dialect(
            b"REPLACE INTO `users` VALUES (1);",
            SqlDialect::MySql
        ),
        (StatementType::Insert, "users".to_string())
    );
    assert_eq!(
        Parser::<&[u8]>::parse_statement_with_dialect(
            b"INSERT OR REPLACE INTO \"users\" VALUES (1);",
            SqlDialect::Sqlite
        ),
        (StatementType::Insert, "users".to_string())
    );
    assert_eq!(
        Parser::<&[u8]>::parse_statement_with_dialect(
            b"INSERT [dbo].[users] VALUES (1);",
            SqlDialect::Mssql
        ),
        (StatementType::Insert, "dbo.users".to_string())
    );
    assert_eq!(
        Parser::<&[u8]>::parse_statement_with_dialect(
            b"INSERT\nINTO users VALUES (1);",
            SqlDialect::Postgres
        ),
        (StatementType::Insert, "users".to_string())
    );
    assert_eq!(
        Parser::<&[u8]>::parse_statement_with_dialect(
            b"CREATE INDEX idx_created_on ON [dbo].[users] (id);",
            SqlDialect::Mssql
        ),
        (StatementType::CreateIndex, "dbo.users".to_string())
    );
    assert_eq!(
        Parser::<&[u8]>::parse_statement_with_dialect(
            b"CREATE INDEX idx ON `db`.`users` (id);",
            SqlDialect::MySql
        ),
        (StatementType::CreateIndex, "db.users".to_string())
    );
    assert_eq!(
        Parser::<&[u8]>::parse_statement_with_dialect(
            b"CREATE INDEX idx ON ONLY public.users (id);",
            SqlDialect::Postgres
        ),
        (StatementType::CreateIndex, "public.users".to_string())
    );
    assert_eq!(
        Parser::<&[u8]>::parse_statement_with_dialect(
            b"CREATE TABLE \"my\"\"tbl\" (id INT);",
            SqlDialect::Postgres
        ),
        (StatementType::CreateTable, "my\"tbl".to_string())
    );
}

#[test]
fn insert_parser_trailing_backslash_does_not_panic_and_nullif_not_split() {
    // Trailing backslash inside an expression string should not panic OOB.
    let truncated = b"INSERT INTO t VALUES (ST_GeomFromText('abc\\";
    let _ = parse_mysql_insert_rows_raw(truncated);

    // NULLIF(...) must be parsed as a single expression, not NULL + IF(...).
    let mut builder = SchemaBuilder::new();
    builder.parse_create_table("CREATE TABLE t (a INT, b INT);");
    let schema = builder.build();
    let table = schema.get_table("t").unwrap();

    let rows = parse_insert_rows(
        b"INSERT INTO t VALUES (NULLIF(1, 0), 42);",
        table,
        SqlDialect::MySql,
    )
    .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].values.len(), 2);
    assert!(matches!(rows[0].values[0], ParsedValue::Other(_)));
    assert!(matches!(rows[0].values[1], ParsedValue::Integer(42)));
}

#[test]
fn copy_helpers_preserve_leading_tabs_spaces_and_decode_hex() {
    // Leading \t is an empty first column, not whitespace to trim!
    assert_eq!(trim_copy_data(b"\n\tsecond\n\\.\n"), b"\tsecond\n\\.\n");
    assert_eq!(trim_copy_data(b"\r\n leading\tcol2\n"), b" leading\tcol2\n");

    // WITH (FORMAT text) after FROM stdin must not be parsed as column list.
    assert!(parse_copy_columns("COPY public.users FROM stdin WITH (FORMAT text);").is_empty());
    assert_eq!(
        parse_copy_columns("COPY public.users (id, name) FROM stdin WITH (FORMAT text);"),
        vec!["id", "name"]
    );

    // Hex escape \x41 -> 'A'
    assert_eq!(decode_copy_escapes(b"hello\\x20\\x41"), b"hello A");

    // 1-column COPY into multi-column table must keep empty-line row as "".
    let mut builder = SchemaBuilder::new();
    builder.parse_create_table("CREATE TABLE t (id INT, note TEXT);");
    let schema = builder.build();
    let table = schema.get_table("t").unwrap();
    let rows = parse_postgres_copy_rows(b"\n\\.\n", table, vec!["note".to_string()]).unwrap();
    assert_eq!(rows.len(), 1);
}

#[test]
fn pk_value_int_and_bigint_equal_and_hash_identically() {
    let v_int = PkValue::Int(42);
    let v_big = PkValue::BigInt(42);
    assert_eq!(v_int, v_big);

    assert_eq!(
        hash_pk_values(std::slice::from_ref(&v_int)),
        hash_pk_values(std::slice::from_ref(&v_big))
    );

    let t_int: PkTuple = smallvec::smallvec![v_int];
    let t_big: PkTuple = smallvec::smallvec![v_big];
    assert_eq!(hash_pk_tuple(&t_int), hash_pk_tuple(&t_big));
    assert_eq!(t_int, t_big);
}
