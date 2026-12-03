//! Regression tests for SQL dialect converter audit findings.

use sql_splitter::convert::copy_to_insert::parse_copy_header;
use sql_splitter::convert::Converter;
use sql_splitter::parser::SqlDialect;

fn convert_one(sql: &str, from: SqlDialect, to: SqlDialect) -> String {
    let mut conv = Converter::new(from, to);
    let out = conv.convert_statement(sql.as_bytes()).unwrap();
    String::from_utf8(out).unwrap()
}

#[test]
fn postgres_cast_stripping_preserves_not_null_and_strips_array_brackets() {
    let sql = "CREATE TABLE t (status character varying DEFAULT 'active'::character varying NOT NULL, tags text DEFAULT '{}'::text[] NOT NULL);";
    let out = convert_one(sql, SqlDialect::Postgres, SqlDialect::MySql);
    assert!(
        out.contains("DEFAULT 'active' NOT NULL"),
        "NOT NULL was dropped by strip_postgres_casts:\n{out}"
    );
    assert!(
        !out.contains("'{}'[]"),
        "dangling [] left behind by strip_postgres_casts:\n{out}"
    );
}

#[test]
fn postgres_serial_conversion_does_not_corrupt_serial_number_identifier() {
    let sql = "CREATE TABLE devices (id SERIAL PRIMARY KEY, serial_number VARCHAR(50));";
    for to in [SqlDialect::MySql, SqlDialect::Sqlite] {
        let out = convert_one(sql, SqlDialect::Postgres, to);
        assert!(
            out.contains("serial_number"),
            "serial_number corrupted for {to:?}:\n{out}"
        );
    }
}

#[test]
fn mysql_int11_not_null_auto_increment_converts_to_serial_in_postgres() {
    let sql = "CREATE TABLE `users` (`id` INT(11) NOT NULL AUTO_INCREMENT PRIMARY KEY, `big_id` BIGINT(20) NOT NULL AUTO_INCREMENT);";
    let out = convert_one(sql, SqlDialect::MySql, SqlDialect::Postgres);
    assert!(
        out.contains("SERIAL") && !out.contains("AUTO_INCREMENT"),
        "expected SERIAL for INT(11) NOT NULL AUTO_INCREMENT:\n{out}"
    );
    assert!(
        out.contains("BIGSERIAL"),
        "expected BIGSERIAL for BIGINT(20) NOT NULL AUTO_INCREMENT:\n{out}"
    );
}

#[test]
fn type_mapper_skips_quoted_identifiers_and_string_literals() {
    let sql = "CREATE TABLE `date` (`time` VARCHAR(50) DEFAULT 'json');";
    let out = convert_one(sql, SqlDialect::MySql, SqlDialect::Sqlite);
    assert!(
        out.contains("\"date\"") && out.contains("\"time\"") && out.contains("'json'"),
        "TypeMapper corrupted quoted identifiers or string literals:\n{out}"
    );
}

#[test]
fn mysql_escaped_quote_in_insert_does_not_corrupt_backticks_inside_string() {
    let sql = "INSERT INTO `t` VALUES ('it\\'s `x`', `col`);";
    let out = convert_one(sql, SqlDialect::MySql, SqlDialect::Postgres);
    assert!(
        out.contains("'it''s `x`'"),
        "backticks inside string literal were rewritten:\n{out}"
    );
}

#[test]
fn mssql_bracketed_timestamp_converts_to_bytea_in_postgres() {
    let sql = "CREATE TABLE [dbo].[t] ([id] [INT], [ver] [TIMESTAMP]);";
    let out = convert_one(sql, SqlDialect::Mssql, SqlDialect::Postgres);
    assert!(
        out.contains("BYTEA"),
        "expected [TIMESTAMP] -> BYTEA in Postgres:\n{out}"
    );
}

#[test]
fn convert_other_does_not_drop_views_mentioning_pragma_or_grant() {
    let sql_sqlite = "CREATE VIEW v AS SELECT 'PRAGMA' AS k;";
    let out_sqlite = convert_one(sql_sqlite, SqlDialect::Sqlite, SqlDialect::Postgres);
    assert!(
        out_sqlite.contains("CREATE VIEW"),
        "view mentioning PRAGMA was dropped:\n{out_sqlite}"
    );

    let sql_pg = "CREATE VIEW v AS SELECT 'GRANT ' AS a;";
    let out_pg = convert_one(sql_pg, SqlDialect::Postgres, SqlDialect::MySql);
    assert!(
        out_pg.contains("CREATE VIEW"),
        "view mentioning GRANT was dropped:\n{out_pg}"
    );
}

#[test]
fn standard_to_mysql_escapes_literal_backslashes_in_strings() {
    let sql = "INSERT INTO \"t\" VALUES ('C:\\Users\\name');";
    let out = convert_one(sql, SqlDialect::Postgres, SqlDialect::MySql);
    assert!(
        out.contains("'C:\\\\Users\\\\name'"),
        "backslashes not escaped for MySQL:\n{out}"
    );
}

#[test]
fn mssql_drop_table_strips_dbo_prefix() {
    let sql = "DROP TABLE [dbo].[users];";
    let out = convert_one(sql, SqlDialect::Mssql, SqlDialect::Postgres);
    assert!(
        !out.contains("dbo"),
        "dbo prefix remained in DROP TABLE:\n{out}"
    );
}

#[test]
fn parse_copy_header_handles_hyphenated_and_comma_quoted_identifiers() {
    let header =
        parse_copy_header("COPY public.\"user-events\" (\"event-id\", \"a,b\") FROM stdin;")
            .expect("should parse hyphenated COPY header");
    assert_eq!(header.schema.as_deref(), Some("public"));
    assert_eq!(header.table, "user-events");
    assert_eq!(header.columns, vec!["event-id", "a,b"]);
}
