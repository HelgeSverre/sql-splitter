//! Regression tests for DuckDB loader, SQL renderer, and profiler audit findings.
#![cfg(feature = "duckdb-query")]

use sql_splitter::duckdb::{QueryConfig, QueryEngine, TypeConverter};
use sql_splitter::generate::Generate;
use sql_splitter::parser::SqlDialect;
use sql_splitter::render::SqlString;
use std::fs;
use tempfile::TempDir;

#[test]
fn duckdb_loader_handles_pg_casts_quoted_public_schema_and_mysql_escaped_quotes() {
    let dir = TempDir::new().unwrap();

    // 1. PG casts + quoted "public" schema + literal 'See public.users'
    let pg_dump = dir.path().join("pg.sql");
    fs::write(
        &pg_dump,
        "CREATE TABLE \"public\".\"users\" (\n\
             id integer NOT NULL,\n\
             status character varying DEFAULT 'active'::character varying NOT NULL,\n\
             tags text DEFAULT '{}'::text[] NOT NULL,\n\
             note text\n\
         );\n\
         INSERT INTO \"public\".\"users\" VALUES (1, 'ok', '{}', 'See public.users');\n",
    )
    .unwrap();

    let mut engine = QueryEngine::new(&QueryConfig {
        dialect: Some(SqlDialect::Postgres),
        ..Default::default()
    })
    .unwrap();
    engine
        .import_dump(&pg_dump)
        .expect("PG dump should load into DuckDB");
    let res = engine.query("SELECT note FROM users WHERE id = 1").unwrap();
    assert_eq!(res.rows.len(), 1);
    assert_eq!(
        res.rows[0][0], "See public.users",
        "strip_schema_prefix corrupted string literal"
    );

    // 2. MySQL \' before backtick inside string literal
    let mysql_dump = dir.path().join("mysql.sql");
    fs::write(
        &mysql_dump,
        "CREATE TABLE `t` (`id` INT, `note` TEXT);\n\
         INSERT INTO `t` VALUES (1, 'O\\'Brien `note`');\n",
    )
    .unwrap();
    let mut engine = QueryEngine::new(&QueryConfig {
        dialect: Some(SqlDialect::MySql),
        ..Default::default()
    })
    .unwrap();
    engine
        .import_dump(&mysql_dump)
        .expect("MySQL dump should load into DuckDB");
    let res = engine.query("SELECT note FROM t WHERE id = 1").unwrap();
    assert_eq!(res.rows[0][0], "O'Brien `note`");
}

#[test]
fn duckdb_type_converter_and_pre_1970_timestamp() {
    assert_eq!(
        TypeConverter::convert("CHARACTER VARYING(255)"),
        "VARCHAR(255)"
    );
    assert_eq!(
        TypeConverter::convert("TIMESTAMP(6) WITH TIME ZONE"),
        "TIMESTAMPTZ"
    );
    assert_eq!(TypeConverter::convert("DATETIMEOFFSET(7)"), "TIMESTAMPTZ");

    let dir = TempDir::new().unwrap();
    let dump = dir.path().join("ts.sql");
    fs::write(
        &dump,
        "CREATE TABLE events (id INT, created_at TIMESTAMP);\n\
         INSERT INTO events VALUES (1, '1969-12-31 23:59:59.500000');\n",
    )
    .unwrap();
    let mut engine = QueryEngine::new(&QueryConfig {
        dialect: Some(SqlDialect::Postgres),
        ..Default::default()
    })
    .unwrap();
    engine.import_dump(&dump).unwrap();
    let res = engine.query("SELECT created_at FROM events").unwrap();
    assert!(
        res.rows[0][0].starts_with("1969-12-31 23:59:59"),
        "pre-1970 timestamp was corrupted: {}",
        res.rows[0][0]
    );
}

#[test]
fn render_ddl_sqlite_inline_fks_and_mssql_1000_row_cap_and_mysql_nul_escape() {
    // 1. MySQL NUL byte escape
    let escaped = SqlString::new(SqlDialect::MySql, "a\0b").to_string();
    assert_eq!(escaped, "'a\\0b'");

    // 2. SQLite rendered DDL with FK must use inline FOREIGN KEY (not ALTER TABLE ADD FOREIGN KEY)
    let dir = TempDir::new().unwrap();
    let src_dump = dir.path().join("src.sql");
    fs::write(
        &src_dump,
        "CREATE TABLE users (id INT PRIMARY KEY);\n\
         CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, FOREIGN KEY (user_id) REFERENCES users(id));\n\
         INSERT INTO users VALUES (1);\n\
         INSERT INTO orders VALUES (1, 1);\n",
    )
    .unwrap();

    let sqlite_out = dir.path().join("out_sqlite.sql");
    Generate::builder()
        .input(&src_dump)
        .output(&sqlite_out)
        .output_dialect(SqlDialect::Sqlite)
        .seed(1)
        .run()
        .unwrap();
    let sqlite_sql = fs::read_to_string(&sqlite_out).unwrap();
    assert!(
        !sqlite_sql.contains("ALTER TABLE"),
        "SQLite DDL must not emit ALTER TABLE ADD FOREIGN KEY:\n{sqlite_sql}"
    );
    assert!(
        sqlite_sql.contains("FOREIGN KEY"),
        "SQLite DDL should emit inline FOREIGN KEY:\n{sqlite_sql}"
    );

    // 3. MSSQL INSERT batches must never exceed 1000 rows per INSERT
    let mssql_out = dir.path().join("out_mssql.sql");
    let status = std::process::Command::new(env!("CARGO_BIN_EXE_sql-splitter"))
        .args([
            "generate",
            src_dump.to_str().unwrap(),
            "-o",
            mssql_out.to_str().unwrap(),
            "--dialect",
            "mssql",
            "--batch-size",
            "5000",
            "--table-rows",
            "users=1005",
            "--seed",
            "1",
        ])
        .status()
        .unwrap();
    assert!(status.success());
    let mssql_sql = fs::read_to_string(&mssql_out).unwrap();
    let users_inserts = mssql_sql.matches("INSERT INTO [users]").count();
    assert!(
        users_inserts >= 2,
        "1005 rows in MSSQL must be split into >= 2 INSERT statements (<=1000 rows each), got {users_inserts}"
    );
}
