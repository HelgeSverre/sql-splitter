//! Regression tests for validate, diff, sample, shard, and transform_common audit findings.

use sql_splitter::differ::{format_diff, DiffConfig, DiffOutputFormat, Differ};
use sql_splitter::parser::SqlDialect;
use sql_splitter::sample::{self, SampleConfig, SampleMode};
use sql_splitter::shard::{self, ShardConfig};
use sql_splitter::transform_common::{is_lookup_table, is_numeric, is_system_table};
use sql_splitter::validate::{ValidateOptions, Validator};
use std::fs;
use tempfile::TempDir;

#[test]
fn transform_common_schema_qualified_classification_and_strict_is_numeric() {
    assert!(is_system_table("public.migrations"));
    assert!(is_system_table("dbo.sessions"));
    assert!(is_lookup_table("public.countries"));
    assert!(is_lookup_table("dbo.currencies"));

    // Invalid / string-like values must NOT pass is_numeric
    assert!(!is_numeric(b"1e"));
    assert!(!is_numeric(b"e1"));
    assert!(!is_numeric(b"1e2e3"));
    assert!(!is_numeric(b"00123"));
    assert!(!is_numeric(b"+15551234"));
    assert!(!is_numeric(b"."));
    assert!(!is_numeric(b"-"));

    // Valid numbers must pass
    assert!(is_numeric(b"0"));
    assert!(is_numeric(b"42"));
    assert!(is_numeric(b"-3.14"));
    assert!(is_numeric(b"1e-5"));
    assert!(is_numeric(b"1.5E+10"));
}

#[test]
fn validate_does_not_report_false_fk_missing_parent_when_parent_hits_max_rows() {
    let dir = TempDir::new().unwrap();
    let dump = dir.path().join("dump.sql");
    let sql = "\
CREATE TABLE users (id INT PRIMARY KEY);
CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, FOREIGN KEY (user_id) REFERENCES users(id));
INSERT INTO users VALUES (1), (2), (3), (4), (5);
INSERT INTO orders VALUES (10, 1), (11, 2);
";
    fs::write(&dump, sql).unwrap();

    let summary = Validator::new(ValidateOptions {
        path: dump,
        dialect: Some(SqlDialect::MySql),
        progress: false,
        strict: false,
        json: false,
        max_rows_per_table: 3, // users exceeds cap -> pk_values becomes None
        fk_checks_enabled: true,
        max_pk_fk_keys: None,
    })
    .validate()
    .unwrap();

    let fk_errors: Vec<_> = summary
        .issues
        .iter()
        .filter(|i| i.code == "FK_MISSING_PARENT")
        .collect();
    assert!(
        fk_errors.is_empty(),
        "expected no false FK_MISSING_PARENT when parent hit max_rows_per_table, got: {fk_errors:?}"
    );
}

#[test]
fn differ_sql_output_dialect_correctness_and_ignored_column_insert_no_false_mods() {
    let dir = TempDir::new().unwrap();
    let old_sql = dir.path().join("old.sql");
    let new_sql = dir.path().join("new.sql");

    // 1. MSSQL ADD column & nullability-only change
    fs::write(
        &old_sql,
        "CREATE TABLE [dbo].[users] ([id] INT PRIMARY KEY, [name] NVARCHAR(100) NULL);\n",
    )
    .unwrap();
    fs::write(
        &new_sql,
        "CREATE TABLE [dbo].[users] ([id] INT PRIMARY KEY, [name] NVARCHAR(100) NOT NULL, [age] INT NULL);\n",
    )
    .unwrap();

    let res = Differ::new(DiffConfig {
        old_path: old_sql.clone(),
        new_path: new_sql.clone(),
        dialect: Some(SqlDialect::Mssql),
        schema_only: true,
        ..Default::default()
    })
    .diff()
    .unwrap();
    let sql_out = format_diff(&res, DiffOutputFormat::Sql, SqlDialect::Mssql);
    assert!(
        !sql_out.contains("ADD COLUMN"),
        "MSSQL emitted invalid ADD COLUMN:\n{sql_out}"
    );
    assert!(
        !sql_out.contains("-- unknown type"),
        "MSSQL emitted broken -- unknown type comment:\n{sql_out}"
    );

    // 2. Added ignored column must not cause 100% false row modifications
    let old_data = dir.path().join("old_data.sql");
    let new_data = dir.path().join("new_data.sql");
    fs::write(
        &old_data,
        "CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT);\nINSERT INTO t VALUES (1, 10, 'hi');\n",
    )
    .unwrap();
    fs::write(
        &new_data,
        "CREATE TABLE t (id INT PRIMARY KEY, extra INT, a INT, b TEXT);\nINSERT INTO t VALUES (1, 999, 10, 'hi');\n",
    )
    .unwrap();

    let data_res = Differ::new(DiffConfig {
        old_path: old_data,
        new_path: new_data,
        dialect: Some(SqlDialect::MySql),
        ignore_columns: vec!["*.extra".to_string()],
        ..Default::default()
    })
    .diff()
    .unwrap();

    let t_diff = data_res
        .data
        .as_ref()
        .unwrap()
        .tables
        .get("t")
        .expect("table t diff");
    assert_eq!(
        t_diff.modified_count, 0,
        "adding an ignored column caused false row modifications"
    );
}

#[test]
fn sample_classifies_rootless_lookup_and_system_tables_correctly() {
    let dir = TempDir::new().unwrap();
    let dump = dir.path().join("dump.sql");
    let out = dir.path().join("sampled.sql");

    let mut sql = String::from(
        "CREATE TABLE countries (id INT PRIMARY KEY, code VARCHAR(2));\n\
         CREATE TABLE migrations (id INT PRIMARY KEY, name VARCHAR(50));\n\
         CREATE TABLE users (id INT PRIMARY KEY, country_id INT, FOREIGN KEY (country_id) REFERENCES countries(id));\n",
    );
    for i in 1..=20 {
        sql.push_str(&format!("INSERT INTO countries VALUES ({i}, 'C{i}');\n"));
        sql.push_str(&format!("INSERT INTO migrations VALUES ({i}, 'm{i}');\n"));
        sql.push_str(&format!("INSERT INTO users VALUES ({i}, {i});\n"));
    }
    fs::write(&dump, &sql).unwrap();

    let stats = sample::run(SampleConfig {
        input: dump,
        output: Some(out),
        dialect: SqlDialect::MySql,
        mode: SampleMode::Rows(2),
        preserve_relations: true,
        seed: 42,
        ..Default::default()
    })
    .unwrap();

    let countries = stats
        .table_stats
        .iter()
        .find(|t| t.name == "countries")
        .expect("countries stats");
    assert_eq!(
        countries.rows_selected, 20,
        "lookup table `countries` should be included in full, got {}",
        countries.rows_selected
    );

    let migrations_selected = stats
        .table_stats
        .iter()
        .find(|t| t.name == "migrations")
        .map(|t| t.rows_selected)
        .unwrap_or(0);
    assert_eq!(
        migrations_selected, 0,
        "system table `migrations` should be skipped, got {migrations_selected}"
    );
}

#[test]
fn shard_does_not_leak_other_tenants_via_lookup_fk_and_matches_numeric_varchar_tenant() {
    let dir = TempDir::new().unwrap();
    let dump = dir.path().join("dump.sql");
    let out = dir.path().join("shard.sql");

    let sql = "\
CREATE TABLE countries (id INT PRIMARY KEY, code VARCHAR(2));
CREATE TABLE users (id INT PRIMARY KEY, tenant_id VARCHAR(20) NOT NULL);
CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, country_id INT, FOREIGN KEY (user_id) REFERENCES users(id), FOREIGN KEY (country_id) REFERENCES countries(id));
INSERT INTO countries VALUES (1, 'NO'), (2, 'SE');
INSERT INTO users VALUES (10, '12345'), (20, '99999');
INSERT INTO orders VALUES (100, 10, 1), (200, 20, 1);
";
    fs::write(&dump, sql).unwrap();

    let stats = shard::run(ShardConfig {
        input: dump,
        output: Some(out.clone()),
        dialect: SqlDialect::MySql,
        tenant_column: Some("tenant_id".to_string()),
        tenant_value: "12345".to_string(),
        ..Default::default()
    })
    .unwrap();

    let users_stats = stats
        .table_stats
        .iter()
        .find(|t| t.name == "users")
        .expect("users stats");
    assert_eq!(
        users_stats.rows_selected, 1,
        "numeric VARCHAR tenant_id '12345' should match 1 user"
    );

    let orders_stats = stats
        .table_stats
        .iter()
        .find(|t| t.name == "orders")
        .expect("orders stats");
    assert_eq!(
        orders_stats.rows_selected, 1,
        "orders should NOT leak tenant 99999 via countries lookup FK, got {}",
        orders_stats.rows_selected
    );
}
