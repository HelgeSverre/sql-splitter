//! Regression tests for splitter, writer, merger, order, and analyzer audit findings.

use sql_splitter::analyzer::Analyzer;
use sql_splitter::merger::Merger;
use sql_splitter::parser::SqlDialect;
use sql_splitter::splitter::Splitter;
use std::collections::HashSet;
use std::fs;
use std::process::Command;
use tempfile::TempDir;

#[test]
fn splitter_routes_copy_block_starting_with_sql_and_eof_without_newline() {
    let dir = TempDir::new().unwrap();
    let input = dir.path().join("dump.sql");
    let out = dir.path().join("tables");

    // First line of COPY data starts with `INSERT INTO other ...`, and terminator `\.` has no trailing newline.
    let sql = "\
CREATE TABLE audit_logs (id int, msg text);\n\
COPY audit_logs (id, msg) FROM stdin;\n\
INSERT INTO fake VALUES (1)\tfirst\n\
2\tsecond\n\
\\.";
    fs::write(&input, sql).unwrap();

    let stats = Splitter::new(input, out.clone())
        .with_dialect(SqlDialect::Postgres)
        .split()
        .unwrap();

    assert_eq!(stats.tables_found, 1);
    assert!(!out.join("fake.sql").exists());
    let content = fs::read_to_string(out.join("audit_logs.sql")).unwrap();
    assert!(content.contains("INSERT INTO fake VALUES (1)\tfirst"));
    assert!(content.contains("2\tsecond"));
}

#[test]
fn splitter_mssql_trailing_comment_before_go_keeps_semicolon_outside_comment() {
    let dir = TempDir::new().unwrap();
    let input = dir.path().join("mssql.sql");
    let out = dir.path().join("tables");

    let sql = "INSERT INTO [dbo].[users] VALUES (1) -- trailing note\nGO\nINSERT INTO [dbo].[users] VALUES (2)\nGO\n";
    fs::write(&input, sql).unwrap();

    Splitter::new(input, out.clone())
        .with_dialect(SqlDialect::Mssql)
        .split()
        .unwrap();

    let content = fs::read_to_string(out.join("dbo.users.sql")).unwrap();
    assert!(
        !content.contains("-- trailing note;"),
        "semicolon was swallowed by line comment:\n{content}"
    );
}

#[test]
fn merger_excludes_output_file_strips_bom_and_matches_tables_case_insensitively() {
    let dir = TempDir::new().unwrap();
    // Write BOM-prefixed file + normal file
    let mut users_bytes = vec![0xEF, 0xBB, 0xBF];
    users_bytes.extend_from_slice(b"CREATE TABLE users (id INT);\n");
    fs::write(dir.path().join("users.sql"), &users_bytes).unwrap();
    fs::write(
        dir.path().join("orders.sql"),
        b"CREATE TABLE orders (id INT);\n",
    )
    .unwrap();

    // Pre-existing output file inside input_dir that sorts last
    let out_inside = dir.path().join("zzz_merged.sql");
    fs::write(&out_inside, b"-- old output\n").unwrap();

    let stats = Merger::new(dir.path().to_path_buf(), Some(out_inside.clone()))
        .with_tables(HashSet::from(["Users".to_string()]))
        .merge()
        .unwrap();

    assert_eq!(stats.tables_merged, 1);
    let merged = fs::read(&out_inside).unwrap();
    assert!(
        !merged.windows(3).any(|w| w == [0xEF, 0xBB, 0xBF]),
        "UTF-8 BOM leaked into merged output"
    );

    // Also test merging ALL files into out_inside does not include zzz_merged.sql
    let stats_all = Merger::new(dir.path().to_path_buf(), Some(out_inside.clone()))
        .merge()
        .unwrap();
    assert_eq!(stats_all.tables_merged, 2);
}

#[test]
fn analyzer_counts_postgres_copy_bytes_and_groups_case_insensitively() {
    let dir = TempDir::new().unwrap();
    let input = dir.path().join("pg.sql");

    let mut sql = String::from(
        "CREATE TABLE Users (id int, payload text);\n\
         COPY users (id, payload) FROM stdin;\n",
    );
    for i in 0..100 {
        sql.push_str(&format!("{i}\t{}\n", "x".repeat(50)));
    }
    sql.push_str("\\.\n");
    fs::write(&input, &sql).unwrap();

    let stats = Analyzer::new(input)
        .with_dialect(SqlDialect::Postgres)
        .analyze()
        .unwrap();

    assert_eq!(
        stats.len(),
        1,
        "expected case-insensitive grouping: {stats:?}"
    );
    assert!(
        stats[0].total_bytes > 5000,
        "expected COPY data bytes to be counted, got {}",
        stats[0].total_bytes
    );
}

#[test]
fn order_keeps_footers_after_tables_and_preserves_case_mismatched_inserts() {
    let dir = TempDir::new().unwrap();
    let input = dir.path().join("dump.sql");
    let output = dir.path().join("ordered.sql");

    let sql = "\
SET FOREIGN_KEY_CHECKS = 0;\n\
CREATE TABLE Users (id INT PRIMARY KEY);\n\
INSERT INTO users VALUES (1);\n\
CREATE VIEW active_users AS SELECT * FROM Users;\n\
SET FOREIGN_KEY_CHECKS = 1;\n";
    fs::write(&input, sql).unwrap();

    let bin = env!("CARGO_BIN_EXE_sql-splitter");
    let status = Command::new(bin)
        .args([
            "order",
            input.to_str().unwrap(),
            "-o",
            output.to_str().unwrap(),
            "--dialect",
            "mysql",
        ])
        .status()
        .unwrap();
    assert!(status.success());

    let out = fs::read_to_string(&output).unwrap();
    let create_pos = out
        .find("CREATE TABLE Users")
        .expect("CREATE TABLE present");
    let insert_pos = out
        .find("INSERT INTO users")
        .expect("INSERT present (case mismatch)");
    let view_pos = out
        .find("CREATE VIEW active_users")
        .expect("CREATE VIEW present");
    let fk_on_pos = out
        .find("SET FOREIGN_KEY_CHECKS = 1")
        .expect("footer present");

    assert!(create_pos < insert_pos);
    assert!(
        insert_pos < view_pos,
        "CREATE VIEW hoisted before tables:\n{out}"
    );
    assert!(
        insert_pos < fk_on_pos,
        "SET FOREIGN_KEY_CHECKS = 1 hoisted before tables:\n{out}"
    );
}
