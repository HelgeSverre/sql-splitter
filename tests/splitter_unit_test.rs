use sql_splitter::parser::ContentFilter;
use sql_splitter::splitter::{Compression, Splitter};
use std::io::Read;
use tempfile::TempDir;

/// Split with each compression format and verify every output file decompresses
/// byte-identically to the plain `.sql` split (using the crate's own decoders).
#[test]
fn test_splitter_output_compression_roundtrip() {
    let dump = b"CREATE TABLE `users` (id INT);\nINSERT INTO `users` VALUES (1),(2);\nCREATE TABLE `orders` (id INT);\nINSERT INTO `orders` VALUES (10);\n";

    let temp = TempDir::new().unwrap();
    let input = temp.path().join("in.sql");
    std::fs::write(&input, dump).unwrap();

    // Reference: plain split.
    let plain_dir = temp.path().join("plain");
    Splitter::new(input.clone(), plain_dir.clone())
        .split()
        .unwrap();

    for (fmt, ext) in [
        (Compression::Gzip, "gz"),
        (Compression::Bzip2, "bz2"),
        (Compression::Xz, "xz"),
        (Compression::Zstd, "zst"),
    ] {
        let out_dir = temp.path().join(format!("out_{ext}"));
        Splitter::new(input.clone(), out_dir.clone())
            .with_output_compression(fmt)
            .split()
            .unwrap();

        for table in ["users", "orders"] {
            let plain = std::fs::read(plain_dir.join(format!("{table}.sql"))).unwrap();
            let comp_path = out_dir.join(format!("{table}.sql.{ext}"));
            assert!(comp_path.exists(), "missing {comp_path:?}");

            let comp = std::fs::File::open(&comp_path).unwrap();
            let mut reader = fmt.wrap_reader(Box::new(comp)).unwrap();
            let mut decoded = Vec::new();
            reader.read_to_end(&mut decoded).unwrap();

            assert_eq!(
                decoded, plain,
                "{fmt} output for {table} did not round-trip to the plain .sql"
            );
        }
    }
}

#[test]
fn test_splitter_basic() {
    let temp_dir = TempDir::new().unwrap();
    let input_file = temp_dir.path().join("input.sql");
    let output_dir = temp_dir.path().join("output");

    std::fs::write(
        &input_file,
        b"CREATE TABLE users (id INT);\nINSERT INTO users VALUES (1);\nCREATE TABLE posts (id INT);\n",
    )
    .unwrap();

    let splitter = Splitter::new(input_file, output_dir.clone());
    let stats = splitter.split().unwrap();

    assert_eq!(stats.tables_found, 2);
    assert_eq!(stats.statements_processed, 3);

    assert!(output_dir.join("users.sql").exists());
    assert!(output_dir.join("posts.sql").exists());
}

#[test]
fn test_splitter_dry_run() {
    let temp_dir = TempDir::new().unwrap();
    let input_file = temp_dir.path().join("input.sql");
    let output_dir = temp_dir.path().join("output");

    std::fs::write(&input_file, b"CREATE TABLE users (id INT);").unwrap();

    let splitter = Splitter::new(input_file, output_dir.clone()).with_dry_run(true);
    let stats = splitter.split().unwrap();

    assert_eq!(stats.tables_found, 1);
    assert!(!output_dir.exists());
}

#[test]
fn test_splitter_table_filter() {
    let temp_dir = TempDir::new().unwrap();
    let input_file = temp_dir.path().join("input.sql");
    let output_dir = temp_dir.path().join("output");

    std::fs::write(
        &input_file,
        b"CREATE TABLE users (id INT);\nCREATE TABLE posts (id INT);\nCREATE TABLE orders (id INT);",
    )
    .unwrap();

    let splitter = Splitter::new(input_file, output_dir.clone())
        .with_table_filter(vec!["users".to_string(), "orders".to_string()]);
    let stats = splitter.split().unwrap();

    assert_eq!(stats.tables_found, 2);
    assert!(output_dir.join("users.sql").exists());
    assert!(!output_dir.join("posts.sql").exists());
    assert!(output_dir.join("orders.sql").exists());
}

#[test]
fn test_splitter_schema_only() {
    let temp_dir = TempDir::new().unwrap();
    let input_file = temp_dir.path().join("input.sql");
    let output_dir = temp_dir.path().join("output");

    std::fs::write(
        &input_file,
        b"CREATE TABLE users (id INT);\nINSERT INTO users VALUES (1);\nINSERT INTO users VALUES (2);",
    )
    .unwrap();

    let splitter = Splitter::new(input_file, output_dir.clone())
        .with_content_filter(ContentFilter::SchemaOnly);
    let stats = splitter.split().unwrap();

    assert_eq!(stats.tables_found, 1);
    assert_eq!(stats.statements_processed, 1); // Only CREATE TABLE

    let content = std::fs::read_to_string(output_dir.join("users.sql")).unwrap();
    assert!(content.contains("CREATE TABLE"));
    assert!(!content.contains("INSERT"));
}

#[test]
fn test_splitter_data_only() {
    let temp_dir = TempDir::new().unwrap();
    let input_file = temp_dir.path().join("input.sql");
    let output_dir = temp_dir.path().join("output");

    std::fs::write(
        &input_file,
        b"CREATE TABLE users (id INT);\nINSERT INTO users VALUES (1);\nINSERT INTO users VALUES (2);",
    )
    .unwrap();

    let splitter =
        Splitter::new(input_file, output_dir.clone()).with_content_filter(ContentFilter::DataOnly);
    let stats = splitter.split().unwrap();

    assert_eq!(stats.tables_found, 1);
    assert_eq!(stats.statements_processed, 2); // Only INSERTs

    let content = std::fs::read_to_string(output_dir.join("users.sql")).unwrap();
    assert!(!content.contains("CREATE TABLE"));
    assert!(content.contains("INSERT"));
}

#[test]
#[cfg(feature = "compression")]
fn test_splitter_gzip_compressed() {
    use flate2::write::GzEncoder;
    use flate2::Compression as GzCompression;
    use std::io::Write;

    let temp_dir = TempDir::new().unwrap();
    let input_file = temp_dir.path().join("input.sql.gz");
    let output_dir = temp_dir.path().join("output");

    // Create gzipped SQL file
    let file = std::fs::File::create(&input_file).unwrap();
    let mut encoder = GzEncoder::new(file, GzCompression::default());
    encoder
        .write_all(b"CREATE TABLE users (id INT);\nINSERT INTO users VALUES (1);")
        .unwrap();
    encoder.finish().unwrap();

    let splitter = Splitter::new(input_file, output_dir.clone());
    let stats = splitter.split().unwrap();

    assert_eq!(stats.tables_found, 1);
    assert_eq!(stats.statements_processed, 2);
    assert!(output_dir.join("users.sql").exists());
}

#[test]
#[cfg(not(feature = "compression"))]
fn test_splitter_compressed_input_requires_feature() {
    let temp_dir = TempDir::new().unwrap();
    let input_file = temp_dir.path().join("input.sql.gz");
    let output_dir = temp_dir.path().join("output");

    std::fs::write(
        &input_file,
        b"\x1f\x8b\x08\x00\\\x06\x03j\x02\xffs\x0eru\x0cqU\x08qt\xf2qU(-N-*V\xd0\xc8LQ\xf0\xf4\x0b\xd1\xb4\xe6\x02\x00^\xb7Dc\x1d\x00\x00\x00",
    )
    .unwrap();

    let splitter = Splitter::new(input_file, output_dir);
    let err = match splitter.split() {
        Ok(_) => panic!("expected compressed input to fail without `compression` feature"),
        Err(err) => err,
    };
    assert!(err
        .chain()
        .any(|cause| cause.to_string() == "compressed input requires the `compression` feature"));
}

#[test]
fn test_compression_detection() {
    assert_eq!(
        Compression::from_path(std::path::Path::new("file.sql")),
        Compression::None
    );
    assert_eq!(
        Compression::from_path(std::path::Path::new("file.sql.gz")),
        Compression::Gzip
    );
    assert_eq!(
        Compression::from_path(std::path::Path::new("file.sql.bz2")),
        Compression::Bzip2
    );
    assert_eq!(
        Compression::from_path(std::path::Path::new("file.sql.xz")),
        Compression::Xz
    );
    assert_eq!(
        Compression::from_path(std::path::Path::new("file.sql.zst")),
        Compression::Zstd
    );
}

// =============================================================================
// Dialect-Specific Split Tests
// =============================================================================

use sql_splitter::parser::SqlDialect;

#[test]
fn test_splitter_postgres_dialect() {
    let temp_dir = TempDir::new().unwrap();
    let input_file = temp_dir.path().join("input.sql");
    let output_dir = temp_dir.path().join("output");

    std::fs::write(
        &input_file,
        br#"
CREATE TABLE "users" (
    "id" SERIAL PRIMARY KEY,
    "name" VARCHAR(255)
);

INSERT INTO "users" ("id", "name") VALUES (1, 'Alice');
INSERT INTO "users" ("id", "name") VALUES (2, 'Bob');

CREATE TABLE "orders" (
    "id" SERIAL PRIMARY KEY,
    "user_id" INTEGER,
    FOREIGN KEY ("user_id") REFERENCES "users"("id")
);

INSERT INTO "orders" ("id", "user_id") VALUES (1, 1);
"#,
    )
    .unwrap();

    let splitter = Splitter::new(input_file, output_dir.clone()).with_dialect(SqlDialect::Postgres);
    let stats = splitter.split().unwrap();

    assert_eq!(stats.tables_found, 2);
    assert!(output_dir.join("users.sql").exists());
    assert!(output_dir.join("orders.sql").exists());

    let content = std::fs::read_to_string(output_dir.join("users.sql")).unwrap();
    assert!(content.contains("CREATE TABLE"));
    assert!(content.contains("INSERT INTO"));
}

#[test]
fn test_splitter_sqlite_dialect() {
    let temp_dir = TempDir::new().unwrap();
    let input_file = temp_dir.path().join("input.sql");
    let output_dir = temp_dir.path().join("output");

    std::fs::write(
        &input_file,
        br#"
CREATE TABLE "users" (
    "id" INTEGER PRIMARY KEY,
    "name" TEXT
);

INSERT INTO "users" VALUES (1, 'Alice');
INSERT INTO "users" VALUES (2, 'Bob');

CREATE TABLE "orders" (
    "id" INTEGER PRIMARY KEY,
    "user_id" INTEGER,
    FOREIGN KEY ("user_id") REFERENCES "users"("id")
);

INSERT INTO "orders" VALUES (1, 1);
"#,
    )
    .unwrap();

    let splitter = Splitter::new(input_file, output_dir.clone()).with_dialect(SqlDialect::Sqlite);
    let stats = splitter.split().unwrap();

    assert_eq!(stats.tables_found, 2);
    assert!(output_dir.join("users.sql").exists());
    assert!(output_dir.join("orders.sql").exists());

    let content = std::fs::read_to_string(output_dir.join("users.sql")).unwrap();
    assert!(content.contains("CREATE TABLE"));
    assert!(content.contains("INSERT INTO"));
}

#[test]
fn test_splitter_mssql_dialect() {
    let fixture_path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/static/mssql/simple.sql");
    let temp_dir = TempDir::new().unwrap();
    let output_dir = temp_dir.path().join("output");

    let splitter = Splitter::new(fixture_path, output_dir.clone()).with_dialect(SqlDialect::Mssql);
    let stats = splitter.split().unwrap();

    assert_eq!(stats.tables_found, 2);
    assert!(output_dir.join("dbo.users.sql").exists());
    assert!(output_dir.join("dbo.orders.sql").exists());
}

// =============================================================================
// Dialect-Specific Split→Merge Roundtrip Tests
// =============================================================================

use sql_splitter::merger::Merger;

#[test]
fn test_split_merge_postgres_roundtrip() {
    let temp_dir = TempDir::new().unwrap();
    let input_file = temp_dir.path().join("input.sql");
    let split_dir = temp_dir.path().join("split");
    let merged_file = temp_dir.path().join("merged.sql");

    std::fs::write(
        &input_file,
        br#"
CREATE TABLE "users" (
    "id" SERIAL PRIMARY KEY,
    "name" VARCHAR(255)
);

INSERT INTO "users" ("id", "name") VALUES (1, 'Alice');

CREATE TABLE "orders" (
    "id" SERIAL PRIMARY KEY,
    "user_id" INTEGER
);

INSERT INTO "orders" ("id", "user_id") VALUES (1, 1);
"#,
    )
    .unwrap();

    // Split
    let splitter =
        Splitter::new(input_file.clone(), split_dir.clone()).with_dialect(SqlDialect::Postgres);
    let split_stats = splitter.split().unwrap();
    assert_eq!(split_stats.tables_found, 2);

    // Merge
    let merger = Merger::new(split_dir.clone(), Some(merged_file.clone()))
        .with_dialect(SqlDialect::Postgres)
        .with_header(false);
    let merge_stats = merger.merge().unwrap();
    assert_eq!(merge_stats.tables_merged, 2);

    // Verify merged content
    let content = std::fs::read_to_string(&merged_file).unwrap();
    assert!(content.contains("CREATE TABLE"));
    assert!(content.contains("INSERT INTO"));
}

#[test]
fn test_split_merge_sqlite_roundtrip() {
    let temp_dir = TempDir::new().unwrap();
    let input_file = temp_dir.path().join("input.sql");
    let split_dir = temp_dir.path().join("split");
    let merged_file = temp_dir.path().join("merged.sql");

    std::fs::write(
        &input_file,
        br#"
CREATE TABLE "users" (
    "id" INTEGER PRIMARY KEY,
    "name" TEXT
);

INSERT INTO "users" VALUES (1, 'Alice');

CREATE TABLE "orders" (
    "id" INTEGER PRIMARY KEY,
    "user_id" INTEGER
);

INSERT INTO "orders" VALUES (1, 1);
"#,
    )
    .unwrap();

    // Split
    let splitter =
        Splitter::new(input_file.clone(), split_dir.clone()).with_dialect(SqlDialect::Sqlite);
    let split_stats = splitter.split().unwrap();
    assert_eq!(split_stats.tables_found, 2);

    // Merge
    let merger = Merger::new(split_dir.clone(), Some(merged_file.clone()))
        .with_dialect(SqlDialect::Sqlite)
        .with_header(false);
    let merge_stats = merger.merge().unwrap();
    assert_eq!(merge_stats.tables_merged, 2);

    // Verify merged content
    let content = std::fs::read_to_string(&merged_file).unwrap();
    assert!(content.contains("CREATE TABLE"));
    assert!(content.contains("INSERT INTO"));
}

#[test]
fn test_split_merge_mssql_roundtrip() {
    let fixture_path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/static/mssql/simple.sql");
    let temp_dir = TempDir::new().unwrap();
    let split_dir = temp_dir.path().join("split");
    let merged_file = temp_dir.path().join("merged.sql");

    // Split
    let splitter = Splitter::new(fixture_path, split_dir.clone()).with_dialect(SqlDialect::Mssql);
    let split_stats = splitter.split().unwrap();
    assert_eq!(split_stats.tables_found, 2);

    // Merge
    let merger = Merger::new(split_dir.clone(), Some(merged_file.clone()))
        .with_dialect(SqlDialect::Mssql)
        .with_header(false);
    let merge_stats = merger.merge().unwrap();
    assert_eq!(merge_stats.tables_merged, 2);

    // Verify merged content
    let content = std::fs::read_to_string(&merged_file).unwrap();
    assert!(content.contains("CREATE TABLE") || content.contains("INSERT INTO"));
}

/// PostgreSQL COPY blocks larger than the 256 KiB streaming chunk size must be
/// written out without extra blank lines between chunks and with all rows and
/// the `\.` terminator preserved.
#[test]
fn test_splitter_streams_large_postgres_copy_intact() {
    let temp_dir = TempDir::new().unwrap();
    let input_file = temp_dir.path().join("copy_large.sql");
    let output_dir = temp_dir.path().join("output");

    let mut dump = String::from(
        "CREATE TABLE public.events (id integer, payload text);\n\
         COPY public.events (id, payload) FROM stdin;\n",
    );
    let mut expected_rows = String::new();
    // ~700 KiB of COPY rows -> spans multiple 256 KiB chunks.
    let pad = "x".repeat(120);
    const ROW_COUNT: usize = 5_500;
    for i in 0..ROW_COUNT {
        let line = format!("{i}\t{pad}-{i}\n");
        dump.push_str(&line);
        expected_rows.push_str(&line);
    }
    dump.push_str("\\.\n");
    dump.push_str("CREATE TABLE public.after_copy (id integer);\n");
    std::fs::write(&input_file, &dump).unwrap();

    let splitter = Splitter::new(input_file, output_dir.clone()).with_dialect(SqlDialect::Postgres);
    let stats = splitter.split().unwrap();

    assert_eq!(stats.tables_found, 2);
    assert!(output_dir.join("public.after_copy.sql").exists());

    let events_sql = std::fs::read_to_string(output_dir.join("public.events.sql")).unwrap();
    assert!(
        events_sql.contains(&expected_rows),
        "streamed COPY rows were corrupted or split by extra newlines"
    );
    assert!(
        events_sql.contains("\\.\n"),
        "COPY terminator missing from output"
    );
    let row_lines = events_sql.lines().filter(|l| l.contains('\t')).count();
    assert_eq!(row_lines, ROW_COUNT);
}
