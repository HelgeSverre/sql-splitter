//! SQL dump loader for importing dumps into DuckDB.

use super::batch::{flush_batch, BatchManager, MAX_ROWS_PER_BATCH};
use super::types::TypeConverter;
use super::{is_missing_table_error, ImportStats, QueryConfig};
use crate::convert::copy_to_insert::{
    copy_rows_to_insert, parse_copy_data, parse_copy_header, CopyHeader, CopyValue,
    MAX_ROWS_PER_INSERT,
};
use crate::parser::{
    detect_dialect_from_file, determine_buffer_size, parse_insert_for_bulk, Parser, SqlDialect,
    StatementType,
};
use anyhow::{Context, Result};
use duckdb::Connection;
use indicatif::{ProgressBar, ProgressStyle};
use once_cell::sync::Lazy;
use regex::Regex;
use std::borrow::Cow;
use std::io::Read;
use std::path::Path;

/// A regex and its replacement, applied in table order by `apply_rules`.
type Rule = (&'static Lazy<Regex>, &'static str);

/// Run each rule's `replace_all` in order, only allocating when one matches.
fn apply_rules<'a>(rules: &[Rule], input: &'a str) -> Cow<'a, str> {
    let mut result = Cow::Borrowed(input);
    for (re, replacement) in rules {
        let replaced = re.replace_all(&result, *replacement);
        if let Cow::Owned(s) = replaced {
            result = Cow::Owned(s);
        }
    }
    result
}

/// Loads SQL dumps into a DuckDB database
pub struct DumpLoader<'a> {
    conn: &'a Connection,
    config: &'a QueryConfig,
}

impl<'a> DumpLoader<'a> {
    /// Create a new dump loader
    pub fn new(conn: &'a Connection, config: &'a QueryConfig) -> Self {
        Self { conn, config }
    }

    /// Load a SQL dump file into DuckDB
    pub fn load(&self, dump_path: &Path) -> Result<ImportStats> {
        let start = std::time::Instant::now();
        let mut stats = ImportStats::default();

        // Detect dialect
        let dialect = if let Some(d) = self.config.dialect {
            d
        } else {
            let result = detect_dialect_from_file(dump_path)?;
            result.dialect
        };

        // Get file size for progress
        let file_size = std::fs::metadata(dump_path)?.len();

        // Set up progress bar
        let progress_bar = if self.config.progress {
            let pb = ProgressBar::new(file_size);
            pb.set_style(
                ProgressStyle::default_bar()
                    .template("{spinner:.green} [{elapsed_precise}] [{bar:40.cyan/blue}] {bytes}/{total_bytes} ({percent}%)")
                    .unwrap()
                    .progress_chars("=>-"),
            );
            Some(pb)
        } else {
            None
        };

        // Open file with compression detection (including zip archives,
        // which need the two-phase open in `crate::splitter::open_input`).
        // Progress goes through `open_input_with_progress` so the callback
        // reports raw *compressed* bytes read from disk — the same unit as
        // the bar's `file_size` total — matching every other call site.
        // (Wrapping ProgressReader around the decompressed stream made the
        // bar overshoot its total and pin at 100% for most of the run.)
        let reader: Box<dyn Read> = match &progress_bar {
            Some(pb) => {
                let pb = pb.clone();
                crate::splitter::open_input_with_progress(
                    dump_path,
                    Box::new(move |bytes| pb.set_position(bytes)),
                )
                .context("Failed to open dump file")?
            }
            None => crate::splitter::open_input(dump_path).context("Failed to open dump file")?,
        };

        // Parse and load statements. `Parser` does its own buffering, sized the
        // same way every other command sizes it.
        self.load_statements(
            reader,
            determine_buffer_size(file_size),
            dialect,
            &mut stats,
        )?;

        if let Some(pb) = progress_bar {
            pb.finish_with_message("Import complete");
        }

        stats.duration_secs = start.elapsed().as_secs_f64();
        Ok(stats)
    }

    /// Load statements from a reader
    fn load_statements<R: Read>(
        &self,
        reader: R,
        buffer_size: usize,
        dialect: SqlDialect,
        stats: &mut ImportStats,
    ) -> Result<()> {
        let mut parser = Parser::with_dialect(reader, buffer_size, dialect);

        // A `COPY ... FROM stdin;` header is always followed by its data block as
        // the very next statement. `Some(header)` means load that block; `None`
        // with `skipping_copy_data` set means discard it. Both are driven off
        // `parser.in_copy_data()` so the loader can never desync from the parser
        // about whether a block is even coming.
        let mut pending_copy: Option<CopyHeader> = None;
        let mut skipping_copy_data = false;

        // Track tables that failed (don't exist) to skip subsequent inserts
        let mut failed_tables: std::collections::HashSet<String> = std::collections::HashSet::new();

        // Batch manager for bulk INSERT loading via Appender API
        let mut batch_mgr = BatchManager::new(MAX_ROWS_PER_BATCH);

        while let Some(raw) = parser.read_statement()? {
            // COPY data must be claimed before any SQL parsing: a data row whose
            // first column happens to start with "INSERT INTO ..." would
            // otherwise be dispatched as a statement and executed.
            if let Some(header) = pending_copy.take() {
                // ponytail: `read_statement` hands back a COPY block whole, so peak
                // memory is one block rather than the old 10k-row window (DuckDB is
                // still fed in MAX_ROWS_PER_INSERT chunks inside). Same tradeoff the
                // rest of the codebase already makes. If a pg_dump with one huge
                // table blows memory, switch this loop to `Parser::visit_events`,
                // which streams CopyRow/InsertRow without buffering the block.
                self.process_copy_batch(&header, &raw, stats, &mut failed_tables);
                continue;
            }
            if skipping_copy_data {
                skipping_copy_data = false;
                stats.statements_skipped += 1;
                continue;
            }

            let (stmt_type, table_name) =
                Parser::<&[u8]>::parse_statement_with_dialect(&raw, dialect);

            // Filter tables if specified. A filtered-out COPY header still has to
            // arm the skip flag below, or its data block would be dispatched as
            // SQL on the next iteration.
            if let Some(ref tables) = self.config.tables {
                if !table_name.is_empty()
                    && !tables.iter().any(|t| t.eq_ignore_ascii_case(&table_name))
                {
                    skipping_copy_data = parser.in_copy_data();
                    continue;
                }
            }

            let stmt = String::from_utf8_lossy(&raw);

            match stmt_type {
                StatementType::CreateTable => {
                    let duckdb_sql = self.convert_create_table(&stmt, dialect)?;
                    match self.conn.execute(&duckdb_sql, []) {
                        Ok(_) => stats.tables_created += 1,
                        Err(e) => {
                            stats
                                .warnings
                                .push(format!("Failed to create table {}: {}", table_name, e));
                            stats.statements_skipped += 1;
                        }
                    }
                }
                StatementType::Insert => {
                    // Try bulk loading via Appender API first
                    if !self.try_queue_for_bulk(
                        &stmt,
                        dialect,
                        &mut batch_mgr,
                        stats,
                        &mut failed_tables,
                    ) {
                        // Fallback to direct execution
                        let duckdb_sql = self.convert_insert(&stmt, dialect)?;
                        match self.conn.execute(&duckdb_sql, []) {
                            Ok(_) => {
                                stats.insert_statements += 1;
                                stats.rows_inserted += Self::count_insert_rows(&duckdb_sql);
                            }
                            Err(e) => {
                                stats
                                    .warnings
                                    .push(format!("Failed INSERT for {}: {}", table_name, e));
                                stats.statements_skipped += 1;
                            }
                        }
                    }

                    // Flush any ready batches
                    for mut batch in batch_mgr.get_ready_batches() {
                        flush_batch(self.conn, &mut batch, stats, &mut failed_tables)?;
                    }
                }
                StatementType::Copy => {
                    // Only a `FROM stdin` COPY is followed by a data block; a
                    // file-source COPY is a lone statement and must not arm
                    // either flag, or it would swallow the next statement.
                    let has_data_block = parser.in_copy_data();
                    match parse_copy_header(&stmt) {
                        Some(header) if has_data_block => {
                            // Proactively check the table exists before loading
                            // the block, so a missing table costs one lookup
                            // instead of a failed INSERT per chunk.
                            if !failed_tables.contains(&header.table)
                                && !self.table_exists(&header.table)
                            {
                                failed_tables.insert(header.table.clone());
                                if stats.warnings.len() < 100 {
                                    stats.warnings.push(format!(
                                        "Skipping COPY for non-existent table {}",
                                        header.table
                                    ));
                                }
                            }

                            if failed_tables.contains(&header.table) {
                                skipping_copy_data = true;
                            } else {
                                pending_copy = Some(header);
                            }
                        }
                        // Unparseable header, but the parser is still in copy
                        // mode: the block must be consumed, not dispatched.
                        _ => skipping_copy_data = has_data_block,
                    }
                }
                StatementType::CreateIndex => {
                    // Skip indexes - not needed for analytics queries
                    stats.statements_skipped += 1;
                }
                _ => {
                    // Skip other statements (ALTER, DROP, etc.)
                    stats.statements_skipped += 1;
                }
            }
        }

        // Flush any remaining INSERT batches
        for mut batch in batch_mgr.drain_all() {
            flush_batch(self.conn, &mut batch, stats, &mut failed_tables)?;
        }

        Ok(())
    }

    /// Process a batch of COPY data rows, converting them to INSERTs
    fn process_copy_batch(
        &self,
        header: &CopyHeader,
        batch_data: &[u8],
        stats: &mut ImportStats,
        failed_tables: &mut std::collections::HashSet<String>,
    ) {
        if batch_data.is_empty() {
            return;
        }

        // Skip if we already know this table doesn't exist
        if failed_tables.contains(&header.table) {
            return;
        }

        let rows = parse_copy_data(batch_data);
        for chunk in rows.chunks(MAX_ROWS_PER_INSERT) {
            let insert = copy_rows_to_insert(header, chunk, SqlDialect::Postgres);
            let insert_sql = String::from_utf8_lossy(&insert);
            match self.conn.execute(&insert_sql, []) {
                Ok(_) => {
                    stats.rows_inserted += chunk.len() as u64;
                }
                Err(e) => {
                    // If table doesn't exist, mark it and skip future inserts
                    if is_missing_table_error(&e) {
                        Self::mark_missing_copy_table(header, stats, failed_tables);
                        return; // Skip rest of batch
                    }

                    // A multi-row INSERT is atomic in DuckDB. Retry a failed
                    // chunk row by row so a malformed value or rejected child
                    // row does not discard the valid rows beside it.
                    if chunk.len() > 1 {
                        self.process_copy_rows(header, chunk, stats, failed_tables);
                    } else {
                        Self::record_copy_insert_error(header, &e, stats);
                    }
                }
            }
        }
    }

    fn process_copy_rows(
        &self,
        header: &CopyHeader,
        rows: &[Vec<CopyValue>],
        stats: &mut ImportStats,
        failed_tables: &mut std::collections::HashSet<String>,
    ) {
        for row in rows {
            let insert =
                copy_rows_to_insert(header, std::slice::from_ref(row), SqlDialect::Postgres);
            let insert_sql = String::from_utf8_lossy(&insert);

            match self.conn.execute(&insert_sql, []) {
                Ok(_) => stats.rows_inserted += 1,
                Err(e) if is_missing_table_error(&e) => {
                    Self::mark_missing_copy_table(header, stats, failed_tables);
                    return;
                }
                Err(e) => Self::record_copy_insert_error(header, &e, stats),
            }
        }
    }

    fn mark_missing_copy_table(
        header: &CopyHeader,
        stats: &mut ImportStats,
        failed_tables: &mut std::collections::HashSet<String>,
    ) {
        failed_tables.insert(header.table.clone());
        if stats.warnings.len() < 100 {
            stats.warnings.push(format!(
                "Table {} does not exist, skipping COPY data",
                header.table
            ));
        }
    }

    fn record_copy_insert_error(
        header: &CopyHeader,
        error: &duckdb::Error,
        stats: &mut ImportStats,
    ) {
        if stats.warnings.len() < 100 {
            stats.warnings.push(format!(
                "Failed to insert COPY data for {}: {}",
                header.table, error
            ));
        }
        stats.statements_skipped += 1;
    }

    /// Check if a table exists in DuckDB
    fn table_exists(&self, table: &str) -> bool {
        let query = "SELECT 1 FROM information_schema.tables WHERE table_name = ? LIMIT 1";
        match self.conn.prepare(query) {
            Ok(mut stmt) => stmt.exists([table]).unwrap_or(false),
            Err(_) => false,
        }
    }

    /// Does this INSERT carry a clause the bulk path cannot honour?
    ///
    /// Only the statement's head (before `VALUES`) and its tail can hold one --
    /// everything between is row data. The previous check uppercased the whole
    /// statement and searched all of it, so a row containing the word "select"
    /// in a URL or a description looked like `INSERT ... SELECT`. On a real
    /// dump that pushed 78% of one table onto the slow per-statement path, and
    /// it copied every statement (~225KB here) just to do the search.
    ///
    /// A statement with no `VALUES` is `INSERT ... SELECT` or something equally
    /// unsupported, so it declines.
    fn has_unsupported_insert_clause(stmt: &str) -> bool {
        const HEAD_SCAN_LIMIT: usize = 64 * 1024;
        // Generous next to a multi-megabyte statement, and far past any real
        // ON DUPLICATE KEY UPDATE / ON CONFLICT / RETURNING clause.
        const TAIL_SCAN: usize = 8 * 1024;

        let bytes = stmt.as_bytes();
        let head_window = &bytes[..bytes.len().min(HEAD_SCAN_LIMIT)];

        let values_end = match memchr::memmem::find_iter(head_window, b"VALUES")
            .chain(memchr::memmem::find_iter(head_window, b"values"))
            .min()
        {
            Some(p) => p + b"VALUES".len(),
            None => {
                // Mixed case such as `Values` is rare; confirm on an uppercased
                // copy of the window before declining outright.
                let up = head_window.to_ascii_uppercase();
                match memchr::memmem::find(&up, b"VALUES") {
                    Some(p) => p + b"VALUES".len(),
                    None => return true,
                }
            }
        };

        let head = bytes[..values_end].to_ascii_uppercase();
        if [&b"REPLACE"[..], b"IGNORE", b"SELECT"]
            .iter()
            .any(|kw| memchr::memmem::find(&head, kw).is_some())
        {
            return true;
        }

        let tail_start = bytes.len().saturating_sub(TAIL_SCAN).max(values_end);
        let tail = bytes[tail_start..].to_ascii_uppercase();
        [&b"ON DUPLICATE KEY"[..], b"ON CONFLICT", b"RETURNING"]
            .iter()
            .any(|kw| memchr::memmem::find(&tail, kw).is_some())
    }

    /// Try to queue an INSERT statement for bulk loading via Appender API.
    /// Returns true if successfully queued, false if fallback to direct execution is needed.
    fn try_queue_for_bulk(
        &self,
        stmt: &str,
        dialect: SqlDialect,
        batch_mgr: &mut BatchManager,
        stats: &mut ImportStats,
        failed_tables: &mut std::collections::HashSet<String>,
    ) -> bool {
        // Skip statements carrying clauses the bulk path cannot honour.
        if Self::has_unsupported_insert_clause(stmt) {
            return false;
        }

        // Try to parse the INSERT statement
        let parsed = match parse_insert_for_bulk(stmt.as_bytes(), dialect) {
            Ok(p) => p,
            Err(_) => return false, // Parse failed, use fallback
        };

        // Skip tables we know don't exist
        if failed_tables.contains(&parsed.table) {
            return true; // Pretend we handled it to skip the statement
        }

        // Skip if no rows were parsed
        if parsed.rows.is_empty() {
            return false;
        }

        // Convert the statement for DuckDB (for fallback)
        let duckdb_sql = match self.convert_insert(stmt, dialect) {
            Ok(sql) => sql,
            Err(_) => return false,
        };

        // Queue the rows
        if let Some(mut batch) = batch_mgr.queue_insert(
            &parsed.table,
            parsed.columns,
            parsed.rows,
            duckdb_sql,
            dialect,
        ) {
            // Batch is ready to flush
            if let Err(e) = flush_batch(self.conn, &mut batch, stats, failed_tables) {
                if stats.warnings.len() < 100 {
                    stats.warnings.push(format!("Batch flush error: {}", e));
                }
            }
        }

        true
    }

    /// Convert a CREATE TABLE statement to DuckDB-compatible SQL
    fn convert_create_table(&self, stmt: &str, dialect: SqlDialect) -> Result<String> {
        let mut result = stmt.to_string();

        // Convert identifier quoting
        result = Self::convert_identifiers(&result, dialect);

        // Remove MySQL-specific clauses FIRST (before type conversion)
        // This prevents "CHARACTER SET" from being confused with "CHAR" type
        result = Self::strip_mysql_clauses(&result);

        // Convert data types in column definitions
        result = Self::convert_types_in_statement(&result);

        // Remove PostgreSQL-specific syntax
        if dialect == SqlDialect::Postgres {
            result = Self::strip_postgres_syntax(&result);
        }

        // Remove MSSQL-specific syntax
        if dialect == SqlDialect::Mssql {
            result = Self::strip_mssql_syntax(&result);
        }

        // Remove SQLite-specific syntax
        if dialect == SqlDialect::Sqlite {
            result = Self::strip_sqlite_syntax(&result);
        }

        Ok(result)
    }

    /// Convert an INSERT statement to DuckDB-compatible SQL
    fn convert_insert(&self, stmt: &str, dialect: SqlDialect) -> Result<String> {
        let mut result = stmt.to_string();

        // Convert identifier quoting
        result = Self::convert_identifiers(&result, dialect);

        // Convert MySQL backslash escapes to SQL standard
        if dialect == SqlDialect::MySql {
            result = Self::convert_mysql_escapes(&result);
            result = Self::normalize_mysql_zero_dates(&result);
        }

        // Remove PostgreSQL schema prefix
        if dialect == SqlDialect::Postgres {
            result = Self::strip_schema_prefix(&result);
        }

        // Remove MSSQL schema prefix (dbo., etc.)
        if dialect == SqlDialect::Mssql {
            result = Self::strip_mssql_schema_prefix(&result);
        }

        Ok(result)
    }

    /// Convert MySQL backslash escapes to SQL standard
    fn convert_mysql_escapes(stmt: &str) -> String {
        let mut result = String::with_capacity(stmt.len() + 100);
        let mut chars = stmt.chars().peekable();
        let mut in_string = false;

        while let Some(c) = chars.next() {
            if c == '\'' {
                in_string = !in_string;
                result.push(c);
            } else if c == '\\' && in_string {
                // Handle MySQL escape sequences
                match chars.peek() {
                    Some('\'') => {
                        // \' -> ''
                        chars.next();
                        result.push_str("''");
                    }
                    Some('\\') => {
                        // \\ -> \
                        chars.next();
                        result.push('\\');
                    }
                    Some('n') => {
                        // \n -> newline
                        chars.next();
                        result.push('\n');
                    }
                    Some('r') => {
                        // \r -> carriage return
                        chars.next();
                        result.push('\r');
                    }
                    Some('t') => {
                        // \t -> tab
                        chars.next();
                        result.push('\t');
                    }
                    Some('0') => {
                        // \0 -> NULL character (skip)
                        chars.next();
                    }
                    Some('"') => {
                        // \" -> "
                        chars.next();
                        result.push('"');
                    }
                    _ => {
                        // Unknown escape, keep backslash
                        result.push(c);
                    }
                }
            } else {
                result.push(c);
            }
        }
        result
    }

    /// Replace MySQL zero-date literals (`'0000-00-00'`, optionally with a
    /// zero time and fractional seconds) with a fixed epoch sentinel.
    /// `parse_insert_for_bulk` normalizes the same literal when it can parse
    /// the statement into `ParsedValue`s (the Appender/batch-SQL paths); this
    /// covers the raw-SQL-text path used for statements that parser declines
    /// (e.g. `INSERT ... ON DUPLICATE KEY UPDATE`) and for the fallback replay
    /// of a batch statement DuckDB rejected for some other reason. DuckDB has
    /// no representation for the zero-date and rejects it with "field value
    /// out of range" -- NULL is not used because the column is very often
    /// declared NOT NULL (e.g. WordPress's `wp_posts.post_date_gmt`).
    fn normalize_mysql_zero_dates(stmt: &str) -> String {
        static RE_ZERO_DATE: Lazy<Regex> =
            Lazy::new(|| Regex::new(r"'0000-00-00(?: 00:00:00(?:\.\d+)?)?'").unwrap());
        RE_ZERO_DATE
            .replace_all(stmt, |caps: &regex::Captures<'_>| {
                match crate::parser::mysql_insert::mysql_zero_date_replacement(
                    caps[0].trim_matches('\''),
                ) {
                    Some(replacement) => format!("'{replacement}'"),
                    None => caps[0].to_string(),
                }
            })
            .to_string()
    }

    /// Convert identifier quoting (backticks/brackets to double quotes)
    fn convert_identifiers(stmt: &str, dialect: SqlDialect) -> String {
        match dialect {
            SqlDialect::MySql => {
                // Convert backticks to double quotes, honoring MySQL `\'` and `\\`
                // escapes inside single-quoted string literals.
                let mut result = String::with_capacity(stmt.len());
                let mut in_string = false;
                let mut in_backtick = false;
                let mut chars = stmt.chars().peekable();

                while let Some(c) = chars.next() {
                    if in_string && c == '\\' {
                        result.push(c);
                        if let Some(next) = chars.next() {
                            result.push(next);
                        }
                        continue;
                    }
                    if c == '\'' && !in_backtick {
                        in_string = !in_string;
                        result.push(c);
                    } else if c == '`' && !in_string {
                        in_backtick = !in_backtick;
                        result.push('"');
                    } else {
                        result.push(c);
                    }
                }
                result
            }
            SqlDialect::Mssql => {
                // Convert brackets to double quotes, strip N/n prefix from N'string'
                // only at a word boundary so keywords like `IN'foo'` are untouched.
                let mut result = String::with_capacity(stmt.len());
                let mut in_string = false;
                let mut in_bracket = false;
                let mut prev_is_word = false;
                let mut chars = stmt.chars().peekable();

                while let Some(c) = chars.next() {
                    if c == '\'' && !in_bracket {
                        in_string = !in_string;
                        result.push(c);
                        prev_is_word = false;
                    } else if c == '[' && !in_string {
                        in_bracket = true;
                        result.push('"');
                        prev_is_word = false;
                    } else if c == ']' && !in_string {
                        // Handle ]] escape
                        if chars.peek() == Some(&']') {
                            chars.next();
                            result.push(']');
                        } else {
                            in_bracket = false;
                            result.push('"');
                        }
                        prev_is_word = false;
                    } else if (c == 'N' || c == 'n')
                        && !in_string
                        && !in_bracket
                        && !prev_is_word
                        && chars.peek() == Some(&'\'')
                    {
                        // Strip N/n prefix from N'string'
                        prev_is_word = false;
                    } else {
                        result.push(c);
                        prev_is_word = c.is_ascii_alphanumeric() || c == '_';
                    }
                }
                result
            }
            _ => stmt.to_string(),
        }
    }

    /// Convert SQL types in a statement
    fn convert_types_in_statement(stmt: &str) -> String {
        // Pattern to match column definitions with types
        // Handles: TYPE, TYPE(size), TYPE UNSIGNED, TYPE WITH TIME ZONE
        // IMPORTANT: Order matters - longer types first to avoid partial matches (INTEGER before INT)
        // IMPORTANT: Types must be preceded by quote/whitespace AND followed by whitespace/paren/comma (not a closing quote)
        // This prevents matching "date" as DATE type (column names inside quotes)
        // Includes MySQL, PostgreSQL, SQLite, and MSSQL types
        static RE_COLUMN_TYPE: Lazy<Regex> = Lazy::new(|| {
            Regex::new(r#"(?i)(["'`\]\s])\s*(BIGSERIAL|SMALLSERIAL|SERIAL|BIGINT|SMALLINT|MEDIUMINT|TINYINT|INTEGER|INT|DOUBLE\s+PRECISION|DOUBLE|FLOAT|DECIMAL|NUMERIC|CHARACTER\s+VARYING|NVARCHAR|NCHAR|VARCHAR|CHAR|VARBINARY|BINARY|LONGTEXT|MEDIUMTEXT|TINYTEXT|NTEXT|TEXT|LONGBLOB|MEDIUMBLOB|TINYBLOB|IMAGE|BLOB|DATETIME2|DATETIMEOFFSET|SMALLDATETIME|DATETIME|TIMESTAMPTZ|TIMESTAMP|TIMETZ|TIME|DATE|YEAR|ENUM|SET|JSONB|JSON|UUID|UNIQUEIDENTIFIER|BYTEA|BOOLEAN|BOOL|BIT|REAL|MONEY|SMALLMONEY|INTERVAL|ROWVERSION|XML|SQL_VARIANT)\b(\s*\([^)]+\))?(\s+(?:UNSIGNED|WITH(?:OUT)?\s+TIME\s+ZONE))?"#).unwrap()
        });

        RE_COLUMN_TYPE
            .replace_all(stmt, |caps: &regex::Captures| {
                let full_match = caps.get(0).unwrap().as_str();
                let leading_char = caps.get(1).unwrap().as_str();
                let type_part = caps.get(2).unwrap().as_str();
                let size_part = caps.get(3).map(|m| m.as_str()).unwrap_or("");
                let suffix = caps.get(4).map(|m| m.as_str()).unwrap_or("");

                // Check if this looks like a quoted identifier (type is inside quotes)
                // If leading char is a quote and the character before the match is also a quote, skip
                let end_pos = caps.get(0).unwrap().end();
                let stmt_bytes = stmt.as_bytes();
                if end_pos < stmt_bytes.len() {
                    let next_char = stmt_bytes[end_pos] as char;
                    // If next character is a closing quote, this is a quoted identifier, not a type
                    if next_char == '"' || next_char == '\'' || next_char == '`' {
                        return full_match.to_string();
                    }
                }

                // Calculate the whitespace between leading char and type
                let ws_len = full_match.len()
                    - leading_char.len()
                    - type_part.len()
                    - size_part.len()
                    - suffix.len();
                let ws = &full_match[leading_char.len()..leading_char.len() + ws_len];

                let converted =
                    TypeConverter::convert(&format!("{}{}{}", type_part, size_part, suffix));
                format!("{}{}{}", leading_char, ws, converted)
            })
            .to_string()
    }

    /// Strip MySQL-specific clauses
    fn strip_mysql_clauses(stmt: &str) -> String {
        // Remove ENGINE clause
        static RE_ENGINE: Lazy<Regex> =
            Lazy::new(|| Regex::new(r"(?i)\s*ENGINE\s*=\s*\w+").unwrap());

        // Remove AUTO_INCREMENT clause at table level
        static RE_AUTO_INC: Lazy<Regex> =
            Lazy::new(|| Regex::new(r"(?i)\s*AUTO_INCREMENT\s*=\s*\d+").unwrap());

        static TABLE_OPTIONS: &[Rule] = &[(&RE_ENGINE, ""), (&RE_AUTO_INC, "")];

        // Remove column AUTO_INCREMENT
        let result = apply_rules(TABLE_OPTIONS, stmt)
            .replace(" AUTO_INCREMENT", "")
            .replace(" auto_increment", "");

        // Remove CHARACTER SET in column definitions (must come before CHARSET)
        static RE_CHAR_SET: Lazy<Regex> =
            Lazy::new(|| Regex::new(r"(?i)\s*CHARACTER\s+SET\s+\w+").unwrap());

        // Remove DEFAULT CHARSET
        static RE_CHARSET: Lazy<Regex> =
            Lazy::new(|| Regex::new(r"(?i)\s*(DEFAULT\s+)?CHARSET\s*=\s*\w+").unwrap());

        // Remove COLLATE
        static RE_COLLATE: Lazy<Regex> =
            Lazy::new(|| Regex::new(r"(?i)\s*COLLATE\s*=?\s*\w+").unwrap());

        // Remove ROW_FORMAT
        static RE_ROW_FORMAT: Lazy<Regex> =
            Lazy::new(|| Regex::new(r"(?i)\s*ROW_FORMAT\s*=\s*\w+").unwrap());

        // Remove KEY_BLOCK_SIZE
        static RE_KEY_BLOCK: Lazy<Regex> =
            Lazy::new(|| Regex::new(r"(?i)\s*KEY_BLOCK_SIZE\s*=\s*\d+").unwrap());

        // Remove COMMENT
        static RE_COMMENT: Lazy<Regex> =
            Lazy::new(|| Regex::new(r"(?i)\s*COMMENT\s*=?\s*'[^']*'").unwrap());

        // Unwrap MySQL conditional comments `/*!50003 ... */` without deleting
        // the closing `*/` of ordinary `/* ... */` block comments.
        static RE_COND_COMMENT: Lazy<Regex> =
            Lazy::new(|| Regex::new(r"(?s)/\*!\d+\s*(.*?)\*/").unwrap());

        // Remove ON UPDATE CURRENT_TIMESTAMP, including MySQL 8's function-call
        // spelling CURRENT_TIMESTAMP() / CURRENT_TIMESTAMP(6). Without the
        // optional parens the trailing `()` used to survive as orphaned text
        // right after a `DEFAULT CURRENT_TIMESTAMP()` on the same column,
        // producing `CURRENT_TIMESTAMP()()` and failing the whole CREATE TABLE.
        static RE_ON_UPDATE: Lazy<Regex> = Lazy::new(|| {
            Regex::new(r"(?i)\s*ON\s+UPDATE\s+CURRENT_TIMESTAMP(?:\s*\(\s*\d*\s*\))?").unwrap()
        });

        // MySQL 8 also allows CURRENT_TIMESTAMP as a function call in DEFAULT
        // position; DuckDB only accepts the bare keyword there.
        static RE_DEFAULT_CURRENT_TIMESTAMP_CALL: Lazy<Regex> =
            Lazy::new(|| Regex::new(r"(?i)(DEFAULT\s+CURRENT_TIMESTAMP)\s*\(\s*\d*\s*\)").unwrap());

        // Remove the index-algorithm hint MySQL allows after any key's column
        // list -- `KEY foo (col) USING BTREE`, and the same on UNIQUE KEY and
        // PRIMARY KEY. DuckDB has no such syntax. This must run before the
        // KEY-stripping regexes below: they end their match at the closing
        // `)`, so a trailing USING clause would otherwise survive as orphaned
        // text and fail the whole CREATE TABLE. PRIMARY KEY is never stripped
        // (DuckDB needs it), so this is the only place its USING gets removed.
        static RE_KEY_USING: Lazy<Regex> =
            Lazy::new(|| Regex::new(r"(?i)\)\s*USING\s+(?:BTREE|HASH|RTREE)").unwrap());

        // Remove UNIQUE KEY constraint lines: UNIQUE KEY `name` (`col1`, `col2`)
        // Must handle both: ,UNIQUE KEY... at end of column list and UNIQUE KEY... on its own line
        static RE_UNIQUE_KEY: Lazy<Regex> = Lazy::new(|| {
            Regex::new(r#"(?i),?\s*UNIQUE\s+KEY\s+[`"']?\w+[`"']?\s*\([^)]+\)"#).unwrap()
        });

        // Remove KEY (index) constraint lines: KEY `name` (`col1`, `col2`)
        // This handles regular indexes and FULLTEXT indexes, but NOT PRIMARY KEY or FOREIGN KEY
        // We use a negative lookbehind pattern by only matching KEY that is preceded by comma or newline (not FOREIGN/PRIMARY)
        static RE_KEY_INDEX: Lazy<Regex> = Lazy::new(|| {
            Regex::new(
                r#"(?i)(?:,\s*|\n\s*)(?:FULLTEXT\s+|SPATIAL\s+)?KEY\s+[`"']?\w+[`"']?\s*\([^)]+\)"#,
            )
            .unwrap()
        });

        static COLUMN_AND_KEY_RULES: &[Rule] = &[
            (&RE_CHAR_SET, ""),
            (&RE_CHARSET, ""),
            (&RE_COLLATE, ""),
            (&RE_ROW_FORMAT, ""),
            (&RE_KEY_BLOCK, ""),
            (&RE_COMMENT, ""),
            (&RE_COND_COMMENT, "$1"),
            (&RE_ON_UPDATE, ""),
            (&RE_DEFAULT_CURRENT_TIMESTAMP_CALL, "$1"),
            (&RE_KEY_USING, ")"),
            (&RE_UNIQUE_KEY, ""),
            (&RE_KEY_INDEX, ""),
        ];

        // Remove GENERATED ALWAYS AS columns entirely. DuckDB support for
        // computed columns doesn't reliably track MySQL's expression
        // dialect, so these are dropped rather than translated.
        let result = Self::strip_generated_columns(&apply_rules(COLUMN_AND_KEY_RULES, &result));

        // Remove entire FOREIGN KEY constraints (DuckDB enforces them which causes issues with batch loading)
        // Match: CONSTRAINT `name` FOREIGN KEY (...) REFERENCES ... [ON DELETE/UPDATE ...]
        // or just: FOREIGN KEY (...) REFERENCES ... [ON DELETE/UPDATE ...]
        static RE_FK_CONSTRAINT: Lazy<Regex> = Lazy::new(|| {
            Regex::new(r#"(?i),?\s*(?:CONSTRAINT\s+[`"']?\w+[`"']?\s+)?FOREIGN\s+KEY\s*\([^)]+\)\s*REFERENCES\s+[`"']?\w+[`"']?\s*\([^)]+\)(?:\s+ON\s+(?:DELETE|UPDATE)\s+(?:CASCADE|SET\s+NULL|SET\s+DEFAULT|NO\s+ACTION|RESTRICT))*"#).unwrap()
        });

        apply_rules(&[(&RE_FK_CONSTRAINT, "")], &result).into_owned()
    }

    /// Remove `col TYPE GENERATED ALWAYS AS (expr) STORED/VIRTUAL` column
    /// definitions entirely.
    ///
    /// A regex can't do this correctly: `expr` is arbitrary MySQL SQL and can
    /// nest parens without bound, including ones that are only "inside a
    /// paren" by raw character count because they're actually inside one of
    /// the expression's own string literals -- e.g. a charset-introduced
    /// literal like `_utf8mb4' ('` embeds a literal `(` that a fixed-depth
    /// regex counts as a real nesting level. A `CREATE TABLE` with `concat(a,
    /// _utf8mb4' (', b, _utf8mb4')')` as a generated-column expression (a
    /// common `display_title`-style computed column) needed 3 levels of
    /// nesting once the embedded parens were counted, which a regex
    /// supporting only 1-2 fixed levels can never balance. This scans
    /// instead: quote-aware, so embedded parens inside strings don't count,
    /// and depth-tracking, so it balances regardless of how deep the
    /// expression nests.
    fn strip_generated_columns(stmt: &str) -> String {
        static RE_GENERATED_START: Lazy<Regex> = Lazy::new(|| {
            // Column name, then its type -- a base word, an optional single
            // parenthesized argument list (`(191)`, `(10,2)`), and any
            // further decoration words (UNSIGNED, CHARACTER SET utf8mb4,
            // COLLATE utf8mb4_unicode_ci, ...) -- then the GENERATED clause
            // up to its opening paren, which the scan below takes over from.
            Regex::new(
                r#"(?i),?\s*[`"']?\w+[`"']?\s+\w+(?:\s*\([^()]*\))?(?:\s+\w+)*\s+GENERATED\s+ALWAYS\s+AS\s*\("#,
            )
            .unwrap()
        });

        let bytes = stmt.as_bytes();
        let mut result = String::with_capacity(stmt.len());
        let mut pos = 0;

        while let Some(m) = RE_GENERATED_START.find(&stmt[pos..]) {
            let match_start = pos + m.start();
            let paren_start = pos + m.end() - 1; // the '(' the match ends on
            result.push_str(&stmt[pos..match_start]);

            let mut depth: i32 = 0;
            let mut in_string = false;
            let mut i = paren_start;
            let mut close = None;
            while i < bytes.len() {
                let c = bytes[i];
                if c == b'\'' && bytes.get(i.wrapping_sub(1)) != Some(&b'\\') {
                    in_string = !in_string;
                } else if !in_string {
                    if c == b'(' {
                        depth += 1;
                    } else if c == b')' {
                        depth -= 1;
                        if depth == 0 {
                            close = Some(i);
                            break;
                        }
                    }
                }
                i += 1;
            }

            let Some(close) = close else {
                // Unbalanced (shouldn't happen on valid SQL) -- leave the
                // rest untouched rather than risk corrupting it.
                result.push_str(&stmt[match_start..]);
                pos = stmt.len();
                break;
            };

            // Skip a trailing STORED/VIRTUAL keyword along with the column.
            let after_paren = close + 1;
            let tail = &stmt[after_paren..];
            let trimmed = tail.trim_start();
            let consumed_ws = tail.len() - trimmed.len();
            let keyword_len = ["STORED", "VIRTUAL"]
                .iter()
                .find_map(|kw| {
                    (trimmed.len() >= kw.len() && trimmed[..kw.len()].eq_ignore_ascii_case(kw))
                        .then_some(kw.len())
                })
                .unwrap_or(0);
            pos = after_paren + consumed_ws + keyword_len;
        }
        result.push_str(&stmt[pos..]);
        result
    }

    /// Strip PostgreSQL-specific syntax
    fn strip_postgres_syntax(stmt: &str) -> String {
        // Remove type casts (explicit multi-word PG types + optional `(p)` and `[]`,
        // without eating trailing `NOT NULL` / `UNIQUE` constraints).
        static RE_CAST: Lazy<Regex> = Lazy::new(|| {
            Regex::new(
                r#"(?i)::(?:character\s+varying|double\s+precision|bit\s+varying|timestamp(?:\s*\(\s*\d+\s*\))?\s+(?:with|without)\s+time\s+zone|time(?:\s*\(\s*\d+\s*\))?\s+(?:with|without)\s+time\s+zone|(?:[a-zA-Z_][a-zA-Z0-9_]*|"(?:[^"]|"")*")(?:\s*\.\s*(?:[a-zA-Z_][a-zA-Z0-9_]*|"(?:[^"]|"")*"))*)(?:\s*\([^)]*\))?(?:\[\])*"#,
            )
            .unwrap()
        });

        // Remove nextval() - DuckDB handles sequences differently
        static RE_NEXTVAL: Lazy<Regex> =
            Lazy::new(|| Regex::new(r"(?i)\s*DEFAULT\s+nextval\s*\([^)]+\)").unwrap());

        // Convert now() to CURRENT_TIMESTAMP
        static RE_NOW: Lazy<Regex> =
            Lazy::new(|| Regex::new(r"(?i)\bDEFAULT\s+now\s*\(\s*\)").unwrap());

        // Remove INHERITS clause
        static RE_INHERITS: Lazy<Regex> =
            Lazy::new(|| Regex::new(r"(?i)\s*INHERITS\s*\([^)]+\)").unwrap());

        // Remove WITH clause (storage parameters)
        static RE_WITH: Lazy<Regex> = Lazy::new(|| Regex::new(r"(?i)\s*WITH\s*\([^)]+\)").unwrap());

        static QUOTE_SAFE_RULES: &[Rule] = &[
            (&RE_CAST, ""),
            (&RE_NOW, "DEFAULT CURRENT_TIMESTAMP"),
            (&RE_INHERITS, ""),
            (&RE_WITH, ""),
        ];

        // Remove schema prefix and casts outside string literals so string data
        // such as `'See public.users'` or `'::1'` is never modified, then strip
        // `DEFAULT nextval('seq_name')` (which spans a quoted sequence name).
        let stripped = Self::strip_schema_prefix(stmt);
        let cast_stripped = map_outside_single_quotes(&stripped, |seg| {
            apply_rules(QUOTE_SAFE_RULES, seg).into_owned()
        });
        RE_NEXTVAL.replace_all(&cast_stripped, "").into_owned()
    }

    /// Strip schema prefix (e.g., public.users or "public"."users" -> users)
    /// outside single-quoted string literals.
    fn strip_schema_prefix(stmt: &str) -> String {
        static RE_SCHEMA: Lazy<Regex> = Lazy::new(|| {
            Regex::new(
                r#"(?i)(?:"(public|pg_catalog|pg_temp)"|\b(public|pg_catalog|pg_temp))\s*\.\s*"#,
            )
            .unwrap()
        });
        map_outside_single_quotes(stmt, |seg| RE_SCHEMA.replace_all(seg, "").into_owned())
    }

    /// Strip MSSQL schema prefix (dbo., etc.) for both CREATE TABLE and INSERT
    /// outside single-quoted string literals.
    fn strip_mssql_schema_prefix(stmt: &str) -> String {
        // Remove schema prefix (dbo., schema.) - quoted or unquoted
        static RE_SCHEMA: Lazy<Regex> = Lazy::new(|| {
            Regex::new(r#"(?i)(?:"(dbo|master|tempdb|model|msdb)"|\b(dbo|master|tempdb|model|msdb))\s*\.\s*"#)
                .unwrap()
        });
        map_outside_single_quotes(stmt, |seg| RE_SCHEMA.replace_all(seg, "").into_owned())
    }

    /// Strip MSSQL-specific syntax
    fn strip_mssql_syntax(stmt: &str) -> String {
        // Remove IDENTITY clause and make the column nullable (so INSERTs without id work)
        // Pattern matches: INT IDENTITY(1,1) NOT NULL -> INT
        static RE_IDENTITY_NOT_NULL: Lazy<Regex> = Lazy::new(|| {
            Regex::new(r"(?i)\s*IDENTITY\s*\(\s*\d+\s*,\s*\d+\s*\)\s*NOT\s+NULL").unwrap()
        });

        // Also handle IDENTITY without NOT NULL
        static RE_IDENTITY: Lazy<Regex> =
            Lazy::new(|| Regex::new(r"(?i)\s*IDENTITY\s*\(\s*\d+\s*,\s*\d+\s*\)").unwrap());

        // Remove CLUSTERED/NONCLUSTERED
        static RE_CLUSTERED: Lazy<Regex> =
            Lazy::new(|| Regex::new(r"(?i)\s*(?:NON)?CLUSTERED\s*").unwrap());

        // Remove ON [PRIMARY] (filegroup)
        static RE_FILEGROUP: Lazy<Regex> =
            Lazy::new(|| Regex::new(r#"(?i)\s*ON\s*"?PRIMARY"?"#).unwrap());

        // Remove PRIMARY KEY constraints (they make columns NOT NULL which breaks IDENTITY column INSERTs)
        static RE_PK_CONSTRAINT: Lazy<Regex> = Lazy::new(|| {
            Regex::new(r#"(?i),?\s*CONSTRAINT\s+"?\w+"?\s+PRIMARY\s+KEY\s+\([^)]+\)"#).unwrap()
        });

        // Remove FOREIGN KEY constraints (analytics queries don't need FK enforcement)
        static RE_FK_CONSTRAINT: Lazy<Regex> = Lazy::new(|| {
            Regex::new(r#"(?i),?\s*CONSTRAINT\s+"?\w+"?\s+FOREIGN\s+KEY\s*\([^)]+\)\s*REFERENCES\s+[^\s(]+\s*\([^)]+\)"#).unwrap()
        });

        // Remove WITH clause for indexes
        static RE_WITH: Lazy<Regex> = Lazy::new(|| Regex::new(r"(?i)\s*WITH\s*\([^)]+\)").unwrap());

        // Remove TEXTIMAGE_ON
        static RE_TEXTIMAGE: Lazy<Regex> =
            Lazy::new(|| Regex::new(r#"(?i)\s*TEXTIMAGE_ON\s*"?\w+"?"#).unwrap());

        // Convert GETDATE() to CURRENT_TIMESTAMP
        static RE_GETDATE: Lazy<Regex> =
            Lazy::new(|| Regex::new(r"(?i)\bGETDATE\s*\(\s*\)").unwrap());

        // Convert NEWID() to gen_random_uuid()
        static RE_NEWID: Lazy<Regex> = Lazy::new(|| Regex::new(r"(?i)\bNEWID\s*\(\s*\)").unwrap());

        static RULES: &[Rule] = &[
            (&RE_IDENTITY_NOT_NULL, ""),
            (&RE_IDENTITY, ""),
            (&RE_CLUSTERED, " "),
            (&RE_FILEGROUP, ""),
            (&RE_PK_CONSTRAINT, ""),
            (&RE_FK_CONSTRAINT, ""),
            (&RE_WITH, ""),
            (&RE_TEXTIMAGE, ""),
            (&RE_GETDATE, "CURRENT_TIMESTAMP"),
            (&RE_NEWID, "gen_random_uuid()"),
        ];

        apply_rules(RULES, &Self::strip_mssql_schema_prefix(stmt)).into_owned()
    }

    /// Strip SQLite-specific syntax not supported by DuckDB
    fn strip_sqlite_syntax(stmt: &str) -> String {
        // Remove STRICT table modifier (SQLite 3.37+)
        static RE_STRICT: Lazy<Regex> = Lazy::new(|| Regex::new(r"(?i)\)\s*STRICT\s*;").unwrap());

        // Remove WITHOUT ROWID (SQLite optimization not needed for analytics)
        static RE_WITHOUT_ROWID: Lazy<Regex> =
            Lazy::new(|| Regex::new(r"(?i)\)\s*WITHOUT\s+ROWID\s*;").unwrap());

        static RULES: &[Rule] = &[(&RE_STRICT, ");"), (&RE_WITHOUT_ROWID, ");")];

        // Remove AUTOINCREMENT (DuckDB handles auto-increment via sequences)
        // SQLite uses "INTEGER PRIMARY KEY AUTOINCREMENT"
        // DuckDB supports IF NOT EXISTS, so that is left alone.
        let result = stmt
            .replace(" AUTOINCREMENT", "")
            .replace(" autoincrement", "");
        apply_rules(RULES, &result).into_owned()
    }

    /// Count rows in an INSERT statement
    fn count_insert_rows(sql: &str) -> u64 {
        // Count VALUES clauses by counting opening parentheses after VALUES
        if let Some(values_pos) = sql.to_uppercase().find("VALUES") {
            let after_values = &sql[values_pos + 6..];
            // Count top-level opening parens (simple heuristic)
            let mut count = 0u64;
            let mut depth = 0;
            let mut in_string = false;
            let mut prev_char = ' ';

            for c in after_values.chars() {
                if c == '\'' && prev_char != '\\' {
                    in_string = !in_string;
                }
                if !in_string {
                    if c == '(' {
                        if depth == 0 {
                            count += 1;
                        }
                        depth += 1;
                    } else if c == ')' {
                        depth -= 1;
                    }
                }
                prev_char = c;
            }
            count
        } else {
            1
        }
    }
}

/// Apply `f` only to segments outside single-quoted SQL string literals.
fn map_outside_single_quotes(stmt: &str, mut f: impl FnMut(&str) -> String) -> String {
    let bytes = stmt.as_bytes();
    let mut out = String::with_capacity(stmt.len());
    let mut i = 0;
    let mut seg_start = 0;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            if i > seg_start {
                out.push_str(&f(&stmt[seg_start..i]));
            }
            let lit_start = i;
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if bytes.get(i + 1) == Some(&b'\'') {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            out.push_str(&stmt[lit_start..i]);
            seg_start = i;
        } else {
            i += 1;
        }
    }
    if seg_start < bytes.len() {
        out.push_str(&f(&stmt[seg_start..]));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unsupported_clause_check_ignores_row_data() {
        // The whole point: a value that merely contains a keyword is data, not
        // a clause. Searching the entire statement put 78% of a real table on
        // the slow path because rows held URLs containing "select".
        assert!(!DumpLoader::has_unsupported_insert_clause(
            "INSERT INTO `t` (`a`) VALUES ('https://x.test/?q=select'),('replace me'),('ignore')"
        ));
        assert!(!DumpLoader::has_unsupported_insert_clause(
            "INSERT INTO `t` VALUES (1,'plain')"
        ));
    }

    #[test]
    fn unsupported_clause_check_still_catches_real_clauses() {
        assert!(DumpLoader::has_unsupported_insert_clause(
            "INSERT IGNORE INTO `t` VALUES (1)"
        ));
        assert!(DumpLoader::has_unsupported_insert_clause(
            "REPLACE INTO `t` VALUES (1)"
        ));
        assert!(DumpLoader::has_unsupported_insert_clause(
            "INSERT INTO `t` SELECT * FROM `u`"
        ));
        assert!(DumpLoader::has_unsupported_insert_clause(
            "INSERT INTO `t` VALUES (1) ON DUPLICATE KEY UPDATE `a` = 2"
        ));
        assert!(DumpLoader::has_unsupported_insert_clause(
            "INSERT INTO `t` VALUES (1) ON CONFLICT DO NOTHING"
        ));
        assert!(DumpLoader::has_unsupported_insert_clause(
            "INSERT INTO `t` VALUES (1) RETURNING `id`"
        ));
        // Lowercase and mixed-case spellings must be caught too.
        assert!(DumpLoader::has_unsupported_insert_clause(
            "insert into `t` values (1) on duplicate key update `a` = 2"
        ));
        assert!(DumpLoader::has_unsupported_insert_clause(
            "Insert Into `t` Values (1) Returning `id`"
        ));
    }

    #[test]
    fn test_count_insert_rows() {
        assert_eq!(
            DumpLoader::count_insert_rows("INSERT INTO t VALUES (1, 'a')"),
            1
        );
        assert_eq!(
            DumpLoader::count_insert_rows("INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')"),
            3
        );
        assert_eq!(
            DumpLoader::count_insert_rows("INSERT INTO t VALUES (1, '(test)')"),
            1
        );
    }

    #[test]
    fn test_strip_mysql_clauses() {
        let sql = "CREATE TABLE t (id INT) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4";
        let result = DumpLoader::strip_mysql_clauses(sql);
        assert!(!result.contains("ENGINE"));
        assert!(!result.contains("CHARSET"));
    }

    #[test]
    fn test_convert_identifiers() {
        let sql = "INSERT INTO `users` (`id`, `name`) VALUES (1, 'test')";
        let result = DumpLoader::convert_identifiers(sql, SqlDialect::MySql);
        assert_eq!(
            result,
            "INSERT INTO \"users\" (\"id\", \"name\") VALUES (1, 'test')"
        );
    }

    #[test]
    fn test_strip_mssql_syntax() {
        let sql = r#"CREATE TABLE "users" (
    "id" INTEGER NOT NULL,
    "email" VARCHAR(255) NOT NULL
)"#;
        // The IDENTITY should have been stripped by strip_mssql_syntax
        let result = DumpLoader::strip_mssql_syntax(sql);
        assert!(!result.contains("IDENTITY"), "IDENTITY should be stripped");

        // Test with IDENTITY(1,1) NOT NULL
        let sql_with_identity = r#"CREATE TABLE "users" (
    "id" INTEGER IDENTITY(1,1) NOT NULL,
    "email" VARCHAR(255) NOT NULL
)"#;
        let result2 = DumpLoader::strip_mssql_syntax(sql_with_identity);
        assert!(
            !result2.contains("IDENTITY"),
            "IDENTITY should be stripped: {}",
            result2
        );
        // Since we strip IDENTITY(1,1) NOT NULL, the column should become nullable
        assert!(
            !result2.contains("IDENTITY(1,1) NOT NULL"),
            "Should strip full IDENTITY NOT NULL"
        );
    }

    #[test]
    fn test_convert_mssql_identifiers() {
        let sql = "INSERT INTO [dbo].[users] ([id], [name]) VALUES (1, N'test')";
        let result = DumpLoader::convert_identifiers(sql, SqlDialect::Mssql);
        assert_eq!(
            result,
            "INSERT INTO \"dbo\".\"users\" (\"id\", \"name\") VALUES (1, 'test')"
        );
    }
}
