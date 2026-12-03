//! SQL dump analyzer for gathering per-table statistics.

use crate::parser::{determine_buffer_size, Parser, SqlDialect, StatementType};
use crate::splitter::open_input_opt_progress;
use ahash::AHashMap;
use serde::Serialize;
use std::io::Read;
use std::path::PathBuf;

/// Per-table statistics gathered during analysis.
#[derive(Debug, Clone, Serialize)]
pub struct TableStats {
    /// Name of the table.
    pub table_name: String,
    /// Number of INSERT (or COPY) statements for this table.
    pub insert_count: u64,
    /// Number of CREATE TABLE statements for this table.
    pub create_count: u64,
    /// Total bytes of all statements for this table.
    pub total_bytes: u64,
    /// Total number of statements for this table.
    pub statement_count: u64,
}

impl TableStats {
    fn new(table_name: String) -> Self {
        Self {
            table_name,
            insert_count: 0,
            create_count: 0,
            total_bytes: 0,
            statement_count: 0,
        }
    }
}

/// Streaming SQL dump analyzer that gathers per-table statistics.
pub struct Analyzer {
    input_file: PathBuf,
    dialect: SqlDialect,
    stats: AHashMap<String, TableStats>,
}

impl Analyzer {
    /// Create a new analyzer for the given input file.
    pub fn new(input_file: PathBuf) -> Self {
        Self {
            input_file,
            dialect: SqlDialect::default(),
            stats: AHashMap::new(),
        }
    }

    /// Set the SQL dialect for parsing.
    pub fn with_dialect(mut self, dialect: SqlDialect) -> Self {
        self.dialect = dialect;
        self
    }

    /// Run the analysis, returning sorted table statistics.
    pub fn analyze(self) -> anyhow::Result<Vec<TableStats>> {
        self.run(None)
    }

    /// Run the analysis with a progress callback, returning sorted table statistics.
    pub fn analyze_with_progress<F: Fn(u64) + 'static>(
        self,
        progress_fn: F,
    ) -> anyhow::Result<Vec<TableStats>> {
        self.run(Some(Box::new(progress_fn)))
    }

    /// Shared scan loop behind [`Self::analyze`] / [`Self::analyze_with_progress`].
    fn run(mut self, progress_fn: Option<Box<dyn Fn(u64)>>) -> anyhow::Result<Vec<TableStats>> {
        let file_size = std::fs::metadata(&self.input_file)?.len();
        let buffer_size = determine_buffer_size(file_size);
        let dialect = self.dialect;

        // Open the input, transparently handling any supported compression
        // format (including zip archives).
        let reader: Box<dyn Read> = open_input_opt_progress(&self.input_file, progress_fn)?;

        let mut parser = Parser::with_dialect(reader, buffer_size, dialect);
        let mut active_copy_table: Option<String> = None;
        let mut active_insert_table: Option<String> = None;

        // Stream via `visit_events` so PostgreSQL COPY data blocks are counted
        // without buffering multi-GB blocks in RAM.
        parser.visit_events(|event| {
            match event {
                crate::parser::ParserEvent::Statement(stmt) => {
                    active_copy_table = None;
                    active_insert_table = None;
                    let (stmt_type, table_name) =
                        Parser::<&[u8]>::parse_statement_with_dialect(stmt, dialect);
                    if stmt_type != StatementType::Unknown && !table_name.is_empty() {
                        self.update_stats(&table_name, stmt_type, stmt.len() as u64);
                    }
                }
                crate::parser::ParserEvent::InsertRow {
                    header,
                    row,
                    first_in_statement,
                } => {
                    if first_in_statement {
                        let (stmt_type, table_name) =
                            Parser::<&[u8]>::parse_statement_with_dialect(header, dialect);
                        if stmt_type == StatementType::Insert && !table_name.is_empty() {
                            self.update_stats(
                                &table_name,
                                StatementType::Insert,
                                (header.len() + row.len()) as u64,
                            );
                            active_insert_table = Some(table_name);
                        } else {
                            active_insert_table = None;
                        }
                    } else if let Some(ref tbl) = active_insert_table {
                        self.add_bytes(tbl, row.len() as u64);
                    }
                }
                crate::parser::ParserEvent::CopyStart(header) => {
                    active_insert_table = None;
                    let (stmt_type, table_name) =
                        Parser::<&[u8]>::parse_statement_with_dialect(header, dialect);
                    if stmt_type == StatementType::Copy && !table_name.is_empty() {
                        self.update_stats(&table_name, StatementType::Copy, header.len() as u64);
                        active_copy_table = Some(table_name);
                    } else {
                        active_copy_table = None;
                    }
                }
                crate::parser::ParserEvent::CopyRow(line) => {
                    if let Some(ref tbl) = active_copy_table {
                        // +1 for the newline delimiter stripped by visit_copy_data
                        self.add_bytes(tbl, (line.len() + 1) as u64);
                    }
                }
                crate::parser::ParserEvent::CopyEnd => {
                    if let Some(tbl) = active_copy_table.take() {
                        self.add_bytes(&tbl, 3); // "\\.\n"
                    }
                }
            }
            Ok(crate::parser::RowFlow::Continue)
        })?;

        Ok(self.get_sorted_stats())
    }

    fn update_stats(&mut self, table_name: &str, stmt_type: StatementType, bytes: u64) {
        let key = table_name.to_lowercase();
        let stats = self
            .stats
            .entry(key)
            .or_insert_with(|| TableStats::new(table_name.to_string()));

        stats.statement_count += 1;
        stats.total_bytes += bytes;

        match stmt_type {
            StatementType::CreateTable => stats.create_count += 1,
            StatementType::Insert | StatementType::Copy => stats.insert_count += 1,
            _ => {}
        }
    }

    fn add_bytes(&mut self, table_name: &str, bytes: u64) {
        let key = table_name.to_lowercase();
        if let Some(stats) = self.stats.get_mut(&key) {
            stats.total_bytes += bytes;
        }
    }

    fn get_sorted_stats(&self) -> Vec<TableStats> {
        let mut result: Vec<TableStats> = self.stats.values().cloned().collect();
        result.sort_by(|a, b| {
            b.insert_count
                .cmp(&a.insert_count)
                .then_with(|| a.table_name.cmp(&b.table_name))
        });
        result
    }
}
