//! Shared quote-aware SQL scanning and rewrite helpers.
//!
//! Used by both `convert` and `duckdb::loader` so PostgreSQL cast stripping,
//! schema-prefix stripping, and quote-skipping stay consistent across the
//! codebase rather than drifting in duplicate copies.

use once_cell::sync::Lazy;
use regex::Regex;

/// Advance past a single-quoted SQL string literal starting at `start` (the
/// opening `'`), returning the index just past the closing `'`.
///
/// Handles doubled `''` in all dialects, plus `\'` and `\\` when
/// `honor_backslash` is true (MySQL). An unterminated literal consumes to the
/// end of `bytes`.
pub(crate) fn skip_single_quoted_literal(
    bytes: &[u8],
    start: usize,
    honor_backslash: bool,
) -> usize {
    let mut i = start + 1;
    while i < bytes.len() {
        if honor_backslash && bytes[i] == b'\\' && i + 1 < bytes.len() {
            i += 2;
            continue;
        }
        if bytes[i] == b'\'' {
            if bytes.get(i + 1) == Some(&b'\'') {
                i += 2;
                continue;
            }
            return i + 1;
        }
        i += 1;
    }
    i
}

/// Apply `f` only to segments outside single-quoted SQL string literals,
/// copying the literals through verbatim.
pub(crate) fn map_outside_single_quotes(
    stmt: &str,
    honor_backslash: bool,
    mut f: impl FnMut(&str) -> String,
) -> String {
    let bytes = stmt.as_bytes();
    let mut out = String::with_capacity(stmt.len());
    let mut i = 0;
    let mut seg_start = 0;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            if i > seg_start {
                out.push_str(&f(&stmt[seg_start..i]));
            }
            let lit_end = skip_single_quoted_literal(bytes, i, honor_backslash);
            out.push_str(&stmt[i..lit_end]);
            i = lit_end;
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

/// Apply `f` only to segments outside single-quoted string literals,
/// double-quoted identifiers, and backtick-quoted identifiers.
///
/// When `keep_enum_set` is true, `ENUM(...)` and `SET(...)` type declarations
/// remain inside the unquoted segment so type-mapping regexes can match their
/// single-quoted labels.
pub(crate) fn map_outside_quotes(
    stmt: &str,
    honor_backslash: bool,
    keep_enum_set: bool,
    mut f: impl FnMut(&str) -> String,
) -> String {
    let bytes = stmt.as_bytes();
    let mut out = String::with_capacity(stmt.len());
    let mut i = 0;
    let mut seg_start = 0;
    while i < bytes.len() {
        if keep_enum_set {
            if let Some(after_kw) = match_enum_or_set_open(bytes, i) {
                let mut j = after_kw;
                let mut depth = 1usize;
                let mut in_sq = false;
                while j < bytes.len() && depth > 0 {
                    if in_sq {
                        if honor_backslash && bytes[j] == b'\\' && j + 1 < bytes.len() {
                            j += 2;
                            continue;
                        }
                        if bytes[j] == b'\'' {
                            if bytes.get(j + 1) == Some(&b'\'') {
                                j += 2;
                                continue;
                            }
                            in_sq = false;
                        }
                    } else {
                        match bytes[j] {
                            b'\'' => in_sq = true,
                            b'(' => depth += 1,
                            b')' => depth -= 1,
                            _ => {}
                        }
                    }
                    j += 1;
                }
                i = j;
                continue;
            }
        }

        let b = bytes[i];
        if b == b'\'' || b == b'"' || b == b'`' {
            if i > seg_start {
                out.push_str(&f(&stmt[seg_start..i]));
            }
            let lit_end = if b == b'\'' {
                skip_single_quoted_literal(bytes, i, honor_backslash)
            } else {
                skip_ident_quote(bytes, i, b)
            };
            out.push_str(&stmt[i..lit_end]);
            i = lit_end;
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

fn skip_ident_quote(bytes: &[u8], start: usize, quote: u8) -> usize {
    let mut i = start + 1;
    while i < bytes.len() {
        if bytes[i] == quote {
            if bytes.get(i + 1) == Some(&quote) {
                i += 2;
                continue;
            }
            return i + 1;
        }
        i += 1;
    }
    i
}

fn match_enum_or_set_open(bytes: &[u8], i: usize) -> Option<usize> {
    if i > 0 && (bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_') {
        return None;
    }
    let kw_len = if i + 4 <= bytes.len() && bytes[i..i + 4].eq_ignore_ascii_case(b"ENUM") {
        4
    } else if i + 3 <= bytes.len() && bytes[i..i + 3].eq_ignore_ascii_case(b"SET") {
        3
    } else {
        return None;
    };
    let mut j = i + kw_len;
    while j < bytes.len() && bytes[j].is_ascii_whitespace() {
        j += 1;
    }
    if bytes.get(j) == Some(&b'(') {
        Some(j + 1)
    } else {
        None
    }
}

/// Regex matching PostgreSQL `::type` casts (including multi-word types like
/// `character varying`, `double precision`, `timestamp(6) with time zone`,
/// schema-qualified types, optional `(p)` parameters, and `[]` array brackets)
/// without consuming trailing constraints such as `NOT NULL`.
pub(crate) static RE_POSTGRES_CAST: Lazy<Regex> = Lazy::new(|| {
    Regex::new(
        r#"(?i)::(?:character\s+varying|double\s+precision|bit\s+varying|timestamp(?:\s*\(\s*\d+\s*\))?\s+(?:with|without)\s+time\s+zone|time(?:\s*\(\s*\d+\s*\))?\s+(?:with|without)\s+time\s+zone|(?:[a-zA-Z_][a-zA-Z0-9_]*|"(?:[^"]|"")*")(?:\s*\.\s*(?:[a-zA-Z_][a-zA-Z0-9_]*|"(?:[^"]|"")*"))*)(?:\s*\([^)]*\))?(?:\[\])*"#,
    )
    .unwrap()
});

/// Strip PostgreSQL `::type` casts outside single-quoted string literals.
pub(crate) fn strip_postgres_casts(stmt: &str) -> String {
    map_outside_single_quotes(stmt, false, |seg| {
        RE_POSTGRES_CAST.replace_all(seg, "").into_owned()
    })
}

/// Strip PostgreSQL default schema prefixes (`public.`, `pg_catalog.`,
/// `pg_temp.`, quoted or unquoted) outside single-quoted string literals.
pub(crate) fn strip_postgres_schema_prefix(stmt: &str) -> String {
    static RE_PG_SCHEMA: Lazy<Regex> = Lazy::new(|| {
        Regex::new(r#"(?i)(?:"(public|pg_catalog|pg_temp)"|\b(public|pg_catalog|pg_temp))\s*\.\s*"#)
            .unwrap()
    });
    map_outside_single_quotes(stmt, false, |seg| {
        RE_PG_SCHEMA.replace_all(seg, "").into_owned()
    })
}
