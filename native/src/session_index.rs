//! Off-event-loop SQLite-backed Session Index store (`session-index.next.sqlite`).
//!
//! Eliminates holding 10k+ `SessionRecord` rows and `ArtifactIdentity` entries
//! in resident V8 `Map`s by keeping the canonical derived index in bundled
//! SQLite (100% schema-compatible with `session-index.next.sqlite`), running
//! parallel corpus walks + index diffs off the Node.js event loop, and
//! returning filtered catalog rows as a single concatenated JSON array string.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use napi_derive::napi;
use rusqlite::{params, Connection, OptionalExtension};
use serde::de::IgnoredAny;

use crate::{pool, scan_corpus_sync, CorpusEntry, FrameSpanRow};

/// Sentinel `size` persisted in `files` for an unreadable/unsupported artifact at this `mtime`.
pub const SKIPPED_ARTIFACT_SIZE: i64 = -1;

#[napi(object)]
#[derive(Debug, Clone, PartialEq)]
pub struct NativeFrameMeta {
    pub generation: f64,
    pub size: f64,
    pub mtime: f64,
    pub first_seq: f64,
    pub last_seq: f64,
}

#[napi(object)]
#[derive(Debug, Clone, PartialEq)]
pub struct NativeIndexRowWithIdentity {
    pub record_json: Option<String>,
    pub size: f64,
    pub mtime: f64,
}

#[napi(object)]
#[derive(Debug, Clone)]
pub struct NativeCorpusDiff {
    pub walked_count: u32,
    pub exact_match: bool,
    pub changed: Vec<CorpusEntry>,
    pub removed: Vec<String>,
    pub found_pending_ids: Vec<String>,
}

#[napi(object)]
#[derive(Debug, Clone)]
pub struct NativeIndexUpsert {
    pub session_id: String,
    pub record_json: Option<String>,
    pub size: f64,
    pub mtime: f64,
}

fn open_session_index_db(index_path: &str) -> std::result::Result<Connection, String> {
    let conn = if index_path == ":memory:" {
        Connection::open_in_memory().map_err(|e| e.to_string())?
    } else {
        let path = Path::new(index_path);
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent).map_err(|e| e.to_string())?;
            }
        }
        Connection::open(path).map_err(|e| e.to_string())?
    };

    conn.busy_timeout(Duration::from_millis(5000))
        .map_err(|e| e.to_string())?;
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = NORMAL;
         PRAGMA busy_timeout = 5000;
         CREATE TABLE IF NOT EXISTS rows (
           session_id TEXT PRIMARY KEY,
           record_json TEXT NOT NULL
         ) STRICT;
         CREATE TABLE IF NOT EXISTS files (
           session_id TEXT PRIMARY KEY,
           size INTEGER NOT NULL,
           mtime REAL NOT NULL
         ) STRICT;
         CREATE INDEX IF NOT EXISTS rows_origin
           ON rows(json_extract(record_json, '$.header.origin'));
         CREATE TABLE IF NOT EXISTS frames (
           session_id TEXT NOT NULL,
           generation INTEGER NOT NULL,
           start INTEGER NOT NULL,
           end INTEGER NOT NULL,
           first_seq INTEGER NOT NULL,
           last_seq INTEGER NOT NULL,
           PRIMARY KEY (session_id, generation, start)
         ) STRICT;
         CREATE TABLE IF NOT EXISTS frame_meta (
           session_id TEXT PRIMARY KEY,
           generation INTEGER NOT NULL,
           size INTEGER NOT NULL,
           mtime REAL NOT NULL,
           first_seq INTEGER NOT NULL,
           last_seq INTEGER NOT NULL
         ) STRICT;",
    )
    .map_err(|e| e.to_string())?;
    Ok(conn)
}

fn validate_finite_identity(size: f64, mtime: f64) -> std::result::Result<(i64, f64), String> {
    if !size.is_finite() || !mtime.is_finite() {
        return Err(String::from(
            "session index size and mtime must be finite numbers",
        ));
    }
    Ok((size as i64, mtime))
}

#[inline]
fn validate_finite_i64(value: f64, label: &str) -> std::result::Result<i64, String> {
    if !value.is_finite() {
        return Err(format!("frame store {label} must be a finite number"));
    }
    Ok(value as i64)
}

#[inline]
fn validate_frame_span_row(
    row: &FrameSpanRow,
) -> std::result::Result<(i64, i64, i64, i64), String> {
    Ok((
        validate_finite_i64(row.start, "start")?,
        validate_finite_i64(row.end, "end")?,
        validate_finite_i64(row.first_seq, "first_seq")?,
        validate_finite_i64(row.last_seq, "last_seq")?,
    ))
}

#[inline]
fn is_valid_json_object(raw: &str) -> bool {
    let trimmed = raw.trim();
    trimmed.starts_with('{')
        && trimmed.ends_with('}')
        && serde_json::from_str::<IgnoredAny>(trimmed).is_ok()
}

fn diff_walked_against_db(
    conn: &Connection,
    walked_entries: Vec<CorpusEntry>,
    pending_ids: Option<Vec<String>>,
) -> std::result::Result<NativeCorpusDiff, String> {
    let mut walked: HashMap<String, (f64, f64)> = HashMap::with_capacity(walked_entries.len());
    for entry in walked_entries {
        walked
            .entry(entry.id)
            .and_modify(|existing| {
                if entry.mtime > existing.1 {
                    *existing = (entry.size, entry.mtime);
                }
            })
            .or_insert((entry.size, entry.mtime));
    }

    let mut found_pending_ids = Vec::new();
    if let Some(pending) = pending_ids {
        for id in pending {
            if walked.contains_key(&id) {
                found_pending_ids.push(id);
            }
        }
    }

    let mut cached_files: HashMap<String, (i64, f64)> = HashMap::new();
    {
        let mut stmt = conn
            .prepare("SELECT session_id, size, mtime FROM files")
            .map_err(|e| format!("session index query files failed: {e}"))?;
        let mut rows = stmt
            .query([])
            .map_err(|e| format!("session index iterate files failed: {e}"))?;
        while let Some(row) = rows
            .next()
            .map_err(|e| format!("session index read file row failed: {e}"))?
        {
            let id: String = row
                .get(0)
                .map_err(|e| format!("session index read file session_id failed: {e}"))?;
            let size: i64 = row
                .get(1)
                .map_err(|e| format!("session index read file size failed: {e}"))?;
            let mtime: f64 = row
                .get(2)
                .map_err(|e| format!("session index read file mtime failed: {e}"))?;
            cached_files.insert(id, (size, mtime));
        }
    }

    let mut cached_row_ids: HashSet<String> = HashSet::new();
    {
        let mut stmt = conn
            .prepare("SELECT session_id FROM rows")
            .map_err(|e| format!("session index query row ids failed: {e}"))?;
        let mut rows = stmt
            .query([])
            .map_err(|e| format!("session index iterate row ids failed: {e}"))?;
        while let Some(row) = rows
            .next()
            .map_err(|e| format!("session index read row id failed: {e}"))?
        {
            let id: String = row
                .get(0)
                .map_err(|e| format!("session index read row session_id failed: {e}"))?;
            cached_row_ids.insert(id);
        }
    }

    let mut changed: Vec<CorpusEntry> = Vec::new();
    for (id, &(walked_size, walked_mtime)) in &walked {
        let is_match = match cached_files.get(id) {
            None => false,
            Some(&(known_size, known_mtime)) => {
                if known_mtime != walked_mtime {
                    false
                } else if known_size == SKIPPED_ARTIFACT_SIZE {
                    // Skipped sentinel matches on mtime alone; no row required.
                    true
                } else {
                    (known_size as f64) == walked_size && cached_row_ids.contains(id)
                }
            }
        };
        if !is_match {
            changed.push(CorpusEntry {
                id: id.clone(),
                size: walked_size,
                mtime: walked_mtime,
            });
        }
    }

    let mut removed_set: HashSet<String> = HashSet::new();
    for id in cached_files.keys() {
        if !walked.contains_key(id) {
            removed_set.insert(id.clone());
        }
    }
    for id in &cached_row_ids {
        if !walked.contains_key(id) {
            removed_set.insert(id.clone());
        }
    }
    let removed: Vec<String> = removed_set.into_iter().collect();

    let exact_match = changed.is_empty() && removed.is_empty();
    let walked_count = u32::try_from(walked.len()).unwrap_or(u32::MAX);

    Ok(NativeCorpusDiff {
        walked_count,
        exact_match,
        changed,
        removed,
        found_pending_ids,
    })
}

fn query_catalog_rows_json(
    conn: &Connection,
    include_subagents: bool,
) -> std::result::Result<String, String> {
    let sql = if include_subagents {
        "SELECT record_json FROM rows"
    } else {
        "SELECT record_json FROM rows WHERE COALESCE(json_extract(record_json, '$.header.origin'), '') != 'subagent'"
    };
    let mut stmt = conn
        .prepare(sql)
        .map_err(|e| format!("session index catalog prepare failed: {e}"))?;
    let mut rows = stmt
        .query([])
        .map_err(|e| format!("session index catalog query failed: {e}"))?;

    let mut out = String::with_capacity(4096);
    out.push('[');
    let mut first = true;
    while let Some(row) = rows
        .next()
        .map_err(|e| format!("session index catalog row read failed: {e}"))?
    {
        let record_json: String = row
            .get(0)
            .map_err(|e| format!("session index catalog record_json read failed: {e}"))?;
        let trimmed = record_json.trim();
        if !is_valid_json_object(trimmed) {
            continue;
        }
        if !first {
            out.push(',');
        }
        first = false;
        out.push_str(trimmed);
    }
    out.push(']');
    Ok(out)
}

/// Pure-Rust core behind [`NativeSessionIndexStore`] so unit tests link without N-API host symbols.
struct SessionIndexCore {
    conn: Arc<Mutex<Option<Connection>>>,
}

impl SessionIndexCore {
    fn open(index_path: String) -> std::result::Result<Self, String> {
        let conn = open_session_index_db(&index_path)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(Some(conn))),
        })
    }

    fn get_row_and_identity(
        &self,
        session_id: String,
    ) -> std::result::Result<Option<NativeIndexRowWithIdentity>, String> {
        let guard = self
            .conn
            .lock()
            .map_err(|_| String::from("session index lock poisoned"))?;
        let conn = guard
            .as_ref()
            .ok_or_else(|| String::from("session index store is closed"))?;

        let file_row: Option<(i64, f64)> = conn
            .query_row(
                "SELECT size, mtime FROM files WHERE session_id = ?1",
                [&session_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .map_err(|e| format!("session index file lookup failed: {e}"))?;

        let record_json: Option<String> = conn
            .query_row(
                "SELECT record_json FROM rows WHERE session_id = ?1",
                [&session_id],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| format!("session index row lookup failed: {e}"))?;

        match (file_row, record_json) {
            (None, None) => Ok(None),
            (Some((size, mtime)), rec) => Ok(Some(NativeIndexRowWithIdentity {
                record_json: if size == SKIPPED_ARTIFACT_SIZE {
                    None
                } else {
                    rec
                },
                size: size as f64,
                mtime,
            })),
            (None, Some(rec)) => Ok(Some(NativeIndexRowWithIdentity {
                record_json: Some(rec),
                size: SKIPPED_ARTIFACT_SIZE as f64,
                mtime: -1.0,
            })),
        }
    }

    fn cached_row_count(&self) -> std::result::Result<u32, String> {
        let guard = self
            .conn
            .lock()
            .map_err(|_| String::from("session index lock poisoned"))?;
        let conn = guard
            .as_ref()
            .ok_or_else(|| String::from("session index store is closed"))?;
        let count: i64 = conn
            .query_row("SELECT COUNT(*) FROM rows", [], |r| r.get(0))
            .map_err(|e| format!("session index count failed: {e}"))?;
        Ok(u32::try_from(count).unwrap_or(u32::MAX))
    }

    #[cfg(test)]
    fn diff_corpus_sync_with_walk(
        &self,
        walked_entries: Vec<CorpusEntry>,
        pending_ids: Option<Vec<String>>,
    ) -> std::result::Result<NativeCorpusDiff, String> {
        let guard = self
            .conn
            .lock()
            .map_err(|_| String::from("session index lock poisoned"))?;
        let conn = guard
            .as_ref()
            .ok_or_else(|| String::from("session index store is closed"))?;
        diff_walked_against_db(conn, walked_entries, pending_ids)
    }

    #[cfg(test)]
    fn catalog_rows_json(&self, include_subagents: bool) -> std::result::Result<String, String> {
        let guard = self
            .conn
            .lock()
            .map_err(|_| String::from("session index lock poisoned"))?;
        let conn = guard
            .as_ref()
            .ok_or_else(|| String::from("session index store is closed"))?;
        query_catalog_rows_json(conn, include_subagents)
    }

    fn upsert_single(
        &self,
        session_id: String,
        record_json: Option<String>,
        size: Option<f64>,
        mtime: Option<f64>,
    ) -> std::result::Result<(), String> {
        let identity = match (size, mtime) {
            (Some(s), Some(m)) => Some(validate_finite_identity(s, m)?),
            (None, None) => None,
            _ => {
                return Err(String::from(
                    "session index upsert requires both size and mtime, or neither",
                ))
            }
        };

        let mut guard = self
            .conn
            .lock()
            .map_err(|_| String::from("session index lock poisoned"))?;
        let conn = guard
            .as_mut()
            .ok_or_else(|| String::from("session index store is closed"))?;

        let tx = conn
            .transaction()
            .map_err(|e| format!("session index begin transaction failed: {e}"))?;

        if let Some(json) = record_json {
            tx.execute(
                "INSERT OR REPLACE INTO rows (session_id, record_json) VALUES (?1, ?2)",
                params![session_id, json],
            )
            .map_err(|e| format!("session index upsert row failed: {e}"))?;
        } else {
            tx.execute("DELETE FROM rows WHERE session_id = ?1", [&session_id])
                .map_err(|e| format!("session index delete row failed: {e}"))?;
        }

        if let Some((sz, mt)) = identity {
            tx.execute(
                "INSERT OR REPLACE INTO files (session_id, size, mtime) VALUES (?1, ?2, ?3)",
                params![session_id, sz, mt],
            )
            .map_err(|e| format!("session index upsert file failed: {e}"))?;
        } else {
            tx.execute("DELETE FROM files WHERE session_id = ?1", [&session_id])
                .map_err(|e| format!("session index delete file failed: {e}"))?;
        }

        tx.commit()
            .map_err(|e| format!("session index commit failed: {e}"))?;
        Ok(())
    }

    fn apply_delta(
        &self,
        upserts: Vec<NativeIndexUpsert>,
        removed: Vec<String>,
    ) -> std::result::Result<(), String> {
        let mut guard = self
            .conn
            .lock()
            .map_err(|_| String::from("session index lock poisoned"))?;
        let conn = guard
            .as_mut()
            .ok_or_else(|| String::from("session index store is closed"))?;

        let tx = conn
            .transaction()
            .map_err(|e| format!("session index begin delta transaction failed: {e}"))?;

        if !removed.is_empty() {
            let mut del_row = tx
                .prepare("DELETE FROM rows WHERE session_id = ?1")
                .map_err(|e| format!("session index prepare del_row failed: {e}"))?;
            let mut del_file = tx
                .prepare("DELETE FROM files WHERE session_id = ?1")
                .map_err(|e| format!("session index prepare del_file failed: {e}"))?;
            for id in &removed {
                del_row
                    .execute([id])
                    .map_err(|e| format!("session index delete row failed: {e}"))?;
                del_file
                    .execute([id])
                    .map_err(|e| format!("session index delete file failed: {e}"))?;
            }
        }

        if !upserts.is_empty() {
            let mut upsert_row = tx
                .prepare("INSERT OR REPLACE INTO rows (session_id, record_json) VALUES (?1, ?2)")
                .map_err(|e| format!("session index prepare upsert_row failed: {e}"))?;
            let mut del_row = tx
                .prepare("DELETE FROM rows WHERE session_id = ?1")
                .map_err(|e| format!("session index prepare del_row failed: {e}"))?;
            let mut upsert_file = tx
                .prepare(
                    "INSERT OR REPLACE INTO files (session_id, size, mtime) VALUES (?1, ?2, ?3)",
                )
                .map_err(|e| format!("session index prepare upsert_file failed: {e}"))?;

            for item in &upserts {
                let (sz, mt) = validate_finite_identity(item.size, item.mtime)?;
                if let Some(ref json) = item.record_json {
                    upsert_row
                        .execute(params![item.session_id, json])
                        .map_err(|e| format!("session index upsert row failed: {e}"))?;
                } else {
                    del_row
                        .execute([&item.session_id])
                        .map_err(|e| format!("session index delete row failed: {e}"))?;
                }
                upsert_file
                    .execute(params![item.session_id, sz, mt])
                    .map_err(|e| format!("session index upsert file failed: {e}"))?;
            }
        }

        tx.commit()
            .map_err(|e| format!("session index commit delta failed: {e}"))?;
        Ok(())
    }

    fn replace_all(&self, entries: Vec<NativeIndexUpsert>) -> std::result::Result<(), String> {
        let mut guard = self
            .conn
            .lock()
            .map_err(|_| String::from("session index lock poisoned"))?;
        let conn = guard
            .as_mut()
            .ok_or_else(|| String::from("session index store is closed"))?;

        let tx = conn
            .transaction()
            .map_err(|e| format!("session index begin replace_all transaction failed: {e}"))?;

        tx.execute("DELETE FROM rows", [])
            .map_err(|e| format!("session index clear rows failed: {e}"))?;
        tx.execute("DELETE FROM files", [])
            .map_err(|e| format!("session index clear files failed: {e}"))?;

        if !entries.is_empty() {
            let mut insert_row = tx
                .prepare("INSERT OR REPLACE INTO rows (session_id, record_json) VALUES (?1, ?2)")
                .map_err(|e| format!("session index prepare insert_row failed: {e}"))?;
            let mut insert_file = tx
                .prepare(
                    "INSERT OR REPLACE INTO files (session_id, size, mtime) VALUES (?1, ?2, ?3)",
                )
                .map_err(|e| format!("session index prepare insert_file failed: {e}"))?;

            for item in &entries {
                let (sz, mt) = validate_finite_identity(item.size, item.mtime)?;
                if let Some(ref json) = item.record_json {
                    insert_row
                        .execute(params![item.session_id, json])
                        .map_err(|e| format!("session index insert row failed: {e}"))?;
                }
                insert_file
                    .execute(params![item.session_id, sz, mt])
                    .map_err(|e| format!("session index insert file failed: {e}"))?;
            }
        }

        tx.commit()
            .map_err(|e| format!("session index commit replace_all failed: {e}"))?;
        Ok(())
    }

    fn get_frame_meta(
        &self,
        session_id: String,
    ) -> std::result::Result<Option<NativeFrameMeta>, String> {
        let guard = self
            .conn
            .lock()
            .map_err(|_| String::from("session index lock poisoned"))?;
        let conn = guard
            .as_ref()
            .ok_or_else(|| String::from("session index store is closed"))?;

        conn.query_row(
            "SELECT generation, size, mtime, first_seq, last_seq FROM frame_meta WHERE session_id = ?1",
            [&session_id],
            |r| {
                let generation: i64 = r.get(0)?;
                let size: i64 = r.get(1)?;
                let mtime: f64 = r.get(2)?;
                let first_seq: i64 = r.get(3)?;
                let last_seq: i64 = r.get(4)?;
                Ok(NativeFrameMeta {
                    generation: generation as f64,
                    size: size as f64,
                    mtime,
                    first_seq: first_seq as f64,
                    last_seq: last_seq as f64,
                })
            },
        )
        .optional()
        .map_err(|e| format!("frame meta lookup failed: {e}"))
    }

    fn get_frame_spans(
        &self,
        session_id: String,
        generation: f64,
    ) -> std::result::Result<Vec<FrameSpanRow>, String> {
        let gen = validate_finite_i64(generation, "generation")?;
        let guard = self
            .conn
            .lock()
            .map_err(|_| String::from("session index lock poisoned"))?;
        let conn = guard
            .as_ref()
            .ok_or_else(|| String::from("session index store is closed"))?;

        let mut stmt = conn
            .prepare(
                "SELECT start, end, first_seq, last_seq FROM frames WHERE session_id = ?1 AND generation = ?2 ORDER BY start",
            )
            .map_err(|e| format!("frame spans prepare failed: {e}"))?;
        let mut rows = stmt
            .query(params![session_id, gen])
            .map_err(|e| format!("frame spans query failed: {e}"))?;
        let mut out = Vec::new();
        while let Some(row) = rows
            .next()
            .map_err(|e| format!("frame spans iterate failed: {e}"))?
        {
            let start: i64 = row
                .get(0)
                .map_err(|e| format!("frame spans read start failed: {e}"))?;
            let end: i64 = row
                .get(1)
                .map_err(|e| format!("frame spans read end failed: {e}"))?;
            let first_seq: i64 = row
                .get(2)
                .map_err(|e| format!("frame spans read first_seq failed: {e}"))?;
            let last_seq: i64 = row
                .get(3)
                .map_err(|e| format!("frame spans read last_seq failed: {e}"))?;
            out.push(FrameSpanRow {
                start: start as f64,
                end: end as f64,
                first_seq: first_seq as f64,
                last_seq: last_seq as f64,
            });
        }
        Ok(out)
    }

    fn append_frame_spans(
        &self,
        session_id: String,
        generation: f64,
        size: f64,
        mtime: f64,
        last_seq: f64,
        added: Vec<FrameSpanRow>,
    ) -> std::result::Result<(), String> {
        let gen = validate_finite_i64(generation, "generation")?;
        let (sz, mt) = validate_finite_identity(size, mtime)?;
        let last = validate_finite_i64(last_seq, "last_seq")?;

        let mut validated = Vec::with_capacity(added.len());
        for row in &added {
            validated.push(validate_frame_span_row(row)?);
        }

        let mut guard = self
            .conn
            .lock()
            .map_err(|_| String::from("session index lock poisoned"))?;
        let conn = guard
            .as_mut()
            .ok_or_else(|| String::from("session index store is closed"))?;

        let tx = conn
            .transaction()
            .map_err(|e| format!("frame spans begin append transaction failed: {e}"))?;

        if !validated.is_empty() {
            let mut insert = tx
                .prepare(
                    "INSERT OR REPLACE INTO frames (session_id, generation, start, end, first_seq, last_seq) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                )
                .map_err(|e| format!("frame spans prepare insert failed: {e}"))?;
            for (start, end, first_seq, row_last_seq) in validated {
                insert
                    .execute(params![
                        session_id,
                        gen,
                        start,
                        end,
                        first_seq,
                        row_last_seq
                    ])
                    .map_err(|e| format!("frame spans insert failed: {e}"))?;
            }
        }

        tx.execute(
            "UPDATE frame_meta SET size = ?1, mtime = ?2, last_seq = ?3 WHERE session_id = ?4 AND generation = ?5",
            params![sz, mt, last, session_id, gen],
        )
        .map_err(|e| format!("frame meta update failed: {e}"))?;

        tx.commit()
            .map_err(|e| format!("frame spans commit append failed: {e}"))?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn replace_frame_spans(
        &self,
        session_id: String,
        generation: f64,
        size: f64,
        mtime: f64,
        first_seq: f64,
        last_seq: f64,
        rows: Vec<FrameSpanRow>,
    ) -> std::result::Result<(), String> {
        let gen = validate_finite_i64(generation, "generation")?;
        let (sz, mt) = validate_finite_identity(size, mtime)?;
        let first = validate_finite_i64(first_seq, "first_seq")?;
        let last = validate_finite_i64(last_seq, "last_seq")?;

        let mut validated = Vec::with_capacity(rows.len());
        for row in &rows {
            validated.push(validate_frame_span_row(row)?);
        }

        let mut guard = self
            .conn
            .lock()
            .map_err(|_| String::from("session index lock poisoned"))?;
        let conn = guard
            .as_mut()
            .ok_or_else(|| String::from("session index store is closed"))?;

        let tx = conn
            .transaction()
            .map_err(|e| format!("frame spans begin replace transaction failed: {e}"))?;

        tx.execute(
            "DELETE FROM frames WHERE session_id = ?1 AND generation = ?2",
            params![session_id, gen],
        )
        .map_err(|e| format!("frame spans delete old frames failed: {e}"))?;
        tx.execute(
            "DELETE FROM frame_meta WHERE session_id = ?1",
            [&session_id],
        )
        .map_err(|e| format!("frame spans delete old meta failed: {e}"))?;

        if !validated.is_empty() {
            let mut insert = tx
                .prepare(
                    "INSERT INTO frames (session_id, generation, start, end, first_seq, last_seq) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                )
                .map_err(|e| format!("frame spans prepare insert failed: {e}"))?;
            for (start, end, row_first_seq, row_last_seq) in validated {
                insert
                    .execute(params![
                        session_id,
                        gen,
                        start,
                        end,
                        row_first_seq,
                        row_last_seq
                    ])
                    .map_err(|e| format!("frame spans insert failed: {e}"))?;
            }
        }

        tx.execute(
            "INSERT INTO frame_meta (session_id, generation, size, mtime, first_seq, last_seq) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![session_id, gen, sz, mt, first, last],
        )
        .map_err(|e| format!("frame meta insert failed: {e}"))?;

        tx.commit()
            .map_err(|e| format!("frame spans commit replace failed: {e}"))?;
        Ok(())
    }

    fn close(&self) -> std::result::Result<(), String> {
        let mut guard = self
            .conn
            .lock()
            .map_err(|_| String::from("session index lock poisoned"))?;
        guard.take();
        Ok(())
    }
}

/// Off-event-loop SQLite-backed store for `session-index.next.sqlite`, avoiding
/// resident V8 `Map` copies of all `SessionRecord` rows and file identities.
#[napi]
pub struct NativeSessionIndexStore {
    core: SessionIndexCore,
}

#[napi]
impl NativeSessionIndexStore {
    #[napi(constructor)]
    pub fn new(index_path: String) -> napi::Result<Self> {
        let core = SessionIndexCore::open(index_path).map_err(napi::Error::from_reason)?;
        Ok(Self { core })
    }

    /// Look up one session's cached `recordJson` and artifact identity `(size, mtime)` from SQLite.
    #[napi]
    pub fn get_row_and_identity_sync(
        &self,
        session_id: String,
    ) -> napi::Result<Option<NativeIndexRowWithIdentity>> {
        self.core
            .get_row_and_identity(session_id)
            .map_err(napi::Error::from_reason)
    }

    /// Return the number of cached rows currently stored in the `rows` table.
    #[napi]
    pub fn cached_row_count_sync(&self) -> napi::Result<u32> {
        self.core
            .cached_row_count()
            .map_err(napi::Error::from_reason)
    }

    /// Walk `corpus_root` on the bounded Rayon pool and diff against SQLite `files` + `rows`
    /// completely off the Node.js event loop.
    #[napi]
    pub async fn diff_corpus_async(
        &self,
        corpus_root: String,
        pending_ids: Option<Vec<String>>,
    ) -> napi::Result<NativeCorpusDiff> {
        // Fail fast before walking disk if the store is already closed.
        {
            let guard = self
                .core
                .conn
                .lock()
                .map_err(|_| napi::Error::from_reason("session index lock poisoned"))?;
            if guard.is_none() {
                return Err(napi::Error::from_reason("session index store is closed"));
            }
        }

        let pool = pool()?;
        let conn = Arc::clone(&self.core.conn);
        napi::tokio::task::spawn_blocking(move || {
            let walked_entries = pool.install(|| scan_corpus_sync(Path::new(&corpus_root)));
            let guard = conn
                .lock()
                .map_err(|_| String::from("session index lock poisoned"))?;
            let db = guard
                .as_ref()
                .ok_or_else(|| String::from("session index store is closed"))?;
            diff_walked_against_db(db, walked_entries, pending_ids)
        })
        .await
        .map_err(|e| napi::Error::from_reason(format!("diff_corpus_async join error: {e}")))?
        .map_err(napi::Error::from_reason)
    }

    /// Query catalog rows off the Node.js event loop and return them as a single
    /// concatenated JSON array string `"[row1,row2,...]"`.
    #[napi]
    pub async fn catalog_rows_json_async(&self, include_subagents: bool) -> napi::Result<String> {
        let conn = Arc::clone(&self.core.conn);
        napi::tokio::task::spawn_blocking(move || {
            let guard = conn
                .lock()
                .map_err(|_| String::from("session index lock poisoned"))?;
            let db = guard
                .as_ref()
                .ok_or_else(|| String::from("session index store is closed"))?;
            query_catalog_rows_json(db, include_subagents)
        })
        .await
        .map_err(|e| napi::Error::from_reason(format!("catalog_rows_json_async join error: {e}")))?
        .map_err(napi::Error::from_reason)
    }

    /// Atomically update or delete one session's cached row and file identity.
    #[napi]
    pub fn upsert_single_sync(
        &self,
        session_id: String,
        record_json: Option<String>,
        size: Option<f64>,
        mtime: Option<f64>,
    ) -> napi::Result<()> {
        self.core
            .upsert_single(session_id, record_json, size, mtime)
            .map_err(napi::Error::from_reason)
    }

    /// Atomically apply a batch of upserts and removals to `rows` and `files`.
    #[napi]
    pub fn apply_delta_sync(
        &self,
        upserts: Vec<NativeIndexUpsert>,
        removed: Vec<String>,
    ) -> napi::Result<()> {
        self.core
            .apply_delta(upserts, removed)
            .map_err(napi::Error::from_reason)
    }

    /// Atomically replace all entries in `rows` and `files`.
    #[napi]
    pub fn replace_all_sync(&self, entries: Vec<NativeIndexUpsert>) -> napi::Result<()> {
        self.core
            .replace_all(entries)
            .map_err(napi::Error::from_reason)
    }

    /// Look up one session's persisted Zstd frame metadata from `frame_meta`.
    #[napi]
    pub fn get_frame_meta_sync(&self, session_id: String) -> napi::Result<Option<NativeFrameMeta>> {
        self.core
            .get_frame_meta(session_id)
            .map_err(napi::Error::from_reason)
    }

    /// Read all persisted Zstd frame spans for `(session_id, generation)` ordered by `start`.
    #[napi]
    pub fn get_frame_spans_sync(
        &self,
        session_id: String,
        generation: f64,
    ) -> napi::Result<Vec<FrameSpanRow>> {
        self.core
            .get_frame_spans(session_id, generation)
            .map_err(napi::Error::from_reason)
    }

    /// Atomically append newly indexed Zstd frame spans and update `frame_meta`.
    #[napi]
    pub fn append_frame_spans_sync(
        &self,
        session_id: String,
        generation: f64,
        size: f64,
        mtime: f64,
        last_seq: f64,
        added: Vec<FrameSpanRow>,
    ) -> napi::Result<()> {
        self.core
            .append_frame_spans(session_id, generation, size, mtime, last_seq, added)
            .map_err(napi::Error::from_reason)
    }

    /// Atomically replace all persisted Zstd frame spans and `frame_meta` for one session.
    #[napi]
    #[allow(clippy::too_many_arguments)]
    pub fn replace_frame_spans_sync(
        &self,
        session_id: String,
        generation: f64,
        size: f64,
        mtime: f64,
        first_seq: f64,
        last_seq: f64,
        rows: Vec<FrameSpanRow>,
    ) -> napi::Result<()> {
        self.core
            .replace_frame_spans(
                session_id, generation, size, mtime, first_seq, last_seq, rows,
            )
            .map_err(napi::Error::from_reason)
    }

    /// Release the underlying SQLite connection handle cleanly.
    #[napi]
    pub fn close(&self) -> napi::Result<()> {
        self.core.close().map_err(napi::Error::from_reason)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    static TEST_DIR_COUNTER: AtomicU64 = AtomicU64::new(1);

    fn temp_test_dir(tag: &str) -> PathBuf {
        let seq = TEST_DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "dsh-ropt-session-index-{tag}-{}-{seq}",
            std::process::id()
        ));
        let _ = fs::create_dir_all(&dir);
        dir
    }

    fn sample_row_json(id: &str, origin: Option<&str>) -> String {
        match origin {
            Some(o) => format!(r#"{{"header":{{"id":"{id}","origin":"{o}"}},"size":1}}"#),
            None => format!(r#"{{"header":{{"id":"{id}"}},"size":1}}"#),
        }
    }

    #[test]
    fn upsert_get_count_and_delete_single_row() {
        let store =
            SessionIndexCore::open(":memory:".into()).unwrap_or_else(|e| panic!("open: {e}"));

        assert_eq!(
            store.cached_row_count().unwrap_or_else(|e| panic!("{e}")),
            0
        );
        assert!(store
            .get_row_and_identity("s1".into())
            .unwrap_or_else(|e| panic!("{e}"))
            .is_none());

        let row1 = sample_row_json("s1", None);
        store
            .upsert_single("s1".into(), Some(row1.clone()), Some(128.0), Some(1000.5))
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(
            store.cached_row_count().unwrap_or_else(|e| panic!("{e}")),
            1
        );

        let fetched = store
            .get_row_and_identity("s1".into())
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(
            fetched,
            Some(NativeIndexRowWithIdentity {
                record_json: Some(row1),
                size: 128.0,
                mtime: 1000.5,
            })
        );

        // Skipped sentinel (-1) deletes row and stores (-1, mtime) in files
        store
            .upsert_single("s1".into(), None, Some(-1.0), Some(2000.25))
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(
            store.cached_row_count().unwrap_or_else(|e| panic!("{e}")),
            0
        );
        let skipped = store
            .get_row_and_identity("s1".into())
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(
            skipped,
            Some(NativeIndexRowWithIdentity {
                record_json: None,
                size: -1.0,
                mtime: 2000.25,
            })
        );

        // Full delete
        store
            .upsert_single("s1".into(), None, None, None)
            .unwrap_or_else(|e| panic!("{e}"));
        assert!(store
            .get_row_and_identity("s1".into())
            .unwrap_or_else(|e| panic!("{e}"))
            .is_none());

        // Mismatched size/mtime options are rejected
        assert!(store
            .upsert_single("s1".into(), None, Some(10.0), None)
            .is_err());

        let _ = store.close();
        assert!(store.cached_row_count().is_err());
    }

    #[test]
    fn diff_corpus_handles_exact_match_skipped_sentinel_changes_removals_and_pending() {
        let store =
            SessionIndexCore::open(":memory:".into()).unwrap_or_else(|e| panic!("open: {e}"));

        store
            .replace_all(vec![
                NativeIndexUpsert {
                    session_id: "s-ok".into(),
                    record_json: Some(sample_row_json("s-ok", None)),
                    size: 100.0,
                    mtime: 1000.25,
                },
                NativeIndexUpsert {
                    session_id: "s-skip".into(),
                    record_json: None,
                    size: -1.0,
                    mtime: 2000.5,
                },
                NativeIndexUpsert {
                    session_id: "s-gone".into(),
                    record_json: Some(sample_row_json("s-gone", None)),
                    size: 50.0,
                    mtime: 3000.0,
                },
            ])
            .unwrap_or_else(|e| panic!("{e}"));

        // 1. Exact match (with s-gone removed first)
        store
            .apply_delta(vec![], vec!["s-gone".into()])
            .unwrap_or_else(|e| panic!("{e}"));

        let walked_exact = vec![
            CorpusEntry {
                id: "s-ok".into(),
                size: 100.0,
                mtime: 1000.25,
            },
            // Skipped sentinel matches on mtime alone regardless of walked file size!
            CorpusEntry {
                id: "s-skip".into(),
                size: 999.0,
                mtime: 2000.5,
            },
        ];
        let diff1 = store
            .diff_corpus_sync_with_walk(
                walked_exact,
                Some(vec!["s-ok".into(), "s-not-on-disk".into()]),
            )
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(diff1.walked_count, 2);
        assert!(diff1.exact_match);
        assert!(diff1.changed.is_empty());
        assert!(diff1.removed.is_empty());
        assert_eq!(diff1.found_pending_ids, vec!["s-ok"]);

        // 2. Changed mtime on skipped sentinel + new file + removed file
        let walked_changed = vec![
            CorpusEntry {
                id: "s-skip".into(),
                size: 999.0,
                mtime: 2500.0, // mtime changed -> retry skipped artifact
            },
            CorpusEntry {
                id: "s-new".into(),
                size: 42.0,
                mtime: 4000.0,
            },
        ];
        let diff2 = store
            .diff_corpus_sync_with_walk(walked_changed, None)
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(diff2.walked_count, 2);
        assert!(!diff2.exact_match);
        let mut changed_ids: Vec<String> = diff2.changed.iter().map(|c| c.id.clone()).collect();
        changed_ids.sort();
        assert_eq!(changed_ids, vec!["s-new", "s-skip"]);
        assert_eq!(diff2.removed, vec!["s-ok"]);
        assert!(diff2.found_pending_ids.is_empty());

        // 3. Non-skipped file present in `files` but missing row in `rows` -> treated as changed
        store
            .apply_delta(
                vec![NativeIndexUpsert {
                    session_id: "s-orphan-file".into(),
                    record_json: None,
                    size: 77.0,
                    mtime: 5000.0,
                }],
                vec!["s-ok".into(), "s-skip".into()],
            )
            .unwrap_or_else(|e| panic!("{e}"));
        let diff3 = store
            .diff_corpus_sync_with_walk(
                vec![CorpusEntry {
                    id: "s-orphan-file".into(),
                    size: 77.0,
                    mtime: 5000.0,
                }],
                None,
            )
            .unwrap_or_else(|e| panic!("{e}"));
        assert!(!diff3.exact_match);
        assert_eq!(diff3.changed.len(), 1);
        assert_eq!(diff3.changed[0].id, "s-orphan-file");

        let _ = store.close();
    }

    #[test]
    fn catalog_rows_json_filters_subagents_and_skips_non_object_rows() {
        let store =
            SessionIndexCore::open(":memory:".into()).unwrap_or_else(|e| panic!("open: {e}"));

        store
            .replace_all(vec![
                NativeIndexUpsert {
                    session_id: "root-1".into(),
                    record_json: Some(sample_row_json("root-1", None)),
                    size: 10.0,
                    mtime: 1.0,
                },
                NativeIndexUpsert {
                    session_id: "root-2".into(),
                    record_json: Some(sample_row_json("root-2", Some("user"))),
                    size: 20.0,
                    mtime: 2.0,
                },
                NativeIndexUpsert {
                    session_id: "sub-1".into(),
                    record_json: Some(sample_row_json("sub-1", Some("subagent"))),
                    size: 30.0,
                    mtime: 3.0,
                },
                NativeIndexUpsert {
                    session_id: "non-obj".into(),
                    record_json: Some("123".into()),
                    size: 40.0,
                    mtime: 4.0,
                },
            ])
            .unwrap_or_else(|e| panic!("{e}"));

        let all_json = store
            .catalog_rows_json(true)
            .unwrap_or_else(|e| panic!("{e}"));
        let all_val: serde_json::Value =
            serde_json::from_str(&all_json).unwrap_or_else(|e| panic!("parse all: {e}"));
        let all_arr = all_val
            .as_array()
            .unwrap_or_else(|| panic!("expected array"));
        assert_eq!(all_arr.len(), 3);

        let root_only_json = store
            .catalog_rows_json(false)
            .unwrap_or_else(|e| panic!("{e}"));
        let root_val: serde_json::Value =
            serde_json::from_str(&root_only_json).unwrap_or_else(|e| panic!("parse roots: {e}"));
        let root_arr = root_val
            .as_array()
            .unwrap_or_else(|| panic!("expected array"));
        assert_eq!(root_arr.len(), 2);
        for item in root_arr {
            assert_ne!(item["header"]["origin"], "subagent");
        }

        let _ = store.close();
    }

    #[test]
    fn persists_to_disk_and_reopens_with_parent_dir_creation() {
        let root = temp_test_dir("disk");
        let db_path = root.join("nested").join("session-index.next.sqlite");
        let db_str = db_path.to_string_lossy().into_owned();

        let store1 = SessionIndexCore::open(db_str.clone()).unwrap_or_else(|e| panic!("{e}"));
        store1
            .upsert_single(
                "disk-1".into(),
                Some(sample_row_json("disk-1", None)),
                Some(512.0),
                Some(9999.0),
            )
            .unwrap_or_else(|e| panic!("{e}"));
        store1.close().unwrap_or_else(|e| panic!("{e}"));

        let store2 = SessionIndexCore::open(db_str).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(
            store2.cached_row_count().unwrap_or_else(|e| panic!("{e}")),
            1
        );
        let entry = store2
            .get_row_and_identity("disk-1".into())
            .unwrap_or_else(|e| panic!("{e}"));
        assert!(entry.is_some());
        if let Some(e) = entry {
            assert_eq!(e.size, 512.0);
            assert_eq!(e.mtime, 9999.0);
            assert!(e.record_json.is_some());
        }
        store2.close().unwrap_or_else(|e| panic!("{e}"));
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn frame_store_replace_get_append_and_rollback() {
        let store =
            SessionIndexCore::open(":memory:".into()).unwrap_or_else(|e| panic!("open: {e}"));

        // Absent session
        assert!(store
            .get_frame_meta("s-frame".into())
            .unwrap_or_else(|e| panic!("{e}"))
            .is_none());
        assert!(store
            .get_frame_spans("s-frame".into(), 4.0)
            .unwrap_or_else(|e| panic!("{e}"))
            .is_empty());

        // Replace inserts spans + meta atomically, returned ordered by `start`
        let initial_rows = vec![
            FrameSpanRow {
                start: 200.0,
                end: 450.0,
                first_seq: 2.0,
                last_seq: 3.0,
            },
            FrameSpanRow {
                start: 64.0,
                end: 200.0,
                first_seq: 0.0,
                last_seq: 1.0,
            },
        ];
        store
            .replace_frame_spans(
                "s-frame".into(),
                4.0,
                450.0,
                1700000001.5,
                0.0,
                3.0,
                initial_rows,
            )
            .unwrap_or_else(|e| panic!("{e}"));

        let meta1 = store
            .get_frame_meta("s-frame".into())
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(
            meta1,
            Some(NativeFrameMeta {
                generation: 4.0,
                size: 450.0,
                mtime: 1700000001.5,
                first_seq: 0.0,
                last_seq: 3.0,
            })
        );

        let spans1 = store
            .get_frame_spans("s-frame".into(), 4.0)
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(
            spans1,
            vec![
                FrameSpanRow {
                    start: 64.0,
                    end: 200.0,
                    first_seq: 0.0,
                    last_seq: 1.0,
                },
                FrameSpanRow {
                    start: 200.0,
                    end: 450.0,
                    first_seq: 2.0,
                    last_seq: 3.0,
                },
            ]
        );

        // Append adds new spans and updates frame_meta atomically
        store
            .append_frame_spans(
                "s-frame".into(),
                4.0,
                720.0,
                1700000002.25,
                5.0,
                vec![FrameSpanRow {
                    start: 450.0,
                    end: 720.0,
                    first_seq: 4.0,
                    last_seq: 5.0,
                }],
            )
            .unwrap_or_else(|e| panic!("{e}"));

        let meta2 = store
            .get_frame_meta("s-frame".into())
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(
            meta2,
            Some(NativeFrameMeta {
                generation: 4.0,
                size: 720.0,
                mtime: 1700000002.25,
                first_seq: 0.0,
                last_seq: 5.0,
            })
        );
        let spans2 = store
            .get_frame_spans("s-frame".into(), 4.0)
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(spans2.len(), 3);
        assert_eq!(spans2[2].start, 450.0);
        assert_eq!(spans2[2].last_seq, 5.0);

        // Trigger error on frame_meta update rolls back both frames and frame_meta
        {
            let guard = store.conn.lock().unwrap_or_else(|e| panic!("lock: {e}"));
            let conn = guard.as_ref().unwrap_or_else(|| panic!("conn"));
            conn.execute_batch(
                "CREATE TRIGGER block_meta_update BEFORE UPDATE ON frame_meta
                 BEGIN
                   SELECT RAISE(ABORT, 'forced frame_meta failure');
                 END;",
            )
            .unwrap_or_else(|e| panic!("trigger: {e}"));
        }
        let append_err = store.append_frame_spans(
            "s-frame".into(),
            4.0,
            900.0,
            1700000003.0,
            7.0,
            vec![FrameSpanRow {
                start: 720.0,
                end: 900.0,
                first_seq: 6.0,
                last_seq: 7.0,
            }],
        );
        assert!(append_err.is_err());
        assert_eq!(
            store
                .get_frame_spans("s-frame".into(), 4.0)
                .unwrap_or_else(|e| panic!("{e}"))
                .len(),
            3
        );
        assert_eq!(
            store
                .get_frame_meta("s-frame".into())
                .unwrap_or_else(|e| panic!("{e}")),
            meta2
        );

        // Non-finite numbers are rejected
        assert!(store.get_frame_spans("s-frame".into(), f64::NAN).is_err());
        assert!(store
            .replace_frame_spans("s-frame".into(), 4.0, f64::INFINITY, 1.0, 0.0, 1.0, vec![])
            .is_err());

        // Replace overwrites previous spans for the same generation
        store
            .replace_frame_spans(
                "s-frame".into(),
                4.0,
                128.0,
                1700000004.0,
                0.0,
                0.0,
                vec![FrameSpanRow {
                    start: 32.0,
                    end: 128.0,
                    first_seq: 0.0,
                    last_seq: 0.0,
                }],
            )
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(
            store
                .get_frame_spans("s-frame".into(), 4.0)
                .unwrap_or_else(|e| panic!("{e}"))
                .len(),
            1
        );

        store.close().unwrap_or_else(|e| panic!("{e}"));
        assert!(store.get_frame_meta("s-frame".into()).is_err());
    }
}
