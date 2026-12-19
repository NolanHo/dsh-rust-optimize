//! Off-event-loop SQLite FTS5 session search engine (`rusqlite` bundled).
//!
//! Maintains 100% schema and query parity with `@deepseek-ai/dsh-session-query-sqlite`
//! (application_id `0x44534851`, schema version `8`, FTS5 `unicode61`), while
//! offloading parallel JSONL/Zstandard session indexing onto the bounded Rayon
//! thread pool and executing all SQLite reads/writes off the Node.js event loop.

use std::collections::{HashMap, HashSet};
use std::fs::{self, OpenOptions};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use napi_derive::napi;
use rayon::prelude::*;
use rusqlite::{params, types::Value as SqlValue, Connection, OptionalExtension};
use serde_json::Value as JsonValue;

use crate::{decompress_frame_into, pool, scan_zstd_frame_ranges};

pub(crate) const APPLICATION_ID: i32 = 0x4453_4851;
pub(crate) const SCHEMA_VERSION: i32 = 8;
pub(crate) const FTS_HIGHLIGHT_START: &str = "\u{FDD0}";
pub(crate) const FTS_HIGHLIGHT_END: &str = "\u{FDD1}";

const DERIVED_USER_TABLES: &[&str] = &[
    "search_state",
    "persisted_sessions",
    "persisted_docs",
    "persisted_docs_data",
    "persisted_docs_idx",
    "persisted_docs_content",
    "persisted_docs_docsize",
    "persisted_docs_config",
];

const INTERRUPTED_STARTED_TEXT: &str = "The tool call was interrupted after it was recorded, but no result was durably recorded. Its outcome is unknown. Decide whether to retry from the tool semantics: retry only if the operation is read-only or idempotent; if it may have side effects, first verify external state or ask the user. Do not retry blindly.";
const INTERRUPTED_NOT_STARTED_TEXT: &str = "The tool call was interrupted before the Harness recorded it as started. Retry it if it is still needed.";

#[napi(object)]
#[derive(Clone)]
pub struct NativeHeaderInput {
    pub id: String,
    pub version: f64,
    pub created_at: f64,
    pub cwd: Option<String>,
    pub parent_session: Option<String>,
    pub is_seeded: bool,
    pub inherited_event_count: f64,
    pub delegation_depth: Option<f64>,
    pub agent_preset: Option<String>,
}

#[napi(object)]
#[derive(Clone)]
pub struct NativeSearchDocInput {
    pub session_id: String,
    pub seq: f64,
    pub event_type: String,
    pub time: f64,
    pub surface: String,
    pub text: String,
}

#[napi(object)]
pub struct NativeJsonlIndexTarget {
    pub session_id: String,
    pub path: String,
    pub revision: String,
    pub header: NativeHeaderInput,
}

#[napi(object)]
pub struct NativeExtractBatchResult {
    pub batch_id: u32,
    pub fallback_ids: Vec<String>,
}

#[napi(object)]
pub struct NativeIndexedPersistedRow {
    pub id: String,
    pub revision: String,
    pub generation: f64,
}

#[napi(object)]
pub struct NativeIndexedLiveRow {
    pub id: String,
    pub fingerprint: String,
    pub persisted: i32,
    pub generation: f64,
}

#[napi(object)]
pub struct NativeIndexedState {
    pub persisted: Vec<NativeIndexedPersistedRow>,
    pub live: Vec<NativeIndexedLiveRow>,
    pub main_generation: f64,
}

#[napi(object)]
pub struct NativePersistedUpsert {
    pub header: NativeHeaderInput,
    pub revision: String,
    pub documents: Vec<NativeSearchDocInput>,
}

#[napi(object)]
pub struct NativeLiveUpsert {
    pub header: NativeHeaderInput,
    pub fingerprint: String,
    pub persisted: bool,
    pub generation: f64,
    pub documents: Vec<NativeSearchDocInput>,
}

#[napi(object)]
pub struct NativeCommitReconcileInput {
    pub batch_id: Option<u32>,
    pub persisted_deletes: Vec<String>,
    pub fallback_persisted_upserts: Vec<NativePersistedUpsert>,
    pub next_main_generation: f64,
    pub update_main_generation: bool,
    pub live_deletes: Vec<String>,
    pub live_upserts: Vec<NativeLiveUpsert>,
}

#[napi(object)]
#[derive(Clone)]
pub struct NativeSqlParam {
    pub string_value: Option<String>,
    pub number_value: Option<f64>,
}

#[napi(object)]
pub struct NativeSearchSessionsInput {
    pub query: String,
    pub where_sql: String,
    pub where_params: Vec<NativeSqlParam>,
    pub limit: f64,
    pub offset: f64,
    pub persistence_visible: bool,
    pub snippet_chars: u32,
}

#[napi(object)]
pub struct NativeSearchEventsInput {
    pub session_id: String,
    pub query: String,
    pub where_sql: String,
    pub where_params: Vec<NativeSqlParam>,
    pub limit: f64,
    pub offset: f64,
    pub persistence_visible: bool,
    pub snippet_chars: u32,
}

#[napi(object)]
pub struct NativeSearchRow {
    pub session_id: String,
    pub version: f64,
    pub created_at: f64,
    pub cwd: Option<String>,
    pub parent_session: Option<String>,
    pub seed_length: Option<f64>,
    pub delegation_depth: Option<f64>,
    pub agent_preset: Option<String>,
    pub live: bool,
    pub persisted: bool,
    pub seq: f64,
    pub event_type: String,
    pub time: f64,
    pub surface: String,
    pub snippet: String,
}

#[napi(object)]
pub struct NativeTargetObservation {
    pub session_id: String,
    pub version: f64,
    pub created_at: f64,
    pub cwd: Option<String>,
    pub parent_session: Option<String>,
    pub seed_length: Option<f64>,
    pub delegation_depth: Option<f64>,
    pub agent_preset: Option<String>,
    pub generation: String,
}

struct PreparedDoc {
    session_id: String,
    seq: i64,
    event_type: String,
    time: i64,
    surface: &'static str,
    sanitized_text: String,
    codepoint_length: i64,
}

struct PreparedPersistedSession {
    header: NativeHeaderInput,
    revision: String,
    documents: Vec<PreparedDoc>,
}

/// Mirror JS `String.prototype.trim()` (Unicode White_Space + U+FEFF).
#[inline]
fn js_is_whitespace(c: char) -> bool {
    c.is_whitespace() || c == '\u{FEFF}'
}

#[inline]
fn js_trim(s: &str) -> &str {
    s.trim_matches(js_is_whitespace)
}

pub(crate) fn sanitize_fts_text(text: &str) -> String {
    if !text.contains(['\0', '\u{FDD0}', '\u{FDD1}']) {
        return text.to_owned();
    }
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '\0' | '\u{FDD0}' | '\u{FDD1}' => out.push('\u{FFFD}'),
            other => out.push(other),
        }
    }
    out
}

fn quote_fts_data(query: &str) -> String {
    let mut out = String::with_capacity(query.len() + 2);
    out.push('"');
    for c in query.chars() {
        if c == '"' {
            out.push_str("\"\"");
        } else {
            out.push(c);
        }
    }
    out.push('"');
    out
}

fn normalize_marked_text(marked_text: &str) -> (Vec<char>, usize) {
    let mut chars: Vec<char> = Vec::with_capacity(marked_text.len());
    let mut match_start: Option<usize> = None;
    for ch in marked_text.chars() {
        if ch == '\u{FDD0}' {
            if match_start.is_none() {
                match_start = Some(chars.len());
            }
            continue;
        }
        if ch == '\u{FDD1}' {
            continue;
        }
        if js_is_whitespace(ch) {
            if !chars.is_empty() && chars.last().copied() != Some(' ') {
                chars.push(' ');
            }
        } else {
            chars.push(ch);
        }
    }
    if chars.last().copied() == Some(' ') {
        chars.pop();
    }
    (chars, match_start.unwrap_or(0))
}

/// Exact Rust mirror of `makeSnippet(markedText, maxChars)` in `session-query-sqlite/src/query.ts`.
pub(crate) fn make_snippet(marked_text: &str, max_chars: usize) -> String {
    let (characters, match_start) = normalize_marked_text(marked_text);
    if characters.len() <= max_chars {
        return characters.into_iter().collect();
    }
    if max_chars == 1 {
        return String::from("…");
    }
    let matched_index = match_start.min(characters.len().saturating_sub(1));
    let mut start = matched_index.saturating_sub(max_chars / 3);
    let prefix = if start > 0 { "…" } else { "" };
    let prefix_len = usize::from(start > 0);
    let mut suffix = "…";
    let mut suffix_len = 1usize;
    let mut content_length = max_chars as isize - prefix_len as isize - suffix_len as isize;
    if content_length < 1 {
        start = matched_index;
        suffix = "";
        suffix_len = 0;
        content_length = max_chars as isize - prefix_len as isize - suffix_len as isize;
    } else if matched_index >= start + content_length as usize {
        start = matched_index + 1 - content_length as usize;
    }
    let mut content_usize = content_length.max(0) as usize;
    let mut end = characters.len().min(start.saturating_add(content_usize));
    if end == characters.len() {
        suffix = "";
        content_usize = max_chars.saturating_sub(prefix_len);
        start = end.saturating_sub(content_usize);
    }
    end = characters.len().min(start.saturating_add(content_usize));
    let mut out = String::with_capacity(max_chars * 4);
    out.push_str(prefix);
    for &c in &characters[start..end] {
        out.push(c);
    }
    out.push_str(suffix);
    out
}

fn join_text(parts: &[&str]) -> String {
    let mut out = String::new();
    let mut first = true;
    for part in parts {
        let trimmed = js_trim(part);
        if trimmed.is_empty() {
            continue;
        }
        if !first {
            out.push('\n');
        }
        first = false;
        out.push_str(trimmed);
    }
    out
}

fn content_text(content: Option<&JsonValue>) -> String {
    let Some(blocks) = content.and_then(JsonValue::as_array) else {
        return String::new();
    };
    let mut parts: Vec<&str> = Vec::new();
    for block in blocks {
        let Some(block_type) = block.get("type").and_then(JsonValue::as_str) else {
            continue;
        };
        match block_type {
            "text" => {
                if let Some(t) = block.get("text").and_then(JsonValue::as_str) {
                    parts.push(t);
                }
            }
            "tool-call" => {
                if let Some(name) = block.get("name").and_then(JsonValue::as_str) {
                    parts.push(name);
                }
                if let Some(args) = block.get("arguments").and_then(JsonValue::as_str) {
                    parts.push(args);
                }
            }
            _ => {}
        }
    }
    join_text(&parts)
}

fn extract_event_text(event_type: &str, data: Option<&JsonValue>) -> String {
    let Some(data) = data else {
        return String::new();
    };
    match event_type {
        "user/message" => content_text(data.get("content")),
        "assistant/message" => content_text(data.get("message").and_then(|m| m.get("content"))),
        "tool/call" => {
            let name = data.get("name").and_then(JsonValue::as_str).unwrap_or("");
            let args = data
                .get("arguments")
                .and_then(JsonValue::as_str)
                .unwrap_or("");
            join_text(&[name, args])
        }
        "tool/result" => {
            let body = content_text(data.get("message").and_then(|m| m.get("content")));
            let err_name = data
                .get("error")
                .and_then(|e| e.get("name"))
                .and_then(JsonValue::as_str)
                .unwrap_or("");
            let err_code = data
                .get("error")
                .and_then(|e| e.get("code"))
                .and_then(JsonValue::as_str)
                .unwrap_or("");
            join_text(&[&body, err_name, err_code])
        }
        "todo/write" => {
            let Some(todos) = data.get("todos").and_then(JsonValue::as_array) else {
                return String::new();
            };
            let mut parts: Vec<&str> = Vec::with_capacity(todos.len() * 2);
            for todo in todos {
                if let Some(s) = todo.get("status").and_then(JsonValue::as_str) {
                    parts.push(s);
                }
                if let Some(c) = todo.get("content").and_then(JsonValue::as_str) {
                    parts.push(c);
                }
            }
            join_text(&parts)
        }
        "turn/end" => {
            let Some(reason) = data.get("reason") else {
                return String::new();
            };
            let Some(kind) = reason.get("kind").and_then(JsonValue::as_str) else {
                return String::new();
            };
            match kind {
                "error" => {
                    let msg = reason
                        .get("error")
                        .and_then(|e| e.get("message"))
                        .and_then(JsonValue::as_str)
                        .unwrap_or("");
                    join_text(&["error", msg])
                }
                "aborted" => String::from("aborted"),
                "max-tokens" => String::from("max-tokens"),
                "interrupted" => String::from("interrupted"),
                _ => String::new(),
            }
        }
        _ => String::new(),
    }
}

fn is_surface_eligible_type(t: &str) -> bool {
    matches!(
        t,
        "system/message"
            | "developer/message"
            | "user/message"
            | "assistant/message"
            | "tool/result"
    )
}

fn json_int(v: &JsonValue) -> Option<i64> {
    if let Some(i) = v.as_i64() {
        return Some(i);
    }
    if let Some(u) = v.as_u64() {
        return i64::try_from(u).ok();
    }
    if let Some(f) = v.as_f64() {
        if f.is_finite()
            && f.fract() == 0.0
            && (-9_007_199_254_740_991.0..=9_007_199_254_740_991.0).contains(&f)
        {
            return Some(f as i64);
        }
    }
    None
}

fn header_matches_expected(header_val: &JsonValue, expected: &NativeHeaderInput) -> bool {
    if header_val.get("type").and_then(JsonValue::as_str) != Some("session") {
        return false;
    }
    if header_val.get("id").and_then(JsonValue::as_str) != Some(expected.id.as_str()) {
        return false;
    }
    if header_val.get("version").and_then(json_int) != Some(expected.version as i64) {
        return false;
    }
    if header_val.get("createdAt").and_then(json_int) != Some(expected.created_at as i64) {
        return false;
    }
    let is_seeded = header_val
        .get("isSeeded")
        .and_then(JsonValue::as_bool)
        .unwrap_or(false);
    if is_seeded || expected.is_seeded {
        // Seeded logs carry `session/end-seed` / inherited cut semantics; fall back to JS.
        return false;
    }
    let cwd = header_val.get("cwd").and_then(JsonValue::as_str);
    if cwd != expected.cwd.as_deref() {
        return false;
    }
    let parent = header_val.get("parentSession").and_then(JsonValue::as_str);
    if parent != expected.parent_session.as_deref() {
        return false;
    }
    let depth = header_val
        .get("delegationDepth")
        .and_then(json_int)
        .unwrap_or(0);
    let expected_depth = expected.delegation_depth.map_or(0, |v| v as i64);
    if depth != expected_depth {
        return false;
    }
    let preset = header_val.get("agentPreset").and_then(JsonValue::as_str);
    preset == expected.agent_preset.as_deref()
}

struct PendingToolCall {
    call_id: String,
    turn: i64,
    step: i64,
    call_seq: Option<i64>,
}

struct CandidateDoc {
    seq: i64,
    event_type: String,
    time: i64,
    text: String,
}

/// Read, decompress, fold surface, balance interrupted tail turns, and extract
/// sanitized FTS5 search documents from one `.jsonl` or `.jsonl.zstd` file.
/// Returns `None` for any unsupported/corrupt/seeded/complex log so the caller
/// cleanly falls back to the authoritative JS `readColdSessionLog` path.
fn extract_jsonl_session(target: &NativeJsonlIndexTarget) -> Option<PreparedPersistedSession> {
    if target.header.is_seeded {
        return None;
    }
    let path = Path::new(&target.path);
    let raw = fs::read(path).ok()?;
    let is_zstd = path
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|ext| ext.eq_ignore_ascii_case("zstd"));

    let chunks: Vec<Vec<u8>> = if is_zstd {
        let frames = scan_zstd_frame_ranges(&raw)?;
        if frames.is_empty() {
            return None;
        }
        let mut out_chunks = Vec::with_capacity(frames.len());
        for (start, end) in frames {
            let mut plain = Vec::new();
            decompress_frame_into(&raw[start..end], &mut plain)?;
            out_chunks.push(plain);
        }
        out_chunks
    } else {
        vec![raw]
    };

    let mut seen_header = false;
    let mut expected_seq = 0i64;
    let mut surface_nodes: Vec<i64> = Vec::new();
    let mut shadowed_seqs: HashSet<i64> = HashSet::new();
    let mut candidates: Vec<CandidateDoc> = Vec::new();

    // Open-turn recovery tracking (exact mirror of `openTurnClosers` in `repair.ts`)
    let mut open_turn: Option<i64> = None;
    let mut open_step: Option<i64> = None;
    let mut pending_calls: Vec<PendingToolCall> = Vec::new();
    let mut last_seq_time: Option<(i64, i64)> = None;

    for chunk in &chunks {
        let text = std::str::from_utf8(chunk).ok()?;
        for raw_line in text.split('\n') {
            let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
            if line.is_empty() {
                continue;
            }
            let val: JsonValue = serde_json::from_str(line).ok()?;
            if !seen_header {
                if !header_matches_expected(&val, &target.header) {
                    return None;
                }
                seen_header = true;
                continue;
            }

            let seq = val.get("seq").and_then(json_int)?;
            if seq != expected_seq {
                return None;
            }
            expected_seq = expected_seq.checked_add(1)?;

            let event_type = val.get("type").and_then(JsonValue::as_str)?;
            // Delegate message-projection events to JS so custom fold validation runs identically.
            if event_type == "image/offload" {
                return None;
            }
            let time = val.get("time").and_then(json_int)?;
            last_seq_time = Some((seq, time));

            // Surface fold tracking
            if is_surface_eligible_type(event_type) {
                let op = val.get("surfaceOp")?;
                if op.as_str() == Some("append") {
                    surface_nodes.push(seq);
                } else if op.is_object() {
                    // For surface replacements, delegate complex tool/result or system-head
                    // rewrite validation to JS when invalid, while handling valid ranges directly.
                    if op.get("op").and_then(JsonValue::as_str) != Some("replace") {
                        return None;
                    }
                    let start_seq = op.get("startSeq").and_then(json_int)?;
                    let end_seq = op.get("endSeq").and_then(json_int)?;
                    if start_seq >= seq || end_seq >= seq {
                        return None;
                    }
                    let start_idx = surface_nodes.iter().position(|&s| s == start_seq)?;
                    let end_idx = surface_nodes.iter().position(|&s| s == end_seq)?;
                    if start_idx > end_idx {
                        return None;
                    }
                    // Verify sourceEventSeqs includes every shadowed seq (exact surface rule).
                    let sources: HashSet<i64> = val
                        .get("sourceEventSeqs")
                        .and_then(JsonValue::as_array)?
                        .iter()
                        .map(json_int)
                        .collect::<Option<HashSet<i64>>>()?;
                    for &s in &surface_nodes[start_idx..=end_idx] {
                        if !sources.contains(&s) {
                            return None;
                        }
                        shadowed_seqs.insert(s);
                    }
                    surface_nodes.splice(start_idx..=end_idx, [seq]);
                } else {
                    return None;
                }
            } else if val.get("surfaceOp").is_some()
                && val.get("ignorable").and_then(JsonValue::as_bool) != Some(true)
            {
                return None;
            }

            // Track open turns / steps / pending tool calls
            let data = val.get("data");
            match event_type {
                "turn/start" => {
                    open_turn = data.and_then(|d| d.get("turn")).and_then(json_int);
                    open_step = None;
                    pending_calls.clear();
                }
                "turn/end" => {
                    open_turn = None;
                    open_step = None;
                    pending_calls.clear();
                }
                "step/start" => {
                    open_step = data.and_then(|d| d.get("step")).and_then(json_int);
                }
                "step/end" => {
                    open_step = None;
                    pending_calls.clear();
                }
                "assistant/message" => {
                    if let Some(d) = data {
                        let turn = d.get("turn").and_then(json_int).unwrap_or(0);
                        let step = d.get("step").and_then(json_int).unwrap_or(0);
                        if let Some(blocks) = d
                            .get("message")
                            .and_then(|m| m.get("content"))
                            .and_then(JsonValue::as_array)
                        {
                            for block in blocks {
                                if block.get("type").and_then(JsonValue::as_str)
                                    == Some("tool-call")
                                {
                                    if let Some(id) = block.get("id").and_then(JsonValue::as_str) {
                                        if let Some(existing) =
                                            pending_calls.iter_mut().find(|c| c.call_id == id)
                                        {
                                            existing.turn = turn;
                                            existing.step = step;
                                            existing.call_seq = None;
                                        } else {
                                            pending_calls.push(PendingToolCall {
                                                call_id: id.to_owned(),
                                                turn,
                                                step,
                                                call_seq: None,
                                            });
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                "tool/call" => {
                    if let Some(call_id) = data
                        .and_then(|d| d.get("callId"))
                        .and_then(JsonValue::as_str)
                    {
                        if let Some(entry) = pending_calls.iter_mut().find(|c| c.call_id == call_id)
                        {
                            entry.call_seq = Some(seq);
                        }
                    }
                }
                "tool/result"
                    if val.get("surfaceOp").and_then(JsonValue::as_str) == Some("append") =>
                {
                    if let Some(d) = data {
                        let turn = d.get("turn").and_then(json_int);
                        let step = d.get("step").and_then(json_int);
                        let call_id = d
                            .get("message")
                            .and_then(|m| m.get("source"))
                            .and_then(|s| s.get("callId"))
                            .and_then(JsonValue::as_str);
                        if let (Some(cid), Some(t), Some(s)) = (call_id, turn, step) {
                            pending_calls
                                .retain(|c| !(c.call_id == cid && c.turn == t && c.step == s));
                        }
                    }
                }
                _ => {}
            }

            let extracted = extract_event_text(event_type, data);
            if !extracted.is_empty() {
                candidates.push(CandidateDoc {
                    seq,
                    event_type: event_type.to_owned(),
                    time,
                    text: extracted,
                });
            }
        }
    }

    if !seen_header {
        return None;
    }

    // Append deterministic synthetic interrupted-turn closers matching `interruptedTurnClosers()`.
    if open_turn.is_some() {
        if let Some((last_seq, last_time)) = last_seq_time {
            let mut next_seq = last_seq + 1;
            for call in &pending_calls {
                let text = if call.call_seq.is_some() {
                    join_text(&[
                        INTERRUPTED_STARTED_TEXT,
                        "ToolOutcomeUnknownError",
                        "TOOL_OUTCOME_UNKNOWN",
                    ])
                } else {
                    join_text(&[
                        INTERRUPTED_NOT_STARTED_TEXT,
                        "ToolNotStartedError",
                        "TOOL_NOT_STARTED",
                    ])
                };
                surface_nodes.push(next_seq);
                candidates.push(CandidateDoc {
                    seq: next_seq,
                    event_type: String::from("tool/result"),
                    time: last_time,
                    text,
                });
                next_seq += 1;
            }
            if open_step.is_some() {
                next_seq += 1;
            }
            candidates.push(CandidateDoc {
                seq: next_seq,
                event_type: String::from("turn/end"),
                time: last_time,
                text: String::from("interrupted"),
            });
        }
    }

    let current_set: HashSet<i64> = surface_nodes.into_iter().collect();
    let mut documents = Vec::with_capacity(candidates.len());
    for cand in candidates {
        let surface = if current_set.contains(&cand.seq) {
            "current"
        } else if shadowed_seqs.contains(&cand.seq) {
            "shadowed"
        } else {
            "log-only"
        };
        let sanitized_text = sanitize_fts_text(&cand.text);
        let codepoint_length = sanitized_text.chars().count() as i64;
        documents.push(PreparedDoc {
            session_id: target.session_id.clone(),
            seq: cand.seq,
            event_type: cand.event_type,
            time: cand.time,
            surface,
            sanitized_text,
            codepoint_length,
        });
    }

    Some(PreparedPersistedSession {
        header: target.header.clone(),
        revision: target.revision.clone(),
        documents,
    })
}

fn quote_identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn list_user_tables(conn: &Connection) -> rusqlite::Result<Vec<String>> {
    let mut stmt = conn.prepare(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT GLOB 'sqlite_*' ORDER BY name",
    )?;
    let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
    let mut out = Vec::new();
    for item in rows {
        out.push(item?);
    }
    Ok(out)
}

fn ensure_persistent_schema(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(&format!(
        "PRAGMA application_id = {APPLICATION_ID};
         CREATE TABLE IF NOT EXISTS search_state (
           singleton         INTEGER PRIMARY KEY CHECK (singleton = 1),
           global_generation INTEGER NOT NULL
         ) STRICT;
         INSERT OR IGNORE INTO search_state (singleton, global_generation) VALUES (1, 0);
         CREATE TABLE IF NOT EXISTS persisted_sessions (
           id               TEXT PRIMARY KEY,
           version          INTEGER NOT NULL,
           created_at       INTEGER NOT NULL,
           cwd              TEXT,
           parent_session   TEXT,
           seed_length      INTEGER,
           delegation_depth INTEGER,
           agent_preset     TEXT,
           revision         TEXT NOT NULL,
           generation       INTEGER NOT NULL
         ) STRICT;
         CREATE VIRTUAL TABLE IF NOT EXISTS persisted_docs USING fts5(
           text,
           session_id UNINDEXED,
           seq UNINDEXED,
           type UNINDEXED,
           time UNINDEXED,
           surface UNINDEXED,
           codepoint_length UNINDEXED,
           tokenize = 'unicode61'
         );
         PRAGMA user_version = {SCHEMA_VERSION};"
    ))
}

fn ensure_temporary_schema(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(
        "CREATE TEMP TABLE IF NOT EXISTS live_sessions (
           id               TEXT PRIMARY KEY,
           version          INTEGER NOT NULL,
           created_at       INTEGER NOT NULL,
           cwd              TEXT,
           parent_session   TEXT,
           seed_length      INTEGER,
           delegation_depth INTEGER,
           agent_preset     TEXT,
           fingerprint      TEXT NOT NULL,
           persisted        INTEGER NOT NULL CHECK (persisted IN (0, 1)),
           generation       INTEGER NOT NULL
         ) STRICT;
         CREATE VIRTUAL TABLE IF NOT EXISTS temp.live_docs USING fts5(
           text,
           session_id UNINDEXED,
           seq UNINDEXED,
           type UNINDEXED,
           time UNINDEXED,
           surface UNINDEXED,
           codepoint_length UNINDEXED,
           tokenize = 'unicode61'
         );",
    )
}

fn open_validated_db(path: &str, journal_mode: &str) -> std::result::Result<Connection, String> {
    let mode_upper = match journal_mode {
        "wal" => "WAL",
        "delete" => "DELETE",
        "truncate" => "TRUNCATE",
        "persist" => "PERSIST",
        other => return Err(format!("unsupported journalMode: {other}")),
    };

    let conn = if path == ":memory:" {
        Connection::open_in_memory().map_err(|e| e.to_string())?
    } else {
        let p = Path::new(path);
        if let Some(parent) = p.parent() {
            if !parent.as_os_str().is_empty() {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::DirBuilderExt;
                    fs::DirBuilder::new()
                        .recursive(true)
                        .mode(0o700)
                        .create(parent)
                        .map_err(|e| e.to_string())?;
                }
                #[cfg(not(unix))]
                {
                    fs::create_dir_all(parent).map_err(|e| e.to_string())?;
                }
            }
        }
        // Exclusively create missing database file with 0o600 permissions; preserve existing mode.
        {
            let mut opts = OpenOptions::new();
            opts.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                opts.mode(0o600);
            }
            match opts.open(p) {
                Ok(_file) => {}
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(err) => return Err(err.to_string()),
            }
        }
        Connection::open(p).map_err(|e| e.to_string())?
    };

    conn.busy_timeout(Duration::from_millis(5000))
        .map_err(|e| e.to_string())?;

    let app_id: i32 = conn
        .query_row("PRAGMA application_id", [], |r| r.get(0))
        .map_err(|e| e.to_string())?;
    let user_version: i32 = conn
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .map_err(|e| e.to_string())?;
    let user_tables = list_user_tables(&conn).map_err(|e| e.to_string())?;

    if app_id != 0 && app_id != APPLICATION_ID {
        return Err(format!(
            "session-search database at \"{path}\" belongs to another application"
        ));
    }
    if app_id == 0 && !user_tables.is_empty() {
        return Err(format!(
            "session-search database at \"{path}\" is not an empty or recognized derived index"
        ));
    }
    if app_id == APPLICATION_ID {
        let unknown: Vec<&str> = user_tables
            .iter()
            .map(String::as_str)
            .filter(|name| !DERIVED_USER_TABLES.contains(name))
            .collect();
        if !unknown.is_empty() {
            return Err(format!(
                "session-search database at \"{path}\" has unrecognized user tables: {}",
                unknown.join(", ")
            ));
        }
        if user_version != SCHEMA_VERSION {
            for name in &user_tables {
                let sql = format!("DROP TABLE IF EXISTS {}", quote_identifier(name));
                conn.execute(&sql, []).map_err(|e| e.to_string())?;
            }
            conn.execute_batch("PRAGMA user_version = 0;")
                .map_err(|e| e.to_string())?;
        }
    }

    // Apply mutating pragmas only after refusing foreign or canonical files.
    conn.execute_batch(&format!("PRAGMA journal_mode = {mode_upper};"))
        .map_err(|e| e.to_string())?;
    ensure_persistent_schema(&conn).map_err(|e| e.to_string())?;
    ensure_temporary_schema(&conn).map_err(|e| e.to_string())?;
    Ok(conn)
}

fn selected_documents_sql() -> &'static str {
    "WITH candidates AS (
      SELECT
        pd.session_id AS session_id,
        ps.version AS version,
        ps.created_at AS created_at,
        ps.cwd AS cwd,
        ps.parent_session AS parent_session,
        ps.seed_length AS seed_length,
        ps.delegation_depth AS delegation_depth,
        ps.agent_preset AS agent_preset,
        0 AS live,
        1 AS persisted,
        CAST(pd.seq AS INTEGER) AS seq,
        pd.type AS type,
        CAST(pd.time AS INTEGER) AS time,
        pd.surface AS surface,
        highlight(persisted_docs, 0, ?, ?) AS marked_text,
        CAST(pd.codepoint_length AS INTEGER) AS document_length
      FROM persisted_docs AS pd
      JOIN persisted_sessions AS ps ON ps.id = pd.session_id
      WHERE persisted_docs MATCH ?
        AND ? = 1
        AND NOT EXISTS (SELECT 1 FROM temp.live_sessions AS ls WHERE ls.id = pd.session_id)
      UNION ALL
      SELECT
        ld.session_id AS session_id,
        ls.version AS version,
        ls.created_at AS created_at,
        ls.cwd AS cwd,
        ls.parent_session AS parent_session,
        ls.seed_length AS seed_length,
        ls.delegation_depth AS delegation_depth,
        ls.agent_preset AS agent_preset,
        1 AS live,
        CASE WHEN ? = 1 THEN ls.persisted ELSE 0 END AS persisted,
        CAST(ld.seq AS INTEGER) AS seq,
        ld.type AS type,
        CAST(ld.time AS INTEGER) AS time,
        ld.surface AS surface,
        highlight(live_docs, 0, ?, ?) AS marked_text,
        CAST(ld.codepoint_length AS INTEGER) AS document_length
      FROM temp.live_docs AS ld
      JOIN temp.live_sessions AS ls ON ls.id = ld.session_id
      WHERE live_docs MATCH ?
    ), matched AS (
      SELECT *,
        (
          length(CAST(marked_text AS BLOB))
          - length(CAST(replace(marked_text, ?, '') AS BLOB))
        ) / ? AS match_count
      FROM candidates
    )"
}

fn push_selected_params(params_out: &mut Vec<SqlValue>, query: &str, persistence_visible: bool) {
    let expr = quote_fts_data(query);
    let visible = i64::from(persistence_visible);
    params_out.push(SqlValue::Text(FTS_HIGHLIGHT_START.to_owned()));
    params_out.push(SqlValue::Text(FTS_HIGHLIGHT_END.to_owned()));
    params_out.push(SqlValue::Text(expr.clone()));
    params_out.push(SqlValue::Integer(visible));
    params_out.push(SqlValue::Integer(visible));
    params_out.push(SqlValue::Text(FTS_HIGHLIGHT_START.to_owned()));
    params_out.push(SqlValue::Text(FTS_HIGHLIGHT_END.to_owned()));
    params_out.push(SqlValue::Text(expr));
    params_out.push(SqlValue::Text(FTS_HIGHLIGHT_START.to_owned()));
    params_out.push(SqlValue::Integer(FTS_HIGHLIGHT_START.len() as i64));
}

fn push_user_params(params_out: &mut Vec<SqlValue>, user_params: &[NativeSqlParam]) {
    for p in user_params {
        if let Some(ref s) = p.string_value {
            params_out.push(SqlValue::Text(s.clone()));
        } else if let Some(n) = p.number_value {
            if n.fract() == 0.0 && n >= i64::MIN as f64 && n <= i64::MAX as f64 {
                params_out.push(SqlValue::Integer(n as i64));
            } else {
                params_out.push(SqlValue::Real(n));
            }
        } else {
            params_out.push(SqlValue::Null);
        }
    }
}

fn read_search_row(
    row: &rusqlite::Row<'_>,
    snippet_chars: usize,
) -> rusqlite::Result<NativeSearchRow> {
    let marked_text: String = row.get("marked_text")?;
    let snippet = make_snippet(&marked_text, snippet_chars);
    Ok(NativeSearchRow {
        session_id: row.get("session_id")?,
        version: row.get::<_, i64>("version")? as f64,
        created_at: row.get::<_, i64>("created_at")? as f64,
        cwd: row.get("cwd")?,
        parent_session: row.get("parent_session")?,
        seed_length: row.get::<_, Option<i64>>("seed_length")?.map(|v| v as f64),
        delegation_depth: row
            .get::<_, Option<i64>>("delegation_depth")?
            .map(|v| v as f64),
        agent_preset: row.get("agent_preset")?,
        live: row.get::<_, i64>("live")? == 1,
        persisted: row.get::<_, i64>("persisted")? == 1,
        seq: row.get::<_, i64>("seq")? as f64,
        event_type: row.get("type")?,
        time: row.get::<_, i64>("time")? as f64,
        surface: row.get("surface")?,
        snippet,
    })
}

fn insert_persisted_session(
    conn: &Connection,
    header: &NativeHeaderInput,
    revision: &str,
    generation: i64,
    docs: &[PreparedDoc],
) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM persisted_docs WHERE session_id = ?",
        [&header.id],
    )?;
    conn.execute("DELETE FROM persisted_sessions WHERE id = ?", [&header.id])?;
    let seed_length: Option<i64> = if header.is_seeded {
        Some(header.inherited_event_count as i64)
    } else {
        None
    };
    let delegation_depth: Option<i64> = header.delegation_depth.map(|v| v as i64);
    conn.execute(
        "INSERT INTO persisted_sessions
          (id, version, created_at, cwd, parent_session, seed_length, delegation_depth, agent_preset, revision, generation)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        params![
            header.id,
            header.version as i64,
            header.created_at as i64,
            header.cwd,
            header.parent_session,
            seed_length,
            delegation_depth,
            header.agent_preset,
            revision,
            generation,
        ],
    )?;
    if !docs.is_empty() {
        let mut stmt = conn.prepare_cached(
            "INSERT INTO persisted_docs (text, session_id, seq, type, time, surface, codepoint_length)
             VALUES (?, ?, ?, ?, ?, ?, ?)",
        )?;
        for doc in docs {
            stmt.execute(params![
                doc.sanitized_text,
                doc.session_id,
                doc.seq,
                doc.event_type,
                doc.time,
                doc.surface,
                doc.codepoint_length,
            ])?;
        }
    }
    Ok(())
}

fn insert_persisted_js_session(
    conn: &Connection,
    upsert: &NativePersistedUpsert,
    generation: i64,
) -> rusqlite::Result<()> {
    let header = &upsert.header;
    conn.execute(
        "DELETE FROM persisted_docs WHERE session_id = ?",
        [&header.id],
    )?;
    conn.execute("DELETE FROM persisted_sessions WHERE id = ?", [&header.id])?;
    let seed_length: Option<i64> = if header.is_seeded {
        Some(header.inherited_event_count as i64)
    } else {
        None
    };
    let delegation_depth: Option<i64> = header.delegation_depth.map(|v| v as i64);
    conn.execute(
        "INSERT INTO persisted_sessions
          (id, version, created_at, cwd, parent_session, seed_length, delegation_depth, agent_preset, revision, generation)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        params![
            header.id,
            header.version as i64,
            header.created_at as i64,
            header.cwd,
            header.parent_session,
            seed_length,
            delegation_depth,
            header.agent_preset,
            upsert.revision,
            generation,
        ],
    )?;
    if !upsert.documents.is_empty() {
        let mut stmt = conn.prepare_cached(
            "INSERT INTO persisted_docs (text, session_id, seq, type, time, surface, codepoint_length)
             VALUES (?, ?, ?, ?, ?, ?, ?)",
        )?;
        for doc in &upsert.documents {
            let text = sanitize_fts_text(&doc.text);
            let cp_len = text.chars().count() as i64;
            stmt.execute(params![
                text,
                doc.session_id,
                doc.seq as i64,
                doc.event_type,
                doc.time as i64,
                doc.surface,
                cp_len,
            ])?;
        }
    }
    Ok(())
}

fn insert_live_session(conn: &Connection, upsert: &NativeLiveUpsert) -> rusqlite::Result<()> {
    let header = &upsert.header;
    conn.execute(
        "DELETE FROM temp.live_docs WHERE session_id = ?",
        [&header.id],
    )?;
    conn.execute("DELETE FROM temp.live_sessions WHERE id = ?", [&header.id])?;
    let seed_length: Option<i64> = if header.is_seeded {
        Some(header.inherited_event_count as i64)
    } else {
        None
    };
    let delegation_depth: Option<i64> = header.delegation_depth.map(|v| v as i64);
    conn.execute(
        "INSERT INTO temp.live_sessions
          (id, version, created_at, cwd, parent_session, seed_length, delegation_depth, agent_preset, fingerprint, persisted, generation)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        params![
            header.id,
            header.version as i64,
            header.created_at as i64,
            header.cwd,
            header.parent_session,
            seed_length,
            delegation_depth,
            header.agent_preset,
            upsert.fingerprint,
            i64::from(upsert.persisted),
            upsert.generation as i64,
        ],
    )?;
    if !upsert.documents.is_empty() {
        let mut stmt = conn.prepare_cached(
            "INSERT INTO temp.live_docs (text, session_id, seq, type, time, surface, codepoint_length)
             VALUES (?, ?, ?, ?, ?, ?, ?)",
        )?;
        for doc in &upsert.documents {
            let text = sanitize_fts_text(&doc.text);
            let cp_len = text.chars().count() as i64;
            stmt.execute(params![
                text,
                doc.session_id,
                doc.seq as i64,
                doc.event_type,
                doc.time as i64,
                doc.surface,
                cp_len,
            ])?;
        }
    }
    Ok(())
}

struct EngineState {
    conn: Option<Connection>,
    next_batch_id: u32,
    staged_batches: HashMap<u32, Vec<PreparedPersistedSession>>,
}

/// Rust-backed SQLite FTS5 engine for `OptimizedSessionQuery`.
#[napi]
pub struct NativeSessionSearchEngine {
    state: Arc<Mutex<EngineState>>,
}

impl Default for NativeSessionSearchEngine {
    fn default() -> Self {
        Self::new()
    }
}

#[napi]
impl NativeSessionSearchEngine {
    #[napi(constructor)]
    pub fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(EngineState {
                conn: None,
                next_batch_id: 1,
                staged_batches: HashMap::new(),
            })),
        }
    }

    /// Open and validate the SQLite FTS5 database off the event loop.
    /// Returns the initial `global_generation` stored in `search_state`.
    #[napi]
    pub async fn open_async(&self, path: String, journal_mode: String) -> napi::Result<f64> {
        let state = Arc::clone(&self.state);
        napi::tokio::task::spawn_blocking(move || {
            let conn = open_validated_db(&path, &journal_mode).map_err(napi::Error::from_reason)?;
            let global_generation: i64 = conn
                .query_row(
                    "SELECT global_generation FROM search_state WHERE singleton = 1",
                    [],
                    |r| r.get(0),
                )
                .map_err(|e| napi::Error::from_reason(e.to_string()))?;
            let mut guard = state
                .lock()
                .map_err(|_| napi::Error::from_reason("search engine lock poisoned"))?;
            guard.conn = Some(conn);
            Ok(global_generation as f64)
        })
        .await
        .map_err(|e| napi::Error::from_reason(format!("open_async join error: {e}")))?
    }

    /// Read currently indexed persisted and live session rows off the event loop.
    #[napi]
    pub async fn get_indexed_state_async(&self) -> napi::Result<NativeIndexedState> {
        let state = Arc::clone(&self.state);
        napi::tokio::task::spawn_blocking(move || {
            let guard = state
                .lock()
                .map_err(|_| napi::Error::from_reason("search engine lock poisoned"))?;
            let Some(ref conn) = guard.conn else {
                return Err(napi::Error::from_reason(
                    "session-search SQLite index is closed",
                ));
            };

            let mut p_stmt = conn
                .prepare("SELECT id, revision, generation FROM persisted_sessions")
                .map_err(|e| napi::Error::from_reason(e.to_string()))?;
            let p_rows = p_stmt
                .query_map([], |r| {
                    Ok(NativeIndexedPersistedRow {
                        id: r.get(0)?,
                        revision: r.get(1)?,
                        generation: r.get::<_, i64>(2)? as f64,
                    })
                })
                .map_err(|e| napi::Error::from_reason(e.to_string()))?;
            let mut persisted = Vec::new();
            for item in p_rows {
                persisted.push(item.map_err(|e| napi::Error::from_reason(e.to_string()))?);
            }

            let mut l_stmt = conn
                .prepare("SELECT id, fingerprint, persisted, generation FROM temp.live_sessions")
                .map_err(|e| napi::Error::from_reason(e.to_string()))?;
            let l_rows = l_stmt
                .query_map([], |r| {
                    Ok(NativeIndexedLiveRow {
                        id: r.get(0)?,
                        fingerprint: r.get(1)?,
                        persisted: r.get(2)?,
                        generation: r.get::<_, i64>(3)? as f64,
                    })
                })
                .map_err(|e| napi::Error::from_reason(e.to_string()))?;
            let mut live = Vec::new();
            for item in l_rows {
                live.push(item.map_err(|e| napi::Error::from_reason(e.to_string()))?);
            }

            let main_generation: i64 = conn
                .query_row(
                    "SELECT global_generation FROM search_state WHERE singleton = 1",
                    [],
                    |r| r.get(0),
                )
                .map_err(|e| napi::Error::from_reason(e.to_string()))?;

            Ok(NativeIndexedState {
                persisted,
                live,
                main_generation: main_generation as f64,
            })
        })
        .await
        .map_err(|e| napi::Error::from_reason(format!("get_indexed_state_async join error: {e}")))?
    }

    /// Parallel-extract search documents from JSONL/Zstd files on the bounded Rayon pool
    /// and stage them in Rust memory (zero V8 heap allocation for document bodies).
    #[napi]
    pub async fn extract_jsonl_batch_async(
        &self,
        targets: Vec<NativeJsonlIndexTarget>,
    ) -> napi::Result<NativeExtractBatchResult> {
        let state = Arc::clone(&self.state);
        let pool = pool()?;
        napi::tokio::task::spawn_blocking(move || {
            let results: Vec<(String, Option<PreparedPersistedSession>)> = pool.install(|| {
                targets
                    .into_par_iter()
                    .map(|target| {
                        let id = target.session_id.clone();
                        let prepared = extract_jsonl_session(&target);
                        (id, prepared)
                    })
                    .collect()
            });

            let mut prepared_list = Vec::new();
            let mut fallback_ids = Vec::new();
            for (id, item) in results {
                match item {
                    Some(p) => prepared_list.push(p),
                    None => fallback_ids.push(id),
                }
            }

            let mut guard = state
                .lock()
                .map_err(|_| napi::Error::from_reason("search engine lock poisoned"))?;
            let batch_id = guard.next_batch_id;
            guard.next_batch_id = guard.next_batch_id.wrapping_add(1).max(1);
            if !prepared_list.is_empty() {
                guard.staged_batches.insert(batch_id, prepared_list);
            }
            Ok(NativeExtractBatchResult {
                batch_id,
                fallback_ids,
            })
        })
        .await
        .map_err(|e| {
            napi::Error::from_reason(format!("extract_jsonl_batch_async join error: {e}"))
        })?
    }

    /// Discard a staged extraction batch (e.g. when the persistence stability check retried).
    #[napi]
    pub fn discard_batch(&self, batch_id: u32) -> napi::Result<()> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| napi::Error::from_reason("search engine lock poisoned"))?;
        guard.staged_batches.remove(&batch_id);
        Ok(())
    }

    /// Atomically commit persisted deletes/upserts (including any Rust-staged JSONL batch)
    /// and live deletes/upserts inside a single `BEGIN IMMEDIATE ... COMMIT` transaction.
    #[napi]
    pub async fn commit_reconcile_async(
        &self,
        input: NativeCommitReconcileInput,
    ) -> napi::Result<()> {
        let state = Arc::clone(&self.state);
        napi::tokio::task::spawn_blocking(move || {
            let mut guard = state
                .lock()
                .map_err(|_| napi::Error::from_reason("search engine lock poisoned"))?;
            let staged = input
                .batch_id
                .and_then(|id| guard.staged_batches.remove(&id))
                .unwrap_or_default();
            let Some(ref conn) = guard.conn else {
                return Err(napi::Error::from_reason(
                    "session-search SQLite index is closed",
                ));
            };

            let tx_res: rusqlite::Result<()> = (|| {
                conn.execute_batch("BEGIN IMMEDIATE")?;
                let next_gen = input.next_main_generation as i64;
                for id in &input.persisted_deletes {
                    conn.execute("DELETE FROM persisted_docs WHERE session_id = ?", [id])?;
                    conn.execute("DELETE FROM persisted_sessions WHERE id = ?", [id])?;
                }
                for item in &staged {
                    insert_persisted_session(
                        conn,
                        &item.header,
                        &item.revision,
                        next_gen,
                        &item.documents,
                    )?;
                }
                for item in &input.fallback_persisted_upserts {
                    insert_persisted_js_session(conn, item, next_gen)?;
                }
                if input.update_main_generation {
                    conn.execute(
                        "UPDATE search_state SET global_generation = ? WHERE singleton = 1",
                        [next_gen],
                    )?;
                }
                for id in &input.live_deletes {
                    conn.execute("DELETE FROM temp.live_docs WHERE session_id = ?", [id])?;
                    conn.execute("DELETE FROM temp.live_sessions WHERE id = ?", [id])?;
                }
                for item in &input.live_upserts {
                    insert_live_session(conn, item)?;
                }
                conn.execute_batch("COMMIT")?;
                Ok(())
            })();

            if let Err(err) = tx_res {
                let _ = conn.execute_batch("ROLLBACK");
                return Err(napi::Error::from_reason(err.to_string()));
            }
            Ok(())
        })
        .await
        .map_err(|e| napi::Error::from_reason(format!("commit_reconcile_async join error: {e}")))?
    }

    /// Execute the ranked cross-session FTS5 search query off the event loop.
    #[napi]
    pub async fn search_sessions_async(
        &self,
        input: NativeSearchSessionsInput,
    ) -> napi::Result<Vec<NativeSearchRow>> {
        let state = Arc::clone(&self.state);
        napi::tokio::task::spawn_blocking(move || {
            let guard = state
                .lock()
                .map_err(|_| napi::Error::from_reason("search engine lock poisoned"))?;
            let Some(ref conn) = guard.conn else {
                return Err(napi::Error::from_reason(
                    "session-search SQLite index is closed",
                ));
            };

            let where_clause = if input.where_sql.is_empty() {
                String::new()
            } else {
                format!("WHERE {}", input.where_sql)
            };
            let sql = format!(
                "{},
                filtered AS (
                  SELECT * FROM matched {where_clause}
                ),
                ranked AS (
                  SELECT *, ROW_NUMBER() OVER (
                    PARTITION BY session_id
                    ORDER BY match_count DESC, document_length ASC, time DESC, seq DESC
                  ) AS event_rank
                  FROM filtered
                )
                SELECT * FROM ranked
                WHERE event_rank = 1
                ORDER BY match_count DESC, document_length ASC, time DESC, session_id ASC, seq DESC
                LIMIT ? OFFSET ?",
                selected_documents_sql()
            );

            let mut sql_params: Vec<SqlValue> = Vec::with_capacity(12 + input.where_params.len());
            push_selected_params(&mut sql_params, &input.query, input.persistence_visible);
            push_user_params(&mut sql_params, &input.where_params);
            sql_params.push(SqlValue::Integer((input.limit as i64).saturating_add(1)));
            sql_params.push(SqlValue::Integer(input.offset as i64));

            let mut stmt = conn
                .prepare(&sql)
                .map_err(|e| napi::Error::from_reason(e.to_string()))?;
            let snippet_chars = input.snippet_chars as usize;
            let mapped = stmt
                .query_map(rusqlite::params_from_iter(sql_params), |row| {
                    read_search_row(row, snippet_chars)
                })
                .map_err(|e| napi::Error::from_reason(e.to_string()))?;
            let mut rows = Vec::new();
            for item in mapped {
                rows.push(item.map_err(|e| napi::Error::from_reason(e.to_string()))?);
            }
            Ok(rows)
        })
        .await
        .map_err(|e| napi::Error::from_reason(format!("search_sessions_async join error: {e}")))?
    }

    /// Execute the ranked within-session FTS5 event search query off the event loop.
    #[napi]
    pub async fn search_events_async(
        &self,
        input: NativeSearchEventsInput,
    ) -> napi::Result<Vec<NativeSearchRow>> {
        let state = Arc::clone(&self.state);
        napi::tokio::task::spawn_blocking(move || {
            let guard = state
                .lock()
                .map_err(|_| napi::Error::from_reason("search engine lock poisoned"))?;
            let Some(ref conn) = guard.conn else {
                return Err(napi::Error::from_reason(
                    "session-search SQLite index is closed",
                ));
            };

            let where_clause = if input.where_sql.is_empty() {
                String::from("session_id = ?")
            } else {
                format!("session_id = ? AND {}", input.where_sql)
            };
            let sql = format!(
                "{}
                SELECT * FROM matched
                WHERE {where_clause}
                ORDER BY match_count DESC, document_length ASC, time DESC, seq DESC
                LIMIT ? OFFSET ?",
                selected_documents_sql()
            );

            let mut sql_params: Vec<SqlValue> = Vec::with_capacity(13 + input.where_params.len());
            push_selected_params(&mut sql_params, &input.query, input.persistence_visible);
            sql_params.push(SqlValue::Text(input.session_id));
            push_user_params(&mut sql_params, &input.where_params);
            sql_params.push(SqlValue::Integer((input.limit as i64).saturating_add(1)));
            sql_params.push(SqlValue::Integer(input.offset as i64));

            let mut stmt = conn
                .prepare(&sql)
                .map_err(|e| napi::Error::from_reason(e.to_string()))?;
            let snippet_chars = input.snippet_chars as usize;
            let mapped = stmt
                .query_map(rusqlite::params_from_iter(sql_params), |row| {
                    read_search_row(row, snippet_chars)
                })
                .map_err(|e| napi::Error::from_reason(e.to_string()))?;
            let mut rows = Vec::new();
            for item in mapped {
                rows.push(item.map_err(|e| napi::Error::from_reason(e.to_string()))?);
            }
            Ok(rows)
        })
        .await
        .map_err(|e| napi::Error::from_reason(format!("search_events_async join error: {e}")))?
    }

    /// Resolve a target session's header and cursor generation (live-preferred).
    #[napi]
    pub async fn target_observation_async(
        &self,
        session_id: String,
        persistence_visible: bool,
        persistence_epoch: f64,
    ) -> napi::Result<Option<NativeTargetObservation>> {
        let state = Arc::clone(&self.state);
        napi::tokio::task::spawn_blocking(move || {
            let guard = state
                .lock()
                .map_err(|_| napi::Error::from_reason("search engine lock poisoned"))?;
            let Some(ref conn) = guard.conn else {
                return Err(napi::Error::from_reason("session-search SQLite index is closed"));
            };

            let live: Option<NativeTargetObservation> = conn
                .query_row(
                    "SELECT id AS session_id, version, created_at, cwd, parent_session, seed_length, delegation_depth, agent_preset, generation
                     FROM temp.live_sessions WHERE id = ?",
                    [&session_id],
                    |r| {
                        let gen_val: i64 = r.get("generation")?;
                        Ok(NativeTargetObservation {
                            session_id: r.get("session_id")?,
                            version: r.get::<_, i64>("version")? as f64,
                            created_at: r.get::<_, i64>("created_at")? as f64,
                            cwd: r.get("cwd")?,
                            parent_session: r.get("parent_session")?,
                            seed_length: r.get::<_, Option<i64>>("seed_length")?.map(|v| v as f64),
                            delegation_depth: r
                                .get::<_, Option<i64>>("delegation_depth")?
                                .map(|v| v as f64),
                            agent_preset: r.get("agent_preset")?,
                            generation: format!("live:{gen_val}"),
                        })
                    },
                )
                .optional()
                .map_err(|e| napi::Error::from_reason(e.to_string()))?;

            if live.is_some() {
                return Ok(live);
            }

            if persistence_visible {
                let epoch = persistence_epoch as i64;
                let persisted: Option<NativeTargetObservation> = conn
                    .query_row(
                        "SELECT id AS session_id, version, created_at, cwd, parent_session, seed_length, delegation_depth, agent_preset, generation
                         FROM persisted_sessions WHERE id = ?",
                        [&session_id],
                        |r| {
                            let gen_val: i64 = r.get("generation")?;
                            Ok(NativeTargetObservation {
                                session_id: r.get("session_id")?,
                                version: r.get::<_, i64>("version")? as f64,
                                created_at: r.get::<_, i64>("created_at")? as f64,
                                cwd: r.get("cwd")?,
                                parent_session: r.get("parent_session")?,
                                seed_length: r
                                    .get::<_, Option<i64>>("seed_length")?
                                    .map(|v| v as f64),
                                delegation_depth: r
                                    .get::<_, Option<i64>>("delegation_depth")?
                                    .map(|v| v as f64),
                                agent_preset: r.get("agent_preset")?,
                                generation: format!("persisted:{epoch}:{gen_val}"),
                            })
                        },
                    )
                    .optional()
                    .map_err(|e| napi::Error::from_reason(e.to_string()))?;
                if persisted.is_some() {
                    return Ok(persisted);
                }
            }

            Ok(None)
        })
        .await
        .map_err(|e| {
            napi::Error::from_reason(format!("target_observation_async join error: {e}"))
        })?
    }

    /// Close the SQLite connection and release staged batches off the event loop.
    #[napi]
    pub async fn close_async(&self) -> napi::Result<()> {
        let state = Arc::clone(&self.state);
        napi::tokio::task::spawn_blocking(move || {
            let mut guard = state
                .lock()
                .map_err(|_| napi::Error::from_reason("search engine lock poisoned"))?;
            guard.staged_batches.clear();
            guard.conn.take();
            Ok(())
        })
        .await
        .map_err(|e| napi::Error::from_reason(format!("close_async join error: {e}")))?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snippet_matches_js_semantics() {
        assert_eq!(make_snippet("  hello   world  ", 240), "hello world");
        assert_eq!(make_snippet("abcdef", 1), "…");
        assert_eq!(
            make_snippet("alpha \u{FDD0}beta\u{FDD1} gamma", 240),
            "alpha beta gamma"
        );
        // Long text with match near the end
        let long = format!("{} \u{FDD0}needle\u{FDD1}", "a".repeat(100));
        let snip = make_snippet(&long, 20);
        assert!(snip.chars().count() <= 20);
        assert!(snip.starts_with('…'));
        assert!(snip.ends_with("needle"));
    }

    #[test]
    fn sanitize_and_quote_fts_text() {
        assert_eq!(
            sanitize_fts_text("a\0b\u{FDD0}c\u{FDD1}d"),
            "a\u{FFFD}b\u{FFFD}c\u{FFFD}d"
        );
        assert_eq!(quote_fts_data(r#"foo "bar""#), r#""foo ""bar""""#);
    }

    #[test]
    fn opens_in_memory_schema_and_runs_fts5_match() {
        let conn = open_validated_db(":memory:", "wal").unwrap_or_else(|e| panic!("{e}"));
        let header = NativeHeaderInput {
            id: "s-1".into(),
            version: 4.0,
            created_at: 100.0,
            cwd: Some("/tmp/work".into()),
            parent_session: None,
            is_seeded: false,
            inherited_event_count: 0.0,
            delegation_depth: Some(0.0),
            agent_preset: None,
        };
        let docs = vec![PreparedDoc {
            session_id: "s-1".into(),
            seq: 1,
            event_type: "user/message".into(),
            time: 101,
            surface: "current",
            sanitized_text: "hello quantum world".into(),
            codepoint_length: 19,
        }];
        let res = insert_persisted_session(&conn, &header, "rev-1", 1, &docs);
        assert!(res.is_ok());

        let sql = format!("{} SELECT * FROM matched", selected_documents_sql());
        let mut p = Vec::new();
        push_selected_params(&mut p, "quantum", true);
        let mut stmt = conn.prepare(&sql).unwrap_or_else(|e| panic!("{e}"));
        let rows: Vec<NativeSearchRow> = stmt
            .query_map(rusqlite::params_from_iter(p), |r| read_search_row(r, 240))
            .unwrap_or_else(|e| panic!("{e}"))
            .filter_map(std::result::Result::ok)
            .collect();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].session_id, "s-1");
        assert_eq!(rows[0].snippet, "hello quantum world");
    }
}
