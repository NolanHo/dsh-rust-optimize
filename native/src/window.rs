//! Streaming reverse Zstandard frame window reader and tracker.
//!
//! Decompresses Zstandard frames in reverse order off the Node.js event loop,
//! validates minimal JSONL event envelopes without allocating full ASTs, tracks
//! the exact `ReversePageTracker` stopping condition, and returns only the
//! required frames concatenated into a single chronological JSON array string.

use std::fmt;

use napi::bindgen_prelude::*;
use napi_derive::napi;
use rayon::prelude::*;
use serde::de::{self, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::Deserialize;

use crate::{decompress_frame_into, pool, FrameRangeInput};

/// Maximum JS safe integer (`Number.MAX_SAFE_INTEGER`).
const MAX_SAFE_INT: i64 = 9_007_199_254_740_991;
/// Number of initial frames decoded sequentially before fanning out to Rayon chunks.
const SEQ_PREFIX_FRAMES: usize = 4;
/// Parallel chunk size once the window spans past the sequential prefix.
const PARALLEL_CHUNK_FRAMES: usize = 16;

#[napi(object)]
pub struct WindowReadOptions {
    pub has_tracker: bool,
    pub upper_end: Option<f64>,
    pub max_messages: f64,
    pub turn_window_min_messages: Option<f64>,
    pub turn_window_min_turns: Option<f64>,
    pub floor: Option<f64>,
    pub seen_tail_boundary: bool,
    pub oldest_seq: Option<f64>,
    pub count: f64,
    pub turns: f64,
    pub cut_seq: Option<f64>,
    pub event_count: f64,
    pub decoded_bytes: f64,
    pub max_window_events: f64,
    pub max_window_bytes: f64,
}

#[napi(object)]
pub struct WindowReadResult {
    /// `"ok"`, `"exceeded"`, or `"invalid"`.
    pub status: String,
    pub satisfied: bool,
    pub seen_tail_boundary: bool,
    pub oldest_seq: Option<f64>,
    pub count: f64,
    pub turns: f64,
    pub cut_seq: Option<f64>,
    pub event_count: f64,
    pub decoded_bytes: f64,
    /// Chronological JSON array string (`"[e0,e1,...]"`) for the kept frames.
    pub events_json: String,
}

/// Safe integer matching JS `Number.isSafeInteger(v)`.
struct SafeSeq(i64);

impl<'de> Deserialize<'de> for SafeSeq {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct SafeSeqVisitor;
        impl<'de> Visitor<'de> for SafeSeqVisitor {
            type Value = SafeSeq;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a JS safe integer")
            }

            fn visit_i64<E: de::Error>(self, v: i64) -> std::result::Result<Self::Value, E> {
                if (-MAX_SAFE_INT..=MAX_SAFE_INT).contains(&v) {
                    Ok(SafeSeq(v))
                } else {
                    Err(E::custom("seq outside safe integer range"))
                }
            }

            fn visit_u64<E: de::Error>(self, v: u64) -> std::result::Result<Self::Value, E> {
                if v <= MAX_SAFE_INT as u64 {
                    Ok(SafeSeq(v as i64))
                } else {
                    Err(E::custom("seq outside safe integer range"))
                }
            }

            fn visit_f64<E: de::Error>(self, v: f64) -> std::result::Result<Self::Value, E> {
                if v.is_finite()
                    && v.fract() == 0.0
                    && (-(MAX_SAFE_INT as f64)..=(MAX_SAFE_INT as f64)).contains(&v)
                {
                    Ok(SafeSeq(v as i64))
                } else {
                    Err(E::custom("seq is not a safe integer"))
                }
            }
        }
        deserializer.deserialize_any(SafeSeqVisitor)
    }
}

/// Zero-allocation detector for `surfaceOp === "append"`.
#[derive(Default)]
struct SurfaceAppendFlag(bool);

impl<'de> Deserialize<'de> for SurfaceAppendFlag {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct FlagVisitor;
        impl<'de> Visitor<'de> for FlagVisitor {
            type Value = SurfaceAppendFlag;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("surfaceOp value")
            }

            fn visit_str<E: de::Error>(self, v: &str) -> std::result::Result<Self::Value, E> {
                Ok(SurfaceAppendFlag(v == "append"))
            }

            fn visit_unit<E: de::Error>(self) -> std::result::Result<Self::Value, E> {
                Ok(SurfaceAppendFlag(false))
            }

            fn visit_none<E: de::Error>(self) -> std::result::Result<Self::Value, E> {
                Ok(SurfaceAppendFlag(false))
            }

            fn visit_bool<E: de::Error>(self, _v: bool) -> std::result::Result<Self::Value, E> {
                Ok(SurfaceAppendFlag(false))
            }

            fn visit_i64<E: de::Error>(self, _v: i64) -> std::result::Result<Self::Value, E> {
                Ok(SurfaceAppendFlag(false))
            }

            fn visit_u64<E: de::Error>(self, _v: u64) -> std::result::Result<Self::Value, E> {
                Ok(SurfaceAppendFlag(false))
            }

            fn visit_f64<E: de::Error>(self, _v: f64) -> std::result::Result<Self::Value, E> {
                Ok(SurfaceAppendFlag(false))
            }

            fn visit_seq<A: SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                while seq.next_element::<IgnoredAny>()?.is_some() {}
                Ok(SurfaceAppendFlag(false))
            }

            fn visit_map<A: MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
                Ok(SurfaceAppendFlag(false))
            }
        }
        deserializer.deserialize_any(FlagVisitor)
    }
}

/// Zero-allocation extractor for `min(sourceEventSeqs)`.
#[derive(Default)]
struct MinSourceSeq(Option<f64>);

impl<'de> Deserialize<'de> for MinSourceSeq {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct MinSeqVisitor;
        impl<'de> Visitor<'de> for MinSeqVisitor {
            type Value = MinSourceSeq;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("optional array of source event sequence numbers")
            }

            fn visit_unit<E: de::Error>(self) -> std::result::Result<Self::Value, E> {
                Ok(MinSourceSeq(None))
            }

            fn visit_none<E: de::Error>(self) -> std::result::Result<Self::Value, E> {
                Ok(MinSourceSeq(None))
            }

            fn visit_seq<A: SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                let mut min_val: Option<f64> = None;
                while let Some(v) = seq.next_element::<f64>()? {
                    min_val = Some(match min_val {
                        Some(prev) if prev <= v => prev,
                        _ => v,
                    });
                }
                Ok(MinSourceSeq(min_val))
            }
        }
        deserializer.deserialize_any(MinSeqVisitor)
    }
}

#[derive(Deserialize)]
struct MinimalEventEnvelope {
    seq: SafeSeq,
    #[serde(rename = "type")]
    event_type: String,
    #[serde(rename = "surfaceOp", default)]
    surface_append: SurfaceAppendFlag,
    #[serde(rename = "sourceEventSeqs", default)]
    min_source_seq: MinSourceSeq,
}

struct ParsedLineMeta {
    seq: i64,
    is_turn_start: bool,
    is_turn_end: bool,
    is_append_message: bool,
    min_source_seq: Option<f64>,
}

/// Fast prefix extractor for canonical JSONL event lines of the form
/// `{"type":"<t>","seq":<n>,...}` when `<t>` is neither a turn boundary nor
/// `user/message` / `assistant/message` (e.g. multi-KiB `tool/result` payloads).
/// Avoids scanning megabytes of `data` in Rust; V8's `JSON.parse()` still
/// validates every kept line's full JSON body.
fn try_fast_non_tracked_meta(line: &str) -> Option<ParsedLineMeta> {
    let trimmed = line.trim_end_matches('\r');
    let rest = trimmed.strip_prefix("{\"type\":\"")?;
    if !trimmed.ends_with('}') {
        return None;
    }
    let quote_end = rest.find('"')?;
    let event_type = &rest[..quote_end];
    if event_type.contains('\\')
        || matches!(
            event_type,
            "turn/start" | "turn/end" | "user/message" | "assistant/message"
        )
    {
        return None;
    }
    let after_type = &rest[quote_end + 1..];
    let after_seq_key = after_type.strip_prefix(",\"seq\":")?;
    let seq_end = after_seq_key
        .bytes()
        .position(|b| !b.is_ascii_digit() && b != b'-')
        .unwrap_or(after_seq_key.len());
    if seq_end == 0 {
        return None;
    }
    let seq: i64 = after_seq_key[..seq_end].parse().ok()?;
    if !(-MAX_SAFE_INT..=MAX_SAFE_INT).contains(&seq) {
        return None;
    }
    // Confirm the seq token ends cleanly on a JSON delimiter.
    let next_byte = after_seq_key.as_bytes().get(seq_end).copied();
    if !matches!(next_byte, Some(b',') | Some(b'}')) {
        return None;
    }
    Some(ParsedLineMeta {
        seq,
        is_turn_start: false,
        is_turn_end: false,
        is_append_message: false,
        min_source_seq: None,
    })
}

/// Parse minimal envelope metadata for every non-empty JSONL line in one frame.
/// Returns `None` if the frame is invalid UTF-8, empty, or contains any invalid JSON envelope.
fn parse_frame_metas(plain: &[u8]) -> Option<Vec<ParsedLineMeta>> {
    let text = std::str::from_utf8(plain).ok()?;
    let mut metas = Vec::new();
    for line in text.split('\n') {
        if line.is_empty() {
            continue;
        }
        if let Some(fast) = try_fast_non_tracked_meta(line) {
            metas.push(fast);
            continue;
        }
        let env: MinimalEventEnvelope = serde_json::from_str(line).ok()?;
        let is_turn_start = env.event_type == "turn/start";
        let is_turn_end = env.event_type == "turn/end";
        let is_message = env.event_type == "user/message" || env.event_type == "assistant/message";
        let is_append_message = is_message && env.surface_append.0;
        metas.push(ParsedLineMeta {
            seq: env.seq.0,
            is_turn_start,
            is_turn_end,
            is_append_message,
            min_source_seq: env.min_source_seq.0,
        });
    }
    if metas.is_empty() {
        return None;
    }
    Some(metas)
}

struct TrackerState {
    has_tracker: bool,
    upper_end: Option<f64>,
    max_messages: f64,
    turn_window: Option<(f64, f64)>,
    floor: Option<f64>,
    seen_tail_boundary: bool,
    oldest_seq: Option<f64>,
    count: f64,
    turns: f64,
    cut_seq: Option<f64>,
    event_count: f64,
    decoded_bytes: f64,
    max_window_events: f64,
    max_window_bytes: f64,
}

enum FrameStep {
    Continue,
    Satisfied,
    Exceeded,
    Invalid,
}

impl TrackerState {
    fn from_options(opts: &WindowReadOptions) -> Self {
        let turn_window = match (opts.turn_window_min_messages, opts.turn_window_min_turns) {
            (Some(min_msg), Some(min_turns)) => Some((min_msg, min_turns)),
            _ => None,
        };
        Self {
            has_tracker: opts.has_tracker,
            upper_end: opts.upper_end,
            max_messages: opts.max_messages,
            turn_window,
            floor: opts.floor,
            seen_tail_boundary: opts.seen_tail_boundary,
            oldest_seq: opts.oldest_seq,
            count: opts.count,
            turns: opts.turns,
            cut_seq: opts.cut_seq,
            event_count: opts.event_count,
            decoded_bytes: opts.decoded_bytes,
            max_window_events: opts.max_window_events,
            max_window_bytes: opts.max_window_bytes,
        }
    }

    fn observe_frame(&mut self, metas: &[ParsedLineMeta], plain_len: usize) -> FrameStep {
        let Some(first) = metas.first() else {
            return FrameStep::Invalid;
        };
        self.event_count += metas.len() as f64;
        self.decoded_bytes += plain_len as f64;
        let first_seq = first.seq as f64;
        self.oldest_seq = Some(match self.oldest_seq {
            Some(prev) if prev <= first_seq => prev,
            _ => first_seq,
        });

        if !self.seen_tail_boundary {
            for m in metas.iter().rev() {
                if m.is_turn_end || m.is_turn_start {
                    self.seen_tail_boundary = true;
                    break;
                }
            }
        }

        if self.has_tracker && self.cut_seq.is_none() {
            for m in metas.iter().rev() {
                let seq_f = m.seq as f64;
                if self.upper_end.is_some_and(|u| seq_f >= u) {
                    continue;
                }
                if let Some((min_messages, min_turns)) = self.turn_window {
                    if m.is_turn_start {
                        self.turns += 1.0;
                        if self.count >= min_messages && self.turns >= min_turns {
                            self.cut_seq = Some(seq_f);
                            break;
                        }
                    }
                }
                if !m.is_append_message {
                    continue;
                }
                self.count += 1.0;
                let mut group_start = seq_f;
                if let Some(min_src) = m.min_source_seq {
                    if min_src < group_start {
                        group_start = min_src;
                    }
                }
                if self.count >= self.max_messages {
                    self.cut_seq = Some(group_start);
                    break;
                }
            }
        }

        if self.event_count > self.max_window_events || self.decoded_bytes > self.max_window_bytes {
            return FrameStep::Exceeded;
        }

        let satisfied = self.seen_tail_boundary
            && match (self.has_tracker, self.oldest_seq) {
                (false, Some(oldest)) => self.floor.is_some_and(|f| oldest <= f),
                (true, Some(oldest)) => {
                    self.cut_seq.is_some_and(|c| oldest <= c)
                        && self.floor.is_none_or(|f| oldest <= f)
                }
                _ => false,
            };

        if satisfied {
            FrameStep::Satisfied
        } else {
            FrameStep::Continue
        }
    }

    fn into_result(self, status: &str, satisfied: bool, events_json: String) -> WindowReadResult {
        WindowReadResult {
            status: status.to_owned(),
            satisfied,
            seen_tail_boundary: self.seen_tail_boundary,
            oldest_seq: self.oldest_seq,
            count: self.count,
            turns: self.turns,
            cut_seq: self.cut_seq,
            event_count: self.event_count,
            decoded_bytes: self.decoded_bytes,
            events_json,
        }
    }
}

/// Concatenate kept frames (stored newest-first) into a single chronological JSON array string.
fn build_chronological_json_array(kept_reversed: &[Vec<u8>]) -> Option<String> {
    let total_bytes: usize = kept_reversed.iter().map(Vec::len).sum();
    let mut out = String::with_capacity(total_bytes.saturating_add(2));
    out.push('[');
    let mut first_item = true;
    for frame in kept_reversed.iter().rev() {
        let text = std::str::from_utf8(frame).ok()?;
        for line in text.split('\n') {
            if line.is_empty() {
                continue;
            }
            if !first_item {
                out.push(',');
            }
            first_item = false;
            out.push_str(line);
        }
    }
    out.push(']');
    Some(out)
}

fn decode_one_range(
    bytes: &[u8],
    start: usize,
    end: usize,
) -> Option<(Vec<u8>, Vec<ParsedLineMeta>)> {
    if start >= end || end > bytes.len() {
        return None;
    }
    let mut out = Vec::new();
    decompress_frame_into(&bytes[start..end], &mut out)?;
    let metas = parse_frame_metas(&out)?;
    Some((out, metas))
}

pub(crate) fn read_window_frames_sync(
    bytes: &[u8],
    ranges: &[(usize, usize)],
    opts: &WindowReadOptions,
) -> WindowReadResult {
    let mut state = TrackerState::from_options(opts);
    let mut kept_reversed: Vec<Vec<u8>> = Vec::new();
    let mut idx = 0usize;

    // Sequential prefix avoids Rayon synchronization when a page fits in 1–4 frames.
    let seq_limit = ranges.len().min(SEQ_PREFIX_FRAMES);
    while idx < seq_limit {
        let (start, end) = ranges[idx];
        idx += 1;
        let Some((plain, metas)) = decode_one_range(bytes, start, end) else {
            return state.into_result("invalid", false, String::from("[]"));
        };
        let step = state.observe_frame(&metas, plain.len());
        match step {
            FrameStep::Invalid => return state.into_result("invalid", false, String::from("[]")),
            FrameStep::Exceeded => return state.into_result("exceeded", false, String::from("[]")),
            FrameStep::Satisfied => {
                kept_reversed.push(plain);
                let json = build_chronological_json_array(&kept_reversed)
                    .unwrap_or_else(|| String::from("[]"));
                return state.into_result("ok", true, json);
            }
            FrameStep::Continue => {
                kept_reversed.push(plain);
            }
        }
    }

    // Parallel chunks for wider windows while still stopping immediately in exact reverse order.
    while idx < ranges.len() {
        let chunk_end = (idx + PARALLEL_CHUNK_FRAMES).min(ranges.len());
        let chunk = &ranges[idx..chunk_end];
        idx = chunk_end;

        let decoded: Vec<Option<(Vec<u8>, Vec<ParsedLineMeta>)>> = chunk
            .par_iter()
            .map(|&(start, end)| decode_one_range(bytes, start, end))
            .collect();

        for item in decoded {
            let Some((plain, metas)) = item else {
                return state.into_result("invalid", false, String::from("[]"));
            };
            let step = state.observe_frame(&metas, plain.len());
            match step {
                FrameStep::Invalid => {
                    return state.into_result("invalid", false, String::from("[]"))
                }
                FrameStep::Exceeded => {
                    return state.into_result("exceeded", false, String::from("[]"))
                }
                FrameStep::Satisfied => {
                    kept_reversed.push(plain);
                    let json = build_chronological_json_array(&kept_reversed)
                        .unwrap_or_else(|| String::from("[]"));
                    return state.into_result("ok", true, json);
                }
                FrameStep::Continue => {
                    kept_reversed.push(plain);
                }
            }
        }
    }

    let Some(json) = build_chronological_json_array(&kept_reversed) else {
        return state.into_result("invalid", false, String::from("[]"));
    };
    state.into_result("ok", false, json)
}

/// Decompress reversed Zstandard frame ranges off the Node.js event loop, apply
/// exact `ReversePageTracker` stopping rules, and return only the required frames
/// as a single chronological JSON array string.
#[napi]
pub async fn read_window_frames_async(
    bytes: Buffer,
    ranges: Vec<FrameRangeInput>,
    options: WindowReadOptions,
) -> napi::Result<WindowReadResult> {
    let pool = pool()?;
    let owned: Vec<u8> = bytes.as_ref().to_vec();
    let parsed_ranges: Vec<(usize, usize)> = ranges
        .into_iter()
        .map(|r| (r.start as usize, r.end as usize))
        .collect();
    napi::tokio::task::spawn_blocking(move || {
        pool.install(|| read_window_frames_sync(&owned, &parsed_ranges, &options))
    })
    .await
    .map_err(|e| napi::Error::from_reason(format!("read_window_frames_async join error: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compress_zstd;

    fn make_frame(lines: &[&str]) -> Vec<u8> {
        let mut plain = String::new();
        for l in lines {
            plain.push_str(l);
            plain.push('\n');
        }
        compress_zstd(plain.as_bytes(), 1).unwrap_or_default()
    }

    #[test]
    fn stops_early_on_turn_window_and_ignores_later_corrupt_frame() {
        // Frame 0 (oldest): deliberately corrupt bytes (should never be inspected when frame 1+2 satisfy)
        let corrupt = b"not-zstd-bytes".to_vec();
        // Frame 1: turn/start + user/message
        let f1 = make_frame(&[
            r#"{"type":"turn/start","seq":4,"time":5,"data":{"turn":1}}"#,
            r#"{"type":"user/message","seq":5,"time":6,"surfaceOp":"append","data":{"role":"user","content":[]}}"#,
        ]);
        // Frame 2 (newest): assistant/message + turn/end
        let f2 = make_frame(&[
            r#"{"type":"assistant/message","seq":6,"time":7,"surfaceOp":"append","data":{"role":"assistant","content":[]}}"#,
            r#"{"type":"turn/end","seq":7,"time":8,"data":{"turn":1,"reason":{"kind":"completed"}}}"#,
        ]);

        let mut buf = Vec::new();
        let r0 = (0, corrupt.len());
        buf.extend_from_slice(&corrupt);
        let r1 = (buf.len(), buf.len() + f1.len());
        buf.extend_from_slice(&f1);
        let r2 = (buf.len(), buf.len() + f2.len());
        buf.extend_from_slice(&f2);

        let opts = WindowReadOptions {
            has_tracker: true,
            upper_end: None,
            max_messages: 50.0,
            turn_window_min_messages: Some(2.0),
            turn_window_min_turns: Some(1.0),
            floor: None,
            seen_tail_boundary: false,
            oldest_seq: None,
            count: 0.0,
            turns: 0.0,
            cut_seq: None,
            event_count: 0.0,
            decoded_bytes: 0.0,
            max_window_events: 1000.0,
            max_window_bytes: 1_000_000.0,
        };

        let res = read_window_frames_sync(&buf, &[r2, r1, r0], &opts);
        assert_eq!(res.status, "ok");
        assert!(res.satisfied);
        assert_eq!(res.oldest_seq, Some(4.0));
        assert_eq!(res.cut_seq, Some(4.0));
        assert_eq!(res.count, 2.0);
        assert_eq!(res.turns, 1.0);
        let parsed: serde_json::Value =
            serde_json::from_str(&res.events_json).unwrap_or(serde_json::Value::Null);
        let arr = parsed.as_array();
        assert_eq!(arr.map(Vec::len), Some(4));
        assert_eq!(
            arr.and_then(|a| a.first()).and_then(|e| e["seq"].as_i64()),
            Some(4)
        );
        assert_eq!(
            arr.and_then(|a| a.last()).and_then(|e| e["seq"].as_i64()),
            Some(7)
        );
    }

    #[test]
    fn skips_replacement_surface_events_and_respects_source_event_seqs() {
        let f0 = make_frame(&[
            r#"{"type":"turn/start","seq":0,"time":1,"data":{"turn":0}}"#,
            r#"{"type":"user/message","seq":1,"time":2,"surfaceOp":"append","data":{"role":"user","content":[]}}"#,
        ]);
        let f1 = make_frame(&[
            r#"{"type":"user/message","seq":2,"time":3,"surfaceOp":{"op":"replace","startSeq":1,"endSeq":1},"data":{"role":"user","content":[]}}"#,
            r#"{"type":"assistant/message","seq":3,"time":4,"surfaceOp":"append","sourceEventSeqs":[1],"data":{"role":"assistant","content":[]}}"#,
            r#"{"type":"turn/end","seq":4,"time":5,"data":{"turn":0,"reason":{"kind":"completed"}}}"#,
        ]);

        let mut buf = Vec::new();
        let r0 = (0, f0.len());
        buf.extend_from_slice(&f0);
        let r1 = (buf.len(), buf.len() + f1.len());
        buf.extend_from_slice(&f1);

        let opts = WindowReadOptions {
            has_tracker: true,
            upper_end: None,
            max_messages: 1.0,
            turn_window_min_messages: None,
            turn_window_min_turns: None,
            floor: None,
            seen_tail_boundary: false,
            oldest_seq: None,
            count: 0.0,
            turns: 0.0,
            cut_seq: None,
            event_count: 0.0,
            decoded_bytes: 0.0,
            max_window_events: 1000.0,
            max_window_bytes: 1_000_000.0,
        };

        // maxMessages=1 hits assistant/message(seq 3) which has sourceEventSeqs=[1], so cutSeq=1,
        // meaning frame 1 alone (oldestSeq=2) is NOT satisfied until frame 0 (oldestSeq=0 <= 1) is decoded!
        let res = read_window_frames_sync(&buf, &[r1, r0], &opts);
        assert_eq!(res.status, "ok");
        assert!(res.satisfied);
        assert_eq!(res.cut_seq, Some(1.0));
        assert_eq!(res.oldest_seq, Some(0.0));
        assert_eq!(res.event_count, 5.0);
    }

    #[test]
    fn reports_exceeded_when_over_byte_limit() {
        let f0 = make_frame(&[
            r#"{"type":"turn/start","seq":0,"time":1,"data":{"turn":0}}"#,
            r#"{"type":"turn/end","seq":1,"time":2,"data":{"turn":0,"reason":{"kind":"completed"}}}"#,
        ]);
        let opts = WindowReadOptions {
            has_tracker: true,
            upper_end: None,
            max_messages: 50.0,
            turn_window_min_messages: None,
            turn_window_min_turns: None,
            floor: None,
            seen_tail_boundary: false,
            oldest_seq: None,
            count: 0.0,
            turns: 0.0,
            cut_seq: None,
            event_count: 0.0,
            decoded_bytes: 0.0,
            max_window_events: 1000.0,
            max_window_bytes: 10.0,
        };
        let res = read_window_frames_sync(&f0, &[(0, f0.len())], &opts);
        assert_eq!(res.status, "exceeded");
        assert!(!res.satisfied);
    }
}
