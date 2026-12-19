//! Off-heap bounded Zstandard-compressed LRU cache and fast parallel JSONL loader.
//!
//! Keeps evicted cold Session payloads off the V8 heap as Zstandard-compressed
//! byte buffers keyed by `(sessionId, revision)`, and decodes multi-frame
//! `.jsonl.zstd` / `.jsonl` files across the bounded Rayon pool into a single
//! JSON array string so V8 parses the log in one `JSON.parse()` call.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex};

use napi_derive::napi;
use rayon::prelude::*;

use crate::{compress_zstd, decompress_frame_into, pool, scan_zstd_frame_ranges};

const CACHE_ZSTD_LEVEL: i32 = 1;

#[napi(object)]
pub struct JsonlArrayResult {
    pub header_json: String,
    pub events_json: String,
}

#[napi(object)]
pub struct CachedJsonlResult {
    pub header_json: String,
    pub events_json: String,
    pub cache_hit: bool,
}

#[napi(object)]
pub struct ColdCacheStats {
    pub entries: f64,
    pub compressed_bytes: f64,
    pub uncompressed_bytes: f64,
    pub max_bytes: f64,
    pub hits: f64,
    pub misses: f64,
    pub evictions: f64,
}

/// Decompress a `.jsonl.zstd` file in parallel across Rayon or read a plain `.jsonl` file,
/// returning `(header_line_json, "[event0,event1,...]")`.
pub(crate) fn read_jsonl_file_to_header_and_events(path: &Path) -> Option<(String, String)> {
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
        frames
            .par_iter()
            .map(|&(start, end)| {
                let mut out = Vec::new();
                decompress_frame_into(&raw[start..end], &mut out)?;
                Some(out)
            })
            .collect::<Option<Vec<Vec<u8>>>>()?
    } else {
        vec![raw]
    };

    let total_bytes: usize = chunks.iter().map(Vec::len).sum();
    let mut header_json: Option<String> = None;
    let mut events_json = String::with_capacity(total_bytes.saturating_add(2));
    events_json.push('[');
    let mut first_event = true;

    for chunk in &chunks {
        let text = std::str::from_utf8(chunk).ok()?;
        for raw_line in text.split('\n') {
            let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
            if line.is_empty() {
                continue;
            }
            if header_json.is_none() {
                header_json = Some(line.to_owned());
            } else {
                if !first_event {
                    events_json.push(',');
                }
                first_event = false;
                events_json.push_str(line);
            }
        }
    }
    events_json.push(']');
    let header = header_json?;
    Some((header, events_json))
}

/// Read and parallel-decompress a `.jsonl` or `.jsonl.zstd` session log off the
/// Node.js event loop, returning `{ headerJson, eventsJson }`.
#[napi]
pub async fn read_zstd_jsonl_array_async(path: String) -> napi::Result<Option<JsonlArrayResult>> {
    let pool = pool()?;
    napi::tokio::task::spawn_blocking(move || {
        pool.install(|| {
            read_jsonl_file_to_header_and_events(Path::new(&path)).map(
                |(header_json, events_json)| JsonlArrayResult {
                    header_json,
                    events_json,
                },
            )
        })
    })
    .await
    .map_err(|e| napi::Error::from_reason(format!("read_zstd_jsonl_array_async join error: {e}")))
}

struct CacheEntry {
    revision: String,
    header_json: Option<String>,
    compressed: Arc<Vec<u8>>,
    uncompressed_len: usize,
    order: u64,
}

struct ColdCacheInner {
    max_bytes: usize,
    total_compressed_bytes: usize,
    total_uncompressed_bytes: usize,
    next_order: u64,
    entries: HashMap<String, CacheEntry>,
    lru: BTreeMap<u64, String>,
    hits: u64,
    misses: u64,
    evictions: u64,
}

impl ColdCacheInner {
    fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            total_compressed_bytes: 0,
            total_uncompressed_bytes: 0,
            next_order: 0,
            entries: HashMap::new(),
            lru: BTreeMap::new(),
            hits: 0,
            misses: 0,
            evictions: 0,
        }
    }

    fn get_compressed(
        &mut self,
        session_id: &str,
        revision: &str,
    ) -> Option<(Option<String>, Arc<Vec<u8>>)> {
        let Some(entry) = self.entries.get_mut(session_id) else {
            self.misses = self.misses.saturating_add(1);
            return None;
        };
        if entry.revision != revision {
            self.misses = self.misses.saturating_add(1);
            return None;
        }
        let old_order = entry.order;
        self.lru.remove(&old_order);
        self.next_order = self.next_order.saturating_add(1);
        let new_order = self.next_order;
        entry.order = new_order;
        self.lru.insert(new_order, session_id.to_owned());
        self.hits = self.hits.saturating_add(1);
        Some((entry.header_json.clone(), Arc::clone(&entry.compressed)))
    }

    fn remove_existing(&mut self, session_id: &str) -> bool {
        if let Some(old) = self.entries.remove(session_id) {
            self.lru.remove(&old.order);
            self.total_compressed_bytes = self
                .total_compressed_bytes
                .saturating_sub(old.compressed.len());
            self.total_uncompressed_bytes = self
                .total_uncompressed_bytes
                .saturating_sub(old.uncompressed_len);
            true
        } else {
            false
        }
    }

    fn insert(
        &mut self,
        session_id: String,
        revision: String,
        header_json: Option<String>,
        compressed: Vec<u8>,
        uncompressed_len: usize,
    ) {
        self.remove_existing(&session_id);
        let compressed_len = compressed.len();
        if self.max_bytes == 0 || compressed_len > self.max_bytes {
            return;
        }
        while self.total_compressed_bytes.saturating_add(compressed_len) > self.max_bytes {
            let Some((&oldest_order, oldest_key)) = self.lru.iter().next() else {
                break;
            };
            let key_owned = oldest_key.clone();
            self.lru.remove(&oldest_order);
            if let Some(evicted) = self.entries.remove(&key_owned) {
                self.total_compressed_bytes = self
                    .total_compressed_bytes
                    .saturating_sub(evicted.compressed.len());
                self.total_uncompressed_bytes = self
                    .total_uncompressed_bytes
                    .saturating_sub(evicted.uncompressed_len);
                self.evictions = self.evictions.saturating_add(1);
            }
        }
        self.next_order = self.next_order.saturating_add(1);
        let order = self.next_order;
        self.total_compressed_bytes = self.total_compressed_bytes.saturating_add(compressed_len);
        self.total_uncompressed_bytes = self
            .total_uncompressed_bytes
            .saturating_add(uncompressed_len);
        self.lru.insert(order, session_id.clone());
        self.entries.insert(
            session_id,
            CacheEntry {
                revision,
                header_json,
                compressed: Arc::new(compressed),
                uncompressed_len,
                order,
            },
        );
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.lru.clear();
        self.total_compressed_bytes = 0;
        self.total_uncompressed_bytes = 0;
    }

    fn stats(&self) -> ColdCacheStats {
        ColdCacheStats {
            entries: self.entries.len() as f64,
            compressed_bytes: self.total_compressed_bytes as f64,
            uncompressed_bytes: self.total_uncompressed_bytes as f64,
            max_bytes: self.max_bytes as f64,
            hits: self.hits as f64,
            misses: self.misses as f64,
            evictions: self.evictions as f64,
        }
    }
}

/// Bounded off-heap Zstandard-compressed LRU cache keyed by `(sessionId, revision)`.
#[napi]
pub struct NativeColdCache {
    inner: Arc<Mutex<ColdCacheInner>>,
}

#[napi]
impl NativeColdCache {
    #[napi(constructor)]
    pub fn new(max_bytes: f64) -> Self {
        let cap = if max_bytes.is_finite() && max_bytes > 0.0 {
            max_bytes as usize
        } else {
            0
        };
        Self {
            inner: Arc::new(Mutex::new(ColdCacheInner::new(cap))),
        }
    }

    /// Compress and store an arbitrary UTF-8 payload off-heap under `(sessionId, revision)`.
    #[napi]
    pub async fn put_async(
        &self,
        session_id: String,
        revision: String,
        payload: String,
    ) -> napi::Result<()> {
        let inner = Arc::clone(&self.inner);
        napi::tokio::task::spawn_blocking(move || {
            let raw = payload.into_bytes();
            let uncompressed_len = raw.len();
            let Some(compressed) = compress_zstd(&raw, CACHE_ZSTD_LEVEL) else {
                return Err(napi::Error::from_reason("zstd compress failed"));
            };
            let mut guard = inner
                .lock()
                .map_err(|_| napi::Error::from_reason("cold cache lock poisoned"))?;
            guard.insert(session_id, revision, None, compressed, uncompressed_len);
            Ok(())
        })
        .await
        .map_err(|e| napi::Error::from_reason(format!("put_async join error: {e}")))?
    }

    /// Retrieve and decompress a stored UTF-8 payload for `(sessionId, revision)`.
    #[napi]
    pub async fn get_async(
        &self,
        session_id: String,
        revision: String,
    ) -> napi::Result<Option<String>> {
        let inner = Arc::clone(&self.inner);
        napi::tokio::task::spawn_blocking(move || {
            let compressed = {
                let mut guard = inner
                    .lock()
                    .map_err(|_| napi::Error::from_reason("cold cache lock poisoned"))?;
                guard.get_compressed(&session_id, &revision)
            };
            let Some((_hdr, compressed)) = compressed else {
                return Ok(None);
            };
            let mut plain = Vec::new();
            if decompress_frame_into(&compressed, &mut plain).is_none() {
                return Ok(None);
            }
            let text = String::from_utf8(plain).map_err(|e| {
                napi::Error::from_reason(format!("invalid utf8 in cold cache: {e}"))
            })?;
            Ok(Some(text))
        })
        .await
        .map_err(|e| napi::Error::from_reason(format!("get_async join error: {e}")))?
    }

    /// Return a cached `(headerJson, eventsJson)` pair or read/decompress `path` in parallel
    /// off the event loop and populate the off-heap Zstandard cache.
    #[napi]
    pub async fn get_or_load_jsonl_async(
        &self,
        session_id: String,
        revision: String,
        path: String,
    ) -> napi::Result<Option<CachedJsonlResult>> {
        let inner = Arc::clone(&self.inner);
        let pool = pool()?;
        napi::tokio::task::spawn_blocking(move || {
            let cached = {
                let mut guard = inner
                    .lock()
                    .map_err(|_| napi::Error::from_reason("cold cache lock poisoned"))?;
                guard.get_compressed(&session_id, &revision)
            };
            if let Some((Some(header_json), compressed)) = cached {
                let mut plain = Vec::new();
                if decompress_frame_into(&compressed, &mut plain).is_some() {
                    if let Ok(events_json) = String::from_utf8(plain) {
                        return Ok(Some(CachedJsonlResult {
                            header_json,
                            events_json,
                            cache_hit: true,
                        }));
                    }
                }
            }

            let loaded = pool.install(|| read_jsonl_file_to_header_and_events(Path::new(&path)));
            let Some((header_json, events_json)) = loaded else {
                return Ok(None);
            };

            let uncompressed_len = events_json.len();
            if let Some(compressed) = compress_zstd(events_json.as_bytes(), CACHE_ZSTD_LEVEL) {
                if let Ok(mut guard) = inner.lock() {
                    guard.insert(
                        session_id,
                        revision,
                        Some(header_json.clone()),
                        compressed,
                        uncompressed_len,
                    );
                }
            }

            Ok(Some(CachedJsonlResult {
                header_json,
                events_json,
                cache_hit: false,
            }))
        })
        .await
        .map_err(|e| napi::Error::from_reason(format!("get_or_load_jsonl_async join error: {e}")))?
    }

    #[napi]
    pub fn invalidate(&self, session_id: String) -> napi::Result<bool> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| napi::Error::from_reason("cold cache lock poisoned"))?;
        Ok(guard.remove_existing(&session_id))
    }

    #[napi]
    pub fn clear(&self) -> napi::Result<()> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| napi::Error::from_reason("cold cache lock poisoned"))?;
        guard.clear();
        Ok(())
    }

    #[napi]
    pub fn stats(&self) -> napi::Result<ColdCacheStats> {
        let guard = self
            .inner
            .lock()
            .map_err(|_| napi::Error::from_reason("cold cache lock poisoned"))?;
        Ok(guard.stats())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lru_eviction_and_revision_invalidation() {
        let mut cache = ColdCacheInner::new(100);
        let p1 = compress_zstd(&b"a".repeat(200), 1).unwrap_or_default();
        let p2 = compress_zstd(&b"b".repeat(200), 1).unwrap_or_default();
        assert!(p1.len() < 40);

        cache.insert("s1".into(), "r1".into(), None, p1, 200);
        cache.insert("s2".into(), "r1".into(), None, p2, 200);
        assert!(cache.get_compressed("s1", "r1").is_some());
        // Revision mismatch misses
        assert!(cache.get_compressed("s1", "r2").is_none());

        // Inserting an 80-byte entry exceeds 100 bytes and evicts LRU key (`s2`) while keeping `s1`.
        let big = vec![42u8; 80];
        cache.insert("s3".into(), "r1".into(), None, big, 80);
        assert!(cache.evictions >= 1);
        assert!(cache.total_compressed_bytes <= 100);
        assert!(!cache.entries.contains_key("s2"));
        assert!(cache.entries.contains_key("s1"));
        assert!(cache.entries.contains_key("s3"));
    }
}
