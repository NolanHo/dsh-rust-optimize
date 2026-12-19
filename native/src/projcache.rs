//! Lazy, on-demand Zstandard-compressed SQLite + bounded off-heap LRU cache
//! for DeepSeek Harness `session_projcache` per-record documents.
//!
//! Eliminates upstream `loadAll()` startup scans of 10k+ JSON files while
//! keeping 100% file-format compatibility with
//! `<storageRoot>/session_projcache/sessions/<sessionId>.json` (`v3`..`v7`).

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use napi_derive::napi;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value as JsonValue;

use crate::{compress_zstd, decompress_frame_into, mtime_ms};

const PROJCACHE_ZSTD_LEVEL: i32 = 1;
const ACCEPTED_DOC_VERSIONS: &[u32] = &[3, 4, 5, 6, 7];
const SQLITE_ONLY_FILE_SIZE: i64 = -1;
const SQLITE_ONLY_MTIME_MS: f64 = -1.0;
const MTIME_EPSILON_MS: f64 = 1e-6;

static TEMP_FILE_COUNTER: AtomicU64 = AtomicU64::new(1);

#[napi(object)]
pub struct NativeProjCacheRecord {
    pub doc_version: u32,
    pub identity_json: String,
    pub rows_json: String,
}

#[napi(object)]
pub struct NativeProjCacheStats {
    pub off_heap_entries: f64,
    pub off_heap_bytes: f64,
    pub sqlite_entries: f64,
    pub hits: f64,
    pub misses: f64,
    pub disk_reads: f64,
}

/// Match `dsh-storage-json` per-record key validation (`^[a-zA-Z0-9_-]+$`).
#[inline]
fn is_safe_session_id(session_id: &str) -> bool {
    !session_id.is_empty()
        && session_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

#[inline]
fn stamp_matches(cached_size: i64, cached_mtime: f64, file_size: i64, file_mtime: f64) -> bool {
    cached_size == file_size && (cached_mtime - file_mtime).abs() < MTIME_EPSILON_MS
}

#[inline]
fn is_sqlite_only_stamp(file_size: i64, file_mtime: f64) -> bool {
    file_size == SQLITE_ONLY_FILE_SIZE && file_mtime < 0.0
}

fn ensure_dir_private(dir: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)
    }
    #[cfg(not(unix))]
    {
        fs::create_dir_all(dir)
    }
}

fn fsync_dir_best_effort(dir: &Path) {
    #[cfg(unix)]
    {
        if let Ok(handle) = fs::File::open(dir) {
            let _ = handle.sync_all();
        }
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
    }
}

fn open_projcache_db(cache_db_path: &str) -> std::result::Result<Connection, String> {
    let conn = if cache_db_path == ":memory:" {
        Connection::open_in_memory().map_err(|e| e.to_string())?
    } else {
        let p = Path::new(cache_db_path);
        if let Some(parent) = p.parent() {
            if !parent.as_os_str().is_empty() {
                ensure_dir_private(parent).map_err(|e| e.to_string())?;
            }
        }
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
                Err(err) if err.kind() == ErrorKind::AlreadyExists => {}
                Err(err) => return Err(err.to_string()),
            }
        }
        Connection::open(p).map_err(|e| e.to_string())?
    };

    conn.busy_timeout(Duration::from_millis(5000))
        .map_err(|e| e.to_string())?;
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = NORMAL;
         PRAGMA busy_timeout = 5000;
         CREATE TABLE IF NOT EXISTS projcache (
           session_id TEXT PRIMARY KEY,
           file_size INTEGER NOT NULL,
           file_mtime_ms REAL NOT NULL,
           doc_version INTEGER NOT NULL,
           identity_json TEXT NOT NULL,
           rows_zstd BLOB NOT NULL
         ) STRICT;",
    )
    .map_err(|e| e.to_string())?;
    Ok(conn)
}

/// Atomically write `<sessions_dir>/<session_id>.json` with upstream compact single-line
/// format `{"version":<v>,"record":{"identity":...,"rows":...}}\n` and return its
/// post-rename `(file_size, file_mtime_ms)`.
fn write_mirrored_json_atomic(
    sessions_dir: &Path,
    session_id: &str,
    doc_version: u32,
    identity_json: &str,
    rows_json: &str,
) -> std::result::Result<(i64, f64), String> {
    ensure_dir_private(sessions_dir).map_err(|e| e.to_string())?;

    let payload = format!(
        "{{\"version\":{doc_version},\"record\":{{\"identity\":{identity_json},\"rows\":{rows_json}}}}}\n"
    );
    let target_path = sessions_dir.join(format!("{session_id}.json"));
    let seq = TEMP_FILE_COUNTER.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let tmp_path = sessions_dir.join(format!(".projcache.{pid}.{seq}.tmp"));

    let write_res: std::io::Result<()> = (|| {
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut file = opts.open(&tmp_path)?;
        file.write_all(payload.as_bytes())?;
        file.sync_all()?;
        drop(file);
        fs::rename(&tmp_path, &target_path)?;
        fsync_dir_best_effort(sessions_dir);
        Ok(())
    })();

    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(err.to_string());
    }

    let meta = fs::metadata(&target_path).map_err(|e| e.to_string())?;
    let file_size = i64::try_from(meta.len()).unwrap_or(i64::MAX);
    let file_mtime_ms = mtime_ms(&meta).unwrap_or(0.0);
    Ok((file_size, file_mtime_ms))
}

/// Parse an on-disk `dsh-storage-json` per-record projection cache document (`v3`..`v7`).
fn parse_disk_record(raw: &[u8]) -> Option<(u32, String, String)> {
    let doc: JsonValue = serde_json::from_slice(raw).ok()?;
    let obj = doc.as_object()?;
    let version_u64 = obj.get("version")?.as_u64()?;
    let doc_version = u32::try_from(version_u64).ok()?;
    if !ACCEPTED_DOC_VERSIONS.contains(&doc_version) {
        return None;
    }
    let record = obj.get("record")?.as_object()?;
    let identity = record.get("identity")?;
    let rows = record.get("rows")?;
    if !identity.is_object() || !rows.is_object() {
        return None;
    }
    let identity_json = serde_json::to_string(identity).ok()?;
    let rows_json = serde_json::to_string(rows).ok()?;
    Some((doc_version, identity_json, rows_json))
}

fn decompress_rows_json(rows_zstd: &[u8]) -> Option<String> {
    let mut plain = Vec::new();
    decompress_frame_into(rows_zstd, &mut plain)?;
    String::from_utf8(plain).ok()
}

struct StoredRecord {
    file_size: i64,
    file_mtime_ms: f64,
    doc_version: u32,
    identity_json: String,
    rows_zstd: Vec<u8>,
}

struct LruEntry {
    file_size: i64,
    file_mtime_ms: f64,
    doc_version: u32,
    identity_json: String,
    rows_zstd: Vec<u8>,
    byte_size: usize,
    order: u64,
}

struct OffHeapLru {
    max_bytes: usize,
    total_bytes: usize,
    next_order: u64,
    entries: HashMap<String, LruEntry>,
    order_map: BTreeMap<u64, String>,
}

impl OffHeapLru {
    fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            total_bytes: 0,
            next_order: 0,
            entries: HashMap::new(),
            order_map: BTreeMap::new(),
        }
    }

    fn touch_and_get(&mut self, session_id: &str) -> Option<StoredRecord> {
        let entry = self.entries.get_mut(session_id)?;
        let old_order = entry.order;
        self.order_map.remove(&old_order);
        self.next_order = self.next_order.saturating_add(1);
        let new_order = self.next_order;
        entry.order = new_order;
        self.order_map.insert(new_order, session_id.to_owned());
        Some(StoredRecord {
            file_size: entry.file_size,
            file_mtime_ms: entry.file_mtime_ms,
            doc_version: entry.doc_version,
            identity_json: entry.identity_json.clone(),
            rows_zstd: entry.rows_zstd.clone(),
        })
    }

    fn remove(&mut self, session_id: &str) {
        if let Some(old) = self.entries.remove(session_id) {
            self.order_map.remove(&old.order);
            self.total_bytes = self.total_bytes.saturating_sub(old.byte_size);
        }
    }

    fn insert(
        &mut self,
        session_id: String,
        file_size: i64,
        file_mtime_ms: f64,
        doc_version: u32,
        identity_json: String,
        rows_zstd: Vec<u8>,
    ) {
        self.remove(&session_id);
        let byte_size = session_id
            .len()
            .saturating_add(identity_json.len())
            .saturating_add(rows_zstd.len());
        if self.max_bytes == 0 || byte_size > self.max_bytes {
            return;
        }
        while self.total_bytes.saturating_add(byte_size) > self.max_bytes {
            let Some((&oldest_order, oldest_key)) = self.order_map.iter().next() else {
                break;
            };
            let key_owned = oldest_key.clone();
            self.order_map.remove(&oldest_order);
            if let Some(evicted) = self.entries.remove(&key_owned) {
                self.total_bytes = self.total_bytes.saturating_sub(evicted.byte_size);
            }
        }
        self.next_order = self.next_order.saturating_add(1);
        let order = self.next_order;
        self.total_bytes = self.total_bytes.saturating_add(byte_size);
        self.order_map.insert(order, session_id.clone());
        self.entries.insert(
            session_id,
            LruEntry {
                file_size,
                file_mtime_ms,
                doc_version,
                identity_json,
                rows_zstd,
                byte_size,
                order,
            },
        );
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.order_map.clear();
        self.total_bytes = 0;
    }
}

struct ProjCacheInner {
    conn: Option<Connection>,
    lru: OffHeapLru,
    hits: u64,
    misses: u64,
    disk_reads: u64,
}

impl ProjCacheInner {
    fn require_conn(&self) -> std::result::Result<&Connection, String> {
        self.conn
            .as_ref()
            .ok_or_else(|| String::from("projcache store is closed"))
    }

    fn delete_sqlite_row(&self, session_id: &str) {
        if let Some(ref conn) = self.conn {
            let _ = conn.execute("DELETE FROM projcache WHERE session_id = ?", [session_id]);
        }
    }

    fn upsert_record(
        &mut self,
        session_id: &str,
        file_size: i64,
        file_mtime_ms: f64,
        doc_version: u32,
        identity_json: &str,
        rows_zstd: Vec<u8>,
    ) -> std::result::Result<(), String> {
        let conn = self.require_conn()?;
        conn.execute(
            "INSERT OR REPLACE INTO projcache
               (session_id, file_size, file_mtime_ms, doc_version, identity_json, rows_zstd)
             VALUES (?, ?, ?, ?, ?, ?)",
            params![
                session_id,
                file_size,
                file_mtime_ms,
                i64::from(doc_version),
                identity_json,
                rows_zstd.as_slice(),
            ],
        )
        .map_err(|e| format!("projcache sqlite upsert failed: {e}"))?;

        self.lru.insert(
            session_id.to_owned(),
            file_size,
            file_mtime_ms,
            doc_version,
            identity_json.to_owned(),
            rows_zstd,
        );
        Ok(())
    }

    fn lookup_sqlite(&self, session_id: &str) -> std::result::Result<Option<StoredRecord>, String> {
        let conn = self.require_conn()?;
        let row = conn
            .query_row(
                "SELECT file_size, file_mtime_ms, doc_version, identity_json, rows_zstd
                 FROM projcache WHERE session_id = ?",
                [session_id],
                |r| {
                    let size: i64 = r.get(0)?;
                    let mtime: f64 = r.get(1)?;
                    let ver: i64 = r.get(2)?;
                    let identity: String = r.get(3)?;
                    let zstd_blob: Vec<u8> = r.get(4)?;
                    Ok(StoredRecord {
                        file_size: size,
                        file_mtime_ms: mtime,
                        doc_version: u32::try_from(ver).unwrap_or(0),
                        identity_json: identity,
                        rows_zstd: zstd_blob,
                    })
                },
            )
            .optional()
            .map_err(|e| format!("projcache sqlite lookup failed: {e}"))?;
        Ok(row)
    }
}

/// Pure-Rust core behind [`NativeProjCacheStore`] so unit tests link without N-API host symbols.
struct ProjCacheCore {
    sessions_dir: PathBuf,
    inner: Arc<Mutex<ProjCacheInner>>,
}

impl ProjCacheCore {
    fn open(
        sessions_dir: String,
        cache_db_path: String,
        off_heap_max_bytes: f64,
    ) -> std::result::Result<Self, String> {
        let conn = open_projcache_db(&cache_db_path)?;
        let cap = if off_heap_max_bytes.is_finite() && off_heap_max_bytes > 0.0 {
            off_heap_max_bytes as usize
        } else {
            0
        };
        Ok(Self {
            sessions_dir: PathBuf::from(sessions_dir),
            inner: Arc::new(Mutex::new(ProjCacheInner {
                conn: Some(conn),
                lru: OffHeapLru::new(cap),
                hits: 0,
                misses: 0,
                disk_reads: 0,
            })),
        })
    }

    fn get_record(
        &self,
        session_id: String,
    ) -> std::result::Result<Option<NativeProjCacheRecord>, String> {
        if !is_safe_session_id(&session_id) {
            return Ok(None);
        }

        let file_path = self.sessions_dir.join(format!("{session_id}.json"));
        let disk_stamp: Option<(i64, f64)> = match fs::metadata(&file_path) {
            Ok(meta) => {
                if !meta.is_file() {
                    let mut guard = self
                        .inner
                        .lock()
                        .map_err(|_| String::from("projcache lock poisoned"))?;
                    let _ = guard.require_conn()?;
                    guard.misses = guard.misses.saturating_add(1);
                    return Ok(None);
                }
                let size = i64::try_from(meta.len()).unwrap_or(i64::MAX);
                let mtime = mtime_ms(&meta).unwrap_or(0.0);
                Some((size, mtime))
            }
            Err(err) if err.kind() == ErrorKind::NotFound => None,
            Err(_) => {
                let mut guard = self
                    .inner
                    .lock()
                    .map_err(|_| String::from("projcache lock poisoned"))?;
                let _ = guard.require_conn()?;
                guard.misses = guard.misses.saturating_add(1);
                return Ok(None);
            }
        };

        // 1. Check off-heap Rust LRU and SQLite under lock.
        {
            let mut guard = self
                .inner
                .lock()
                .map_err(|_| String::from("projcache lock poisoned"))?;
            let _ = guard.require_conn()?;

            match disk_stamp {
                Some((file_size, file_mtime_ms)) => {
                    if let Some(cached) = guard.lru.touch_and_get(&session_id) {
                        if stamp_matches(
                            cached.file_size,
                            cached.file_mtime_ms,
                            file_size,
                            file_mtime_ms,
                        ) {
                            if let Some(rows_json) = decompress_rows_json(&cached.rows_zstd) {
                                guard.hits = guard.hits.saturating_add(1);
                                return Ok(Some(NativeProjCacheRecord {
                                    doc_version: cached.doc_version,
                                    identity_json: cached.identity_json,
                                    rows_json,
                                }));
                            }
                        }
                    }

                    if let Some(stored) = guard.lookup_sqlite(&session_id)? {
                        if stamp_matches(
                            stored.file_size,
                            stored.file_mtime_ms,
                            file_size,
                            file_mtime_ms,
                        ) {
                            if let Some(rows_json) = decompress_rows_json(&stored.rows_zstd) {
                                guard.lru.insert(
                                    session_id,
                                    stored.file_size,
                                    stored.file_mtime_ms,
                                    stored.doc_version,
                                    stored.identity_json.clone(),
                                    stored.rows_zstd,
                                );
                                guard.hits = guard.hits.saturating_add(1);
                                return Ok(Some(NativeProjCacheRecord {
                                    doc_version: stored.doc_version,
                                    identity_json: stored.identity_json,
                                    rows_json,
                                }));
                            }
                        }
                    }
                }
                None => {
                    // File is absent on disk. Serve SQLite-only entries (mirror_json_file == false),
                    // or purge stale mirrored entries whose backing file was deleted.
                    if let Some(cached) = guard.lru.touch_and_get(&session_id) {
                        if is_sqlite_only_stamp(cached.file_size, cached.file_mtime_ms) {
                            if let Some(rows_json) = decompress_rows_json(&cached.rows_zstd) {
                                guard.hits = guard.hits.saturating_add(1);
                                return Ok(Some(NativeProjCacheRecord {
                                    doc_version: cached.doc_version,
                                    identity_json: cached.identity_json,
                                    rows_json,
                                }));
                            }
                        }
                    }

                    if let Some(stored) = guard.lookup_sqlite(&session_id)? {
                        if is_sqlite_only_stamp(stored.file_size, stored.file_mtime_ms) {
                            if let Some(rows_json) = decompress_rows_json(&stored.rows_zstd) {
                                guard.lru.insert(
                                    session_id,
                                    stored.file_size,
                                    stored.file_mtime_ms,
                                    stored.doc_version,
                                    stored.identity_json.clone(),
                                    stored.rows_zstd,
                                );
                                guard.hits = guard.hits.saturating_add(1);
                                return Ok(Some(NativeProjCacheRecord {
                                    doc_version: stored.doc_version,
                                    identity_json: stored.identity_json,
                                    rows_json,
                                }));
                            }
                        } else {
                            guard.lru.remove(&session_id);
                            guard.delete_sqlite_row(&session_id);
                        }
                    } else {
                        guard.lru.remove(&session_id);
                    }

                    guard.misses = guard.misses.saturating_add(1);
                    return Ok(None);
                }
            }
        }

        // 2. Cache miss on existing file: read & parse from disk outside the lock.
        let Some((file_size, file_mtime_ms)) = disk_stamp else {
            return Ok(None);
        };
        let raw_opt = fs::read(&file_path).ok();
        let parsed = raw_opt.as_deref().and_then(parse_disk_record);

        let mut guard = self
            .inner
            .lock()
            .map_err(|_| String::from("projcache lock poisoned"))?;
        let _ = guard.require_conn()?;
        guard.disk_reads = guard.disk_reads.saturating_add(1);
        guard.misses = guard.misses.saturating_add(1);

        let Some((doc_version, identity_json, rows_json)) = parsed else {
            guard.lru.remove(&session_id);
            guard.delete_sqlite_row(&session_id);
            return Ok(None);
        };

        if let Some(rows_zstd) = compress_zstd(rows_json.as_bytes(), PROJCACHE_ZSTD_LEVEL) {
            let _ = guard.upsert_record(
                &session_id,
                file_size,
                file_mtime_ms,
                doc_version,
                &identity_json,
                rows_zstd,
            );
        }

        Ok(Some(NativeProjCacheRecord {
            doc_version,
            identity_json,
            rows_json,
        }))
    }

    fn put_record(
        &self,
        session_id: String,
        doc_version: u32,
        identity_json: String,
        rows_json: String,
        mirror_json_file: bool,
    ) -> std::result::Result<(), String> {
        put_record_core(
            &self.sessions_dir,
            &self.inner,
            session_id,
            doc_version,
            identity_json,
            rows_json,
            mirror_json_file,
        )
    }

    fn stats(&self) -> std::result::Result<NativeProjCacheStats, String> {
        let guard = self
            .inner
            .lock()
            .map_err(|_| String::from("projcache lock poisoned"))?;
        let sqlite_entries: i64 = match guard.conn {
            Some(ref conn) => conn
                .query_row("SELECT COUNT(*) FROM projcache", [], |r| r.get(0))
                .unwrap_or(0),
            None => 0,
        };
        Ok(NativeProjCacheStats {
            off_heap_entries: guard.lru.entries.len() as f64,
            off_heap_bytes: guard.lru.total_bytes as f64,
            sqlite_entries: sqlite_entries as f64,
            hits: guard.hits as f64,
            misses: guard.misses as f64,
            disk_reads: guard.disk_reads as f64,
        })
    }

    fn close(&self) -> std::result::Result<(), String> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| String::from("projcache lock poisoned"))?;
        guard.lru.clear();
        guard.conn.take();
        Ok(())
    }
}

/// Lazy, on-demand Zstd-compressed SQLite + bounded off-heap LRU store for DSH
/// `session_projcache` per-record checkpoints.
#[napi]
pub struct NativeProjCacheStore {
    core: ProjCacheCore,
}

#[napi]
impl NativeProjCacheStore {
    #[napi(constructor)]
    pub fn new(
        sessions_dir: String,
        cache_db_path: String,
        off_heap_max_bytes: f64,
    ) -> napi::Result<Self> {
        let core = ProjCacheCore::open(sessions_dir, cache_db_path, off_heap_max_bytes)
            .map_err(napi::Error::from_reason)?;
        Ok(Self { core })
    }

    /// Synchronously look up one session's projection checkpoint record by
    /// checking off-heap LRU -> SQLite -> lazy disk read of `<sessions_dir>/<id>.json`.
    #[napi]
    pub fn get_record_sync(
        &self,
        session_id: String,
    ) -> napi::Result<Option<NativeProjCacheRecord>> {
        self.core
            .get_record(session_id)
            .map_err(napi::Error::from_reason)
    }

    /// Synchronously persist a checkpoint record to SQLite, off-heap LRU, and
    /// optionally atomically mirror `<sessions_dir>/<session_id>.json`.
    #[napi]
    pub fn put_record_sync(
        &self,
        session_id: String,
        doc_version: u32,
        identity_json: String,
        rows_json: String,
        mirror_json_file: bool,
    ) -> napi::Result<()> {
        self.core
            .put_record(
                session_id,
                doc_version,
                identity_json,
                rows_json,
                mirror_json_file,
            )
            .map_err(napi::Error::from_reason)
    }

    /// Asynchronously persist a checkpoint record off the Node.js event loop.
    #[napi]
    pub async fn put_record_async(
        &self,
        session_id: String,
        doc_version: u32,
        identity_json: String,
        rows_json: String,
        mirror_json_file: bool,
    ) -> napi::Result<()> {
        let sessions_dir = self.core.sessions_dir.clone();
        let inner = Arc::clone(&self.core.inner);
        napi::tokio::task::spawn_blocking(move || {
            put_record_core(
                &sessions_dir,
                &inner,
                session_id,
                doc_version,
                identity_json,
                rows_json,
                mirror_json_file,
            )
            .map_err(napi::Error::from_reason)
        })
        .await
        .map_err(|e| napi::Error::from_reason(format!("put_record_async join error: {e}")))?
    }

    /// Return current off-heap LRU, SQLite row count, hit/miss, and disk-read counters.
    #[napi]
    pub fn stats(&self) -> napi::Result<NativeProjCacheStats> {
        self.core.stats().map_err(napi::Error::from_reason)
    }

    /// Close the SQLite handle and clear the off-heap LRU cleanly on plugin dispose.
    #[napi]
    pub fn close(&self) -> napi::Result<()> {
        self.core.close().map_err(napi::Error::from_reason)
    }
}

fn put_record_core(
    sessions_dir: &Path,
    inner: &Arc<Mutex<ProjCacheInner>>,
    session_id: String,
    doc_version: u32,
    identity_json: String,
    rows_json: String,
    mirror_json_file: bool,
) -> std::result::Result<(), String> {
    if !is_safe_session_id(&session_id) {
        return Err(format!(
            "projcache session_id '{session_id}' is not path-safe"
        ));
    }
    if !ACCEPTED_DOC_VERSIONS.contains(&doc_version) {
        return Err(format!("projcache unsupported doc_version: {doc_version}"));
    }

    // Fail fast if already closed before touching the filesystem.
    {
        let guard = inner
            .lock()
            .map_err(|_| String::from("projcache lock poisoned"))?;
        let _ = guard.require_conn()?;
    }

    let rows_zstd = compress_zstd(rows_json.as_bytes(), PROJCACHE_ZSTD_LEVEL)
        .ok_or_else(|| String::from("projcache zstd compression failed"))?;

    let (file_size, file_mtime_ms) = if mirror_json_file {
        write_mirrored_json_atomic(
            sessions_dir,
            &session_id,
            doc_version,
            &identity_json,
            &rows_json,
        )
        .map_err(|e| format!("projcache mirror write failed: {e}"))?
    } else {
        (SQLITE_ONLY_FILE_SIZE, SQLITE_ONLY_MTIME_MS)
    };

    let mut guard = inner
        .lock()
        .map_err(|_| String::from("projcache lock poisoned"))?;
    guard.upsert_record(
        &session_id,
        file_size,
        file_mtime_ms,
        doc_version,
        &identity_json,
        rows_zstd,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_test_dir(tag: &str) -> PathBuf {
        let seq = TEMP_FILE_COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "dsh-ropt-projcache-{tag}-{}-{seq}",
            std::process::id()
        ));
        let _ = fs::create_dir_all(&dir);
        dir
    }

    #[test]
    fn validates_path_safe_session_ids() {
        assert!(is_safe_session_id("session-abc_123"));
        assert!(!is_safe_session_id(""));
        assert!(!is_safe_session_id("../escape"));
        assert!(!is_safe_session_id("a/b"));
        assert!(!is_safe_session_id("a\\b"));
        assert!(!is_safe_session_id("bad\0id"));
        assert!(!is_safe_session_id("with space"));
    }

    #[test]
    fn lazy_reads_caches_and_invalidates_on_disk_modification() {
        let root = temp_test_dir("lazy");
        let sessions_dir = root.join("sessions");
        let db_path = root.join("cache.sqlite");
        let _ = fs::create_dir_all(&sessions_dir);

        let file_path = sessions_dir.join("sess-1.json");
        let doc_v5 = r#"{"version":5,"record":{"identity":{"formatVersion":3,"createdAt":100,"isSeeded":false,"inheritedEventCount":0},"rows":{"title":{"ver":1,"seq":5,"val":"hello"}}}}"#;
        let _ = fs::write(&file_path, doc_v5);

        let store = ProjCacheCore::open(
            sessions_dir.to_string_lossy().into_owned(),
            db_path.to_string_lossy().into_owned(),
            1024.0 * 1024.0,
        )
        .unwrap_or_else(|e| panic!("open failed: {e}"));

        // First read: disk read + cache miss
        let rec1 = store
            .get_record("sess-1".into())
            .unwrap_or_else(|e| panic!("get1 failed: {e}"));
        assert!(rec1.is_some());
        if let Some(r) = rec1 {
            assert_eq!(r.doc_version, 5);
            assert!(r.rows_json.contains("\"hello\""));
        }
        let s1 = store.stats().unwrap_or_else(|e| panic!("stats1: {e}"));
        assert_eq!(s1.disk_reads, 1.0);
        assert_eq!(s1.misses, 1.0);
        assert_eq!(s1.hits, 0.0);
        assert_eq!(s1.off_heap_entries, 1.0);
        assert_eq!(s1.sqlite_entries, 1.0);

        // Second read: off-heap LRU hit (0 new disk reads)
        let rec2 = store
            .get_record("sess-1".into())
            .unwrap_or_else(|e| panic!("get2 failed: {e}"));
        assert!(rec2.is_some());
        let s2 = store.stats().unwrap_or_else(|e| panic!("stats2: {e}"));
        assert_eq!(s2.disk_reads, 1.0);
        assert_eq!(s2.hits, 1.0);

        // Reopen store with empty LRU -> SQLite hit (0 new disk reads!)
        let _ = store.close();
        let store2 = ProjCacheCore::open(
            sessions_dir.to_string_lossy().into_owned(),
            db_path.to_string_lossy().into_owned(),
            1024.0 * 1024.0,
        )
        .unwrap_or_else(|e| panic!("open2 failed: {e}"));
        let rec3 = store2
            .get_record("sess-1".into())
            .unwrap_or_else(|e| panic!("get3 failed: {e}"));
        assert!(rec3.is_some());
        let s3 = store2.stats().unwrap_or_else(|e| panic!("stats3: {e}"));
        assert_eq!(s3.disk_reads, 0.0);
        assert_eq!(s3.hits, 1.0);

        // External file modification changes size -> cache invalidated & refreshed!
        let doc_v7 = r#"{"version":7,"record":{"identity":{"formatVersion":4,"createdAt":100,"isSeeded":false,"inheritedEventCount":0},"rows":{"title":{"ver":1,"seq":9,"val":"updated-title-longer"}}}}"#;
        let _ = fs::write(&file_path, doc_v7);
        let rec4 = store2
            .get_record("sess-1".into())
            .unwrap_or_else(|e| panic!("get4 failed: {e}"));
        assert!(rec4.is_some());
        if let Some(r) = rec4 {
            assert_eq!(r.doc_version, 7);
            assert!(r.rows_json.contains("updated-title-longer"));
        }
        let s4 = store2.stats().unwrap_or_else(|e| panic!("stats4: {e}"));
        assert_eq!(s4.disk_reads, 1.0);

        // External file deletion -> purges stale entry & returns None
        let _ = fs::remove_file(&file_path);
        let rec5 = store2
            .get_record("sess-1".into())
            .unwrap_or_else(|e| panic!("get5 failed: {e}"));
        assert!(rec5.is_none());
        let s5 = store2.stats().unwrap_or_else(|e| panic!("stats5: {e}"));
        assert_eq!(s5.sqlite_entries, 0.0);
        assert_eq!(s5.off_heap_entries, 0.0);

        let _ = store2.close();
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn mirrors_atomic_json_and_handles_sqlite_only_mode() {
        let root = temp_test_dir("put");
        let sessions_dir = root.join("sessions");
        let store = ProjCacheCore::open(
            sessions_dir.to_string_lossy().into_owned(),
            ":memory:".into(),
            64.0 * 1024.0,
        )
        .unwrap_or_else(|e| panic!("open failed: {e}"));

        // Mirror mode
        store
            .put_record(
                "mirrored-1".into(),
                7,
                r#"{"formatVersion":4,"createdAt":42,"isSeeded":false,"inheritedEventCount":0}"#
                    .into(),
                r#"{"title":{"ver":1,"seq":2,"val":"mirrored"}}"#.into(),
                true,
            )
            .unwrap_or_else(|e| panic!("put mirror failed: {e}"));

        let on_disk = fs::read_to_string(sessions_dir.join("mirrored-1.json"))
            .unwrap_or_else(|e| panic!("read mirrored file: {e}"));
        assert!(on_disk.ends_with('\n'));
        let parsed: JsonValue =
            serde_json::from_str(&on_disk).unwrap_or_else(|e| panic!("parse json: {e}"));
        assert_eq!(parsed["version"], 7);
        assert_eq!(parsed["record"]["rows"]["title"]["val"], "mirrored");

        // SQLite-only mode (no JSON file written)
        store
            .put_record(
                "mem-only".into(),
                7,
                r#"{"formatVersion":4,"createdAt":99,"isSeeded":false,"inheritedEventCount":0}"#
                    .into(),
                r#"{"title":{"ver":1,"seq":3,"val":"sqlite-only"}}"#.into(),
                false,
            )
            .unwrap_or_else(|e| panic!("put sqlite-only failed: {e}"));
        assert!(!sessions_dir.join("mem-only.json").exists());
        let fetched = store
            .get_record("mem-only".into())
            .unwrap_or_else(|e| panic!("get sqlite-only failed: {e}"));
        assert!(fetched.is_some());
        if let Some(r) = fetched {
            assert!(r.rows_json.contains("sqlite-only"));
        }

        let _ = store.close();
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn ignores_corrupt_and_unsupported_version_files() {
        let root = temp_test_dir("corrupt");
        let sessions_dir = root.join("sessions");
        let _ = fs::create_dir_all(&sessions_dir);
        let _ = fs::write(sessions_dir.join("bad-json.json"), b"{not json");
        let _ = fs::write(
            sessions_dir.join("bad-ver.json"),
            br#"{"version":2,"record":{"identity":{"createdAt":1},"rows":{}}}"#,
        );

        let store = ProjCacheCore::open(
            sessions_dir.to_string_lossy().into_owned(),
            ":memory:".into(),
            64.0 * 1024.0,
        )
        .unwrap_or_else(|e| panic!("open failed: {e}"));

        assert!(store
            .get_record("bad-json".into())
            .unwrap_or_else(|e| panic!("{e}"))
            .is_none());
        assert!(store
            .get_record("bad-ver".into())
            .unwrap_or_else(|e| panic!("{e}"))
            .is_none());
        assert!(store
            .get_record("../escape".into())
            .unwrap_or_else(|e| panic!("{e}"))
            .is_none());

        let _ = store.close();
        let _ = fs::remove_dir_all(&root);
    }
}
