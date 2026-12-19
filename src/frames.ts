// Derived Zstandard frame spans for one session log.
//
// Cold Sessions are not written while they are cold, so the span table is
// built once and incrementally extended when new frames are appended. It stores
// offsets and seq ranges only: event bodies stay in the log.
import { mkdirSync } from "node:fs";
import { open } from "node:fs/promises";
import { dirname } from "node:path";
import { DatabaseSync } from "node:sqlite";
import type { SessionId } from "@deepseek-ai/dsh-session";
import {
  createZstdFrameDecoder,
  scanZstdFrames,
} from "@deepseek-ai/dsh-session-persistence-jsonl/src/zstd.ts";
import {
  nativeScanZstdFrameSpans,
  type NativeSessionIndexStoreHandle,
} from "./native.ts";
import { acquireNativeIndex, releaseNativeIndex } from "./store.ts";

/** One addressable event frame. */
export interface FrameRow {
  readonly start: number;
  readonly end: number;
  readonly firstSeq: number;
  readonly lastSeq: number;
}

const ZSTD_MAGIC = 0xfd2fb528;
const YIELD_BUDGET_MS = 32;
const MAX_CACHED_SESSIONS = 8;

const DDL = [
  `CREATE TABLE IF NOT EXISTS frames (
     session_id TEXT NOT NULL,
     generation INTEGER NOT NULL,
     start INTEGER NOT NULL,
     end INTEGER NOT NULL,
     first_seq INTEGER NOT NULL,
     last_seq INTEGER NOT NULL,
     PRIMARY KEY (session_id, generation, start)
   ) STRICT`,
  `CREATE TABLE IF NOT EXISTS frame_meta (
     session_id TEXT PRIMARY KEY,
     generation INTEGER NOT NULL,
     size INTEGER NOT NULL,
     mtime REAL NOT NULL,
     first_seq INTEGER NOT NULL,
     last_seq INTEGER NOT NULL
   ) STRICT`,
];

const STATES = new Map<string, State>();

interface CachedSpans {
  readonly size: number;
  readonly mtime: number;
  readonly rows: readonly FrameRow[];
}

interface InflightExtend {
  readonly size: number;
  readonly mtime: number;
  readonly promise: Promise<readonly FrameRow[] | undefined>;
  readonly controller: AbortController;
  waiters: number;
  settled: boolean;
}

interface State {
  db?: DatabaseSync;
  nativeStore?: NativeSessionIndexStoreHandle;
  nativeAttempted: boolean;
  refs: number;
  inflight: Set<string>;
  inflightExtends: Map<string, InflightExtend>;
  cache: Map<string, CachedSpans>;
}

interface FrameMetaRow {
  generation: number;
  size: number;
  mtime: number;
  first_seq: number;
  last_seq: number;
}

function stateFor(indexPath: string): State {
  let state = STATES.get(indexPath);
  if (state === undefined) {
    state = {
      nativeAttempted: false,
      refs: 0,
      inflight: new Set(),
      inflightExtends: new Map(),
      cache: new Map(),
    };
    STATES.set(indexPath, state);
  }
  return state;
}

/** @returns whether `indexPath` currently has an open or retained frame-index bucket. */
export function hasOpenFrameIndex(indexPath: string): boolean {
  return STATES.has(indexPath);
}

/**
 * @param indexPath - SQLite index path.
 * @returns which storage backend is active for `indexPath` (`"native"`, `"sqlite"`, or `"none"`).
 */
export function getFrameIndexBackend(indexPath: string): "native" | "sqlite" | "none" {
  const state = STATES.get(indexPath);
  if (state === undefined) return "none";
  if (state.nativeStore !== undefined) return "native";
  if (state.db !== undefined) return "sqlite";
  return "none";
}

function openNativeStore(
  indexPath: string,
  state: State,
): NativeSessionIndexStoreHandle | undefined {
  if (state.nativeStore !== undefined) return state.nativeStore;
  if (state.nativeAttempted) return undefined;
  state.nativeAttempted = true;
  const handle = acquireNativeIndex(indexPath);
  if (handle !== undefined) {
    state.nativeStore = handle;
  }
  return handle;
}

function waitWithSignal<T>(promise: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (signal === undefined) return promise;
  if (signal.aborted) return Promise.reject(signal.reason);
  return new Promise<T>((resolve, reject) => {
    const onAbort = () => reject(signal.reason);
    signal.addEventListener("abort", onAbort, { once: true });
    promise.then(
      (value) => {
        signal.removeEventListener("abort", onAbort);
        resolve(value);
      },
      (error) => {
        signal.removeEventListener("abort", onAbort);
        reject(error);
      },
    );
  });
}

function getCachedSpans(
  state: State,
  key: string,
  size: number,
  mtime: number,
): readonly FrameRow[] | undefined {
  const entry = state.cache.get(key);
  if (entry === undefined || entry.size !== size || entry.mtime !== mtime) return undefined;
  state.cache.delete(key);
  state.cache.set(key, entry);
  return entry.rows;
}

function setCachedSpans(
  state: State,
  key: string,
  size: number,
  mtime: number,
  rows: readonly FrameRow[],
): void {
  state.cache.delete(key);
  state.cache.set(key, { size, mtime, rows });
  while (state.cache.size > MAX_CACHED_SESSIONS) {
    const oldest = state.cache.keys().next().value;
    if (oldest === undefined) break;
    state.cache.delete(oldest);
  }
}

function openDatabase(indexPath: string, state: State): DatabaseSync {
  if (state.db !== undefined) return state.db;
  mkdirSync(dirname(indexPath), { recursive: true });
  const db = new DatabaseSync(indexPath);
  db.exec("PRAGMA journal_mode = WAL");
  db.exec("PRAGMA busy_timeout = 2000");
  for (const statement of DDL) db.exec(statement);
  state.db = db;
  return db;
}

function yieldMacrotask(): Promise<void> {
  return new Promise((resolve) => setImmediate(resolve));
}

function readStoredRows(db: DatabaseSync, sessionId: SessionId, generation: number): FrameRow[] {
  const rows = db
    .prepare(
      "SELECT start, end, first_seq, last_seq FROM frames WHERE session_id = ? AND generation = ? ORDER BY start",
    )
    .all(sessionId, generation) as Array<{
    start: number;
    end: number;
    first_seq: number;
    last_seq: number;
  }>;
  return rows.map((row) => ({
    start: row.start,
    end: row.end,
    firstSeq: row.first_seq,
    lastSeq: row.last_seq,
  }));
}

/** Reads, extends, and builds persisted frame spans for cold Session logs. */
export class FrameIndex {
  private readonly state: State;
  private disposed = false;

  /** @param indexPath - the derived index database, shared with the listing index. */
  constructor(private readonly indexPath: string) {
    this.state = stateFor(indexPath);
    this.state.refs += 1;
  }

  /** Release this reference and close the shared SQLite handle when the last owner disposes. */
  dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    this.state.refs -= 1;
    if (this.state.refs <= 0) {
      for (const entry of this.state.inflightExtends.values()) {
        entry.controller.abort();
      }
      if (this.state.nativeStore !== undefined) {
        releaseNativeIndex(this.indexPath);
        this.state.nativeStore = undefined;
      }
      this.state.nativeAttempted = false;
      try {
        this.state.db?.close();
      } catch {
        // Closing an already-closed handle is not an error worth surfacing.
      }
      this.state.db = undefined;
      this.state.cache.clear();
      this.state.inflight.clear();
      this.state.inflightExtends.clear();
      if (STATES.get(this.indexPath) === this.state) {
        STATES.delete(this.indexPath);
      }
    }
  }

  /** Standard Disposable hook delegating to {@link dispose}. */
  [Symbol.dispose](): void {
    this.dispose();
  }

  /**
   * Read the stored spans for one exact artifact identity.
   * @param sessionId - stored Session identity.
   * @param generation - selected log generation.
   * @param size - artifact byte size.
   * @param mtime - artifact modification time in milliseconds.
   * @returns ordered spans, or undefined when the index is absent or stale.
   */
  lookup(
    sessionId: SessionId,
    generation: number,
    size: number,
    mtime: number,
  ): readonly FrameRow[] | undefined {
    if (this.disposed || this.state.refs <= 0) return undefined;
    const cacheKey = `${sessionId}\0${generation}`;
    const cached = getCachedSpans(this.state, cacheKey, size, mtime);
    if (cached !== undefined) return cached;
    try {
      if (this.disposed || this.state.refs <= 0) return undefined;
      const nativeStore = openNativeStore(this.indexPath, this.state);
      if (nativeStore !== undefined) {
        const meta = nativeStore.getFrameMetaSync(sessionId);
        if (
          meta === null ||
          meta.generation !== generation ||
          meta.size !== size ||
          meta.mtime !== mtime
        )
          return undefined;
        const rows = nativeStore.getFrameSpansSync(sessionId, generation);
        if (rows.length === 0) return undefined;
        setCachedSpans(this.state, cacheKey, size, mtime, rows);
        return rows;
      }
      const db = openDatabase(this.indexPath, this.state);
      const meta = db
        .prepare(
          "SELECT generation, size, mtime, first_seq, last_seq FROM frame_meta WHERE session_id = ?",
        )
        .get(sessionId) as FrameMetaRow | undefined;
      if (
        meta === undefined ||
        meta.generation !== generation ||
        meta.size !== size ||
        meta.mtime !== mtime
      )
        return undefined;
      const rows = readStoredRows(db, sessionId, generation);
      if (rows.length === 0) return undefined;
      setCachedSpans(this.state, cacheKey, size, mtime, rows);
      return rows;
    } catch {
      return undefined;
    }
  }

  /**
   * Read stored spans for an artifact, or incrementally extend them when new
   * Zstandard frames were appended past the indexed byte offset.
   * @param sessionId - stored Session identity.
   * @param generation - selected log generation.
   * @param path - absolute path to the `.jsonl.zstd` file.
   * @param size - current artifact byte size.
   * @param mtime - current artifact modification time in milliseconds.
   * @param signal - cancellation for disk reads.
   * @returns ordered spans covering the full current artifact, or undefined.
   */
  async lookupOrExtend(
    sessionId: SessionId,
    generation: number,
    path: string,
    size: number,
    mtime: number,
    signal?: AbortSignal,
  ): Promise<readonly FrameRow[] | undefined> {
    if (this.disposed) return undefined;
    const cacheKey = `${sessionId}\0${generation}`;
    const cached = getCachedSpans(this.state, cacheKey, size, mtime);
    if (cached !== undefined) return cached;

    for (;;) {
      signal?.throwIfAborted();
      if (this.disposed || this.state.refs <= 0) return undefined;
      const active = this.state.inflightExtends.get(cacheKey);
      if (active !== undefined) {
        active.waiters += 1;
        let result: readonly FrameRow[] | undefined;
        try {
          result = await waitWithSignal(active.promise, signal);
        } finally {
          active.waiters -= 1;
          if (!active.settled && active.waiters <= 0) {
            active.controller.abort();
          }
        }
        if (this.disposed || this.state.refs <= 0) return undefined;
        if (active.size === size && active.mtime === mtime) return result;
        const postCache = getCachedSpans(this.state, cacheKey, size, mtime);
        if (postCache !== undefined) return postCache;
        continue;
      }

      const controller = new AbortController();
      const entryRef: { current?: InflightExtend } = {};
      const promise = this.extendOnce(
        cacheKey,
        sessionId,
        generation,
        path,
        size,
        mtime,
        controller.signal,
      ).finally(() => {
        const current = entryRef.current;
        if (current !== undefined) {
          current.settled = true;
          if (this.state.inflightExtends.get(cacheKey) === current) {
            this.state.inflightExtends.delete(cacheKey);
          }
        }
      });
      // Prevent unhandled rejections if every active waiter aborts and leaves the shared promise.
      void promise.catch(() => undefined);
      const entry: InflightExtend = {
        size,
        mtime,
        promise,
        controller,
        waiters: 1,
        settled: false,
      };
      entryRef.current = entry;
      this.state.inflightExtends.set(cacheKey, entry);
      try {
        const result = await waitWithSignal(promise, signal);
        return this.disposed || this.state.refs <= 0 ? undefined : result;
      } finally {
        entry.waiters -= 1;
        if (!entry.settled && entry.waiters <= 0) {
          entry.controller.abort();
        }
      }
    }
  }

  private async extendOnce(
    cacheKey: string,
    sessionId: SessionId,
    generation: number,
    path: string,
    size: number,
    mtime: number,
    signal?: AbortSignal,
  ): Promise<readonly FrameRow[] | undefined> {
    if (this.state.refs <= 0) return undefined;
    let nativeStore: NativeSessionIndexStoreHandle | undefined;
    let db: DatabaseSync | undefined;
    let meta: FrameMetaRow | undefined;
    try {
      if (this.state.refs <= 0) return undefined;
      nativeStore = openNativeStore(this.indexPath, this.state);
      if (nativeStore !== undefined) {
        const nativeMeta = nativeStore.getFrameMetaSync(sessionId);
        if (nativeMeta !== null) {
          meta = {
            generation: nativeMeta.generation,
            size: nativeMeta.size,
            mtime: nativeMeta.mtime,
            first_seq: nativeMeta.firstSeq,
            last_seq: nativeMeta.lastSeq,
          };
        }
      } else {
        db = openDatabase(this.indexPath, this.state);
        meta = db
          .prepare(
            "SELECT generation, size, mtime, first_seq, last_seq FROM frame_meta WHERE session_id = ?",
          )
          .get(sessionId) as FrameMetaRow | undefined;
      }
    } catch {
      return undefined;
    }
    if (meta === undefined || meta.generation !== generation) return undefined;
    if (meta.size === size && meta.mtime === mtime) {
      try {
        const rows =
          nativeStore !== undefined
            ? nativeStore.getFrameSpansSync(sessionId, generation)
            : readStoredRows(db!, sessionId, generation);
        if (rows.length === 0) return undefined;
        setCachedSpans(this.state, cacheKey, size, mtime, rows);
        return rows;
      } catch {
        return undefined;
      }
    }
    // Only append-only growth can be extended incrementally without rescanning byte 0.
    if (size <= meta.size || meta.size <= 0) return undefined;
    const deltaLength = size - meta.size;
    // Cap incremental extension at 32 MiB so huge stale gaps stay bounded.
    if (deltaLength > 32 * 1024 * 1024) return undefined;

    signal?.throwIfAborted();
    const handle = await open(path, "r");
    let appended: Buffer;
    try {
      const before = await handle.stat();
      if (before.size !== size || before.mtimeMs !== mtime) return undefined;
      appended = Buffer.allocUnsafe(deltaLength);
      const { bytesRead } = await handle.read(appended, 0, deltaLength, meta.size);
      if (bytesRead !== deltaLength) return undefined;
      const after = await handle.stat();
      if (after.size !== size || after.mtimeMs !== mtime) return undefined;
    } finally {
      await handle.close();
    }
    signal?.throwIfAborted();
    if (this.state.refs <= 0) return undefined;

    if (appended.length < 4 || appended.readUInt32LE(0) !== ZSTD_MAGIC) return undefined;

    const existing =
      getCachedSpans(this.state, cacheKey, meta.size, meta.mtime) ??
      (nativeStore !== undefined
        ? nativeStore.getFrameSpansSync(sessionId, generation)
        : readStoredRows(db!, sessionId, generation));
    const lastExisting = existing.at(-1);
    if (lastExisting === undefined || lastExisting.end !== meta.size) return undefined;

    const added: FrameRow[] = [];
    const nativeExt = await nativeScanZstdFrameSpans(appended, meta.size, false, meta.last_seq + 1);
    signal?.throwIfAborted();
    if (this.state.refs <= 0) return undefined;
    if (nativeExt.used) {
      if (nativeExt.rows === undefined || nativeExt.rows.length === 0) return undefined;
      for (const row of nativeExt.rows) added.push(row);
    } else {
      let scan;
      try {
        scan = scanZstdFrames(appended);
      } catch {
        return undefined;
      }
      if (scan.tornStart !== undefined || scan.frames.length === 0) return undefined;

      let expected = meta.last_seq + 1;
      const decoder = createZstdFrameDecoder();
      try {
        let frameIndex = 0;
        let sliceStart = performance.now();
        for (const plain of decoder.decode(appended, scan.frames)) {
          const frame = scan.frames[frameIndex];
          frameIndex += 1;
          if (frame === undefined) return undefined;
          const seqBounds = parseFrameSeqBounds(plain);
          if (seqBounds === undefined || seqBounds.first !== expected) return undefined;
          expected = seqBounds.last + 1;
          added.push({
            start: meta.size + frame.start,
            end: meta.size + frame.end,
            firstSeq: seqBounds.first,
            lastSeq: seqBounds.last,
          });
          if (performance.now() - sliceStart >= YIELD_BUDGET_MS) {
            await yieldMacrotask();
            signal?.throwIfAborted();
            if (this.state.refs <= 0) return undefined;
            sliceStart = performance.now();
          }
        }
      } catch {
        return undefined;
      } finally {
        decoder.close();
      }
    }
    const newest = added.at(-1);
    if (newest === undefined || this.state.refs <= 0) return undefined;

    if (nativeStore !== undefined) {
      if (this.state.nativeStore !== nativeStore) return undefined;
      const merged = [...existing, ...added];
      try {
        nativeStore.appendFrameSpansSync(
          sessionId,
          generation,
          size,
          mtime,
          newest.lastSeq,
          added,
        );
        setCachedSpans(this.state, cacheKey, size, mtime, merged);
        return merged;
      } catch {
        return undefined;
      }
    }

    if (db === undefined || this.state.db !== db) return undefined;

    const merged = [...existing, ...added];
    try {
      db.exec("BEGIN");
      const insert = db.prepare(
        "INSERT OR REPLACE INTO frames (session_id, generation, start, end, first_seq, last_seq) VALUES (?, ?, ?, ?, ?, ?)",
      );
      for (const row of added) {
        insert.run(sessionId, generation, row.start, row.end, row.firstSeq, row.lastSeq);
      }
      db.prepare(
        "UPDATE frame_meta SET size = ?, mtime = ?, last_seq = ? WHERE session_id = ? AND generation = ?",
      ).run(size, mtime, newest.lastSeq, sessionId, generation);
      db.exec("COMMIT");
      setCachedSpans(this.state, cacheKey, size, mtime, merged);
      return merged;
    } catch {
      try {
        db.exec("ROLLBACK");
      } catch {
        // The previous committed rows stay valid.
      }
      return undefined;
    }
  }

  /**
   * Build and persist spans from one already-read artifact using the synchronous
   * streaming Zstandard decoder with cooperative event-loop yields.
   * @param sessionId - stored Session identity.
   * @param generation - selected log generation.
   * @param bytes - complete artifact bytes.
   * @param size - artifact byte size.
   * @param mtime - artifact modification time in milliseconds.
   * @returns resolution after the rows are committed, or immediately when a build is already running.
   */
  async build(
    sessionId: SessionId,
    generation: number,
    bytes: Buffer,
    size: number,
    mtime: number,
  ): Promise<void> {
    if (this.disposed || this.state.refs <= 0) return;
    const key = `${sessionId}\0${generation}`;
    if (this.state.inflight.has(key)) return;
    this.state.inflight.add(key);
    try {
      let rows: FrameRow[] = [];
      const nativeBuilt = await nativeScanZstdFrameSpans(bytes, 0, true, undefined);
      if (this.disposed || this.state.refs <= 0) return;
      if (nativeBuilt.used) {
        if (nativeBuilt.rows === undefined || nativeBuilt.rows.length === 0) return;
        rows = nativeBuilt.rows;
      } else {
        const scan = scanZstdFrames(bytes);
        if (scan.tornStart !== undefined || scan.frames.length <= 1) return;
        const eventFrames = scan.frames.slice(1);
        let expected: number | undefined;
        const decoder = createZstdFrameDecoder();
        try {
          let frameIndex = 0;
          let sliceStart = performance.now();
          for (const plain of decoder.decode(bytes, eventFrames)) {
            const frame = eventFrames[frameIndex];
            frameIndex += 1;
            if (frame === undefined) return;
            const seqBounds = parseFrameSeqBounds(plain);
            if (seqBounds === undefined) return;
            if (expected !== undefined && seqBounds.first !== expected) return;
            expected = seqBounds.last + 1;
            rows.push({
              start: frame.start,
              end: frame.end,
              firstSeq: seqBounds.first,
              lastSeq: seqBounds.last,
            });
            if (performance.now() - sliceStart >= YIELD_BUDGET_MS) {
              await yieldMacrotask();
              if (this.disposed || this.state.refs <= 0) return;
              sliceStart = performance.now();
            }
          }
        } finally {
          decoder.close();
        }
      }
      const first = rows[0];
      const last = rows.at(-1);
      if (first === undefined || last === undefined) return;
      if (this.disposed || this.state.refs <= 0) return;
      const nativeStore = openNativeStore(this.indexPath, this.state);
      if (nativeStore !== undefined) {
        nativeStore.replaceFrameSpansSync(
          sessionId,
          generation,
          size,
          mtime,
          first.firstSeq,
          last.lastSeq,
          rows,
        );
        setCachedSpans(this.state, key, size, mtime, rows);
        return;
      }
      const db = openDatabase(this.indexPath, this.state);
      db.exec("BEGIN");
      db.prepare("DELETE FROM frames WHERE session_id = ? AND generation = ?").run(
        sessionId,
        generation,
      );
      db.prepare("DELETE FROM frame_meta WHERE session_id = ?").run(sessionId);
      const insert = db.prepare(
        "INSERT INTO frames (session_id, generation, start, end, first_seq, last_seq) VALUES (?, ?, ?, ?, ?, ?)",
      );
      for (const row of rows) {
        insert.run(sessionId, generation, row.start, row.end, row.firstSeq, row.lastSeq);
      }
      db.prepare(
        "INSERT INTO frame_meta (session_id, generation, size, mtime, first_seq, last_seq) VALUES (?, ?, ?, ?, ?, ?)",
      ).run(sessionId, generation, size, mtime, first.firstSeq, last.lastSeq);
      db.exec("COMMIT");
      setCachedSpans(this.state, key, size, mtime, rows);
    } catch {
      try {
        this.state.db?.exec("ROLLBACK");
      } catch {
        // The previous committed rows stay valid.
      }
    } finally {
      this.state.inflight.delete(key);
    }
  }
}

function parseFrameSeqBounds(plain: Buffer): { first: number; last: number } | undefined {
  const text = plain.toString("utf8");
  let firstLineStart = 0;
  while (firstLineStart < text.length && text.charCodeAt(firstLineStart) === 10) {
    firstLineStart += 1;
  }
  if (firstLineStart >= text.length) return undefined;
  let firstLineEnd = text.indexOf("\n", firstLineStart);
  if (firstLineEnd === -1) firstLineEnd = text.length;
  const first = parseSeq(text.slice(firstLineStart, firstLineEnd));
  if (first === undefined) return undefined;

  let lastLineEnd = text.length;
  while (lastLineEnd > firstLineStart && text.charCodeAt(lastLineEnd - 1) === 10) {
    lastLineEnd -= 1;
  }
  const lastNewline = text.lastIndexOf("\n", lastLineEnd - 1);
  const lastLineStart = lastNewline === -1 ? firstLineStart : lastNewline + 1;
  const last =
    lastLineStart === firstLineStart ? first : parseSeq(text.slice(lastLineStart, lastLineEnd));
  if (last === undefined) return undefined;
  return { first, last };
}

function parseSeq(line: string): number | undefined {
  try {
    const value: unknown = JSON.parse(line);
    if (typeof value !== "object" || value === null) return undefined;
    if (!("seq" in value) || typeof value.seq !== "number" || !Number.isSafeInteger(value.seq))
      return undefined;
    return value.seq;
  } catch {
    return undefined;
  }
}
