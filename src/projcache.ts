/**
 * Drop-in Cordis `sessionProjectionCache` service backed by Rust
 * {@link NativeProjCacheStore} (Zstandard-compressed SQLite + bounded off-heap
 * LRU) with a lazy per-record pure-Node fallback.
 *
 * Eliminates upstream `loadAll()` startup scans of 10k+ JSON files while
 * preserving 100% behavioral and on-disk compatibility with
 * `<storageRoot>/session_projcache/sessions/<id>.json` (`v3`..`v7`).
 *
 * @module dsh-rust-optimize/projcache
 */
import { randomUUID } from "node:crypto";
import { readFileSync, statSync } from "node:fs";
import { mkdir, open, rename, rm } from "node:fs/promises";
import { homedir } from "node:os";
import { dirname, join } from "node:path";
import { Context, Service } from "@deepseek-ai/cordis";
import { SessionLogOffset } from "@deepseek-ai/dsh-session";
import type {
  Session,
  SessionEvent,
  SessionHeader,
  SessionId,
  SessionSeqCursor,
} from "@deepseek-ai/dsh-session";
import type { ReadonlySessionData, SessionStoredStateRows } from "@deepseek-ai/dsh-session-data";
import z from "@deepseek-ai/schemastery";
import {
  createNativeProjCacheStore,
  type NativeProjCacheStats,
  type NativeProjCacheStoreHandle,
} from "./native.ts";

/** Upstream `session_projcache` domain directory name. */
export const PROJECTION_CACHE_DOMAIN_NAME = "session_projcache";
/** Current per-record JSON document version written by upstream DSH. */
export const CURRENT_PROJECTION_CACHE_DOC_VERSION = 7;
/** Document versions accepted on read (current + upstream `compatibleVersions`). */
export const ACCEPTED_PROJECTION_CACHE_DOC_VERSIONS: ReadonlySet<number> = new Set([3, 4, 5, 6, 7]);
/** Path-safe session key rule matching `@deepseek-ai/dsh-storage-json`. */
const SAFE_KEY_RE = /^[a-zA-Z0-9_-]+$/;
const DEFAULT_HOT_CACHE_SIZE = 64;
const DEFAULT_OFF_HEAP_MAX_BYTES = 32 * 1024 * 1024;
const MTIME_EPSILON_MS = 1e-6;

/** Stored-log identity bound to one projection cache record. */
export interface CheckpointIdentity {
  formatVersion?: number;
  createdAt: number;
  cwd?: string;
  isSeeded?: boolean;
  inheritedEventCount?: SessionLogOffset;
}

/** Persisted projection checkpoint rows (`key -> { ver, seq, val }`). */
export type CheckpointRows = SessionStoredStateRows;

/** One session's persisted checkpoint record. */
export interface CheckpointRecord {
  identity: CheckpointIdentity;
  rows: CheckpointRows;
}

type CurrentCheckpointIdentity = CheckpointIdentity & {
  formatVersion: number;
  isSeeded: boolean;
  inheritedEventCount: SessionLogOffset;
};

type LifecycleIdentity = Omit<CurrentCheckpointIdentity, "inheritedEventCount">;

/** Options of {@link RustSessionProjectionCache.checkpointRowsForHeader}. */
export interface CachedSnapshotOptions {
  readonly acceptLowerFormatVersion?: boolean;
}

/** Configuration for {@link RustSessionProjectionCache}. */
export interface Config {
  /** Committed events per session that force a durable checkpoint write between mandatory points. */
  writeEveryEvents: number;
  /** Longest time (milliseconds) a dirty checkpoint may stay unwritten between mandatory points. */
  writeIntervalMs: number;
  /** Storage root containing `session_projcache/sessions/`. Defaults to `$DSH_HOME/storages` or `~/.dsh/storages`. */
  storageRoot?: string;
  /** SQLite cache file path (or `:memory:`). Defaults to `<storageRoot>/session_projcache.rust.sqlite`. */
  cacheDbPath?: string;
  /** Maximum number of deserialized records retained in the V8 hot LRU. */
  hotCacheSize: number;
  /** Off-heap Rust LRU byte budget for Zstd-compressed rows. */
  offHeapMaxBytes: number;
  /** When true (default), atomically mirror writes to `<storageRoot>/session_projcache/sessions/<id>.json`. */
  mirrorJsonFiles: boolean;
}

export const Config: z<Config> = z.object({
  writeEveryEvents: z.natural().min(1).default(200),
  writeIntervalMs: z.natural().min(1).default(5000),
  storageRoot: z.string(),
  cacheDbPath: z.string(),
  hotCacheSize: z.natural().min(1).default(DEFAULT_HOT_CACHE_SIZE),
  offHeapMaxBytes: z.natural().min(0).default(DEFAULT_OFF_HEAP_MAX_BYTES),
  mirrorJsonFiles: z.boolean().default(true),
});

interface DirtyState {
  pending: number;
  timer: ReturnType<typeof setTimeout> | undefined;
}

interface HotCacheEntry {
  readonly record: CheckpointRecord;
  readonly fileSize: number;
  readonly fileMtimeMs: number;
}

interface DiskStamp {
  readonly size: number;
  readonly mtimeMs: number;
}

/** Runtime diagnostics for {@link RustSessionProjectionCache}. */
export interface ProjCacheRuntimeStats {
  readonly nativeEnabled: boolean;
  readonly hotCacheEntries: number;
  readonly hotCacheCapacity: number;
  readonly native?: NativeProjCacheStats;
}

/**
 * Drop-in Cordis `sessionProjectionCache` service using lazy per-record loading,
 * a tiny bounded V8 hot LRU, and Rust off-heap Zstd + SQLite persistence.
 */
export class RustSessionProjectionCache extends Service {
  static inject = ["sessionData", "sessions"];

  static Config: z<Config> = Config;

  private sessionsDir = "";
  private initialized = false;
  private closing = false;
  private closed = false;
  private nativeStore: NativeProjCacheStoreHandle | undefined;
  private readonly hotCache = new Map<string, HotCacheEntry>();
  private readonly memoryFallback = new Map<string, CheckpointRecord>();
  private readonly dirty = new Map<Session, DirtyState>();
  private readonly writeChains = new Map<string, Promise<void>>();

  constructor(
    ctx: Context,
    public config: Config,
  ) {
    super(ctx, "sessionProjectionCache");
  }

  protected async [Service.init](): Promise<void> {
    const storageRoot =
      this.config.storageRoot ??
      join(process.env.DSH_HOME ?? join(homedir(), ".dsh"), "storages");
    this.sessionsDir = join(storageRoot, PROJECTION_CACHE_DOMAIN_NAME, "sessions");
    const cacheDbPath =
      this.config.cacheDbPath ?? join(storageRoot, "session_projcache.rust.sqlite");

    this.nativeStore = createNativeProjCacheStore(
      this.sessionsDir,
      cacheDbPath,
      this.config.offHeapMaxBytes,
    );
    this.initialized = true;

    this.ctx.effect(() => async () => {
      for (const state of this.dirty.values()) {
        if (state.timer !== undefined) clearTimeout(state.timer);
      }
      this.dirty.clear();
      this.closing = true;
      await Promise.allSettled(Array.from(this.writeChains.values()));
      this.closed = true;
      this.hotCache.clear();
      this.memoryFallback.clear();
      if (this.nativeStore !== undefined) {
        try {
          this.nativeStore.close();
        } catch {
          // Ignore close errors during plugin teardown.
        }
        this.nativeStore = undefined;
      }
    }, "rustSessionProjectionCache.lifecycle");

    this.installWritePath();
  }

  /** Inspect current V8 hot-cache and native store counters. */
  getStats(): ProjCacheRuntimeStats {
    return {
      nativeEnabled: this.nativeStore !== undefined,
      hotCacheEntries: this.hotCache.size,
      hotCacheCapacity: this.config.hotCacheSize,
      ...(this.nativeStore !== undefined ? { native: this.nativeStore.stats() } : {}),
    };
  }

  /**
   * Synchronously return stored checkpoint rows that may seed the fold of `data`
   * when the stored record matches `data.header` and `data.inheritedEventCount`.
   */
  checkpointRowsFor(data: ReadonlySessionData): CheckpointRows | undefined {
    const expected = identityOf(data.header, data.inheritedEventCount);
    const record = this.readRecord(data.header.id);
    if (record === undefined) return undefined;
    return identityMatches(record.identity, expected) ? record.rows : undefined;
  }

  /**
   * Synchronously return stored checkpoint rows matching `header`'s lifecycle,
   * optionally accepting lower Session format versions when
   * `options?.acceptLowerFormatVersion === true`.
   */
  checkpointRowsForHeader(
    header: SessionHeader,
    options?: CachedSnapshotOptions,
  ): CheckpointRows | undefined {
    const record = this.readRecord(header.id);
    if (record === undefined) return undefined;
    const expected = lifecycleIdentityOf(header);
    const accepted =
      options?.acceptLowerFormatVersion === true
        ? lowerOrCurrentLifecycleMatches(record.identity, expected)
        : currentLifecycleMatches(record.identity, expected);
    return accepted ? record.rows : undefined;
  }

  /**
   * Durably checkpoint one live session NOW (mandatory points and explicit callers).
   * Enforces the log flush durability barrier before writing, validates lossless
   * JSON serialization, and updates the V8 hot LRU only after durability lands.
   */
  async write(session: Session): Promise<void> {
    this.assertReadyForWrite();
    const snapshot = session.readonlyView().getStates();
    const rows: Record<string, { ver: number; seq: SessionSeqCursor; val: unknown }> = {};
    for (const [key, meta] of Object.entries(snapshot.meta)) {
      if (meta.stateVersion === undefined) continue;
      rows[key] = {
        ver: meta.stateVersion,
        seq: meta.seq,
        val: structuredClone(snapshot.states[key]),
      };
    }
    this.markClean(session);

    // Durability barrier: flush log AFTER taking the checkpoint cut so the cache
    // can never land ahead of the durable session log.
    if (this.ctx.sessions.get(session.id) === session) {
      await this.ctx.sessions.flush(session);
    }

    const identity = identityOf(session.header, session.inheritedEventCount);
    const detached = snapshotJsonValue(rows);
    if (detached === undefined) {
      throw new TypeError(
        "projection checkpoint is not losslessly JSON-serializable (a unit state violates the plain-JSON contract)",
      );
    }

    await this.put(session.id, identity, detached as CheckpointRows);
  }

  // --- write-behind (throttle + mandatory points) ---

  private installWritePath(): void {
    this.ctx.on("session/event", (session: Session, event: SessionEvent) => {
      if (this.closing || this.closed) return;
      if (event.type === "turn/end") {
        void this.flushSoft(session, "turn/end");
        return;
      }
      const state = this.dirty.get(session) ?? { pending: 0, timer: undefined };
      this.dirty.set(session, state);
      state.pending += 1;
      if (state.pending >= this.config.writeEveryEvents) {
        void this.flushSoft(session, "count threshold");
        return;
      }
      state.timer ??= setTimeout(() => {
        void this.flushSoft(session, "interval");
      }, this.config.writeIntervalMs);
    });

    this.ctx.on("session/created", (session: Session) => {
      if (this.closing || this.closed) return;
      void this.flushSoft(session, "create");
    });

    this.ctx.on("session/disposed", (session: Session) => {
      if (this.closing || this.closed) return;
      void this.flushSoft(session, "detach");
      this.markClean(session);
      this.dirty.delete(session);
    });
  }

  private async flushSoft(session: Session, trigger: string): Promise<void> {
    try {
      await this.write(session);
    } catch (error) {
      this.ctx.logger.warn(
        `session projection cache: ${trigger} write for "${session.id}" failed (cache stays stale): ${String(error)}`,
      );
    }
  }

  private markClean(session: Session): void {
    const state = this.dirty.get(session);
    if (state === undefined) return;
    state.pending = 0;
    if (state.timer !== undefined) {
      clearTimeout(state.timer);
      state.timer = undefined;
    }
  }

  private async put(
    id: SessionId,
    identity: CheckpointIdentity,
    rows: CheckpointRows,
  ): Promise<void> {
    this.assertReadyForWrite();
    const key = String(id);
    if (!SAFE_KEY_RE.test(key)) {
      throw new Error(
        `unit '${PROJECTION_CACHE_DOMAIN_NAME}': per-record key '${key}' is not path-safe (must match ${SAFE_KEY_RE})`,
      );
    }

    const identityJson = JSON.stringify(identity);
    const rowsJson = JSON.stringify(rows);
    const record: CheckpointRecord = { identity, rows };

    await this.enqueueWrite(key, async () => {
      if (this.closed) {
        throw new Error("session projection cache is closed");
      }

      if (this.nativeStore !== undefined) {
        await this.nativeStore.putRecordAsync(
          key,
          CURRENT_PROJECTION_CACHE_DOC_VERSION,
          identityJson,
          rowsJson,
          this.config.mirrorJsonFiles,
        );
      } else if (this.config.mirrorJsonFiles) {
        const targetPath = join(this.sessionsDir, `${key}.json`);
        const payload = `{"version":${CURRENT_PROJECTION_CACHE_DOC_VERSION},"record":{"identity":${identityJson},"rows":${rowsJson}}}\n`;
        await mkdir(this.sessionsDir, { recursive: true, mode: 0o700 });
        await writeAtomic(targetPath, payload);
      } else {
        this.memoryFallback.set(key, record);
      }

      // Update V8 hot LRU ONLY after durable persistence succeeds.
      const stamp = this.config.mirrorJsonFiles ? this.statRecordFile(key) : undefined;
      this.putHotCache(key, {
        record,
        fileSize: stamp?.size ?? -1,
        fileMtimeMs: stamp?.mtimeMs ?? -1,
      });
    });
  }

  private enqueueWrite(key: string, task: () => Promise<void>): Promise<void> {
    this.assertReadyForWrite();
    const prev = this.writeChains.get(key) ?? Promise.resolve();
    const next = prev.catch(() => {}).then(task);
    const tracked = next.finally(() => {
      if (this.writeChains.get(key) === tracked) {
        this.writeChains.delete(key);
      }
    });
    this.writeChains.set(key, tracked);
    return next;
  }

  private readRecord(id: SessionId): CheckpointRecord | undefined {
    this.assertOpen();
    const key = String(id);
    if (!SAFE_KEY_RE.test(key)) return undefined;

    const mirror = this.config.mirrorJsonFiles;
    const diskStamp = mirror ? this.statRecordFile(key) : undefined;

    // 1. Bounded V8 hot LRU
    const hot = this.hotCache.get(key);
    if (hot !== undefined) {
      if (!mirror) {
        this.touchHotCache(key, hot);
        return hot.record;
      }
      if (
        diskStamp !== undefined &&
        hot.fileSize === diskStamp.size &&
        Math.abs(hot.fileMtimeMs - diskStamp.mtimeMs) < MTIME_EPSILON_MS
      ) {
        this.touchHotCache(key, hot);
        return hot.record;
      }
      // File disappeared or changed on disk: evict stale V8 entry.
      this.hotCache.delete(key);
    }

    // 2. Native Rust off-heap LRU + Zstd SQLite + lazy disk read
    if (this.nativeStore !== undefined) {
      const raw = this.nativeStore.getRecordSync(key);
      if (raw === null) return undefined;
      const parsed = parseRecordFromJsonStrings(raw.identityJson, raw.rowsJson);
      if (parsed === undefined) return undefined;
      this.putHotCache(key, {
        record: parsed,
        fileSize: diskStamp?.size ?? -1,
        fileMtimeMs: diskStamp?.mtimeMs ?? -1,
      });
      return parsed;
    }

    // 3. Pure-Node lazy per-record fallback (never calls loadAll)
    if (!mirror) {
      const mem = this.memoryFallback.get(key);
      if (mem !== undefined) {
        this.putHotCache(key, { record: mem, fileSize: -1, fileMtimeMs: -1 });
      }
      return mem;
    }
    if (diskStamp === undefined) return undefined;

    const filePath = join(this.sessionsDir, `${key}.json`);
    let text: string;
    try {
      text = readFileSync(filePath, "utf8");
    } catch {
      return undefined;
    }
    const parsed = parseDiskDocument(text);
    if (parsed === undefined) return undefined;

    this.putHotCache(key, {
      record: parsed,
      fileSize: diskStamp.size,
      fileMtimeMs: diskStamp.mtimeMs,
    });
    return parsed;
  }

  private statRecordFile(key: string): DiskStamp | undefined {
    try {
      const st = statSync(join(this.sessionsDir, `${key}.json`));
      if (!st.isFile()) return undefined;
      return { size: st.size, mtimeMs: st.mtimeMs };
    } catch {
      return undefined;
    }
  }

  private touchHotCache(key: string, entry: HotCacheEntry): void {
    this.hotCache.delete(key);
    this.hotCache.set(key, entry);
  }

  private putHotCache(key: string, entry: HotCacheEntry): void {
    const cap = this.config.hotCacheSize;
    if (cap <= 0) return;
    this.hotCache.delete(key);
    while (this.hotCache.size >= cap) {
      const oldestKey = this.hotCache.keys().next().value;
      if (oldestKey === undefined) break;
      this.hotCache.delete(oldestKey);
    }
    this.hotCache.set(key, entry);
  }

  private assertOpen(): void {
    if (!this.initialized) {
      throw new Error("session projection cache is not initialized");
    }
    if (this.closed) {
      throw new Error("session projection cache is closed");
    }
  }

  private assertReadyForWrite(): void {
    this.assertOpen();
    if (this.closing) {
      throw new Error("session projection cache is closed");
    }
  }
}

// --- Identity matching (100% parity with @deepseek-ai/dsh-session-projection-cache) ---

function lifecycleIdentityOf(header: SessionHeader): LifecycleIdentity {
  return {
    formatVersion: header.version,
    createdAt: header.createdAt,
    ...(header.cwd === undefined ? {} : { cwd: header.cwd }),
    isSeeded: header.isSeeded,
  };
}

function identityOf(
  header: SessionHeader,
  inheritedEventCount: SessionLogOffset,
): CurrentCheckpointIdentity {
  const cut = SessionLogOffset(inheritedEventCount);
  if (!header.isSeeded && cut !== 0) {
    throw new Error("unseeded projection-cache identity inherited event count must be 0");
  }
  return { ...lifecycleIdentityOf(header), inheritedEventCount: cut };
}

function identityMatches(
  stored: CheckpointIdentity,
  expected: CurrentCheckpointIdentity,
): boolean {
  return (
    currentLifecycleMatches(stored, expected) &&
    (stored.inheritedEventCount ?? 0) === expected.inheritedEventCount
  );
}

function currentLifecycleMatches(
  stored: CheckpointIdentity,
  expected: LifecycleIdentity,
): boolean {
  return (
    stored.formatVersion === expected.formatVersion && lifecycleIdentityMatches(stored, expected)
  );
}

function lowerOrCurrentLifecycleMatches(
  stored: CheckpointIdentity,
  expected: LifecycleIdentity,
): boolean {
  const lowerOrCurrent =
    stored.formatVersion === undefined || stored.formatVersion <= expected.formatVersion;
  return lowerOrCurrent && lifecycleIdentityMatches(stored, expected);
}

function lifecycleIdentityMatches(
  stored: CheckpointIdentity,
  expected: LifecycleIdentity,
): boolean {
  return (
    stored.createdAt === expected.createdAt &&
    stored.cwd === expected.cwd &&
    (stored.isSeeded ?? false) === expected.isSeeded
  );
}

// --- Schema & lossless JSON validation ---

function isCheckpointRow(value: unknown): boolean {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return false;
  const { ver, seq, val } = value as Record<string, unknown>;
  return (
    typeof ver === "number" &&
    Number.isSafeInteger(ver) &&
    ver >= 0 &&
    typeof seq === "number" &&
    Number.isSafeInteger(seq) &&
    seq >= -1 &&
    !Object.is(seq, -0) &&
    val !== undefined
  );
}

function isCheckpointRows(value: unknown): value is CheckpointRows {
  return (
    typeof value === "object" &&
    value !== null &&
    !Array.isArray(value) &&
    Object.values(value).every(isCheckpointRow)
  );
}

function parseCheckpointIdentity(value: unknown): CheckpointIdentity | undefined {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return undefined;
  const raw = value as Record<string, unknown>;
  const { formatVersion, createdAt, cwd, isSeeded, inheritedEventCount } = raw;

  if (typeof createdAt !== "number" || !Number.isSafeInteger(createdAt) || createdAt < 0) {
    return undefined;
  }
  const out: CheckpointIdentity = { createdAt };

  if (formatVersion !== undefined) {
    if (
      typeof formatVersion !== "number" ||
      !Number.isSafeInteger(formatVersion) ||
      formatVersion < 0
    ) {
      return undefined;
    }
    out.formatVersion = formatVersion;
  }

  if (cwd !== undefined) {
    if (typeof cwd !== "string") return undefined;
    out.cwd = cwd;
  }

  if (isSeeded !== undefined) {
    if (typeof isSeeded !== "boolean") return undefined;
    out.isSeeded = isSeeded;
  }

  if (inheritedEventCount !== undefined) {
    if (
      typeof inheritedEventCount !== "number" ||
      !Number.isSafeInteger(inheritedEventCount) ||
      inheritedEventCount < 0
    ) {
      return undefined;
    }
    out.inheritedEventCount = SessionLogOffset(inheritedEventCount);
  }

  return out;
}

function parseRecordFromJsonStrings(
  identityJson: string,
  rowsJson: string,
): CheckpointRecord | undefined {
  let rawIdentity: unknown;
  let rawRows: unknown;
  try {
    rawIdentity = JSON.parse(identityJson);
    rawRows = JSON.parse(rowsJson);
  } catch {
    return undefined;
  }
  const identity = parseCheckpointIdentity(rawIdentity);
  if (identity === undefined || !isCheckpointRows(rawRows)) return undefined;
  return { identity, rows: rawRows };
}

function parseDiskDocument(text: string): CheckpointRecord | undefined {
  let document: unknown;
  try {
    document = JSON.parse(text);
  } catch {
    return undefined;
  }
  if (typeof document !== "object" || document === null || Array.isArray(document)) {
    return undefined;
  }
  const { version, record } = document as Record<string, unknown>;
  if (typeof version !== "number" || !ACCEPTED_PROJECTION_CACHE_DOC_VERSIONS.has(version)) {
    return undefined;
  }
  if (typeof record !== "object" || record === null || Array.isArray(record)) {
    return undefined;
  }
  const { identity: rawIdentity, rows: rawRows } = record as Record<string, unknown>;
  const identity = parseCheckpointIdentity(rawIdentity);
  if (identity === undefined || !isCheckpointRows(rawRows)) return undefined;
  return { identity, rows: rawRows };
}

function hasPlainObjectPrototype(value: object): boolean {
  const proto: unknown = Object.getPrototypeOf(value);
  return proto === null || proto === Object.prototype;
}

function hasPlainArrayPrototype(value: unknown[]): boolean {
  return Object.getPrototypeOf(value) === Array.prototype;
}

function enumerableStringKeys(value: object): string[] | undefined {
  const keys = Reflect.ownKeys(value);
  if (
    keys.some(
      (key) => typeof key !== "string" || !Object.prototype.propertyIsEnumerable.call(value, key),
    )
  ) {
    return undefined;
  }
  return keys as string[];
}

type WalkFrame =
  | { kind: "array"; source: unknown[]; length: number; index: number; target: unknown[] }
  | {
      kind: "object";
      source: Record<string, unknown>;
      keys: string[];
      index: number;
      key: string;
      target: Record<string, unknown>;
    };

/**
 * Validate and detach lossless JSON in one pass, preserving own `__proto__`
 * properties and rejecting non-JSON values (`NaN`, `Infinity`, `-0`, `Map`,
 * `Set`, cycles, class instances, symbols, functions, sparse arrays).
 */
function snapshotJsonValue(value: unknown): unknown {
  const ancestors = new Set<object>();
  let root: unknown;
  let parent: WalkFrame | undefined;

  const assign = (item: unknown): void => {
    if (parent === undefined) {
      root = item;
    } else if (parent.kind === "array") {
      parent.target[parent.index - 1] = item;
    } else {
      Object.defineProperty(parent.target, parent.key, {
        value: item,
        enumerable: true,
        configurable: true,
        writable: true,
      });
    }
  };

  const frames: WalkFrame[] = [];
  let current: unknown = value;

  for (;;) {
    if (current === null || typeof current === "boolean" || typeof current === "string") {
      assign(current);
    } else if (typeof current === "number") {
      if (!Number.isFinite(current) || Object.is(current, -0)) return undefined;
      assign(current);
    } else {
      if (typeof current !== "object" || ancestors.has(current)) return undefined;
      if (Array.isArray(current)) {
        if (!hasPlainArrayPrototype(current)) return undefined;
        const length = current.length;
        if (!Number.isInteger(length) || Reflect.ownKeys(current).length !== length + 1) {
          return undefined;
        }
        const target: unknown[] = [];
        assign(target);
        frames.push({ kind: "array", source: current, length, index: 0, target });
      } else {
        if (!hasPlainObjectPrototype(current)) return undefined;
        const keys = enumerableStringKeys(current);
        if (keys === undefined) return undefined;
        const target: Record<string, unknown> = {};
        assign(target);
        frames.push({
          kind: "object",
          source: current as Record<string, unknown>,
          keys,
          index: 0,
          key: "",
          target,
        });
      }
      ancestors.add(current);
    }

    for (;;) {
      const frame = frames.at(-1);
      if (frame === undefined) return root;
      const limit = frame.kind === "array" ? frame.length : frame.keys.length;
      if (frame.index >= limit) {
        ancestors.delete(frame.source);
        frames.pop();
        continue;
      }
      const idx = frame.index++;
      parent = frame;
      if (frame.kind === "array") {
        if (!Object.prototype.hasOwnProperty.call(frame.source, idx)) return undefined;
        current = frame.source[idx];
      } else {
        const key = frame.keys[idx];
        if (key === undefined) return undefined;
        frame.key = key;
        current = frame.source[key];
      }
      break;
    }
  }
}

// --- Pure-Node atomic file write (matches @deepseek-ai/dsh-storage-json) ---

async function writeAtomic(path: string, data: string): Promise<void> {
  const dir = dirname(path);
  const tmp = join(dir, `.${randomUUID()}.tmp`);
  try {
    const handle = await open(tmp, "wx", 0o600);
    try {
      await handle.writeFile(data, "utf8");
      await handle.sync();
    } finally {
      await handle.close();
    }
    await rename(tmp, path);
    await fsyncDirectory(dir);
  } catch (error) {
    await rm(tmp, { force: true });
    throw error;
  }
}

async function fsyncDirectory(path: string): Promise<void> {
  if (process.platform === "win32") return;
  try {
    const handle = await open(path, "r");
    try {
      await handle.sync();
    } finally {
      await handle.close();
    }
  } catch {
    // Some filesystems do not support directory fsync; ignore best-effort errors.
  }
}

export default RustSessionProjectionCache;
