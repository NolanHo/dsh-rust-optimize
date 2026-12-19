// Derived index for the persistence provider: one cached snapshot per stored
// Session plus the artifact identity it was read from, so a listing refreshes only
// the Sessions whose files changed instead of re-reading the whole corpus.
//
// The JSONL logs stay authoritative. Every cached row is a copy of what
// `SessionPersistence.list()` returned for that Session at that file identity; a
// changed identity re-reads that one Session through the backend, and a vanished
// artifact drops its row.
import { mkdirSync, readdirSync, statSync } from "node:fs";
import { dirname, join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import {
  createNativeSessionIndexStore,
  nativeScanCorpus,
  type NativeCorpusDiff,
  type NativeSessionIndexStoreHandle,
} from "./native.ts";

/** One stored Session's cached list entry. */
export interface Row {
  header: { id: string; [key: string]: unknown };
  [key: string]: unknown;
}

/** Filesystem identity of one Session's current log artifact. */
export interface ArtifactIdentity {
  size: number;
  mtime: number;
}

/** Sentinel `size` persisted in `files` for an unreadable/unsupported artifact at this `mtime`. */
export const SKIPPED_ARTIFACT_SIZE = -1;

/** @param identity - stored artifact identity, if any. @returns whether the artifact was skipped as unreadable/unsupported. */
export function isSkippedIdentity(identity: ArtifactIdentity | undefined): boolean {
  return identity !== undefined && identity.size === SKIPPED_ARTIFACT_SIZE;
}

/** @param identities - stored artifact identities. @returns how many entries are skipped sentinels. */
export function countSkippedIdentities(identities: ReadonlyMap<string, ArtifactIdentity>): number {
  let count = 0;
  for (const identity of identities.values()) {
    if (identity.size === SKIPPED_ARTIFACT_SIZE) count += 1;
  }
  return count;
}

/**
 * Whether every walked corpus artifact is accounted for by either a cached row
 * or a skipped-artifact marker, with no leftover removed entries.
 * @param rows - cached valid snapshots.
 * @param identities - cached artifact identities (including skipped sentinels).
 * @param walked - live corpus walk result.
 * @returns true when the index covers the walked corpus completely.
 */
export function isIndexComplete(
  rows: ReadonlyMap<string, Row>,
  identities: ReadonlyMap<string, ArtifactIdentity>,
  walked: ReadonlyMap<string, ArtifactIdentity>,
): boolean {
  if (identities.size !== walked.size) return false;
  for (const id of walked.keys()) {
    if (!rows.has(id) && !isSkippedIdentity(identities.get(id))) return false;
  }
  for (const id of rows.keys()) {
    if (!walked.has(id)) return false;
  }
  return true;
}

interface IndexState {
  db?: DatabaseSync;
  nativeStore?: NativeSessionIndexStoreHandle;
  nativeStoreAttempted?: boolean;
  /** Whether the persistence provider currently holds an active claim on `nativeStore`. */
  persistenceOwnsNative?: boolean;
  /** Reference count of external borrowers (e.g. `FrameIndex`) sharing `nativeStore`. */
  nativeExternalRefs: number;
  rows?: Map<string, Row>;
  identities?: Map<string, ArtifactIdentity>;
  listed: number;
  refreshed: number;
  fellBack: number;
  /** Last time the corpus identity walk found no change. */
  catalogCheckedAt?: number;
  /** Last completed corpus walk for the full listing. */
  listCheckedAt?: number;
  /** Short-lived coalesced corpus walk shared between `listCatalog()` fallthrough and `list()`. */
  lastWalk?: { at: number; root: string; result: Map<string, ArtifactIdentity> };
  /** Short-lived coalesced native diff shared between `listCatalog()` fallthrough and `list()`. */
  lastNativeDiff?: { at: number; root: string; result: NativeCorpusDiff };
}

const STATES = new Map<string, IndexState>();

const DDL = [
  `CREATE TABLE IF NOT EXISTS rows (
     session_id TEXT PRIMARY KEY,
     record_json TEXT NOT NULL
   ) STRICT`,
  `CREATE TABLE IF NOT EXISTS files (
     session_id TEXT PRIMARY KEY,
     size INTEGER NOT NULL,
     mtime REAL NOT NULL
   ) STRICT`,
  `CREATE INDEX IF NOT EXISTS rows_origin
     ON rows(json_extract(record_json, '$.header.origin'))`,
];

/** Diagnostics stay off unless `DSH_SESSION_INDEX_DEBUG` is set. */
export const debug = (...parts: unknown[]): void => {
  if (process.env.DSH_SESSION_INDEX_DEBUG === undefined) return;
  console.log("[session-optimize]", ...parts);
};

/**
 * @param key - index path that identifies one state bucket.
 * @returns the mutable state for that bucket.
 */
export function stateFor(key: string): IndexState {
  let state = STATES.get(key);
  if (state === undefined) {
    state = { nativeExternalRefs: 0, listed: 0, refreshed: 0, fellBack: 0 };
    STATES.set(key, state);
  }
  return state;
}

function ensureNativeIndexHandle(
  indexPath: string,
  state: IndexState,
): NativeSessionIndexStoreHandle | undefined {
  if (state.nativeStore !== undefined) return state.nativeStore;
  if (state.nativeStoreAttempted === true) return undefined;
  state.nativeStoreAttempted = true;
  try {
    state.nativeStore = createNativeSessionIndexStore(indexPath);
  } catch (error) {
    debug("native index open failed:", String((error as Error)?.message ?? error));
    state.nativeStore = undefined;
  }
  return state.nativeStore;
}

/**
 * Open or reuse the Rust SQLite session-index handle for this bucket, avoiding
 * resident 11k-row V8 `Map` copies whenever the native addon is active.
 */
export function openNativeIndex(
  indexPath: string,
  state: IndexState,
): NativeSessionIndexStoreHandle | undefined {
  const handle = ensureNativeIndexHandle(indexPath, state);
  if (handle !== undefined) {
    state.persistenceOwnsNative = true;
  }
  return handle;
}

/**
 * Borrow a ref-counted handle to the shared Rust SQLite session-index store for
 * `indexPath` (used by `FrameIndex` so listing and frame tables share one SQLite
 * connection without closing each other's handle).
 * @param indexPath - SQLite index path shared with persistence.
 * @returns the shared handle, or undefined when native is unavailable.
 */
export function acquireNativeIndex(indexPath: string): NativeSessionIndexStoreHandle | undefined {
  const existed = STATES.has(indexPath);
  const state = stateFor(indexPath);
  const handle = ensureNativeIndexHandle(indexPath, state);
  if (handle === undefined) {
    if (!existed && !state.persistenceOwnsNative && state.nativeExternalRefs <= 0) {
      STATES.delete(indexPath);
    }
    return undefined;
  }
  state.nativeExternalRefs += 1;
  return handle;
}

/**
 * Release one external borrower reference obtained via {@link acquireNativeIndex}.
 * Closes the underlying native store and removes the bucket once neither
 * persistence nor any external borrower retains it.
 * @param indexPath - SQLite index path previously acquired.
 */
export function releaseNativeIndex(indexPath: string): void {
  const state = STATES.get(indexPath);
  if (state === undefined) return;
  if (state.nativeExternalRefs > 0) {
    state.nativeExternalRefs -= 1;
  }
  if (state.nativeExternalRefs <= 0 && state.persistenceOwnsNative !== true) {
    try {
      state.nativeStore?.close();
    } catch {
      // Closing an already-closed native handle is not an error worth surfacing.
    }
    state.nativeStore = undefined;
    state.nativeStoreAttempted = undefined;
    if (
      state.db === undefined &&
      state.rows === undefined &&
      state.identities === undefined &&
      state.listed === 0 &&
      state.refreshed === 0 &&
      state.fellBack === 0
    ) {
      STATES.delete(indexPath);
    }
  }
}

/** Close and remove one index bucket from the in-memory registry. */
export function disposeState(key: string): void {
  const state = STATES.get(key);
  if (state === undefined) return;
  state.persistenceOwnsNative = false;
  try {
    state.db?.close();
  } catch {
    // Closing an already-closed handle is not an error worth surfacing.
  }
  state.db = undefined;
  state.rows = undefined;
  state.identities = undefined;
  state.catalogCheckedAt = undefined;
  state.listCheckedAt = undefined;
  state.lastWalk = undefined;
  state.lastNativeDiff = undefined;
  state.listed = 0;
  state.refreshed = 0;
  state.fellBack = 0;
  if (state.nativeExternalRefs > 0) {
    // An active external borrower (e.g. FrameIndex) still holds this native store;
    // releaseNativeIndex() will close the handle and drop the bucket when it finishes.
    return;
  }
  try {
    state.nativeStore?.close();
  } catch {
    // Closing an already-closed native handle is not an error worth surfacing.
  }
  state.nativeStore = undefined;
  state.nativeStoreAttempted = undefined;
  STATES.delete(key);
}

/** @param key - index path bucket. @returns counters for diagnostics and probes. */
export function statsFor(key: string): {
  listed: number;
  refreshed: number;
  fellBack: number;
  cachedRows: number;
} {
  const state = stateFor(key);
  let cachedRows = state.rows?.size ?? 0;
  if (state.nativeStore !== undefined) {
    try {
      cachedRows = state.nativeStore.cachedRowCountSync();
    } catch {
      // Keep fallback count if native handle closed.
    }
  }
  return {
    listed: state.listed,
    refreshed: state.refreshed,
    fellBack: state.fellBack,
    cachedRows,
  };
}

/**
 * Walk the corpus and record each stored Session's current artifact identity.
 *
 * Synchronous on purpose: 9,694 `stat` calls through the shared libuv pool measured
 * 1.2–7 s inside the running server, versus ~195 ms of blocking syscalls, and the
 * listing is a request-scoped read.
 * @param root - the JSONL backend's session root.
 * @param signal - optional cancellation checked between directories.
 * @returns session id to artifact identity, for one artifact per Session.
 */
export function scanCorpus(root: string, signal?: AbortSignal): Map<string, ArtifactIdentity> {
  const identities = new Map<string, ArtifactIdentity>();
  let workspaceEntries;
  try {
    workspaceEntries = readdirSync(root, { withFileTypes: true });
  } catch {
    return identities;
  }
  for (const workspace of workspaceEntries) {
    signal?.throwIfAborted?.();
    if (!workspace.isDirectory()) continue;
    const workspacePath = join(root, workspace.name);
    let sessionEntries;
    try {
      sessionEntries = readdirSync(workspacePath, { withFileTypes: true });
    } catch {
      continue;
    }
    for (const session of sessionEntries) {
      if (!session.isDirectory()) continue;
      const sessionPath = join(workspacePath, session.name);
      let artifact: { size: number; mtime: number } | undefined;
      let files;
      try {
        files = readdirSync(sessionPath, { withFileTypes: true });
      } catch {
        continue;
      }
      for (const file of files) {
        if (!file.isFile() || !/^session\..*\.jsonl(\.zstd)?$/.test(file.name)) continue;
        try {
          const stats = statSync(join(sessionPath, file.name));
          const candidate = { size: stats.size, mtime: stats.mtimeMs };
          if (artifact === undefined || candidate.mtime > artifact.mtime) artifact = candidate;
        } catch {
          continue;
        }
      }
      if (artifact !== undefined) identities.set(session.name, artifact);
    }
  }
  return identities;
}

/**
 * Walk the corpus asynchronously using the Rust N-API parallel thread pool when
 * available (zero Node.js event-loop blocking), falling back to {@link scanCorpus}.
 * @param root - the JSONL backend's session root.
 * @param signal - optional cancellation checked before and after the walk.
 * @returns session id to artifact identity, for one artifact per Session.
 */
export async function scanCorpusAsync(
  root: string,
  signal?: AbortSignal,
): Promise<Map<string, ArtifactIdentity>> {
  signal?.throwIfAborted?.();
  const nativeEntries = await nativeScanCorpus(root);
  signal?.throwIfAborted?.();
  if (nativeEntries !== undefined) {
    const identities = new Map<string, ArtifactIdentity>();
    for (const entry of nativeEntries) {
      identities.set(entry.id, { size: entry.size, mtime: entry.mtime });
    }
    return identities;
  }
  return scanCorpus(root, signal);
}

function openIndex(indexPath: string, state: IndexState): DatabaseSync {
  if (state.db !== undefined) return state.db;
  mkdirSync(dirname(indexPath), { recursive: true });
  const db = new DatabaseSync(indexPath);
  db.exec("PRAGMA journal_mode = WAL");
  db.exec("PRAGMA busy_timeout = 2000");
  for (const statement of DDL) db.exec(statement);
  state.db = db;
  return db;
}

/**
 * Read the catalog rows through SQL, optionally excluding subagent Sessions.
 * @param indexPath - index database path.
 * @param state - bucket state owning the database handle.
 * @param includeSubagents - keep `origin: "subagent"` rows.
 * @returns parsed snapshots, or undefined when the database is unavailable.
 */
export function catalogRows(
  indexPath: string,
  state: IndexState,
  includeSubagents: boolean,
): Row[] | undefined {
  try {
    const db = openIndex(indexPath, state);
    const statement = includeSubagents
      ? "SELECT record_json FROM rows"
      : "SELECT record_json FROM rows WHERE COALESCE(json_extract(record_json, '$.header.origin'), '') != 'subagent'";
    const rows: Row[] = [];
    for (const record of db.prepare(statement).all() as Array<{ record_json: string }>) {
      try {
        rows.push(JSON.parse(record.record_json) as Row);
      } catch {
        // One unreadable row costs one Session, not the listing.
      }
    }
    return rows;
  } catch {
    return undefined;
  }
}

/**
 * Read the cached rows and identities into memory.
 * @param indexPath - index database path.
 * @param state - bucket state to populate; a malformed index leaves it empty.
 */
export function loadIndex(indexPath: string, state: IndexState): void {
  const rows = new Map<string, Row>();
  const identities = new Map<string, ArtifactIdentity>();
  try {
    const db = openIndex(indexPath, state);
    for (const record of db.prepare("SELECT session_id, record_json FROM rows").all() as Array<{
      session_id: string;
      record_json: string;
    }>) {
      try {
        rows.set(record.session_id, JSON.parse(record.record_json) as Row);
      } catch {
        // A single unreadable row costs one Session, not the index.
      }
    }
    for (const file of db.prepare("SELECT session_id, size, mtime FROM files").all() as Array<{
      session_id: string;
      size: number;
      mtime: number;
    }>) {
      identities.set(file.session_id, { size: file.size, mtime: file.mtime });
    }
  } catch {
    rows.clear();
    identities.clear();
  }
  state.rows = rows;
  state.identities = identities;
}

/**
 * Replace the stored rows and identities in one transaction.
 * @param indexPath - index database path.
 * @param state - bucket state owning the live maps.
 * @param rows - rows to store, keyed by Session id.
 * @param identities - artifact identities to store for those rows.
 * @returns true when the SQLite transaction committed.
 */
export function persistIndex(
  indexPath: string,
  state: IndexState,
  rows: Map<string, Row>,
  identities: Map<string, ArtifactIdentity>,
): boolean {
  try {
    const db = openIndex(indexPath, state);
    db.exec("BEGIN");
    db.exec("DELETE FROM rows");
    db.exec("DELETE FROM files");
    const insertRow = db.prepare("INSERT INTO rows (session_id, record_json) VALUES (?, ?)");
    for (const [id, row] of rows) insertRow.run(id, JSON.stringify(row));
    const insertFile = db.prepare("INSERT INTO files (session_id, size, mtime) VALUES (?, ?, ?)");
    for (const [id, identity] of identities) insertFile.run(id, identity.size, identity.mtime);
    db.exec("COMMIT");
    state.rows = rows;
    state.identities = identities;
    return true;
  } catch (error) {
    debug("persist failed:", String((error as Error)?.message ?? error));
    try {
      state.db?.exec("ROLLBACK");
    } catch {
      // A failed rollback leaves the previous committed state in place.
    }
    state.catalogCheckedAt = undefined;
    state.listCheckedAt = undefined;
    state.lastWalk = undefined;
    if (state.rows === rows || state.identities === identities) {
      state.rows = undefined;
      state.identities = undefined;
    }
    return false;
  }
}

/**
 * Incrementally apply changed and removed rows in one short SQLite transaction
 * instead of deleting and re-inserting all 11k+ rows on every single change.
 * @param indexPath - index database path.
 * @param state - bucket state owning the live maps.
 * @param rows - updated full row map.
 * @param identities - updated full identity map.
 * @param changed - session ids whose row or identity changed.
 * @param removed - session ids removed from the corpus.
 * @returns true when the SQLite transaction committed.
 */
export function persistIndexDelta(
  indexPath: string,
  state: IndexState,
  rows: Map<string, Row>,
  identities: Map<string, ArtifactIdentity>,
  changed: readonly string[],
  removed: readonly string[],
): boolean {
  try {
    const db = openIndex(indexPath, state);
    db.exec("BEGIN");
    if (removed.length > 0) {
      const delRow = db.prepare("DELETE FROM rows WHERE session_id = ?");
      const delFile = db.prepare("DELETE FROM files WHERE session_id = ?");
      for (const id of removed) {
        delRow.run(id);
        delFile.run(id);
      }
    }
    if (changed.length > 0) {
      const upsertRow = db.prepare(
        "INSERT OR REPLACE INTO rows (session_id, record_json) VALUES (?, ?)",
      );
      const delRow = db.prepare("DELETE FROM rows WHERE session_id = ?");
      const upsertFile = db.prepare(
        "INSERT OR REPLACE INTO files (session_id, size, mtime) VALUES (?, ?, ?)",
      );
      for (const id of changed) {
        const row = rows.get(id);
        if (row !== undefined) upsertRow.run(id, JSON.stringify(row));
        else delRow.run(id);
        const identity = identities.get(id);
        if (identity !== undefined) upsertFile.run(id, identity.size, identity.mtime);
      }
    }
    db.exec("COMMIT");
    state.rows = rows;
    state.identities = identities;
    return true;
  } catch (error) {
    debug("persist delta failed:", String((error as Error)?.message ?? error));
    try {
      state.db?.exec("ROLLBACK");
    } catch {
      // A failed rollback leaves the previous committed state in place.
    }
    state.catalogCheckedAt = undefined;
    state.listCheckedAt = undefined;
    state.lastWalk = undefined;
    if (state.rows === rows || state.identities === identities) {
      state.rows = undefined;
      state.identities = undefined;
    }
    return false;
  }
}

/**
 * Update or delete one Session's cached row and identity in SQLite first, then
 * mirror the change into the live in-memory maps only after `COMMIT` succeeds.
 * @param indexPath - index database path.
 * @param state - bucket state owning the live maps.
 * @param id - session id to update or remove.
 * @param row - replacement snapshot, or undefined to delete.
 * @param identity - replacement artifact identity, or undefined to delete.
 * @returns true when the SQLite transaction committed.
 */
export function persistSingleRow(
  indexPath: string,
  state: IndexState,
  id: string,
  row: Row | undefined,
  identity: ArtifactIdentity | undefined,
): boolean {
  try {
    const db = openIndex(indexPath, state);
    db.exec("BEGIN");
    if (row !== undefined) {
      db.prepare("INSERT OR REPLACE INTO rows (session_id, record_json) VALUES (?, ?)").run(
        id,
        JSON.stringify(row),
      );
    } else {
      db.prepare("DELETE FROM rows WHERE session_id = ?").run(id);
    }
    if (identity !== undefined) {
      db.prepare("INSERT OR REPLACE INTO files (session_id, size, mtime) VALUES (?, ?, ?)").run(
        id,
        identity.size,
        identity.mtime,
      );
    } else {
      db.prepare("DELETE FROM files WHERE session_id = ?").run(id);
    }
    db.exec("COMMIT");
    if (state.rows !== undefined) {
      if (row !== undefined) state.rows.set(id, row);
      else state.rows.delete(id);
    }
    if (state.identities !== undefined) {
      if (identity !== undefined) state.identities.set(id, identity);
      else state.identities.delete(id);
    }
    return true;
  } catch (error) {
    debug("persist single row failed:", String((error as Error)?.message ?? error));
    try {
      state.db?.exec("ROLLBACK");
    } catch {
      // A failed rollback leaves the previous committed state in place.
    }
    state.catalogCheckedAt = undefined;
    state.listCheckedAt = undefined;
    state.lastWalk = undefined;
    return false;
  }
}
