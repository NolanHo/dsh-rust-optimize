// The persistence wrapper: keeps the upstream JSONL backend as the authority and
// serves `list()` from a derived index that refreshes only what changed.
//
// Why a wrapper instead of a subclass: the JSONL provider class is not exported
// (`session-persistence-jsonl` exports only `name`/`Config`/`apply`). So this class
// registers `sessionPersistence` itself, mounts the upstream plugin in an isolated
// service slot (`ctx.isolate('sessionPersistence')`), and forwards every write/read
// path to it — nothing but the listing changes.
//
// Why incremental: a corpus-wide stamp (artifact count, total bytes, newest mtime)
// invalidates on any single event append, and a Session writes events on every turn,
// so a stamp-keyed cache re-listed all 9,694 Sessions after any activity — roughly ten
// seconds per listing. The index therefore keys on each Session's own artifact
// identity and re-reads only the Sessions whose file changed.
import { stat as fsStat } from "node:fs/promises";
import type { Context } from "@deepseek-ai/cordis";
import type { SessionHeader, SessionId } from "@deepseek-ai/dsh-session";
import Schema from "@deepseek-ai/schemastery";
import SessionPersistence, {
  type SessionAccess,
  type SessionHandle,
  type SessionPersistenceCreateOptions,
  type SessionPersistenceListOptions,
  type SessionPersistenceOpenOptions,
  type SessionPersistenceSnapshot,
  type SessionPersistenceStatOptions,
} from "@deepseek-ai/dsh-session-persistence";
import * as jsonlPersistence from "@deepseek-ai/dsh-session-persistence-jsonl";
import type {
  JsonlCompression,
  JsonlSessionPersistence,
} from "@deepseek-ai/dsh-session-persistence-jsonl";
import {
  nativeTrimAllocator,
  type NativeCorpusDiff,
  type NativeIndexUpsert,
  type NativeSessionIndexStoreHandle,
} from "./native.ts";
import {
  SKIPPED_ARTIFACT_SIZE,
  catalogRows,
  debug,
  disposeState,
  isIndexComplete,
  loadIndex,
  openNativeIndex,
  persistIndex,
  persistIndexDelta,
  persistSingleRow,
  scanCorpusAsync,
  stateFor,
  statsFor,
  type ArtifactIdentity,
  type Row,
} from "./store.ts";

/** Loader schema: the JSONL backend's keys plus the index settings. */
export const Config = Schema.object({
  root: Schema.string().required(),
  compression: Schema.string(),
  listConcurrency: Schema.natural(),

  /** Absolute path of the derived index database. */
  indexPath: Schema.string().required(),
  /** Absolute session-corpus root; normally equals `root`. */
  corpusRoot: Schema.string().required(),
});

/** Loader config for {@link IndexedJsonlPersistence}. */
export interface IndexedJsonlPersistenceConfig {
  readonly root: string;
  readonly compression?: JsonlCompression;
  readonly listConcurrency?: number;
  readonly indexPath: string;
  readonly corpusRoot: string;
}

export default class IndexedJsonlPersistence extends SessionPersistence {
  /** Override the inherited loader schema so the index keys survive validation. */
  static Config = Config;

  /** Plain properties: readable through the cordis proxy, unlike `#` fields. */
  readonly listSettings: { indexPath: string; corpusRoot: string };
  readonly innerReady: Promise<JsonlSessionPersistence>;
  /** Unmaterialized `create()` snapshots tracked until flushed/appended/closed or seen on disk. */
  readonly pendingCreates = new Map<string, Row>();

  /**
   * @param ctx - owning plugin context.
   * @param config - the JSONL backend config plus the index settings.
   */
  constructor(ctx: Context, config: IndexedJsonlPersistenceConfig) {
    super(ctx);
    this.listSettings = {
      indexPath: config.indexPath,
      corpusRoot: config.corpusRoot,
    };
    // The upstream backend runs in its own service slot so both registrations can
    // coexist; every method below forwards to it once it is ready.
    const isolated = ctx.isolate("sessionPersistence");
    const fiber = isolated.plugin(jsonlPersistence, {
      root: config.root,
      ...(config.compression === undefined ? {} : { compression: config.compression }),
      ...(config.listConcurrency === undefined ? {} : { listConcurrency: config.listConcurrency }),
    });
    this.innerReady = fiber.await().then(() => {
      const inner = isolated.get("sessionPersistence") as JsonlSessionPersistence | undefined;
      if (inner === undefined)
        throw new Error("session-optimize: upstream JSONL backend did not register");
      return inner;
    });
    // Disposed after this wrapper (effects unwind last-in-first-out), so handles
    // opened through the inner backend are released before it goes away.
    ctx.effect(
      () => () => {
        void fiber.dispose().catch((error: unknown) => {
          console.error(
            "[session-optimize] inner JSONL backend dispose failed:",
            error instanceof Error ? error.message : String(error),
          );
        });
      },
      "session-optimize: inner JSONL backend",
    );
    // Release glibc startup and steady-state heap high-water marks back to the OS.
    const postBootTrim = setTimeout(() => {
      nativeTrimAllocator();
    }, 15_000);
    postBootTrim.unref?.();
    const periodicTrim = setInterval(() => {
      nativeTrimAllocator();
    }, 10 * 60_000);
    periodicTrim.unref?.();

    ctx.effect(
      () => () => {
        clearTimeout(postBootTrim);
        clearInterval(periodicTrim);
        this.pendingCreates.clear();
        disposeState(this.indexKey);
      },
      "session-optimize: index handle",
    );
  }

  /** @returns the index bucket key for this provider instance. */
  private get indexKey(): string {
    return this.listSettings.indexPath;
  }

  /** @returns index counters for diagnostics and probes. */
  get indexStats(): { listed: number; refreshed: number; fellBack: number; cachedRows: number } {
    return statsFor(this.indexKey);
  }

  /** @param header - new Session header. @param options - backend create options. */
  async create(
    header: SessionHeader,
    options?: SessionPersistenceCreateOptions,
  ): Promise<SessionHandle> {
    const inner = await this.innerReady;
    const handle = await inner.create(header, options);
    const id = String(handle?.id ?? header?.id ?? "");
    const state = stateFor(this.indexKey);
    state.catalogCheckedAt = undefined;
    state.listCheckedAt = undefined;
    state.lastWalk = undefined;
    state.lastNativeDiff = undefined;
    if (id.length === 0) return handle;

    let pendingSnapshot: Row | undefined;
    try {
      const statResult = await inner.stat(id as SessionId, { signal: options?.signal });
      if (statResult !== undefined) pendingSnapshot = statResult as unknown as Row;
    } catch {
      // Fall back to the handle's own header if stat is unavailable or rejected.
    }
    if (pendingSnapshot === undefined) {
      pendingSnapshot = { header: handle?.header ?? header } as unknown as Row;
    }
    this.pendingCreates.set(id, pendingSnapshot);
    const invalidatePending = (): void => {
      if (this.pendingCreates.delete(id)) {
        const current = stateFor(this.indexKey);
        current.catalogCheckedAt = undefined;
        current.listCheckedAt = undefined;
        current.lastWalk = undefined;
        current.lastNativeDiff = undefined;
      }
    };
    return new Proxy(handle, {
      get: (target, prop) => {
        const value = Reflect.get(target, prop, target);
        if (typeof value !== "function") return value;
        if (prop === "append" || prop === "flush") {
          return async (...args: unknown[]) => {
            const result = await value.apply(target, args);
            invalidatePending();
            return result;
          };
        }
        if (prop === "close" || prop === Symbol.asyncDispose) {
          return async (...args: unknown[]) => {
            try {
              return await value.apply(target, args);
            } finally {
              invalidatePending();
            }
          };
        }
        return value.bind(target);
      },
    });
  }

  /** @param id - Session id. @param access - read or write. @param options - cancellation. */
  async open(
    id: SessionId,
    access: SessionAccess,
    options?: SessionPersistenceOpenOptions,
  ): Promise<SessionHandle> {
    return (await this.innerReady).open(id, access, options);
  }

  /** Delegate legacy JSONL history preparation to the upstream JSONL backend. */
  async prepare(
    id: SessionId,
    signal?: AbortSignal,
  ): ReturnType<JsonlSessionPersistence["prepare"]> {
    return (await this.innerReady).prepare(id, signal);
  }

  /** Delegate stored JSONL presence checks to the upstream JSONL backend. */
  async hasStoredJsonl(id: SessionId): Promise<boolean> {
    return (await this.innerReady).hasStoredJsonl(id);
  }

  /** Flush pending durable work upstream. */
  async flush(): Promise<void> {
    await (await this.innerReady).flush();
    if (this.pendingCreates.size > 0) {
      this.pendingCreates.clear();
      const state = stateFor(this.indexKey);
      state.catalogCheckedAt = undefined;
      state.listCheckedAt = undefined;
      state.lastWalk = undefined;
      state.lastNativeDiff = undefined;
    }
  }

  /** Merge unmaterialized `create()` entries into a listing without duplicating persisted ids. */
  private mergePending(rows: readonly Row[], includeSubagents = true): Row[] {
    if (this.pendingCreates.size === 0) return [...rows];
    const seen = new Set<string>();
    const out: Row[] = [];
    for (const row of rows) {
      seen.add(row.header.id);
      out.push(row);
    }
    for (const [id, pending] of this.pendingCreates) {
      if (seen.has(id)) continue;
      if (!includeSubagents && pending.header?.origin === "subagent") continue;
      out.push(structuredClone(pending));
    }
    return out;
  }

  /** @param id - Session id. @param options - cancellation. */
  async stat(
    id: SessionId,
    options?: SessionPersistenceStatOptions,
  ): Promise<SessionPersistenceSnapshot | undefined> {
    const signal: AbortSignal | undefined = options?.signal;
    signal?.throwIfAborted?.();
    const state = stateFor(this.indexKey);
    const nativeStore = openNativeIndex(this.listSettings.indexPath, state);
    if (nativeStore !== undefined) {
      if (!this.pendingCreates.has(id)) {
        try {
          const entry = nativeStore.getRowAndIdentitySync(id);
          if (entry !== null && entry.size >= 0 && typeof entry.recordJson === "string") {
            const cachedRow = JSON.parse(entry.recordJson) as Row;
            const location = cachedRow?.location as { kind?: string; path?: string } | undefined;
            if (location?.kind === "jsonl" && typeof location.path === "string") {
              try {
                const info = await fsStat(location.path);
                signal?.throwIfAborted?.();
                if (info.size === entry.size && info.mtimeMs === entry.mtime) {
                  return cachedRow as unknown as SessionPersistenceSnapshot;
                }
              } catch {
                // File vanished or moved; fall through to the authoritative backend.
              }
            }
          }
        } catch {
          // Malformed cached row or transient error; fall through to authoritative backend.
        }
      }
      const snapshot = await (await this.innerReady).stat(id, options);
      state.catalogCheckedAt = undefined;
      state.listCheckedAt = undefined;
      state.lastWalk = undefined;
      state.lastNativeDiff = undefined;
      if (snapshot === undefined) {
        this.pendingCreates.delete(id);
        try {
          nativeStore.upsertSingleSync(id, null, null, null);
        } catch {
          // Non-fatal: cache refreshes on the next listing.
        }
        return undefined;
      }
      const snapLocation = snapshot.location as { kind?: string; path?: string } | undefined;
      if (snapLocation?.kind === "jsonl" && typeof snapLocation.path === "string") {
        this.pendingCreates.delete(id);
        try {
          const info = await fsStat(snapLocation.path);
          nativeStore.upsertSingleSync(id, JSON.stringify(snapshot), info.size, info.mtimeMs);
        } catch {
          // Non-fatal: cache refreshes on the next listing.
        }
      }
      return snapshot;
    }

    if (state.rows === undefined) loadIndex(this.listSettings.indexPath, state);
    if (!this.pendingCreates.has(id)) {
      const cachedRow = state.rows?.get(id);
      const cachedIdentity = state.identities?.get(id);
      const location = cachedRow?.location as { kind?: string; path?: string } | undefined;
      if (
        cachedRow !== undefined &&
        cachedIdentity !== undefined &&
        cachedIdentity.size >= 0 &&
        location?.kind === "jsonl" &&
        typeof location.path === "string"
      ) {
        try {
          const info = await fsStat(location.path);
          signal?.throwIfAborted?.();
          if (info.size === cachedIdentity.size && info.mtimeMs === cachedIdentity.mtime) {
            return cachedRow as unknown as SessionPersistenceSnapshot;
          }
        } catch {
          // File vanished or moved; fall through to the authoritative backend.
        }
      }
    }
    const snapshot = await (await this.innerReady).stat(id, options);
    state.catalogCheckedAt = undefined;
    state.listCheckedAt = undefined;
    state.lastWalk = undefined;
    if (snapshot === undefined) {
      this.pendingCreates.delete(id);
      if (state.rows?.has(id) || state.identities?.has(id)) {
        persistSingleRow(this.listSettings.indexPath, state, id, undefined, undefined);
      }
      return undefined;
    }
    const snapLocation = snapshot.location as { kind?: string; path?: string } | undefined;
    if (snapLocation?.kind === "jsonl" && typeof snapLocation.path === "string") {
      this.pendingCreates.delete(id);
      try {
        const info = await fsStat(snapLocation.path);
        persistSingleRow(this.listSettings.indexPath, state, id, snapshot as unknown as Row, {
          size: info.size,
          mtime: info.mtimeMs,
        });
      } catch {
        // Non-fatal: cache refreshes on the next listing.
      }
    }
    return snapshot;
  }

  /**
   * List the stored catalog through SQL, excluding subagent rows when asked.
   * Falls back to the full listing when any artifact changed so the SQL answer
   * cannot omit a new Session or keep a removed one.
   * @param options - cancellation and row-class selection.
   * @returns parsed snapshots, or undefined when the full listing must answer.
   */
  async listCatalog(options?: {
    includeSubagents?: boolean;
    signal?: AbortSignal;
  }): Promise<readonly SessionPersistenceSnapshot[] | undefined> {
    const settings = this.listSettings;
    const state = stateFor(this.indexKey);
    const signal = options?.signal;
    const includeSubagents = options?.includeSubagents ?? true;
    signal?.throwIfAborted?.();
    const nativeStore = openNativeIndex(settings.indexPath, state);
    if (nativeStore !== undefined) {
      if (state.catalogCheckedAt !== undefined && Date.now() - state.catalogCheckedAt < 5_000) {
        const rows = await readNativeCatalogRows(nativeStore, includeSubagents, signal);
        return rows === undefined
          ? undefined
          : (this.mergePending(rows, includeSubagents) as unknown as SessionPersistenceSnapshot[]);
      }
      const diff = await this.diffCorpusNativeCoalesced(
        nativeStore,
        settings.corpusRoot,
        state,
        signal,
      );
      if (!diff.exactMatch) return undefined;
      state.catalogCheckedAt = Date.now();
      const rows = await readNativeCatalogRows(nativeStore, includeSubagents, signal);
      return rows === undefined
        ? undefined
        : (this.mergePending(rows, includeSubagents) as unknown as SessionPersistenceSnapshot[]);
    }

    if (state.rows === undefined) loadIndex(settings.indexPath, state);
    // A live host calls list on every sidebar refresh. Walk the corpus at most
    // once per window; live Sessions are overlaid by the query provider, and
    // cold artifacts change only when another writer appends.
    if (state.catalogCheckedAt !== undefined && Date.now() - state.catalogCheckedAt < 5_000) {
      const rows = catalogRows(settings.indexPath, state, includeSubagents);
      return rows === undefined
        ? undefined
        : (this.mergePending(rows, includeSubagents) as unknown as SessionPersistenceSnapshot[]);
    }
    const walked = await this.walkCorpusCoalesced(settings.corpusRoot, state, signal);
    for (const id of this.pendingCreates.keys()) {
      if (walked.has(id)) this.pendingCreates.delete(id);
    }
    const cachedIdentities = state.identities ?? new Map();
    if (cachedIdentities.size !== walked.size) return undefined;
    for (const [id, identity] of walked) {
      const known = cachedIdentities.get(id);
      if (known === undefined || known.mtime !== identity.mtime) return undefined;
      if (known.size !== SKIPPED_ARTIFACT_SIZE && known.size !== identity.size) return undefined;
    }
    state.catalogCheckedAt = Date.now();
    const rows = catalogRows(settings.indexPath, state, includeSubagents);
    return rows === undefined
      ? undefined
      : (this.mergePending(rows, includeSubagents) as unknown as SessionPersistenceSnapshot[]);
  }

  /**
   * Reuse a very recent native corpus diff (<= 1.5s) so a `listCatalog()`
   * fallthrough into `list()` never walks the corpus twice back-to-back.
   */
  private async diffCorpusNativeCoalesced(
    nativeStore: NativeSessionIndexStoreHandle,
    corpusRoot: string,
    state: ReturnType<typeof stateFor>,
    signal?: AbortSignal,
  ): Promise<NativeCorpusDiff> {
    const cached = state.lastNativeDiff;
    if (
      cached !== undefined &&
      cached.root === corpusRoot &&
      Date.now() - cached.at < 1_500 &&
      this.pendingCreates.size === 0
    ) {
      return cached.result;
    }
    const pendingIds = this.pendingCreates.size > 0 ? [...this.pendingCreates.keys()] : undefined;
    const result = await nativeStore.diffCorpusAsync(corpusRoot, pendingIds);
    signal?.throwIfAborted?.();
    for (const id of result.foundPendingIds) {
      this.pendingCreates.delete(id);
    }
    state.lastNativeDiff = { at: Date.now(), root: corpusRoot, result };
    return result;
  }

  /**
   * Native Rust SQLite-backed `list()` path: keeps zero 11k-row JS `Map`s in V8.
   */
  private async listNative(
    nativeStore: NativeSessionIndexStoreHandle,
    options?: SessionPersistenceListOptions,
  ): Promise<readonly SessionPersistenceSnapshot[]> {
    const settings = this.listSettings;
    const state = stateFor(this.indexKey);
    const signal = options?.signal;
    signal?.throwIfAborted?.();
    let fetchedSnapshots: readonly SessionPersistenceSnapshot[] | undefined;
    try {
      if (state.listCheckedAt !== undefined && Date.now() - state.listCheckedAt < 5_000) {
        const rows = await readNativeCatalogRows(nativeStore, true, signal);
        if (rows !== undefined) {
          state.listed += 1;
          return this.mergePending(rows) as unknown as SessionPersistenceSnapshot[];
        }
      }
      const diff = await this.diffCorpusNativeCoalesced(
        nativeStore,
        settings.corpusRoot,
        state,
        signal,
      );
      if (diff.exactMatch) {
        const rows = await readNativeCatalogRows(nativeStore, true, signal);
        if (rows !== undefined) {
          state.listCheckedAt = Date.now();
          state.listed += 1;
          return this.mergePending(rows) as unknown as SessionPersistenceSnapshot[];
        }
      }

      const inner = await this.innerReady;
      const reconcileBulk = async (
        snapshots: readonly SessionPersistenceSnapshot[],
      ): Promise<readonly SessionPersistenceSnapshot[]> => {
        const walked = await scanCorpusAsync(settings.corpusRoot, signal);
        const byId = new Map<string, SessionPersistenceSnapshot>();
        let sawUnwalkedMaterialized = false;
        for (const snapshot of snapshots) {
          const id = snapshot.header.id as string;
          if (walked.has(id)) {
            byId.set(id, snapshot);
          } else if (snapshot.location !== undefined) {
            sawUnwalkedMaterialized = true;
          }
        }
        const entries: NativeIndexUpsert[] = [];
        for (const [id, identity] of walked) {
          const snap = byId.get(id);
          if (snap !== undefined) {
            entries.push({
              sessionId: id,
              recordJson: JSON.stringify(snap),
              size: identity.size,
              mtime: identity.mtime,
            });
          } else {
            entries.push({
              sessionId: id,
              size: SKIPPED_ARTIFACT_SIZE,
              mtime: identity.mtime,
            });
          }
        }
        nativeStore.replaceAllSync(entries);
        state.lastNativeDiff = undefined;
        if (!sawUnwalkedMaterialized) state.listCheckedAt = Date.now();
        nativeTrimAllocator();
        return snapshots;
      };

      const cachedCount = nativeStore.cachedRowCountSync();
      if (cachedCount === 0 || diff.changed.length > Math.max(128, diff.walkedCount / 4)) {
        const snapshots = await inner.list(options);
        fetchedSnapshots = snapshots;
        state.refreshed += diff.changed.length;
        state.listed += 1;
        const result = await reconcileBulk(snapshots);
        debug(`native bulk rebuild: ${result.length} Sessions in ${diff.changed.length} changed`);
        return result;
      }

      const upserts: NativeIndexUpsert[] = [];
      for (const entry of diff.changed) {
        try {
          const snapshot = await inner.stat(entry.id as SessionId, options);
          if (snapshot === undefined) {
            upserts.push({
              sessionId: entry.id,
              size: SKIPPED_ARTIFACT_SIZE,
              mtime: entry.mtime,
            });
            continue;
          }
          upserts.push({
            sessionId: entry.id,
            recordJson: JSON.stringify(snapshot),
            size: entry.size,
            mtime: entry.mtime,
          });
        } catch (error) {
          if (signal?.aborted || (error as { name?: string } | null)?.name === "AbortError") {
            throw error;
          }
          const existing = nativeStore.getRowAndIdentitySync(entry.id);
          upserts.push({
            sessionId: entry.id,
            size: SKIPPED_ARTIFACT_SIZE,
            mtime: entry.mtime,
          });
          if (existing?.size !== SKIPPED_ARTIFACT_SIZE || existing?.mtime !== entry.mtime) {
            console.error(
              "[session-optimize] stat failed for",
              entry.id,
              String((error as Error)?.message ?? error).slice(0, 200),
            );
          }
        }
      }
      nativeStore.applyDeltaSync(upserts, diff.removed);
      state.lastNativeDiff = undefined;
      state.refreshed += diff.changed.length;
      state.listed += 1;
      state.listCheckedAt = Date.now();
      const rows = await readNativeCatalogRows(nativeStore, true, signal);
      if (rows !== undefined) {
        return this.mergePending(rows) as unknown as SessionPersistenceSnapshot[];
      }
      return (await this.innerReady).list(options);
    } catch (error) {
      if (signal?.aborted === true) throw error;
      state.fellBack += 1;
      console.error(
        "[session-optimize] native persistence list fallback:",
        String(error instanceof Error ? error.message : error).slice(0, 200),
      );
      if (fetchedSnapshots !== undefined) return fetchedSnapshots;
      return (await this.innerReady).list(options);
    }
  }

  /**
   * Reuse a very recent walk (<= 1.5s) so a `listCatalog()` fallthrough into `list()`
   * never walks the 10k-session corpus twice back-to-back.
   */
  private async walkCorpusCoalesced(
    corpusRoot: string,
    state: ReturnType<typeof stateFor>,
    signal?: AbortSignal,
  ): Promise<Map<string, ArtifactIdentity>> {
    const cached = state.lastWalk;
    if (cached !== undefined && cached.root === corpusRoot && Date.now() - cached.at < 1_500) {
      return cached.result;
    }
    const result = await scanCorpusAsync(corpusRoot, signal);
    state.lastWalk = { at: Date.now(), root: corpusRoot, result };
    return result;
  }

  /**
   * List stored Sessions, answering from the index and re-reading only the Sessions
   * whose artifact changed since the last listing.
   * @param options - cancellation.
   * @returns the same snapshots the upstream backend returns.
   */
  async list(
    options?: SessionPersistenceListOptions,
  ): Promise<readonly SessionPersistenceSnapshot[]> {
    const settings = this.listSettings;
    const state = stateFor(this.indexKey);
    const nativeStore = openNativeIndex(settings.indexPath, state);
    if (nativeStore !== undefined) {
      return this.listNative(nativeStore, options);
    }
    const signal = options?.signal;
    signal?.throwIfAborted?.();
    let fetchedSnapshots: readonly SessionPersistenceSnapshot[] | undefined;
    try {
      if (state.rows === undefined) loadIndex(settings.indexPath, state);
      // A sidebar refresh can call list() repeatedly across mounted consumers.
      // Keep the same five-second corpus window as listCatalog: live Sessions are
      // overlaid by the query provider, and cold artifacts only change when a
      // writer appends.
      if (state.listCheckedAt !== undefined && Date.now() - state.listCheckedAt < 5_000) {
        state.listed += 1;
        return this.mergePending([
          ...(state.rows ?? new Map<string, Row>()).values(),
        ]) as unknown as SessionPersistenceSnapshot[];
      }
      const walked = await this.walkCorpusCoalesced(settings.corpusRoot, state, signal);
      for (const id of this.pendingCreates.keys()) {
        if (walked.has(id)) this.pendingCreates.delete(id);
      }
      // Every Session file stays in the listing: age cannot select rows here because
      // the corpus reports a stat-derived mtime whose epoch is unrelated to Date.now().
      // Callers that want fewer rows filter the listing themselves.
      const cachedRows = state.rows ?? new Map<string, Row>();
      const cachedIdentities = state.identities ?? new Map<string, ArtifactIdentity>();

      const changed: string[] = [];
      for (const [id, identity] of walked) {
        const known = cachedIdentities.get(id);
        if (known === undefined || known.mtime !== identity.mtime) {
          changed.push(id);
          continue;
        }
        // size -1 marks an artifact that failed to read at this identity: retry it only
        // when the file moves on.
        if (known.size !== SKIPPED_ARTIFACT_SIZE && known.size !== identity.size) changed.push(id);
      }
      const removed = [...cachedIdentities.keys()].filter((id) => !walked.has(id));

      if (
        changed.length === 0 &&
        removed.length === 0 &&
        isIndexComplete(cachedRows, cachedIdentities, walked)
      ) {
        state.listCheckedAt = Date.now();
        state.listed += 1;
        return this.mergePending([
          ...cachedRows.values(),
        ]) as unknown as SessionPersistenceSnapshot[];
      }

      const inner = await this.innerReady;
      const reconcileBulk = (
        snapshots: readonly SessionPersistenceSnapshot[],
      ): readonly SessionPersistenceSnapshot[] => {
        const complete = new Map<string, Row>();
        const nextIdentities = new Map<string, ArtifactIdentity>();
        let sawUnwalkedMaterialized = false;
        for (const snapshot of snapshots) {
          const id = snapshot.header.id as string;
          const identity = walked.get(id);
          if (identity !== undefined) {
            complete.set(id, snapshot as unknown as Row);
            nextIdentities.set(id, identity);
          } else if (snapshot.location !== undefined) {
            sawUnwalkedMaterialized = true;
          }
        }
        // Artifacts on disk that upstream intentionally skipped (corrupt or
        // unsupported header) are recorded with SKIPPED_ARTIFACT_SIZE so later
        // refreshes recognize them without re-invoking inner.list().
        for (const [id, identity] of walked) {
          if (!complete.has(id)) {
            nextIdentities.set(id, { size: SKIPPED_ARTIFACT_SIZE, mtime: identity.mtime });
          }
        }
        const persisted = persistIndex(settings.indexPath, state, complete, nextIdentities);
        if (persisted && !sawUnwalkedMaterialized) {
          state.listCheckedAt = Date.now();
        }
        return snapshots;
      };

      // A missing index, or a change set spanning a large share of the corpus,
      // is one bulk upstream listing. The per-Session `stat` path scans every
      // project directory for each id, so rebuilding 9,797 Sessions that way
      // measured 53 s against ~2 s for one listing.
      if (cachedIdentities.size === 0 || changed.length > Math.max(128, walked.size / 4)) {
        const snapshots = await inner.list(options);
        fetchedSnapshots = snapshots;
        state.refreshed += changed.length;
        state.listed += 1;
        const result = reconcileBulk(snapshots);
        debug(`bulk rebuild: ${result.length} Sessions in ${changed.length} changed ids`);
        return result;
      }
      const rows = new Map(cachedRows);
      const identities = new Map(cachedIdentities);
      for (const id of removed) {
        rows.delete(id);
        identities.delete(id);
      }
      for (const id of changed) {
        const identity = walked.get(id);
        if (identity === undefined) continue;
        try {
          const snapshot = await inner.stat(id as SessionId, options);
          if (snapshot === undefined) {
            rows.delete(id);
            identities.set(id, { size: SKIPPED_ARTIFACT_SIZE, mtime: identity.mtime });
            continue;
          }
          rows.set(id, snapshot as unknown as Row);
          identities.set(id, identity);
        } catch (error) {
          // Never poison an index entry or spam logs when a caller cancels the listing.
          if (signal?.aborted || (error as { name?: string } | null)?.name === "AbortError") {
            throw error;
          }
          // An unreadable Session keeps its previous row and is not re-read until its
          // artifact changes; otherwise a handful of broken logs cost every listing.
          const known = identities.get(id);
          identities.set(id, { size: SKIPPED_ARTIFACT_SIZE, mtime: identity.mtime });
          if (known?.size !== SKIPPED_ARTIFACT_SIZE || known.mtime !== identity.mtime) {
            console.error(
              "[session-optimize] stat failed for",
              id,
              String((error as Error)?.message ?? error).slice(0, 200),
            );
          }
        }
      }
      // If any walked artifact is still unaccounted for (neither cached row nor
      // recorded skipped identity), rebuild from the authoritative upstream listing.
      if (!isIndexComplete(rows, identities, walked)) {
        const snapshots = await inner.list(options);
        fetchedSnapshots = snapshots;
        state.refreshed += changed.length;
        state.listed += 1;
        state.fellBack += 1;
        const result = reconcileBulk(snapshots);
        console.error(
          `[session-optimize] incomplete index (${rows.size}/${walked.size}); served the complete upstream list`,
        );
        return result;
      }
      state.refreshed += changed.length;
      state.listed += 1;
      const persisted = persistIndexDelta(
        settings.indexPath,
        state,
        rows,
        identities,
        changed,
        removed,
      );
      if (persisted) state.listCheckedAt = Date.now();
      return this.mergePending([...rows.values()]) as unknown as SessionPersistenceSnapshot[];
    } catch (error) {
      if (signal?.aborted === true) throw error;
      state.fellBack += 1;
      console.error(
        "[session-optimize] persistence list fallback:",
        String(error instanceof Error ? error.message : error).slice(0, 200),
      );
      if (fetchedSnapshots !== undefined) return fetchedSnapshots;
      return (await this.innerReady).list(options);
    }
  }
}

async function readNativeCatalogRows(
  nativeStore: NativeSessionIndexStoreHandle,
  includeSubagents: boolean,
  signal?: AbortSignal,
): Promise<Row[] | undefined> {
  try {
    const json = await nativeStore.catalogRowsJsonAsync(includeSubagents);
    signal?.throwIfAborted?.();
    return JSON.parse(json) as Row[];
  } catch (error) {
    if (signal?.aborted === true) throw error;
    return undefined;
  }
}
