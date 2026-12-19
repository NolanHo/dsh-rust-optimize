// Row-filtering session-query provider with Rust N-API FTS5 acceleration and
// off-heap Zstandard cold Session cache.
//
// The listing path does not need subagent child Sessions: the workspace tree
// hides them and the parent's `subagentCatalog` projection carries their
// identities. Side conversations (`origin: "side"`) and rewind children
// (`origin: "rewind"`) stay in `listSessions` so sidechat/workspace clients can
// resolve them; `ui-workspace` hides `side` from the sidebar and
// `sessionController.search()` excludes both `subagent` and `side`. The filter
// lives on the public `listSessions` method so the cold-read `load` path (which
// resolves children by id through the inherited corpus) keeps working unchanged.
import { Service, type Context } from "@deepseek-ai/cordis";
import { SessionLogOffset, interruptedTurnClosers } from "@deepseek-ai/dsh-session";
import type {
  SessionEvent,
  SessionHeader,
  SessionId,
  SessionLogOffset as SessionLogOffsetType,
} from "@deepseek-ai/dsh-session";
import { ReadonlyArraySessionData } from "@deepseek-ai/dsh-session-data";
import type { ReadonlySessionData } from "@deepseek-ai/dsh-session-data";
import type { SessionPersistenceRevision } from "@deepseek-ai/dsh-session-persistence";
import type { ProjectionSnapshot } from "@deepseek-ai/dsh-session-projection";
import SessionQueryEngine, {
  SESSION_QUERY_DEFAULT_PERSISTED_INSPECT_CONCURRENCY,
  SESSION_QUERY_DEFAULT_PREPARED_SESSION_CACHE_SIZE,
  SESSION_QUERY_READ_WINDOW_MAX,
  SessionQueryError,
} from "@deepseek-ai/dsh-session-query";
import type {
  SessionEventSearchPage,
  SessionEventSearchRequest,
  SessionObservation,
  SessionObservationOptions,
  SessionRecord,
  SessionSearchExecContext,
  SessionSearchHit,
  SessionSearchPage,
  SessionSearchRequest,
} from "@deepseek-ai/dsh-session-query";
import {
  SESSION_QUERY_SQLITE_DEFAULT_LIMIT,
  SESSION_QUERY_SQLITE_MAX_LIMIT,
  SESSION_QUERY_SQLITE_SNIPPET_CHARS,
  SqliteSessionQueryEngine,
} from "@deepseek-ai/dsh-session-query-sqlite";
import type { Config as SqliteConfig } from "@deepseek-ai/dsh-session-query-sqlite";
import type {} from "@deepseek-ai/dsh-workspace";
import z from "@deepseek-ai/schemastery";
import {
  createNativeColdCache,
  createNativeSessionSearchEngine,
  type NativeColdCacheHandle,
  type NativeColdCacheStats,
} from "./native.ts";
import { NativeSearchAdapter } from "./native-search.ts";

/** Default off-heap Zstandard-compressed cold observation cache budget (64 MiB). */
export const DEFAULT_COLD_CACHE_MAX_BYTES = 64 * 1024 * 1024;

// Schemastery has no schema composition, so the base provider's fields are
// restated here. They are part of the mounted row's config contract; a change
// in the upstream schema must be mirrored in this block.
/** Base query configuration plus the listing row classes and native cache settings. */
export const Config = z.object({
  path: z.string().required(),
  openAt: z.union(["startup", "first-search", "never"] as const).default("startup"),
  journalMode: z.union(["wal", "delete", "truncate", "persist"] as const).default("wal"),
  defaultLimit: z
    .number()
    .step(1)
    .min(1)
    .max(SESSION_QUERY_SQLITE_MAX_LIMIT)
    .default(SESSION_QUERY_SQLITE_DEFAULT_LIMIT),
  maxLimit: z
    .number()
    .step(1)
    .min(1)
    .max(SESSION_QUERY_SQLITE_MAX_LIMIT)
    .default(SESSION_QUERY_SQLITE_MAX_LIMIT),
  snippetChars: z.number().step(1).min(1).default(SESSION_QUERY_SQLITE_SNIPPET_CHARS),
  readWindowMax: z.number().step(1).min(0).default(SESSION_QUERY_READ_WINDOW_MAX),
  persistedReadConcurrency: z
    .number()
    .step(1)
    .min(1)
    .max(Number.MAX_SAFE_INTEGER)
    .default(SESSION_QUERY_DEFAULT_PERSISTED_INSPECT_CONCURRENCY),
  preparedSessionCacheSize: z
    .number()
    .step(1)
    .min(1)
    .max(Number.MAX_SAFE_INTEGER)
    .default(SESSION_QUERY_DEFAULT_PREPARED_SESSION_CACHE_SIZE),
  /** Keep `origin: "subagent"` Sessions in `listSessions`. */
  includeSubagents: z.boolean().default(false),
  /** Drop Sessions the workspace registry marks archived. */
  hideArchived: z.boolean().default(true),
  /** Bounded off-heap Rust Zstandard cache byte budget (`0` disables off-heap caching). */
  coldCacheMaxBytes: z
    .number()
    .step(1)
    .min(0)
    .max(Number.MAX_SAFE_INTEGER)
    .default(DEFAULT_COLD_CACHE_MAX_BYTES),
});

/** The extended loader configuration. */
export interface OptimizeConfig extends SqliteConfig {
  readonly includeSubagents?: boolean;
  readonly hideArchived?: boolean;
  readonly coldCacheMaxBytes?: number;
}

interface RowFilter {
  readonly includeSubagents: boolean;
  readonly hideArchived: boolean;
}

interface HotPreparedEntry {
  readonly persistedEventCount: SessionLogOffsetType;
  readonly persistenceIdentity: symbol;
  readonly revision: SessionPersistenceRevision;
  readonly data: ReadonlySessionData;
  readonly events: readonly SessionEvent[];
  refs: number;
}

/** Keeps the SQLite search contract off the event loop and narrows the public listing surface. */
export default class OptimizedSessionQuery extends SqliteSessionQueryEngine {
  static override Config = Config;

  private readonly rowFilter: RowFilter;
  /** Single-flight gates for concurrent cold `observeSession` decodes. */
  private readonly inflightObservations = new Map<string, Promise<void>>();
  /** Optional Rust SQLite FTS5 adapter; absent when native is unavailable or disabled. */
  private readonly nativeSearch: NativeSearchAdapter | undefined;
  /** Optional off-heap Zstandard cold payload cache; absent when native is unavailable or budget is 0. */
  private readonly coldCache: NativeColdCacheHandle | undefined;
  /** Bounded hot V8-heap LRU cache paired with the off-heap Rust cold cache. */
  private readonly hotPreparedCache = new Map<SessionId, HotPreparedEntry>();
  private readonly hotCacheCapacity: number;

  /**
   * @param ctx - owning plugin context.
   * @param config - base query settings plus the row filter and off-heap cache budget.
   */
  constructor(ctx: Context, config: OptimizeConfig) {
    super(ctx, config);
    this.rowFilter = {
      includeSubagents: config.includeSubagents ?? false,
      hideArchived: config.hideArchived ?? true,
    };
    this.hotCacheCapacity = this.config.preparedSessionCacheSize;
    const coldBudget = config.coldCacheMaxBytes ?? DEFAULT_COLD_CACHE_MAX_BYTES;
    this.coldCache = coldBudget > 0 ? createNativeColdCache(coldBudget) : undefined;

    const nativeEngine = createNativeSessionSearchEngine();
    if (nativeEngine !== undefined) {
      this.nativeSearch = new NativeSearchAdapter(
        ctx,
        {
          path: this.config.path,
          openAt: this.config.openAt,
          journalMode: this.config.journalMode,
          defaultLimit: this.config.defaultLimit,
          maxLimit: this.config.maxLimit,
          snippetChars: this.config.snippetChars,
        },
        nativeEngine,
      );
    }
  }

  /** @returns whether the Rust SQLite FTS5 search engine is active on this instance. */
  get isNativeSearchActive(): boolean {
    return this.nativeSearch !== undefined;
  }

  /** @returns off-heap Rust cold cache statistics, or undefined when inactive. */
  get coldCacheStats(): NativeColdCacheStats | undefined {
    return this.coldCache?.stats();
  }

  /** Initialize projections and eagerly open only the active search backend when `openAt === "startup"`. */
  protected override async [Service.init](): Promise<void> {
    if (this.nativeSearch === undefined) {
      await super[Service.init]();
      return;
    }
    // Register the base `SessionQueryEngine` list-metadata projection without
    // opening `node:sqlite` on the same database file owned by the Rust engine.
    const baseInit = Reflect.get(SessionQueryEngine.prototype, Service.init) as (
      this: SessionQueryEngine,
    ) => Promise<void>;
    await baseInit.call(this);
    await this.nativeSearch.init();
  }

  override async searchSessions(
    request: SessionSearchRequest,
    exec?: SessionSearchExecContext,
  ): Promise<SessionSearchPage<SessionSearchHit>> {
    if (this.nativeSearch !== undefined) {
      return this.nativeSearch.searchSessions(request, exec);
    }
    return super.searchSessions(request, exec);
  }

  override async searchEvents(
    request: SessionEventSearchRequest,
    exec?: SessionSearchExecContext,
  ): Promise<SessionEventSearchPage> {
    if (this.nativeSearch !== undefined) {
      return this.nativeSearch.searchEvents(request, exec);
    }
    return super.searchEvents(request, exec);
  }

  override async close(): Promise<void> {
    this.hotPreparedCache.clear();
    this.coldCache?.clear();
    if (this.nativeSearch !== undefined) {
      await this.nativeSearch.close();
    }
    await super.close();
  }

  /**
   * Coalesce concurrent cold `observeSession` reads for the same Session so
   * parallel callers (e.g. `commands.list` + `skills.list` + `subagents`) do
   * not decode and validate a multi-hundred-MB log twice simultaneously.
   * When native is available, accelerates cold JSONL reloads through the bounded
   * off-heap Rust Zstandard cache so small V8 `preparedSessionCacheSize` stays fast.
   * @param sessionId - logical Session identity.
   * @param options - cancellation and projection selection.
   * @returns a caller-owned observation lease.
   */
  override async observeSession(
    sessionId: SessionId,
    options: SessionObservationOptions = {},
  ): Promise<SessionObservation> {
    const signal = options.signal;
    throwIfObservationAborted(signal);
    if (this.ctx.sessions.get(sessionId) !== undefined) {
      return super.observeSession(sessionId, options);
    }
    const key = `${sessionId}\0${options.projectionMode ?? "all"}`;
    const active = this.inflightObservations.get(key);
    if (active !== undefined) {
      await waitWithAbort(active, signal);
      return this.observeColdWithCache(sessionId, options);
    }
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    this.inflightObservations.set(key, gate);
    try {
      return await this.observeColdWithCache(sessionId, options);
    } finally {
      if (this.inflightObservations.get(key) === gate) {
        this.inflightObservations.delete(key);
      }
      release();
    }
  }

  /**
   * List the Sessions this deployment shows, newest first.
   * @param signal - optional cancellation for the persistence listing.
   * @returns the inherited records with excluded row classes removed.
   */
  override async listSessions(signal?: AbortSignal): Promise<SessionRecord[]> {
    signal?.throwIfAborted();
    const registry = this.ctx.get("workspaceRegistry");
    const archived =
      this.rowFilter.hideArchived && registry !== undefined
        ? new Set<SessionId>(registry.archivedSessionIds)
        : undefined;

    // Fast path: when subagents are excluded, read only root rows directly from
    // the SQL catalog instead of cloning and sorting 10k+ subagent records.
    if (!this.rowFilter.includeSubagents) {
      const persistence = this.ctx.get("sessionPersistence") as
        | {
            listCatalog?(options?: { includeSubagents?: boolean; signal?: AbortSignal }): Promise<
              | readonly {
                  readonly header: SessionRecord["header"];
                  readonly formatStatus?: SessionRecord["formatStatus"];
                }[]
              | undefined
            >;
          }
        | undefined;
      if (typeof persistence?.listCatalog === "function") {
        const catalog = await persistence.listCatalog({
          includeSubagents: false,
          signal,
        });
        signal?.throwIfAborted();
        if (catalog !== undefined) {
          const byId = new Map<SessionId, SessionRecord>();
          for (const { header, formatStatus } of catalog) {
            if (header.origin === "subagent") continue;
            if (archived !== undefined && archived.has(header.id)) continue;
            byId.set(header.id, {
              header,
              live: false,
              persisted: true,
              ...(formatStatus === undefined ? {} : { formatStatus }),
            });
          }
          for (const session of this.ctx.sessions.list()) {
            if (session.header.origin === "subagent") continue;
            if (archived !== undefined && archived.has(session.id)) continue;
            const durable = byId.get(session.id);
            byId.set(session.id, {
              header: structuredClone(session.header),
              live: true,
              persisted: durable !== undefined,
              formatStatus: "current",
            });
          }
          return [...byId.values()].sort(
            (left, right) =>
              right.header.createdAt - left.header.createdAt ||
              left.header.id.localeCompare(right.header.id),
          );
        }
      }
    }

    const records = await super.listSessions(signal);
    return records.filter((record) => {
      if (!this.rowFilter.includeSubagents && record.header.origin === "subagent") return false;
      if (archived !== undefined && archived.has(record.header.id)) return false;
      return true;
    });
  }

  private async observeColdWithCache(
    sessionId: SessionId,
    options: SessionObservationOptions,
  ): Promise<SessionObservation> {
    const signal = options.signal;
    const projectionMode = options.projectionMode ?? "all";
    throwIfObservationAborted(signal);
    if (this.ctx.sessions.get(sessionId) !== undefined) {
      return super.observeSession(sessionId, options);
    }
    if (this.coldCache === undefined) {
      return super.observeSession(sessionId, options);
    }
    const persistence = this.ctx.get("sessionPersistence");
    const sessionData = this.ctx.get("sessionData");
    if (persistence === undefined || sessionData === undefined) {
      return super.observeSession(sessionId, options);
    }

    let snapshot;
    try {
      snapshot = await persistence.stat(sessionId, signal === undefined ? undefined : { signal });
    } catch {
      return super.observeSession(sessionId, options);
    }
    throwIfObservationAborted(signal);
    if (this.ctx.sessions.get(sessionId) !== undefined) {
      return super.observeSession(sessionId, options);
    }
    if (
      snapshot === undefined ||
      snapshot.header.id !== sessionId ||
      snapshot.formatStatus !== "current" ||
      snapshot.location?.kind !== "jsonl" ||
      snapshot.header.isSeeded
    ) {
      return super.observeSession(sessionId, options);
    }

    let entry = this.getHotEntry(persistence.identity, sessionId, snapshot.revision);
    if (entry === undefined) {
      const cacheRevision = `${snapshot.revision}\0${snapshot.location.path}`;
      let loaded;
      try {
        loaded = await this.coldCache.getOrLoadJsonlAsync(
          sessionId,
          cacheRevision,
          snapshot.location.path,
        );
      } catch {
        return super.observeSession(sessionId, options);
      }
      throwIfObservationAborted(signal);
      if (this.ctx.sessions.get(sessionId) !== undefined) {
        return super.observeSession(sessionId, options);
      }
      if (loaded === null) {
        return super.observeSession(sessionId, options);
      }

      let parsedHeader: unknown;
      let rawEvents: unknown;
      try {
        parsedHeader = JSON.parse(loaded.headerJson);
        rawEvents = JSON.parse(loaded.eventsJson);
      } catch {
        this.coldCache.invalidate(sessionId);
        return super.observeSession(sessionId, options);
      }

      if (
        !matchesSnapshotHeader(parsedHeader, snapshot.header) ||
        !isValidContiguousEventArray(rawEvents)
      ) {
        this.coldCache.invalidate(sessionId);
        return super.observeSession(sessionId, options);
      }

      const closers = interruptedTurnClosers(rawEvents);
      const balanced = closers.length === 0 ? rawEvents : [...rawEvents, ...closers];
      const data = new ReadonlyArraySessionData(
        {
          header: structuredClone(snapshot.header),
          events: balanced,
          inheritedEventCount: SessionLogOffset(0),
        },
        sessionData,
      );
      entry = {
        persistedEventCount: SessionLogOffset(rawEvents.length),
        persistenceIdentity: persistence.identity,
        revision: snapshot.revision,
        data,
        // eslint-disable-next-line @typescript-eslint/no-deprecated
        events: data.snapshotEvents(),
        refs: 0,
      };
      this.storeHotEntry(sessionId, entry);
    }

    let projections: ProjectionSnapshot | undefined;
    try {
      projections =
        projectionMode === "none"
          ? undefined
          : this.ctx.get("sessionProjections")?.getProjections(entry.data);
      if (projections !== undefined && "error" in projections) throw projections.error;
    } catch (error: unknown) {
      throw new SessionQueryError(
        `failed to project session "${sessionId}": ${error instanceof Error ? error.message : "unknown error"}`,
        "SESSION_QUERY_CORRUPT_SESSION",
        { cause: error },
      );
    }

    return this.buildHotLease(sessionId, entry, projections);
  }

  private getHotEntry(
    persistenceIdentity: symbol,
    sessionId: SessionId,
    revision: SessionPersistenceRevision,
  ): HotPreparedEntry | undefined {
    const cached = this.hotPreparedCache.get(sessionId);
    if (
      cached === undefined ||
      cached.persistenceIdentity !== persistenceIdentity ||
      cached.revision !== revision
    ) {
      return undefined;
    }
    this.hotPreparedCache.delete(sessionId);
    this.hotPreparedCache.set(sessionId, cached);
    return cached;
  }

  private storeHotEntry(sessionId: SessionId, entry: HotPreparedEntry): void {
    this.hotPreparedCache.delete(sessionId);
    this.hotPreparedCache.set(sessionId, entry);
    this.evictHotPastCapacity(entry);
  }

  private evictHotPastCapacity(keep?: HotPreparedEntry): void {
    if (this.hotPreparedCache.size <= this.hotCacheCapacity) return;
    for (const [id, candidate] of this.hotPreparedCache) {
      if (candidate === keep || candidate.refs > 0) continue;
      this.hotPreparedCache.delete(id);
      if (this.hotPreparedCache.size <= this.hotCacheCapacity) return;
    }
  }

  private buildHotLease(
    sessionId: SessionId,
    entry: HotPreparedEntry,
    projections: ProjectionSnapshot | undefined,
  ): SessionObservation {
    entry.refs += 1;
    const lease = (): SessionObservation => {
      let disposed = false;
      return {
        source: "prepared",
        header: entry.data.header,
        inheritedEventCount: entry.data.inheritedEventCount,
        persistedEventCount: entry.persistedEventCount,
        events: entry.events,
        cursor: entry.events.at(-1)?.seq ?? -1,
        revision: entry.revision,
        ...(projections === undefined ? {} : { projections }),
        data: entry.data,
        retain: () => {
          if (disposed) throw new Error(`session observation "${sessionId}" is disposed`);
          entry.refs += 1;
          return lease();
        },
        [Symbol.dispose]: () => {
          if (disposed) return;
          disposed = true;
          entry.refs -= 1;
          if (entry.refs === 0) this.evictHotPastCapacity();
        },
      };
    };
    return lease();
  }
}

export { OptimizedSessionQuery };

function throwIfObservationAborted(signal: AbortSignal | undefined): void {
  if (signal?.aborted !== true) return;
  throw new SessionQueryError("session observation was aborted", "SESSION_QUERY_ABORTED", {
    cause: signal.reason,
  });
}

function matchesSnapshotHeader(raw: unknown, expected: SessionHeader): boolean {
  if (typeof raw !== "object" || raw === null || Array.isArray(raw)) return false;
  const h = raw as Record<string, unknown>;
  return (
    h.type === "session" &&
    h.id === expected.id &&
    h.version === expected.version &&
    h.createdAt === expected.createdAt &&
    h.cwd === expected.cwd &&
    h.parentSession === expected.parentSession &&
    Boolean(h.isSeeded) === expected.isSeeded &&
    (h.delegationDepth ?? 0) === (expected.delegationDepth ?? 0) &&
    h.agentPreset === expected.agentPreset
  );
}

function isValidContiguousEventArray(raw: unknown): raw is SessionEvent[] {
  if (!Array.isArray(raw)) return false;
  for (let i = 0; i < raw.length; i += 1) {
    const item = raw[i];
    if (typeof item !== "object" || item === null || Array.isArray(item)) return false;
    const candidate = item as { seq?: unknown; type?: unknown; time?: unknown };
    if (candidate.seq !== i || typeof candidate.type !== "string") return false;
    if (typeof candidate.time !== "number" || !Number.isSafeInteger(candidate.time)) return false;
  }
  return true;
}

function waitWithAbort(promise: Promise<void>, signal?: AbortSignal): Promise<void> {
  if (signal === undefined) return promise;
  if (signal.aborted) {
    return Promise.reject(
      new SessionQueryError("session observation was aborted", "SESSION_QUERY_ABORTED", {
        cause: signal.reason,
      }),
    );
  }
  return new Promise<void>((resolve, reject) => {
    const onAbort = () => {
      reject(
        new SessionQueryError("session observation was aborted", "SESSION_QUERY_ABORTED", {
          cause: signal.reason,
        }),
      );
    };
    signal.addEventListener("abort", onAbort, { once: true });
    void promise.finally(() => {
      signal.removeEventListener("abort", onAbort);
      resolve();
    });
  });
}
