/**
 * Off-event-loop Rust SQLite FTS5 search adapter for `OptimizedSessionQuery`.
 *
 * Mirrors `@deepseek-ai/dsh-session-query-sqlite` schema v8, stability retries,
 * live-preferred shadowing, cursor pagination, and error taxonomy while moving
 * JSONL/Zstandard indexing and SQLite FTS5 execution off the Node.js event loop.
 * @module native-search
 */
import { createHash, randomUUID } from "node:crypto";
import { resolve } from "node:path";
import type { Context, Fiber } from "@deepseek-ai/cordis";
import { SESSION_FORMAT_VERSION, SessionSeq } from "@deepseek-ai/dsh-session";
import type {
  Session,
  SessionEvent,
  SessionHeader,
  SessionId,
  SessionLogOffset,
} from "@deepseek-ai/dsh-session";
import type SessionPersistence from "@deepseek-ai/dsh-session-persistence";
import type {
  SessionPersistenceRevision,
  SessionPersistenceSnapshot,
} from "@deepseek-ai/dsh-session-persistence";
import {
  SessionQueryError,
  SessionSearchCursor,
  assertSessionHeadersCompatible,
  buildSessionEventSearchDocuments,
  readColdSessionLog,
} from "@deepseek-ai/dsh-session-query";
import type {
  SessionEventSearchDocument,
  SessionEventSearchHit,
  SessionEventSearchPage,
  SessionEventSearchRequest,
  SessionSearchCursor as SessionSearchCursorValue,
  SessionSearchExecContext,
  SessionSearchHit,
  SessionSearchPage,
  SessionSearchRequest,
} from "@deepseek-ai/dsh-session-query";
import type { JournalMode } from "@deepseek-ai/dsh-session-query-sqlite";
import {
  assertFts5OuterPredicateCount,
  assertPortableBindingCount,
  buildEventWhere,
  buildSessionWhere,
  normalizeEventRequest,
  normalizeSessionRequest,
  requestFingerprint,
} from "@deepseek-ai/dsh-session-query-sqlite/src/query.ts";
import type {
  NativeHeaderInput,
  NativeIndexedPersistedRow,
  NativeJsonlIndexTarget,
  NativeLiveUpsert,
  NativePersistedUpsert,
  NativeSearchDocInput,
  NativeSearchRow,
  NativeSessionSearchEngineHandle,
  NativeSqlParam,
  NativeTargetObservation,
} from "./native.ts";

const STABLE_OBSERVATION_ATTEMPTS = 2;

export interface NativeSearchConfig {
  readonly path: string;
  readonly openAt: "startup" | "first-search" | "never";
  readonly journalMode: JournalMode;
  readonly defaultLimit: number;
  readonly maxLimit: number;
  readonly snippetChars: number;
}

interface PersistenceBinding {
  readonly identity: symbol;
  readonly service?: SessionPersistence;
}

interface ObservedSession {
  readonly header: SessionHeader;
  readonly inheritedEventCount: SessionLogOffset;
  readonly documents: SessionEventSearchDocument[];
  readonly fingerprint: string;
}

interface ObservedPersistedSession {
  readonly header: SessionHeader;
  readonly revision: SessionPersistenceRevision;
  readonly snapshot: SessionPersistenceSnapshot;
  loaded?: ObservedSession;
}

interface StableObservation {
  readonly persistenceBinding: PersistenceBinding;
  readonly persisted: Map<SessionId, ObservedPersistedSession>;
  readonly live: Map<SessionId, ObservedSession>;
  readonly batchId: number | undefined;
  readonly nativeExtractedCount: number;
}

interface CursorPayload {
  version: 1;
  instance: string;
  scope: "sessions" | "events";
  fingerprint: string;
  generation: string;
  offset: number;
}

/**
 * Coordinates the Rust `NativeSessionSearchEngine` lifecycle, reconciliation,
 * and FTS5 queries with exact parity to `SqliteSessionQueryEngine`.
 */
export class NativeSearchAdapter {
  private readonly instance = randomUUID();
  private ready: Promise<void> | undefined;
  private persistenceBinding: PersistenceBinding = { identity: Symbol() };
  private lastPersistenceIdentity: symbol | undefined;
  private persistenceEpoch = 0;
  private globalGeneration = 0;
  private localGeneration = 0;
  private tail: Promise<void> = Promise.resolve();
  private closed = false;
  private closePromise: Promise<void> | undefined;
  private readonly optionalPersistenceFiber: Fiber;

  constructor(
    private readonly ctx: Context,
    private readonly config: NativeSearchConfig,
    private readonly engine: NativeSessionSearchEngineHandle,
  ) {
    this.optionalPersistenceFiber = ctx.inject(["sessionPersistence"], (childCtx: Context) => {
      const service = childCtx.sessionPersistence;
      const binding: PersistenceBinding = { identity: Symbol(), service };
      this.persistenceBinding = binding;
      childCtx.effect(
        () => () => {
          if (this.persistenceBinding !== binding) return;
          this.persistenceBinding = { identity: Symbol() };
        },
        "sessionOptimize.nativeSearch.persistenceBinding",
      );
    });
    ctx.effect(
      () => () => this.optionalPersistenceFiber.dispose(),
      "sessionOptimize.nativeSearch.optionalPersistence",
    );
  }

  /** Eagerly open the SQLite handle when `openAt === "startup"`. */
  async init(): Promise<void> {
    if (this.config.openAt === "startup") {
      await this.ensureReady(undefined);
    }
  }

  /** Close the native SQLite handle after every accepted operation finishes. */
  close(): Promise<void> {
    this.closePromise ??= this.closeInternal();
    return this.closePromise;
  }

  async searchSessions(
    request: SessionSearchRequest,
    exec?: SessionSearchExecContext,
  ): Promise<SessionSearchPage<SessionSearchHit>> {
    this.assertSearchEnabled();
    const normalized = normalizeSessionRequest(request, this.config);
    const signal = exec?.signal;
    return this.serialized(signal, async () => {
      await this.ensureReady(signal);
      const persistenceBinding = await this.reconcile(signal);
      assertNotAborted(signal);
      const generation = String(this.globalGeneration);
      const fingerprint = requestFingerprint(normalized);
      const offset =
        normalized.cursor === undefined
          ? 0
          : decodeCursor(normalized.cursor, this.instance, "sessions", fingerprint, generation);
      const sessionWhere = buildSessionWhere(normalized.sessionFilters);
      const eventWhere = buildEventWhere(normalized.eventFilters);
      assertFts5OuterPredicateCount(sessionWhere.predicateCount + eventWhere.predicateCount);
      const whereSql = [sessionWhere.sql, eventWhere.sql].filter(Boolean).join(" AND ");
      const whereParams = [...sessionWhere.params, ...eventWhere.params];
      assertPortableBindingCount(10 + whereParams.length + 2);
      const rows = await this.engine.searchSessionsAsync({
        query: normalized.query,
        whereSql,
        whereParams: toNativeSqlParams(whereParams),
        limit: normalized.limit,
        offset,
        persistenceVisible: persistenceBinding.service !== undefined,
        snippetChars: this.config.snippetChars,
      });
      assertNotAborted(signal);
      return buildPage(
        rows,
        normalized.limit,
        (row) => toSessionHit(row),
        (cursorOffset) =>
          encodeCursor({
            version: 1,
            instance: this.instance,
            scope: "sessions",
            fingerprint,
            generation,
            offset: cursorOffset,
          }),
        offset,
      );
    });
  }

  async searchEvents(
    request: SessionEventSearchRequest,
    exec?: SessionSearchExecContext,
  ): Promise<SessionEventSearchPage> {
    this.assertSearchEnabled();
    const normalized = normalizeEventRequest(request, this.config);
    const signal = exec?.signal;
    return this.serialized(signal, async () => {
      await this.ensureReady(signal);
      const persistenceBinding = await this.reconcile(signal);
      assertNotAborted(signal);
      const target = await this.engine.targetObservationAsync(
        normalized.sessionId,
        persistenceBinding.service !== undefined,
        this.persistenceEpoch,
      );
      assertNotAborted(signal);
      if (target === null) {
        throw new SessionQueryError(
          `session "${normalized.sessionId}" not found`,
          "SESSION_QUERY_SESSION_NOT_FOUND",
        );
      }
      const fingerprint = requestFingerprint(normalized);
      const offset =
        normalized.cursor === undefined
          ? 0
          : decodeCursor(
              normalized.cursor,
              this.instance,
              "events",
              fingerprint,
              target.generation,
            );
      const eventWhere = buildEventWhere(normalized.filters);
      assertFts5OuterPredicateCount(1 + eventWhere.predicateCount);
      assertPortableBindingCount(10 + 1 + eventWhere.params.length + 2);
      const rows = await this.engine.searchEventsAsync({
        sessionId: normalized.sessionId,
        query: normalized.query,
        whereSql: eventWhere.sql,
        whereParams: toNativeSqlParams(eventWhere.params),
        limit: normalized.limit,
        offset,
        persistenceVisible: persistenceBinding.service !== undefined,
        snippetChars: this.config.snippetChars,
      });
      assertNotAborted(signal);
      return {
        session: targetRowHeader(target),
        ...buildPage(
          rows,
          normalized.limit,
          (row) => toEventHit(row),
          (cursorOffset) =>
            encodeCursor({
              version: 1,
              instance: this.instance,
              scope: "events",
              fingerprint,
              generation: target.generation,
              offset: cursorOffset,
            }),
          offset,
        ),
      };
    });
  }

  private assertSearchEnabled(): void {
    if (this.config.openAt !== "never") return;
    throw new SessionQueryError(
      'session search is disabled: this deployment configures the session-query index with openAt "never"',
      "SESSION_QUERY_SEARCH_DISABLED",
    );
  }

  private async closeInternal(): Promise<void> {
    this.closed = true;
    await this.tail;
    if (this.ready !== undefined) {
      try {
        await this.ready;
      } catch {
        // Opening already failed cleanly; disposal only waits.
      }
    }
    try {
      await this.engine.closeAsync();
    } catch {
      // Already closed.
    }
  }

  private async openDatabase(): Promise<void> {
    const actualPath = this.config.path === ":memory:" ? ":memory:" : resolve(this.config.path);
    const initialGen = await this.engine.openAsync(actualPath, this.config.journalMode);
    this.globalGeneration = initialGen;
    this.localGeneration = initialGen;
  }

  private async ensureReady(signal: AbortSignal | undefined): Promise<void> {
    this.ready ??= this.openDatabase();
    try {
      await waitWithAbort(this.ready, signal);
    } catch (error: unknown) {
      if (isAbort(error)) throw error;
      throw new SessionQueryError(
        `session-search SQLite index failed to open: ${errorMessage(error)}`,
        "SESSION_QUERY_INDEX_FAILED",
        { cause: error },
      );
    }
  }

  private async serialized<T>(
    signal: AbortSignal | undefined,
    operation: () => Promise<T>,
  ): Promise<T> {
    if (this.closed) throw indexClosed();
    let release!: () => void;
    const gate = new Promise<void>((r) => {
      release = r;
    });
    const prior = this.tail;
    this.tail = prior.then(() => gate);
    try {
      await waitWithAbort(prior, signal);
    } catch (error: unknown) {
      release();
      throw error;
    }
    if (this.closed) {
      release();
      throw indexClosed();
    }
    try {
      assertNotAborted(signal);
      return await operation();
    } finally {
      release();
    }
  }

  private async reconcile(signal: AbortSignal | undefined): Promise<PersistenceBinding> {
    assertNotAborted(signal);
    const state = await this.engine.getIndexedStateAsync();
    assertNotAborted(signal);
    const persistedById = new Map(state.persisted.map((row) => [row.id as SessionId, row]));
    const liveById = new Map(state.live.map((row) => [row.id as SessionId, row]));

    const observation = await this.observeStable(persistedById, signal);
    try {
      assertNotAborted(signal);
      const hasPersistence = observation.persistenceBinding.service !== undefined;
      const fallbackPersistedChanges = hasPersistence
        ? [...observation.persisted.values()].filter((entry) => entry.loaded !== undefined)
        : [];
      const persistedDeletes = hasPersistence
        ? state.persisted
            .filter((row) => !observation.persisted.has(row.id as SessionId))
            .map((row) => row.id)
        : [];
      const liveChanges = [...observation.live.values()].filter((entry) => {
        const indexed = liveById.get(entry.header.id);
        const persisted = observation.persisted.has(entry.header.id) ? 1 : 0;
        return indexed?.fingerprint !== entry.fingerprint || indexed.persisted !== persisted;
      });
      const liveDeletes = state.live
        .filter((row) => !observation.live.has(row.id as SessionId))
        .map((row) => row.id);
      const pointerChanged =
        this.lastPersistenceIdentity !== undefined &&
        this.lastPersistenceIdentity !== observation.persistenceBinding.identity;

      const hasPersistedWrites =
        observation.nativeExtractedCount > 0 ||
        fallbackPersistedChanges.length > 0 ||
        persistedDeletes.length > 0;
      const hasWrites = hasPersistedWrites || liveChanges.length > 0 || liveDeletes.length > 0;

      let nextMainGeneration = state.mainGeneration;
      let nextLocalGeneration = this.localGeneration;
      if (hasPersistedWrites) nextMainGeneration += 1;

      const liveUpserts: NativeLiveUpsert[] = liveChanges.map((entry) => {
        nextLocalGeneration = Math.max(nextLocalGeneration, nextMainGeneration) + 1;
        return {
          header: toHeaderInput(entry.header, entry.inheritedEventCount),
          fingerprint: entry.fingerprint,
          persisted: observation.persisted.has(entry.header.id),
          generation: nextLocalGeneration,
          documents: toDocInputs(entry.documents),
        };
      });

      const fallbackPersistedUpserts: NativePersistedUpsert[] = fallbackPersistedChanges.map(
        (entry) => {
          const loaded = entry.loaded;
          if (loaded === undefined) {
            throw new Error(`missing loaded revision for session "${entry.header.id}"`);
          }
          return {
            header: toHeaderInput(loaded.header, loaded.inheritedEventCount),
            revision: entry.revision,
            documents: toDocInputs(loaded.documents),
          };
        },
      );

      if (hasWrites) {
        try {
          await this.engine.commitReconcileAsync({
            ...(observation.batchId === undefined ? {} : { batchId: observation.batchId }),
            persistedDeletes,
            fallbackPersistedUpserts,
            nextMainGeneration,
            updateMainGeneration: hasPersistedWrites,
            liveDeletes,
            liveUpserts,
          });
        } catch (error: unknown) {
          throw new SessionQueryError(
            `session-search reconciliation failed: ${errorMessage(error)}`,
            "SESSION_QUERY_INDEX_FAILED",
            { cause: error },
          );
        }
      } else if (observation.batchId !== undefined) {
        this.engine.discardBatch(observation.batchId);
      }

      if (hasWrites || pointerChanged) this.globalGeneration += 1;
      if (pointerChanged) this.persistenceEpoch += 1;
      this.localGeneration = nextLocalGeneration;
      this.lastPersistenceIdentity = observation.persistenceBinding.identity;
      return observation.persistenceBinding;
    } catch (error: unknown) {
      if (observation.batchId !== undefined) {
        try {
          this.engine.discardBatch(observation.batchId);
        } catch {
          // Best-effort cleanup of staged batch on failure/abort.
        }
      }
      throw error;
    }
  }

  private async observeStable(
    indexed: ReadonlyMap<SessionId, NativeIndexedPersistedRow>,
    signal: AbortSignal | undefined,
  ): Promise<StableObservation> {
    for (let attempt = 0; attempt < STABLE_OBSERVATION_ATTEMPTS; attempt += 1) {
      assertNotAborted(signal);
      const persistenceBinding = this.persistenceBinding;
      const persistence = persistenceBinding.service;
      const initiallyLive = new Set(this.ctx.sessions.list().map((session) => session.id));
      let persisted = new Map<SessionId, ObservedPersistedSession>();
      let batchId: number | undefined;
      let nativeExtractedCount = 0;

      if (persistence !== undefined) {
        try {
          const canReuseIndexed =
            this.lastPersistenceIdentity === undefined ||
            this.lastPersistenceIdentity === persistenceBinding.identity;
          const listOptions = signal === undefined ? undefined : { signal };
          const before = await persistence.list(listOptions);
          assertNotAborted(signal);
          persisted = materializePersistenceSnapshots(before);

          const jsonlTargets: NativeJsonlIndexTarget[] = [];
          const fallbackEntries: ObservedPersistedSession[] = [];

          for (const entry of persisted.values()) {
            if (canReuseIndexed && indexed.get(entry.header.id)?.revision === entry.revision) {
              continue;
            }
            if (
              initiallyLive.has(entry.header.id) ||
              this.ctx.sessions.get(entry.header.id) !== undefined
            ) {
              continue;
            }
            const loc = entry.snapshot.location;
            if (
              entry.snapshot.formatStatus === "current" &&
              loc?.kind === "jsonl" &&
              !entry.header.isSeeded
            ) {
              jsonlTargets.push({
                sessionId: entry.header.id,
                path: loc.path,
                revision: entry.revision,
                header: toHeaderInput(entry.header, 0 as SessionLogOffset),
              });
            } else {
              fallbackEntries.push(entry);
            }
          }

          if (jsonlTargets.length > 0) {
            assertNotAborted(signal);
            const extracted = await this.engine.extractJsonlBatchAsync(jsonlTargets);
            batchId = extracted.batchId;
            nativeExtractedCount = jsonlTargets.length - extracted.fallbackIds.length;
            assertNotAborted(signal);
            for (const fallbackId of extracted.fallbackIds) {
              const entry = persisted.get(fallbackId as SessionId);
              if (entry !== undefined) fallbackEntries.push(entry);
            }
          }

          for (const entry of fallbackEntries) {
            if (
              initiallyLive.has(entry.header.id) ||
              this.ctx.sessions.get(entry.header.id) !== undefined
            ) {
              continue;
            }
            assertNotAborted(signal);
            const loaded = await readColdSessionLog(persistence, entry.header.id, signal);
            assertNotAborted(signal);
            assertSessionHeadersCompatible(entry.header, loaded.header);
            entry.loaded = observeSessionData(
              loaded.header,
              loaded.inheritedEventCount,
              loaded.events,
            );
          }

          assertNotAborted(signal);
          const afterSnapshots = await persistence.list(listOptions);
          assertNotAborted(signal);
          const after = materializePersistenceSnapshots(afterSnapshots);
          if (!samePersistenceSnapshots(persisted, after)) {
            if (batchId !== undefined) this.engine.discardBatch(batchId);
            continue;
          }
          if (this.persistenceBinding !== persistenceBinding) {
            if (batchId !== undefined) this.engine.discardBatch(batchId);
            continue;
          }
        } catch (error: unknown) {
          if (batchId !== undefined) {
            try {
              this.engine.discardBatch(batchId);
            } catch {
              // Best-effort cleanup.
            }
          }
          if (isAbort(error) || signal?.aborted) {
            throw new SessionQueryError("session-search aborted", "SESSION_QUERY_ABORTED", {
              cause: error,
            });
          }
          if (this.persistenceBinding !== persistenceBinding) continue;
          if (error instanceof SessionQueryError) throw error;
          throw new SessionQueryError(
            `session-search persistence observation failed: ${errorMessage(error)}`,
            "SESSION_QUERY_PERSISTENCE_FAILED",
            { cause: error },
          );
        }
      }

      const live = new Map<SessionId, ObservedSession>();
      try {
        for (const session of this.ctx.sessions.list()) {
          const observed = observeLive(session);
          const durable = persisted.get(session.id);
          if (durable !== undefined)
            assertSessionHeadersCompatible(observed.header, durable.header);
          live.set(session.id, observed);
        }
      } catch (error: unknown) {
        if (batchId !== undefined) {
          try {
            this.engine.discardBatch(batchId);
          } catch {
            // Best-effort cleanup.
          }
        }
        throw error;
      }

      if (!sameSessionIds(initiallyLive, live)) {
        if (batchId !== undefined) this.engine.discardBatch(batchId);
        continue;
      }

      return {
        persistenceBinding,
        persisted,
        live,
        batchId: nativeExtractedCount > 0 ? batchId : undefined,
        nativeExtractedCount,
      };
    }

    throw new SessionQueryError(
      "session-search persistence observation did not stabilize after one retry",
      "SESSION_QUERY_PERSISTENCE_FAILED",
    );
  }
}

function toHeaderInput(
  header: SessionHeader,
  inheritedEventCount: SessionLogOffset,
): NativeHeaderInput {
  return {
    id: header.id,
    version: header.version,
    createdAt: header.createdAt,
    ...(header.cwd === undefined ? {} : { cwd: header.cwd }),
    ...(header.parentSession === undefined ? {} : { parentSession: header.parentSession }),
    isSeeded: header.isSeeded,
    inheritedEventCount,
    ...(header.delegationDepth === undefined ? {} : { delegationDepth: header.delegationDepth }),
    ...(header.agentPreset === undefined ? {} : { agentPreset: header.agentPreset }),
  };
}

function toDocInputs(documents: readonly SessionEventSearchDocument[]): NativeSearchDocInput[] {
  return documents.map((doc) => ({
    sessionId: doc.sessionId,
    seq: doc.seq,
    eventType: doc.type,
    time: doc.time,
    surface: doc.surface,
    text: doc.text,
  }));
}

function toNativeSqlParams(params: readonly (string | number)[]): NativeSqlParam[] {
  return params.map((value) =>
    typeof value === "string" ? { stringValue: value } : { numberValue: value },
  );
}

function isPresent<T>(value: T | null | undefined): value is T {
  return value !== null && value !== undefined;
}

function rowHeader(row: NativeSearchRow): SessionHeader {
  return {
    version: SESSION_FORMAT_VERSION,
    id: row.sessionId as SessionId,
    createdAt: row.createdAt,
    ...(isPresent(row.cwd) ? { cwd: row.cwd } : {}),
    ...(isPresent(row.parentSession) ? { parentSession: row.parentSession as SessionId } : {}),
    isSeeded: isPresent(row.seedLength),
    ...(isPresent(row.delegationDepth) ? { delegationDepth: row.delegationDepth } : {}),
    ...(isPresent(row.agentPreset) ? { agentPreset: row.agentPreset } : {}),
  };
}

function targetRowHeader(row: NativeTargetObservation): SessionHeader {
  return {
    version: SESSION_FORMAT_VERSION,
    id: row.sessionId as SessionId,
    createdAt: row.createdAt,
    ...(isPresent(row.cwd) ? { cwd: row.cwd } : {}),
    ...(isPresent(row.parentSession) ? { parentSession: row.parentSession as SessionId } : {}),
    isSeeded: isPresent(row.seedLength),
    ...(isPresent(row.delegationDepth) ? { delegationDepth: row.delegationDepth } : {}),
    ...(isPresent(row.agentPreset) ? { agentPreset: row.agentPreset } : {}),
  };
}

function toEventHit(row: NativeSearchRow): SessionEventSearchHit {
  return {
    sessionId: row.sessionId as SessionId,
    seq: SessionSeq(row.seq),
    type: row.eventType as SessionEventSearchHit["type"],
    time: row.time,
    surface: row.surface as SessionEventSearchHit["surface"],
    snippet: row.snippet,
  };
}

function toSessionHit(row: NativeSearchRow): SessionSearchHit {
  return {
    header: rowHeader(row),
    live: row.live,
    persisted: row.persisted,
    bestMatch: toEventHit(row),
  };
}

function observeLive(session: Session): ObservedSession {
  // eslint-disable-next-line @typescript-eslint/no-deprecated
  return observeSessionData(session.header, session.inheritedEventCount, session.snapshotEvents());
}

function observeSessionData(
  header: SessionHeader,
  inheritedEventCount: SessionLogOffset,
  events: readonly SessionEvent[],
): ObservedSession {
  const detachedHeader = structuredClone(header);
  const detachedEvents = events.map((event) => structuredClone(event));
  return {
    header: detachedHeader,
    inheritedEventCount,
    documents: buildSessionEventSearchDocuments(detachedHeader.id, detachedEvents),
    fingerprint: createHash("sha256")
      .update(
        JSON.stringify({ header: detachedHeader, inheritedEventCount, events: detachedEvents }),
      )
      .digest("base64url"),
  };
}

function materializePersistenceSnapshots(
  snapshots: readonly SessionPersistenceSnapshot[],
): Map<SessionId, ObservedPersistedSession> {
  if (!Array.isArray(snapshots)) throw new Error("persistence snapshots must be an array");
  const result = new Map<SessionId, ObservedPersistedSession>();
  for (const snapshot of snapshots) {
    if (typeof snapshot.revision !== "string") {
      throw new Error("persistence snapshot revision must be a string");
    }
    const header = structuredClone(snapshot.header);
    if (result.has(header.id)) {
      throw new Error(`persistence listed duplicate session "${header.id}"`);
    }
    result.set(header.id, { header, revision: snapshot.revision, snapshot });
  }
  return result;
}

function samePersistenceSnapshots(
  before: ReadonlyMap<SessionId, ObservedPersistedSession>,
  after: ReadonlyMap<SessionId, ObservedPersistedSession>,
): boolean {
  if (before.size !== after.size) return false;
  for (const [id, first] of before) {
    const second = after.get(id);
    if (
      second === undefined ||
      first.revision !== second.revision ||
      !sameHeader(first.header, second.header)
    ) {
      return false;
    }
  }
  return true;
}

function sameSessionIds(
  before: ReadonlySet<SessionId>,
  after: ReadonlyMap<SessionId, ObservedSession>,
): boolean {
  if (before.size !== after.size) return false;
  for (const id of before) {
    if (!after.has(id)) return false;
  }
  return true;
}

function sameHeader(a: SessionHeader, b: SessionHeader): boolean {
  return (
    a.id === b.id &&
    a.createdAt === b.createdAt &&
    a.cwd === b.cwd &&
    a.parentSession === b.parentSession &&
    a.isSeeded === b.isSeeded &&
    (a.delegationDepth ?? 0) === (b.delegationDepth ?? 0) &&
    a.agentPreset === b.agentPreset
  );
}

function buildPage<Row, Item>(
  rows: readonly Row[],
  limit: number,
  convert: (row: Row) => Item,
  nextCursor: (offset: number) => SessionSearchCursorValue,
  offset: number,
): SessionSearchPage<Item> {
  const hasMore = rows.length > limit;
  return {
    items: rows.slice(0, limit).map(convert),
    ...(hasMore ? { nextCursor: nextCursor(offset + limit) } : {}),
  };
}

function encodeCursor(payload: CursorPayload): SessionSearchCursorValue {
  return SessionSearchCursor(Buffer.from(JSON.stringify(payload), "utf8").toString("base64url"));
}

function decodeCursor(
  cursor: SessionSearchCursorValue,
  instance: string,
  scope: CursorPayload["scope"],
  fingerprint: string,
  generation: string,
): number {
  let decoded: Partial<CursorPayload>;
  try {
    decoded = JSON.parse(
      Buffer.from(cursor, "base64url").toString("utf8"),
    ) as Partial<CursorPayload>;
  } catch (error: unknown) {
    throw invalidCursor(error);
  }
  if (
    decoded.version !== 1 ||
    decoded.instance !== instance ||
    decoded.scope !== scope ||
    decoded.fingerprint !== fingerprint ||
    !Number.isSafeInteger(decoded.offset) ||
    decoded.offset === undefined ||
    decoded.offset < 0
  ) {
    throw invalidCursor(new Error("cursor does not belong to this normalized request"));
  }
  if (decoded.generation !== generation) {
    throw new SessionQueryError(
      "session-search cursor is stale because its relevant corpus changed",
      "SESSION_QUERY_STALE_CURSOR",
    );
  }
  return decoded.offset;
}

function invalidCursor(cause: unknown): SessionQueryError {
  return new SessionQueryError("session-search cursor is invalid", "SESSION_QUERY_INVALID_CURSOR", {
    cause,
  });
}

function indexClosed(): SessionQueryError {
  return new SessionQueryError(
    "session-search SQLite index is closed",
    "SESSION_QUERY_INDEX_FAILED",
  );
}

function assertNotAborted(signal: AbortSignal | undefined): void {
  if (signal?.aborted) {
    throw new SessionQueryError("session-search aborted", "SESSION_QUERY_ABORTED");
  }
}

function waitWithAbort<T>(promise: Promise<T>, signal: AbortSignal | undefined): Promise<T> {
  if (signal === undefined) return promise;
  if (signal.aborted) {
    return Promise.reject(new SessionQueryError("session-search aborted", "SESSION_QUERY_ABORTED"));
  }
  return new Promise<T>((resolvePromise, reject) => {
    const onAbort = () => {
      reject(new SessionQueryError("session-search aborted", "SESSION_QUERY_ABORTED"));
    };
    signal.addEventListener("abort", onAbort, { once: true });
    promise.then(
      (value) => {
        signal.removeEventListener("abort", onAbort);
        resolvePromise(value);
      },
      (error: unknown) => {
        signal.removeEventListener("abort", onAbort);
        reject(
          error instanceof Error
            ? error
            : new Error("session-search dependency rejected with a non-Error value", {
                cause: error,
              }),
        );
      },
    );
  });
}

function isAbort(error: unknown): boolean {
  return error instanceof SessionQueryError && error.code === "SESSION_QUERY_ABORTED";
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : "unknown error";
}
