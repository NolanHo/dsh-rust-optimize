import { mkdtemp, mkdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Context } from "@deepseek-ai/cordis";
import { SessionId, SessionLogOffset, SessionSeq } from "@deepseek-ai/dsh-session";
import type { Session, SessionEvent, SessionHeader } from "@deepseek-ai/dsh-session";
import * as jsonlPersistence from "@deepseek-ai/dsh-session-persistence-jsonl";
import type { JsonlSessionPersistence } from "@deepseek-ai/dsh-session-persistence-jsonl";
import { SessionQueryError, SessionSearchCursor } from "@deepseek-ai/dsh-session-query";
import { afterEach, describe, expect, it } from "vitest";
import { isNativeLoaded } from "../src/native.ts";
import OptimizedSessionQuery from "../src/query.ts";

const INITIAL_SESSION_DISABLE = process.env.DSH_SESSION_OPTIMIZE_DISABLE_NATIVE;
const OUTER_NATIVE_DISABLED =
  INITIAL_SESSION_DISABLE === "1" ||
  process.env.DSH_RUST_OPTIMIZE_DISABLE_NATIVE === "1" ||
  !isNativeLoaded();
const roots: string[] = [];

afterEach(async () => {
  if (INITIAL_SESSION_DISABLE === undefined) {
    delete process.env.DSH_SESSION_OPTIMIZE_DISABLE_NATIVE;
  } else {
    process.env.DSH_SESSION_OPTIMIZE_DISABLE_NATIVE = INITIAL_SESSION_DISABLE;
  }
  await Promise.all(roots.splice(0).map((root) => rm(root, { recursive: true, force: true })));
});

interface MockLiveSession {
  readonly id: SessionId;
  readonly header: SessionHeader;
  readonly inheritedEventCount: SessionLogOffset;
  events: SessionEvent[];
  snapshotEvents(): SessionEvent[];
}

function makeLiveSession(header: SessionHeader, events: SessionEvent[]): MockLiveSession {
  return {
    id: header.id,
    header,
    inheritedEventCount: SessionLogOffset(0),
    events,
    snapshotEvents() {
      return [...this.events];
    },
  };
}

interface HarnessEnv {
  readonly root: string;
  readonly corpusRoot: string;
  readonly dbPath: string;
  readonly ctx: Context;
  readonly persistence: JsonlSessionPersistence;
  readonly query: OptimizedSessionQuery;
  readonly liveSessions: Map<SessionId, MockLiveSession>;
  dispose(): Promise<void>;
}

async function createSearchHarness(options: {
  readonly useNative: boolean;
  readonly compression: "zstd" | "none";
  readonly dbPath?: string;
  readonly corpusRoot?: string;
  readonly openAt?: "startup" | "first-search" | "never";
}): Promise<HarnessEnv> {
  const prev = process.env.DSH_SESSION_OPTIMIZE_DISABLE_NATIVE;
  if (options.useNative) {
    delete process.env.DSH_SESSION_OPTIMIZE_DISABLE_NATIVE;
  } else {
    process.env.DSH_SESSION_OPTIMIZE_DISABLE_NATIVE = "1";
  }

  const root = await mkdtemp(join(tmpdir(), "session-optimize-query-parity-"));
  roots.push(root);
  const corpusRoot = options.corpusRoot ?? join(root, "sessions");
  await mkdir(corpusRoot, { recursive: true });
  const dbPath = options.dbPath ?? join(root, "search.sqlite");

  const liveSessions = new Map<SessionId, MockLiveSession>();
  const ctx = new Context();

  // Mount minimal `sessions` and `sessionProjections` services required by SessionQueryEngine.
  ctx.provide("sessions", {
    get(id: SessionId) {
      return liveSessions.get(id) as unknown as Session | undefined;
    },
    list() {
      return [...liveSessions.values()] as unknown as Session[];
    },
  } as never);
  ctx.provide("sessionProjections", {
    async register() {
      return {
        stateOf() {
          return { blank: true };
        },
        dispose() {},
      };
    },
  } as never);

  const persistFiber = ctx.plugin(jsonlPersistence, {
    root: corpusRoot,
    compression: options.compression,
  });
  await persistFiber.await();
  const persistence = ctx.get("sessionPersistence") as unknown as JsonlSessionPersistence;

  const queryFiber = ctx.plugin(OptimizedSessionQuery, {
    path: dbPath,
    openAt: options.openAt ?? "startup",
    journalMode: "wal",
    defaultLimit: 20,
    maxLimit: 100,
    snippetChars: 80,
  });
  await queryFiber.await();
  const query = ctx.get("sessionQuery") as unknown as OptimizedSessionQuery;

  // Restore env immediately after construction (nativeSearch handle is bound per instance).
  if (prev === undefined) delete process.env.DSH_SESSION_OPTIMIZE_DISABLE_NATIVE;
  else process.env.DSH_SESSION_OPTIMIZE_DISABLE_NATIVE = prev;

  return {
    root,
    corpusRoot,
    dbPath,
    ctx,
    persistence,
    query,
    liveSessions,
    async dispose() {
      await queryFiber.dispose();
      await persistFiber.dispose();
    },
  };
}

function makeHeader(
  id: string,
  createdAt: number,
  extra: Partial<SessionHeader> = {},
): SessionHeader {
  return {
    version: 4,
    id: SessionId(id),
    createdAt,
    cwd: "/tmp/proj-a",
    isSeeded: false,
    delegationDepth: 0,
    ...extra,
  };
}

async function seedPersistedSession(
  persistence: JsonlSessionPersistence,
  header: SessionHeader,
  events: SessionEvent[],
): Promise<string> {
  const handle = await persistence.create(header);
  if (events.length > 0) {
    await handle.append(events);
  }
  await handle.flush();
  await handle.close();
  const snap = await persistence.stat(header.id);
  const loc = snap?.location as { path?: string } | undefined;
  return loc?.path ?? "";
}

function buildSampleEvents(kind: "alpha" | "beta" | "gamma" | "interrupted"): SessionEvent[] {
  if (kind === "alpha") {
    // Includes surface replacement (shadowed user/message), step/start+end, tool call + tool result with error, todo/write, turn/end
    return [
      { type: "turn/start", seq: SessionSeq(0), time: 100, data: { turn: 1 } },
      {
        type: "user/message",
        seq: SessionSeq(1),
        time: 101,
        surfaceOp: "append",
        data: {
          id: "u-1",
          role: "user",
          source: { kind: "user" },
          content: [{ type: "text", text: "quantum nebula alpha old prompt" }],
        },
      },
      {
        type: "user/message",
        seq: SessionSeq(2),
        time: 102,
        surfaceOp: { op: "replace", startSeq: SessionSeq(1), endSeq: SessionSeq(1) },
        sourceEventSeqs: [SessionSeq(1)],
        data: {
          id: "u-2",
          role: "user",
          source: { kind: "user" },
          content: [{ type: "text", text: "quantum nebula quantum rewritten prompt" }],
        },
      },
      { type: "step/start", seq: SessionSeq(3), time: 103, data: { turn: 1, step: 1 } },
      {
        type: "assistant/message",
        seq: SessionSeq(4),
        time: 104,
        surfaceOp: "append",
        data: {
          turn: 1,
          step: 1,
          message: {
            id: "m-1",
            role: "assistant",
            source: { kind: "model", provider: "mock", model: "mock" },
            content: [
              { type: "reasoning", text: "quantum hidden reasoning must not index" },
              { type: "text", text: "Checking quantum telescope logs now." },
              {
                type: "tool-call",
                id: "call-1",
                name: "read_logs",
                arguments: '{"query":"quantum"}',
              },
            ],
          },
        },
      },
      {
        type: "tool/call",
        seq: SessionSeq(5),
        time: 105,
        data: {
          turn: 1,
          step: 1,
          callId: "call-1",
          name: "read_logs",
          arguments: '{"query":"quantum"}',
        },
      },
      {
        type: "tool/result",
        seq: SessionSeq(6),
        time: 106,
        surfaceOp: "append",
        sourceEventSeqs: [SessionSeq(5)],
        data: {
          turn: 1,
          step: 1,
          message: {
            id: "tr-1",
            role: "tool",
            toolCallId: "call-1",
            isError: true,
            source: { kind: "tool", callId: "call-1" },
            content: [{ type: "text", text: "quantum calibration failed" }],
          },
          error: { name: "CalibrationError", code: "ERR_QUANTUM_DRIFT" },
        },
      },
      {
        type: "todo/write",
        seq: SessionSeq(7),
        time: 107,
        data: {
          todos: [{ id: "t1", status: "in_progress", content: "Fix quantum drift" }],
        },
      },
      { type: "step/end", seq: SessionSeq(8), time: 108, data: { turn: 1, step: 1 } },
      {
        type: "turn/end",
        seq: SessionSeq(9),
        time: 109,
        data: {
          turn: 1,
          reason: { kind: "error", error: { message: "quantum timeout exceeded" } },
        },
      },
    ] as unknown as SessionEvent[];
  }
  if (kind === "beta") {
    return [
      { type: "turn/start", seq: SessionSeq(0), time: 200, data: { turn: 1 } },
      {
        type: "user/message",
        seq: SessionSeq(1),
        time: 201,
        surfaceOp: "append",
        data: {
          id: "u-beta",
          role: "user",
          source: { kind: "user" },
          content: [
            { type: "text", text: "quantum   whitespace\n\tnormalization  你好世界 🚀 quantum" },
          ],
        },
      },
      {
        type: "turn/end",
        seq: SessionSeq(2),
        time: 202,
        data: { turn: 1, reason: { kind: "aborted" } },
      },
    ] as unknown as SessionEvent[];
  }
  if (kind === "gamma") {
    const longPrefix = "lorem ipsum ".repeat(25);
    return [
      { type: "turn/start", seq: SessionSeq(0), time: 300, data: { turn: 1 } },
      {
        type: "user/message",
        seq: SessionSeq(1),
        time: 301,
        surfaceOp: "append",
        data: {
          id: "u-gamma",
          role: "user",
          source: { kind: "user" },
          content: [
            { type: "text", text: `${longPrefix}quantum needle at the far end of the message` },
          ],
        },
      },
      {
        type: "turn/end",
        seq: SessionSeq(2),
        time: 302,
        data: { turn: 1, reason: { kind: "completed" } },
      },
    ] as unknown as SessionEvent[];
  }
  // Interrupted open tail turn with one started tool call (missing tool/result + step/end + turn/end)
  return [
    { type: "turn/start", seq: SessionSeq(0), time: 400, data: { turn: 1 } },
    { type: "step/start", seq: SessionSeq(1), time: 401, data: { turn: 1, step: 1 } },
    {
      type: "assistant/message",
      seq: SessionSeq(2),
      time: 402,
      surfaceOp: "append",
      data: {
        turn: 1,
        step: 1,
        message: {
          id: "m-int",
          role: "assistant",
          source: { kind: "model", provider: "mock", model: "mock" },
          content: [{ type: "tool-call", id: "call-int", name: "run_probe", arguments: "{}" }],
        },
      },
    },
    {
      type: "tool/call",
      seq: SessionSeq(3),
      time: 403,
      data: { turn: 1, step: 1, callId: "call-int", name: "run_probe", arguments: "{}" },
    },
  ] as unknown as SessionEvent[];
}

describe("Milestone 1B: OptimizedSessionQuery native FTS5 vs JS fallback parity", () => {
  it("produces identical searchSessions, searchEvents, filters, snippets, live shadowing, pagination, updates, and deletions", async () => {
    const modesToRun = OUTER_NATIVE_DISABLED ? [false] : [true, false];

    for (const compression of ["zstd", "none"] as const) {
      const runSnapshots: unknown[] = [];

      for (const useNative of modesToRun) {
        const env = await createSearchHarness({ useNative, compression });
        try {
          expect(env.query.isNativeSearchActive).toBe(useNative);

          const hAlpha = makeHeader("s-alpha", 1000, { cwd: "/tmp/proj-a", agentPreset: "alpha" });
          const hBeta = makeHeader("s-beta", 2000, {
            cwd: "/tmp/proj-b",
            parentSession: SessionId("s-alpha"),
            delegationDepth: 1,
          });
          const hGamma = makeHeader("s-gamma", 3000, { cwd: "/tmp/proj-a" });
          const hInterrupted = makeHeader("s-int", 4000, { cwd: "/tmp/proj-a" });

          const alphaPath = await seedPersistedSession(
            env.persistence,
            hAlpha,
            buildSampleEvents("alpha"),
          );
          await seedPersistedSession(env.persistence, hBeta, buildSampleEvents("beta"));
          await seedPersistedSession(env.persistence, hGamma, buildSampleEvents("gamma"));
          await seedPersistedSession(
            env.persistence,
            hInterrupted,
            buildSampleEvents("interrupted"),
          );

          // 1. Cross-session ranked search
          const allQuantum = await env.query.searchSessions({ query: "quantum" });
          expect(allQuantum.items.map((i) => i.header.id)).toHaveLength(3);

          // 2. Paginated searchSessions (limit=1) walking every page via nextCursor
          const pagedIds: string[] = [];
          let cursor = undefined;
          for (;;) {
            const p = await env.query.searchSessions({ query: "quantum", limit: 1, cursor });
            for (const item of p.items) pagedIds.push(item.header.id);
            if (p.nextCursor === undefined) break;
            cursor = p.nextCursor;
          }
          expect(pagedIds).toEqual(allQuantum.items.map((i) => i.header.id));

          // 3. Session & event filters
          const filteredProjB = await env.query.searchSessions({
            query: "quantum",
            sessionFilters: [
              { kind: "cwd", values: ["/tmp/proj-b"] },
              { kind: "parent", values: [SessionId("s-alpha")] },
            ],
          });
          const shadowedOnly = await env.query.searchEvents({
            sessionId: SessionId("s-alpha"),
            query: "quantum",
            filters: [{ kind: "surface", values: ["shadowed"] }],
          });
          const currentOnly = await env.query.searchEvents({
            sessionId: SessionId("s-alpha"),
            query: "quantum",
            filters: [{ kind: "surface", values: ["current"] }],
          });
          const errorCodeHit = await env.query.searchEvents({
            sessionId: SessionId("s-alpha"),
            query: "ERR_QUANTUM_DRIFT",
          });
          const todoHit = await env.query.searchEvents({
            sessionId: SessionId("s-alpha"),
            query: "in_progress",
          });
          const reasoningExcluded = await env.query.searchEvents({
            sessionId: SessionId("s-alpha"),
            query: "hidden reasoning",
          });
          expect(reasoningExcluded.items).toHaveLength(0);

          // 4. Interrupted open-turn synthetic closers indexed cleanly
          const interruptedHit = await env.query.searchEvents({
            sessionId: SessionId("s-int"),
            query: "TOOL_OUTCOME_UNKNOWN",
          });
          const interruptedTurnEnd = await env.query.searchEvents({
            sessionId: SessionId("s-int"),
            query: "interrupted",
          });
          expect(interruptedHit.items).toHaveLength(1);
          // Both the synthetic tool/result ("...was interrupted...") and turn/end ("interrupted") match
          expect(interruptedTurnEnd.items).toHaveLength(2);

          // 5. Live session shadowing persisted `s-beta` + live-only session `s-live-only`
          const hLiveOnly = makeHeader("s-live-only", 5000, { cwd: "/tmp/proj-live" });
          env.liveSessions.set(
            hBeta.id,
            makeLiveSession(hBeta, [
              { type: "turn/start", seq: SessionSeq(0), time: 250, data: { turn: 1 } },
              {
                type: "user/message",
                seq: SessionSeq(1),
                time: 251,
                surfaceOp: "append",
                data: {
                  id: "u-live-beta",
                  role: "user",
                  source: { kind: "user" },
                  content: [{ type: "text", text: "quantum live shadowed override" }],
                },
              },
              {
                type: "turn/end",
                seq: SessionSeq(2),
                time: 252,
                data: { turn: 1, reason: { kind: "completed" } },
              },
            ] as unknown as SessionEvent[]),
          );
          env.liveSessions.set(
            hLiveOnly.id,
            makeLiveSession(hLiveOnly, [
              { type: "turn/start", seq: SessionSeq(0), time: 500, data: { turn: 1 } },
              {
                type: "user/message",
                seq: SessionSeq(1),
                time: 501,
                surfaceOp: "append",
                data: {
                  id: "u-live-only",
                  role: "user",
                  source: { kind: "user" },
                  content: [{ type: "text", text: "quantum ephemeral live only" }],
                },
              },
              {
                type: "turn/end",
                seq: SessionSeq(2),
                time: 502,
                data: { turn: 1, reason: { kind: "completed" } },
              },
            ] as unknown as SessionEvent[]),
          );

          const withLive = await env.query.searchSessions({ query: "quantum" });
          const liveOnlyFilter = await env.query.searchSessions({
            query: "quantum",
            sessionFilters: [{ kind: "availability", values: ["live"] }],
          });
          const persistedOnlyFilter = await env.query.searchSessions({
            query: "quantum",
            sessionFilters: [{ kind: "availability", values: ["persisted"] }],
          });

          // 6. Stale cursor detection after live corpus changes
          const page1 = await env.query.searchSessions({ query: "quantum", limit: 1 });
          expect(page1.nextCursor).toBeDefined();
          env.liveSessions.delete(hLiveOnly.id);
          await expect(
            env.query.searchSessions({ query: "quantum", limit: 1, cursor: page1.nextCursor }),
          ).rejects.toMatchObject({ code: "SESSION_QUERY_STALE_CURSOR" });

          // Invalid cursor
          await expect(
            env.query.searchSessions({
              query: "quantum",
              cursor: SessionSearchCursor("not-valid-base64-json"),
            }),
          ).rejects.toMatchObject({ code: "SESSION_QUERY_INVALID_CURSOR" });

          // 7. Persisted update (append new event to s-gamma) & persisted deletion (delete s-alpha)
          const gammaHandle = await env.persistence.open(hGamma.id, "write");
          await gammaHandle.append([
            {
              type: "turn/start",
              seq: SessionSeq(3),
              time: 350,
              data: { turn: 2 },
            },
            {
              type: "user/message",
              seq: SessionSeq(4),
              time: 351,
              surfaceOp: "append",
              data: {
                id: "u-gamma-2",
                role: "user",
                source: { kind: "user" },
                content: [{ type: "text", text: "freshly appended supernova" }],
              },
            },
            {
              type: "turn/end",
              seq: SessionSeq(5),
              time: 352,
              data: { turn: 2, reason: { kind: "completed" } },
            },
          ] as unknown as SessionEvent[]);
          await gammaHandle.flush();
          await gammaHandle.close();

          const updatedHit = await env.query.searchSessions({ query: "supernova" });
          expect(updatedHit.items.map((i) => i.header.id)).toEqual([SessionId("s-gamma")]);

          // Remove s-alpha from disk
          await rm(alphaPath, { force: true });
          const afterDelete = await env.query.searchSessions({ query: "ERR_QUANTUM_DRIFT" });
          expect(afterDelete.items).toHaveLength(0);
          await expect(
            env.query.searchEvents({ sessionId: SessionId("s-alpha"), query: "quantum" }),
          ).rejects.toMatchObject({ code: "SESSION_QUERY_SESSION_NOT_FOUND" });

          runSnapshots.push({
            allQuantum: allQuantum.items,
            filteredProjB: filteredProjB.items,
            shadowedOnly: { session: shadowedOnly.session, items: shadowedOnly.items },
            currentOnly: { session: currentOnly.session, items: currentOnly.items },
            errorCodeHit: errorCodeHit.items,
            todoHit: todoHit.items,
            interruptedHit: interruptedHit.items,
            interruptedTurnEnd: interruptedTurnEnd.items,
            withLive: withLive.items,
            liveOnlyFilter: liveOnlyFilter.items,
            persistedOnlyFilter: persistedOnlyFilter.items,
            updatedHit: updatedHit.items,
          });
        } finally {
          await env.dispose();
        }
      }

      if (runSnapshots.length === 2) {
        expect(runSnapshots[0], `native vs JS parity (compression=${compression})`).toEqual(
          runSnapshots[1],
        );
      }
    }
  });

  it("enforces openAt='never', supports :memory:, aborts cleanly, and shares schema v8 DB across native and JS", async () => {
    const modesToRun = OUTER_NATIVE_DISABLED ? [false] : [true, false];

    // 1. openAt: "never" rejects searchSessions and searchEvents with SESSION_QUERY_SEARCH_DISABLED
    for (const useNative of modesToRun) {
      const env = await createSearchHarness({
        useNative,
        compression: "zstd",
        openAt: "never",
      });
      try {
        await expect(env.query.searchSessions({ query: "hello" })).rejects.toSatisfy(
          (err: unknown) =>
            err instanceof SessionQueryError && err.code === "SESSION_QUERY_SEARCH_DISABLED",
        );
        await expect(
          env.query.searchEvents({ sessionId: SessionId("s-1"), query: "hello" }),
        ).rejects.toSatisfy(
          (err: unknown) =>
            err instanceof SessionQueryError && err.code === "SESSION_QUERY_SEARCH_DISABLED",
        );
      } finally {
        await env.dispose();
      }
    }

    // 2. :memory: DB path + abort handling
    for (const useNative of modesToRun) {
      const env = await createSearchHarness({
        useNative,
        compression: "zstd",
        dbPath: ":memory:",
      });
      try {
        await seedPersistedSession(
          env.persistence,
          makeHeader("s-mem", 1000),
          buildSampleEvents("beta"),
        );
        const res = await env.query.searchSessions({ query: "quantum" });
        expect(res.items).toHaveLength(1);

        const ac = new AbortController();
        ac.abort(new Error("cancelled"));
        await expect(
          env.query.searchSessions({ query: "quantum" }, { signal: ac.signal }),
        ).rejects.toMatchObject({ code: "SESSION_QUERY_ABORTED" });
      } finally {
        await env.dispose();
      }
    }

    // 3. Cross-engine SQLite file compatibility (JS opens DB created by Rust, and vice versa)
    if (!OUTER_NATIVE_DISABLED && isNativeLoaded()) {
      const sharedRoot = await mkdtemp(join(tmpdir(), "session-optimize-shared-db-"));
      roots.push(sharedRoot);
      const corpusRoot = join(sharedRoot, "sessions");
      const dbPath = join(sharedRoot, "shared-search.sqlite");

      const nativeEnv = await createSearchHarness({
        useNative: true,
        compression: "zstd",
        corpusRoot,
        dbPath,
      });
      let nativeHits;
      try {
        await seedPersistedSession(
          nativeEnv.persistence,
          makeHeader("s-shared", 1000),
          buildSampleEvents("alpha"),
        );
        nativeHits = await nativeEnv.query.searchSessions({ query: "quantum" });
        expect(nativeHits.items).toHaveLength(1);
      } finally {
        await nativeEnv.dispose();
      }

      // Now open the exact same SQLite index file using the pure-JS SqliteSessionQueryEngine
      const jsEnv = await createSearchHarness({
        useNative: false,
        compression: "zstd",
        corpusRoot,
        dbPath,
      });
      try {
        const jsHits = await jsEnv.query.searchSessions({ query: "quantum" });
        expect(jsHits.items).toEqual(nativeHits.items);
      } finally {
        await jsEnv.dispose();
      }
    }
  });
});
