import { existsSync } from "node:fs";
import { appendFile, mkdtemp, mkdir, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { zstdCompressSync } from "node:zlib";
import { Context } from "@deepseek-ai/cordis";
import { SessionId } from "@deepseek-ai/dsh-session";
import { afterEach, describe, expect, it, vi } from "vitest";
import { FrameIndex, hasOpenFrameIndex } from "../src/frames.ts";
import { apply as applyHistory } from "../src/history.ts";
import IndexedJsonlPersistence from "../src/persistence.ts";
import { headerOf, options as preindexOptions } from "../src/preindex.ts";
import {
  SKIPPED_ARTIFACT_SIZE,
  disposeState,
  loadIndex,
  persistIndex,
  persistIndexDelta,
  stateFor,
  type ArtifactIdentity,
  type Row,
} from "../src/store.ts";
import { HistoryWindow } from "../src/window.ts";

const roots: string[] = [];
const indexKeysToDispose: string[] = [];

afterEach(async () => {
  for (const key of indexKeysToDispose.splice(0)) disposeState(key);
  await Promise.all(roots.splice(0).map((root) => rm(root, { recursive: true, force: true })));
});

async function makeTempDir(prefix: string): Promise<string> {
  const dir = await mkdtemp(join(tmpdir(), prefix));
  roots.push(dir);
  return dir;
}

describe("store rollback consistency", () => {
  it("does not overwrite in-memory maps when persistIndex or persistIndexDelta rolls back", async () => {
    const dir = await makeTempDir("session-optimize-rollback-");
    const indexPath = join(dir, "index.sqlite");
    indexKeysToDispose.push(indexPath);
    const state = stateFor(indexPath);

    const goodRows = new Map<string, Row>([["s-1", { header: { id: "s-1" }, extra: "ok" }]]);
    const goodIds = new Map<string, ArtifactIdentity>([["s-1", { size: 100, mtime: 1000 }]]);
    expect(persistIndex(indexPath, state, goodRows, goodIds)).toBe(true);
    expect(state.rows?.get("s-1")).toEqual({ header: { id: "s-1" }, extra: "ok" });

    // Install a SQLite trigger that aborts writes to `files` for session_id = 'poison'.
    state.db?.exec(`
      CREATE TRIGGER fail_poison BEFORE INSERT ON files
      WHEN NEW.session_id = 'poison'
      BEGIN
        SELECT RAISE(ABORT, 'forced rollback');
      END;
    `);

    const badRows = new Map<string, Row>([
      ["s-1", { header: { id: "s-1" }, extra: "mutated" }],
      ["poison", { header: { id: "poison" } }],
    ]);
    const badIds = new Map<string, ArtifactIdentity>([
      ["s-1", { size: 200, mtime: 2000 }],
      ["poison", { size: 50, mtime: 3000 }],
    ]);

    expect(persistIndex(indexPath, state, badRows, badIds)).toBe(false);
    // In-memory state stays at the last committed maps and was not overwritten.
    expect(state.rows).toBe(goodRows);
    expect(state.identities).toBe(goodIds);
    expect(state.rows?.has("poison")).toBe(false);

    // Reloading from SQLite confirms SQLite also rolled back cleanly.
    loadIndex(indexPath, state);
    expect(state.rows?.size).toBe(1);
    expect(state.rows?.get("s-1")?.extra).toBe("ok");
    expect(state.identities?.get("s-1")).toEqual({ size: 100, mtime: 1000 });

    // Same rollback guarantee for persistIndexDelta.
    const deltaRows = new Map(state.rows);
    const deltaIds = new Map(state.identities);
    deltaRows.set("poison", { header: { id: "poison" } });
    deltaIds.set("poison", { size: 77, mtime: 4000 });
    const beforeRows = state.rows;
    const beforeIds = state.identities;

    expect(persistIndexDelta(indexPath, state, deltaRows, deltaIds, ["poison"], [])).toBe(false);
    expect(state.rows).toBe(beforeRows);
    expect(state.identities).toBe(beforeIds);
    expect(state.rows?.has("poison")).toBe(false);
  });
});

describe("IndexedJsonlPersistence corrupt corpus and unmaterialized creates", () => {
  it("records upstream-skipped corrupt artifacts without re-invoking inner.list() twice and hits cache afterwards", async () => {
    const dir = await makeTempDir("session-optimize-corrupt-");
    const corpusRoot = join(dir, "sessions");
    const indexPath = join(dir, "index.sqlite");
    indexKeysToDispose.push(indexPath);
    await mkdir(corpusRoot, { recursive: true });

    const ctx = new Context();
    const fiber = ctx.plugin(IndexedJsonlPersistence, {
      root: corpusRoot,
      compression: "none",
      indexPath,
      corpusRoot,
    });
    await fiber.await();
    const persistence = ctx.get("sessionPersistence") as unknown as IndexedJsonlPersistence;

    try {
      // Create one valid session on disk.
      const handle = await persistence.create({
        version: 4,
        id: SessionId("valid-1"),
        createdAt: 1,
        cwd: "/tmp/work",
        isSeeded: false,
        delegationDepth: 0,
      });
      await handle.flush();
      await handle.close();

      // Plant a corrupt session file on disk that upstream jsonlPersistence.list() skips.
      const corruptDir = join(corpusRoot, "corrupt-proj", "corrupt-1");
      await mkdir(corruptDir, { recursive: true });
      await writeFile(join(corruptDir, "session.v4.jsonl"), "{not valid json\n", "utf8");

      const inner = await persistence.innerReady;
      const listSpy = vi.spyOn(inner, "list");

      // First list() does one bulk upstream listing, NOT two!
      const first = await persistence.list();
      expect(listSpy).toHaveBeenCalledTimes(1);
      expect(first.map((entry: { header: { id: string } }) => entry.header.id)).toEqual([
        "valid-1",
      ]);

      const state = stateFor(indexPath);
      if (state.nativeStore !== undefined) {
        expect(state.identities).toBeUndefined();
        expect(state.rows).toBeUndefined();
        expect(state.nativeStore.getRowAndIdentitySync("corrupt-1")?.size).toBe(
          SKIPPED_ARTIFACT_SIZE,
        );
      } else {
        expect(state.identities?.get("corrupt-1")?.size).toBe(SKIPPED_ARTIFACT_SIZE);
      }
      expect(state.fellBack).toBe(0);

      // Expire the 5-second fast-path window and list again: cache must hit with ZERO upstream calls.
      state.listCheckedAt = 0;
      const second = await persistence.list();
      expect(listSpy).toHaveBeenCalledTimes(1);
      expect(second.map((entry: { header: { id: string } }) => entry.header.id)).toEqual([
        "valid-1",
      ]);

      // listCatalog() also recognizes the skipped identity and answers from SQL.
      state.catalogCheckedAt = 0;
      const catalog = await persistence.listCatalog({ includeSubagents: false });
      expect(catalog).toBeDefined();
      expect(catalog?.map((entry: { header: { id: string } }) => entry.header.id)).toEqual([
        "valid-1",
      ]);
    } finally {
      await fiber.dispose();
    }
  });

  it("merges unmaterialized create() sessions into list() and listCatalog() until flushed or closed", async () => {
    const dir = await makeTempDir("session-optimize-pending-");
    const corpusRoot = join(dir, "sessions");
    const indexPath = join(dir, "index.sqlite");
    indexKeysToDispose.push(indexPath);
    await mkdir(corpusRoot, { recursive: true });

    const ctx = new Context();
    const fiber = ctx.plugin(IndexedJsonlPersistence, {
      root: corpusRoot,
      compression: "none",
      indexPath,
      corpusRoot,
    });
    await fiber.await();
    const persistence = ctx.get("sessionPersistence") as unknown as IndexedJsonlPersistence;

    try {
      // Seed one materialized session so the index is populated.
      const s1 = await persistence.create({
        version: 4,
        id: SessionId("mat-1"),
        createdAt: 1,
        cwd: "/tmp/work",
        isSeeded: false,
        delegationDepth: 0,
      });
      await s1.flush();
      await s1.close();
      expect(
        (await persistence.list()).map((r: { header: { id: string } }) => r.header.id),
      ).toEqual(["mat-1"]);

      // Create an unmaterialized root session and an unmaterialized subagent session (neither flushed).
      const pendingRoot = await persistence.create({
        version: 4,
        id: SessionId("pending-root"),
        createdAt: 2,
        cwd: "/tmp/work",
        isSeeded: false,
        delegationDepth: 0,
      });
      const pendingSub = await persistence.create({
        version: 4,
        id: SessionId("pending-sub"),
        createdAt: 3,
        cwd: "/tmp/work",
        isSeeded: false,
        origin: "subagent",
        parentSession: SessionId("mat-1"),
        delegationDepth: 1,
      });

      const listed = await persistence.list();
      expect(listed.map((r: { header: { id: string } }) => r.header.id).sort()).toEqual([
        "mat-1",
        "pending-root",
        "pending-sub",
      ]);

      // listCatalog filters subagents properly while still including unmaterialized root sessions.
      const rootCatalog = await persistence.listCatalog({ includeSubagents: false });
      expect(rootCatalog?.map((r: { header: { id: string } }) => r.header.id).sort()).toEqual([
        "mat-1",
        "pending-root",
      ]);
      const fullCatalog = await persistence.listCatalog({ includeSubagents: true });
      expect(fullCatalog?.map((r: { header: { id: string } }) => r.header.id).sort()).toEqual([
        "mat-1",
        "pending-root",
        "pending-sub",
      ]);

      // Closing without flush drops the unmaterialized session.
      await pendingSub.close();
      const afterClose = await persistence.list();
      expect(afterClose.map((r: { header: { id: string } }) => r.header.id).sort()).toEqual([
        "mat-1",
        "pending-root",
      ]);

      // Flushing materializes pendingRoot on disk and clears pending tracking.
      await pendingRoot.flush();
      await pendingRoot.close();
      expect(persistence.pendingCreates.size).toBe(0);
      const afterFlush = await persistence.list();
      expect(afterFlush.map((r: { header: { id: string } }) => r.header.id).sort()).toEqual([
        "mat-1",
        "pending-root",
      ]);

      // Disposing via Symbol.asyncDispose (`await using`) clears pendingCreates identically to close().
      const disposable = await persistence.create({
        version: 4,
        id: SessionId("pending-async-dispose"),
        createdAt: 4,
        cwd: "/tmp/work",
        isSeeded: false,
        delegationDepth: 0,
      });
      expect(persistence.pendingCreates.has("pending-async-dispose")).toBe(true);
      expect(
        (await persistence.list()).map((r: { header: { id: string } }) => r.header.id),
      ).toContain("pending-async-dispose");
      await disposable[Symbol.asyncDispose]();
      expect(persistence.pendingCreates.size).toBe(0);
      expect(
        (await persistence.list()).map((r: { header: { id: string } }) => r.header.id).sort(),
      ).toEqual(["mat-1", "pending-root"]);
    } finally {
      await fiber.dispose();
    }
  });
});

describe("history liveWindow and cold metadata fast paths", () => {
  it("handles liveWindow throughSeq === -1, throughSeq > cursor, and returns cursor === through", async () => {
    const events = [
      { type: "turn/start", seq: 0, time: 1, data: { turn: 0 } },
      {
        type: "user/message",
        seq: 1,
        time: 2,
        surfaceOp: "append",
        data: { role: "user", content: [] },
      },
      {
        type: "assistant/message",
        seq: 2,
        time: 3,
        surfaceOp: "append",
        data: { role: "assistant", content: [] },
      },
      { type: "turn/end", seq: 3, time: 4, data: { turn: 0 } },
      { type: "turn/start", seq: 4, time: 5, data: { turn: 1 } },
      {
        type: "user/message",
        seq: 5,
        time: 6,
        surfaceOp: "append",
        data: { role: "user", content: [] },
      },
      { type: "turn/end", seq: 6, time: 7, data: { turn: 1 } },
    ];
    let originalPageCalls = 0;
    const controller = {
      follow: async function* () {},
      async page(request: { throughSeq?: number }) {
        originalPageCalls += 1;
        return { cursor: -1, records: [], hasMore: false, delegatedThrough: request.throughSeq };
      },
      projections: async () => ({ kind: "sequenced", asOfSeq: 6, values: {} }),
      list: async () => ({ items: [] }),
    };
    const liveSession = {
      id: SessionId("live-1"),
      seq: events.length,
      header: {
        version: 4,
        id: SessionId("live-1"),
        createdAt: 1,
        cwd: "/tmp",
        isSeeded: false,
        delegationDepth: 0,
      },
      snapshotEvents(from: number, to: number) {
        return events.slice(from, to);
      },
    };
    const services: Record<string, unknown> = {
      sessionController: controller,
      sessionPersistence: {},
      sessionProjections: {
        getProjections: () => ({ asOfSeq: 6, values: {}, meta: {} }),
      },
      sessions: { get: (id: string) => (id === "live-1" ? liveSession : undefined) },
    };
    const cleanups: Array<() => void> = [];
    const ctx = {
      get: (name: string) => services[name],
      sessionController: controller,
      sessions: services.sessions,
      inject(deps: string[], cb: (branch: Context) => void) {
        if (deps.every((d) => services[d] !== undefined)) cb(ctx as unknown as Context);
      },
      effect(run: () => () => void) {
        cleanups.push(run());
      },
      on: () => () => {},
      logger: { debug() {}, warn() {} },
    };

    applyHistory(ctx as unknown as Context, { activation: "on-prompt" });

    try {
      // throughSeq === -1 returns empty page with cursor -1 without throwing SessionSeq(-1).
      const empty = await (controller.page as (r: unknown, s: AbortSignal) => Promise<unknown>)(
        { address: { kind: "session", sessionId: SessionId("live-1") }, throughSeq: -1 },
        new AbortController().signal,
      );
      expect(originalPageCalls).toBe(0);
      expect(empty).toEqual({ cursor: -1, records: [], hasMore: false });

      // throughSeq within range returns cursor === throughSeq (not end - 1 = 6).
      const cut = await (
        controller.page as (
          r: unknown,
          s: AbortSignal,
        ) => Promise<{ cursor: number; records: unknown[] }>
      )(
        {
          address: { kind: "session", sessionId: SessionId("live-1") },
          throughSeq: 3,
          maxMessages: 10,
        },
        new AbortController().signal,
      );
      expect(originalPageCalls).toBe(0);
      expect(cut.cursor).toBe(3);
      expect(cut.records).toHaveLength(4);

      // throughSeq > cursor delegates to original (so upstream rejects with gateway/bad-request).
      await (controller.page as (r: unknown, s: AbortSignal) => Promise<unknown>)(
        { address: { kind: "session", sessionId: SessionId("live-1") }, throughSeq: 99 },
        new AbortController().signal,
      );
      expect(originalPageCalls).toBe(1);
    } finally {
      for (const fn of cleanups) fn();
    }
  });

  it("reads header.agentPreset when projection cache misses and falls back when acquireScope throws", async () => {
    let originalSkillsCalls = 0;
    let originalGatewayCalls = 0;
    const seenPresets: Array<string | undefined> = [];
    let failAcquire = false;

    const skillCatalog = {
      async list(..._args: unknown[]) {
        originalSkillsCalls += 1;
        return { skills: [{ name: "fallback-skill", description: "fb", modelInvocable: true }] };
      },
    };
    const gateway = {
      async invokeRpc(..._args: unknown[]) {
        originalGatewayCalls += 1;
        return { ok: true, value: [{ name: "fallback-cmd" }] };
      },
    };
    const header = {
      version: 4,
      id: SessionId("cold-preset"),
      createdAt: 1,
      cwd: "/tmp/proj",
      isSeeded: false,
      delegationDepth: 0,
      agentPreset: "header-preset",
    };
    const services: Record<string, unknown> = {
      sessionPersistence: {
        async stat() {
          return { header, formatStatus: "current", revision: "r1" };
        },
      },
      sessions: { get: () => undefined },
      agents: { get: () => undefined },
      workingDirectory: { defaultDirectory: "/default" },
      sessionProjections: {
        getProjectionsFromCache(_h: unknown, keys?: readonly string[]) {
          // Simulate a cache entry missing `agentPreset` (or returning undefined for commands/list).
          if (keys?.length === 1 && keys[0] === "agentPreset") return undefined;
          return { asOfSeq: 5, values: { workingDirectory: "/tmp/proj" }, meta: {} };
        },
      },
      agentPresets: {
        async acquireScope(preset: string | undefined) {
          seenPresets.push(preset);
          if (failAcquire) throw new Error("preset missing");
          return {
            key: { preset },
            async [Symbol.asyncDispose]() {},
          };
        },
      },
      skills: {
        async list() {
          return [
            {
              name: "scoped-skill",
              description: "d",
              invocation: { userInvocable: true, modelInvocable: true },
            },
          ];
        },
      },
      commands: {
        list(scope: unknown) {
          return [{ name: "scoped-cmd", scope }];
        },
      },
      sessionSkillCatalog: skillCatalog,
      typertGateway: gateway,
    };
    const cleanups: Array<() => void> = [];
    const ctx = {
      get: (name: string) => services[name],
      sessions: services.sessions,
      inject(deps: string[], cb: (branch: Context) => void) {
        if (deps.every((d) => services[d] !== undefined)) cb(ctx as unknown as Context);
      },
      effect(run: () => () => void) {
        cleanups.push(run());
      },
      on: () => () => {},
      logger: { debug() {}, warn() {} },
    };

    applyHistory(ctx as unknown as Context, { activation: "on-prompt" });
    try {
      const cmdRes = await gateway.invokeRpc(
        "commands/list",
        { args: { agentId: "cold-preset" } },
        new AbortController().signal,
        { principal: { kind: "owner" } },
      );
      expect(originalGatewayCalls).toBe(0);
      expect(cmdRes).toEqual({
        ok: true,
        value: [{ name: "scoped-cmd", scope: { preset: "header-preset" } }],
      });

      const skillRes = await skillCatalog.list(
        { sessionId: SessionId("cold-preset") } as never,
        new AbortController().signal,
      );
      expect(originalSkillsCalls).toBe(0);
      expect(skillRes.skills[0]?.name).toBe("scoped-skill");
      expect(seenPresets).toEqual(["header-preset", "header-preset"]);

      // When acquireScope throws, both fast paths fall back instead of serving unscoped defaults.
      failAcquire = true;
      const fallbackCmd = await gateway.invokeRpc(
        "commands/list",
        { args: { agentId: "cold-preset" } },
        new AbortController().signal,
        { principal: { kind: "owner" } },
      );
      expect(originalGatewayCalls).toBe(1);
      expect(fallbackCmd).toEqual({ ok: true, value: [{ name: "fallback-cmd" }] });

      const fallbackSkills = await skillCatalog.list(
        { sessionId: SessionId("cold-preset") } as never,
        new AbortController().signal,
      );
      expect(originalSkillsCalls).toBe(1);
      expect(fallbackSkills.skills[0]?.name).toBe("fallback-skill");
    } finally {
      for (const fn of cleanups) fn();
    }
  });
});

describe("HistoryWindow cold stale-projection prevention", () => {
  it("declines partial-tail reads when cached projections lag cursor, and folds full-log windows via sessionData", async () => {
    const dir = await makeTempDir("session-optimize-stale-proj-");
    const logPath = join(dir, "session.v4.jsonl.zstd");
    const id = "session-stale";
    const header = {
      type: "session",
      version: 4,
      id,
      createdAt: 1,
      cwd: "/tmp/work",
      isSeeded: false,
      delegationDepth: 0,
    };
    const events: Record<string, unknown>[] = [];
    let seq = 0;
    for (let turn = 0; turn < 8; turn += 1) {
      events.push({ type: "turn/start", seq: seq++, time: seq, data: { turn } });
      events.push({
        type: "user/message",
        seq: seq++,
        time: seq,
        surfaceOp: "append",
        data: { role: "user", content: [] },
      });
      events.push({
        type: "assistant/message",
        seq: seq++,
        time: seq,
        surfaceOp: "append",
        data: { role: "assistant", content: [] },
      });
      events.push({ type: "turn/end", seq: seq++, time: seq, data: { turn } });
    }
    const frames: Buffer[] = [zstdCompressSync(`${JSON.stringify(header)}\n`)];
    for (let i = 0; i < events.length; i += 2) {
      frames.push(
        zstdCompressSync(
          events
            .slice(i, i + 2)
            .map((e) => `${JSON.stringify(e)}\n`)
            .join(""),
        ),
      );
    }
    await writeFile(logPath, Buffer.concat(frames));
    const lastSeq = seq - 1;
    // Build a frame index so the page-only read only decodes the last 2 turns (seq > 0),
    // while the cached projection lags at seq = 12.
    const indexPath = join(dir, "index.sqlite");
    const bytes = await readFile(logPath);
    const info = await stat(logPath);
    const fi = new FrameIndex(indexPath);
    await fi.build(SessionId(id), 4, bytes, info.size, info.mtimeMs);
    fi.dispose();

    const staleSeq = 12;
    let foldedEventCount: number | undefined;
    const makeCtx = (): Context =>
      ({
        get(name: string) {
          if (name === "sessionPersistence") {
            return {
              async stat() {
                return {
                  header,
                  formatStatus: "current",
                  revision: "rev",
                  location: { kind: "jsonl", path: logPath },
                };
              },
            };
          }
          if (name === "sessionData") {
            return {};
          }
          if (name === "sessionProjections") {
            return {
              getProjectionsFromCache() {
                // Stale in-memory projection cache lagging well behind lastSeq.
                return { asOfSeq: staleSeq, values: { tokenUsage: { total: 10 } }, meta: {} };
              },
              getProjections(data: { seq: number }) {
                foldedEventCount = data.seq;
                return {
                  asOfSeq: data.seq - 1,
                  values: { tokenUsage: { total: 99 } },
                  meta: {},
                };
              },
            };
          }
          return undefined;
        },
        logger: { debug() {}, warn() {} },
      }) as unknown as Context;

    // Indexed partial-tail read (does not reach seq 0): declines instead of serving stale cache.
    const winPartial = new HistoryWindow(makeCtx(), { indexPath });
    try {
      const opening = await winPartial.open(
        { sessionId: SessionId(id), maxMessages: 2, needProjections: true },
        new AbortController().signal,
      );
      expect(opening).toBeUndefined();
      expect(foldedEventCount).toBeUndefined();
    } finally {
      winPartial.dispose();
    }

    // Full-window read covering seq 0..lastSeq (e.g. maxMessages covers entire small log):
    // folds exact projections through `sessionData` + `sessionProjections.getProjections(data)`.
    const winFull = new HistoryWindow(makeCtx(), { buildFramesOnOpen: false });
    try {
      const opening = await winFull.open(
        { sessionId: SessionId(id), maxMessages: 100, needProjections: true },
        new AbortController().signal,
      );
      expect(opening).toBeDefined();
      expect(opening?.projections).toEqual({
        asOfSeq: lastSeq,
        values: { tokenUsage: { total: 99 } },
      });
      expect(foldedEventCount).toBe(lastSeq + 1);
    } finally {
      winFull.dispose();
    }
    expect(hasOpenFrameIndex(indexPath)).toBe(false);
  });
});

describe("FrameIndex concurrency, fstat verification, and disposal", () => {
  it("coalesces concurrent lookupOrExtend calls, rejects mismatched fstat, and closes handle on dispose", async () => {
    const dir = await makeTempDir("session-optimize-frames-");
    const logPath = join(dir, "session.v4.jsonl.zstd");
    const indexPath = join(dir, "frames.sqlite");
    const id = SessionId("frame-race");

    const header = {
      type: "session",
      version: 4,
      id,
      createdAt: 1,
      cwd: "/tmp",
      isSeeded: false,
      delegationDepth: 0,
    };
    const frame0 = zstdCompressSync(`${JSON.stringify(header)}\n`);
    const frame1 = zstdCompressSync(
      `${JSON.stringify({ type: "turn/start", seq: 0, time: 1, data: { turn: 0 } })}\n${JSON.stringify({ type: "turn/end", seq: 1, time: 2, data: { turn: 0 } })}\n`,
    );
    await writeFile(logPath, Buffer.concat([frame0, frame1]));
    const info1 = await stat(logPath);

    const idxA = new FrameIndex(indexPath);
    const idxB = new FrameIndex(indexPath);
    expect(hasOpenFrameIndex(indexPath)).toBe(true);

    await idxA.build(id, 4, await readFile(logPath), info1.size, info1.mtimeMs);

    const frame2 = zstdCompressSync(
      `${JSON.stringify({ type: "turn/start", seq: 2, time: 3, data: { turn: 1 } })}\n${JSON.stringify({ type: "turn/end", seq: 3, time: 4, data: { turn: 1 } })}\n`,
    );
    await appendFile(logPath, frame2);
    const info2 = await stat(logPath);

    // Wrong size/mtime must be rejected by fstat verification before stamping frame_meta.
    expect(
      await idxA.lookupOrExtend(id, 4, logPath, info2.size + 16, info2.mtimeMs),
    ).toBeUndefined();

    // Concurrent lookupOrExtend calls coalesce cleanly and return identical extended spans.
    const [res1, res2, res3] = await Promise.all([
      idxA.lookupOrExtend(id, 4, logPath, info2.size, info2.mtimeMs),
      idxB.lookupOrExtend(id, 4, logPath, info2.size, info2.mtimeMs),
      idxA.lookupOrExtend(id, 4, logPath, info2.size, info2.mtimeMs),
    ]);
    expect(res1).toBeDefined();
    expect(res1?.at(-1)?.lastSeq).toBe(3);
    expect(res2).toEqual(res1);
    expect(res3).toEqual(res1);

    // Reference-counted disposal closes only after the last owner disposes.
    idxA.dispose();
    expect(hasOpenFrameIndex(indexPath)).toBe(true);
    idxB.dispose();
    expect(hasOpenFrameIndex(indexPath)).toBe(false);
  });

  it("does not populate in-memory cache when lookupOrExtend SQLite COMMIT fails", async () => {
    const dir = await makeTempDir("session-optimize-frame-rollback-");
    const logPath = join(dir, "session.v4.jsonl.zstd");
    const indexPath = join(dir, "frames-rb.sqlite");
    const id = SessionId("frame-rb");

    const header = {
      type: "session",
      version: 4,
      id,
      createdAt: 1,
      cwd: "/tmp",
      isSeeded: false,
      delegationDepth: 0,
    };
    await writeFile(
      logPath,
      Buffer.concat([
        zstdCompressSync(`${JSON.stringify(header)}\n`),
        zstdCompressSync(
          `${JSON.stringify({ type: "turn/start", seq: 0, time: 1, data: { turn: 0 } })}\n${JSON.stringify({ type: "turn/end", seq: 1, time: 2, data: { turn: 0 } })}\n`,
        ),
      ]),
    );
    const info1 = await stat(logPath);
    const idx = new FrameIndex(indexPath);
    try {
      await idx.build(id, 4, await readFile(logPath), info1.size, info1.mtimeMs);
      // Install a trigger on the shared SQLite file that rejects frame_meta updates.
      const { DatabaseSync } = await import("node:sqlite");
      const rawDb = new DatabaseSync(indexPath);
      rawDb.exec(`
        CREATE TRIGGER block_meta_update BEFORE UPDATE ON frame_meta
        BEGIN
          SELECT RAISE(ABORT, 'forced frame_meta failure');
        END;
      `);
      rawDb.close();

      await appendFile(
        logPath,
        zstdCompressSync(
          `${JSON.stringify({ type: "turn/start", seq: 2, time: 3, data: { turn: 1 } })}\n${JSON.stringify({ type: "turn/end", seq: 3, time: 4, data: { turn: 1 } })}\n`,
        ),
      );
      const info2 = await stat(logPath);

      expect(await idx.lookupOrExtend(id, 4, logPath, info2.size, info2.mtimeMs)).toBeUndefined();
      // In-memory cache must NOT have been stamped with the rolled-back (size, mtime).
      expect(idx.lookup(id, 4, info2.size, info2.mtimeMs)).toBeUndefined();
      // Previous committed spans remain intact.
      expect(idx.lookup(id, 4, info1.size, info1.mtimeMs)?.at(-1)?.lastSeq).toBe(1);
    } finally {
      idx.dispose();
    }
  });

  it("decouples shared lookupOrExtend from an individual caller's AbortSignal", async () => {
    const dir = await makeTempDir("session-optimize-frame-abort-");
    const logPath = join(dir, "session.v4.jsonl.zstd");
    const indexPath = join(dir, "frames-abort.sqlite");
    const id = SessionId("frame-abort");

    const header = {
      type: "session",
      version: 4,
      id,
      createdAt: 1,
      cwd: "/tmp",
      isSeeded: false,
      delegationDepth: 0,
    };
    await writeFile(
      logPath,
      Buffer.concat([
        zstdCompressSync(`${JSON.stringify(header)}\n`),
        zstdCompressSync(
          `${JSON.stringify({ type: "turn/start", seq: 0, time: 1, data: { turn: 0 } })}\n${JSON.stringify({ type: "turn/end", seq: 1, time: 2, data: { turn: 0 } })}\n`,
        ),
      ]),
    );
    const info1 = await stat(logPath);
    const idxA = new FrameIndex(indexPath);
    const idxB = new FrameIndex(indexPath);
    try {
      await idxA.build(id, 4, await readFile(logPath), info1.size, info1.mtimeMs);
      await appendFile(
        logPath,
        zstdCompressSync(
          `${JSON.stringify({ type: "turn/start", seq: 2, time: 3, data: { turn: 1 } })}\n${JSON.stringify({ type: "turn/end", seq: 3, time: 4, data: { turn: 1 } })}\n`,
        ),
      );
      const info2 = await stat(logPath);

      const acA = new AbortController();
      const acB = new AbortController();
      const promiseA = idxA.lookupOrExtend(id, 4, logPath, info2.size, info2.mtimeMs, acA.signal);
      const promiseB = idxB.lookupOrExtend(id, 4, logPath, info2.size, info2.mtimeMs, acB.signal);

      // Caller A aborts immediately while Caller B keeps waiting on the shared extend.
      const reason = new Error("caller A cancelled");
      acA.abort(reason);

      await expect(promiseA).rejects.toBe(reason);
      const resultB = await promiseB;
      expect(resultB).toBeDefined();
      expect(resultB?.at(-1)?.lastSeq).toBe(3);
    } finally {
      idxA.dispose();
      idxB.dispose();
    }
    expect(hasOpenFrameIndex(indexPath)).toBe(false);
  });

  it("guards post-dispose lookup() and build() (including mid-yield disposal) from opening SQLite handles", async () => {
    const dir = await makeTempDir("session-optimize-frame-disposed-");
    const logPath = join(dir, "session.v4.jsonl.zstd");
    const indexPath = join(dir, "never-opened.sqlite");
    const id = SessionId("frame-disposed");

    const header = {
      type: "session",
      version: 4,
      id,
      createdAt: 1,
      cwd: "/tmp",
      isSeeded: false,
      delegationDepth: 0,
    };
    const bytes = Buffer.concat([
      zstdCompressSync(`${JSON.stringify(header)}\n`),
      zstdCompressSync(
        `${JSON.stringify({ type: "turn/start", seq: 0, time: 1, data: { turn: 0 } })}\n`,
      ),
      zstdCompressSync(
        `${JSON.stringify({ type: "turn/end", seq: 1, time: 2, data: { turn: 0 } })}\n`,
      ),
    ]);
    await writeFile(logPath, bytes);
    const info = await stat(logPath);

    // 1. Direct post-dispose lookup() and build() must not open or create SQLite.
    const disposed = new FrameIndex(indexPath);
    disposed.dispose();
    expect(hasOpenFrameIndex(indexPath)).toBe(false);
    expect(disposed.lookup(id, 4, info.size, info.mtimeMs)).toBeUndefined();
    await disposed.build(id, 4, bytes, info.size, info.mtimeMs);
    expect(hasOpenFrameIndex(indexPath)).toBe(false);
    expect(existsSync(indexPath)).toBe(false);

    // 2. Disposal during build()'s cooperative macrotask yield must not open SQLite after resuming.
    const yieldIndexPath = join(dir, "yield-disposed.sqlite");
    const live = new FrameIndex(yieldIndexPath);
    let tick = 0;
    const nowSpy = vi.spyOn(performance, "now").mockImplementation(() => {
      tick += 50;
      return tick;
    });
    try {
      const building = live.build(id, 4, bytes, info.size, info.mtimeMs);
      live.dispose();
      await building;
      expect(hasOpenFrameIndex(yieldIndexPath)).toBe(false);
      expect(existsSync(yieldIndexPath)).toBe(false);
    } finally {
      nowSpy.mockRestore();
      live.dispose();
    }
  });
});

describe("fastFollow assistantStream baseline fallback", () => {
  it("falls back to original follow when assistantStream is requested without controller streamsListener", async () => {
    let originalFollowCalls = 0;
    const controller = {
      async *follow() {
        originalFollowCalls += 1;
        yield { type: "snapshot", cursor: -1, records: [], hasMore: false, header: {} };
      },
      page: async () => ({ cursor: -1, records: [], hasMore: false }),
      projections: async () => ({ kind: "sequenced", asOfSeq: -1, values: {} }),
      list: async () => ({ items: [] }),
    };
    const services: Record<string, unknown> = {
      sessionController: controller,
      sessionPersistence: {},
      sessionProjections: { getProjections: () => ({ asOfSeq: -1, values: {}, meta: {} }) },
      sessions: { get: () => undefined },
    };
    const cleanups: Array<() => void> = [];
    const ctx = {
      get: (name: string) => services[name],
      sessionController: controller,
      sessions: services.sessions,
      inject(deps: string[], cb: (branch: Context) => void) {
        if (deps.every((d) => services[d] !== undefined)) cb(ctx as unknown as Context);
      },
      effect(run: () => () => void) {
        cleanups.push(run());
      },
      on: () => () => {},
      logger: { debug() {}, warn() {} },
    };

    applyHistory(ctx as unknown as Context, { activation: "on-prompt" });
    try {
      const frames: unknown[] = [];
      for await (const frame of (
        controller.follow as (r: unknown, s: AbortSignal) => AsyncIterable<unknown>
      )(
        {
          address: { kind: "session", sessionId: SessionId("s-stream") },
          assistantStream: true,
        },
        new AbortController().signal,
      )) {
        frames.push(frame);
      }
      expect(originalFollowCalls).toBe(1);
      expect(frames).toHaveLength(1);
    } finally {
      for (const fn of cleanups) fn();
    }
  });
});

describe("preindex options and headerOf", () => {
  it("defaults --index-path to session-index.sqlite and parses header frames without trailing newline", async () => {
    const dir = await makeTempDir("session-optimize-preindex-");
    const prevHome = process.env.DSH_HOME;
    process.env.DSH_HOME = dir;
    try {
      const opts = preindexOptions();
      expect(opts.indexPath).toBe(join(dir, "session-index.sqlite"));
    } finally {
      if (prevHome === undefined) delete process.env.DSH_HOME;
      else process.env.DSH_HOME = prevHome;
    }

    const noNewlineLog = join(dir, "session.v4.jsonl.zstd");
    const header = { type: "session", version: 4, id: "no-nl", origin: "user" };
    // Deliberately omit the trailing `\n` so plain.indexOf(0x0a) === -1.
    await writeFile(noNewlineLog, zstdCompressSync(JSON.stringify(header)));
    const parsed = await headerOf(noNewlineLog);
    expect(parsed).toEqual(header);
  });
});
