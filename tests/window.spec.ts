// Differential test: the windowed opening must produce the same page the
// whole-log `paginate` rule produces, and restore projections from the
// checkpoint floor rather than from event zero.
import { appendFile, mkdtemp, mkdir, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { zstdCompressSync } from "node:zlib";
import { Context } from "@deepseek-ai/cordis";
import { SessionId, SessionSeq } from "@deepseek-ai/dsh-session";
import type { SessionEvent } from "@deepseek-ai/dsh-session";
import { pageRecords, paginate } from "@deepseek-ai/dsh-api-session-controller/src/history.ts";
import { afterEach, describe, expect, it } from "vitest";
import { FrameIndex } from "../src/frames.ts";
import { apply as applyHistory } from "../src/history.ts";
import IndexedJsonlPersistence from "../src/persistence.ts";
import { stateFor } from "../src/store.ts";
import { HistoryWindow, paginateSuffix } from "../src/window.ts";

const roots: string[] = [];
const disposables: Array<{ dispose(): void }> = [];

function track<T extends { dispose(): void }>(resource: T): T {
  disposables.push(resource);
  return resource;
}

afterEach(async () => {
  for (const resource of disposables.splice(0).reverse()) {
    resource.dispose();
  }
  await Promise.all(roots.splice(0).map((root) => rm(root, { recursive: true, force: true })));
});

interface Fixture {
  readonly root: string;
  readonly logPath: string;
  readonly cacheRoot: string;
  readonly header: Record<string, unknown>;
  readonly events: readonly Record<string, unknown>[];
  readonly lastSeq: number;
}

async function fixture(options: { seeded?: boolean } = {}): Promise<Fixture> {
  const root = await mkdtemp(join(tmpdir(), "session-optimize-"));
  roots.push(root);
  const logPath = join(root, "session.v4.jsonl.zstd");
  const cacheRoot = join(root, "cache");
  await mkdir(cacheRoot, { recursive: true });
  const id = "session-test";
  const header = {
    type: "session",
    version: 4,
    id,
    createdAt: 1,
    cwd: "/tmp/work",
    isSeeded: options.seeded ?? false,
    delegationDepth: 0,
  };
  const events: Record<string, unknown>[] = [];
  let seq = 0;
  for (let turn = 0; turn < 12; turn += 1) {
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
  for (let index = 0; index < events.length; index += 3) {
    const lines = events
      .slice(index, index + 3)
      .map((event) => `${JSON.stringify(event)}\n`)
      .join("");
    frames.push(zstdCompressSync(lines));
  }
  await writeFile(logPath, Buffer.concat(frames));

  const floor = seq - 6;
  const document = {
    version: 7,
    record: {
      identity: {
        formatVersion: 4,
        createdAt: 1,
        cwd: "/tmp/work",
        isSeeded: false,
        inheritedEventCount: 0,
      },
      rows: {
        tokenUsage: { ver: 1, seq: floor, val: {} },
      },
    },
  };
  await writeFile(join(cacheRoot, `${id}.json`), JSON.stringify(document));
  return { root, logPath, cacheRoot, header, events, lastSeq: seq - 1 };
}

function fakeContext(
  file: Fixture,
  calls: Array<{ seq: number; inheritedEventCount: number }>,
  options: {
    readonly cachedAsOfSeq?: number;
    readonly failProjections?: boolean;
    readonly stoppedUnit?: boolean;
  } = {},
): Context {
  return {
    get(name: string) {
      if (name === "sessionPersistence") {
        return {
          async stat() {
            return {
              header: file.header,
              formatStatus: "current",
              revision: "test",
              location: { kind: "jsonl", path: file.logPath },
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
            if (options.cachedAsOfSeq === undefined) return undefined;
            return {
              asOfSeq: options.cachedAsOfSeq,
              values: { tokenUsage: {} },
              meta: {},
            };
          },
          getProjections(data: { seq: number; inheritedEventCount: number }) {
            if (options.failProjections === true) throw new Error("projection fold error");
            calls.push({ seq: data.seq, inheritedEventCount: data.inheritedEventCount });
            if (options.stoppedUnit === true) {
              return {
                asOfSeq: data.seq - 1,
                values: {},
                meta: {},
                error: new Error("stopped unit"),
              };
            }
            return {
              asOfSeq: data.seq - 1,
              values: { tokenUsage: {} },
              meta: {},
            };
          },
        };
      }
      return undefined;
    },
    logger: { warn() {}, debug() {} },
  } as unknown as Context;
}

describe("HistoryWindow", () => {
  it("serves the same page as the whole-log rule", async () => {
    const file = await fixture();
    const calls: Array<{ seq: number; inheritedEventCount: number }> = [];
    const window = new HistoryWindow(fakeContext(file, calls, { cachedAsOfSeq: file.lastSeq }), {
      cacheRoot: file.cacheRoot,
    });
    const opening = await window.open(
      {
        sessionId: SessionId("session-test"),
        maxMessages: 2,
        turnWindow: { minMessages: 1, minTurns: 1 },
        needProjections: true,
      },
      new AbortController().signal,
    );

    const indexed: SessionEvent[] = [];
    indexed.length = file.lastSeq + 1;
    // Fixture envelopes carry the fields `paginate` reads; the production cast
    // happens once at the validated JSONL boundary.
    for (const event of file.events)
      indexed[event.seq as number] = event as unknown as SessionEvent;
    const expected = paginate(indexed, undefined, 2, SessionSeq(file.lastSeq), {
      minMessages: 1,
      minTurns: 1,
    });

    expect(opening).toBeDefined();
    expect(opening?.records).toEqual(pageRecords(expected.events));
    expect(opening?.cursor).toBe(file.lastSeq);
    expect(opening?.hasMore).toBe(expected.hasMore);
    expect(opening?.projections).toEqual({
      asOfSeq: file.lastSeq,
      values: { tokenUsage: {} },
    });
    expect(calls).toHaveLength(0);
  });

  it("folds full-log windows on cache miss and declines when a projection unit stops with an error", async () => {
    const file = await fixture();
    const calls: Array<{ seq: number; inheritedEventCount: number }> = [];
    const okWindow = new HistoryWindow(fakeContext(file, calls), {
      cacheRoot: file.cacheRoot,
      buildFramesOnOpen: false,
    });
    const opening = await okWindow.open(
      {
        sessionId: SessionId("session-test"),
        maxMessages: 100,
        needProjections: true,
      },
      new AbortController().signal,
    );
    expect(opening).toBeDefined();
    expect(opening?.projections).toEqual({
      asOfSeq: file.lastSeq,
      values: { tokenUsage: {} },
    });
    expect(calls).toEqual([{ seq: file.lastSeq + 1, inheritedEventCount: 0 }]);

    const stoppedWindow = new HistoryWindow(fakeContext(file, [], { stoppedUnit: true }), {
      cacheRoot: file.cacheRoot,
      buildFramesOnOpen: false,
    });
    await expect(
      stoppedWindow.open(
        {
          sessionId: SessionId("session-test"),
          maxMessages: 100,
          needProjections: true,
        },
        new AbortController().signal,
      ),
    ).resolves.toBeUndefined();
  });

  it("serves the same page from persisted frame spans", async () => {
    const file = await fixture();
    const bytes = await readFile(file.logPath);
    const info = await stat(file.logPath);
    const indexPath = join(file.root, "index.sqlite");
    await track(new FrameIndex(indexPath)).build(
      SessionId("session-test"),
      4,
      bytes,
      info.size,
      info.mtimeMs,
    );
    const window = track(
      new HistoryWindow(fakeContext(file, [], { cachedAsOfSeq: file.lastSeq }), {
        cacheRoot: file.cacheRoot,
        indexPath,
      }),
    );
    const opening = await window.open(
      {
        sessionId: SessionId("session-test"),
        maxMessages: 2,
        turnWindow: { minMessages: 1, minTurns: 1 },
        needProjections: false,
      },
      new AbortController().signal,
    );
    const indexed: SessionEvent[] = [];
    indexed.length = file.lastSeq + 1;
    for (const event of file.events)
      indexed[event.seq as number] = event as unknown as SessionEvent;
    const expected = paginate(indexed, undefined, 2, SessionSeq(file.lastSeq), {
      minMessages: 1,
      minTurns: 1,
    });
    expect(opening?.records).toEqual(pageRecords(expected.events));
    expect(opening?.cursor).toBe(file.lastSeq);
  });

  it("declines a window above the decoded byte bound", async () => {
    const file = await fixture();
    const window = new HistoryWindow(fakeContext(file, [], { cachedAsOfSeq: file.lastSeq }), {
      cacheRoot: file.cacheRoot,
      maxWindowBytes: 1,
    });
    await expect(
      window.page(
        {
          sessionId: SessionId("session-test"),
          maxMessages: 2,
          needProjections: false,
        },
        new AbortController().signal,
      ),
    ).resolves.toBeUndefined();
  });

  it("declines a seeded Session without matching cache/checkpoint and a partial window without cache", async () => {
    const seeded = await fixture({ seeded: true });
    const calls: Array<{ seq: number; inheritedEventCount: number }> = [];
    const window = new HistoryWindow(fakeContext(seeded, calls), { cacheRoot: seeded.cacheRoot });
    await expect(
      window.open(
        {
          sessionId: SessionId("session-test"),
          maxMessages: 100,
          needProjections: true,
        },
        new AbortController().signal,
      ),
    ).resolves.toBeUndefined();

    const plain = await fixture();
    const noCache = new HistoryWindow(fakeContext(plain, []), {});
    await expect(
      noCache.open(
        {
          sessionId: SessionId("session-test"),
          maxMessages: 2,
          needProjections: true,
        },
        new AbortController().signal,
      ),
    ).resolves.toBeUndefined();
  });

  it("incrementally extends FrameIndex when new frames are appended past meta.size", async () => {
    const file = await fixture();
    const bytes = await readFile(file.logPath);
    const info1 = await stat(file.logPath);
    const indexPath = join(file.root, "index.sqlite");
    const frameIndex = track(new FrameIndex(indexPath));
    await frameIndex.build(SessionId("session-test"), 4, bytes, info1.size, info1.mtimeMs);

    // Append one new turn (4 events) in a new Zstandard frame.
    let nextSeq = file.lastSeq + 1;
    const appendedEvents = [
      { type: "turn/start", seq: nextSeq++, time: nextSeq, data: { turn: 99 } },
      {
        type: "user/message",
        seq: nextSeq++,
        time: nextSeq,
        surfaceOp: "append",
        data: { role: "user", content: [] },
      },
      {
        type: "assistant/message",
        seq: nextSeq++,
        time: nextSeq,
        surfaceOp: "append",
        data: { role: "assistant", content: [] },
      },
      { type: "turn/end", seq: nextSeq++, time: nextSeq, data: { turn: 99 } },
    ];
    const extraFrame = zstdCompressSync(
      appendedEvents.map((e) => `${JSON.stringify(e)}\n`).join(""),
    );
    await appendFile(file.logPath, extraFrame);
    const info2 = await stat(file.logPath);
    expect(info2.size).toBeGreaterThan(info1.size);

    // Exact lookup misses, while lookupOrExtend reuses existing rows + appends only the new frame.
    expect(
      frameIndex.lookup(SessionId("session-test"), 4, info2.size, info2.mtimeMs),
    ).toBeUndefined();
    const extended = await frameIndex.lookupOrExtend(
      SessionId("session-test"),
      4,
      file.logPath,
      info2.size,
      info2.mtimeMs,
    );
    expect(extended).toBeDefined();
    expect(extended?.at(-1)?.lastSeq).toBe(nextSeq - 1);
    // Subsequent exact lookup now hits the updated frame_meta directly.
    expect(frameIndex.lookup(SessionId("session-test"), 4, info2.size, info2.mtimeMs)?.length).toBe(
      extended?.length,
    );
  });

  it("serves seeded Sessions and zero-I/O in-memory projection cache hits", async () => {
    const seeded = await fixture({ seeded: true });
    // Overwrite checkpoint with matching `isSeeded: true` identity.
    const doc = {
      version: 7,
      record: {
        identity: {
          formatVersion: 4,
          createdAt: 1,
          cwd: "/tmp/work",
          isSeeded: true,
          inheritedEventCount: 4,
        },
        rows: { tokenUsage: { ver: 1, seq: seeded.lastSeq, val: { total: 42 } } },
      },
    };
    await writeFile(join(seeded.cacheRoot, "session-test.json"), JSON.stringify(doc));

    const memCtx = {
      get(name: string) {
        if (name === "sessionPersistence") {
          return {
            async stat() {
              return {
                header: seeded.header,
                formatStatus: "current",
                revision: "test",
                location: { kind: "jsonl", path: seeded.logPath },
              };
            },
          };
        }
        if (name === "sessionProjections") {
          return {
            getProjectionsFromCache() {
              return { asOfSeq: seeded.lastSeq, values: { tokenUsage: { total: 42 } }, meta: {} };
            },
          };
        }
        return undefined;
      },
      logger: { warn() {}, debug() {} },
    } as unknown as Context;

    // Works even with NO cacheRoot configured because in-memory cache covers cursor.
    const win = new HistoryWindow(memCtx, { buildFramesOnOpen: false });
    const opening = await win.open(
      { sessionId: SessionId("session-test"), maxMessages: 4, needProjections: true },
      new AbortController().signal,
    );
    expect(opening).toBeDefined();
    expect(opening?.cursor).toBe(seeded.lastSeq);
    expect(opening?.projections).toEqual({
      asOfSeq: seeded.lastSeq,
      values: { tokenUsage: { total: 42 } },
    });
  });

  it("matches upstream paginate() bit-for-bit via paginateSuffix without sparse arrays", async () => {
    const file = await fixture();
    const typed = file.events as unknown as SessionEvent[];
    const suffixStart = 20;
    const suffix = typed.slice(suffixStart);
    const expected = paginate(typed, undefined, 4, SessionSeq(file.lastSeq), {
      minMessages: 2,
      minTurns: 2,
    });
    const actual = paginateSuffix(suffix, suffixStart, undefined, 4, SessionSeq(file.lastSeq), {
      minMessages: 2,
      minTurns: 2,
    });
    expect(actual).toEqual(expected);
  });

  it("accelerates cold skills/list and commands/list without activating the Agent", async () => {
    const file = await fixture();
    let originalSkillsCalls = 0;
    let originalGatewayCalls = 0;
    let originalStreamCalls = 0;
    let acquiredPreset: string | undefined;
    let leasedDisposed = false;
    const presetScopeKey = { preset: "kagari" };
    const sessionCreatedListeners = new Set<(session: { id: string }) => void>();

    const skillCatalog = {
      async list(..._args: unknown[]) {
        originalSkillsCalls += 1;
        return { skills: [] };
      },
    };
    const gateway = {
      async invokeRpc(..._args: unknown[]) {
        originalGatewayCalls += 1;
        return { ok: true, value: ["fallback"] };
      },
      async openWireStream(..._args: unknown[]) {
        originalStreamCalls += 1;
        return (async function* () {
          yield { checkout: { state: "ready" } };
        })();
      },
    };
    const services: Record<string, unknown> = {
      sessionPersistence: {
        async stat(id: string) {
          if (id !== "session-test") return undefined;
          return {
            header: file.header,
            formatStatus: "current",
            revision: "rev",
            location: { kind: "jsonl", path: file.logPath },
          };
        },
      },
      sessions: { get: () => undefined },
      agents: { get: () => undefined },
      workingDirectory: { defaultDirectory: "/default" },
      sessionProjections: {
        getProjectionsFromCache() {
          return {
            asOfSeq: file.lastSeq,
            values: { workingDirectory: "/proj", agentPreset: "kagari" },
            meta: {},
          };
        },
      },
      agentPresets: {
        async acquireScope(preset: string | undefined) {
          acquiredPreset = preset;
          return {
            key: presetScopeKey,
            async [Symbol.asyncDispose]() {
              leasedDisposed = true;
            },
          };
        },
      },
      skills: {
        async list(opts: { cwd: string; scope?: unknown }) {
          expect(opts.cwd).toBe("/proj");
          expect(opts.scope).toBe(presetScopeKey);
          return [
            {
              name: "fast-skill",
              description: "desc",
              invocation: { userInvocable: true, modelInvocable: true },
            },
            {
              name: "hidden-skill",
              description: "hidden",
              invocation: { userInvocable: false, modelInvocable: true },
            },
          ];
        },
      },
      commands: {
        list(scope: unknown) {
          expect(scope).toBe(presetScopeKey);
          return [{ name: "plan", description: "Plan mode" }];
        },
      },
      sessionSkillCatalog: skillCatalog,
      typertGateway: gateway,
    };

    const cleanups: Array<() => void> = [];
    const ctx = {
      get(name: string) {
        return services[name];
      },
      sessions: services.sessions,
      inject(deps: string[], cb: (branch: Context) => void) {
        if (deps.every((d) => services[d] !== undefined)) cb(ctx as unknown as Context);
      },
      effect(run: () => () => void) {
        cleanups.push(run());
      },
      on(event: string, listener: (session: { id: string }) => void) {
        if (event === "session/created") {
          sessionCreatedListeners.add(listener);
          return () => {
            sessionCreatedListeners.delete(listener);
          };
        }
        return () => {};
      },
      logger: { debug() {}, warn() {} },
    };

    applyHistory(ctx as unknown as Context, { activation: "on-prompt" });

    // Cold skills/list hits fast path (0 fallback calls).
    const skillsRes = await skillCatalog.list(
      { sessionId: SessionId("session-test") } as never,
      new AbortController().signal,
    );
    expect(originalSkillsCalls).toBe(0);
    expect(acquiredPreset).toBe("kagari");
    expect(leasedDisposed).toBe(true);
    expect(skillsRes).toEqual({
      skills: [{ name: "fast-skill", description: "desc", modelInvocable: true }],
    });

    // Cold commands/list hits fast path for owner peer without activating Agent.
    leasedDisposed = false;
    const cmdRes = await gateway.invokeRpc(
      "commands/list",
      { args: { agentId: "session-test" } },
      new AbortController().signal,
      { principal: { kind: "owner" } },
    );
    expect(originalGatewayCalls).toBe(0);
    expect(leasedDisposed).toBe(true);
    expect(cmdRes).toEqual({ ok: true, value: [{ name: "plan", description: "Plan mode" }] });

    // Non-owner peers always fall through to upstream remote-access enforcement.
    const nonOwnerRes = await gateway.invokeRpc(
      "commands/list",
      { args: { agentId: "session-test" } },
      new AbortController().signal,
      { principal: { kind: "guest" } },
    );
    expect(originalGatewayCalls).toBe(1);
    expect(nonOwnerRes).toEqual({ ok: true, value: ["fallback"] });

    // Cold goals/get serves durable goal projection as disarmed without activating Agent.
    services.goals = {};
    let goalValue: unknown = null;
    services.sessionProjections = {
      getProjectionsFromCache(_header: unknown, keys?: readonly string[]) {
        if (keys?.includes("goal")) {
          return { asOfSeq: file.lastSeq, values: { goal: goalValue }, meta: {} };
        }
        return {
          asOfSeq: file.lastSeq,
          values: { workingDirectory: "/proj", agentPreset: "kagari" },
          meta: {},
        };
      },
    };
    const emptyGoalRes = await gateway.invokeRpc(
      "goals/get",
      { args: { agentId: "session-test" } },
      new AbortController().signal,
      { principal: { kind: "owner" } },
    );
    expect(originalGatewayCalls).toBe(1);
    expect(emptyGoalRes).toEqual({ ok: true, value: undefined });

    goalValue = {
      goal: { id: "goal-1", revision: 2, objective: "Ship", phase: "active", maxGoalRounds: 10 },
      roundsStarted: 3,
      createdAt: 100,
      updatedAt: 200,
    };
    const activeGoalRes = await gateway.invokeRpc(
      "goals/get",
      { args: { agentId: "session-test" } },
      new AbortController().signal,
      { principal: { kind: "owner" } },
    );
    expect(originalGatewayCalls).toBe(1);
    expect(activeGoalRes).toEqual({
      ok: true,
      value: {
        id: "goal-1",
        revision: 2,
        objective: "Ship",
        phase: "active",
        maxGoalRounds: 10,
        roundsStarted: 3,
        createdAt: 100,
        updatedAt: 200,
        activation: "disarmed",
      },
    });

    // Non-owner goals/get falls through to upstream remote-access enforcement.
    const guestGoalRes = await gateway.invokeRpc(
      "goals/get",
      { args: { agentId: "session-test" } },
      new AbortController().signal,
      { principal: { kind: "guest" } },
    );
    expect(originalGatewayCalls).toBe(2);
    expect(guestGoalRes).toEqual({ ok: true, value: ["fallback"] });

    // Live agent goals/get falls through to upstream so live armed activation is preserved.
    services.agents = { get: (id: string) => (id === "session-test" ? { id } : undefined) };
    const liveGoalRes = await gateway.invokeRpc(
      "goals/get",
      { args: { agentId: "session-test" } },
      new AbortController().signal,
      { principal: { kind: "owner" } },
    );
    expect(originalGatewayCalls).toBe(3);
    expect(liveGoalRes).toEqual({ ok: true, value: ["fallback"] });

    // Cold forgePanel/follow yields initial pending state without activating Session,
    // then hands off seamlessly to upstream once `session/created` fires.
    services.agents = { get: () => undefined };
    services.forgePanel = {};
    const forgeAc = new AbortController();
    const forgeStream = await gateway.openWireStream(
      "forgePanel/follow",
      { args: { sessionId: "session-test" } },
      (async function* () {})(),
      { principal: { kind: "owner" } },
      forgeAc.signal,
      new AbortController(),
    );
    const iter = forgeStream[Symbol.asyncIterator]();
    const firstFrame = await iter.next();
    expect(originalStreamCalls).toBe(0);
    expect(firstFrame.done).toBe(false);
    expect(firstFrame.value).toMatchObject({
      checkout: { state: "pending" },
      worktree: { editable: false, namePrefix: "dsh/" },
    });

    // Simulate Session activation: stream transitions seamlessly to upstream live stream.
    let liveSession: { id: string } | undefined = { id: "session-test" };
    services.sessions = { get: (id: string) => (id === "session-test" ? liveSession : undefined) };
    (ctx as { sessions: unknown }).sessions = services.sessions;
    for (const listener of sessionCreatedListeners) listener(liveSession);
    const secondFrame = await iter.next();
    expect(originalStreamCalls).toBe(1);
    expect(secondFrame.value).toEqual({ checkout: { state: "ready" } });
    liveSession = undefined;
    forgeAc.abort();

    for (const fn of cleanups) fn();
  });

  it("matches upstream paginate() bit-for-bit across multi-frame turns and preserves assistant streams", async () => {
    const root = await mkdtemp(join(tmpdir(), "session-optimize-multiframe-"));
    roots.push(root);
    const logPath = join(root, "session.v4.jsonl.zstd");
    const id = "session-multiframe";
    const header = {
      type: "session",
      version: 4,
      id,
      createdAt: 1,
      cwd: "/tmp/work",
      isSeeded: false,
      delegationDepth: 0,
    };
    // Build 6 multi-step turns where each turn has 1 user/message + 4 assistant/messages
    // with real `data.stream` arrays, split 2 events per Zstd frame so `minMessages` is
    // reached mid-turn several frames before the turn's `turn/start`.
    const events: Record<string, unknown>[] = [];
    let seq = 0;
    for (let turn = 0; turn < 6; turn += 1) {
      events.push({ type: "turn/start", seq: seq++, time: seq, data: { turn } });
      events.push({
        type: "user/message",
        seq: seq++,
        time: seq,
        surfaceOp: "append",
        data: { role: "user", content: [{ type: "text", text: `turn-${turn}` }] },
      });
      for (let step = 0; step < 4; step += 1) {
        events.push({
          type: "assistant/message",
          seq: seq++,
          time: seq,
          surfaceOp: "append",
          data: {
            role: "assistant",
            content: [{ type: "text", text: `reply-${turn}-${step}` }],
            stream: [{ type: "text-delta", text: `reply-${turn}-${step}`, time: seq }],
          },
        });
      }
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

    const multiFixture: Fixture = {
      root,
      logPath,
      cacheRoot: join(root, "cache"),
      header,
      events,
      lastSeq: seq - 1,
    };
    const indexPath = join(root, "index.sqlite");
    const rawBytes = await readFile(logPath);
    const info = await stat(logPath);
    await track(new FrameIndex(indexPath)).build(
      SessionId(id),
      4,
      rawBytes,
      info.size,
      info.mtimeMs,
    );

    const indexedEvents: SessionEvent[] = [];
    indexedEvents.length = multiFixture.lastSeq + 1;
    for (const event of events) {
      indexedEvents[event.seq as number] = event as unknown as SessionEvent;
    }

    // Verify BOTH indexed (with direct beforeSeq seek) AND unindexed (reverse tail chunks)
    // walk backwards page-by-page from end to beginning and match upstream `paginate()` bit-for-bit.
    for (const mode of ["indexed", "unindexed"] as const) {
      const win = track(
        new HistoryWindow(fakeContext(multiFixture, []), {
          indexPath: mode === "indexed" ? indexPath : undefined,
          buildFramesOnOpen: false,
        }),
      );
      let beforeSeq: number | undefined;
      let pages = 0;
      for (;;) {
        const actual = await win.page(
          {
            sessionId: SessionId(id),
            maxMessages: 500,
            turnWindow: { minMessages: 2, minTurns: 1 },
            beforeSeq,
            needProjections: false,
          },
          new AbortController().signal,
        );
        const expected = paginate(
          indexedEvents,
          beforeSeq === undefined ? undefined : (beforeSeq as never),
          500,
          SessionSeq(multiFixture.lastSeq),
          { minMessages: 2, minTurns: 1 },
        );
        expect(actual).toBeDefined();
        expect(actual?.cursor).toBe(multiFixture.lastSeq);
        expect(actual?.hasMore).toBe(expected.hasMore);
        expect(actual?.records).toEqual(pageRecords(expected.events));
        // Confirm `assistant/message.data.stream` is never stripped or mutated.
        for (const rec of actual?.records ?? []) {
          if (rec.type === "event" && rec.event.type === "assistant/message") {
            const data = rec.event.data as { stream?: unknown };
            expect(Array.isArray(data.stream)).toBe(true);
          }
        }
        pages += 1;
        if (!actual?.hasMore) break;
        const firstRec = actual.records[0];
        beforeSeq = firstRec?.type === "event" ? firstRec.event.seq : undefined;
        expect(beforeSeq).toBeTypeOf("number");
      }
      expect(pages).toBe(6);
    }

    // Verify `throughSeq` cut and `beforeSeq: 0` empty-page edge cases match upstream cursor semantics.
    const indexedWin = track(
      new HistoryWindow(fakeContext(multiFixture, []), {
        indexPath,
        buildFramesOnOpen: false,
      }),
    );
    const zeroPage = await indexedWin.page(
      {
        sessionId: SessionId(id),
        maxMessages: 50,
        beforeSeq: 0,
        needProjections: false,
      },
      new AbortController().signal,
    );
    expect(zeroPage?.records).toEqual([]);
    expect(zeroPage?.hasMore).toBe(false);
    expect(zeroPage?.cursor).toBe(multiFixture.lastSeq);

    const cutSeq = 17;
    const throughPage = await indexedWin.page(
      {
        sessionId: SessionId(id),
        maxMessages: 50,
        throughSeq: cutSeq,
        turnWindow: { minMessages: 1, minTurns: 1 },
        needProjections: false,
      },
      new AbortController().signal,
    );
    const expectedThrough = paginate(indexedEvents, undefined, 50, SessionSeq(cutSeq), {
      minMessages: 1,
      minTurns: 1,
    });
    expect(throughPage?.cursor).toBe(cutSeq);
    expect(throughPage?.hasMore).toBe(expectedThrough.hasMore);
    expect(throughPage?.records).toEqual(pageRecords(expectedThrough.events));
  });

  it("reuses FrameIndex in-memory cache and invalidates when artifact changes", async () => {
    const file = await fixture();
    const bytes = await readFile(file.logPath);
    const info1 = await stat(file.logPath);
    const indexPath = join(file.root, "lru.sqlite");
    const frameIndex = track(new FrameIndex(indexPath));
    await frameIndex.build(SessionId("session-test"), 4, bytes, info1.size, info1.mtimeMs);

    const first = frameIndex.lookup(SessionId("session-test"), 4, info1.size, info1.mtimeMs);
    const second = frameIndex.lookup(SessionId("session-test"), 4, info1.size, info1.mtimeMs);
    expect(first).toBeDefined();
    expect(second).toBe(first);
    expect(
      frameIndex.lookup(SessionId("session-test"), 4, info1.size + 1, info1.mtimeMs),
    ).toBeUndefined();
  });

  it("coalesces concurrent identical session/list calls without TTL staleness or payload mutation", async () => {
    let calls = 0;
    let release!: () => void;
    let gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const controller = {
      follow: async function* () {},
      page: async () => ({ cursor: -1, records: [], hasMore: false }),
      projections: async () => ({ kind: "sequenced", asOfSeq: -1, values: {} }),
      async list(request: { cursor?: string }) {
        calls += 1;
        const callNum = calls;
        await gate;
        return {
          items: [{ id: `s-${callNum}-${request.cursor ?? "root"}`, extra: { untouched: true } }],
        };
      },
    };
    const services: Record<string, unknown> = {
      sessionController: controller,
      sessionPersistence: {},
      sessionProjections: {},
      sessions: { get: () => undefined },
    };
    const cleanups: Array<() => void> = [];
    const ctx = {
      get(name: string) {
        return services[name];
      },
      sessionController: controller,
      sessions: services.sessions,
      inject(deps: string[], cb: (branch: Context) => void) {
        if (deps.every((d) => services[d] !== undefined)) cb(ctx as unknown as Context);
      },
      effect(run: () => () => void) {
        cleanups.push(run());
      },
      on() {
        return () => {};
      },
      logger: { debug() {}, warn() {} },
    };

    applyHistory(ctx as unknown as Context, { activation: "on-prompt" });

    // Two concurrent calls with the same cursor share one in-flight execution;
    // a third call with a different cursor executes independently.
    const ac1 = new AbortController();
    const ac2 = new AbortController();
    const p1 = (controller.list as (r: { cursor?: string }, s: AbortSignal) => Promise<unknown>)(
      {},
      ac1.signal,
    );
    const p2 = (controller.list as (r: { cursor?: string }, s: AbortSignal) => Promise<unknown>)(
      {},
      ac2.signal,
    );
    const pOther = (
      controller.list as (r: { cursor?: string }, s: AbortSignal) => Promise<unknown>
    )({ cursor: "next" }, new AbortController().signal);
    // Aborting one waiter rejects only that waiter without cancelling the shared run.
    ac1.abort(new Error("caller-aborted"));
    await expect(p1).rejects.toThrow("caller-aborted");

    release();
    const [r2, rOther] = await Promise.all([p2, pOther]);
    expect(calls).toBe(2);
    expect(r2).toEqual({ items: [{ id: "s-1-root", extra: { untouched: true } }] });
    expect(rOther).toEqual({ items: [{ id: "s-2-next", extra: { untouched: true } }] });

    // Once settled, the next call executes fresh (no TTL staleness).
    gate = Promise.resolve();
    const r3 = await (
      controller.list as (r: { cursor?: string }, s: AbortSignal) => Promise<unknown>
    )({}, new AbortController().signal);
    expect(calls).toBe(3);
    expect(r3).toEqual({ items: [{ id: "s-3-root", extra: { untouched: true } }] });

    for (const fn of cleanups) fn();
  });

  it("keys inflight session/list on full request and aborts underlying call when all waiters cancel", async () => {
    const observed: Array<{ request: Record<string, unknown>; signal: AbortSignal }> = [];
    const gates: Array<() => void> = [];
    const controller = {
      follow: async function* () {},
      page: async () => ({ cursor: -1, records: [], hasMore: false }),
      projections: async () => ({ kind: "sequenced", asOfSeq: -1, values: {} }),
      list(request: Record<string, unknown>, signal: AbortSignal) {
        const index = observed.length;
        observed.push({ request, signal });
        return new Promise((resolve, reject) => {
          const onAbort = () => reject(signal.reason ?? new Error("aborted"));
          signal.addEventListener("abort", onAbort, { once: true });
          gates.push(() => {
            signal.removeEventListener("abort", onAbort);
            resolve({ items: [{ id: `call-${index}`, request }] });
          });
        });
      },
    };
    const services: Record<string, unknown> = {
      sessionController: controller,
      sessionPersistence: {},
      sessionProjections: {},
      sessions: { get: () => undefined },
    };
    const cleanups: Array<() => void> = [];
    const ctx = {
      get(name: string) {
        return services[name];
      },
      sessionController: controller,
      sessions: services.sessions,
      inject(deps: string[], cb: (branch: Context) => void) {
        if (deps.every((d) => services[d] !== undefined)) cb(ctx as unknown as Context);
      },
      effect(run: () => () => void) {
        cleanups.push(run());
      },
      on() {
        return () => {};
      },
      logger: { debug() {}, warn() {} },
    };

    applyHistory(ctx as unknown as Context, { activation: "on-prompt" });
    const listFn = controller.list as (
      r: Record<string, unknown>,
      s: AbortSignal,
    ) => Promise<{ items: Array<{ id: string; request: Record<string, unknown> }> }>;

    // Requests with the same cursor but different non-cursor fields must NOT collide.
    const acA1 = new AbortController();
    const acA2 = new AbortController();
    const acB = new AbortController();
    const pA1 = listFn({ limit: 10, includeSubagents: false }, acA1.signal);
    const pA2 = listFn({ includeSubagents: false, limit: 10 }, acA2.signal);
    const pB = listFn({ limit: 50, includeSubagents: true }, acB.signal);
    expect(observed).toHaveLength(2);

    // Aborting 1 of 2 waiters keeps the underlying signal un-aborted.
    acA1.abort(new Error("waiter-1-cancelled"));
    await expect(pA1).rejects.toThrow("waiter-1-cancelled");
    expect(observed[0]?.signal.aborted).toBe(false);

    // Aborting the final waiter cancels the underlying AbortController immediately.
    acA2.abort(new Error("waiter-2-cancelled"));
    await expect(pA2).rejects.toThrow("waiter-2-cancelled");
    expect(observed[0]?.signal.aborted).toBe(true);

    // Independent request B is unaffected and resolves normally.
    expect(observed[1]?.signal.aborted).toBe(false);
    gates[1]?.();
    const resB = await pB;
    expect(resB.items[0]?.id).toBe("call-1");

    for (const fn of cleanups) fn();
  });

  it("invalidates persistence check timestamps on create/stat and cleans up bucket on dispose", async () => {
    const root = await mkdtemp(join(tmpdir(), "session-optimize-persist-"));
    roots.push(root);
    const corpusRoot = join(root, "sessions");
    const indexPath = join(root, "index.sqlite");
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

    // Create an initial session through the persistence wrapper.
    const h1 = await persistence.create({
      version: 4,
      id: SessionId("s-1"),
      createdAt: 1,
      cwd: "/tmp/work",
      isSeeded: false,
      delegationDepth: 0,
    });
    await h1.flush();
    await h1.close();

    // Populate list and catalog check timestamps.
    const initial = await persistence.list();
    expect(initial).toHaveLength(1);
    const catalog = await persistence.listCatalog();
    expect(catalog).toHaveLength(1);
    expect(stateFor(indexPath).listCheckedAt).toBeTypeOf("number");
    expect(stateFor(indexPath).catalogCheckedAt).toBeTypeOf("number");

    // create() invalidates both timestamps so a newly created session is visible immediately.
    const h2 = await persistence.create({
      version: 4,
      id: SessionId("s-2"),
      createdAt: 2,
      cwd: "/tmp/work",
      isSeeded: false,
      delegationDepth: 0,
    });
    await h2.flush();
    await h2.close();
    expect(stateFor(indexPath).listCheckedAt).toBeUndefined();
    expect(stateFor(indexPath).catalogCheckedAt).toBeUndefined();
    const afterCreate = await persistence.list();
    expect(afterCreate).toHaveLength(2);
    await persistence.listCatalog();
    expect(stateFor(indexPath).listCheckedAt).toBeTypeOf("number");
    expect(stateFor(indexPath).catalogCheckedAt).toBeTypeOf("number");

    // stat() on a changed file invalidates both timestamps.
    const row1 = afterCreate.find((entry: { header: { id: string } }) => entry.header.id === "s-1");
    const logPath1 = (row1 as { location?: { path?: string } })?.location?.path;
    expect(typeof logPath1).toBe("string");
    await appendFile(
      logPath1!,
      `${JSON.stringify({ type: "turn/start", seq: 0, time: 10, data: { turn: 0 } })}\n`,
      "utf8",
    );
    await persistence.stat(SessionId("s-1"));
    expect(stateFor(indexPath).listCheckedAt).toBeUndefined();
    expect(stateFor(indexPath).catalogCheckedAt).toBeUndefined();

    // Disposing clears timestamps and removes the bucket from STATES.
    await persistence.list();
    await persistence.listCatalog();
    const stateBeforeDispose = stateFor(indexPath);
    expect(stateBeforeDispose.listCheckedAt).toBeTypeOf("number");
    await fiber.dispose();
    expect(stateBeforeDispose.listCheckedAt).toBeUndefined();
    expect(stateBeforeDispose.catalogCheckedAt).toBeUndefined();
    expect(stateFor(indexPath)).not.toBe(stateBeforeDispose);
  });
});
