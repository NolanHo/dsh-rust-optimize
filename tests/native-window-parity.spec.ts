import { mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { zstdCompressSync } from "node:zlib";
import type { Context } from "@deepseek-ai/cordis";
import { SessionId, SessionLogOffset, SessionSeq } from "@deepseek-ai/dsh-session";
import type { SessionEvent } from "@deepseek-ai/dsh-session";
import { pageRecords, paginate } from "@deepseek-ai/dsh-api-session-controller/src/history.ts";
import { afterEach, describe, expect, it } from "vitest";
import { FrameIndex } from "../src/frames.ts";
import { isNativeLoaded } from "../src/native.ts";
import { HistoryWindow } from "../src/window.ts";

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

async function withMode<T>(native: boolean, fn: () => Promise<T>): Promise<T> {
  const prev = process.env.DSH_SESSION_OPTIMIZE_DISABLE_NATIVE;
  if (native) {
    delete process.env.DSH_SESSION_OPTIMIZE_DISABLE_NATIVE;
  } else {
    process.env.DSH_SESSION_OPTIMIZE_DISABLE_NATIVE = "1";
  }
  try {
    expect(isNativeLoaded()).toBe(native);
    return await fn();
  } finally {
    if (prev === undefined) delete process.env.DSH_SESSION_OPTIMIZE_DISABLE_NATIVE;
    else process.env.DSH_SESSION_OPTIMIZE_DISABLE_NATIVE = prev;
  }
}

interface RichFixture {
  readonly root: string;
  readonly logPath: string;
  readonly indexPath: string;
  readonly header: Record<string, unknown>;
  readonly events: readonly Record<string, unknown>[];
  readonly lastSeq: number;
}

async function buildRichFixture(
  options: {
    readonly turns?: number;
    readonly eventsPerFrame?: number;
    readonly openTailTurn?: boolean;
    readonly includeSurfaceReplacement?: boolean;
  } = {},
): Promise<RichFixture> {
  const root = await mkdtemp(join(tmpdir(), "session-optimize-win-parity-"));
  roots.push(root);
  const logPath = join(root, "session.v4.jsonl.zstd");
  const indexPath = join(root, "index.sqlite");
  const id = "session-parity";
  const header = {
    type: "session",
    version: 4,
    id,
    createdAt: 1000,
    cwd: "/tmp/work",
    isSeeded: false,
    delegationDepth: 0,
  };

  const turns = options.turns ?? 10;
  const events: Record<string, unknown>[] = [];
  let seq = 0;

  for (let turn = 0; turn < turns; turn += 1) {
    events.push({ type: "turn/start", seq: seq++, time: 1000 + seq, data: { turn } });
    const userSeq = seq;
    events.push({
      type: "user/message",
      seq: seq++,
      time: 1000 + seq,
      surfaceOp: "append",
      data: { role: "user", content: [{ type: "text", text: `prompt turn ${turn}` }] },
    });
    if (options.includeSurfaceReplacement && turn === turns - 2) {
      // Replacement copy must NOT count toward append-surface pagination budget
      events.push({
        type: "user/message",
        seq: seq++,
        time: 1000 + seq,
        surfaceOp: { op: "replace", startSeq: userSeq, endSeq: userSeq },
        sourceEventSeqs: [userSeq],
        data: { role: "user", content: [{ type: "text", text: `compacted prompt ${turn}` }] },
      });
    }
    events.push({
      type: "assistant/message",
      seq: seq++,
      time: 1000 + seq,
      surfaceOp: "append",
      ...(turn === turns - 1 ? { sourceEventSeqs: [userSeq] } : {}),
      data: {
        turn,
        step: 0,
        message: {
          role: "assistant",
          content: [{ type: "text", text: `answer turn ${turn}` }],
        },
      },
    });
    if (!(options.openTailTurn && turn === turns - 1)) {
      events.push({
        type: "turn/end",
        seq: seq++,
        time: 1000 + seq,
        data: { turn, reason: { kind: "completed" } },
      });
    }
  }

  const perFrame = options.eventsPerFrame ?? 2;
  const frames: Buffer[] = [zstdCompressSync(`${JSON.stringify(header)}\n`)];
  for (let i = 0; i < events.length; i += perFrame) {
    frames.push(
      zstdCompressSync(
        events
          .slice(i, i + perFrame)
          .map((e) => `${JSON.stringify(e)}\n`)
          .join(""),
      ),
    );
  }
  await writeFile(logPath, Buffer.concat(frames));

  const bytes = await readFile(logPath);
  const info = await stat(logPath);
  const fi = new FrameIndex(indexPath);
  await fi.build(SessionId(id), 4, bytes, info.size, info.mtimeMs);
  fi.dispose();

  return { root, logPath, indexPath, header, events, lastSeq: seq - 1 };
}

function makeFakeContext(fixture: RichFixture): Context {
  return {
    get(name: string) {
      if (name === "sessionPersistence") {
        return {
          async stat() {
            return {
              header: fixture.header,
              formatStatus: "current",
              revision: "rev-1",
              location: { kind: "jsonl", path: fixture.logPath },
            };
          },
        };
      }
      return undefined;
    },
    logger: { warn() {}, debug() {} },
  } as unknown as Context;
}

describe("Milestone 1A: native vs JS window reader parity", () => {
  it("matches across beforeSeq, throughSeq, turnWindow, maxMessages, replacement ops, and sourceEventSeqs", async () => {
    const fixture = await buildRichFixture({
      turns: 10,
      eventsPerFrame: 2,
      includeSurfaceReplacement: true,
    });
    const indexedEvents: SessionEvent[] = [];
    indexedEvents.length = fixture.lastSeq + 1;
    for (const e of fixture.events) {
      indexedEvents[e.seq as number] = e as unknown as SessionEvent;
    }

    const scenarios: Array<{
      readonly name: string;
      readonly maxMessages: number;
      readonly turnWindow?: { minMessages: number; minTurns: number };
      readonly beforeSeq?: number;
      readonly throughSeq?: number;
    }> = [
      { name: "default tail maxMessages=3", maxMessages: 3 },
      { name: "maxMessages=1 with sourceEventSeqs", maxMessages: 1 },
      {
        name: "turnWindow spanning multiple frames",
        maxMessages: 200,
        turnWindow: { minMessages: 3, minTurns: 2 },
      },
      { name: "beforeSeq mid-log", maxMessages: 4, beforeSeq: 20 },
      { name: "throughSeq mid-log", maxMessages: 3, throughSeq: 25 },
      { name: "throughSeq + beforeSeq combined", maxMessages: 3, throughSeq: 30, beforeSeq: 18 },
      { name: "throughSeq=-1 empty page", maxMessages: 10, throughSeq: -1 },
      {
        name: "throughSeq beyond end returns undefined",
        maxMessages: 10,
        throughSeq: fixture.lastSeq + 5,
      },
    ];

    const modesToRun = OUTER_NATIVE_DISABLED ? [false] : [true, false];

    for (const useIndex of [true, false]) {
      for (const scenario of scenarios) {
        const results: unknown[] = [];
        for (const useNative of modesToRun) {
          const res = await withMode(useNative, async () => {
            const win = new HistoryWindow(makeFakeContext(fixture), {
              indexPath: useIndex ? fixture.indexPath : undefined,
              buildFramesOnOpen: false,
            });
            try {
              return await win.page(
                {
                  sessionId: SessionId("session-parity"),
                  maxMessages: scenario.maxMessages,
                  turnWindow: scenario.turnWindow,
                  beforeSeq: scenario.beforeSeq,
                  throughSeq: scenario.throughSeq,
                  needProjections: false,
                },
                new AbortController().signal,
              );
            } finally {
              win.dispose();
            }
          });
          results.push(res);

          // Also cross-check against upstream `paginate()` for valid in-range scenarios
          if (scenario.throughSeq === undefined || scenario.throughSeq <= fixture.lastSeq) {
            const through =
              scenario.throughSeq === undefined
                ? SessionSeq(fixture.lastSeq)
                : scenario.throughSeq === -1
                  ? (-1 as const)
                  : SessionSeq(scenario.throughSeq);
            const expected = paginate(
              indexedEvents,
              scenario.beforeSeq === undefined ? undefined : SessionLogOffset(scenario.beforeSeq),
              scenario.maxMessages,
              through,
              scenario.turnWindow,
            );
            expect(
              res?.records,
              `${scenario.name} (indexed=${useIndex}, native=${useNative})`,
            ).toEqual(pageRecords(expected.events));
            expect(res?.hasMore).toBe(expected.hasMore);
            expect(res?.cursor).toBe(through);
          } else {
            expect(res).toBeUndefined();
          }
        }
        if (results.length === 2) {
          expect(results[0], `native vs JS parity: ${scenario.name} (indexed=${useIndex})`).toEqual(
            results[1],
          );
        }
      }
    }
  });

  it("matches full backwards page walk from tail to seq 0 in both indexed and unindexed modes", async () => {
    const fixture = await buildRichFixture({
      turns: 14,
      eventsPerFrame: 2,
      includeSurfaceReplacement: true,
    });
    const modesToRun = OUTER_NATIVE_DISABLED ? [false] : [true, false];

    for (const useIndex of [true, false]) {
      const walks: unknown[][] = [];
      for (const useNative of modesToRun) {
        const pages = await withMode(useNative, async () => {
          const win = new HistoryWindow(makeFakeContext(fixture), {
            indexPath: useIndex ? fixture.indexPath : undefined,
            buildFramesOnOpen: false,
          });
          try {
            const out: unknown[] = [];
            let beforeSeq: number | undefined;
            for (;;) {
              const p = await win.page(
                {
                  sessionId: SessionId("session-parity"),
                  maxMessages: 4,
                  turnWindow: { minMessages: 2, minTurns: 1 },
                  beforeSeq,
                  needProjections: false,
                },
                new AbortController().signal,
              );
              expect(p).toBeDefined();
              out.push(p);
              if (!p?.hasMore) break;
              const firstRec = p.records[0];
              const firstSeq = firstRec?.type === "event" ? firstRec.event.seq : undefined;
              expect(typeof firstSeq).toBe("number");
              beforeSeq = firstSeq;
            }
            return out;
          } finally {
            win.dispose();
          }
        });
        expect(pages.length).toBeGreaterThan(3);
        walks.push(pages);
      }
      if (walks.length === 2) {
        expect(walks[0]).toEqual(walks[1]);
      }
    }
  });

  it("handles interrupted open tail turns identically in native and JS fallback", async () => {
    const fixture = await buildRichFixture({ turns: 6, eventsPerFrame: 2, openTailTurn: true });
    const modesToRun = OUTER_NATIVE_DISABLED ? [false] : [true, false];

    for (const useIndex of [true, false]) {
      const results: unknown[] = [];
      for (const useNative of modesToRun) {
        const res = await withMode(useNative, async () => {
          const win = new HistoryWindow(makeFakeContext(fixture), {
            indexPath: useIndex ? fixture.indexPath : undefined,
            buildFramesOnOpen: false,
          });
          try {
            return await win.page(
              {
                sessionId: SessionId("session-parity"),
                maxMessages: 3,
                needProjections: false,
              },
              new AbortController().signal,
            );
          } finally {
            win.dispose();
          }
        });
        expect(res).toBeDefined();
        expect(res?.cursor).toBe(fixture.lastSeq + 1); // synthetic turn/end closer
        results.push(res);
      }
      if (results.length === 2) {
        expect(results[0]).toEqual(results[1]);
      }
    }
  });

  it("enforces maxWindowEvents and maxWindowBytes ceilings identically", async () => {
    const fixture = await buildRichFixture({ turns: 8, eventsPerFrame: 2 });
    const modesToRun = OUTER_NATIVE_DISABLED ? [false] : [true, false];

    for (const useIndex of [true, false]) {
      for (const limitConfig of [{ maxWindowEvents: 3 }, { maxWindowBytes: 32 }]) {
        for (const useNative of modesToRun) {
          const res = await withMode(useNative, async () => {
            const win = new HistoryWindow(makeFakeContext(fixture), {
              indexPath: useIndex ? fixture.indexPath : undefined,
              buildFramesOnOpen: false,
              ...limitConfig,
            });
            try {
              return await win.page(
                {
                  sessionId: SessionId("session-parity"),
                  maxMessages: 20,
                  needProjections: false,
                },
                new AbortController().signal,
              );
            } finally {
              win.dispose();
            }
          });
          expect(res).toBeUndefined();
        }
      }
    }
  });

  it("declines torn Zstd frames and corrupt JSONL frames identically", async () => {
    const root = await mkdtemp(join(tmpdir(), "session-optimize-corrupt-win-"));
    roots.push(root);
    const header = {
      type: "session",
      version: 4,
      id: "session-corrupt",
      createdAt: 1,
      cwd: "/tmp",
      isSeeded: false,
      delegationDepth: 0,
    };

    const badJsonPath = join(root, "bad-json.v4.jsonl.zstd");
    await writeFile(
      badJsonPath,
      Buffer.concat([
        zstdCompressSync(`${JSON.stringify(header)}\n`),
        zstdCompressSync("{broken json line\n"),
      ]),
    );

    const tornZstdPath = join(root, "torn.v4.jsonl.zstd");
    const validFrame = zstdCompressSync(
      `${JSON.stringify({ type: "turn/start", seq: 0, time: 1, data: { turn: 0 } })}\n`,
    );
    await writeFile(
      tornZstdPath,
      Buffer.concat([
        zstdCompressSync(`${JSON.stringify(header)}\n`),
        validFrame.subarray(0, validFrame.length - 5),
      ]),
    );

    const modesToRun = OUTER_NATIVE_DISABLED ? [false] : [true, false];
    for (const path of [badJsonPath, tornZstdPath]) {
      const fakeFixture: RichFixture = {
        root,
        logPath: path,
        indexPath: join(root, "unused.sqlite"),
        header,
        events: [],
        lastSeq: 0,
      };
      for (const useNative of modesToRun) {
        const res = await withMode(useNative, async () => {
          const win = new HistoryWindow(makeFakeContext(fakeFixture), {
            buildFramesOnOpen: false,
          });
          try {
            return await win.page(
              {
                sessionId: SessionId("session-corrupt"),
                maxMessages: 5,
                needProjections: false,
              },
              new AbortController().signal,
            );
          } finally {
            win.dispose();
          }
        });
        expect(res).toBeUndefined();
      }
    }
  });
});
