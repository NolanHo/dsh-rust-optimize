import { mkdtemp, mkdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { zstdCompressSync } from "node:zlib";
import { Context } from "@deepseek-ai/cordis";
import { SessionId, SessionSeq } from "@deepseek-ai/dsh-session";
import type { SessionEvent, SessionHeader } from "@deepseek-ai/dsh-session";
import * as jsonlPersistence from "@deepseek-ai/dsh-session-persistence-jsonl";
import type { JsonlSessionPersistence } from "@deepseek-ai/dsh-session-persistence-jsonl";
import { afterEach, describe, expect, it } from "vitest";
import {
  EXPECTED_NATIVE_CONTRACT_SIGNATURE,
  createNativeColdCache,
  isMatchingNativeBinding,
  isNativeLoaded,
  nativeReadZstdJsonlArray,
} from "../src/native.ts";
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

function makeEvents(tag: string, count: number): SessionEvent[] {
  const events: SessionEvent[] = [];
  let seq = 0;
  for (let i = 0; i < count; i += 1) {
    const turn = i + 1;
    events.push({
      type: "turn/start",
      seq: SessionSeq(seq++),
      time: 1000 + seq,
      data: { turn },
    } as unknown as SessionEvent);
    events.push({
      type: "user/message",
      seq: SessionSeq(seq++),
      time: 1000 + seq,
      surfaceOp: "append",
      data: {
        id: `u-${tag}-${turn}`,
        role: "user",
        source: { kind: "user" },
        content: [{ type: "text", text: `${tag} message ${turn}` }],
      },
    } as unknown as SessionEvent);
    events.push({
      type: "turn/end",
      seq: SessionSeq(seq++),
      time: 1000 + seq,
      data: { turn, reason: { kind: "completed" } },
    } as unknown as SessionEvent);
  }
  return events;
}

describe("Milestone 1B: Off-heap NativeColdCache and readZstdJsonlArrayAsync", () => {
  it("rejects stale or mismatched native contract signatures so loaders fall back to Node", () => {
    const valid = {
      nativeContractSignature: () => EXPECTED_NATIVE_CONTRACT_SIGNATURE,
      scanCorpusAsync: () => {},
      scanZstdFrameSpansAsync: () => {},
      decodeZstdFramesAsync: () => {},
      readWindowFramesAsync: () => {},
      readZstdJsonlArrayAsync: () => {},
      NativeColdCache: function NativeColdCache() {},
      NativeSessionSearchEngine: function NativeSessionSearchEngine() {},
      NativeProjCacheStore: function NativeProjCacheStore() {},
      NativeSessionIndexStore: function NativeSessionIndexStore() {},
      trimAllocator: () => false,
    };
    expect(isMatchingNativeBinding(valid)).toBe(true);
    expect(
      isMatchingNativeBinding({
        ...valid,
        nativeContractSignature: () => "dsh-session-optimize-native:v1:stale",
      }),
    ).toBe(false);
    expect(
      isMatchingNativeBinding({
        ...valid,
        nativeContractSignature: undefined,
      }),
    ).toBe(false);
    expect(
      isMatchingNativeBinding({
        ...valid,
        nativeContractSignature: () => {
          throw new Error("boom");
        },
      }),
    ).toBe(false);
  });

  it("decodes multi-frame .jsonl.zstd and plain .jsonl files via nativeReadZstdJsonlArray", async () => {
    if (OUTER_NATIVE_DISABLED) {
      expect(isNativeLoaded()).toBe(false);
      expect(await nativeReadZstdJsonlArray("/nonexistent")).toEqual({ used: false });
      return;
    }

    const dir = await mkdtemp(join(tmpdir(), "session-optimize-jsonl-arr-"));
    roots.push(dir);
    const header = {
      type: "session",
      version: 4,
      id: "s-arr",
      createdAt: 1,
      cwd: "/tmp",
      isSeeded: false,
      delegationDepth: 0,
    };
    const events = makeEvents("arr", 5);

    // Multi-frame .jsonl.zstd
    const zstdPath = join(dir, "session.v4.jsonl.zstd");
    const frames: Buffer[] = [zstdCompressSync(`${JSON.stringify(header)}\n`)];
    for (let i = 0; i < events.length; i += 3) {
      frames.push(
        zstdCompressSync(
          events
            .slice(i, i + 3)
            .map((e) => `${JSON.stringify(e)}\n`)
            .join(""),
        ),
      );
    }
    await writeFile(zstdPath, Buffer.concat(frames));

    const zstdRes = await nativeReadZstdJsonlArray(zstdPath);
    expect(zstdRes.used).toBe(true);
    if (zstdRes.used) {
      expect(zstdRes.result).toBeDefined();
      expect(JSON.parse(zstdRes.result!.headerJson)).toEqual(header);
      expect(JSON.parse(zstdRes.result!.eventsJson)).toEqual(events);
    }

    // Plain .jsonl
    const plainPath = join(dir, "session.v4.jsonl");
    await writeFile(
      plainPath,
      `${JSON.stringify(header)}\n${events.map((e) => `${JSON.stringify(e)}\n`).join("")}`,
      "utf8",
    );
    const plainRes = await nativeReadZstdJsonlArray(plainPath);
    expect(plainRes.used).toBe(true);
    if (plainRes.used) {
      expect(JSON.parse(plainRes.result!.headerJson)).toEqual(header);
      expect(JSON.parse(plainRes.result!.eventsJson)).toEqual(events);
    }

    // Missing / corrupt files return undefined cleanly
    const missingRes = await nativeReadZstdJsonlArray(join(dir, "missing.v4.jsonl.zstd"));
    expect(missingRes).toEqual({ used: true, result: undefined });

    const corruptPath = join(dir, "corrupt.v4.jsonl.zstd");
    await writeFile(corruptPath, Buffer.from("not-valid-zstd-frame"));
    const corruptRes = await nativeReadZstdJsonlArray(corruptPath);
    expect(corruptRes).toEqual({ used: true, result: undefined });
  });

  it("supports hit, miss, revision invalidation, explicit invalidate/clear, and byte-budget LRU eviction", async () => {
    if (OUTER_NATIVE_DISABLED) {
      expect(createNativeColdCache(1024 * 1024)).toBeUndefined();
      return;
    }

    const cache = createNativeColdCache(512);
    expect(cache).toBeDefined();
    if (cache === undefined) return;

    // Distinct pseudo-random payloads so compressed sizes are predictable (~150-220 bytes each)
    const makeIncompressible = (seed: number, len: number): string => {
      let x = seed >>> 0;
      let out = "";
      const alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789!@#$%^&*()";
      for (let i = 0; i < len; i += 1) {
        x = (Math.imul(x, 1664525) + 1013904223) >>> 0;
        out += alphabet[x % alphabet.length];
      }
      return out;
    };

    const p1 = makeIncompressible(1, 220);
    const p2 = makeIncompressible(2, 220);
    const p3 = makeIncompressible(3, 220);

    expect(await cache.getAsync("s1", "r1")).toBeNull();
    await cache.putAsync("s1", "r1", p1);
    await cache.putAsync("s2", "r1", p2);

    // Hit s1 (making s1 MRU, s2 LRU)
    expect(await cache.getAsync("s1", "r1")).toBe(p1);
    // Revision mismatch misses
    expect(await cache.getAsync("s1", "r2")).toBeNull();

    // Insert s3 -> exceeds 512 compressed bytes, evicting LRU (`s2`) while keeping `s1` and `s3`
    await cache.putAsync("s3", "r1", p3);
    const afterEvict = cache.stats();
    expect(afterEvict.evictions).toBeGreaterThanOrEqual(1);
    expect(afterEvict.compressedBytes).toBeLessThanOrEqual(512);
    expect(await cache.getAsync("s2", "r1")).toBeNull();
    expect(await cache.getAsync("s1", "r1")).toBe(p1);
    expect(await cache.getAsync("s3", "r1")).toBe(p3);

    // Explicit invalidate and clear
    expect(cache.invalidate("s1")).toBe(true);
    expect(cache.invalidate("s1")).toBe(false);
    expect(await cache.getAsync("s1", "r1")).toBeNull();

    cache.clear();
    expect(cache.stats().entries).toBe(0);
    expect(cache.stats().compressedBytes).toBe(0);
  });

  it("accelerates OptimizedSessionQuery.observeSession across V8 hot-cache eviction and invalidates on revision change", async () => {
    if (OUTER_NATIVE_DISABLED) return;

    const root = await mkdtemp(join(tmpdir(), "session-optimize-obs-cache-"));
    roots.push(root);
    const corpusRoot = join(root, "sessions");
    await mkdir(corpusRoot, { recursive: true });

    const ctx = new Context();
    ctx.provide("sessions", {
      get: () => undefined,
      list: () => [],
    } as never);
    ctx.provide("sessionData", {} as never);
    ctx.provide("sessionProjections", {
      async register() {
        return { stateOf: () => ({ blank: true }), dispose() {} };
      },
      getProjections(data: { seq: number }) {
        return { asOfSeq: data.seq - 1, values: { title: `seq:${data.seq}` }, meta: {} };
      },
    } as never);

    const persistFiber = ctx.plugin(jsonlPersistence, {
      root: corpusRoot,
      compression: "zstd",
    });
    await persistFiber.await();
    const persistence = ctx.get("sessionPersistence") as unknown as JsonlSessionPersistence;

    const queryFiber = ctx.plugin(OptimizedSessionQuery, {
      path: ":memory:",
      openAt: "first-search",
      preparedSessionCacheSize: 2, // Tiny V8 hot cache so 3rd session evicts 1st from V8
      coldCacheMaxBytes: 8 * 1024 * 1024,
    });
    await queryFiber.await();
    const query = ctx.get("sessionQuery") as unknown as OptimizedSessionQuery;

    try {
      const ids = [SessionId("obs-a"), SessionId("obs-b"), SessionId("obs-c")];
      for (const [idx, id] of ids.entries()) {
        const header: SessionHeader = {
          version: 4,
          id,
          createdAt: 1000 + idx,
          cwd: "/tmp/work",
          isSeeded: false,
          delegationDepth: 0,
        };
        const h = await persistence.create(header);
        await h.append(makeEvents(id, 4));
        await h.flush();
        await h.close();
      }

      // Observe A, B, C sequentially (disposing each lease so V8 hot LRU of size 2 evicts A!)
      for (const id of ids) {
        const obs = await query.observeSession(id);
        expect(obs.source).toBe("prepared");
        expect(obs.header.id).toBe(id);
        expect(obs.events).toHaveLength(12);
        expect(obs.persistedEventCount).toBe(12);
        expect(obs.cursor).toBe(11);
        expect(obs.projections?.asOfSeq).toBe(11);
        obs[Symbol.dispose]();
      }

      const statsBefore = query.coldCacheStats;
      expect(statsBefore).toBeDefined();
      expect(statsBefore?.entries).toBe(3);
      expect(statsBefore?.misses).toBe(3);
      expect(statsBefore?.hits).toBe(0);

      // Re-observe A: evicted from V8 hot LRU (size 2), so MUST hit Rust off-heap NativeColdCache!
      const obsA2 = await query.observeSession(ids[0]!);
      expect(obsA2.events).toHaveLength(12);
      expect(obsA2.projections?.asOfSeq).toBe(11);
      obsA2[Symbol.dispose]();

      const statsAfterHit = query.coldCacheStats;
      expect(statsAfterHit?.hits).toBe(1);

      // Append a new turn to A -> revision changes -> off-heap cache misses old revision & reloads fresh events
      const writeHandle = await persistence.open(ids[0]!, "write");
      await writeHandle.append([
        { type: "turn/start", seq: SessionSeq(12), time: 2000, data: { turn: 5 } },
        {
          type: "user/message",
          seq: SessionSeq(13),
          time: 2001,
          surfaceOp: "append",
          data: {
            id: "u-obs-a-upd",
            role: "user",
            source: { kind: "user" },
            content: [{ type: "text", text: "updated turn" }],
          },
        },
        {
          type: "turn/end",
          seq: SessionSeq(14),
          time: 2002,
          data: { turn: 5, reason: { kind: "completed" } },
        },
      ] as unknown as SessionEvent[]);
      await writeHandle.flush();
      await writeHandle.close();

      const obsA3 = await query.observeSession(ids[0]!);
      expect(obsA3.events).toHaveLength(15);
      expect(obsA3.cursor).toBe(14);
      expect(obsA3.projections?.asOfSeq).toBe(14);
      obsA3[Symbol.dispose]();
      expect(query.coldCacheStats?.misses).toBe(4);
    } finally {
      await queryFiber.dispose();
      await persistFiber.dispose();
    }
  });
});
