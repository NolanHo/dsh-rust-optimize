import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { zstdCompressSync } from "node:zlib";
import { afterEach, describe, expect, it } from "vitest";
import {
  EXPECTED_NATIVE_CONTRACT_SIGNATURE,
  createNativeColdCache,
  createNativeProjCacheStore,
  createNativeSessionIndexStore,
  createNativeSessionSearchEngine,
  getNativeContractSignature,
  isMatchingNativeBinding,
  isNativeLoaded,
  nativeDecodeZstdFrames,
  nativeReadWindowFrames,
  nativeReadZstdJsonlArray,
  nativeScanCorpus,
  nativeScanZstdFrameSpans,
  nativeTrimAllocator,
} from "../src/native.ts";

const OUTER_DISABLE_RUST = process.env.DSH_RUST_OPTIMIZE_DISABLE_NATIVE;
const OUTER_DISABLE_SESSION = process.env.DSH_SESSION_OPTIMIZE_DISABLE_NATIVE;
const OUTER_NATIVE_PATH = process.env.DSH_RUST_OPTIMIZE_NATIVE_PATH;
const OUTER_NATIVE_AVAILABLE = isNativeLoaded();

const tempDirs: string[] = [];

function restoreEnv(): void {
  if (OUTER_DISABLE_RUST === undefined) delete process.env.DSH_RUST_OPTIMIZE_DISABLE_NATIVE;
  else process.env.DSH_RUST_OPTIMIZE_DISABLE_NATIVE = OUTER_DISABLE_RUST;

  if (OUTER_DISABLE_SESSION === undefined) delete process.env.DSH_SESSION_OPTIMIZE_DISABLE_NATIVE;
  else process.env.DSH_SESSION_OPTIMIZE_DISABLE_NATIVE = OUTER_DISABLE_SESSION;

  if (OUTER_NATIVE_PATH === undefined) delete process.env.DSH_RUST_OPTIMIZE_NATIVE_PATH;
  else process.env.DSH_RUST_OPTIMIZE_NATIVE_PATH = OUTER_NATIVE_PATH;
}

afterEach(async () => {
  restoreEnv();
  await Promise.all(tempDirs.splice(0).map((dir) => rm(dir, { recursive: true, force: true })));
});

describe("Native N-API contract verification & gating", () => {
  it("validates exact contract signature and required exports, rejecting stale/missing/throwing candidates", () => {
    const valid = {
      nativeContractSignature: () => EXPECTED_NATIVE_CONTRACT_SIGNATURE,
      trimAllocator: () => false,
      scanCorpusAsync: () => {},
      scanZstdFrameSpansAsync: () => {},
      decodeZstdFramesAsync: () => {},
      readWindowFramesAsync: () => {},
      readZstdJsonlArrayAsync: () => {},
      NativeColdCache: function NativeColdCache() {},
      NativeSessionSearchEngine: function NativeSessionSearchEngine() {},
      NativeProjCacheStore: function NativeProjCacheStore() {},
      NativeSessionIndexStore: function NativeSessionIndexStore() {},
    };

    expect(isMatchingNativeBinding(valid)).toBe(true);
    expect(isMatchingNativeBinding(null)).toBe(false);
    expect(isMatchingNativeBinding(undefined)).toBe(false);
    expect(isMatchingNativeBinding("string")).toBe(false);

    // Mismatched signature
    expect(
      isMatchingNativeBinding({
        ...valid,
        nativeContractSignature: () => "dsh-rust-optimize-native:v0:stale",
      }),
    ).toBe(false);

    // Missing signature function
    expect(
      isMatchingNativeBinding({
        ...valid,
        nativeContractSignature: undefined,
      }),
    ).toBe(false);

    // Throwing signature function
    expect(
      isMatchingNativeBinding({
        ...valid,
        nativeContractSignature: () => {
          throw new Error("corrupt addon");
        },
      }),
    ).toBe(false);

    // Missing required exports (e.g. older v1 binary without NativeSessionIndexStore / trimAllocator)
    expect(
      isMatchingNativeBinding({
        ...valid,
        NativeProjCacheStore: undefined,
      }),
    ).toBe(false);
    expect(
      isMatchingNativeBinding({
        ...valid,
        NativeSessionIndexStore: undefined,
      }),
    ).toBe(false);
    expect(
      isMatchingNativeBinding({
        ...valid,
        trimAllocator: undefined,
      }),
    ).toBe(false);
  });

  it("gates native loading cleanly via DSH_RUST_OPTIMIZE_DISABLE_NATIVE=1 and DSH_SESSION_OPTIMIZE_DISABLE_NATIVE=1", async () => {
    process.env.DSH_RUST_OPTIMIZE_DISABLE_NATIVE = "1";
    delete process.env.DSH_SESSION_OPTIMIZE_DISABLE_NATIVE;
    expect(isNativeLoaded()).toBe(false);
    expect(getNativeContractSignature()).toBeUndefined();
    expect(nativeTrimAllocator()).toBe(false);
    expect(await nativeScanCorpus("/nonexistent")).toBeUndefined();
    expect(await nativeScanZstdFrameSpans(Buffer.alloc(0), 0, false)).toEqual({ used: false });
    expect(await nativeDecodeZstdFrames(Buffer.alloc(0), [])).toBeUndefined();
    expect(await nativeReadZstdJsonlArray("/nonexistent")).toEqual({ used: false });
    expect(createNativeColdCache(1024)).toBeUndefined();
    expect(createNativeSessionSearchEngine()).toBeUndefined();
    expect(createNativeProjCacheStore("/tmp", ":memory:", 1024)).toBeUndefined();
    expect(createNativeSessionIndexStore(":memory:")).toBeUndefined();

    delete process.env.DSH_RUST_OPTIMIZE_DISABLE_NATIVE;
    process.env.DSH_SESSION_OPTIMIZE_DISABLE_NATIVE = "1";
    expect(isNativeLoaded()).toBe(false);
    expect(getNativeContractSignature()).toBeUndefined();
  });

  it("falls back cleanly when DSH_RUST_OPTIMIZE_NATIVE_PATH points to a missing .node file", () => {
    delete process.env.DSH_RUST_OPTIMIZE_DISABLE_NATIVE;
    delete process.env.DSH_SESSION_OPTIMIZE_DISABLE_NATIVE;
    process.env.DSH_RUST_OPTIMIZE_NATIVE_PATH = "/nonexistent/dsh_rust_optimize_missing.node";
    expect(isNativeLoaded()).toBe(false);
    expect(getNativeContractSignature()).toBeUndefined();
  });

  it("reports exact compiled contract signature when native is enabled", () => {
    if (!OUTER_NATIVE_AVAILABLE) {
      expect(isNativeLoaded()).toBe(false);
      return;
    }
    expect(isNativeLoaded()).toBe(true);
    expect(getNativeContractSignature()).toBe(EXPECTED_NATIVE_CONTRACT_SIGNATURE);
  });
});

describe("Native Rust N-API smoke tests", () => {
  it("scans a session corpus directory via nativeScanCorpus", async () => {
    if (!OUTER_NATIVE_AVAILABLE) return;

    const root = await mkdtemp(join(tmpdir(), "dsh-ropt-corpus-"));
    tempDirs.push(root);
    const s1Dir = join(root, "ws-a", "session-1");
    const s2Dir = join(root, "ws-b", "session-2");
    await mkdir(s1Dir, { recursive: true });
    await mkdir(s2Dir, { recursive: true });
    await writeFile(join(s1Dir, "session.v4.jsonl"), '{"type":"session"}\n');
    await writeFile(join(s2Dir, "session.v4.jsonl.zstd"), zstdCompressSync('{"type":"session"}\n'));
    await writeFile(join(s2Dir, "ignore.txt"), "ignored");

    const entries = await nativeScanCorpus(root);
    expect(entries).toBeDefined();
    const ids = (entries ?? []).map((e) => e.id).sort();
    expect(ids).toEqual(["session-1", "session-2"]);
    for (const entry of entries ?? []) {
      expect(entry.size).toBeGreaterThan(0);
      expect(entry.mtime).toBeGreaterThan(0);
    }
  });

  it("scans, decodes, and reverse-window-reads multi-frame Zstd logs", async () => {
    if (!OUTER_NATIVE_AVAILABLE) return;

    const root = await mkdtemp(join(tmpdir(), "dsh-ropt-frames-"));
    tempDirs.push(root);
    const header = { type: "session", version: 4, id: "s-frame", createdAt: 1, isSeeded: false };
    const f0 = zstdCompressSync(`${JSON.stringify(header)}\n`);
    const f1Text =
      `${JSON.stringify({ type: "turn/start", seq: 0, time: 10, data: { turn: 0 } })}\n` +
      `${JSON.stringify({ type: "user/message", seq: 1, time: 11, surfaceOp: "append", data: { role: "user", content: [{ type: "text", text: "hi" }] } })}\n`;
    const f2Text =
      `${JSON.stringify({ type: "assistant/message", seq: 2, time: 12, surfaceOp: "append", data: { turn: 0, step: 0, message: { role: "assistant", content: [{ type: "text", text: "hello" }] } } })}\n` +
      `${JSON.stringify({ type: "turn/end", seq: 3, time: 13, data: { turn: 0, reason: { kind: "completed" } } })}\n`;
    const f1 = zstdCompressSync(f1Text);
    const f2 = zstdCompressSync(f2Text);
    const combined = Buffer.concat([f0, f1, f2]);

    const spansRes = await nativeScanZstdFrameSpans(combined, 0, true, 0);
    expect(spansRes.used).toBe(true);
    if (!spansRes.used || spansRes.rows === undefined) throw new Error("expected spans");
    expect(spansRes.rows).toHaveLength(2);
    expect(spansRes.rows[0]?.firstSeq).toBe(0);
    expect(spansRes.rows[0]?.lastSeq).toBe(1);
    expect(spansRes.rows[1]?.firstSeq).toBe(2);
    expect(spansRes.rows[1]?.lastSeq).toBe(3);

    const decoded = await nativeDecodeZstdFrames(
      combined,
      spansRes.rows.map((r) => ({ start: r.start, end: r.end })),
    );
    expect(decoded).toHaveLength(2);
    expect(decoded?.[0]?.toString("utf8")).toBe(f1Text);
    expect(decoded?.[1]?.toString("utf8")).toBe(f2Text);

    // Reverse window read
    const winRes = await nativeReadWindowFrames(
      combined,
      [
        { start: spansRes.rows[1]!.start, end: spansRes.rows[1]!.end },
        { start: spansRes.rows[0]!.start, end: spansRes.rows[0]!.end },
      ],
      {
        hasTracker: true,
        maxMessages: 2,
        seenTailBoundary: false,
        count: 0,
        turns: 0,
        eventCount: 0,
        decodedBytes: 0,
        maxWindowEvents: 100,
        maxWindowBytes: 1_000_000,
      },
    );
    expect(winRes?.status).toBe("ok");
    expect(winRes?.satisfied).toBe(true);
    const events = JSON.parse(winRes?.eventsJson ?? "[]") as Array<{ seq: number }>;
    expect(events.map((e) => e.seq)).toEqual([0, 1, 2, 3]);

    // Full JSONL array decode
    const zstdPath = join(root, "session.v4.jsonl.zstd");
    await writeFile(zstdPath, combined);
    const arrRes = await nativeReadZstdJsonlArray(zstdPath);
    expect(arrRes.used).toBe(true);
    if (arrRes.used) {
      expect(JSON.parse(arrRes.result!.headerJson)).toEqual(header);
      expect((JSON.parse(arrRes.result!.eventsJson) as unknown[]).length).toBe(4);
    }
  });

  it("supports NativeColdCache put/get/evict/invalidate and NativeSessionSearchEngine FTS5 search", async () => {
    if (!OUTER_NATIVE_AVAILABLE) return;

    // Cold cache smoke
    const cache = createNativeColdCache(4096);
    expect(cache).toBeDefined();
    if (cache === undefined) return;
    await cache.putAsync("s-cold", "rev-1", "payload-data-123");
    expect(await cache.getAsync("s-cold", "rev-1")).toBe("payload-data-123");
    expect(await cache.getAsync("s-cold", "rev-2")).toBeNull();
    expect(cache.stats().hits).toBe(1);
    expect(cache.invalidate("s-cold")).toBe(true);
    expect(await cache.getAsync("s-cold", "rev-1")).toBeNull();

    // FTS5 search engine smoke
    const engine = createNativeSessionSearchEngine();
    expect(engine).toBeDefined();
    if (engine === undefined) return;
    const gen = await engine.openAsync(":memory:", "wal");
    expect(gen).toBe(0);
    await engine.commitReconcileAsync({
      persistedDeletes: [],
      fallbackPersistedUpserts: [
        {
          header: {
            id: "sess-fts-1",
            version: 4,
            createdAt: 1000,
            cwd: "/tmp/work",
            isSeeded: false,
            inheritedEventCount: 0,
            delegationDepth: 0,
          },
          revision: "rev-a",
          documents: [
            {
              sessionId: "sess-fts-1",
              seq: 1,
              eventType: "user/message",
              time: 1001,
              surface: "current",
              text: "Rust N-API acceleration for DeepSeek Harness",
            },
          ],
        },
      ],
      nextMainGeneration: 1,
      updateMainGeneration: true,
      liveDeletes: [],
      liveUpserts: [],
    });

    const hits = await engine.searchSessionsAsync({
      query: "acceleration",
      whereSql: "",
      whereParams: [],
      limit: 10,
      offset: 0,
      persistenceVisible: true,
      snippetChars: 120,
    });
    expect(hits).toHaveLength(1);
    expect(hits[0]?.sessionId).toBe("sess-fts-1");
    expect(hits[0]?.snippet).toContain("acceleration");

    const eventHits = await engine.searchEventsAsync({
      sessionId: "sess-fts-1",
      query: "DeepSeek",
      whereSql: "",
      whereParams: [],
      limit: 10,
      offset: 0,
      persistenceVisible: true,
      snippetChars: 120,
    });
    expect(eventHits).toHaveLength(1);
    expect(eventHits[0]?.seq).toBe(1);

    await engine.closeAsync();
  });
});
