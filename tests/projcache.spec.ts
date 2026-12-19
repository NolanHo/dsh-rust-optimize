import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { Context } from "@deepseek-ai/cordis";
import {
  SESSION_FORMAT_VERSION,
  SessionId,
  SessionLogOffset,
  SessionSeq,
  type Session,
  type SessionEvent,
  type SessionHeader,
  type SessionSeqCursor,
} from "@deepseek-ai/dsh-session";
import type { ReadonlySessionData } from "@deepseek-ai/dsh-session-data";
import { afterEach, describe, expect, it, vi } from "vitest";
import { isNativeLoaded } from "../src/native.ts";
import RustSessionProjectionCache, {
  CURRENT_PROJECTION_CACHE_DOC_VERSION,
  PROJECTION_CACHE_DOMAIN_NAME,
  type CheckpointIdentity,
  type CheckpointRows,
} from "../src/projcache.ts";

const OUTER_DISABLE_RUST = process.env.DSH_RUST_OPTIMIZE_DISABLE_NATIVE;
const OUTER_DISABLE_SESSION = process.env.DSH_SESSION_OPTIMIZE_DISABLE_NATIVE;
const OUTER_NATIVE_AVAILABLE = isNativeLoaded();

const contexts: Context[] = [];
const tempDirs: string[] = [];

function restoreEnv(): void {
  if (OUTER_DISABLE_RUST === undefined) delete process.env.DSH_RUST_OPTIMIZE_DISABLE_NATIVE;
  else process.env.DSH_RUST_OPTIMIZE_DISABLE_NATIVE = OUTER_DISABLE_RUST;

  if (OUTER_DISABLE_SESSION === undefined) delete process.env.DSH_SESSION_OPTIMIZE_DISABLE_NATIVE;
  else process.env.DSH_SESSION_OPTIMIZE_DISABLE_NATIVE = OUTER_DISABLE_SESSION;
}

afterEach(async () => {
  vi.useRealTimers();
  restoreEnv();
  await Promise.all(contexts.splice(0).map((ctx) => ctx.fiber.dispose()));
  await Promise.all(
    tempDirs
      .splice(0)
      .map((root) => rm(root, { recursive: true, force: true, maxRetries: 5, retryDelay: 50 })),
  );
});

function recordFilePath(storageRoot: string, id: string): string {
  return join(storageRoot, PROJECTION_CACHE_DOMAIN_NAME, "sessions", `${id}.json`);
}

async function seedRawDoc(storageRoot: string, id: string, raw: string): Promise<string> {
  const path = recordFilePath(storageRoot, id);
  await mkdir(dirname(path), { recursive: true });
  await writeFile(path, raw, "utf8");
  return path;
}

async function seedDoc(
  storageRoot: string,
  id: string,
  version: number,
  identity: Record<string, unknown>,
  rows: Record<string, unknown>,
): Promise<string> {
  return seedRawDoc(storageRoot, id, `${JSON.stringify({ version, record: { identity, rows } })}\n`);
}

function makeHeader(
  id: string,
  overrides: Partial<SessionHeader> = {},
): SessionHeader {
  return {
    version: SESSION_FORMAT_VERSION,
    id: SessionId(id),
    createdAt: 1000,
    isSeeded: false,
    ...overrides,
  };
}

function makeReadonlyData(
  header: SessionHeader,
  inheritedEventCount = 0,
): ReadonlySessionData {
  return {
    header,
    inheritedEventCount: SessionLogOffset(inheritedEventCount),
  } as unknown as ReadonlySessionData;
}

interface FakeSessionHarness {
  readonly session: Session;
  setState(key: string, val: unknown, seq: number, stateVersion?: number): void;
}

function makeFakeSession(
  header: SessionHeader,
  inheritedEventCount = 0,
): FakeSessionHarness {
  const states: Record<string, unknown> = {};
  const meta: Record<string, { seq: SessionSeqCursor; stateVersion?: number }> = {};

  const session = {
    id: header.id,
    header,
    inheritedEventCount: SessionLogOffset(inheritedEventCount),
    readonlyView() {
      return {
        getStates() {
          return { states, meta };
        },
      };
    },
  } as unknown as Session;

  return {
    session,
    setState(key: string, val: unknown, seq: number, stateVersion?: number) {
      states[key] = val;
      meta[key] = {
        seq: (seq === -1 ? -1 : SessionSeq(seq)) as SessionSeqCursor,
        ...(stateVersion === undefined ? {} : { stateVersion }),
      };
    },
  };
}

interface MountOptions {
  readonly storageRoot?: string;
  readonly cacheDbPath?: string;
  readonly writeEveryEvents?: number;
  readonly writeIntervalMs?: number;
  readonly hotCacheSize?: number;
  readonly offHeapMaxBytes?: number;
  readonly mirrorJsonFiles?: boolean;
  readonly native: boolean;
}

async function mountCache(options: MountOptions) {
  if (options.native) {
    delete process.env.DSH_RUST_OPTIMIZE_DISABLE_NATIVE;
    delete process.env.DSH_SESSION_OPTIMIZE_DISABLE_NATIVE;
  } else {
    process.env.DSH_RUST_OPTIMIZE_DISABLE_NATIVE = "1";
  }

  const storageRoot = options.storageRoot ?? (await mkdtemp(join(tmpdir(), "dsh-ropt-pc-")));
  if (options.storageRoot === undefined) tempDirs.push(storageRoot);

  const ctx = new Context();
  contexts.push(ctx);

  const liveSessions = new Map<string, Session>();
  const flushCalls: string[] = [];
  const flushFn = vi.fn(async (session: Session) => {
    flushCalls.push(String(session.id));
  });

  ctx.provide("sessionData", {} as never);
  ctx.provide("sessions", {
    get: (id: SessionId) => liveSessions.get(String(id)),
    flush: flushFn,
  } as never);

  const fiber = await ctx.plugin(RustSessionProjectionCache, {
    storageRoot,
    cacheDbPath: options.cacheDbPath ?? join(storageRoot, "projcache.rust.sqlite"),
    writeEveryEvents: options.writeEveryEvents ?? 200,
    writeIntervalMs: options.writeIntervalMs ?? 5000,
    hotCacheSize: options.hotCacheSize ?? 64,
    offHeapMaxBytes: options.offHeapMaxBytes ?? 16 * 1024 * 1024,
    mirrorJsonFiles: options.mirrorJsonFiles ?? true,
  });

  const cache = ctx.get("sessionProjectionCache") as unknown as RustSessionProjectionCache;
  expect(cache.getStats().nativeEnabled).toBe(options.native);
  expect(isNativeLoaded()).toBe(options.native);

  return { ctx, storageRoot, fiber, cache, liveSessions, flushFn, flushCalls };
}

const MODES = !OUTER_NATIVE_AVAILABLE
  ? ([{ label: "pure-Node fallback", native: false }] as const)
  : ([
      { label: "Rust native", native: true },
      { label: "pure-Node fallback", native: false },
    ] as const);

describe.each(MODES)("RustSessionProjectionCache ($label)", ({ native }) => {
  it("reads pre-existing v3..v7 upstream JSON docs lazily on demand without loadAll() at init", async () => {
    const storageRoot = await mkdtemp(join(tmpdir(), "dsh-ropt-pc-lazy-"));
    tempDirs.push(storageRoot);

    for (const ver of [3, 4, 5, 6, 7]) {
      await seedDoc(
        storageRoot,
        `sess-v${ver}`,
        ver,
        {
          formatVersion: SESSION_FORMAT_VERSION,
          createdAt: 1000 + ver,
          cwd: "/tmp/work",
          isSeeded: false,
          inheritedEventCount: 0,
        },
        {
          title: { ver: 1, seq: ver * 10, val: `title-v${ver}` },
        },
      );
    }
    // Unsupported version v2 and corrupt JSON must be safely ignored
    await seedDoc(
      storageRoot,
      "sess-v2",
      2,
      { formatVersion: SESSION_FORMAT_VERSION, createdAt: 1002, isSeeded: false },
      { title: { ver: 1, seq: 1, val: "stale-v2" } },
    );
    await seedRawDoc(storageRoot, "sess-corrupt", "{not valid json");
    await seedDoc(
      storageRoot,
      "sess-bad-row",
      7,
      { formatVersion: SESSION_FORMAT_VERSION, createdAt: 1000, isSeeded: false },
      { title: { ver: -1, seq: 1, val: "bad-ver" } },
    );

    const { cache } = await mountCache({ storageRoot, native });

    // ZERO loadAll() at init! Neither V8 hot cache nor Rust SQLite/off-heap has read any files yet.
    const initStats = cache.getStats();
    expect(initStats.hotCacheEntries).toBe(0);
    if (native) {
      expect(initStats.native?.diskReads).toBe(0);
      expect(initStats.native?.sqliteEntries).toBe(0);
      expect(initStats.native?.offHeapEntries).toBe(0);
    }

    // Point-read v3..v7 lazily
    for (const ver of [3, 4, 5, 6, 7]) {
      const header = makeHeader(`sess-v${ver}`, { createdAt: 1000 + ver, cwd: "/tmp/work" });
      const rows = cache.checkpointRowsForHeader(header);
      expect(rows).toEqual({ title: { ver: 1, seq: ver * 10, val: `title-v${ver}` } });
    }

    expect(cache.checkpointRowsForHeader(makeHeader("sess-v2", { createdAt: 1002 }))).toBeUndefined();
    expect(cache.checkpointRowsForHeader(makeHeader("sess-corrupt"))).toBeUndefined();
    expect(cache.checkpointRowsForHeader(makeHeader("sess-bad-row"))).toBeUndefined();
    expect(cache.checkpointRowsForHeader(makeHeader("../escape"))).toBeUndefined();
    expect(cache.checkpointRowsForHeader(makeHeader("missing-id"))).toBeUndefined();
  });

  it("enforces exact identity matching (formatVersion, createdAt, cwd, isSeeded, inheritedEventCount, acceptLowerFormatVersion)", async () => {
    const storageRoot = await mkdtemp(join(tmpdir(), "dsh-ropt-pc-id-"));
    tempDirs.push(storageRoot);

    // Seeded record with exact inheritedEventCount = 5
    await seedDoc(
      storageRoot,
      "seeded-rec",
      7,
      {
        formatVersion: SESSION_FORMAT_VERSION,
        createdAt: 500,
        cwd: "/repo/a",
        isSeeded: true,
        inheritedEventCount: 5,
      },
      { title: { ver: 1, seq: 12, val: "seeded-title" } },
    );

    // Lower formatVersion record
    await seedDoc(
      storageRoot,
      "lower-fmt",
      6,
      {
        formatVersion: SESSION_FORMAT_VERSION - 1,
        createdAt: 600,
        isSeeded: false,
        inheritedEventCount: 0,
      },
      { title: { ver: 1, seq: 8, val: "old-fmt-title" } },
    );

    // Higher formatVersion record (never served!)
    await seedDoc(
      storageRoot,
      "higher-fmt",
      7,
      {
        formatVersion: SESSION_FORMAT_VERSION + 1,
        createdAt: 700,
        isSeeded: false,
        inheritedEventCount: 0,
      },
      { title: { ver: 1, seq: 8, val: "future-title" } },
    );

    // Pre-lineage record (no isSeeded / inheritedEventCount)
    await seedDoc(
      storageRoot,
      "pre-lineage",
      4,
      {
        formatVersion: SESSION_FORMAT_VERSION,
        createdAt: 800,
      },
      { title: { ver: 1, seq: 4, val: "legacy-unseeded" } },
    );

    // Pre-format record (missing formatVersion)
    await seedDoc(
      storageRoot,
      "pre-format",
      5,
      {
        createdAt: 900,
        isSeeded: false,
        inheritedEventCount: 0,
      },
      { title: { ver: 1, seq: 4, val: "no-format-ver" } },
    );

    const { cache } = await mountCache({ storageRoot, native });

    // Seeded record checks
    const seededHeader = makeHeader("seeded-rec", { createdAt: 500, cwd: "/repo/a", isSeeded: true });
    expect(cache.checkpointRowsForHeader(seededHeader)).toEqual({
      title: { ver: 1, seq: 12, val: "seeded-title" },
    });
    expect(cache.checkpointRowsForHeader(makeHeader("seeded-rec", { createdAt: 500, cwd: "/repo/a", isSeeded: false }))).toBeUndefined();
    expect(cache.checkpointRowsForHeader(makeHeader("seeded-rec", { createdAt: 501, cwd: "/repo/a", isSeeded: true }))).toBeUndefined();
    expect(cache.checkpointRowsForHeader(makeHeader("seeded-rec", { createdAt: 500, cwd: "/repo/b", isSeeded: true }))).toBeUndefined();

    expect(cache.checkpointRowsFor(makeReadonlyData(seededHeader, 5))).toEqual({
      title: { ver: 1, seq: 12, val: "seeded-title" },
    });
    expect(cache.checkpointRowsFor(makeReadonlyData(seededHeader, 4))).toBeUndefined();

    // Contradictory unseeded header with nonzero inheritedEventCount throws
    expect(() =>
      cache.checkpointRowsFor(makeReadonlyData(makeHeader("seeded-rec", { isSeeded: false }), 1)),
    ).toThrow("unseeded projection-cache identity inherited event count must be 0");

    // Lower formatVersion checks
    const lowerHeader = makeHeader("lower-fmt", { createdAt: 600 });
    expect(cache.checkpointRowsForHeader(lowerHeader)).toBeUndefined();
    expect(cache.checkpointRowsForHeader(lowerHeader, { acceptLowerFormatVersion: false })).toBeUndefined();
    expect(cache.checkpointRowsForHeader(lowerHeader, { acceptLowerFormatVersion: true })).toEqual({
      title: { ver: 1, seq: 8, val: "old-fmt-title" },
    });
    expect(cache.checkpointRowsFor(makeReadonlyData(lowerHeader, 0))).toBeUndefined();

    // Higher formatVersion is NEVER accepted
    const higherHeader = makeHeader("higher-fmt", { createdAt: 700 });
    expect(cache.checkpointRowsForHeader(higherHeader)).toBeUndefined();
    expect(cache.checkpointRowsForHeader(higherHeader, { acceptLowerFormatVersion: true })).toBeUndefined();

    // Pre-lineage accepted for unseeded only
    const preLineageHeader = makeHeader("pre-lineage", { createdAt: 800, isSeeded: false });
    expect(cache.checkpointRowsForHeader(preLineageHeader)).toEqual({
      title: { ver: 1, seq: 4, val: "legacy-unseeded" },
    });
    expect(cache.checkpointRowsFor(makeReadonlyData(preLineageHeader, 0))).toEqual({
      title: { ver: 1, seq: 4, val: "legacy-unseeded" },
    });
    expect(
      cache.checkpointRowsForHeader(makeHeader("pre-lineage", { createdAt: 800, isSeeded: true })),
    ).toBeUndefined();

    // Pre-format (absent formatVersion): rejected by default, accepted when acceptLowerFormatVersion=true
    const preFmtHeader = makeHeader("pre-format", { createdAt: 900 });
    expect(cache.checkpointRowsForHeader(preFmtHeader)).toBeUndefined();
    expect(cache.checkpointRowsForHeader(preFmtHeader, { acceptLowerFormatVersion: true })).toEqual({
      title: { ver: 1, seq: 4, val: "no-format-ver" },
    });
  });

  it("enforces flush durability barrier, writes atomic v7 single-line JSON, preserves __proto__, and rejects non-JSON states", async () => {
    const { storageRoot, cache, liveSessions, flushCalls } = await mountCache({ native });

    const header = makeHeader("durable-1", { createdAt: 2026, cwd: "/work/dir" });
    const fake = makeFakeSession(header, 0);
    liveSessions.set(String(header.id), fake.session);

    // Include an own `__proto__` property and an unpersisted (stateVersion=undefined) state
    const opaqueVal = JSON.parse('{"__proto__":{"retained":"yes"},"nested":[1,true,null]}');
    fake.setState("title", "hello-world", 7, 1);
    fake.setState("opaque", opaqueVal, 7, 2);
    fake.setState("ephemeral", "skip-me", 7, undefined);

    await cache.write(fake.session);

    // Durability barrier called sessions.flush(session)
    expect(flushCalls).toEqual(["durable-1"]);

    // Verify on-disk file is exact upstream v7 single-line JSON format
    const rawText = await readFile(recordFilePath(storageRoot, "durable-1"), "utf8");
    expect(rawText.endsWith("\n")).toBe(true);
    expect(rawText.trimEnd().includes("\n")).toBe(false);

    const parsedDoc = JSON.parse(rawText) as {
      version: number;
      record: { identity: CheckpointIdentity; rows: CheckpointRows };
    };
    expect(parsedDoc.version).toBe(CURRENT_PROJECTION_CACHE_DOC_VERSION);
    expect(parsedDoc.record.identity).toEqual({
      formatVersion: SESSION_FORMAT_VERSION,
      createdAt: 2026,
      cwd: "/work/dir",
      isSeeded: false,
      inheritedEventCount: 0,
    });
    expect(parsedDoc.record.rows["title"]).toEqual({ ver: 1, seq: 7, val: "hello-world" });
    expect(parsedDoc.record.rows["ephemeral"]).toBeUndefined();
    const opaqueRead = parsedDoc.record.rows["opaque"]?.val as Record<string, unknown>;
    expect(Object.prototype.hasOwnProperty.call(opaqueRead, "__proto__")).toBe(true);

    // Reading back via cache preserves everything
    const cached = cache.checkpointRowsFor(makeReadonlyData(header, 0));
    expect(cached?.["title"]).toEqual({ ver: 1, seq: 7, val: "hello-world" });

    // Non-JSON unit state (Map) fails loud and does NOT overwrite the durable file or hot cache
    fake.setState("bad-map", new Map([["a", "b"]]), 8, 1);
    await expect(cache.write(fake.session)).rejects.toThrow("not losslessly JSON-serializable");
    expect(cache.checkpointRowsFor(makeReadonlyData(header, 0))?.["title"]).toEqual({
      ver: 1,
      seq: 7,
      val: "hello-world",
    });
  });

  it("evicts older entries from bounded V8 hot LRU while Rust/disk continues serving them, and invalidates on external file edits", async () => {
    const { storageRoot, cache, liveSessions } = await mountCache({
      native,
      hotCacheSize: 2,
    });

    const ids = ["lru-1", "lru-2", "lru-3"];
    for (const [idx, id] of ids.entries()) {
      const header = makeHeader(id, { createdAt: 100 + idx });
      const fake = makeFakeSession(header);
      liveSessions.set(id, fake.session);
      fake.setState("title", `val-${id}`, idx + 1, 1);
      await cache.write(fake.session);
    }

    // V8 hot cache is strictly bounded to 2 entries (`lru-1` evicted from V8!)
    expect(cache.getStats().hotCacheEntries).toBe(2);

    // Reading `lru-1` succeeds via Rust off-heap LRU (0 disk reads!) or lazy disk read in fallback
    const h1 = makeHeader("lru-1", { createdAt: 100 });
    expect(cache.checkpointRowsForHeader(h1)).toEqual({
      title: { ver: 1, seq: 1, val: "val-lru-1" },
    });
    if (native) {
      expect(cache.getStats().native?.hits).toBeGreaterThanOrEqual(1);
      expect(cache.getStats().native?.diskReads).toBe(0);
    }

    // Externally modify `lru-1.json` on disk -> invalidates V8 hot cache + Rust off-heap + SQLite!
    await seedDoc(
      storageRoot,
      "lru-1",
      7,
      {
        formatVersion: SESSION_FORMAT_VERSION,
        createdAt: 100,
        isSeeded: false,
        inheritedEventCount: 0,
      },
      { title: { ver: 1, seq: 99, val: "externally-modified-title-longer" } },
    );

    expect(cache.checkpointRowsForHeader(h1)).toEqual({
      title: { ver: 1, seq: 99, val: "externally-modified-title-longer" },
    });
    if (native) {
      expect(cache.getStats().native?.diskReads).toBe(1);
    }

    // Externally deleting `lru-1.json` returns undefined
    await rm(recordFilePath(storageRoot, "lru-1"));
    expect(cache.checkpointRowsForHeader(h1)).toBeUndefined();
  });

  it("handles write-behind triggers (session/created, turn/end, writeEveryEvents, writeIntervalMs, session/disposed) and clean dispose()", async () => {
    const { ctx, storageRoot, fiber, cache, liveSessions } = await mountCache({
      native,
      writeEveryEvents: 3,
      writeIntervalMs: 50,
    });

    const header = makeHeader("wb-1", { createdAt: 42 });
    const fake = makeFakeSession(header);
    liveSessions.set("wb-1", fake.session);
    fake.setState("title", "created-cut", -1, 1);

    // 1. session/created triggers mandatory write
    ctx.emit("session/created" as never, fake.session as never);
    await vi.waitFor(async () => {
      const text = await readFile(recordFilePath(storageRoot, "wb-1"), "utf8");
      expect(text).toContain("created-cut");
    });

    // 2. writeEveryEvents = 3 triggers write on 3rd non-turn/end event
    fake.setState("title", "count-1", 1, 1);
    ctx.emit("session/event" as never, fake.session as never, { type: "user/message" } as SessionEvent as never);
    fake.setState("title", "count-2", 2, 1);
    ctx.emit("session/event" as never, fake.session as never, { type: "user/message" } as SessionEvent as never);
    fake.setState("title", "count-3", 3, 1);
    ctx.emit("session/event" as never, fake.session as never, { type: "user/message" } as SessionEvent as never);
    await vi.waitFor(async () => {
      const rows = cache.checkpointRowsForHeader(header);
      expect(rows?.["title"]?.val).toBe("count-3");
    });

    // 3. writeIntervalMs triggers write after interval elapses
    fake.setState("title", "interval-cut", 4, 1);
    ctx.emit("session/event" as never, fake.session as never, { type: "user/message" } as SessionEvent as never);
    await vi.waitFor(
      async () => {
        const rows = cache.checkpointRowsForHeader(header);
        expect(rows?.["title"]?.val).toBe("interval-cut");
      },
      { timeout: 2000 },
    );

    // 4. turn/end triggers mandatory write immediately
    fake.setState("title", "turn-end-cut", 5, 1);
    ctx.emit("session/event" as never, fake.session as never, { type: "turn/end" } as SessionEvent as never);
    await vi.waitFor(async () => {
      const rows = cache.checkpointRowsForHeader(header);
      expect(rows?.["title"]?.val).toBe("turn-end-cut");
    });

    // 5. session/disposed triggers final detach write
    fake.setState("title", "detach-cut", 6, 1);
    liveSessions.delete("wb-1");
    ctx.emit("session/disposed" as never, fake.session as never);
    await vi.waitFor(async () => {
      const text = await readFile(recordFilePath(storageRoot, "wb-1"), "utf8");
      expect(text).toContain("detach-cut");
    });

    // 6. Plugin dispose closes store cleanly; subsequent operations throw closed
    await fiber.dispose();
    expect(() => cache.checkpointRowsForHeader(header)).toThrow("closed");
    await expect(cache.write(fake.session)).rejects.toThrow("closed");
  });

  it("supports mirrorJsonFiles: false mode without writing JSON files", async () => {
    const { storageRoot, cache, liveSessions } = await mountCache({
      native,
      mirrorJsonFiles: false,
      hotCacheSize: 1,
    });

    const h1 = makeHeader("nomirror-1", { createdAt: 10 });
    const h2 = makeHeader("nomirror-2", { createdAt: 20 });
    const f1 = makeFakeSession(h1);
    const f2 = makeFakeSession(h2);
    liveSessions.set("nomirror-1", f1.session);
    liveSessions.set("nomirror-2", f2.session);

    f1.setState("title", "only-in-sqlite-1", 1, 1);
    f2.setState("title", "only-in-sqlite-2", 2, 1);
    await cache.write(f1.session);
    await cache.write(f2.session);

    // Neither file exists on disk
    await expect(readFile(recordFilePath(storageRoot, "nomirror-1"), "utf8")).rejects.toThrow();
    await expect(readFile(recordFilePath(storageRoot, "nomirror-2"), "utf8")).rejects.toThrow();

    // Even after hotCacheSize=1 evicts nomirror-1 from V8, SQLite/off-heap (or memory fallback) still serves it!
    expect(cache.checkpointRowsForHeader(h1)).toEqual({
      title: { ver: 1, seq: 1, val: "only-in-sqlite-1" },
    });
    expect(cache.checkpointRowsForHeader(h2)).toEqual({
      title: { ver: 1, seq: 2, val: "only-in-sqlite-2" },
    });
  });
});
