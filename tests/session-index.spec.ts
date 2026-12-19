import { appendFile, mkdir, mkdtemp, readFile, rm, stat, utimes, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { zstdCompressSync } from "node:zlib";
import { SessionId } from "@deepseek-ai/dsh-session";
import { afterEach, describe, expect, it } from "vitest";
import { FrameIndex, getFrameIndexBackend, hasOpenFrameIndex } from "../src/frames.ts";
import {
  createNativeSessionIndexStore,
  isNativeLoaded,
  nativeTrimAllocator,
} from "../src/native.ts";
import { disposeState, openNativeIndex, stateFor } from "../src/store.ts";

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

function rowJson(id: string, origin?: string): string {
  return JSON.stringify({
    header: origin === undefined ? { id } : { id, origin },
    location: { kind: "jsonl", path: `/corpus/${id}/session.v4.jsonl` },
  });
}

async function writeSessionArtifact(
  corpusRoot: string,
  workspace: string,
  sessionId: string,
  filename: string,
  contents: string | Buffer,
): Promise<{ path: string; size: number; mtime: number }> {
  const dir = join(corpusRoot, workspace, sessionId);
  await mkdir(dir, { recursive: true });
  const filePath = join(dir, filename);
  await writeFile(filePath, contents);
  const info = await stat(filePath);
  return { path: filePath, size: info.size, mtime: info.mtimeMs };
}

describe("NativeSessionIndexStore & nativeTrimAllocator", () => {
  it("returns undefined / false cleanly when native is disabled", () => {
    process.env.DSH_RUST_OPTIMIZE_DISABLE_NATIVE = "1";
    delete process.env.DSH_SESSION_OPTIMIZE_DISABLE_NATIVE;
    expect(createNativeSessionIndexStore(":memory:")).toBeUndefined();
    expect(nativeTrimAllocator()).toBe(false);
  });

  it("exposes nativeTrimAllocator safely in active mode", () => {
    const trimmed = nativeTrimAllocator();
    expect(typeof trimmed).toBe("boolean");
    if (!OUTER_NATIVE_AVAILABLE) {
      expect(trimmed).toBe(false);
    }
  });

  it("supports getRowAndIdentitySync, cachedRowCountSync, upsertSingleSync, applyDeltaSync, replaceAllSync, and close()", async () => {
    if (!OUTER_NATIVE_AVAILABLE) {
      expect(createNativeSessionIndexStore(":memory:")).toBeUndefined();
      return;
    }

    const root = await mkdtemp(join(tmpdir(), "dsh-ropt-sidx-crud-"));
    tempDirs.push(root);
    const dbPath = join(root, "nested", "session-index.next.sqlite");

    const store = createNativeSessionIndexStore(dbPath);
    expect(store).toBeDefined();
    if (store === undefined) return;

    expect(store.cachedRowCountSync()).toBe(0);
    expect(store.getRowAndIdentitySync("missing")).toBeNull();

    // Upsert single valid row + identity
    const r1 = rowJson("s-1");
    store.upsertSingleSync("s-1", r1, 256, 1700000000123.5);
    expect(store.cachedRowCountSync()).toBe(1);
    const fetched1 = store.getRowAndIdentitySync("s-1");
    expect(fetched1).toEqual({
      recordJson: r1,
      size: 256,
      mtime: 1700000000123.5,
    });

    // Upsert skipped sentinel (-1): removes row from `rows`, keeps (-1, mtime) in `files`
    store.upsertSingleSync("s-skip", null, -1, 1700000000999.25);
    expect(store.cachedRowCountSync()).toBe(1);
    const skipped = store.getRowAndIdentitySync("s-skip");
    expect(skipped?.recordJson ?? null).toBeNull();
    expect(skipped?.size).toBe(-1);
    expect(skipped?.mtime).toBe(1700000000999.25);

    // Delete single row + identity
    store.upsertSingleSync("s-1", null, null, null);
    expect(store.cachedRowCountSync()).toBe(0);
    expect(store.getRowAndIdentitySync("s-1")).toBeNull();

    // replaceAllSync replaces all existing rows & files atomically
    store.replaceAllSync([
      { sessionId: "r-1", recordJson: rowJson("r-1"), size: 100, mtime: 1000.5 },
      { sessionId: "r-2", recordJson: rowJson("r-2", "user"), size: 200, mtime: 2000.5 },
      { sessionId: "sub-1", recordJson: rowJson("sub-1", "subagent"), size: 300, mtime: 3000.5 },
      { sessionId: "skip-1", size: -1, mtime: 4000.5 },
    ]);
    expect(store.cachedRowCountSync()).toBe(3);

    // applyDeltaSync removes specified ids and upserts/updates others
    store.applyDeltaSync(
      [
        { sessionId: "r-2", recordJson: rowJson("r-2", "cli"), size: 222, mtime: 2222.5 },
        { sessionId: "r-3", recordJson: rowJson("r-3"), size: 333, mtime: 3333.5 },
        { sessionId: "sub-1", recordJson: undefined, size: -1, mtime: 3000.5 },
      ],
      ["r-1", "skip-1"],
    );
    expect(store.cachedRowCountSync()).toBe(2);
    expect(store.getRowAndIdentitySync("r-1")).toBeNull();
    expect(store.getRowAndIdentitySync("skip-1")).toBeNull();
    expect(store.getRowAndIdentitySync("r-2")?.size).toBe(222);
    expect(store.getRowAndIdentitySync("sub-1")?.size).toBe(-1);
    expect(store.getRowAndIdentitySync("sub-1")?.recordJson ?? null).toBeNull();

    // Persistence across close + reopen
    store.close();
    // Subsequent calls after close throw cleanly; second close is idempotent
    expect(() => store.cachedRowCountSync()).toThrow(/closed/);
    expect(() => store.close()).not.toThrow();

    const reopened = createNativeSessionIndexStore(dbPath);
    expect(reopened).toBeDefined();
    if (reopened === undefined) return;
    expect(reopened.cachedRowCountSync()).toBe(2);
    expect(reopened.getRowAndIdentitySync("r-3")?.size).toBe(333);
    reopened.close();
  });

  it("diffs corpus off the event loop with exactMatch, skipped sentinel (-1), foundPendingIds, changes, and removals", async () => {
    if (!OUTER_NATIVE_AVAILABLE) return;

    const root = await mkdtemp(join(tmpdir(), "dsh-ropt-sidx-diff-"));
    tempDirs.push(root);
    const corpusRoot = join(root, "corpus");
    const store = createNativeSessionIndexStore(":memory:");
    expect(store).toBeDefined();
    if (store === undefined) return;

    const a1 = await writeSessionArtifact(
      corpusRoot,
      "ws-1",
      "sess-root",
      "session.v4.jsonl",
      '{"type":"session"}\n',
    );
    const a2 = await writeSessionArtifact(
      corpusRoot,
      "ws-1",
      "sess-sub",
      "session.v4.jsonl.zstd",
      zstdCompressSync('{"type":"session"}\n'),
    );
    const a3 = await writeSessionArtifact(
      corpusRoot,
      "ws-2",
      "sess-corrupt",
      "session.v4.jsonl",
      "corrupt-not-json",
    );

    // 1. Cold index -> everything is changed
    const coldDiff = await store.diffCorpusAsync(corpusRoot, ["sess-root", "sess-pending-only"]);
    expect(coldDiff.walkedCount).toBe(3);
    expect(coldDiff.exactMatch).toBe(false);
    expect(coldDiff.changed.map((c) => c.id).sort()).toEqual([
      "sess-corrupt",
      "sess-root",
      "sess-sub",
    ]);
    expect(coldDiff.removed).toEqual([]);
    expect(coldDiff.foundPendingIds).toEqual(["sess-root"]);

    // 2. Populate index (including skipped sentinel -1 for sess-corrupt)
    store.replaceAllSync([
      {
        sessionId: "sess-root",
        recordJson: rowJson("sess-root"),
        size: a1.size,
        mtime: a1.mtime,
      },
      {
        sessionId: "sess-sub",
        recordJson: rowJson("sess-sub", "subagent"),
        size: a2.size,
        mtime: a2.mtime,
      },
      {
        sessionId: "sess-corrupt",
        size: -1,
        mtime: a3.mtime,
      },
    ]);

    // 3. Exact match! (No pendingIds passed -> foundPendingIds is empty)
    const exactDiff = await store.diffCorpusAsync(corpusRoot);
    expect(exactDiff.walkedCount).toBe(3);
    expect(exactDiff.exactMatch).toBe(true);
    expect(exactDiff.changed).toEqual([]);
    expect(exactDiff.removed).toEqual([]);
    expect(exactDiff.foundPendingIds).toEqual([]);

    // 4. Touch mtime of skipped artifact + modify sess-root + delete sess-sub + add sess-new
    const futureSec = Date.now() / 1000 + 60;
    await utimes(a3.path, futureSec, futureSec);
    await writeFile(a1.path, '{"type":"session"}\n{"seq":0}\n');
    await rm(join(corpusRoot, "ws-1", "sess-sub"), { recursive: true, force: true });
    await writeSessionArtifact(corpusRoot, "ws-2", "sess-new", "session.v4.jsonl", '{"new":1}\n');

    const deltaDiff = await store.diffCorpusAsync(corpusRoot, ["sess-new", "sess-missing"]);
    expect(deltaDiff.walkedCount).toBe(3);
    expect(deltaDiff.exactMatch).toBe(false);
    expect(deltaDiff.changed.map((c) => c.id).sort()).toEqual([
      "sess-corrupt",
      "sess-new",
      "sess-root",
    ]);
    expect(deltaDiff.removed).toEqual(["sess-sub"]);
    expect(deltaDiff.foundPendingIds).toEqual(["sess-new"]);

    store.close();
  });

  it("returns filtered catalog rows as a single JSON array string via catalogRowsJsonAsync", async () => {
    if (!OUTER_NATIVE_AVAILABLE) return;

    const store = createNativeSessionIndexStore(":memory:");
    expect(store).toBeDefined();
    if (store === undefined) return;

    expect(await store.catalogRowsJsonAsync(true)).toBe("[]");
    expect(await store.catalogRowsJsonAsync(false)).toBe("[]");

    store.replaceAllSync([
      { sessionId: "root-a", recordJson: rowJson("root-a"), size: 10, mtime: 1 },
      { sessionId: "root-b", recordJson: rowJson("root-b", "user"), size: 20, mtime: 2 },
      { sessionId: "sub-a", recordJson: rowJson("sub-a", "subagent"), size: 30, mtime: 3 },
      { sessionId: "sub-b", recordJson: rowJson("sub-b", "subagent"), size: 40, mtime: 4 },
      { sessionId: "non-object", recordJson: "42", size: 50, mtime: 5 },
      { sessionId: "skipped", size: -1, mtime: 6 },
    ]);

    const allParsed = JSON.parse(await store.catalogRowsJsonAsync(true)) as Array<{
      header: { id: string; origin?: string };
    }>;
    expect(allParsed.map((r) => r.header.id).sort()).toEqual([
      "root-a",
      "root-b",
      "sub-a",
      "sub-b",
    ]);

    const rootOnlyParsed = JSON.parse(await store.catalogRowsJsonAsync(false)) as Array<{
      header: { id: string; origin?: string };
    }>;
    expect(rootOnlyParsed.map((r) => r.header.id).sort()).toEqual(["root-a", "root-b"]);

    store.close();
  });

  it("supports frame-store CRUD (getFrameMetaSync, getFrameSpansSync, replaceFrameSpansSync, appendFrameSpansSync)", async () => {
    if (!OUTER_NATIVE_AVAILABLE) return;

    const store = createNativeSessionIndexStore(":memory:");
    expect(store).toBeDefined();
    if (store === undefined) return;

    expect(store.getFrameMetaSync("s-frame")).toBeNull();
    expect(store.getFrameSpansSync("s-frame", 4)).toEqual([]);

    store.replaceFrameSpansSync("s-frame", 4, 400, 1700000001.5, 0, 3, [
      { start: 200, end: 400, firstSeq: 2, lastSeq: 3 },
      { start: 50, end: 200, firstSeq: 0, lastSeq: 1 },
    ]);

    expect(store.getFrameMetaSync("s-frame")).toEqual({
      generation: 4,
      size: 400,
      mtime: 1700000001.5,
      firstSeq: 0,
      lastSeq: 3,
    });
    expect(store.getFrameSpansSync("s-frame", 4)).toEqual([
      { start: 50, end: 200, firstSeq: 0, lastSeq: 1 },
      { start: 200, end: 400, firstSeq: 2, lastSeq: 3 },
    ]);

    store.appendFrameSpansSync("s-frame", 4, 650, 1700000002.25, 5, [
      { start: 400, end: 650, firstSeq: 4, lastSeq: 5 },
    ]);
    expect(store.getFrameMetaSync("s-frame")).toEqual({
      generation: 4,
      size: 650,
      mtime: 1700000002.25,
      firstSeq: 0,
      lastSeq: 5,
    });
    expect(store.getFrameSpansSync("s-frame", 4)).toHaveLength(3);

    store.close();
  });

  it("wires FrameIndex to share NativeSessionIndexStore without opening DatabaseSync and falls back cleanly when disabled", async () => {
    const root = await mkdtemp(join(tmpdir(), "dsh-ropt-frame-share-"));
    tempDirs.push(root);
    const indexPath = join(root, "shared-index.sqlite");
    const logPath = join(root, "session.v4.jsonl.zstd");
    const id = SessionId("frame-shared-1");

    const header = {
      type: "session",
      version: 4,
      id,
      createdAt: 1,
      cwd: "/tmp",
      isSeeded: false,
      delegationDepth: 0,
    };
    const f0 = zstdCompressSync(`${JSON.stringify(header)}\n`);
    const f1 = zstdCompressSync(
      `${JSON.stringify({ type: "turn/start", seq: 0, time: 1, data: { turn: 0 } })}\n` +
        `${JSON.stringify({ type: "turn/end", seq: 1, time: 2, data: { turn: 0 } })}\n`,
    );
    await writeFile(logPath, Buffer.concat([f0, f1]));
    const info1 = await stat(logPath);

    if (OUTER_NATIVE_AVAILABLE) {
      // 1. Persistence opens NativeSessionIndexStore, then FrameIndex shares the exact same handle.
      const storeState = stateFor(indexPath);
      const persistHandle = openNativeIndex(indexPath, storeState);
      expect(persistHandle).toBeDefined();
      const frameIndex = new FrameIndex(indexPath);

      try {
        await frameIndex.build(id, 4, await readFile(logPath), info1.size, info1.mtimeMs);
        expect(getFrameIndexBackend(indexPath)).toBe("native");
        // Verify data was written via the SAME shared native handle
        expect(persistHandle?.getFrameMetaSync(id)?.lastSeq).toBe(1);

        // Append a second frame and extend through the shared native store
        const f2 = zstdCompressSync(
          `${JSON.stringify({ type: "turn/start", seq: 2, time: 3, data: { turn: 1 } })}\n` +
            `${JSON.stringify({ type: "turn/end", seq: 3, time: 4, data: { turn: 1 } })}\n`,
        );
        await appendFile(logPath, f2);
        const info2 = await stat(logPath);

        const extended = await frameIndex.lookupOrExtend(id, 4, logPath, info2.size, info2.mtimeMs);
        expect(extended).toHaveLength(2);
        expect(extended?.[1]?.lastSeq).toBe(3);

        // Disposing persistence first MUST NOT close the native handle still held by FrameIndex!
        disposeState(indexPath);
        const stillWorks = frameIndex.lookup(id, 4, info2.size, info2.mtimeMs);
        expect(stillWorks).toHaveLength(2);
        // Verify a fresh cache-miss lookup against SQLite still works while FrameIndex holds the ref
        expect(persistHandle?.getFrameSpansSync(id, 4)).toHaveLength(2);
      } finally {
        frameIndex.dispose();
        disposeState(indexPath);
      }
      expect(hasOpenFrameIndex(indexPath)).toBe(false);
      // After both FrameIndex and persistence dispose, the shared handle is closed
      expect(() => persistHandle?.cachedRowCountSync()).toThrow(/closed/);

      // 2. Disposing FrameIndex first MUST NOT close the native handle still held by persistence!
      const indexPath2 = join(root, "shared-index-2.sqlite");
      const storeState2 = stateFor(indexPath2);
      const persistHandle2 = openNativeIndex(indexPath2, storeState2);
      const frameIndex2 = new FrameIndex(indexPath2);
      try {
        await frameIndex2.build(id, 4, await readFile(logPath), (await stat(logPath)).size, (await stat(logPath)).mtimeMs);
        expect(getFrameIndexBackend(indexPath2)).toBe("native");
        frameIndex2.dispose();
        expect(hasOpenFrameIndex(indexPath2)).toBe(false);
        // Persistence handle stays open!
        expect(persistHandle2?.getFrameMetaSync(id)?.lastSeq).toBe(3);
      } finally {
        frameIndex2.dispose();
        disposeState(indexPath2);
      }
      expect(() => persistHandle2?.cachedRowCountSync()).toThrow(/closed/);
    }

    // 3. With native disabled, FrameIndex falls back cleanly to pure-Node DatabaseSync.
    process.env.DSH_RUST_OPTIMIZE_DISABLE_NATIVE = "1";
    delete process.env.DSH_SESSION_OPTIMIZE_DISABLE_NATIVE;
    const fallbackIndexPath = join(root, "fallback-frames.sqlite");
    const fallbackBytes = await readFile(logPath);
    const fallbackInfo = await stat(logPath);
    const fallbackIdx = new FrameIndex(fallbackIndexPath);
    try {
      await fallbackIdx.build(id, 4, fallbackBytes, fallbackInfo.size, fallbackInfo.mtimeMs);
      expect(getFrameIndexBackend(fallbackIndexPath)).toBe("sqlite");
      const rows = fallbackIdx.lookup(id, 4, fallbackInfo.size, fallbackInfo.mtimeMs);
      expect(rows?.length).toBeGreaterThanOrEqual(1);
    } finally {
      fallbackIdx.dispose();
    }
    expect(hasOpenFrameIndex(fallbackIndexPath)).toBe(false);
  });
});
