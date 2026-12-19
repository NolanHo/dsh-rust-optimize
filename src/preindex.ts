// Background frame-index builder for cold Session openings.
//
// Run it from cron/systemd or a detached process. It never runs from the web
// boot path. Scope defaults to unarchived user Sessions (origin !== 'subagent');
// subagent histories stay lazy. The index is derived: unchanged artifacts are
// skipped by size/mtime, live/recently-written artifacts wait for a quieter
// pass, and failures are retried on the next run.
import { open, readFile, readdir, stat } from "node:fs/promises";
import { homedir } from "node:os";
import { join, resolve } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import {
  decompressZstdFrame,
  scanZstdFrames,
} from "@deepseek-ai/dsh-session-persistence-jsonl/src/zstd.ts";
import { SessionId } from "@deepseek-ai/dsh-session";
import { FrameIndex } from "./frames.ts";

interface Options {
  readonly root: string;
  readonly indexPath: string;
  readonly archivedPath: string;
  readonly budgetMs: number;
  readonly maxSessions: number;
  readonly intervalMs: number;
  readonly minIdleMs: number;
  readonly includeSubagents: boolean;
  readonly includeArchived: boolean;
  readonly dryRun: boolean;
  readonly verbose: boolean;
}

interface Candidate {
  readonly path: string;
  readonly generation: number;
  readonly id: string;
  readonly size: number;
  readonly mtimeMs: number;
  readonly origin: string | undefined;
}

function option(name: string, fallback: string): string;
function option(name: string, fallback: undefined): string | undefined;
function option(name: string, fallback: string | undefined): string | undefined {
  const prefix = `--${name}=`;
  const inline = process.argv.find((value) => value.startsWith(prefix));
  if (inline !== undefined) return inline.slice(prefix.length);
  const index = process.argv.indexOf(`--${name}`);
  if (index === -1) return fallback;
  return process.argv[index + 1] ?? fallback;
}

function flag(name: string): boolean {
  return process.argv.includes(`--${name}`);
}

function numberOption(name: string, fallback: number): number {
  const raw = option(name, undefined);
  if (raw === undefined) return fallback;
  const value = Number(raw);
  return Number.isFinite(value) && value >= 0 ? value : fallback;
}

export function options(): Options {
  const home = process.env.DSH_HOME ?? join(homedir(), ".dsh");
  return {
    root: resolve(option("root", join(home, "sessions-jsonl"))),
    indexPath: resolve(option("index-path", join(home, "session-index.sqlite"))),
    archivedPath: resolve(option("archived", join(home, "storages", "workspace.json"))),
    budgetMs: numberOption("budget-ms", 120_000),
    maxSessions: numberOption("max-sessions", Number.POSITIVE_INFINITY),
    intervalMs: numberOption("interval-ms", 0),
    minIdleMs: numberOption("min-idle-ms", 60_000),
    includeSubagents: flag("include-subagents"),
    includeArchived: flag("include-archived"),
    dryRun: flag("dry-run"),
    verbose: flag("verbose"),
  };
}

async function archivedIds(path: string): Promise<Set<string>> {
  try {
    const value: unknown = JSON.parse(await readFile(path, "utf8"));
    if (typeof value !== "object" || value === null) return new Set();
    const global = "global" in value ? value.global : value;
    if (typeof global !== "object" || global === null) return new Set();
    const ids = "archivedSessionIds" in global ? global.archivedSessionIds : undefined;
    return new Set(
      Array.isArray(ids) ? ids.filter((id): id is string => typeof id === "string") : [],
    );
  } catch {
    return new Set();
  }
}

export async function headerOf(path: string): Promise<Record<string, unknown> | undefined> {
  const handle = await open(path, "r");
  try {
    let content = Buffer.alloc(0);
    const chunk = Buffer.alloc(8192);
    for (;;) {
      const { bytesRead } = await handle.read(chunk, 0, chunk.length, null);
      if (bytesRead === 0) return undefined;
      content = Buffer.concat([content, chunk.subarray(0, bytesRead)]);
      const scan = scanZstdFrames(content, 1);
      const frame = scan.frames[0];
      if (frame === undefined) {
        if (content.length > 64 * 1024) return undefined;
        continue;
      }
      const plain = await decompressZstdFrame(content.subarray(frame.start, frame.end));
      const newline = plain.indexOf(0x0a);
      const line = newline === -1 ? plain : plain.subarray(0, newline);
      const value: unknown = JSON.parse(line.toString("utf8"));
      if (typeof value !== "object" || value === null) return undefined;
      return value as Record<string, unknown>;
    }
  } catch {
    return undefined;
  } finally {
    await handle.close();
  }
}

async function candidates(opts: Options, archived: Set<string>): Promise<Candidate[]> {
  const out: Candidate[] = [];
  const now = Date.now();
  for (const project of await readdir(opts.root, { withFileTypes: true })) {
    if (!project.isDirectory()) continue;
    const projectDir = join(opts.root, project.name);
    let sessions;
    try {
      sessions = await readdir(projectDir, { withFileTypes: true });
    } catch {
      continue;
    }
    for (const session of sessions) {
      if (!session.isDirectory()) continue;
      const dir = join(projectDir, session.name);
      let files;
      try {
        files = await readdir(dir, { withFileTypes: true });
      } catch {
        continue;
      }
      let selected: { name: string; generation: number } | undefined;
      for (const file of files) {
        const match = /^session\.v(\d+)\.jsonl\.zstd$/.exec(file.name);
        if (match?.[1] === undefined) continue;
        const generation = Number(match[1]);
        if (selected === undefined || generation > selected.generation) {
          selected = { name: file.name, generation };
        }
      }
      if (selected === undefined) continue;
      const path = join(dir, selected.name);
      let info;
      try {
        info = await stat(path);
      } catch {
        continue;
      }
      if (now - info.mtimeMs < opts.minIdleMs) continue;
      const header = await headerOf(path);
      if (header === undefined) continue;
      if (typeof header.id !== "string") continue;
      const origin = typeof header.origin === "string" ? header.origin : undefined;
      if (!opts.includeArchived && archived.has(header.id)) continue;
      if (!opts.includeSubagents && origin === "subagent") continue;
      out.push({
        path,
        generation: selected.generation,
        id: header.id,
        size: info.size,
        mtimeMs: info.mtimeMs,
        origin,
      });
    }
  }
  out.sort((left, right) => right.size - left.size);
  return out;
}

async function pass(
  opts: Options,
  index: FrameIndex,
): Promise<{ built: number; skipped: number; failed: number }> {
  const archived = await archivedIds(opts.archivedPath);
  const list = await candidates(opts, archived);
  let built = 0;
  let skipped = 0;
  let failed = 0;
  const started = performance.now();
  for (const candidate of list) {
    if (performance.now() - started >= opts.budgetMs) break;
    if (built + failed >= opts.maxSessions) break;
    if (!opts.dryRun) {
      const known = index.lookup(
        SessionId(candidate.id),
        candidate.generation,
        candidate.size,
        candidate.mtimeMs,
      );
      if (known !== undefined) {
        skipped += 1;
        continue;
      }
      try {
        const bytes = await readFile(candidate.path);
        await index.build(
          SessionId(candidate.id),
          candidate.generation,
          bytes,
          candidate.size,
          candidate.mtimeMs,
        );
      } catch {
        // The next pass retries.
      }
      const verified = index.lookup(
        SessionId(candidate.id),
        candidate.generation,
        candidate.size,
        candidate.mtimeMs,
      );
      if (verified === undefined) {
        failed += 1;
        if (opts.verbose) {
          console.error(`[preindex] failed ${candidate.id} (${candidate.size} bytes)`);
        }
        continue;
      }
    }
    built += 1;
    if (opts.verbose) {
      console.log(
        `[preindex] ${opts.dryRun ? "candidate" : "indexed"} ${candidate.id} ${(candidate.size / 1048576).toFixed(1)} MiB${candidate.origin === undefined ? "" : ` origin=${candidate.origin}`}`,
      );
    }
  }
  return { built, skipped, failed };
}

async function main(): Promise<void> {
  const opts = options();
  const index = new FrameIndex(opts.indexPath);
  try {
    console.log(
      `[preindex] root=${opts.root} index=${opts.indexPath} scope=${opts.includeSubagents ? "all" : "user"}${opts.includeArchived ? "+archived" : " unarchived"} budget=${opts.budgetMs}ms idle=${opts.minIdleMs}ms`,
    );
    for (;;) {
      const result = await pass(opts, index);
      console.log(
        `[preindex] ${opts.dryRun ? "dry-run" : "pass"}: ${result.built} ${opts.dryRun ? "candidates" : "built"}, ${result.skipped} unchanged, ${result.failed} failed`,
      );
      if (opts.intervalMs <= 0) return;
      await sleep(opts.intervalMs);
    }
  } finally {
    index.dispose();
  }
}

const isEntrypoint =
  process.argv[1] !== undefined && resolve(process.argv[1]) === fileURLToPath(import.meta.url);
if (isEntrypoint) {
  void main().catch((error: unknown) => {
    console.error(
      `[preindex] ${error instanceof Error ? (error.stack ?? error.message) : String(error)}`,
    );
    process.exitCode = 1;
  });
}
