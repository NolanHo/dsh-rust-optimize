import type { FileHandle } from "node:fs/promises";
import { isAppendSurfaceEvent } from "@deepseek-ai/dsh-session";
import type { SessionEvent, SessionSeqCursor } from "@deepseek-ai/dsh-session";
import {
  scanZstdFrames,
  type ZstdFrameRange,
} from "@deepseek-ai/dsh-session-persistence-jsonl/src/zstd.ts";
import type { FrameRow } from "./frames.ts";
import type { TurnWindow, WindowOpeningRequest } from "./window-types.ts";

const ZSTD_MAGIC_BYTES = Buffer.from([0x28, 0xb5, 0x2f, 0xfd]);
const MESSAGE_TYPES = new Set(["user/message", "assistant/message"]);

/**
 * Cut one message-aligned backwards page directly from a dense contiguous
 * event suffix starting at `windowStart`, without allocating a sparse full-log
 * array. Produces the exact same slice as upstream `paginate()`.
 * @param events - contiguous events where `events[i].seq === windowStart + i`.
 * @param windowStart - seq of `events[0]`.
 * @param beforeSeq - exclusive upper offset of an older page.
 * @param maxMessages - message budget.
 * @param throughSeq - inclusive log cut.
 * @param turnWindow - optional turn-boundary stop rule.
 * @returns the page events and `hasMore`, or undefined when the cut falls below `windowStart`.
 */
export function paginateSuffix(
  events: readonly SessionEvent[],
  windowStart: number,
  beforeSeq: number | undefined,
  maxMessages: number,
  throughSeq: SessionSeqCursor,
  turnWindow?: TurnWindow,
): { readonly events: SessionEvent[]; readonly hasMore: boolean } | undefined {
  const end = Math.min(throughSeq + 1, beforeSeq ?? throughSeq + 1);
  if (end <= 0) return { events: [], hasMore: false };
  if (end <= windowStart) return undefined;
  const maxAvailableEnd = windowStart + events.length;
  if (end > maxAvailableEnd) return undefined;

  let count = 0;
  let turns = 0;
  let cut: number | undefined;

  for (let seq = end - 1; seq >= windowStart; seq -= 1) {
    const event = events[seq - windowStart];
    if (event === undefined) return undefined;
    if (turnWindow !== undefined && event.type === "turn/start") {
      turns += 1;
      if (count >= turnWindow.minMessages && turns >= turnWindow.minTurns) {
        cut = seq;
        break;
      }
    }
    if (!MESSAGE_TYPES.has(event.type) || !isAppendSurfaceEvent(event)) continue;
    count += 1;
    const sources = event.sourceEventSeqs;
    let groupStart: number = event.seq;
    if (sources !== undefined) {
      for (const source of sources) {
        if (source < groupStart) groupStart = source;
      }
    }
    if (count >= maxMessages) {
      cut = groupStart;
      break;
    }
  }

  if (cut === undefined) {
    // Reached the start of the suffix without hitting the budget: only valid
    // when the suffix actually begins at event 0.
    if (windowStart > 0) return undefined;
    cut = 0;
  }
  if (cut < windowStart) return undefined;
  return {
    events: events.slice(cut - windowStart, end - windowStart),
    hasMore: cut > 0,
  };
}

export function yieldMacrotask(): Promise<void> {
  return new Promise((resolve) => setImmediate(resolve));
}

export async function readExact(
  handle: FileHandle,
  offset: number,
  length: number,
): Promise<Buffer | undefined> {
  const buffer = Buffer.allocUnsafe(length);
  let done = 0;
  while (done < length) {
    const { bytesRead } = await handle.read(buffer, done, length - done, offset + done);
    if (bytesRead <= 0) return undefined;
    done += bytesRead;
  }
  return buffer;
}

export function scanFullBuffer(
  buf: Buffer,
): { source: Buffer; frames: ZstdFrameRange[] } | undefined {
  try {
    const scan = scanZstdFrames(buf);
    if (scan.tornStart !== undefined || scan.frames.length <= 1) return undefined;
    return { source: buf, frames: scan.frames };
  } catch {
    return undefined;
  }
}

/**
 * Locate the earliest structurally complete Zstandard frame chain inside a
 * suffix buffer that reaches exact EOF. Each candidate is verified against
 * Zstandard frame structure; content checksums and `seq` contiguity are then
 * checked during decode.
 */
export function locateTailFrameChain(
  tail: Buffer,
): { source: Buffer; frames: ZstdFrameRange[] } | undefined {
  let pos = 0;
  while (pos <= tail.length - 4) {
    const found = tail.indexOf(ZSTD_MAGIC_BYTES, pos);
    if (found === -1) return undefined;
    const sub = found === 0 ? tail : tail.subarray(found);
    try {
      const scan = scanZstdFrames(sub);
      if (
        scan.tornStart === undefined &&
        scan.frames.length >= 1 &&
        scan.frames.at(-1)?.end === sub.length
      ) {
        return { source: sub, frames: scan.frames };
      }
    } catch {
      // False-positive 4-byte magic inside compressed payload; advance past it.
    }
    pos = found + 1;
  }
  return undefined;
}

export function flattenBatches(batches: readonly (readonly SessionEvent[])[]): SessionEvent[] {
  const out: SessionEvent[] = [];
  for (const batch of batches) {
    for (const event of batch) {
      out.push(event);
    }
  }
  return out;
}

export function parseFrame(plain: Buffer): SessionEvent[] | undefined {
  const events: SessionEvent[] = [];
  for (const line of plain.toString("utf8").split("\n")) {
    if (line.length === 0) continue;
    let value: unknown;
    try {
      value = JSON.parse(line);
    } catch {
      return undefined;
    }
    if (typeof value !== "object" || value === null) return undefined;
    if (!("type" in value) || typeof value.type !== "string") return undefined;
    if (!("seq" in value) || typeof value.seq !== "number" || !Number.isSafeInteger(value.seq))
      return undefined;
    // Committed JSONL records were validated by the backend at append time; the
    // window read only needs the envelope fields it indexes and pages on.
    events.push(value as SessionEvent);
  }
  return events;
}

export function generationOf(path: string): number | undefined {
  const match = /\.v(\d+)\.jsonl\.zstd$/.exec(path);
  if (match?.[1] === undefined) return undefined;
  const generation = Number(match[1]);
  return Number.isSafeInteger(generation) ? generation : undefined;
}

export function isContiguous(events: readonly SessionEvent[]): boolean {
  for (let index = 1; index < events.length; index += 1) {
    const previous = events[index - 1];
    const current = events[index];
    if (previous === undefined || current === undefined) return false;
    if (current.seq !== previous.seq + 1) return false;
  }
  return true;
}

export function tailBoundary(
  events: readonly SessionEvent[],
): "turn/end" | "turn/start" | undefined {
  for (let index = events.length - 1; index >= 0; index -= 1) {
    const type = events[index]?.type;
    if (type === "turn/end" || type === "turn/start") return type;
  }
  return undefined;
}

/**
 * Binary-search the last frame span whose `firstSeq <= targetSeq`.
 * @param spans - ascending `FrameRow[]`.
 * @param targetSeq - inclusive upper sequence number.
 * @returns matching span index, or -1 when all spans start above `targetSeq`.
 */
export function findSpanIndexForSeq(spans: readonly FrameRow[], targetSeq: number): number {
  let lo = 0;
  let hi = spans.length - 1;
  let result = -1;
  while (lo <= hi) {
    const mid = (lo + hi) >>> 1;
    const span = spans[mid];
    if (span !== undefined && span.firstSeq <= targetSeq) {
      result = mid;
      lo = mid + 1;
    } else {
      hi = mid - 1;
    }
  }
  return result;
}

/**
 * Exact reverse-order mirror of `paginateSuffix()` used while decoding Zstandard
 * frames backwards. Guarantees we never stop mid-turn before the `turn/start`
 * (or `sourceEventSeqs` group start) that `paginateSuffix()` cuts on, while
 * stopping immediately once the exact cut is inside the decoded suffix.
 */
export class ReversePageTracker {
  private readonly upperEnd: number;
  private readonly maxMessages: number;
  private readonly turnWindow: TurnWindow | undefined;
  private count = 0;
  private turns = 0;
  private cutSeq: number | undefined;

  constructor(request: WindowOpeningRequest) {
    const throughEnd =
      request.throughSeq === undefined ? Number.POSITIVE_INFINITY : request.throughSeq + 1;
    const beforeEnd =
      request.beforeSeq === undefined ? Number.POSITIVE_INFINITY : request.beforeSeq;
    this.upperEnd = Math.min(throughEnd, beforeEnd);
    this.maxMessages = request.maxMessages ?? 50;
    this.turnWindow = request.turnWindow;
  }

  observeFrame(events: readonly SessionEvent[]): void {
    if (this.cutSeq !== undefined) return;
    for (let i = events.length - 1; i >= 0; i -= 1) {
      const event = events[i];
      if (event === undefined || event.seq >= this.upperEnd) continue;
      if (this.turnWindow !== undefined && event.type === "turn/start") {
        this.turns += 1;
        if (this.count >= this.turnWindow.minMessages && this.turns >= this.turnWindow.minTurns) {
          this.cutSeq = event.seq;
          return;
        }
      }
      if (!MESSAGE_TYPES.has(event.type) || !isAppendSurfaceEvent(event)) continue;
      this.count += 1;
      let groupStart: number = event.seq;
      const sources = event.sourceEventSeqs;
      if (sources !== undefined) {
        for (const source of sources) {
          if (source < groupStart) groupStart = source;
        }
      }
      if (this.count >= this.maxMessages) {
        this.cutSeq = groupStart;
        return;
      }
    }
  }

  isSatisfied(oldestSeq: number): boolean {
    return this.cutSeq !== undefined && oldestSeq <= this.cutSeq;
  }
}
