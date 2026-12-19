import { open, stat } from "node:fs/promises";
import { SessionSeq, interruptedTurnClosers } from "@deepseek-ai/dsh-session";
import type {
  SessionEvent,
  SessionHeader,
  SessionId,
  SessionSeqCursor,
} from "@deepseek-ai/dsh-session";
import {
  createZstdFrameDecoder,
  type ZstdFrameRange,
} from "@deepseek-ai/dsh-session-persistence-jsonl/src/zstd.ts";
import type { FrameIndex, FrameRow } from "./frames.ts";
import { nativeDecodeZstdFrames, nativeReadWindowFrames } from "./native.ts";
import {
  ReversePageTracker,
  findSpanIndexForSeq,
  flattenBatches,
  isContiguous,
  locateTailFrameChain,
  paginateSuffix,
  parseFrame,
  readExact,
  scanFullBuffer,
  tailBoundary,
  yieldMacrotask,
} from "./window-pagination.ts";
import {
  INDEXED_BATCH_BYTES,
  INITIAL_TAIL_CHUNK_BYTES,
  YIELD_BUDGET_MS,
  type CheckpointRead,
  type TailRead,
  type WindowOpeningRequest,
  type WindowReporter,
} from "./window-types.ts";

export interface FrameReaderLimits {
  readonly maxWindowEvents: number;
  readonly maxWindowBytes: number;
  readonly frames: FrameIndex | undefined;
  readonly buildFramesOnOpen: boolean;
  readonly report: WindowReporter;
}

function computeUpperEnd(request: WindowOpeningRequest | undefined): number | undefined {
  if (request === undefined) return undefined;
  const throughEnd =
    request.throughSeq === undefined ? Number.POSITIVE_INFINITY : request.throughSeq + 1;
  const beforeEnd = request.beforeSeq === undefined ? Number.POSITIVE_INFINITY : request.beforeSeq;
  const value = Math.min(throughEnd, beforeEnd);
  return Number.isFinite(value) ? value : undefined;
}

export async function readIndexedFrames(
  limits: FrameReaderLimits,
  sessionId: SessionId,
  header: SessionHeader,
  path: string,
  spans: readonly FrameRow[],
  checkpoint: CheckpointRead | undefined,
  request: WindowOpeningRequest | undefined,
  signal: AbortSignal,
): Promise<TailRead | undefined> {
  const lastSpan = spans.at(-1);
  if (lastSpan === undefined) return undefined;
  const requestedThrough = request?.throughSeq;
  const floor = checkpoint?.floor;

  const handle = await open(path, "r");
  try {
    // Fast direct seek for backwards `beforeSeq` pagination: when no
    // projections/checkpoint are needed and the file tail already ends cleanly
    // on `turn/end` (so `interruptedTurnClosers` is empty and `cursor === lastSpan.lastSeq`),
    // seek directly to `Math.min(throughSeq, beforeSeq - 1)` instead of
    // decompressing every frame from the end of an 89 MB log down to `beforeSeq`.
    let knownCursor: SessionSeqCursor | undefined;
    let endIndex = spans.length - 1;
    if (
      request !== undefined &&
      !request.needProjections &&
      floor === undefined &&
      (request.beforeSeq !== undefined || request.throughSeq !== undefined)
    ) {
      const lastBuf = await readExact(handle, lastSpan.start, lastSpan.end - lastSpan.start);
      signal.throwIfAborted();
      if (lastBuf !== undefined) {
        let lastEvents: SessionEvent[] | undefined;
        const nativeLast = await nativeDecodeZstdFrames(lastBuf, [
          { start: 0, end: lastBuf.length },
        ]).catch(() => undefined);
        signal.throwIfAborted();
        if (nativeLast !== undefined && nativeLast[0] !== undefined) {
          lastEvents = parseFrame(nativeLast[0]);
        } else {
          const dec = createZstdFrameDecoder();
          try {
            for (const plain of dec.decode(lastBuf, [{ start: 0, end: lastBuf.length }])) {
              lastEvents = parseFrame(plain);
            }
          } finally {
            dec.close();
          }
        }
        if (lastEvents !== undefined && lastEvents.at(-1)?.type === "turn/end") {
          if (
            requestedThrough !== undefined &&
            (!Number.isSafeInteger(requestedThrough) ||
              requestedThrough < -1 ||
              Object.is(requestedThrough, -0) ||
              requestedThrough > lastSpan.lastSeq)
          ) {
            return undefined;
          }
          knownCursor = SessionSeq(lastSpan.lastSeq);
          const effectiveThrough =
            requestedThrough === undefined ? lastSpan.lastSeq : requestedThrough;
          const throughCursor: SessionSeqCursor =
            requestedThrough === undefined
              ? knownCursor
              : effectiveThrough === -1
                ? -1
                : SessionSeq(effectiveThrough);
          const upperSeq = Math.min(
            effectiveThrough,
            request.beforeSeq === undefined ? lastSpan.lastSeq : request.beforeSeq - 1,
          );
          if (upperSeq < 0) {
            return {
              header,
              events: [],
              cursor: throughCursor,
              page: { events: [], hasMore: false },
            };
          }
          endIndex = findSpanIndexForSeq(spans, upperSeq);
          if (endIndex < 0) {
            return {
              header,
              events: [],
              cursor: throughCursor,
              page: { events: [], hasMore: false },
            };
          }
        }
      }
    }

    const tracker = request === undefined ? undefined : new ReversePageTracker(request);
    const upperEnd = computeUpperEnd(request);
    const maxMessages = request?.maxMessages ?? 50;
    const reversedBatches: SessionEvent[][] = [];
    let oldestSeq = Number.POSITIVE_INFINITY;
    let seenTailBoundary = knownCursor !== undefined;
    let nativeCount = 0;
    let nativeTurns = 0;
    let nativeCutSeq: number | undefined;
    let eventCount = 0;
    let decodedBytes = 0;
    let cursorIndex = endIndex;
    let sliceStart = performance.now();

    while (cursorIndex >= 0) {
      signal.throwIfAborted();
      // Coalesce a contiguous span of frames up to INDEXED_BATCH_BYTES into
      // one `pread` syscall instead of issuing 1 syscall per frame.
      const batchEndIndex = cursorIndex;
      const batchEndByte = spans[batchEndIndex]?.end;
      if (batchEndByte === undefined) return undefined;
      let batchStartIndex = batchEndIndex;
      while (batchStartIndex > 0) {
        const prev = spans[batchStartIndex - 1];
        const curr = spans[batchStartIndex];
        if (prev === undefined || curr === undefined) break;
        if (prev.end !== curr.start) break;
        if (batchEndByte - prev.start > INDEXED_BATCH_BYTES) break;
        batchStartIndex -= 1;
      }
      const batchStartByte = spans[batchStartIndex]?.start;
      if (batchStartByte === undefined || batchEndByte <= batchStartByte) return undefined;
      const batchLen = batchEndByte - batchStartByte;
      const buf = await readExact(handle, batchStartByte, batchLen);
      if (buf === undefined) return undefined;
      signal.throwIfAborted();

      // Pass independent frames in reverse order so decoding stops immediately
      // once the exact page cut is inside the suffix.
      const reversedRanges: ZstdFrameRange[] = [];
      for (let i = batchEndIndex; i >= batchStartIndex; i -= 1) {
        const span = spans[i];
        if (span === undefined) return undefined;
        reversedRanges.push({
          start: span.start - batchStartByte,
          end: span.end - batchStartByte,
        });
      }

      let satisfied = false;
      const nativeResult = await nativeReadWindowFrames(buf, reversedRanges, {
        hasTracker: request !== undefined,
        ...(upperEnd === undefined ? {} : { upperEnd }),
        maxMessages,
        ...(request?.turnWindow === undefined
          ? {}
          : {
              turnWindowMinMessages: request.turnWindow.minMessages,
              turnWindowMinTurns: request.turnWindow.minTurns,
            }),
        ...(floor === undefined ? {} : { floor }),
        seenTailBoundary,
        ...(Number.isFinite(oldestSeq) ? { oldestSeq } : {}),
        count: nativeCount,
        turns: nativeTurns,
        ...(nativeCutSeq === undefined ? {} : { cutSeq: nativeCutSeq }),
        eventCount,
        decodedBytes,
        maxWindowEvents: limits.maxWindowEvents,
        maxWindowBytes: limits.maxWindowBytes,
      });

      if (nativeResult !== undefined) {
        signal.throwIfAborted();
        if (nativeResult.status === "exceeded") {
          limits.report("window exceeds decode bound", sessionId, undefined);
          return undefined;
        }
        if (nativeResult.status === "invalid") {
          return undefined;
        }
        seenTailBoundary = nativeResult.seenTailBoundary;
        oldestSeq = nativeResult.oldestSeq ?? Number.POSITIVE_INFINITY;
        nativeCount = nativeResult.count;
        nativeTurns = nativeResult.turns;
        nativeCutSeq = nativeResult.cutSeq ?? undefined;
        eventCount = nativeResult.eventCount;
        decodedBytes = nativeResult.decodedBytes;
        let batchEvents: SessionEvent[];
        try {
          batchEvents = JSON.parse(nativeResult.eventsJson) as SessionEvent[];
        } catch {
          return undefined;
        }
        if (batchEvents.length > 0) {
          reversedBatches.push(batchEvents);
        }
        if (nativeResult.satisfied) {
          satisfied = true;
        }
      } else {
        const decoder = createZstdFrameDecoder();
        try {
          for (const plain of decoder.decode(buf, reversedRanges)) {
            const events = parseFrame(plain);
            if (events === undefined || events.length === 0) return undefined;
            reversedBatches.push(events);
            eventCount += events.length;
            decodedBytes += plain.length;
            const first = events[0];
            if (first === undefined) return undefined;
            oldestSeq = Math.min(oldestSeq, first.seq);
            if (!seenTailBoundary && tailBoundary(events) !== undefined) {
              seenTailBoundary = true;
            }
            tracker?.observeFrame(events);
            if (eventCount > limits.maxWindowEvents || decodedBytes > limits.maxWindowBytes) {
              limits.report("window exceeds decode bound", sessionId, undefined);
              return undefined;
            }
            if (
              seenTailBoundary &&
              (tracker === undefined
                ? floor !== undefined && oldestSeq <= floor
                : tracker.isSatisfied(oldestSeq) && (floor === undefined || oldestSeq <= floor))
            ) {
              satisfied = true;
              break;
            }
            if (performance.now() - sliceStart >= YIELD_BUDGET_MS) {
              await yieldMacrotask();
              signal.throwIfAborted();
              sliceStart = performance.now();
            }
          }
        } finally {
          decoder.close();
        }
      }
      if (satisfied) break;
      cursorIndex = batchStartIndex - 1;
    }

    reversedBatches.reverse();
    const flat = flattenBatches(reversedBatches);
    if (knownCursor !== undefined && request !== undefined) {
      return finishDirectPage(header, flat, knownCursor, request, limits.report);
    }
    return finishTail(header, flat, request, limits.report);
  } finally {
    await handle.close();
  }
}

export async function readReverseTailChunks(
  limits: FrameReaderLimits,
  sessionId: SessionId,
  header: SessionHeader,
  path: string,
  fileSize: number,
  fileMtimeMs: number,
  generation: number | undefined,
  checkpoint: CheckpointRead | undefined,
  request: WindowOpeningRequest | undefined,
  signal: AbortSignal,
): Promise<TailRead | undefined> {
  if (fileSize <= 0) return undefined;
  const floor = checkpoint?.floor;

  // Never read more compressed bytes in the reverse-tail fast path than the
  // decoded plaintext ceiling (small files still fit in one read).
  const maxChunkBytes = Math.min(
    fileSize,
    Math.max(INITIAL_TAIL_CHUNK_BYTES, limits.maxWindowBytes),
  );
  let chunkSize = Math.min(fileSize, INITIAL_TAIL_CHUNK_BYTES);

  const handle = await open(path, "r");
  try {
    for (;;) {
      signal.throwIfAborted();
      const offset = fileSize - chunkSize;
      const buf = await readExact(handle, offset, chunkSize);
      if (buf === undefined) return undefined;
      signal.throwIfAborted();

      const after = await stat(path);
      if (after.size !== fileSize || after.mtimeMs !== fileMtimeMs) {
        limits.report("artifact changed during read", sessionId, undefined);
        return undefined;
      }

      const chain = offset === 0 ? scanFullBuffer(buf) : locateTailFrameChain(buf);
      if (chain !== undefined) {
        const eventFrames = offset === 0 ? chain.frames.slice(1) : chain.frames;
        if (eventFrames.length > 0) {
          const decoded = await decodeContiguousFramesBackwards(
            limits,
            sessionId,
            chain.source,
            eventFrames,
            floor,
            request,
            signal,
          );
          if (decoded === "exceeded") return undefined;
          if (decoded !== undefined && (decoded.satisfied || offset === 0)) {
            const read = finishTail(header, decoded.events, request, limits.report);
            if (read !== undefined) {
              if (
                offset === 0 &&
                limits.frames !== undefined &&
                generation !== undefined &&
                limits.buildFramesOnOpen
              ) {
                void limits.frames
                  .build(sessionId, generation, buf, fileSize, fileMtimeMs)
                  .catch((error: unknown) => {
                    console.error(
                      "[session-optimize] background frame build failed:",
                      error instanceof Error ? error.message : String(error),
                    );
                  });
              }
              return read;
            }
          }
        }
      }

      if (offset === 0 || chunkSize >= maxChunkBytes) return undefined;
      chunkSize = Math.min(maxChunkBytes, chunkSize * 4);
    }
  } finally {
    await handle.close();
  }
}

async function decodeContiguousFramesBackwards(
  limits: FrameReaderLimits,
  sessionId: SessionId,
  source: Buffer,
  frames: readonly ZstdFrameRange[],
  floor: number | undefined,
  request: WindowOpeningRequest | undefined,
  signal: AbortSignal,
): Promise<{ events: SessionEvent[]; satisfied: boolean } | "exceeded" | undefined> {
  const reversedFrames = [...frames].reverse();
  const upperEnd = computeUpperEnd(request);
  const nativeResult = await nativeReadWindowFrames(source, reversedFrames, {
    hasTracker: request !== undefined,
    ...(upperEnd === undefined ? {} : { upperEnd }),
    maxMessages: request?.maxMessages ?? 50,
    ...(request?.turnWindow === undefined
      ? {}
      : {
          turnWindowMinMessages: request.turnWindow.minMessages,
          turnWindowMinTurns: request.turnWindow.minTurns,
        }),
    ...(floor === undefined ? {} : { floor }),
    seenTailBoundary: false,
    count: 0,
    turns: 0,
    eventCount: 0,
    decodedBytes: 0,
    maxWindowEvents: limits.maxWindowEvents,
    maxWindowBytes: limits.maxWindowBytes,
  }).catch(() => undefined);

  if (nativeResult !== undefined) {
    signal.throwIfAborted();
    if (nativeResult.status === "exceeded") {
      limits.report("window exceeds decode bound", sessionId, undefined);
      return "exceeded";
    }
    if (nativeResult.status === "invalid") {
      return undefined;
    }
    try {
      const events = JSON.parse(nativeResult.eventsJson) as SessionEvent[];
      return { events, satisfied: nativeResult.satisfied };
    } catch {
      return undefined;
    }
  }

  const tracker = request === undefined ? undefined : new ReversePageTracker(request);
  const decoder = createZstdFrameDecoder();
  try {
    const reversedBatches: SessionEvent[][] = [];
    let oldestSeq = Number.POSITIVE_INFINITY;
    let seenTailBoundary = false;
    let eventCount = 0;
    let decodedBytes = 0;
    let sliceStart = performance.now();

    for (const plain of decoder.decode(source, reversedFrames)) {
      const events = parseFrame(plain);
      if (events === undefined || events.length === 0) return undefined;
      reversedBatches.push(events);
      eventCount += events.length;
      decodedBytes += plain.length;
      const first = events[0];
      if (first === undefined) return undefined;
      oldestSeq = Math.min(oldestSeq, first.seq);
      if (!seenTailBoundary && tailBoundary(events) !== undefined) {
        seenTailBoundary = true;
      }
      tracker?.observeFrame(events);
      if (eventCount > limits.maxWindowEvents || decodedBytes > limits.maxWindowBytes) {
        limits.report("window exceeds decode bound", sessionId, undefined);
        return "exceeded";
      }
      if (
        seenTailBoundary &&
        (tracker === undefined
          ? floor !== undefined && oldestSeq <= floor
          : tracker.isSatisfied(oldestSeq) && (floor === undefined || oldestSeq <= floor))
      ) {
        reversedBatches.reverse();
        return { events: flattenBatches(reversedBatches), satisfied: true };
      }
      if (performance.now() - sliceStart >= YIELD_BUDGET_MS) {
        await yieldMacrotask();
        signal.throwIfAborted();
        sliceStart = performance.now();
      }
    }
    reversedBatches.reverse();
    return { events: flattenBatches(reversedBatches), satisfied: false };
  } catch {
    return undefined;
  } finally {
    decoder.close();
  }
}

function finishDirectPage(
  header: SessionHeader,
  windowEvents: readonly SessionEvent[],
  cursor: SessionSeqCursor,
  request: WindowOpeningRequest,
  report: WindowReporter,
): TailRead | undefined {
  if (!isContiguous(windowEvents)) {
    report("non-contiguous decoded window", header.id, undefined);
    return undefined;
  }
  const windowStart = windowEvents[0]?.seq;
  if (windowStart === undefined) return undefined;
  const requestedThrough = request.throughSeq;
  if (requestedThrough !== undefined && requestedThrough > cursor) return undefined;
  const through: SessionSeqCursor =
    requestedThrough === undefined
      ? cursor
      : requestedThrough === -1
        ? -1
        : SessionSeq(requestedThrough);
  const page = paginateSuffix(
    windowEvents,
    windowStart,
    request.beforeSeq,
    request.maxMessages ?? 50,
    through,
    request.turnWindow,
  );
  if (page === undefined) {
    report("page cut fell below decoded suffix", header.id, undefined);
    return undefined;
  }
  return { header, events: windowEvents, cursor: through, page };
}

function finishTail(
  header: SessionHeader,
  windowEvents: readonly SessionEvent[],
  request: WindowOpeningRequest | undefined,
  report: WindowReporter,
): TailRead | undefined {
  if (!isContiguous(windowEvents)) {
    report("non-contiguous decoded window", header.id, undefined);
    return undefined;
  }
  const windowStart = windowEvents[0]?.seq;
  if (windowStart === undefined) return undefined;

  const boundary = tailBoundary(windowEvents);
  if (boundary === undefined) return undefined;
  const closers = boundary === "turn/end" ? [] : interruptedTurnClosers(windowEvents);
  const balanced = closers.length === 0 ? windowEvents : [...windowEvents, ...closers];
  if (!isContiguous(balanced)) return undefined;
  const end = balanced.at(-1);
  if (end === undefined) return undefined;
  const cursor = SessionSeq(end.seq);

  if (request === undefined) return { header, events: balanced, cursor };

  const maxMessages = request.maxMessages ?? 50;
  const turnWindow = request.turnWindow;
  const requestedThrough = request.throughSeq;
  if (requestedThrough !== undefined && requestedThrough > end.seq) return undefined;
  const through: SessionSeqCursor =
    requestedThrough === undefined
      ? cursor
      : requestedThrough === -1
        ? -1
        : SessionSeq(requestedThrough);

  const page = paginateSuffix(
    balanced,
    windowStart,
    request.beforeSeq,
    maxMessages,
    through,
    turnWindow,
  );
  if (page === undefined) {
    report("page cut fell below decoded suffix", header.id, undefined);
    return undefined;
  }
  return { header, events: balanced, cursor: through, page };
}
