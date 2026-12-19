import type { Context } from "@deepseek-ai/cordis";
import type {
  SessionController,
  SessionEventsPage,
  SessionFollowFrame,
  SessionFollowRequest,
  SessionPageRequest,
  SessionProjectionsRequest,
  SessionProjectionsValue,
} from "@deepseek-ai/dsh-api-session-controller";
import { SessionLogOffset, SessionSeq } from "@deepseek-ai/dsh-session";
import type { Session, SessionId, SessionSeqCursor } from "@deepseek-ai/dsh-session";
import type {} from "@deepseek-ai/dsh-session-projection";
import type { SessionAssistantStreamsListener } from "@deepseek-ai/dsh-api-session-controller/src/history/assistant-stream.ts";
import {
  EventListener,
  ListenerBuffer,
} from "@deepseek-ai/dsh-api-session-controller/src/history/listener.ts";
import { pageRecords } from "@deepseek-ai/dsh-api-session-controller/src/history.ts";
import type {
  SessionHistoryRecord,
  SessionProjectionBaseline,
} from "@deepseek-ai/dsh-api-session-controller/types";
import {
  paginateSuffix,
  type HistoryWindow,
  type WindowOpening,
  type WindowPage,
} from "./window.ts";

const CORDIS_ORIGINAL = Symbol.for("cordis.original");
const MAX_UNWRAP_DEPTH = 8;

export interface FastFollowConfig {
  readonly maxAssistantStreamRecords: number;
  readonly openingMaxMessages: number;
  readonly maxOpeningBytes: number;
  readonly activation: "eager" | "on-prompt";
}

export async function* fastFollow(
  ctx: Context,
  controller: SessionController,
  window: HistoryWindow,
  streams: Pick<SessionAssistantStreamsListener, "bind"> | undefined,
  config: FastFollowConfig,
  request: SessionFollowRequest,
  signal: AbortSignal,
  original: (
    request: SessionFollowRequest,
    signal: AbortSignal,
  ) => AsyncIterable<SessionFollowFrame>,
): AsyncIterable<SessionFollowFrame> {
  const id = ordinarySessionId(request);
  if (id === undefined || (request.assistantStream === true && streams === undefined)) {
    yield* original(request, signal);
    return;
  }
  const live = ctx.sessions.get(id);
  const maxMessages = Math.min(
    request.maxMessages ?? config.openingMaxMessages,
    config.openingMaxMessages,
  );
  const rawOpening =
    live !== undefined
      ? liveOpening(ctx, live, {
          maxMessages,
          turnWindow: request.turnWindow,
        })
      : await window.open(
          {
            sessionId: id,
            maxMessages,
            turnWindow: request.turnWindow,
            needProjections: true,
          },
          signal,
        );
  const opening =
    rawOpening === undefined ? undefined : trimOpening(rawOpening, config.maxOpeningBytes);
  if (opening === undefined || (live === undefined && ctx.sessions.get(id) !== undefined)) {
    yield* original(request, signal);
    return;
  }

  const queue = new ListenerBuffer<SessionFollowFrame>(ctx, signal);
  const listener = new EventListener(ctx, id, signal, queue);
  const assistant =
    request.assistantStream === true && streams !== undefined
      ? streams.bind(id, signal, queue)
      : undefined;
  try {
    listener.setCursor(opening.cursor);
    let snapshot: SessionFollowFrame = {
      type: "snapshot",
      header: { ...opening.header },
      cursor: opening.cursor,
      records: opening.records,
      hasMore: opening.hasMore,
      projections: opening.projections,
    };
    if (assistant !== undefined) {
      const { baseline, ordinal } = assistant.snapshot();
      const records = baseline.activeAttempt?.stream.length ?? 0;
      if (records <= config.maxAssistantStreamRecords) {
        snapshot = { ...snapshot, assistantStream: baseline };
      } else {
        // Keep the opted-in `assistantStream` baseline present (without the
        // giant active attempt) so the client transport never rejects a missing
        // baseline while still skipping serialization of a giant live stream.
        snapshot = {
          ...snapshot,
          assistantStream: { revision: baseline.revision },
        };
        ctx.logger.debug(
          `session-optimize: omitted ${records} assistant stream records for "${id}"`,
        );
      }
      assistant.setOrdinalCut(ordinal);
    }
    yield snapshot;
    if (request.activate === true && config.activation === "eager") {
      // The core starts promotion before yielding the opening. Starting it
      // after the snapshot keeps the read fast and still attaches the Agent for
      // a prompt that follows immediately.
      setImmediate(() => {
        void controller.resolveAgent(id).catch((error: unknown) => {
          ctx.logger.warn(
            `session-optimize: background activation for "${id}" failed: ${error instanceof Error ? error.message : String(error)}`,
          );
        });
      });
    }
    yield* queue.items();
  } finally {
    assistant?.[Symbol.dispose]();
    listener[Symbol.dispose]();
    queue[Symbol.dispose]();
  }
}

export async function fastPage(
  ctx: Context,
  window: HistoryWindow,
  request: SessionPageRequest,
  signal: AbortSignal,
  original: (request: SessionPageRequest, signal: AbortSignal) => Promise<SessionEventsPage>,
): Promise<SessionEventsPage> {
  const id = ordinarySessionId(request);
  if (id === undefined) return original(request, signal);
  const live = ctx.sessions.get(id);
  const page =
    live !== undefined
      ? livePage(ctx, live, {
          maxMessages: request.maxMessages,
          turnWindow: request.turnWindow,
          beforeSeq: request.beforeSeq,
          throughSeq: request.throughSeq,
        })
      : await window.page(
          {
            sessionId: id,
            maxMessages: request.maxMessages,
            turnWindow: request.turnWindow,
            beforeSeq: request.beforeSeq,
            throughSeq: request.throughSeq,
            needProjections: false,
          },
          signal,
        );
  if (page === undefined) return original(request, signal);
  return {
    cursor: page.cursor,
    records: page.records,
    hasMore: page.hasMore,
  };
}

export async function fastProjections(
  ctx: Context,
  window: HistoryWindow,
  request: SessionProjectionsRequest,
  signal: AbortSignal,
  original: (
    request: SessionProjectionsRequest,
    signal: AbortSignal,
  ) => Promise<SessionProjectionsValue>,
): Promise<SessionProjectionsValue> {
  if (ctx.sessions.get(request.sessionId) !== undefined) return original(request, signal);
  const snapshot = await window.projections(request.sessionId, signal);
  if (snapshot === undefined) return original(request, signal);
  return {
    kind: "sequenced",
    asOfSeq: snapshot.asOfSeq,
    values: snapshot.values,
  } as SessionProjectionsValue;
}

/**
 * Serve one page from the attached Session's in-memory log. The live log is
 * already balanced, so no closers or disk reads are involved; a bounded tail
 * slice widens until the page cut is inside it.
 */
function liveWindow(
  ctx: Context,
  session: Session,
  request: {
    readonly maxMessages?: number;
    readonly turnWindow?: { readonly minMessages: number; readonly minTurns: number };
    readonly beforeSeq?: number;
    readonly throughSeq?: number;
  },
  needProjections: boolean,
):
  | {
      readonly cursor: SessionSeqCursor;
      readonly records: readonly SessionHistoryRecord[];
      readonly hasMore: boolean;
      readonly projections?: SessionProjectionBaseline;
    }
  | undefined {
  let projections: SessionProjectionBaseline | undefined;
  if (needProjections) {
    const registry = ctx.get("sessionProjections");
    if (registry === undefined) return undefined;
    const snapshot = registry.getProjections(session);
    if ("error" in snapshot) return undefined;
    projections = {
      asOfSeq: snapshot.asOfSeq,
      values: snapshot.values as SessionProjectionBaseline["values"],
    };
  }
  const end = session.seq;
  const logCursor: SessionSeqCursor = end === 0 ? -1 : SessionSeq(end - 1);
  const requestedThrough = request.throughSeq;
  if (requestedThrough !== undefined) {
    if (
      !Number.isSafeInteger(requestedThrough) ||
      requestedThrough < -1 ||
      Object.is(requestedThrough, -0) ||
      requestedThrough > logCursor
    ) {
      return undefined;
    }
  }
  const through: SessionSeqCursor =
    requestedThrough === undefined
      ? logCursor
      : requestedThrough === -1
        ? -1
        : SessionSeq(requestedThrough);
  if (through === -1) return { cursor: -1, records: [], hasMore: false, projections };
  const upperEnd = Math.min(through + 1, request.beforeSeq ?? through + 1);
  let from = Math.max(0, upperEnd - 4096);
  for (;;) {
    const events = session.snapshotEvents(SessionLogOffset(from), SessionLogOffset(upperEnd));
    const page = paginateSuffix(
      events,
      from,
      request.beforeSeq,
      request.maxMessages ?? 50,
      through,
      request.turnWindow,
    );
    if (page !== undefined) {
      return {
        cursor: through,
        records: pageRecords(page.events),
        hasMore: page.hasMore,
        projections,
      };
    }
    if (from === 0) return undefined;
    from = Math.max(0, Math.floor(from / 2));
  }
}

function liveOpening(
  ctx: Context,
  session: Session,
  request: Parameters<typeof liveWindow>[2],
): WindowOpening | undefined {
  const window = liveWindow(ctx, session, request, true);
  if (window === undefined || window.projections === undefined) return undefined;
  return {
    header: session.header,
    cursor: window.cursor,
    records: window.records,
    hasMore: window.hasMore,
    projections: window.projections,
  };
}

function livePage(
  ctx: Context,
  session: Session,
  request: Parameters<typeof liveWindow>[2],
): WindowPage | undefined {
  const window = liveWindow(ctx, session, request, false);
  if (window === undefined) return undefined;
  return {
    header: session.header,
    cursor: window.cursor,
    records: window.records,
    hasMore: window.hasMore,
  };
}

/**
 * Trim the oldest complete boundary from an opening page until its serialized
 * records fit the byte budget. The page stays a contiguous suffix aligned to a
 * turn/message boundary, so the client can page backwards cleanly.
 */
function trimOpening(opening: WindowOpening, maxBytes: number): WindowOpening {
  if (maxBytes <= 0 || opening.records.length <= 1) return opening;
  const sizes = opening.records.map((record) => JSON.stringify(record).length);
  let total = 0;
  for (const size of sizes) total += size;
  if (total <= maxBytes) return opening;

  let start = 0;
  while (start < opening.records.length - 1 && total > maxBytes) {
    total -= sizes[start] ?? 0;
    start += 1;
  }
  // Advance past the cut to the next clean turn/user-message boundary if one
  // exists before the final record.
  while (start < opening.records.length - 1) {
    const next = opening.records[start];
    const type = next?.type === "event" ? next.event.type : undefined;
    if (type === "turn/start" || type === "user/message") break;
    start += 1;
  }
  if (start === 0 || start >= opening.records.length - 1) return opening;
  return {
    ...opening,
    records: opening.records.slice(start),
    hasMore: true,
  };
}

export function resolveControllerStreamsListener(
  controller: SessionController,
): Pick<SessionAssistantStreamsListener, "bind"> | undefined {
  const raw = unwrapTarget(controller);
  const direct: unknown = Reflect.get(raw, "streamsListener");
  const historyController: unknown = Reflect.get(raw, "historyController");
  const nested: unknown =
    typeof historyController === "object" && historyController !== null
      ? Reflect.get(historyController, "streamsListener")
      : undefined;
  const candidate = direct ?? nested;
  if (
    typeof candidate === "object" &&
    candidate !== null &&
    typeof Reflect.get(candidate, "bind") === "function"
  ) {
    return candidate as Pick<SessionAssistantStreamsListener, "bind">;
  }
  return undefined;
}

function ordinarySessionId(
  request: SessionFollowRequest | SessionPageRequest,
): SessionId | undefined {
  return request.address.kind === "session" ? request.address.sessionId : undefined;
}

export function unwrapTarget<T extends object>(value: T): T {
  let current: unknown = value;
  for (let depth = 0; depth < MAX_UNWRAP_DEPTH; depth += 1) {
    if (typeof current !== "object" || current === null) break;
    const inner = (current as Record<symbol, unknown>)[CORDIS_ORIGINAL];
    if (
      inner === undefined ||
      inner === null ||
      inner === current ||
      (typeof inner !== "object" && typeof inner !== "function")
    ) {
      break;
    }
    current = inner;
  }
  return current as T;
}

export function replaceControllerMethod<
  K extends "follow" | "page" | "events" | "projections" | "list",
>(target: SessionController, method: K, value: SessionController[K]): () => void {
  return replaceMethod(unwrapTarget(target), method, value);
}

export function replaceMethod<T extends object, K extends keyof T>(
  target: T,
  method: K,
  value: T[K],
): () => void {
  const original = Object.getOwnPropertyDescriptor(target, method);
  Object.defineProperty(target, method, {
    configurable: true,
    writable: true,
    value,
  });
  return () => {
    if (original === undefined) {
      // The endpoint lives on the prototype; deleting the instance property
      // restores prototype dispatch.
      Reflect.deleteProperty(target, method);
      return;
    }
    Object.defineProperty(target, method, original);
  };
}
