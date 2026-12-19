import { readFile } from "node:fs/promises";
import type { Context } from "@deepseek-ai/cordis";
import { SessionLogOffset } from "@deepseek-ai/dsh-session";
import type { SessionHeader, SessionId } from "@deepseek-ai/dsh-session";
import { ReadonlyArraySessionData } from "@deepseek-ai/dsh-session-data";
import { checkpointRecord, type CheckpointRows } from "@deepseek-ai/dsh-session-projection-cache";
import type {} from "@deepseek-ai/dsh-session-projection";
import type { SessionProjectionBaseline } from "@deepseek-ai/dsh-api-session-controller/types";
import { z } from "zod";
import {
  CHECKPOINT_DOMAIN_VERSION,
  type CheckpointRead,
  type TailRead,
  type WindowReporter,
} from "./window-types.ts";

/** The stored cache document envelope around one `checkpointRecord`. */
const cacheDocumentSchema = z.object({
  version: z.number().int(),
  record: z.unknown(),
});

/**
 * Zero-I/O projection read through `ctx.sessionProjections.getProjectionsFromCache`.
 * Returns `undefined` when the projection registry is absent, no row decodes,
 * or a stopped unit reported an error.
 */
export function readCachedProjections(
  ctx: Context,
  header: SessionHeader,
): SessionProjectionBaseline | undefined {
  const registry = ctx.get("sessionProjections");
  if (registry === undefined || typeof registry.getProjectionsFromCache !== "function") {
    return undefined;
  }
  try {
    const snapshot = registry.getProjectionsFromCache(header);
    if (snapshot === undefined || "error" in snapshot) return undefined;
    return {
      asOfSeq: snapshot.asOfSeq,
      values: snapshot.values as SessionProjectionBaseline["values"],
    };
  } catch {
    return undefined;
  }
}

/**
 * Fold exact projections from a complete decoded log using `ctx.sessionData`
 * and `ctx.sessionProjections.getProjections`. Returns `undefined` when the
 * window does not start at seq 0, when a seeded log lacks its exact
 * `inheritedEventCount`, or when any client-visible unit stops with an error
 * so the caller falls back to the authoritative `sessionQuery.observeSession`
 * path.
 */
export function computeWindowProjections(
  ctx: Context,
  sessionId: SessionId,
  checkpoint: CheckpointRead | undefined,
  read: TailRead,
  signal: AbortSignal,
  report: WindowReporter,
): SessionProjectionBaseline | undefined {
  signal.throwIfAborted();
  const registry = ctx.get("sessionProjections");
  const sessionData = ctx.get("sessionData");
  if (
    registry === undefined ||
    sessionData === undefined ||
    typeof registry.getProjections !== "function"
  ) {
    return undefined;
  }
  const hasFullLog =
    (read.cursor === -1 && read.events.length === 0) ||
    (read.events[0]?.seq === 0 && read.events.length === read.cursor + 1);
  if (!hasFullLog) return undefined;
  const inheritedEventCount = read.header.isSeeded ? checkpoint?.inheritedEventCount : 0;
  if (inheritedEventCount === undefined) return undefined;
  try {
    const data = new ReadonlyArraySessionData(
      {
        header: read.header,
        events: [...read.events],
        inheritedEventCount: SessionLogOffset(inheritedEventCount),
      },
      sessionData,
    );
    const snapshot = registry.getProjections(data);
    if ("error" in snapshot) {
      report("projection fold encountered a stopped unit", sessionId, snapshot.error);
      return undefined;
    }
    return {
      asOfSeq: snapshot.asOfSeq,
      values: snapshot.values as SessionProjectionBaseline["values"],
    };
  } catch (error: unknown) {
    report("projection fold failed", sessionId, error);
    return undefined;
  }
}

export async function readDiskCheckpoint(
  cacheRoot: string | undefined,
  sessionId: SessionId,
  header: SessionHeader,
  signal: AbortSignal,
): Promise<CheckpointRead | undefined> {
  if (cacheRoot === undefined) return undefined;
  signal.throwIfAborted();
  let raw: unknown;
  try {
    raw = JSON.parse(await readFile(`${cacheRoot}/${sessionId}.json`, "utf8"));
  } catch {
    return undefined;
  }
  const document = cacheDocumentSchema.safeParse(raw);
  if (!document.success || document.data.version !== CHECKPOINT_DOMAIN_VERSION) return undefined;
  const record = checkpointRecord.safeParse(document.data.record);
  if (!record.success) return undefined;
  const identity = record.data.identity;
  const inheritedEventCount = identity.inheritedEventCount ?? 0;
  if (
    identity.formatVersion !== header.version ||
    identity.createdAt !== header.createdAt ||
    identity.cwd !== header.cwd ||
    (identity.isSeeded ?? false) !== header.isSeeded ||
    (!header.isSeeded && inheritedEventCount !== 0)
  ) {
    return undefined;
  }
  const rows = record.data.rows as CheckpointRows;
  const floor = Math.min(...Object.values(rows).map((row) => row.seq));
  if (!Number.isSafeInteger(floor) || floor <= 0) return undefined;
  return { rows, floor, inheritedEventCount };
}
