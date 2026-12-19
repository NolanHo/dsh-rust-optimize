import { stat as fsStat } from "node:fs/promises";
import type { Context } from "@deepseek-ai/cordis";
import type { Session, SessionHeader, SessionId } from "@deepseek-ai/dsh-session";
import type {} from "@deepseek-ai/dsh-session-projection";
import {
  AsyncForgeRevisitScheduler,
  coalesceInflight,
  MnemonColdCache,
  SkillListCache,
  stableSerialize,
  type MnemonReadIdentity,
} from "./cold-rpc-cache.ts";
import type { HistoryWindow } from "./window.ts";

export { AsyncForgeRevisitScheduler, MnemonColdCache, SkillListCache };

export interface SkillListRequestLike {
  readonly sessionId: SessionId;
}

export interface SkillListResultLike {
  readonly skills: readonly {
    readonly name: string;
    readonly path?: string;
    readonly description: string;
    readonly whenToUse?: string;
    readonly modelInvocable: boolean;
  }[];
}

export interface SkillCatalogLike {
  list(request: SkillListRequestLike, signal: AbortSignal): Promise<SkillListResultLike>;
}

interface SkillRegistryLike {
  list(options: { readonly cwd: string; readonly scope?: unknown }): Promise<
    readonly {
      readonly name: string;
      readonly path?: string;
      readonly description: string;
      readonly whenToUse?: string;
      readonly invocation: { readonly userInvocable: boolean; readonly modelInvocable: boolean };
    }[]
  >;
}

interface AgentPresetsLike {
  acquireScope(
    agentPreset: string | undefined,
  ): Promise<({ readonly key: unknown } & AsyncDisposable) | undefined>;
}

interface ProjectionRegistryLike {
  getProjectionsFromCache(
    header: SessionHeader,
    keys?: readonly string[],
  ): { readonly asOfSeq: number; readonly values: Record<string, unknown> } | undefined;
}

function getCachedProjections(
  ctx: Context,
  header: SessionHeader,
  keys?: readonly string[],
): { readonly asOfSeq: number; readonly values: Record<string, unknown> } | undefined {
  const registry = ctx.get("sessionProjections") as ProjectionRegistryLike | undefined;
  if (registry === undefined || typeof registry.getProjectionsFromCache !== "function") {
    return undefined;
  }
  return registry.getProjectionsFromCache(header, keys);
}

interface CommandRuntimeLike {
  list(agentOrScope: unknown): readonly unknown[];
}

export interface GatewayPeerLike {
  readonly disposed?: boolean;
  readonly principal?: { readonly kind?: string };
}

export interface GatewayLike {
  invokeRpc(
    endpoint: string,
    payload: unknown,
    signal: AbortSignal,
    peer: GatewayPeerLike,
  ): Promise<unknown>;
  openWireStream?(
    endpoint: string,
    payload: unknown,
    uplink: AsyncIterable<unknown>,
    peer: GatewayPeerLike,
    signal: AbortSignal,
    control: AbortController,
    uplinkWindow?: unknown,
  ): Promise<AsyncIterable<unknown>>;
}

interface GoalProjectionLike {
  readonly goal: Record<string, unknown>;
  readonly roundsStarted: number;
  readonly createdAt: number;
  readonly updatedAt: number;
}

export async function resolveSkillListCacheKey(
  ctx: Context,
  window: HistoryWindow,
  sessionId: SessionId,
  signal: AbortSignal,
): Promise<string> {
  const persistence = ctx.get("sessionPersistence");
  const workingDirectory = ctx.get("workingDirectory" as never) as
    | { defaultDirectory: string }
    | undefined;
  if (persistence === undefined) return `session:${sessionId}`;
  const snapshot = await persistence.stat(sessionId, { signal }).catch(() => undefined);
  if (snapshot === undefined) return `session:${sessionId}`;
  const cached =
    getCachedProjections(ctx, snapshot.header, ["workingDirectory", "agentPreset"]) ??
    (ctx.sessions.get(sessionId) === undefined
      ? await window.projections(sessionId, signal).catch(() => undefined)
      : undefined);
  const cwd =
    (typeof cached?.values.workingDirectory === "string"
      ? cached.values.workingDirectory
      : undefined) ??
    snapshot.header.cwd ??
    workingDirectory?.defaultDirectory ??
    "";
  const preset =
    (typeof cached?.values.agentPreset === "string" ? cached.values.agentPreset : undefined) ??
    (typeof snapshot.header.agentPreset === "string" ? snapshot.header.agentPreset : "");
  return cwd.length > 0 ? `scope:${cwd}\0${preset}` : `session:${sessionId}`;
}

export function tryAsyncForgePanelRevisit(
  scheduler: AsyncForgeRevisitScheduler,
  payload: unknown,
  peer: GatewayPeerLike,
  originalInvokeRpc: GatewayLike["invokeRpc"],
): boolean {
  const sessionId = extractOwnerSingleStringArg(payload, peer, "sessionId");
  if (sessionId === undefined) return false;
  scheduler.schedule(sessionId, (bgSignal) =>
    originalInvokeRpc("forgePanel/revisit", payload, bgSignal, peer),
  );
  return true;
}

export async function fastColdSkillList(
  ctx: Context,
  window: HistoryWindow,
  sessionId: SessionId,
  signal: AbortSignal,
): Promise<SkillListResultLike | undefined> {
  if (ctx.sessions.get(sessionId) !== undefined) return undefined;
  const agents = ctx.get("agents" as never) as { get(id: SessionId): unknown } | undefined;
  if (agents?.get(sessionId) !== undefined) return undefined;
  const persistence = ctx.get("sessionPersistence");
  const skillRegistry = ctx.get("skills" as never) as SkillRegistryLike | undefined;
  const workingDirectory = ctx.get("workingDirectory" as never) as
    | { defaultDirectory: string }
    | undefined;
  if (persistence === undefined || skillRegistry === undefined || workingDirectory === undefined) {
    return undefined;
  }
  const snapshot = await persistence.stat(sessionId, { signal }).catch(() => undefined);
  if (snapshot === undefined) return undefined;
  const cached =
    getCachedProjections(ctx, snapshot.header, ["workingDirectory", "agentPreset"]) ??
    (await window.projections(sessionId, signal));
  if (cached === undefined) return undefined;

  const cwd =
    (typeof cached.values.workingDirectory === "string"
      ? cached.values.workingDirectory
      : undefined) ??
    snapshot.header.cwd ??
    workingDirectory.defaultDirectory;
  const agentPreset =
    (typeof cached.values.agentPreset === "string" ? cached.values.agentPreset : undefined) ??
    (typeof snapshot.header.agentPreset === "string" ? snapshot.header.agentPreset : undefined);

  const presets = ctx.get("agentPresets" as never) as AgentPresetsLike | undefined;
  let lease: ({ readonly key: unknown } & AsyncDisposable) | undefined;
  if (presets !== undefined) {
    try {
      lease = await presets.acquireScope(agentPreset);
    } catch {
      return undefined;
    }
  }
  try {
    const listed = await skillRegistry.list({ cwd, scope: lease?.key });
    return {
      skills: listed
        .filter((skill) => skill.invocation.userInvocable)
        .map((skill) => ({
          name: skill.name,
          ...(skill.path === undefined ? {} : { path: skill.path }),
          description: skill.description,
          ...(skill.whenToUse === undefined ? {} : { whenToUse: skill.whenToUse }),
          modelInvocable: skill.invocation.modelInvocable,
        })),
    };
  } catch {
    return undefined;
  } finally {
    if (lease !== undefined) await lease[Symbol.asyncDispose]();
  }
}

function extractOwnerSingleStringArg(
  payload: unknown,
  peer: GatewayPeerLike,
  field: "agentId" | "sessionId",
): SessionId | undefined {
  if (peer?.disposed === true || peer?.principal?.kind !== "owner") return undefined;
  if (typeof payload !== "object" || payload === null || !("args" in payload)) return undefined;
  const args = (payload as { args?: unknown }).args;
  if (typeof args !== "object" || args === null || !(field in args)) return undefined;
  const value = (args as Record<string, unknown>)[field];
  if (typeof value !== "string" || value.length === 0) return undefined;
  if (Reflect.ownKeys(args).length !== 1) return undefined;
  return value as SessionId;
}

function extractOwnerAgentId(payload: unknown, peer: GatewayPeerLike): SessionId | undefined {
  return extractOwnerSingleStringArg(payload, peer, "agentId");
}

export async function deferColdForgePanelFollow(
  ctx: Context,
  payload: unknown,
  uplink: AsyncIterable<unknown>,
  peer: GatewayPeerLike,
  signal: AbortSignal,
  control: AbortController,
  uplinkWindow: unknown,
  originalOpenWireStream: NonNullable<GatewayLike["openWireStream"]>,
): Promise<AsyncIterable<unknown> | undefined> {
  const sessionId = extractOwnerSingleStringArg(payload, peer, "sessionId");
  if (sessionId === undefined) return undefined;
  if (ctx.sessions.get(sessionId) !== undefined) return undefined;
  const agents = ctx.get("agents" as never) as { get(id: SessionId): unknown } | undefined;
  if (agents?.get(sessionId) !== undefined) return undefined;
  const forgePanel = ctx.get("forgePanel" as never) as
    | { readonly config?: { readonly worktreePrefix?: string } }
    | undefined;
  if (forgePanel === undefined) return undefined;
  const persistence = ctx.get("sessionPersistence");
  if (persistence === undefined) return undefined;

  const snapshot = await persistence.stat(sessionId, { signal }).catch(() => undefined);
  if (snapshot === undefined) return undefined;
  signal.throwIfAborted();
  // Re-check after await in case the Session activated concurrently.
  if (ctx.sessions.get(sessionId) !== undefined) return undefined;

  const cached = getCachedProjections(ctx, snapshot.header, [
    "workingDirectory",
    "forgeChangeRequests",
  ]);
  const workingDirectory = ctx.get("workingDirectory" as never) as
    | { defaultDirectory: string }
    | undefined;
  const directory =
    (typeof cached?.values.workingDirectory === "string"
      ? cached.values.workingDirectory
      : undefined) ??
    snapshot.header.cwd ??
    workingDirectory?.defaultDirectory ??
    process.cwd();
  const rawChangeRequests = Array.isArray(cached?.values.forgeChangeRequests)
    ? (cached.values.forgeChangeRequests as readonly Record<string, unknown>[])
    : [];
  const namePrefix =
    typeof forgePanel.config?.worktreePrefix === "string"
      ? forgePanel.config.worktreePrefix
      : "dsh/";

  const coldInitialState = {
    directory,
    checkout: { state: "pending" as const },
    repository: null,
    readiness: null,
    changeRequests: rawChangeRequests.map((entry) => ({
      ...entry,
      forge: null,
      snapshot: null,
      reviewRevision: 0,
    })),
    worktree: {
      editable: false,
      blocker: null,
      namePrefix,
      request: null,
      created: null,
      creation: null,
      failure: null,
      missing: null,
      restoration: null,
      waiting: null,
    },
    local: null,
  };

  return (async function* (): AsyncIterable<unknown> {
    yield coldInitialState;
    if (signal.aborted) return;

    // Wait quietly until either the follower disconnects or the Session
    // activates (`session/created`), then hand off seamlessly to the live
    // ForgePanel stream without ever activating cold history Sessions.
    let wake: (() => void) | undefined;
    const onWake = () => {
      wake?.();
    };
    const offCreated = ctx.on("session/created", (created: Session) => {
      if (created.id === sessionId) onWake();
    });
    signal.addEventListener("abort", onWake, { once: true });
    try {
      while (!signal.aborted && ctx.sessions.get(sessionId) === undefined) {
        await new Promise<void>((resolve) => {
          wake = resolve;
        });
        wake = undefined;
      }
    } finally {
      offCreated();
      signal.removeEventListener("abort", onWake);
    }

    if (signal.aborted) return;
    const liveStream = await originalOpenWireStream(
      "forgePanel/follow",
      payload,
      uplink,
      peer,
      signal,
      control,
      uplinkWindow,
    );
    yield* liveStream;
  })();
}

function isGoalProjection(value: unknown): value is GoalProjectionLike {
  if (typeof value !== "object" || value === null) return false;
  const record = value as Record<string, unknown>;
  return (
    typeof record.goal === "object" &&
    record.goal !== null &&
    typeof record.roundsStarted === "number" &&
    typeof record.createdAt === "number" &&
    typeof record.updatedAt === "number"
  );
}

export async function fastColdGoalsGet(
  ctx: Context,
  window: HistoryWindow,
  payload: unknown,
  signal: AbortSignal,
  peer: GatewayPeerLike,
): Promise<{ readonly ok: true; readonly value: unknown } | undefined> {
  const sessionId = extractOwnerAgentId(payload, peer);
  if (sessionId === undefined) return undefined;
  if (ctx.sessions?.get(sessionId) !== undefined) return undefined;
  const agents = ctx.get("agents" as never) as { get(id: SessionId): unknown } | undefined;
  if (agents?.get(sessionId) !== undefined) return undefined;
  if (ctx.get("goals" as never) === undefined) return undefined;
  const persistence = ctx.get("sessionPersistence");
  if (persistence === undefined) return undefined;

  const snapshot = await persistence.stat(sessionId, { signal }).catch(() => undefined);
  if (snapshot === undefined) return undefined;
  signal.throwIfAborted();

  let values: Record<string, unknown> | undefined = getCachedProjections(ctx, snapshot.header, [
    "goal",
  ])?.values;
  if (values === undefined || !("goal" in values)) {
    const projected = await window.projections(sessionId, signal);
    values = projected?.values as Record<string, unknown> | undefined;
  }
  if (values === undefined || !("goal" in values)) return undefined;

  const current = values.goal;
  if (current === null) return { ok: true, value: undefined };
  if (!isGoalProjection(current)) return undefined;
  // A cold (non-live) Session never holds process-local continuation authority:
  // both native `dsh-goal` and `dsh-better-goal` initialize runtime activation to `"disarmed"`.
  return {
    ok: true,
    value: {
      ...current.goal,
      roundsStarted: current.roundsStarted,
      createdAt: current.createdAt,
      updatedAt: current.updatedAt,
      activation: "disarmed",
    },
  };
}

export async function fastColdCommandsList(
  ctx: Context,
  payload: unknown,
  signal: AbortSignal,
  peer: GatewayPeerLike,
): Promise<{ readonly ok: true; readonly value: readonly unknown[] } | undefined> {
  const sessionId = extractOwnerAgentId(payload, peer);
  if (sessionId === undefined) return undefined;
  const agents = ctx.get("agents" as never) as { get(id: SessionId): unknown } | undefined;
  if (agents?.get(sessionId) !== undefined) return undefined;
  const commands = ctx.get("commands" as never) as CommandRuntimeLike | undefined;
  const persistence = ctx.get("sessionPersistence");
  if (commands === undefined || persistence === undefined) return undefined;

  const snapshot = await persistence.stat(sessionId, { signal }).catch(() => undefined);
  if (snapshot === undefined) return undefined;
  signal.throwIfAborted();

  const cached = getCachedProjections(ctx, snapshot.header, ["agentPreset"]);
  const agentPreset =
    (typeof cached?.values.agentPreset === "string" ? cached.values.agentPreset : undefined) ??
    (typeof snapshot.header.agentPreset === "string" ? snapshot.header.agentPreset : undefined);

  const presets = ctx.get("agentPresets" as never) as AgentPresetsLike | undefined;
  let lease: ({ readonly key: unknown } & AsyncDisposable) | undefined;
  if (presets !== undefined) {
    try {
      lease = await presets.acquireScope(agentPreset);
    } catch {
      return undefined;
    }
  }
  try {
    const value = commands.list(lease?.key);
    return { ok: true, value };
  } catch {
    return undefined;
  } finally {
    if (lease !== undefined) await lease[Symbol.asyncDispose]();
  }
}

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** Whether a `dshMnemon/settings` RPC payload is a read-only `get` call. */
export function isMnemonSettingsGet(payload: unknown): boolean {
  if (!isPlainRecord(payload) || !isPlainRecord(payload.args)) return false;
  return payload.args.endpoint === "get";
}

/** Whether a `dshMnemon/*` RPC can mutate Mnemon state and must invalidate cold read cache. */
export function isMutatingMnemonRpc(endpoint: string, payload: unknown): boolean {
  if (!endpoint.startsWith("dshMnemon/")) return false;
  if (endpoint === "dshMnemon/read" || endpoint === "dshMnemon/view") return false;
  if (endpoint === "dshMnemon/settings") return !isMnemonSettingsGet(payload);
  return true;
}

/** Coalesce simultaneous in-flight owner `dshMnemon/settings` (`endpoint: "get"`) calls (zero TTL). */
export async function fastCoalescedMnemonSettings(
  cache: MnemonColdCache,
  payload: unknown,
  signal: AbortSignal,
  peer: GatewayPeerLike,
  originalInvokeRpc: GatewayLike["invokeRpc"],
): Promise<unknown> {
  if (
    peer?.disposed === true ||
    peer?.principal?.kind !== "owner" ||
    !isMnemonSettingsGet(payload)
  ) {
    return undefined;
  }
  const key = `owner\0${stableSerialize(payload)}`;
  return coalesceInflight(cache.inflightSettings, key, signal, (sharedSignal) =>
    originalInvokeRpc("dshMnemon/settings", payload, sharedSignal, peer),
  );
}

/** Extract `sessionId` strictly for the cold full-log `skill-activity` sub-endpoint. */
function extractMnemonSkillActivitySessionId(payload: unknown): SessionId | undefined {
  if (!isPlainRecord(payload) || !isPlainRecord(payload.args)) return undefined;
  const args = payload.args;
  if (args.endpoint !== "skill-activity") return undefined;
  if (isPlainRecord(args.payload) && typeof args.payload.sessionId === "string") {
    const trimmed = args.payload.sessionId.trim();
    if (trimmed.length > 0) return trimmed as SessionId;
  }
  return undefined;
}

function isCacheableSkillActivityResponse(response: unknown): boolean {
  if (!isPlainRecord(response) || response.ok !== true) return false;
  if (!isPlainRecord(response.value)) return true;
  if (typeof response.value.ok === "boolean" && response.value.ok !== true) return false;
  const inner = isPlainRecord(response.value.value) ? response.value.value : response.value;
  if (Array.isArray(inner.reviews)) {
    for (const review of inner.reviews) {
      if (isPlainRecord(review) && (review.state === "reviewing" || review.state === "scheduled")) {
        return false;
      }
    }
  }
  return true;
}

/**
 * Coalesce and bounded-TTL LRU-cache cold-session owner `dshMnemon/read` calls
 * strictly for `endpoint: "skill-activity"` (the only cold read invoking full-log
 * `sessionQuery.readSession()`), validated against `(size, mtime, revision)` and
 * skipping responses with transient review states (`"reviewing"` / `"scheduled"`).
 */
export async function fastColdMnemonRead(
  ctx: Context,
  cache: MnemonColdCache,
  payload: unknown,
  signal: AbortSignal,
  peer: GatewayPeerLike,
  originalInvokeRpc: GatewayLike["invokeRpc"],
): Promise<unknown> {
  if (peer?.disposed === true || peer?.principal?.kind !== "owner") return undefined;
  const sessionId = extractMnemonSkillActivitySessionId(payload);
  if (sessionId === undefined) return undefined;
  if (ctx.sessions.get(sessionId) !== undefined) return undefined;
  const agents = ctx.get("agents" as never) as { get(id: SessionId): unknown } | undefined;
  if (agents?.get(sessionId) !== undefined) return undefined;
  const persistence = ctx.get("sessionPersistence");
  if (persistence === undefined) return undefined;

  const snapshot = await persistence.stat(sessionId, { signal }).catch(() => undefined);
  if (snapshot === undefined) return undefined;
  signal.throwIfAborted();
  if (ctx.sessions.get(sessionId) !== undefined || agents?.get(sessionId) !== undefined) {
    return undefined;
  }

  let size = -1;
  let mtime = -1;
  const location = snapshot.location as
    | { readonly kind?: string; readonly path?: string }
    | undefined;
  if (location?.kind === "jsonl" && typeof location.path === "string") {
    const info = await fsStat(location.path).catch(() => undefined);
    if (info === undefined) return undefined;
    signal.throwIfAborted();
    if (ctx.sessions.get(sessionId) !== undefined || agents?.get(sessionId) !== undefined) {
      return undefined;
    }
    size = info.size;
    mtime = info.mtimeMs;
  }
  const revision = typeof snapshot.revision === "string" ? snapshot.revision : "";
  if (size < 0 && revision === "") return undefined;

  const identity: MnemonReadIdentity = { size, mtime, revision };
  const key = `owner\0${sessionId}\0${stableSerialize(payload)}`;
  const hit = cache.getRead(key, identity);
  if (hit !== undefined) return hit;

  const inflightKey = `${key}\0${size}\0${mtime}\0${revision}`;
  return coalesceInflight(cache.inflightReads, inflightKey, signal, async (sharedSignal) => {
    const again = cache.getRead(key, identity);
    if (again !== undefined) return again;

    const gen = cache.snapshotGenerations(sessionId);
    const response = await originalInvokeRpc("dshMnemon/read", payload, sharedSignal, peer);
    if (
      isCacheableSkillActivityResponse(response) &&
      cache.isCurrent(sessionId, gen) &&
      ctx.sessions.get(sessionId) === undefined &&
      agents?.get(sessionId) === undefined
    ) {
      if (location?.kind === "jsonl" && typeof location.path === "string") {
        const after = await fsStat(location.path).catch(() => undefined);
        if (after === undefined || after.size !== size || after.mtimeMs !== mtime) {
          return response;
        }
      }
      cache.setRead(key, sessionId, identity, response);
    }
    return response;
  });
}
