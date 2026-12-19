// Public-surface adapter for windowed history reads and cold-session open fast paths.
//
// The controller's `follow`, `page`, `events`, and `projections` endpoints are
// public methods with fixed wire shapes. This plugin replaces those properties
// on the live service, serves a cold Session from the window reader, and also
// accelerates the two metadata RPCs that fire immediately on every session open
// (`skills/list` and `commands/list`) so opening a cold 90 MB Session never
// triggers a whole-log decode or premature Agent activation.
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
import {
  fastFollow,
  fastPage,
  fastProjections,
  replaceControllerMethod,
  replaceMethod,
  resolveControllerStreamsListener,
  unwrapTarget,
} from "./attached-tail.ts";
import type { Session } from "@deepseek-ai/dsh-session";
import {
  AsyncForgeRevisitScheduler,
  deferColdForgePanelFollow,
  fastCoalescedMnemonSettings,
  fastColdCommandsList,
  fastColdGoalsGet,
  fastColdMnemonRead,
  fastColdSkillList,
  isMutatingMnemonRpc,
  MnemonColdCache,
  resolveSkillListCacheKey,
  SkillListCache,
  tryAsyncForgePanelRevisit,
  type GatewayLike,
  type GatewayPeerLike,
  type SkillCatalogLike,
  type SkillListRequestLike,
  type SkillListResultLike,
} from "./cold-rpcs.ts";
import {
  createCoalescedSessionList,
  DEFAULT_LIST_PROJECTION_KEYS,
  omitInactiveSubagents,
  pruneSessionList,
} from "./list-pruning.ts";
import { HistoryWindow, type WindowConfig } from "./window.ts";

export { DEFAULT_LIST_PROJECTION_KEYS, omitInactiveSubagents, pruneSessionList };

/** When a fast opening attaches the Agent behind the Session. */
export type Activation = "eager" | "on-prompt";

/** Loader configuration. */
export interface Config extends WindowConfig {
  /** `eager` schedules the same background activation the core opening requests; `on-prompt` leaves it to the first prompt. */
  readonly activation?: Activation;
  /** Largest in-progress assistant stream (compact records) included in an opening snapshot. */
  readonly maxAssistantStreamRecords?: number;
  /** Maximum messages in the initial opening page; older pages keep the caller's budget. */
  readonly openingMaxMessages?: number;
  /** Maximum serialized opening records; the oldest complete boundary is trimmed above it. */
  readonly maxOpeningBytes?: number;
  /** Prune non-whitelisted projection keys from `session/list` summary rows; defaults to `false`. */
  readonly lazySessionList?: boolean;
  /** Projection keys kept on `session/list` summary rows when `lazySessionList` is enabled. */
  readonly listProjectionKeys?: readonly string[];
  /** Omit settled (non-running) subagent child rows from `session/list` when their parent is present; defaults to `false`. */
  readonly omitInactiveSubagents?: boolean;
  /** Memory-cache fresh TTL (ms) for `skills/list` per `(cwd, agentPreset)`; `0` disables. Defaults to `0`. */
  readonly skillListCacheTtlMs?: number;
  /** Cooldown (ms) for async background `forgePanel/revisit` deduplication; `0` disables async offload. Defaults to `0`. */
  readonly forgeRevisitCooldownMs?: number;
}

/** Resolved loader configuration. */
interface ResolvedConfig extends Config {
  readonly cacheRoot?: string;
  readonly indexPath?: string;
  readonly maxWindowEvents?: number;
  readonly maxWindowBytes?: number;
  readonly buildFramesOnOpen?: boolean;
  readonly maxAssistantStreamRecords: number;
  readonly openingMaxMessages: number;
  readonly maxOpeningBytes: number;
  readonly activation: Activation;
  readonly lazySessionList: boolean;
  readonly listProjectionKeysSet: ReadonlySet<string>;
  readonly omitInactiveSubagents: boolean;
  readonly skillListCacheTtlMs: number;
  readonly forgeRevisitCooldownMs: number;
}

/**
 * Mount the windowed history adapter and cold-session metadata fast paths.
 * @param ctx - host context.
 * @param config - cache location, decode bound, and activation policy.
 */
export function apply(ctx: Context, config: Config = {}): void {
  const resolved: ResolvedConfig = {
    cacheRoot: config.cacheRoot,
    indexPath: config.indexPath,
    maxWindowEvents: config.maxWindowEvents,
    maxWindowBytes: config.maxWindowBytes,
    buildFramesOnOpen: config.buildFramesOnOpen,
    maxAssistantStreamRecords: config.maxAssistantStreamRecords ?? 2_000,
    openingMaxMessages: config.openingMaxMessages ?? 500,
    maxOpeningBytes: config.maxOpeningBytes ?? 0,
    activation: config.activation ?? "on-prompt",
    lazySessionList: config.lazySessionList ?? false,
    listProjectionKeys: config.listProjectionKeys,
    listProjectionKeysSet: new Set(config.listProjectionKeys ?? DEFAULT_LIST_PROJECTION_KEYS),
    omitInactiveSubagents: config.omitInactiveSubagents ?? false,
    skillListCacheTtlMs: config.skillListCacheTtlMs ?? 0,
    forgeRevisitCooldownMs: config.forgeRevisitCooldownMs ?? 0,
  };

  ctx.inject(
    ["sessionController", "sessionPersistence", "sessionProjections", "sessions"],
    (branch: Context) => {
      const controller = branch.sessionController as SessionController;
      const window = new HistoryWindow(branch, resolved);
      const streams = resolveControllerStreamsListener(controller);

      const originalFollow = controller.follow.bind(controller);
      const originalPage = controller.page.bind(controller);
      const originalEvents =
        typeof controller.events === "function" ? controller.events.bind(controller) : undefined;
      const originalProjections = controller.projections.bind(controller);
      const originalList =
        typeof controller.list === "function" ? controller.list.bind(controller) : undefined;

      const restoreFollow = replaceControllerMethod(
        controller,
        "follow",
        function (
          request: SessionFollowRequest,
          signal: AbortSignal,
        ): AsyncIterable<SessionFollowFrame> {
          return fastFollow(
            branch,
            controller,
            window,
            streams,
            resolved,
            request,
            signal,
            originalFollow,
          );
        },
      );
      const restorePage = replaceControllerMethod(
        controller,
        "page",
        function (request: SessionPageRequest, signal: AbortSignal): Promise<SessionEventsPage> {
          return fastPage(branch, window, request, signal, originalPage);
        },
      );
      const restoreEvents =
        originalEvents === undefined
          ? () => {}
          : replaceControllerMethod(
              controller,
              "events",
              function (
                request: SessionPageRequest,
                signal: AbortSignal,
              ): Promise<SessionEventsPage> {
                return fastPage(branch, window, request, signal, originalEvents);
              },
            );
      const restoreProjections = replaceControllerMethod(
        controller,
        "projections",
        function (
          request: SessionProjectionsRequest,
          signal: AbortSignal,
        ): Promise<SessionProjectionsValue> {
          return fastProjections(branch, window, request, signal, originalProjections);
        },
      );
      const restoreList =
        originalList === undefined
          ? () => {}
          : replaceControllerMethod(
              controller,
              "list",
              createCoalescedSessionList(
                originalList,
                resolved.lazySessionList,
                resolved.listProjectionKeysSet,
                resolved.omitInactiveSubagents,
              ),
            );

      branch.effect(
        () => () => {
          restoreFollow();
          restorePage();
          restoreEvents();
          restoreProjections();
          restoreList();
          window.dispose();
        },
        "session-optimize: restore history endpoints",
      );
    },
  );

  // `skills/list` fast path: cold sessions read `workingDirectory` and `agentPreset`
  // from indexed `stat()` + `sessionProjectionCache` without waking the Agent, and
  // both cold and warm sessions share a short-TTL SWR memory cache keyed by `(cwd, preset)`.
  ctx.inject(
    ["sessionSkillCatalog" as never, "sessionPersistence", "sessions", "workingDirectory" as never],
    (branch: Context) => {
      const catalog = branch.get("sessionSkillCatalog" as never) as SkillCatalogLike | undefined;
      if (catalog === undefined || typeof catalog.list !== "function") return;
      const window = new HistoryWindow(branch, resolved);
      const skillCache = new SkillListCache<SkillListResultLike>(
        resolved.skillListCacheTtlMs,
        resolved.skillListCacheTtlMs * 4,
      );
      const target = unwrapTarget(catalog);
      const originalList = catalog.list.bind(catalog);
      const restore = replaceMethod(
        target,
        "list",
        async function (
          request: SkillListRequestLike,
          signal: AbortSignal,
        ): Promise<SkillListResultLike> {
          const fetchFresh = async (fetchSignal: AbortSignal): Promise<SkillListResultLike> => {
            const fast = await fastColdSkillList(branch, window, request.sessionId, fetchSignal);
            if (fast !== undefined) return fast;
            return originalList(request, fetchSignal);
          };
          if (resolved.skillListCacheTtlMs <= 0) return fetchFresh(signal);
          const cacheKey = await resolveSkillListCacheKey(
            branch,
            window,
            request.sessionId,
            signal,
          );
          return skillCache.getOrFetch(cacheKey, signal, fetchFresh);
        },
      );
      branch.effect(
        () => () => {
          restore();
          skillCache.dispose();
          window.dispose();
        },
        "session-optimize: restore cold skills.list",
      );
    },
  );

  // Cold gateway RPC & stream fast paths:
  // - `dshMnemon/settings`: zero-TTL in-flight coalescing for page-load bursts.
  // - `dshMnemon/read`: bounded LRU + in-flight coalescing for cold session reads.
  // - When `activation === "on-prompt"`: `commands/list`, `goals/get`, and `forgePanel/follow`
  //   avoid waking cold Sessions or calling `resolveAgent()` on sidebar clicks.
  ctx.inject(["typertGateway" as never, "sessionPersistence", "sessions"], (branch: Context) => {
    const gateway = branch.get("typertGateway" as never) as GatewayLike | undefined;
    if (gateway === undefined || typeof gateway.invokeRpc !== "function") return;
    const window = new HistoryWindow(branch, resolved);
    const mnemonCache = new MnemonColdCache();
    const forgeRevisitScheduler = new AsyncForgeRevisitScheduler(resolved.forgeRevisitCooldownMs);
    const target = unwrapTarget(gateway);
    const originalInvokeRpc = target.invokeRpc.bind(gateway);
    const restoreRpc = replaceMethod(
      target,
      "invokeRpc",
      async function (
        endpoint: string,
        payload: unknown,
        signal: AbortSignal,
        peer: GatewayPeerLike,
      ): Promise<unknown> {
        if (
          resolved.forgeRevisitCooldownMs > 0 &&
          endpoint === "forgePanel/revisit" &&
          tryAsyncForgePanelRevisit(forgeRevisitScheduler, payload, peer, originalInvokeRpc)
        ) {
          return undefined;
        }
        if (resolved.activation === "on-prompt") {
          if (endpoint === "commands/list") {
            const fast = await fastColdCommandsList(branch, payload, signal, peer);
            if (fast !== undefined) return fast;
          } else if (endpoint === "goals/get") {
            const fast = await fastColdGoalsGet(branch, window, payload, signal, peer);
            if (fast !== undefined) return fast;
          }
        }
        if (endpoint === "dshMnemon/settings") {
          const coalesced = await fastCoalescedMnemonSettings(
            mnemonCache,
            payload,
            signal,
            peer,
            originalInvokeRpc,
          );
          if (coalesced !== undefined) return coalesced;
          mnemonCache.invalidateAll();
          try {
            return await originalInvokeRpc(endpoint, payload, signal, peer);
          } finally {
            mnemonCache.invalidateAll();
          }
        } else if (endpoint === "dshMnemon/read") {
          const fast = await fastColdMnemonRead(
            branch,
            mnemonCache,
            payload,
            signal,
            peer,
            originalInvokeRpc,
          );
          if (fast !== undefined) return fast;
        } else if (isMutatingMnemonRpc(endpoint, payload)) {
          mnemonCache.invalidateAll();
          try {
            return await originalInvokeRpc(endpoint, payload, signal, peer);
          } finally {
            mnemonCache.invalidateAll();
          }
        }
        return originalInvokeRpc(endpoint, payload, signal, peer);
      },
    );
    const restoreStream =
      resolved.activation !== "on-prompt" || typeof target.openWireStream !== "function"
        ? () => {}
        : (() => {
            const originalOpenWireStream = target.openWireStream.bind(gateway);
            return replaceMethod(
              target,
              "openWireStream",
              async function (
                endpoint: string,
                payload: unknown,
                uplink: AsyncIterable<unknown>,
                peer: GatewayPeerLike,
                signal: AbortSignal,
                control: AbortController,
                uplinkWindow?: unknown,
              ): Promise<AsyncIterable<unknown>> {
                if (endpoint === "forgePanel/follow") {
                  const deferred = await deferColdForgePanelFollow(
                    branch,
                    payload,
                    uplink,
                    peer,
                    signal,
                    control,
                    uplinkWindow,
                    originalOpenWireStream,
                  );
                  if (deferred !== undefined) return deferred;
                }
                return originalOpenWireStream(
                  endpoint,
                  payload,
                  uplink,
                  peer,
                  signal,
                  control,
                  uplinkWindow,
                );
              },
            );
          })();
    const offCreated = branch.on("session/created", (created: Session) => {
      mnemonCache.invalidateSession(created.id);
    });
    branch.effect(
      () => () => {
        offCreated();
        restoreRpc();
        restoreStream();
        forgeRevisitScheduler.dispose();
        mnemonCache.dispose();
        window.dispose();
      },
      "session-optimize: restore cold gateway RPCs and streams",
    );
  });
}
