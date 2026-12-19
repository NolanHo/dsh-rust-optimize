import type {
  SessionEvent,
  SessionHeader,
  SessionId,
  SessionSeqCursor,
} from "@deepseek-ai/dsh-session";
import type { CheckpointRows } from "@deepseek-ai/dsh-session-projection-cache";
import type {
  SessionHistoryRecord,
  SessionProjectionBaseline,
} from "@deepseek-ai/dsh-api-session-controller/types";

/** Upper bound on decoded events for one fast read. */
export const DEFAULT_MAX_WINDOW_EVENTS = 40_000;
/** Upper bound on decoded plaintext for one fast read. */
export const DEFAULT_MAX_WINDOW_BYTES = 64 * 1024 * 1024;
/** Initial reverse tail-chunk size when no persisted frame index exists. */
export const INITIAL_TAIL_CHUNK_BYTES = 2 * 1024 * 1024;
/** Maximum coalesced compressed read per batch when using a frame index. */
export const INDEXED_BATCH_BYTES = 2 * 1024 * 1024;
/** Cooperative event-loop yield budget during synchronous Zstandard decoding. */
export const YIELD_BUDGET_MS = 32;
/** Current session-projcache domain version whose record identity this reader understands. */
export const CHECKPOINT_DOMAIN_VERSION = 7;

/** Stop rule forwarded from the history request. */
export interface TurnWindow {
  readonly minMessages: number;
  readonly minTurns: number;
}

/** Configuration for one windowed reader. */
export interface WindowConfig {
  /** Directory holding `session_projcache/sessions/<id>.json`; absent disables disk checkpoints. */
  readonly cacheRoot?: string;
  /** Maximum decoded events one fast read may materialize. */
  readonly maxWindowEvents?: number;
  /** Maximum decoded plaintext bytes one fast read may materialize. */
  readonly maxWindowBytes?: number;
  /** Derived frame-index database; absent disables indexed reads. */
  readonly indexPath?: string;
  /** Build missing frame spans in this process after a whole-log read. */
  readonly buildFramesOnOpen?: boolean;
}

/** One opening page request. */
export interface WindowOpeningRequest {
  readonly sessionId: SessionId;
  readonly maxMessages?: number;
  readonly turnWindow?: TurnWindow;
  readonly beforeSeq?: number;
  readonly throughSeq?: number;
  /** Restore the exact projection block at the page cut. */
  readonly needProjections: boolean;
}

/** One served page. */
export interface WindowPage {
  readonly header: SessionHeader;
  readonly cursor: SessionSeqCursor;
  readonly records: readonly SessionHistoryRecord[];
  readonly hasMore: boolean;
}

/** One served opening page plus its exact projection block. */
export interface WindowOpening extends WindowPage {
  readonly projections: SessionProjectionBaseline;
}

export interface CheckpointRead {
  readonly rows: CheckpointRows;
  /** Lowest stored watermark; the read window starts at or below it. */
  readonly floor: number;
  /** Inherited event count recorded in the checkpoint identity (0 for unseeded logs). */
  readonly inheritedEventCount: number;
}

export interface TailRead {
  readonly header: SessionHeader;
  readonly events: readonly SessionEvent[];
  readonly cursor: SessionSeqCursor;
  /** Present when the caller asked for a page. */
  readonly page?: { readonly events: readonly SessionEvent[]; readonly hasMore: boolean };
}

export type WindowReporter = (message: string, sessionId: SessionId, error: unknown) => void;
