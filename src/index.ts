/**
 * `dsh-rust-optimize` — Rust N-API v3 acceleration engine and drop-in DSH
 * session optimization plugins (`projcache`, `persistence`, `query`, `history`).
 *
 * @module dsh-rust-optimize
 */
export * from "./native.ts";
export {
  ACCEPTED_PROJECTION_CACHE_DOC_VERSIONS,
  CURRENT_PROJECTION_CACHE_DOC_VERSION,
  Config,
  PROJECTION_CACHE_DOMAIN_NAME,
  RustSessionProjectionCache,
  type CachedSnapshotOptions,
  type CheckpointIdentity,
  type CheckpointRecord,
  type CheckpointRows,
  type ProjCacheRuntimeStats,
} from "./projcache.ts";
export { default } from "./projcache.ts";
export {
  default as IndexedJsonlPersistence,
  Config as PersistenceConfig,
  type IndexedJsonlPersistenceConfig,
} from "./persistence.ts";
export {
  default as OptimizedSessionQuery,
  Config as QueryConfig,
  DEFAULT_COLD_CACHE_MAX_BYTES,
} from "./query.ts";
export {
  DEFAULT_LIST_PROJECTION_KEYS,
  omitInactiveSubagents,
  pruneSessionList,
  type Activation,
  type Config as HistoryConfig,
} from "./history.ts";
export {
  FrameIndex,
  getFrameIndexBackend,
  hasOpenFrameIndex,
  type FrameRow,
} from "./frames.ts";
export {
  acquireNativeIndex,
  disposeState,
  openNativeIndex,
  releaseNativeIndex,
  statsFor,
  type ArtifactIdentity,
  type Row,
} from "./store.ts";
