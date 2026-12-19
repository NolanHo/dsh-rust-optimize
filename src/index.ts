/**
 * `dsh-rust-optimize` — Rust N-API v3 acceleration engine and drop-in lazy
 * projection cache for DeepSeek Harness (DSH).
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
