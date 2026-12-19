# dsh-rust-optimize

High-performance **Rust N-API v3** acceleration engine and drop-in **lazy projection cache** plugin for [DeepSeek Harness (DSH)](https://github.com/deepseek-ai/deepseek-harness).

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](./LICENSE)

## Why `dsh-rust-optimize`?

On large DeepSeek Harness deployments (10,000+ persisted sessions and multi-megabyte compressed logs), stock JavaScript/V8 I/O paths can introduce high startup memory spikes and event-loop stalls:

- **Eager `loadAll()` of `session_projcache`**: Reading every JSON checkpoint file into a V8 `Map` at startup scales linearly with corpus size (`O(N)` boot latency and V8 heap).
- **Main-thread filesystem walks & Zstd decompression**: Scanning thousands of session directories and decoding multi-frame `.jsonl.zstd` logs on the Node.js event loop blocks live interactions.
- **Unbounded V8 cold-session caching & JS search indexing**: Keeping parsed session logs in V8 heap increases GC pause time.

`dsh-rust-optimize` moves these heavy paths into a compiled Rust N-API v3 crate (`dsh-rust-optimize-native`) with bounded Tokio/Rayon thread pools, off-heap Zstandard storage, bundled SQLite FTS5, and a contract-signature-verified loader that falls back cleanly to pure Node.js whenever the native binary is absent or disabled.

---

## Features

| Module | Export | What it accelerates |
| --- | --- | --- |
| **Lazy Projection Cache** | `dsh-rust-optimize/projcache`<br>`NativeProjCacheStore` | Drop-in Cordis `sessionProjectionCache` service backed by on-demand Zstd-compressed SQLite + bounded off-heap Rust LRU + tiny bounded V8 hot LRU. 100% compatible with upstream `<storageRoot>/session_projcache/sessions/<id>.json` (`v3`..`v7`) per-record files. |
| **SQLite Session Index Store** | `createNativeSessionIndexStore`<br>`NativeSessionIndexStore` | Off-event-loop SQLite store (`session-index.next.sqlite` compatible) with parallel corpus diffing, single-string filtered catalog JSON queries, and atomic delta/full updates—eliminating resident V8 `Map`s across 10k+ sessions. |
| **Corpus Scanner** | `nativeScanCorpus` | Parallel directory walk across workspace/session trees on an adaptive Rayon pool (`(cpus / 2).clamp(1, 4)` by default; overridable via `DSH_RUST_OPTIMIZE_THREADS` in `1..=16`). |
| **Zstd Frame Scanner & Decoder** | `nativeScanZstdFrameSpans`<br>`nativeDecodeZstdFrames`<br>`nativeReadZstdJsonlArray` | Parallel Zstandard multi-frame byte-range indexing, sequence-bound validation, and batch decompression off the event loop. |
| **Reverse History Window Reader** | `nativeReadWindowFrames` | Streaming reverse Zstd frame decoder with exact `ReversePageTracker` stopping rules and single-string chronological JSON output. |
| **Off-Heap Cold Cache** | `createNativeColdCache` | Byte-budgeted off-heap Zstandard-compressed LRU cache keyed by `(sessionId, revision)`, invisible to V8 GC. |
| **SQLite FTS5 Search Engine** | `createNativeSessionSearchEngine` | Off-event-loop bundled `rusqlite` FTS5 (`unicode61`) search and parallel JSONL/Zstd document extraction matching upstream DSH schema v8. |
| **Linux glibc Allocator Trim** | `nativeTrimAllocator` | Safe `malloc_trim(0)` wrapper on Linux glibc (`target_os = "linux"`, `target_env = "gnu"`) that releases unused top-of-heap memory back to the OS; returns `false` on all other platforms or when native is disabled. |

---

## Architecture

```
                         ┌─────────────────────────────────────┐
                         │  DSH Host Process (Node.js / V8)    │
                         │                                     │
  dsh-rust-optimize ────▶│  src/projcache.ts                   │
  (cordis.patch.yml)     │    └─ Tiny bounded V8 hot LRU (64)  │
                         │  src/native.ts                      │
                         │    └─ Contract-verified N-API load  │
                         └──────────────┬──────────────────────┘
                                        │ N-API v3 (fallback → pure Node.js)
                         ┌──────────────▼──────────────────────┐
                         │  dsh-rust-optimize-native (.node)   │
                         │  • Tokio runtime (1..2w, 2..4 blk)  │
                         │  • Rayon pool (1..4 default, env)   │
                         │  • Off-heap Zstd LRU (32 MiB cap)   │
                         │  • Bundled SQLite (WAL + FTS5)      │
                         └──────────────┬──────────────────────┘
                                        │ 100% compatible atomic JSON mirror
                         ┌──────────────▼──────────────────────┐
                         │  <storageRoot>/session_projcache/   │
                         │    sessions/<sessionId>.json (v3-7) │
                         └─────────────────────────────────────┘
```

### Adaptive Thread Pool Sizing

Thread pools scale conservatively so consumer laptops stay responsive while high-core servers avoid allocating excess thread arenas:

- **Tokio runtime**: `worker_threads = (cpus / 2).clamp(1, 2)` (1 worker on 2-core machines, 2 workers on 4–192 cores) and `max_blocking_threads = cpus.clamp(2, 4)`.
- **Rayon compute pool**: defaults to `(cpus / 2).clamp(1, 4)` (1 thread on 2-core, 2 threads on 4-core laptops leaving half the CPU free for UI/OS, max 4 threads on 8–192 core machines).
- **Override**: set `DSH_RUST_OPTIMIZE_THREADS=<n>` to explicitly tune Rayon compute threads (clamped to `1..=16`).

### Contract-Signature Fallback Safety

Before dispatching any native call, `src/native.ts` verifies that the loaded `.node` addon exposes every required symbol and returns the exact expected contract signature:

```text
dsh-rust-optimize-native:v2:corpus|frames|window|cold-cache|search|projcache|session-index|trim
```

If a `.node` binary is missing, stale, or mismatched—or if either `DSH_RUST_OPTIMIZE_DISABLE_NATIVE=1` or `DSH_SESSION_OPTIMIZE_DISABLE_NATIVE=1` is set—the loader rejects it cleanly and falls back to pure Node.js (lazy per-record reads, never calling `loadAll()`).

Addon resolution order:
1. `DSH_RUST_OPTIMIZE_NATIVE_PATH` (explicit file override, when set)
2. `<packageRoot>/native/dsh_rust_optimize_native.node`
3. `<packageRoot>/native/dsh_rust_optimize.<platform>-<arch>.node`

---

## Installation & Build

### Prebuilt Binaries (Zero Rust Toolchain Required)

Each tagged GitHub Release (`v*`) publishes SHA-256-verified prebuilt `.node` binaries for 5 targets:
- `linux-x64` (glibc), `linux-arm64` (glibc)
- `darwin-arm64`, `darwin-x64`
- `win32-x64`

On `postinstall` (or via `pnpm run fetch:native`), [`scripts/fetch-prebuilt.mjs`](./scripts/fetch-prebuilt.mjs) automatically downloads the matching `dsh_rust_optimize.<platform>-<arch>.node`, verifies its digest against `SHA256SUMS.txt`, and verifies the N-API contract signature. If offline, on Linux musl, or on an unsupported architecture, it exits 0 cleanly and falls back to pure Node.js. Set `DSH_RUST_OPTIMIZE_SKIP_DOWNLOAD=1` to skip prebuilt downloads (or `DSH_RUST_OPTIMIZE_RELEASE_BASE_URL` for a custom mirror).

### Prerequisites (Source Build Only)

- **Node.js** `>= 22` (Node 24 LTS recommended)
- **pnpm** `>= 10`
- **Rust toolchain** (`cargo` / `rustc` stable + `clippy`) only if compiling locally with `pnpm run build:native`

### Build from Source

```bash
pnpm install
pnpm run build:native   # builds native/dsh_rust_optimize_native.node (Linux/macOS/Windows)
pnpm run build          # compiles TypeScript -> lib/
pnpm test               # runs Vitest suite (native + fallback parity)
```

### Use as a DSH Plugin

`dsh-rust-optimize` ships a DSH bundle patch ([`cordis.patch.yml`](./cordis.patch.yml)) that swaps the stock `session-projection-cache` row to `dsh-rust-optimize/projcache` out of the box:

```yaml
- id: session-projection-cache
  disabled: true
- insert:
    - id: session-projection-cache-rust
      name: "dsh-rust-optimize/projcache"
      config:
        writeEveryEvents: 200
        writeIntervalMs: 5000
```

Configuration options for `dsh-rust-optimize/projcache`:

| Option | Default | Description |
| --- | --- | --- |
| `writeEveryEvents` | `200` | Dirty event count threshold for write-behind checkpoints |
| `writeIntervalMs` | `5000` | Maximum dirty interval (ms) before write-behind flush |
| `storageRoot` | `$DSH_HOME/storages` or `~/.dsh/storages` | Root directory containing `session_projcache/sessions/` |
| `cacheDbPath` | `<storageRoot>/session_projcache.rust.sqlite` | SQLite cache database path (or `:memory:`) |
| `hotCacheSize` | `64` | Maximum deserialized records retained in V8 heap |
| `offHeapMaxBytes` | `33554432` (32 MiB) | Bounded off-heap Rust LRU budget for Zstd-compressed rows |
| `mirrorJsonFiles` | `true` | Atomically mirror writes to `<id>.json` for full upstream compatibility |

### Programmatic API

```ts
import {
  isNativeLoaded,
  getNativeContractSignature,
  nativeScanCorpus,
  nativeTrimAllocator,
  createNativeColdCache,
  createNativeProjCacheStore,
  createNativeSessionIndexStore,
  createNativeSessionSearchEngine,
} from "dsh-rust-optimize/native";
```

---

## Benchmark (`session_projcache`: Lazy Rust vs Eager `loadAll()`)

Measured on a synthetic 2,000-file `session_projcache` directory (~95 MiB total, ~48.5 KiB per v7 JSON checkpoint) on Linux x86_64 (Node.js v24, release build):

| Operation | Lazy `NativeProjCacheStore` | Eager `loadAll()` Baseline | Improvement |
| --- | --- | --- | --- |
| **Startup / Open** | **2.52 ms** | 176.84 ms | **70× faster** (`O(1)` vs `O(N)`) |
| **V8 Heap Delta at Startup** | **~0 MiB** | +98.9 MiB (+189.4 MiB RSS) | **Eliminates boot heap spike** |
| **Cold Point Read (disk → Zstd → SQLite)** | **0.179 ms / read** | — | Sub-0.2 ms on demand |
| **Warm Off-Heap Rust LRU Hit** | **0.015 ms / read** | — | 15 µs, zero disk I/O |
| **Warm SQLite Zstd Hit (after restart)** | **0.017 ms / read** | — | 17 µs, zero JSON disk reads |
| **Off-Heap Footprint (50 × 48.5 KiB records)** | **16 KB** (Zstd compressed) | ~2.4 MB raw JSON | **~150× smaller** |

---

## Development & Quality Gates

- **Rust lints**: `unsafe_op_in_unsafe_fn = "deny"`, `clippy::unwrap_used = "deny"`, `clippy::expect_used = "deny"`, `clippy::undocumented_unsafe_blocks = "deny"`, `clippy::dbg_macro = "deny"`, `clippy::todo = "deny"`, `clippy::unimplemented = "deny"`.
- **Dual-mode testing**: CI verifies Linux, macOS, and Windows across Rust `clippy`/`test`, native mode, `DSH_RUST_OPTIMIZE_DISABLE_NATIVE=1` fallback mode, and missing `.node` graceful fallback.

```bash
cd native && cargo clippy --all-targets -- -D warnings && cargo test
cd .. && pnpm run build && pnpm run typecheck
pnpm test
DSH_RUST_OPTIMIZE_DISABLE_NATIVE=1 pnpm test
```

## License

[Apache-2.0](./LICENSE)
