# dsh-rust-optimize

面向 [DeepSeek Harness (DSH)](https://github.com/deepseek-ai/deepseek-harness) 的高性能 **Rust N-API v3** 加速引擎与即插即用**全链路会话优化插件集**（`projcache`、`persistence`、`query`、`history`）。

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](./LICENSE)

[English Documentation](./README.md)

## 解决什么问题？

在大规模 DeepSeek Harness 部署（上万个持久化会话、数十 MB 压缩日志）中，纯 JavaScript / V8 路径容易带来明显的启动内存峰值与主线程阻塞：

- **`session_projcache` 启动期全量 `loadAll()`**：启动时将所有会话的 JSON checkpoint 文件一次性读入 V8 `Map`，启动耗时与 V8 堆内存随会话数量线性膨胀（`O(N)`）。
- **主线程目录扫描与 Zstd 解压**：在 Node.js 事件循环中遍历海量会话目录、解压多帧 `.jsonl.zstd` 日志会阻塞实时交互。
- **无界 V8 冷会话缓存、万级会话列表 `Map` 与 JS 检索建索**：大量解析后的会话对象驻留 V8 堆会推高 RSS 并加剧 GC 停顿。
- **打开大体积冷会话时的整日志解压**：缺少反向窗口分页读取与冷会话元数据 RPC 快速路径会导致 UI 卡顿。

`dsh-rust-optimize`（v0.3.0）将上述热点全部下沉到编译型 Rust N-API v3 原生模块（`dsh-rust-optimize-native`），并提供 4 个即插即用的 Cordis 插件导出，配合有界 Tokio / Rayon 线程池、堆外 Zstandard 压缩缓存与内置 SQLite FTS5，并通过**契约签名校验**确保在缺少或禁用原生 `.node` 二进制时无缝降级至纯 Node.js 实现。

---

## 插件导出与核心能力

### 4 个即插即用 Cordis 插件

| 导出路径 | 服务 / 职责 | 核心优化 |
| --- | --- | --- |
| `dsh-rust-optimize/projcache` | `sessionProjectionCache` | 极小有界 V8 热 LRU + 堆外 Rust Zstd LRU + SQLite 持久缓存，按需点查，100% 兼容上游 `<storageRoot>/session_projcache/sessions/<id>.json`（`v3`..`v7`）单文件格式。 |
| `dsh-rust-optimize/persistence` | `sessionPersistence` | 增量 SQLite 会话列表索引包装层（兼容 `session-index.next.sqlite`），通过 Rust `NativeSessionIndexStore` 脱离事件循环完成语料扫描、差异比对与目录过滤，彻底消除万级会话常驻 V8 `Map`。 |
| `dsh-rust-optimize/query` | `sessionQuery` | 行过滤会话检索引擎，内置脱离事件循环的 Rust SQLite FTS5（`unicode61`）全文检索、并行 JSONL/Zstd 文本抽取及有界堆外 Zstd `NativeColdCache`。 |
| `dsh-rust-optimize/history` | `sessionController` / 冷 RPC | 反向窗口分页读取（`FrameIndex` + `nativeReadWindowFrames`）、与 `persistence` 共享同一引用计数 `NativeSessionIndexStore` 的 Zstd 帧跨度存储、可选 `session/list` 投影裁剪以及冷会话元数据 RPC 快速路径（`skills/list`、`commands/list`、`goals/get`、`mnemon/*`、`forgePanel/follow`）。 |

### 底层原生加速接口（`dsh-rust-optimize/native`）

| 模块 | 导出接口 | 功能说明 |
| --- | --- | --- |
| **SQLite 会话索引与帧跨度存储** | `createNativeSessionIndexStore`<br>`NativeSessionIndexStore` | 脱离事件循环执行的 `session-index.next.sqlite` 兼容存储，在同一引用计数 SQLite 连接上统一承载 `rows`、`files`、`frames` 与 `frame_meta` 表，供 `persistence` 与 `history`（`FrameIndex`）共享。 |
| **并行语料扫描** | `nativeScanCorpus` | 在自适应有界 Rayon 线程池（默认 `(cpus / 2).clamp(1, 4)`，可通过 `DSH_RUST_OPTIMIZE_THREADS` 在 `1..=16` 内覆盖）中并行遍历会话目录与文件元数据，不阻塞事件循环。 |
| **Zstd 多帧索引与解码** | `nativeScanZstdFrameSpans`<br>`nativeDecodeZstdFrames`<br>`nativeReadZstdJsonlArray` | 并行扫描 Zstd 帧边界、校验连续 `seq`、批量解压帧区间或整份 `.jsonl.zstd` 日志。 |
| **反向历史窗口分页** | `nativeReadWindowFrames` | 反向流式解压 Zstd 帧并内置精确的 `ReversePageTracker` 早停规则，返回单个按时间顺序拼接的 JSON 数组字符串。 |
| **堆外冷会话缓存** | `createNativeColdCache` | 按字节预算严格限制的堆外 Zstd 压缩 LRU 缓存（按 `(sessionId, revision)` 索引），对 V8 GC 完全透明。 |
| **SQLite FTS5 检索引擎** | `createNativeSessionSearchEngine` | 脱离事件循环执行的内置 `rusqlite` FTS5（`unicode61`）检索与并行 JSONL/Zstd 文本抽取，完全兼容上游 DSH Schema v8。 |
| **惰性投影缓存存储** | `createNativeProjCacheStore` | 原生 Zstd 压缩 SQLite + 堆外有界 LRU 存储，支持可选原子 JSON 镜像落盘。 |
| **Linux glibc 内存回收** | `nativeTrimAllocator` | Linux glibc 平台安全调用 `malloc_trim(0)` 将闲置堆顶内存归还操作系统；其他平台或禁用原生模块时返回 `false`。 |

---

## 自适应线程池策略

原生模块的线程池采用面向消费级设备友好的保守自适应上限，兼顾轻薄本交互流畅度与多核服务器内存开销：

- **Tokio 运行时**：`worker_threads = (cpus / 2).clamp(1, 2)`（2 核为 1 线程，4–192 核上限 2 线程），`max_blocking_threads = cpus.clamp(2, 4)`（上限 4 线程）。
- **Rayon 计算池**：默认 `(cpus / 2).clamp(1, 4)`（2 核为 1 线程、4 核笔记本为 2 线程以保留一半算力给 UI 与系统、8–192 核上限 4 线程）。
- **手动覆盖**：可通过环境变量 `DSH_RUST_OPTIMIZE_THREADS=<n>` 显式指定 Rayon 线程数（自动限制在 `1..=16` 范围内）。

---

## 架构与契约安全降级

加载原生模块前，`src/native.ts` 会校验所有必需导出符号及精确 v3 契约签名：

```text
dsh-rust-optimize-native:v3:corpus|frames|window|cold-cache|search|projcache|session-index|frame-store|trim
```

当 `.node` 文件缺失、版本过期或签名不匹配，或设置了 `DSH_RUST_OPTIMIZE_DISABLE_NATIVE=1` / `DSH_SESSION_OPTIMIZE_DISABLE_NATIVE=1` 时，加载器自动回退至纯 Node.js 实现（`node:sqlite` + 惰性单文件读写，绝不触发 `loadAll()`）。

原生模块查找顺序：
1. `DSH_RUST_OPTIMIZE_NATIVE_PATH`（显式指定路径，设置时优先）
2. `<packageRoot>/native/dsh_rust_optimize_native.node`
3. `<packageRoot>/native/dsh_rust_optimize.<platform>-<arch>.node`

---

## 安装与构建

### 预编译二进制（无需安装 Rust 工具链）

每个 GitHub Release 标签（`v*`）都会自动构建并发布 5 个平台的预编译 `.node` 二进制及 `SHA256SUMS.txt`：
- `linux-x64`（glibc）、`linux-arm64`（glibc）
- `darwin-arm64`、`darwin-x64`
- `win32-x64`

执行安装（`postinstall`）或手动运行 `pnpm run fetch:native` 时，[`scripts/fetch-prebuilt.mjs`](./scripts/fetch-prebuilt.mjs) 会自动下载匹配平台的 `dsh_rust_optimize.<platform>-<arch>.node`，校验 SHA-256 与 N-API 契约签名后落盘；若离线、位于 Linux musl 或暂不支持的架构，则以退出码 0 安全跳过并保持纯 Node.js 惰性回退。可设置 `DSH_RUST_OPTIMIZE_SKIP_DOWNLOAD=1` 禁用下载，或通过 `DSH_RUST_OPTIMIZE_RELEASE_BASE_URL` 指定自定义镜像地址。

### 环境要求（仅本地源码编译需要 Rust）

- **Node.js** `>= 22`（推荐 Node 24 LTS）
- **pnpm** `>= 10`
- **Rust 工具链**（stable `cargo` / `rustc` 与 `clippy`，仅在本地执行 `pnpm run build:native` 时需要）

### 从源码构建

```bash
pnpm install
pnpm run build:native   # 跨平台编译 native/dsh_rust_optimize_native.node (Linux/macOS/Windows)
pnpm run build          # 生成类型声明 (tsc) + 打包 ESM 入口 (tsdown) -> lib/
pnpm test               # 运行 Vitest 测试（含 Native 与纯 Node 双模式一致性测试）
```

### 作为 DSH 插件接入

本包内置 [`cordis.patch.yml`](./cordis.patch.yml)（将默认 `session-projection-cache` 替换为 `dsh-rust-optimize/projcache`），同时提供 `./persistence`、`./query`、`./history` 三个独立 Cordis 插件入口：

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

`dsh-rust-optimize/projcache` 主要配置项：

| 配置项 | 默认值 | 说明 |
| --- | --- | --- |
| `writeEveryEvents` | `200` | 触发写回的脏事件计数阈值 |
| `writeIntervalMs` | `5000` | 脏状态最长延迟写回间隔（毫秒） |
| `storageRoot` | `$DSH_HOME/storages` 或 `~/.dsh/storages` | 存放 `session_projcache/sessions/` 的存储根目录 |
| `cacheDbPath` | `<storageRoot>/session_projcache.rust.sqlite` | SQLite 缓存库路径（支持 `:memory:`） |
| `hotCacheSize` | `64` | V8 热 LRU 最多保留的反序列化记录条数 |
| `offHeapMaxBytes` | `33554432`（32 MiB） | Rust 堆外 Zstd LRU 字节预算上限 |
| `mirrorJsonFiles` | `true` | 是否同步原子写入上游兼容的 `<id>.json` 文件 |

---

## 基准测试（2,000 个 `session_projcache` 文件对比）

测试环境：Linux x86_64，Node.js v24，release 构建；合成 2,000 个约 48.5 KiB 的 v7 JSON checkpoint 文件（总计约 95 MiB）：

| 指标 | 惰性 `NativeProjCacheStore` | 全量 `loadAll()` 基线 | 收益 |
| --- | --- | --- | --- |
| **启动 / 打开耗时** | **2.52 ms** | 176.84 ms | **提速 70×**（`O(1)` vs `O(N)`） |
| **启动期 V8 堆增量** | **~0 MiB** | +98.9 MiB（RSS +189.4 MiB） | **消除启动内存尖峰** |
| **冷点查（读盘 → Zstd → SQLite）** | **0.179 ms / 次** | — | `< 0.2 ms` 按需加载 |
| **堆外 Rust LRU 命中** | **0.015 ms / 次** | — | 15 µs，零磁盘读取 |
| **重启后 SQLite Zstd 命中** | **0.017 ms / 次** | — | 17 µs，零 JSON 读盘 |
| **50 条记录堆外占用（原始 ~2.4 MB）** | **16 KB**（Zstd 压缩） | ~2.4 MB 原始 JSON | **压缩率约 150×** |

---

## 质量保障与测试

- **严格 Rust 静态检查**：禁用 `unwrap()`、`expect()`、未注释 `unsafe`、`dbg!()`、`todo!()`、`unimplemented!()`。
- **三端双模式 CI**：覆盖 Linux / macOS / Windows，验证 Rust `clippy` + 单元测试、Native 模式、纯 Node 降级模式与缺失 `.node` 降级模式。

```bash
cd native && cargo clippy --all-targets -- -D warnings && cargo test
cd .. && pnpm run build && pnpm run typecheck
pnpm test
DSH_RUST_OPTIMIZE_DISABLE_NATIVE=1 pnpm test
```

## 许可证

[Apache-2.0](./LICENSE)
