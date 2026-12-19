/**
 * Optional prebuilt N-API binary downloader for `dsh-rust-optimize`.
 *
 * Runs on `postinstall` (or manually via `pnpm run fetch:native`). Downloads
 * the platform-matched `.node` binary and `SHA256SUMS.txt` from the GitHub
 * Release matching `package.json`'s version, verifies the SHA-256 checksum
 * before writing atomically into `native/dsh_rust_optimize.<platform>-<arch>.node`.
 *
 * Always exits 0 on unsupported platforms, offline hosts, or missing releases
 * so installation never breaks — runtime falls back cleanly to pure JS/Node.
 */
import { createHash } from "node:crypto";
import {
  existsSync,
  mkdirSync,
  readFileSync,
  renameSync,
  unlinkSync,
  writeFileSync,
} from "node:fs";
import { createRequire } from "node:module";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const SUPPORTED_TARGETS = new Set([
  "linux-x64",
  "linux-arm64",
  "darwin-arm64",
  "darwin-x64",
  "win32-x64",
]);

/**
 * Resolve the prebuilt `.node` asset filename for a platform/arch pair, or
 * `undefined` when no prebuilt binary is published for that target.
 * @param {string} [platform]
 * @param {string} [arch]
 * @param {boolean} [isMusl]
 * @returns {string | undefined}
 */
export function prebuiltAssetName(
  platform = process.platform,
  arch = process.arch,
  isMusl = detectLinuxMusl(platform),
) {
  if (platform === "linux" && isMusl) return undefined;
  const key = `${platform}-${arch}`;
  if (!SUPPORTED_TARGETS.has(key)) return undefined;
  return `dsh_rust_optimize.${key}.node`;
}

/**
 * Best-effort Linux musl libc detection using Node's built-in process report.
 * Prebuilt Linux binaries target GNU libc (glibc); musl hosts skip download
 * and fall back cleanly to pure JS or local `cargo` builds.
 * @param {string} [platform]
 * @returns {boolean}
 */
export function detectLinuxMusl(platform = process.platform) {
  if (platform !== "linux") return false;
  try {
    const report = process.report?.getReport?.();
    const header = typeof report === "object" && report !== null ? report.header : undefined;
    if (header && typeof header === "object" && !header.glibcVersionRuntime) {
      return true;
    }
  } catch {
    // If process.report is unavailable, assume glibc on standard Linux hosts.
  }
  return false;
}

/**
 * Parse a standard `SHA256SUMS.txt` (`<hex>  <filename>`) and return the
 * expected lowercase hex digest for `filename`, or `undefined` if absent.
 * @param {string} sumsText
 * @param {string} filename
 * @returns {string | undefined}
 */
export function parseSha256Sums(sumsText, filename) {
  for (const rawLine of sumsText.split(/\r?\n/)) {
    const line = rawLine.trim();
    if (line.length === 0 || line.startsWith("#")) continue;
    const match = /^([0-9a-fA-F]{64})\s+\*?(.+)$/.exec(line);
    if (!match) continue;
    const [, hex, entryName] = match;
    if (entryName.trim() === filename) {
      return hex.toLowerCase();
    }
  }
  return undefined;
}

/**
 * Verify that `buffer`'s SHA-256 digest matches `expectedHex`.
 * @param {Buffer} buffer
 * @param {string} expectedHex
 * @returns {boolean}
 */
export function verifySha256(buffer, expectedHex) {
  const actual = createHash("sha256").update(buffer).digest("hex");
  return actual === expectedHex.toLowerCase();
}

/**
 * Extract `<owner>/<repo>` from a GitHub repository URL.
 * @param {string | undefined} repoUrl
 * @returns {string}
 */
export function parseGithubRepo(repoUrl) {
  if (typeof repoUrl === "string") {
    const match = /github\.com[:/]([^/]+\/[^/]+?)(?:\.git)?$/i.exec(repoUrl.trim());
    if (match) return match[1];
  }
  return "NolanHo/dsh-rust-optimize";
}

function logInfo(message) {
  if (process.env.DSH_RUST_OPTIMIZE_QUIET === "1") return;
  console.log(`[dsh-rust-optimize] ${message}`);
}

/**
 * Download and verify the matching prebuilt `.node` binary into `<pkgRoot>/native/`.
 * Never throws; returns `{ status, path?, reason? }` for programmatic use and tests.
 */
export async function fetchPrebuilt(options = {}) {
  const here = dirname(fileURLToPath(import.meta.url));
  const pkgRoot = options.pkgRoot ?? resolve(here, "..");
  const env = options.env ?? process.env;
  const fetchImpl = options.fetch ?? globalThis.fetch;

  if (
    env.DSH_RUST_OPTIMIZE_SKIP_DOWNLOAD === "1" ||
    env.DSH_RUST_OPTIMIZE_DISABLE_NATIVE === "1" ||
    env.DSH_SESSION_OPTIMIZE_DISABLE_NATIVE === "1"
  ) {
    return { status: "skipped", reason: "disabled-by-env" };
  }
  if ((env.DSH_RUST_OPTIMIZE_NATIVE_PATH ?? "").trim().length > 0) {
    return { status: "skipped", reason: "explicit-native-path" };
  }

  const asset = prebuiltAssetName(options.platform, options.arch, options.isMusl);
  if (asset === undefined) {
    return {
      status: "skipped",
      reason: `unsupported-target:${options.platform ?? process.platform}-${options.arch ?? process.arch}`,
    };
  }

  const nativeDir = join(pkgRoot, "native");
  const localBuildPath = join(nativeDir, "dsh_rust_optimize_native.node");
  const destPath = join(nativeDir, asset);
  if (existsSync(destPath) || existsSync(localBuildPath)) {
    return { status: "present", path: existsSync(destPath) ? destPath : localBuildPath };
  }

  if (typeof fetchImpl !== "function") {
    return { status: "skipped", reason: "no-fetch" };
  }

  let pkg;
  try {
    pkg = JSON.parse(readFileSync(join(pkgRoot, "package.json"), "utf8"));
  } catch {
    return { status: "skipped", reason: "unreadable-package-json" };
  }

  const version = typeof pkg.version === "string" ? pkg.version.trim() : "";
  if (version.length === 0) {
    return { status: "skipped", reason: "missing-version" };
  }
  const tag = env.DSH_RUST_OPTIMIZE_RELEASE_TAG?.trim() || `v${version}`;
  const repo =
    env.DSH_RUST_OPTIMIZE_RELEASE_REPO?.trim() ||
    parseGithubRepo(typeof pkg.repository === "string" ? pkg.repository : pkg.repository?.url);
  const baseUrl = (
    env.DSH_RUST_OPTIMIZE_RELEASE_BASE_URL?.trim() ||
    `https://github.com/${repo}/releases/download/${tag}`
  ).replace(/\/+$/, "");

  const timeoutMs = Number(env.DSH_RUST_OPTIMIZE_DOWNLOAD_TIMEOUT_MS ?? 30_000) || 30_000;

  try {
    const sumsRes = await fetchImpl(`${baseUrl}/SHA256SUMS.txt`, {
      signal: AbortSignal.timeout(timeoutMs),
      redirect: "follow",
    });
    if (!sumsRes.ok) {
      logInfo(`no prebuilt release checksums at ${tag} (HTTP ${sumsRes.status}); pure-JS fallback stays active`);
      return { status: "unavailable", reason: `sums-http-${sumsRes.status}` };
    }
    const sumsText = await sumsRes.text();
    const expectedHash = parseSha256Sums(sumsText, asset);
    if (expectedHash === undefined) {
      logInfo(`no prebuilt entry for ${asset} in ${tag}; pure-JS fallback stays active`);
      return { status: "unavailable", reason: "asset-not-in-sums" };
    }

    const binRes = await fetchImpl(`${baseUrl}/${asset}`, {
      signal: AbortSignal.timeout(timeoutMs),
      redirect: "follow",
    });
    if (!binRes.ok) {
      logInfo(`failed to download ${asset} (HTTP ${binRes.status}); pure-JS fallback stays active`);
      return { status: "unavailable", reason: `asset-http-${binRes.status}` };
    }

    const bytes = Buffer.from(await binRes.arrayBuffer());
    if (!verifySha256(bytes, expectedHash)) {
      logInfo(`SHA-256 mismatch for ${asset}; discarding download and keeping pure-JS fallback`);
      return { status: "checksum-mismatch", reason: "sha256-mismatch" };
    }

    mkdirSync(nativeDir, { recursive: true });
    // Keep the `.node` suffix so `require()` dispatches to `dlopen()` during load verification.
    const tmpPath = join(nativeDir, `.${process.pid}.${asset}`);
    try {
      writeFileSync(tmpPath, bytes, { mode: 0o755 });
      if (options.verifyLoad !== false && options.platform === undefined && options.arch === undefined) {
        try {
          const req = createRequire(import.meta.url);
          const loaded = req(tmpPath);
          if (typeof loaded?.nativeContractSignature !== "function") {
            throw new Error("missing nativeContractSignature export");
          }
        } catch (loadErr) {
          unlinkSync(tmpPath);
          logInfo(
            `downloaded ${asset} failed load verification (${String(loadErr?.message ?? loadErr)}); keeping pure-JS fallback`,
          );
          return { status: "load-failed", reason: String(loadErr?.message ?? loadErr) };
        }
      }
      renameSync(tmpPath, destPath);
    } catch (writeErr) {
      try {
        if (existsSync(tmpPath)) unlinkSync(tmpPath);
      } catch {
        // Ignore temp cleanup failure.
      }
      throw writeErr;
    }

    logInfo(`installed prebuilt native addon ${asset} (${tag}, SHA-256 verified)`);
    return { status: "installed", path: destPath };
  } catch (err) {
    logInfo(
      `prebuilt download skipped (${String(err?.message ?? err)}); pure-JS fallback stays active`,
    );
    return { status: "error", reason: String(err?.message ?? err) };
  }
}

const isMain =
  process.argv[1] !== undefined && import.meta.url === pathToFileURL(resolve(process.argv[1])).href;

if (isMain) {
  await fetchPrebuilt();
}
