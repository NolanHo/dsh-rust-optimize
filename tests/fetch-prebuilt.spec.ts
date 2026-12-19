import { createHash } from "node:crypto";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import {
  fetchPrebuilt,
  parseGithubRepo,
  parseSha256Sums,
  prebuiltAssetName,
  verifySha256,
} from "../scripts/fetch-prebuilt.mjs";

const tempDirs: string[] = [];

function makeTempPkg(version = "0.2.0"): string {
  const dir = mkdtempSync(join(tmpdir(), "dsh-ropt-prebuilt-"));
  tempDirs.push(dir);
  writeFileSync(
    join(dir, "package.json"),
    JSON.stringify({
      name: "dsh-rust-optimize",
      version,
      repository: { type: "git", url: "https://github.com/NolanHo/dsh-rust-optimize.git" },
    }),
  );
  return dir;
}

afterEach(() => {
  for (const dir of tempDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
});

describe("fetch-prebuilt", () => {
  it("maps the five supported platform/arch pairs and skips musl or unknown targets", () => {
    expect(prebuiltAssetName("linux", "x64", false)).toBe("dsh_rust_optimize.linux-x64.node");
    expect(prebuiltAssetName("linux", "arm64", false)).toBe("dsh_rust_optimize.linux-arm64.node");
    expect(prebuiltAssetName("darwin", "arm64", false)).toBe("dsh_rust_optimize.darwin-arm64.node");
    expect(prebuiltAssetName("darwin", "x64", false)).toBe("dsh_rust_optimize.darwin-x64.node");
    expect(prebuiltAssetName("win32", "x64", false)).toBe("dsh_rust_optimize.win32-x64.node");
    expect(prebuiltAssetName("linux", "x64", true)).toBeUndefined();
    expect(prebuiltAssetName("freebsd", "x64", false)).toBeUndefined();
  });

  it("parses SHA256SUMS.txt entries and repository slugs", () => {
    const hash = "a".repeat(64);
    const sums = `${hash}  dsh_rust_optimize.linux-x64.node\n${"b".repeat(64)} *dsh_rust_optimize.win32-x64.node\n`;
    expect(parseSha256Sums(sums, "dsh_rust_optimize.linux-x64.node")).toBe(hash);
    expect(parseSha256Sums(sums, "dsh_rust_optimize.win32-x64.node")).toBe("b".repeat(64));
    expect(parseSha256Sums(sums, "dsh_rust_optimize.darwin-arm64.node")).toBeUndefined();
    expect(parseGithubRepo("https://github.com/omdsh-dev/dsh-rust-optimize.git")).toBe(
      "omdsh-dev/dsh-rust-optimize",
    );
    expect(verifySha256(Buffer.from("hello"), createHash("sha256").update("hello").digest("hex"))).toBe(
      true,
    );
  });

  it("downloads, verifies SHA-256, and writes the platform asset atomically", async () => {
    const pkgRoot = makeTempPkg("0.2.0");
    const payload = Buffer.from("fake-prebuilt-addon-bytes");
    const digest = createHash("sha256").update(payload).digest("hex");
    const requestedUrls: string[] = [];

    const mockFetch = async (url: string) => {
      requestedUrls.push(url);
      if (url.endsWith("/SHA256SUMS.txt")) {
        return new Response(`${digest}  dsh_rust_optimize.linux-arm64.node\n`, { status: 200 });
      }
      if (url.endsWith("/dsh_rust_optimize.linux-arm64.node")) {
        return new Response(payload, { status: 200 });
      }
      return new Response("not found", { status: 404 });
    };

    const result = await fetchPrebuilt({
      pkgRoot,
      platform: "linux",
      arch: "arm64",
      isMusl: false,
      env: { DSH_RUST_OPTIMIZE_QUIET: "1" },
      fetch: mockFetch,
      verifyLoad: false,
    });

    expect(result.status).toBe("installed");
    const dest = join(pkgRoot, "native", "dsh_rust_optimize.linux-arm64.node");
    expect(existsSync(dest)).toBe(true);
    expect(readFileSync(dest)).toEqual(payload);
    expect(requestedUrls).toEqual([
      "https://github.com/NolanHo/dsh-rust-optimize/releases/download/v0.2.0/SHA256SUMS.txt",
      "https://github.com/NolanHo/dsh-rust-optimize/releases/download/v0.2.0/dsh_rust_optimize.linux-arm64.node",
    ]);
  });

  it("rejects SHA-256 mismatch without writing any binary", async () => {
    const pkgRoot = makeTempPkg("0.2.0");
    const mockFetch = async (url: string) => {
      if (url.endsWith("/SHA256SUMS.txt")) {
        return new Response(`${"0".repeat(64)}  dsh_rust_optimize.darwin-arm64.node\n`, {
          status: 200,
        });
      }
      return new Response(Buffer.from("tampered"), { status: 200 });
    };

    const result = await fetchPrebuilt({
      pkgRoot,
      platform: "darwin",
      arch: "arm64",
      isMusl: false,
      env: { DSH_RUST_OPTIMIZE_QUIET: "1" },
      fetch: mockFetch,
      verifyLoad: false,
    });

    expect(result.status).toBe("checksum-mismatch");
    expect(existsSync(join(pkgRoot, "native", "dsh_rust_optimize.darwin-arm64.node"))).toBe(false);
  });

  it("skips cleanly when disabled by env or when release is unavailable", async () => {
    const pkgRoot = makeTempPkg("0.2.0");
    const skipped = await fetchPrebuilt({
      pkgRoot,
      platform: "linux",
      arch: "x64",
      isMusl: false,
      env: { DSH_RUST_OPTIMIZE_SKIP_DOWNLOAD: "1" },
    });
    expect(skipped).toEqual({ status: "skipped", reason: "disabled-by-env" });

    const missing = await fetchPrebuilt({
      pkgRoot,
      platform: "linux",
      arch: "x64",
      isMusl: false,
      env: { DSH_RUST_OPTIMIZE_QUIET: "1" },
      fetch: async () => new Response("not found", { status: 404 }),
    });
    expect(missing).toEqual({ status: "unavailable", reason: "sums-http-404" });

    mkdirSync(join(pkgRoot, "native"), { recursive: true });
    writeFileSync(join(pkgRoot, "native", "dsh_rust_optimize_native.node"), "local");
    const present = await fetchPrebuilt({
      pkgRoot,
      platform: "linux",
      arch: "x64",
      isMusl: false,
      env: {},
    });
    expect(present.status).toBe("present");
  });
});
