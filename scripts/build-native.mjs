#!/usr/bin/env node
/**
 * Cross-platform builder for the `dsh-rust-optimize-native` N-API addon.
 *
 * Compiles the Rust cdylib in release mode and copies the resulting shared
 * library to `native/dsh_rust_optimize_native.node`. Respects `CARGO_TARGET_DIR`
 * and optional `--target <triple>` / `--debug` arguments.
 */
import { execFileSync } from "node:child_process";
import { copyFileSync, existsSync } from "node:fs";
import { dirname, isAbsolute, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const pkgRoot = resolve(here, "..");
const nativeDir = join(pkgRoot, "native");

const args = process.argv.slice(2);
const debugMode = args.includes("--debug");
const targetFlagIdx = args.indexOf("--target");
const targetTriple =
  targetFlagIdx >= 0 && typeof args[targetFlagIdx + 1] === "string"
    ? args[targetFlagIdx + 1]
    : undefined;
const outFlagIdx = args.indexOf("--out");
const explicitOut =
  outFlagIdx >= 0 && typeof args[outFlagIdx + 1] === "string"
    ? args[outFlagIdx + 1]
    : undefined;

const cargoArgs = ["build"];
if (!debugMode) cargoArgs.push("--release");
if (targetTriple !== undefined) cargoArgs.push("--target", targetTriple);

execFileSync("cargo", cargoArgs, {
  cwd: nativeDir,
  stdio: "inherit",
});

const envTargetDir = process.env.CARGO_TARGET_DIR;
const targetBase =
  envTargetDir !== undefined && envTargetDir.length > 0
    ? isAbsolute(envTargetDir)
      ? envTargetDir
      : resolve(nativeDir, envTargetDir)
    : join(nativeDir, "target");

const profileDir = debugMode ? "debug" : "release";
const artifactDir =
  targetTriple !== undefined
    ? join(targetBase, targetTriple, profileDir)
    : join(targetBase, profileDir);

function libFilenameForPlatform(platform, triple) {
  if (triple !== undefined) {
    if (triple.includes("windows")) return "dsh_rust_optimize_native.dll";
    if (triple.includes("apple-darwin")) return "libdsh_rust_optimize_native.dylib";
    return "libdsh_rust_optimize_native.so";
  }
  if (platform === "win32") return "dsh_rust_optimize_native.dll";
  if (platform === "darwin") return "libdsh_rust_optimize_native.dylib";
  return "libdsh_rust_optimize_native.so";
}

const srcName = libFilenameForPlatform(process.platform, targetTriple);
const srcPath = join(artifactDir, srcName);
if (!existsSync(srcPath)) {
  throw new Error(`Expected compiled native library at ${srcPath}, but file was not found`);
}

const dstPath =
  explicitOut !== undefined
    ? isAbsolute(explicitOut)
      ? explicitOut
      : resolve(pkgRoot, explicitOut)
    : join(nativeDir, "dsh_rust_optimize_native.node");
copyFileSync(srcPath, dstPath);
console.log(`Built native addon: ${dstPath}`);
