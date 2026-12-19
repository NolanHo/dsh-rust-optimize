export function prebuiltAssetName(
  platform?: string,
  arch?: string,
  isMusl?: boolean,
): string | undefined;
export function detectLinuxMusl(platform?: string): boolean;
export function parseSha256Sums(sumsText: string, filename: string): string | undefined;
export function verifySha256(buffer: Buffer, expectedHex: string): boolean;
export function parseGithubRepo(repoUrl: string | undefined): string;

export interface FetchPrebuiltOptions {
  pkgRoot?: string;
  platform?: string;
  arch?: string;
  isMusl?: boolean;
  env?: Record<string, string | undefined>;
  fetch?: (url: string, init?: RequestInit) => Promise<Response>;
  verifyLoad?: boolean;
}

export interface FetchPrebuiltResult {
  status: string;
  path?: string;
  reason?: string;
}

export function fetchPrebuilt(options?: FetchPrebuiltOptions): Promise<FetchPrebuiltResult>;
