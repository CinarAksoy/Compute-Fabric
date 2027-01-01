import { createHash } from "node:crypto";
import * as fs from "node:fs";
import * as path from "node:path";
import { IntegrityError, ValidationError } from "./errors.js";
import { newIdempotencyKey, type Transport } from "./transport.js";
import type { SnapshotUploadResult } from "./types.js";

export const MANIFEST_VERSION = 1;
export const DEFAULT_MAX_FILES = 2000;
export const MAX_PATH_BYTES = 240;
export const MAX_SEGMENT_BYTES = 128;
export const MAX_PATH_DEPTH = 16;
export const DEFAULT_MAX_FILE_BYTES = 256 << 20;
export const DEFAULT_MAX_TOTAL_BYTES = 1 << 30;
export const DEFAULT_CHUNK_SIZE = 256 << 10;
export const MIN_CHUNK_SIZE = 32 << 10;

const WINDOWS_RESERVED = new Set([
  "CON", "PRN", "AUX", "NUL",
  "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8", "COM9",
  "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
]);

export const DEFAULT_EXCLUSION_PATTERNS: readonly string[] = [
  ".git", ".hg", ".svn",
  ".env", ".env.*",
  "*.pem", "*.key", "*.p12", "*.pfx", "*.jks", "*.secret",
  "secrets", ".aws", ".ssh", ".npmrc", ".netrc", ".pypirc",
  "id_rsa", "id_ed25519", "credentials.json",
  ".fabric", ".compute-fabric", "worker-state",
  "node_modules", "vendor", "target", "dist", "build",
  "__pycache__", ".venv", "venv", ".cache", ".idea", ".vscode",
];

export interface ManifestFileEntry {
  path: string;
  size: number;
  sha256: string;
}

export interface PreparedSnapshot {
  manifestDigest: string;
  files: ManifestFileEntry[];
  blobPaths: Map<string, string>;
  totalBytes: number;
  excluded: string[];
}

export interface PrepareSnapshotOptions {
  selectedPaths?: string[];
  excludePatterns?: string[];
  disableDefaultExclusions?: boolean;
  maxFiles?: number;
  maxFileBytes?: number;
  maxTotalBytes?: number;
}

export function validateRelativePath(rel: string): void {
  if (!rel || Buffer.byteLength(rel, "utf-8") > MAX_PATH_BYTES) {
    throw new ValidationError(`invalid workspace path length: ${rel}`);
  }
  if (rel.startsWith("/") || rel.endsWith("/") || rel.includes("\\") || rel.includes(":")) {
    throw new ValidationError(`workspace path must be canonical relative POSIX: ${rel}`);
  }
  for (let i = 0; i < rel.length; i++) {
    const c = rel.charCodeAt(i);
    const ch = rel[i]!;
    if (c < 0x20 || c === 0x7f || '<>|"?*'.includes(ch)) {
      throw new ValidationError(`workspace path contains forbidden character: ${rel}`);
    }
  }
  const segments = rel.split("/");
  if (segments.length > MAX_PATH_DEPTH) {
    throw new ValidationError(`workspace path depth exceeds limit: ${rel}`);
  }
  for (const seg of segments) {
    if (!seg || seg === "." || seg === ".." || Buffer.byteLength(seg, "utf-8") > MAX_SEGMENT_BYTES) {
      throw new ValidationError(`invalid workspace path segment: ${seg}`);
    }
    if (seg.endsWith(".") || seg.endsWith(" ")) {
      throw new ValidationError(`workspace path segment has trailing dot/space: ${seg}`);
    }
    const base = (seg.split(".")[0] ?? "").toUpperCase();
    if (WINDOWS_RESERVED.has(base)) {
      throw new ValidationError(`workspace path uses reserved Windows name: ${seg}`);
    }
  }
}

function globMatch(value: string, pattern: string): boolean {
  const escaped = pattern.replace(/[.+^${}()|[\]\\]/g, "\\$&").replace(/\*/g, ".*").replace(/\?/g, ".");
  return new RegExp(`^${escaped}$`).test(value);
}

function matchesExclusion(rel: string, patterns: readonly string[]): boolean {
  const segments = rel.split("/");
  const base = (segments[segments.length - 1] ?? "").toLowerCase();
  const lowerSegs = segments.map((s) => s.toLowerCase());
  for (const raw of patterns) {
    const pat = raw.trim();
    if (!pat) continue;
    if (pat.includes("/")) {
      const norm = pat.replace(/\/+$/, "");
      if (globMatch(rel, pat) || rel === norm || rel.startsWith(`${norm}/`)) {
        return true;
      }
      continue;
    }
    const lpat = pat.toLowerCase();
    if (globMatch(base, lpat)) return true;
    for (const seg of lowerSegs) {
      if (globMatch(seg, lpat)) return true;
    }
  }
  return false;
}

export function prepareSnapshot(rootDir: string, opts: PrepareSnapshotOptions = {}): PreparedSnapshot {
  const resolvedRoot = path.resolve(rootDir);
  let rootStat: fs.Stats;
  try {
    rootStat = fs.lstatSync(resolvedRoot);
  } catch {
    throw new ValidationError("workspace root is inaccessible");
  }
  if (rootStat.isSymbolicLink() || !rootStat.isDirectory()) {
    throw new ValidationError("workspace root must be a real directory (no symlinks)");
  }

  const maxFiles = opts.maxFiles ?? DEFAULT_MAX_FILES;
  const maxFileBytes = opts.maxFileBytes ?? DEFAULT_MAX_FILE_BYTES;
  const maxTotalBytes = opts.maxTotalBytes ?? DEFAULT_MAX_TOTAL_BYTES;
  const patterns: string[] = [];
  if (!opts.disableDefaultExclusions) {
    patterns.push(...DEFAULT_EXCLUSION_PATTERNS);
  }
  if (opts.excludePatterns) {
    patterns.push(...opts.excludePatterns);
  }

  const entries: ManifestFileEntry[] = [];
  const blobPaths = new Map<string, string>();
  const excluded: string[] = [];
  const seenFolded = new Set<string>();
  let totalBytes = 0;

  const processFile = (rel: string, fullPath: string): void => {
    validateRelativePath(rel);
    if (matchesExclusion(rel, patterns)) {
      excluded.push(rel);
      return;
    }
    const lst = fs.lstatSync(fullPath);
    if (lst.isSymbolicLink()) {
      throw new ValidationError(`symlinks are not permitted in workspace snapshots: ${rel}`);
    }
    if (!lst.isFile()) {
      throw new ValidationError(`non-regular file is not permitted in workspace snapshots: ${rel}`);
    }
    if (lst.size > maxFileBytes) {
      throw new ValidationError(`file exceeds maxFileBytes (${maxFileBytes}): ${rel}`);
    }
    const folded = rel.toLowerCase();
    if (seenFolded.has(folded)) {
      throw new ValidationError(`case-colliding path in workspace: ${rel}`);
    }
    seenFolded.add(folded);

    const data = fs.readFileSync(fullPath);
    if (data.length > maxFileBytes) {
      throw new ValidationError(`file grew beyond maxFileBytes during capture: ${rel}`);
    }
    totalBytes += data.length;
    if (totalBytes > maxTotalBytes) {
      throw new ValidationError(`workspace exceeds maxTotalBytes (${maxTotalBytes})`);
    }
    const sha256 = createHash("sha256").update(data).digest("hex");
    entries.push({ path: rel, size: data.length, sha256 });
    if (!blobPaths.has(sha256)) {
      blobPaths.set(sha256, fullPath);
    }
    if (entries.length > maxFiles) {
      throw new ValidationError(`workspace exceeds maxFiles (${maxFiles})`);
    }
  };

  if (opts.selectedPaths) {
    const unique = [...new Set(opts.selectedPaths)].sort();
    for (const rawRel of unique) {
      const rel = rawRel.replace(/\\/g, "/");
      validateRelativePath(rel);
      const fullPath = path.resolve(resolvedRoot, ...rel.split("/"));
      const relCheck = path.relative(resolvedRoot, fullPath);
      if (relCheck.startsWith("..") || path.isAbsolute(relCheck)) {
        throw new ValidationError(`selected path escapes root: ${rel}`);
      }
      processFile(rel, fullPath);
    }
  } else {
    const walkDir = (curDir: string, prefix: string): void => {
      const names = fs.readdirSync(curDir).sort();
      for (const name of names) {
        const rel = prefix ? `${prefix}/${name}` : name;
        const fullPath = path.join(curDir, name);
        const lst = fs.lstatSync(fullPath);
        if (lst.isSymbolicLink()) {
          if (matchesExclusion(rel, patterns)) {
            excluded.push(rel);
            continue;
          }
          throw new ValidationError(`symlinks are not permitted in workspace snapshots: ${rel}`);
        }
        if (lst.isDirectory()) {
          if (matchesExclusion(rel, patterns)) {
            excluded.push(rel);
            continue;
          }
          validateRelativePath(rel);
          walkDir(fullPath, rel);
        } else if (lst.isFile()) {
          processFile(rel, fullPath);
        } else {
          throw new ValidationError(`non-regular file is not permitted: ${rel}`);
        }
      }
    };
    walkDir(resolvedRoot, "");
  }

  entries.sort((a, b) => (a.path < b.path ? -1 : a.path > b.path ? 1 : 0));
  const canonical = JSON.stringify({ version: MANIFEST_VERSION, files: entries });
  const manifestDigest = createHash("sha256").update(canonical, "utf-8").digest("hex");
  excluded.sort();
  return { manifestDigest, files: entries, blobPaths, totalBytes, excluded };
}

export interface UploadSnapshotOptions extends PrepareSnapshotOptions {
  projectAlias?: string;
  idempotencyKey?: string;
  chunkSize?: number;
  traceId?: string;
  signal?: AbortSignal;
}

interface UploadSessionResponse {
  session_id: string;
  chunk_size_bytes?: number;
  reused_blob_count?: number;
  missing_blobs?: Array<{
    sha256: string;
    size: number;
    confirmed_offset?: number;
  }>;
}

export async function uploadSnapshot(
  transport: Transport,
  rootDir: string,
  opts: UploadSnapshotOptions = {},
): Promise<SnapshotUploadResult> {
  const chunkSize = Math.max(opts.chunkSize ?? DEFAULT_CHUNK_SIZE, MIN_CHUNK_SIZE);
  const prep = prepareSnapshot(rootDir, opts);
  const key = opts.idempotencyKey ?? newIdempotencyKey("snap");

  const body: Record<string, unknown> = {
    manifest_version: MANIFEST_VERSION,
    manifest_digest: prep.manifestDigest,
    files: prep.files,
  };
  if (opts.projectAlias) {
    body.project_alias = opts.projectAlias;
  }

  const sess = await transport.requestJson<UploadSessionResponse>("POST", "/v1/workspace-uploads", {
    body,
    idempotencyKey: key,
    traceId: opts.traceId,
    signal: opts.signal,
  });

  const sessionId = sess.session_id;
  const serverChunk = sess.chunk_size_bytes ?? chunkSize;
  const effChunk = serverChunk > 0 ? Math.min(chunkSize, serverChunk) : chunkSize;
  const missing = sess.missing_blobs ?? [];
  const reusedCount = sess.reused_blob_count ?? 0;

  let blobsUploaded = 0;
  let bytesTransmitted = 0;
  for (const item of missing) {
    const localPath = prep.blobPaths.get(item.sha256);
    if (!localPath) {
      throw new IntegrityError(`server requested unknown blob digest ${item.sha256}`);
    }
    let offset = item.confirmed_offset ?? 0;
    const expectedSize = item.size ?? 0;
    const fd = fs.openSync(localPath, "r");
    try {
      if (expectedSize === 0) {
        await transport.requestRaw(
          "PATCH",
          `/v1/workspace-uploads/${encodeURIComponent(sessionId)}/blobs/${encodeURIComponent(item.sha256)}`,
          {
            body: Buffer.alloc(0),
            contentType: "application/octet-stream",
            headers: { "Upload-Offset": "0" },
            traceId: opts.traceId,
            signal: opts.signal,
          },
        );
      } else {
        while (offset < expectedSize) {
          const toRead = Math.min(effChunk, expectedSize - offset);
          const buf = Buffer.alloc(toRead);
          const bytesRead = fs.readSync(fd, buf, 0, toRead, offset);
          if (bytesRead <= 0) {
            throw new IntegrityError(`file truncated while uploading blob ${item.sha256}`);
          }
          const slice = buf.subarray(0, bytesRead);
          await transport.requestRaw(
            "PATCH",
            `/v1/workspace-uploads/${encodeURIComponent(sessionId)}/blobs/${encodeURIComponent(item.sha256)}`,
            {
              body: slice,
              contentType: "application/octet-stream",
              headers: { "Upload-Offset": String(offset) },
              traceId: opts.traceId,
              signal: opts.signal,
            },
          );
          offset += bytesRead;
          bytesTransmitted += bytesRead;
        }
      }
    } finally {
      fs.closeSync(fd);
    }
    blobsUploaded += 1;
  }

  const committed = await transport.requestJson<{ snapshot_id: string }>(
    "POST",
    `/v1/workspace-uploads/${encodeURIComponent(sessionId)}/commit`,
    {
      body: { manifest_digest: prep.manifestDigest },
      traceId: opts.traceId,
      signal: opts.signal,
    },
  );

  return {
    snapshot_id: committed.snapshot_id,
    manifest_digest: prep.manifestDigest,
    file_count: prep.files.length,
    total_bytes: prep.totalBytes,
    blobs_uploaded: blobsUploaded,
    blobs_reused: reusedCount,
    bytes_transmitted: bytesTransmitted,
    excluded_count: prep.excluded.length,
  };
}
