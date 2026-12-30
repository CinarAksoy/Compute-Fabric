import { createHash, randomBytes } from "node:crypto";
import * as fs from "node:fs";
import * as path from "node:path";
import { IntegrityError, NotFoundError } from "./errors.js";
import type { Transport } from "./transport.js";
import type { ArtifactRef } from "./types.js";

export const DEFAULT_DOWNLOAD_CHUNK = 256 << 10;

export interface DownloadArtifactOptions {
  chunkSize?: number;
  traceId?: string;
  signal?: AbortSignal;
}

export async function downloadArtifact(
  transport: Transport,
  jobId: string,
  artifact: string | ArtifactRef,
  destPath: string,
  opts: DownloadArtifactOptions = {},
): Promise<ArtifactRef> {
  const meta: ArtifactRef =
    typeof artifact === "string"
      ? await transport.requestJson<ArtifactRef>(
          "GET",
          `/v1/jobs/${encodeURIComponent(jobId)}/artifacts/${encodeURIComponent(artifact)}`,
          { traceId: opts.traceId, signal: opts.signal },
        )
      : artifact;

  if (meta.expired) {
    throw new NotFoundError(`artifact ${meta.artifact_id} has expired`, {
      code: "EXPIRED",
      status: 410,
    });
  }

  const chunkSize = opts.chunkSize && opts.chunkSize > 0 ? opts.chunkSize : DEFAULT_DOWNLOAD_CHUNK;
  const resolvedDest = path.resolve(destPath);
  fs.mkdirSync(path.dirname(resolvedDest), { recursive: true });
  const tmpPath = path.join(
    path.dirname(resolvedDest),
    `.fabric-art-${randomBytes(8).toString("hex")}.tmp`,
  );

  const hash = createHash("sha256");
  let written = 0;
  let fd: number | undefined;
  try {
    fd = fs.openSync(tmpPath, "wx", 0o600);
    if (meta.size > 0) {
      let offset = 0;
      const contentPath = `/v1/jobs/${encodeURIComponent(jobId)}/artifacts/${encodeURIComponent(meta.artifact_id)}/content`;
      while (offset < meta.size) {
        const end = Math.min(offset + chunkSize - 1, meta.size - 1);
        const resp = await transport.requestRaw("GET", contentPath, {
          headers: { Range: `bytes=${offset}-${end}`, Accept: "*/*" },
          traceId: opts.traceId,
          signal: opts.signal,
          maxResponseBytes: Math.max(chunkSize, meta.size) + 1024,
        });
        const hdrRaw = resp.headers["x-fabric-artifact-sha256"];
        const hdrSha = (Array.isArray(hdrRaw) ? hdrRaw[0] : hdrRaw)?.trim().toLowerCase() ?? "";
        if (hdrSha && hdrSha !== meta.sha256.toLowerCase()) {
          throw new IntegrityError("server artifact SHA-256 header disagrees with ArtifactRef");
        }
        if (resp.status === 200 && offset === 0) {
          fs.writeSync(fd, resp.body);
          hash.update(resp.body);
          written += resp.body.length;
          break;
        }
        const wantLen = end - offset + 1;
        if (resp.body.length !== wantLen) {
          throw new IntegrityError(
            `artifact range chunk length mismatch: got ${resp.body.length} want ${wantLen}`,
          );
        }
        fs.writeSync(fd, resp.body);
        hash.update(resp.body);
        written += resp.body.length;
        offset += resp.body.length;
      }
    }
    fs.fsyncSync(fd);
    fs.closeSync(fd);
    fd = undefined;

    const gotSha = hash.digest("hex");
    if (written !== meta.size || gotSha !== meta.sha256.toLowerCase()) {
      throw new IntegrityError(
        `artifact integrity mismatch: size=${written}/${meta.size} sha256=${gotSha}/${meta.sha256}`,
      );
    }
    fs.renameSync(tmpPath, resolvedDest);
    return meta;
  } catch (err) {
    if (fd !== undefined) {
      try {
        fs.closeSync(fd);
      } catch {
        // ignore
      }
    }
    try {
      if (fs.existsSync(tmpPath)) {
        fs.unlinkSync(tmpPath);
      }
    } catch {
      // ignore
    }
    throw err;
  }
}
