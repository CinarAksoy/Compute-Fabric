import { randomBytes } from "node:crypto";
import * as https from "node:https";
import { ClientConfig } from "./config.js";
import {
  FabricError,
  ServiceUnavailableError,
  errorFromResponse,
  redactSecrets,
} from "./errors.js";

export const MAX_JSON_RESPONSE_BYTES = 16 << 20;

export function newTraceId(): string {
  return `tr_${randomBytes(8).toString("hex")}`;
}

export function newIdempotencyKey(prefix = "ts"): string {
  return `${prefix}-${randomBytes(12).toString("hex")}`;
}

export interface RawRequestOptions {
  body?: Buffer;
  contentType?: string;
  idempotencyKey?: string;
  traceId?: string;
  headers?: Record<string, string>;
  timeoutMs?: number;
  signal?: AbortSignal;
  maxResponseBytes?: number;
}

export interface RawResponse {
  status: number;
  body: Buffer;
  headers: Record<string, string | string[] | undefined>;
}

export interface Transport {
  requestRaw(method: string, path: string, opts?: RawRequestOptions): Promise<RawResponse>;
  requestJson<T>(
    method: string,
    path: string,
    opts?: {
      body?: unknown;
      idempotencyKey?: string;
      traceId?: string;
      headers?: Record<string, string>;
      timeoutMs?: number;
      signal?: AbortSignal;
    },
  ): Promise<T>;
  close(): void;
}

/**
 * Zero-dependency Node 24 node:https transport with per-client pinned CA
 * (rejectUnauthorized: true strictly enforced; never mutates global TLS env).
 */
export class HttpsTransport implements Transport {
  readonly #config: ClientConfig;
  readonly #origin: URL;
  readonly #agent: https.Agent;

  constructor(config: ClientConfig) {
    this.#config = config;
    this.#origin = new URL(config.controllerUrl);
    this.#agent = new https.Agent({
      ca: config.caPem,
      rejectUnauthorized: true,
      minVersion: "TLSv1.2",
      keepAlive: true,
    });
  }

  close(): void {
    this.#agent.destroy();
  }

  async requestRaw(method: string, reqPath: string, opts: RawRequestOptions = {}): Promise<RawResponse> {
    const token = this.#config.getToken();
    const traceId = opts.traceId ?? newTraceId();
    const maxBytes = opts.maxResponseBytes ?? MAX_JSON_RESPONSE_BYTES;
    const timeoutMs = opts.timeoutMs ?? this.#config.timeoutMs;

    const headers: Record<string, string> = {
      Authorization: `Bearer ${token}`,
      "X-Fabric-Trace-Id": traceId,
      Accept: "application/json",
      "User-Agent": "compute-fabric-ts/0.6.0",
    };
    if (opts.idempotencyKey) {
      headers["Idempotency-Key"] = opts.idempotencyKey;
    }
    if (opts.body !== undefined) {
      headers["Content-Type"] = opts.contentType ?? "application/json";
      headers["Content-Length"] = String(opts.body.length);
    }
    if (opts.headers) {
      for (const [k, v] of Object.entries(opts.headers)) {
        if (k.toLowerCase() === "authorization") continue;
        headers[k] = v;
      }
    }

    const timeoutSignal = AbortSignal.timeout(timeoutMs);
    const signal = opts.signal ? AbortSignal.any([opts.signal, timeoutSignal]) : timeoutSignal;

    return new Promise<RawResponse>((resolve, reject) => {
      const req = https.request(
        {
          protocol: "https:",
          hostname: this.#origin.hostname,
          port: this.#origin.port ? Number(this.#origin.port) : 443,
          path: reqPath,
          method,
          headers,
          agent: this.#agent,
          signal,
        },
        (res) => {
          const chunks: Buffer[] = [];
          let total = 0;
          let exceeded = false;
          res.on("data", (chunk: Buffer) => {
            total += chunk.length;
            if (total > maxBytes) {
              exceeded = true;
              res.destroy();
              return;
            }
            chunks.push(chunk);
          });
          res.on("error", (err) => {
            if (exceeded) return;
            reject(
              new ServiceUnavailableError(
                redactSecrets(`Controller stream error: ${err.message}`, [token]),
                { code: "UNAVAILABLE", traceId, retryable: true },
              ),
            );
          });
          res.on("end", () => {
            if (exceeded) {
              reject(
                new FabricError(`Controller response exceeded ${maxBytes} bytes`, {
                  code: "RESPONSE_TOO_LARGE",
                  status: res.statusCode,
                  traceId,
                }),
              );
              return;
            }
            const status = res.statusCode ?? 0;
            const body = Buffer.concat(chunks);
            const respHeaders = res.headers as Record<string, string | string[] | undefined>;
            if (status < 200 || status >= 300) {
              reject(errorFromResponse(status, body, respHeaders, traceId));
              return;
            }
            resolve({ status, body, headers: respHeaders });
          });
        },
      );

      req.on("error", (err: NodeJS.ErrnoException) => {
        const isTls =
          typeof err.code === "string" &&
          (err.code.includes("CERT") || err.code.includes("TLS") || err.code.includes("SSL") || err.code === "UNABLE_TO_VERIFY_LEAF_SIGNATURE" || err.code === "DEPTH_ZERO_SELF_SIGNED_CERT" || err.code === "SELF_SIGNED_CERT_IN_CHAIN");
        reject(
          new ServiceUnavailableError(
            redactSecrets(
              isTls ? `TLS verification failed: ${err.message}` : `Controller connection failed: ${err.message}`,
              [token],
            ),
            { code: isTls ? "TLS_ERROR" : "UNAVAILABLE", traceId, retryable: !isTls },
          ),
        );
      });

      if (opts.body !== undefined) {
        req.write(opts.body);
      }
      req.end();
    });
  }

  async requestJson<T>(
    method: string,
    reqPath: string,
    opts: {
      body?: unknown;
      idempotencyKey?: string;
      traceId?: string;
      headers?: Record<string, string>;
      timeoutMs?: number;
      signal?: AbortSignal;
    } = {},
  ): Promise<T> {
    const bodyBuf = opts.body !== undefined ? Buffer.from(JSON.stringify(opts.body), "utf-8") : undefined;
    const resp = await this.requestRaw(method, reqPath, {
      body: bodyBuf,
      contentType: bodyBuf !== undefined ? "application/json" : undefined,
      idempotencyKey: opts.idempotencyKey,
      traceId: opts.traceId,
      headers: opts.headers,
      timeoutMs: opts.timeoutMs,
      signal: opts.signal,
    });
    if (resp.body.length === 0) {
      return undefined as T;
    }
    try {
      return JSON.parse(resp.body.toString("utf-8")) as T;
    } catch {
      const reqId = Array.isArray(resp.headers["x-request-id"])
        ? resp.headers["x-request-id"][0]
        : resp.headers["x-request-id"];
      throw new FabricError("Controller returned invalid JSON", {
        code: "INVALID_RESPONSE",
        status: resp.status,
        requestId: reqId ?? "",
        traceId: opts.traceId ?? "",
      });
    }
  }
}
