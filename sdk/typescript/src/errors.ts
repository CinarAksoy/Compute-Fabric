import type { ApprovalDescriptor } from "./types.js";

const BEARER_RE = /bearer\s+[A-Za-z0-9._~+/=-]+/gi;
const AUTH_RE = /authorization\s*:\s*[^\r\n,;]+/gi;
const INSPECT_SYMBOL = Symbol.for("nodejs.util.inspect.custom");

export function redactSecrets(text: string, extraSecrets: readonly string[] = []): string {
  if (!text) return "";
  let out = text.replace(BEARER_RE, "Bearer [REDACTED]").replace(AUTH_RE, "Authorization: [REDACTED]");
  for (const sec of extraSecrets) {
    if (sec && sec.length >= 6) {
      out = out.split(sec).join("[REDACTED]");
    }
  }
  return out;
}

export interface FabricErrorOptions {
  code?: string;
  status?: number;
  requestId?: string;
  traceId?: string;
  retryable?: boolean;
  retryAfterSeconds?: number;
  guidance?: string;
  approvalDescriptor?: ApprovalDescriptor;
}

export class FabricError extends Error {
  readonly code: string;
  readonly status: number | undefined;
  readonly requestId: string;
  readonly traceId: string;
  readonly retryable: boolean;
  readonly retryAfterSeconds: number | undefined;
  readonly guidance: string;
  readonly approvalDescriptor: ApprovalDescriptor | undefined;

  constructor(message: string, opts: FabricErrorOptions = {}) {
    const safeMsg = redactSecrets(message);
    super(safeMsg);
    this.name = new.target.name;
    this.code = opts.code ?? "FABRIC_ERROR";
    this.status = opts.status;
    this.requestId = opts.requestId ?? "";
    this.traceId = opts.traceId ?? "";
    this.retryable = Boolean(opts.retryable);
    this.retryAfterSeconds = opts.retryAfterSeconds;
    this.guidance = opts.guidance ?? "";
    this.approvalDescriptor = opts.approvalDescriptor;
  }

  toJSON(): Record<string, unknown> {
    return {
      name: this.name,
      code: this.code,
      status: this.status,
      requestId: this.requestId,
      traceId: this.traceId,
      retryable: this.retryable,
      retryAfterSeconds: this.retryAfterSeconds,
      guidance: this.guidance,
      message: this.message,
    };
  }

  [INSPECT_SYMBOL](): string {
    const parts: string[] = [this.name];
    if (this.status !== undefined) parts.push(`HTTP ${this.status}`);
    if (this.code) parts.push(this.code);
    const corr: string[] = [];
    if (this.requestId) corr.push(`request_id=${this.requestId}`);
    if (this.traceId) corr.push(`trace_id=${this.traceId}`);
    const suffix = corr.length > 0 ? ` (${corr.join(", ")})` : "";
    return `${parts.join(" ")}${suffix}: ${this.message}`;
  }
}

export class AuthenticationError extends FabricError {}
export class ForbiddenError extends FabricError {}
export class ApprovalRequiredError extends ForbiddenError {}
export class NotFoundError extends FabricError {}
export class StateConflictError extends FabricError {}
export class IdempotencyConflictError extends StateConflictError {}
export class ValidationError extends FabricError {}
export class ServiceUnavailableError extends FabricError {}
export class IntegrityError extends FabricError {}

const NON_RETRYABLE_STATUSES = new Set([400, 401, 403, 404, 409, 410, 413, 415, 422]);

export function errorFromResponse(
  status: number,
  body: Buffer,
  headers: Record<string, string | string[] | undefined>,
  fallbackTraceId = "",
): FabricError {
  const header = (name: string): string => {
    const v = headers[name.toLowerCase()];
    return Array.isArray(v) ? (v[0] ?? "") : (v ?? "");
  };

  let requestId = header("x-request-id");
  const traceId = header("x-fabric-trace-id") || fallbackTraceId;
  let code = `HTTP_${status}`;
  let message = "";
  let retryable = status === 503;
  let retryAfterSeconds: number | undefined;
  let guidance = "";
  let approvalDescriptor: ApprovalDescriptor | undefined;

  if (body.length > 0) {
    const text = body.toString("utf-8");
    try {
      const parsed = JSON.parse(text) as Record<string, unknown>;
      if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
        if (typeof parsed.code === "string" && parsed.code) code = parsed.code;
        if (typeof parsed.message === "string") message = parsed.message;
        if (typeof parsed.request_id === "string" && parsed.request_id) requestId = parsed.request_id;
        if (typeof parsed.retryable === "boolean") retryable = parsed.retryable;
        if (typeof parsed.retry_after_seconds === "number") retryAfterSeconds = parsed.retry_after_seconds;
        if (typeof parsed.guidance === "string") guidance = parsed.guidance;
        if (parsed.approval_descriptor && typeof parsed.approval_descriptor === "object") {
          approvalDescriptor = parsed.approval_descriptor as ApprovalDescriptor;
        }
      }
    } catch {
      // Fall back to bounded raw text.
    }
    if (!message) {
      message = text.trim().slice(0, 256);
    }
  }
  if (!message) {
    message = `Controller returned HTTP ${status}`;
  }
  if (NON_RETRYABLE_STATUSES.has(status)) {
    retryable = false;
  }

  const opts: FabricErrorOptions = {
    code,
    status,
    requestId,
    traceId,
    retryable,
    retryAfterSeconds,
    guidance,
    approvalDescriptor,
  };

  if (status === 401 || code === "UNAUTHENTICATED") return new AuthenticationError(message, opts);
  if (status === 403 && code === "APPROVAL_REQUIRED") return new ApprovalRequiredError(message, opts);
  if (status === 403 || code === "FORBIDDEN") return new ForbiddenError(message, opts);
  if (status === 404 || status === 410 || code === "NOT_FOUND" || code === "EXPIRED") {
    return new NotFoundError(message, opts);
  }
  if (status === 409 && code === "IDEMPOTENCY_CONFLICT") return new IdempotencyConflictError(message, opts);
  if (status === 409 || code === "STATE_CONFLICT" || code === "OFFSET_CONFLICT") {
    return new StateConflictError(message, opts);
  }
  if (status === 400 || status === 413 || status === 415 || code === "INVALID_ARGUMENT") {
    return new ValidationError(message, opts);
  }
  if (status === 422 || code === "INTEGRITY_ERROR") return new IntegrityError(message, opts);
  if (status === 503 || code === "UNAVAILABLE") return new ServiceUnavailableError(message, opts);
  return new FabricError(message, opts);
}
