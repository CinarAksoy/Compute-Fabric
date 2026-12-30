import { X509Certificate } from "node:crypto";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { ValidationError } from "./errors.js";

export const PROFILE_VERSION = 1;
export const PROFILE_FILE_NAME = "client.json";
export const MAX_PROFILE_BYTES = 8 * 1024;
export const MAX_CA_PEM_BYTES = 1 << 20;
export const MAX_TOKEN_FILE_BYTES = 4 * 1024;

const ALLOWED_PROFILE_FIELDS = new Set([
  "version",
  "controller_url",
  "trusted_ca",
  "token_file",
  "updated_at",
]);
const INSPECT_SYMBOL = Symbol.for("nodejs.util.inspect.custom");

export function validateControllerOrigin(endpoint: string): string {
  const raw = (endpoint ?? "").trim();
  if (!raw) {
    throw new ValidationError("controller_url must be an HTTPS origin (e.g. https://host:8443)");
  }
  let u: URL;
  try {
    u = new URL(raw);
  } catch {
    throw new ValidationError("controller_url must be an HTTPS origin (e.g. https://host:8443)");
  }
  if (
    u.protocol !== "https:" ||
    !u.hostname ||
    u.username !== "" ||
    u.password !== "" ||
    (u.pathname !== "" && u.pathname !== "/") ||
    u.search !== "" ||
    u.hash !== ""
  ) {
    throw new ValidationError("controller_url must be an HTTPS origin (e.g. https://host:8443)");
  }
  return `https://${u.host}`;
}

export function loadCABundlePEM(caPath: string): string {
  const trimmed = (caPath ?? "").trim();
  if (!trimmed || !path.isAbsolute(trimmed)) {
    throw new ValidationError("trusted_ca must be an absolute path");
  }
  let raw: Buffer;
  try {
    const fd = fs.openSync(trimmed, "r");
    try {
      const buf = Buffer.alloc(MAX_CA_PEM_BYTES + 1);
      const n = fs.readSync(fd, buf, 0, MAX_CA_PEM_BYTES + 1, 0);
      raw = buf.subarray(0, n);
    } finally {
      fs.closeSync(fd);
    }
  } catch {
    throw new ValidationError("trusted_ca file is unreadable");
  }
  if (raw.length > MAX_CA_PEM_BYTES) {
    throw new ValidationError("trusted_ca file exceeds 1 MiB");
  }
  const pem = raw.toString("utf-8");
  const matches = pem.match(/-----BEGIN CERTIFICATE-----[\s\S]+?-----END CERTIFICATE-----/g);
  if (!matches || matches.length === 0) {
    throw new ValidationError("trusted_ca file contains no PEM certificates");
  }
  for (const certPem of matches) {
    try {
      // Strictly validate X.509 certificate structure using Node's built-in crypto.
      new X509Certificate(certPem);
    } catch {
      throw new ValidationError("trusted_ca contains invalid X.509 PEM certificate");
    }
  }
  return pem;
}

export function readTokenFile(tokenPath: string): string {
  const trimmed = (tokenPath ?? "").trim();
  if (!trimmed || !path.isAbsolute(trimmed)) {
    throw new ValidationError("token_file must be an absolute path");
  }
  let raw: Buffer;
  try {
    const fd = fs.openSync(trimmed, "r");
    try {
      const buf = Buffer.alloc(MAX_TOKEN_FILE_BYTES + 1);
      const n = fs.readSync(fd, buf, 0, MAX_TOKEN_FILE_BYTES + 1, 0);
      raw = buf.subarray(0, n);
    } finally {
      fs.closeSync(fd);
    }
  } catch {
    throw new ValidationError("token_file is unreadable");
  }
  if (raw.length > MAX_TOKEN_FILE_BYTES) {
    throw new ValidationError("token_file exceeds size limit");
  }
  const token = raw.toString("utf-8").trim();
  if (!token || /[\s]/.test(token)) {
    throw new ValidationError("bearer token in token_file is empty or contains whitespace");
  }
  return token;
}

export function defaultProfileDir(): string {
  const override = (process.env.FABRIC_CLI_STATE ?? "").trim();
  if (override) return override;
  if (process.platform === "win32") {
    const base = process.env.LOCALAPPDATA || path.join(os.homedir(), "AppData", "Local");
    return path.join(base, "ComputeFabric", "cli");
  }
  if (process.platform === "darwin") {
    return path.join(os.homedir(), "Library", "Application Support", "ComputeFabric", "cli");
  }
  const xdg = (process.env.XDG_CONFIG_HOME ?? "").trim();
  const base = xdg || path.join(os.homedir(), ".config");
  return path.join(base, "ComputeFabric", "cli");
}

export interface ClientConfigOptions {
  controllerUrl: string;
  trustedCa: string;
  token?: string;
  tokenFile?: string;
  tokenProvider?: () => string;
  timeoutMs?: number;
}

export class ClientConfig {
  readonly controllerUrl: string;
  readonly trustedCa: string;
  readonly caPem: string;
  readonly tokenFile: string | undefined;
  readonly timeoutMs: number;
  readonly #staticToken: string | undefined;
  readonly #tokenProvider: (() => string) | undefined;

  constructor(opts: ClientConfigOptions) {
    this.controllerUrl = validateControllerOrigin(opts.controllerUrl);
    this.trustedCa = path.normalize(opts.trustedCa.trim());
    this.caPem = loadCABundlePEM(this.trustedCa);
    const timeoutMs = opts.timeoutMs ?? 30_000;
    if (!Number.isFinite(timeoutMs) || timeoutMs <= 0) {
      throw new ValidationError("timeoutMs must be positive");
    }
    this.timeoutMs = timeoutMs;

    if (opts.tokenProvider) {
      this.#tokenProvider = opts.tokenProvider;
    } else if (opts.tokenFile && opts.tokenFile.trim() !== "") {
      const tf = opts.tokenFile.trim();
      if (!path.isAbsolute(tf)) {
        throw new ValidationError("token_file must be an absolute path");
      }
      this.tokenFile = path.normalize(tf);
      // Fail closed eagerly at construction time if token_file is unreadable/empty.
      readTokenFile(this.tokenFile);
    } else if (opts.token !== undefined) {
      const tok = opts.token.trim();
      if (!tok || /[\s]/.test(tok)) {
        throw new ValidationError("bearer token must be non-empty without whitespace");
      }
      this.#staticToken = tok;
    } else {
      throw new ValidationError("tokenFile, token, or tokenProvider is required");
    }
  }

  /** Reloads tokenFile live on every request so rotated tokens work without recreating the client. */
  getToken(): string {
    if (this.#tokenProvider) {
      const tok = this.#tokenProvider().trim();
      if (!tok || /[\s]/.test(tok)) {
        throw new ValidationError("tokenProvider returned an invalid bearer token");
      }
      return tok;
    }
    if (this.tokenFile) {
      return readTokenFile(this.tokenFile);
    }
    return this.#staticToken ?? "";
  }

  static fromProfile(profileDir?: string, timeoutMs = 30_000): ClientConfig {
    const dir = profileDir ?? defaultProfileDir();
    const filePath = path.join(dir, PROFILE_FILE_NAME);
    let raw: Buffer;
    try {
      const fd = fs.openSync(filePath, "r");
      try {
        const buf = Buffer.alloc(MAX_PROFILE_BYTES + 1);
        const n = fs.readSync(fd, buf, 0, MAX_PROFILE_BYTES + 1, 0);
        raw = buf.subarray(0, n);
      } finally {
        fs.closeSync(fd);
      }
    } catch {
      throw new ValidationError("client.json profile not found or unreadable");
    }
    if (raw.length > MAX_PROFILE_BYTES) {
      throw new ValidationError("client.json exceeds 8 KiB size limit");
    }
    let text = raw.toString("utf-8");
    if (text.startsWith("\uFEFF")) {
      text = text.slice(1);
    }
    let parsed: unknown;
    try {
      parsed = JSON.parse(text);
    } catch {
      throw new ValidationError("client.json contains invalid JSON");
    }
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
      throw new ValidationError("client.json must be a JSON object");
    }
    const obj = parsed as Record<string, unknown>;
    for (const key of Object.keys(obj)) {
      if (!ALLOWED_PROFILE_FIELDS.has(key)) {
        throw new ValidationError(
          "client.json contains disallowed or unknown fields (only version, controller_url, trusted_ca, token_file, updated_at are permitted)",
        );
      }
    }
    if (obj.version !== PROFILE_VERSION) {
      throw new ValidationError(`unsupported client.json version (expected ${PROFILE_VERSION})`);
    }
    if (
      typeof obj.controller_url !== "string" ||
      typeof obj.trusted_ca !== "string" ||
      typeof obj.token_file !== "string"
    ) {
      throw new ValidationError("client.json requires string controller_url, trusted_ca, and token_file");
    }
    return new ClientConfig({
      controllerUrl: obj.controller_url,
      trustedCa: obj.trusted_ca,
      tokenFile: obj.token_file,
      timeoutMs,
    });
  }

  static fromEnv(timeoutMs = 30_000): ClientConfig {
    const controllerUrl = (process.env.FABRIC_CONTROLLER_URL ?? "").trim();
    const trustedCa = (process.env.FABRIC_TRUSTED_CA ?? "").trim();
    const tokenFile = (process.env.FABRIC_CALLER_TOKEN_FILE ?? "").trim();
    const token = (process.env.FABRIC_CALLER_TOKEN ?? "").trim();
    if (!controllerUrl) throw new ValidationError("FABRIC_CONTROLLER_URL is required");
    if (!trustedCa) throw new ValidationError("FABRIC_TRUSTED_CA is required");
    if (tokenFile) {
      return new ClientConfig({ controllerUrl, trustedCa, tokenFile, timeoutMs });
    }
    if (token) {
      return new ClientConfig({ controllerUrl, trustedCa, token, timeoutMs });
    }
    throw new ValidationError("FABRIC_CALLER_TOKEN_FILE or FABRIC_CALLER_TOKEN is required");
  }

  toJSON(): Record<string, unknown> {
    return {
      controllerUrl: this.controllerUrl,
      trustedCa: this.trustedCa,
      auth: this.tokenFile ? "token_file" : this.#tokenProvider ? "token_provider" : "static_token",
      timeoutMs: this.timeoutMs,
    };
  }

  [INSPECT_SYMBOL](): string {
    return `ClientConfig(${JSON.stringify(this.toJSON())})`;
  }
}
