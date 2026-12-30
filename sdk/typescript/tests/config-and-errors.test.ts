import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import * as util from "node:util";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import {
  ApprovalRequiredError,
  AuthenticationError,
  ClientConfig,
  FabricClient,
  ForbiddenError,
  IdempotencyConflictError,
  IntegrityError,
  NotFoundError,
  ServiceUnavailableError,
  StateConflictError,
  ValidationError,
  errorFromResponse,
  validateControllerOrigin,
} from "../src/index.js";

const TEST_CA_PEM = [
  "-----BEGIN CERTIFICATE-----",
  "MIIBPDCB76ADAgECAgEBMAUGAytlcDAmMSQwIgYDVQQDExtDb21wdXRlIEZhYnJp",
  "YyBVbml0IFRlc3QgQ0EwHhcNMjUwMTAxMDAwMDAwWhcNNDAwMTAxMDAwMDAwWjAm",
  "MSQwIgYDVQQDExtDb21wdXRlIEZhYnJpYyBVbml0IFRlc3QgQ0EwKjAFBgMrZXAD",
  "IQB/ubhxrx/p/KuZ1bQXaRTQU5eFLmzlmEJdSxGbYJp7AKNCMEAwDgYDVR0PAQH/",
  "BAQDAgEGMA8GA1UdEwEB/wQFMAMBAf8wHQYDVR0OBBYEFFCHBTNHpK3zg90j1cvp",
  "uBL/kwvjMAUGAytlcANBAOe1oHh4W7bQvR54I18Orl4+/JAqsWx22V06Gd25w+U9",
  "pR9G+idXEmmH1fbbhcnx8biGz34nQrgavjNDqfRmwA0=",
  "-----END CERTIFICATE-----",
  "",
].join("\n");

describe("ClientConfig, Step 16 client.json, and error taxonomy", () => {
  let tmpDir: string;
  let caPath: string;
  let tokPath: string;

  beforeEach(() => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "fabric-ts-cfg-"));
    caPath = path.join(tmpDir, "ca.pem");
    tokPath = path.join(tmpDir, "token");
    fs.writeFileSync(caPath, TEST_CA_PEM, "utf-8");
    fs.writeFileSync(tokPath, "ts-secret-token-alpha-12345\n", "utf-8");
  });

  afterEach(() => {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  it("validates HTTPS origins and rejects insecure or malformed URLs", () => {
    expect(validateControllerOrigin("https://127.0.0.1:8443/")).toBe("https://127.0.0.1:8443");
    for (const bad of [
      "",
      "http://127.0.0.1:8443",
      "https://user:pass@127.0.0.1:8443",
      "https://127.0.0.1:8443/v1",
      "https://127.0.0.1:8443?x=1",
      "https://127.0.0.1:8443#frag",
    ]) {
      expect(() => validateControllerOrigin(bad)).toThrow(ValidationError);
    }
  });

  it("loads client.json, hot-reloads rotated token files, and never leaks tokens", () => {
    fs.writeFileSync(
      path.join(tmpDir, "client.json"),
      JSON.stringify({
        version: 1,
        controller_url: "https://127.0.0.1:8443",
        trusted_ca: caPath,
        token_file: tokPath,
        updated_at: "2026-12-31T00:00:00Z",
      }),
      "utf-8",
    );
    const cfg = ClientConfig.fromProfile(tmpDir);
    expect(cfg.getToken()).toBe("ts-secret-token-alpha-12345");

    fs.writeFileSync(tokPath, "ts-rotated-token-beta-67890\n", "utf-8");
    expect(cfg.getToken()).toBe("ts-rotated-token-beta-67890");

    const client = new FabricClient(cfg);
    try {
      for (const rendered of [
        JSON.stringify(cfg),
        util.inspect(cfg),
        JSON.stringify(client),
        util.inspect(client),
      ]) {
        expect(rendered).not.toContain("ts-rotated-token-beta-67890");
        expect(rendered).not.toContain("ts-secret-token-alpha-12345");
      }
    } finally {
      client.close();
    }
  });

  it("rejects unknown/secret fields, invalid versions, relative paths, and oversized client.json", () => {
    const badDocs = [
      { version: 1, controller_url: "https://127.0.0.1:8443", trusted_ca: caPath, token_file: tokPath, token: "leaked" },
      { version: 2, controller_url: "https://127.0.0.1:8443", trusted_ca: caPath, token_file: tokPath },
      { version: 1, controller_url: "http://127.0.0.1:8443", trusted_ca: caPath, token_file: tokPath },
      { version: 1, controller_url: "https://127.0.0.1:8443", trusted_ca: "ca.pem", token_file: tokPath },
      { version: 1, controller_url: "https://127.0.0.1:8443", trusted_ca: caPath, token_file: "token" },
    ];
    for (const doc of badDocs) {
      fs.writeFileSync(path.join(tmpDir, "client.json"), JSON.stringify(doc), "utf-8");
      expect(() => ClientConfig.fromProfile(tmpDir)).toThrow(ValidationError);
    }
    fs.writeFileSync(path.join(tmpDir, "client.json"), " ".repeat(9000), "utf-8");
    expect(() => ClientConfig.fromProfile(tmpDir)).toThrow(ValidationError);
  });

  it("maps Controller HTTP errors to typed subclasses and redacts bearer tokens", () => {
    const cases: Array<[number, Record<string, unknown>, new (...args: never[]) => Error, boolean]> = [
      [401, { code: "UNAUTHENTICATED", message: "bad Bearer secret777" }, AuthenticationError, false],
      [403, { code: "FORBIDDEN", message: "missing scope" }, ForbiddenError, false],
      [403, { code: "APPROVAL_REQUIRED", message: "need human", approval_descriptor: { operation: "SUBMIT_GO_TEST" } }, ApprovalRequiredError, false],
      [404, { code: "NOT_FOUND", message: "missing" }, NotFoundError, false],
      [409, { code: "STATE_CONFLICT", message: "closed" }, StateConflictError, false],
      [409, { code: "IDEMPOTENCY_CONFLICT", message: "mismatch" }, IdempotencyConflictError, false],
      [400, { code: "INVALID_ARGUMENT", message: "bad" }, ValidationError, false],
      [422, { code: "INTEGRITY_ERROR", message: "digest" }, IntegrityError, false],
      [503, { code: "UNAVAILABLE", message: "retry later", retryable: true, retry_after_seconds: 1 }, ServiceUnavailableError, true],
    ];
    for (const [status, payload, Ctor, retryable] of cases) {
      const err = errorFromResponse(
        status,
        Buffer.from(JSON.stringify(payload), "utf-8"),
        { "x-request-id": "req-9", "x-fabric-trace-id": "tr_0123456789abcdef" },
      );
      expect(err).toBeInstanceOf(Ctor);
      expect(err.status).toBe(status);
      expect(err.requestId).toBe("req-9");
      expect(err.traceId).toBe("tr_0123456789abcdef");
      expect(err.retryable).toBe(retryable);
      expect(err.message).not.toContain("secret777");
      expect(JSON.stringify(err)).not.toContain("secret777");
      expect(util.inspect(err)).not.toContain("secret777");
    }
  });
});
