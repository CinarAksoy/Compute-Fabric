import { createHash } from "node:crypto";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import {
  ClientConfig,
  FabricClient,
  IntegrityError,
  ValidationError,
  prepareSnapshot,
  validateRelativePath,
  type RawRequestOptions,
  type RawResponse,
  type Transport,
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

class FakeTransport implements Transport {
  jsonHandlers = new Map<string, (body: unknown) => unknown>();
  rawHandlers = new Map<string, (opts: RawRequestOptions) => RawResponse>();
  uploadedBlobs = new Map<string, Buffer>();

  close(): void {}

  async requestJson<T>(
    method: string,
    reqPath: string,
    opts?: { body?: unknown },
  ): Promise<T> {
    const fn = this.jsonHandlers.get(`${method} ${reqPath}`);
    if (!fn) throw new Error(`unexpected JSON call: ${method} ${reqPath}`);
    return fn(opts?.body) as T;
  }

  async requestRaw(method: string, reqPath: string, opts: RawRequestOptions = {}): Promise<RawResponse> {
    if (method === "PATCH" && reqPath.includes("/blobs/")) {
      const sha = reqPath.split("/").pop()!;
      const off = Number(opts.headers?.["Upload-Offset"] ?? "0");
      const prev = this.uploadedBlobs.get(sha) ?? Buffer.alloc(0);
      expect(prev.length).toBe(off);
      this.uploadedBlobs.set(sha, Buffer.concat([prev, opts.body ?? Buffer.alloc(0)]));
      return { status: 200, body: Buffer.from("{}"), headers: {} };
    }
    const fn = this.rawHandlers.get(`${method} ${reqPath}`);
    if (!fn) throw new Error(`unexpected RAW call: ${method} ${reqPath}`);
    return fn(opts);
  }
}

describe("FabricClient snapshots, artifacts, and route coverage", () => {
  let tmpDir: string;
  let caPath: string;
  let cfg: ClientConfig;

  beforeEach(() => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "fabric-ts-cli-"));
    caPath = path.join(tmpDir, "ca.pem");
    fs.writeFileSync(caPath, TEST_CA_PEM, "utf-8");
    cfg = new ClientConfig({
      controllerUrl: "https://127.0.0.1:8443",
      trustedCa: caPath,
      token: "ts-unit-token-123456",
    });
  });

  afterEach(() => {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  it("excludes secrets and matches canonical Go manifest digest", () => {
    const ws = path.join(tmpDir, "ws");
    fs.mkdirSync(path.join(ws, ".git"), { recursive: true });
    fs.mkdirSync(path.join(ws, "sub"), { recursive: true });
    fs.writeFileSync(path.join(ws, ".git", "config"), "secret");
    fs.writeFileSync(path.join(ws, ".env"), "SECRET=1");
    fs.writeFileSync(path.join(ws, "id_rsa"), "KEY");
    fs.writeFileSync(path.join(ws, "app.ts"), "export const x = 1;\n");
    fs.writeFileSync(path.join(ws, "sub", "data.json"), '{"ok":true}\n');

    const prep = prepareSnapshot(ws);
    expect(prep.files.map((f) => f.path)).toEqual(["app.ts", "sub/data.json"]);
    expect(prep.excluded).toContain(".git");
    expect(prep.excluded).toContain(".env");
    expect(prep.excluded).toContain("id_rsa");

    const expectedDigest = createHash("sha256")
      .update(JSON.stringify({ version: 1, files: prep.files }), "utf-8")
      .digest("hex");
    expect(prep.manifestDigest).toBe(expectedDigest);

    for (const bad of ["../x", "/abs", "a\\b", "CON.txt", "a:b", "bad*"]) {
      expect(() => validateRelativePath(bad)).toThrow(ValidationError);
    }
  });

  it("uploads chunked missing blobs and skips reused blobs", async () => {
    const ws = path.join(tmpDir, "up");
    fs.mkdirSync(ws);
    const big = Buffer.alloc(70_000, 0x41);
    fs.writeFileSync(path.join(ws, "big.bin"), big);
    fs.writeFileSync(path.join(ws, "small.txt"), "hello");
    const bigSha = createHash("sha256").update(big).digest("hex");

    const ft = new FakeTransport();
    ft.jsonHandlers.set("POST /v1/workspace-uploads", () => ({
      session_id: "US1",
      chunk_size_bytes: 32768,
      reused_blob_count: 1,
      missing_blobs: [{ sha256: bigSha, size: big.length, confirmed_offset: 0 }],
    }));
    ft.jsonHandlers.set("POST /v1/workspace-uploads/US1/commit", () => ({ snapshot_id: "S42" }));

    const client = new FabricClient(cfg, ft);
    const res = await client.uploadSnapshot(ws, { projectAlias: "demo", idempotencyKey: "k1" });
    expect(res.snapshot_id).toBe("S42");
    expect(res.blobs_reused).toBe(1);
    expect(res.blobs_uploaded).toBe(1);
    expect(ft.uploadedBlobs.get(bigSha)?.equals(big)).toBe(true);
  });

  it("downloads Range-chunked artifacts with SHA-256 verification and cleans corrupt temps", async () => {
    const payload = Buffer.from("0123456789".repeat(500), "utf-8");
    const goodSha = createHash("sha256").update(payload).digest("hex");

    const ft = new FakeTransport();
    ft.jsonHandlers.set("GET /v1/jobs/J1/artifacts/R1", () => ({
      artifact_id: "R1",
      job_id: "J1",
      attempt_id: "A1",
      name: "out.bin",
      media_type: "application/octet-stream",
      size: payload.length,
      sha256: goodSha,
      expired: false,
    }));
    ft.rawHandlers.set("GET /v1/jobs/J1/artifacts/R1/content", (opts) => {
      const range = (opts.headers?.Range ?? "").replace("bytes=", "");
      const [s, e] = range.split("-").map(Number);
      return {
        status: 206,
        body: payload.subarray(s!, e! + 1),
        headers: { "x-fabric-artifact-sha256": goodSha },
      };
    });

    const client = new FabricClient(cfg, ft);
    const dest = path.join(tmpDir, "out.bin");
    const meta = await client.downloadArtifact("J1", "R1", dest, { chunkSize: 1024 });
    expect(meta.artifact_id).toBe("R1");
    expect(fs.readFileSync(dest).equals(payload)).toBe(true);

    // Tampered payload must throw IntegrityError and leave no file or temp file behind.
    ft.rawHandlers.set("GET /v1/jobs/J1/artifacts/R1/content", () => ({
      status: 200,
      body: Buffer.alloc(payload.length, 0x58),
      headers: {},
    }));
    const badDest = path.join(tmpDir, "corrupt.bin");
    await expect(client.downloadArtifact("J1", "R1", badDest)).rejects.toThrow(IntegrityError);
    expect(fs.existsSync(badDest)).toBe(false);
    expect(fs.readdirSync(tmpDir).filter((f) => f.startsWith(".fabric-art-"))).toEqual([]);
  });

  it("maps approvals, services, and monitoring routes cleanly", async () => {
    const ft = new FakeTransport();
    ft.jsonHandlers.set("POST /v1/approvals/P1/decision", (b) => ({
      approval_id: "P1", owner: "o", requester_subject: "a", operation: "SUBMIT_GO_TEST",
      state: (b as { decision: string }).decision,
    }));
    ft.jsonHandlers.set("POST /v1/approvals/P1/revoke", () => ({
      approval_id: "P1", owner: "o", requester_subject: "a", operation: "SUBMIT_GO_TEST", state: "REVOKED",
    }));
    ft.jsonHandlers.set("POST /v1/services", () => ({
      service_id: "SV1", owner: "o", subject: "o", alias: "api", profile_id: "service-demo",
      profile_version: 1, profile_revision: "rev", desired_state: "RUNNING", state: "STARTING",
      cpu_cores: 1, memory_mib: 64, restart_policy: "ALWAYS",
    }));
    ft.jsonHandlers.set("POST /v1/services/SV1/stop", () => ({
      service_id: "SV1", alias: "api", desired_state: "STOPPED", state: "STOPPING",
    }));
    ft.jsonHandlers.set("GET /v1/monitoring/jobs/J1/timeline", () => ({
      job_id: "J1", owner: "o", subject: "o", command_id: "sum", state: "SUCCEEDED",
      telemetry: { runtime_ms: 42 }, attempts: [], checkpoints: [], usage: [], audit_events: [],
    }));

    const client = new FabricClient(cfg, ft);
    expect((await client.approveApproval("P1", { note: "ok" })).state).toBe("APPROVED");
    expect((await client.denyApproval("P1", { note: "no" })).state).toBe("DENIED");
    expect((await client.revokeApproval("P1")).state).toBe("REVOKED");
    expect((await client.deployService({ alias: "api", profile_id: "service-demo" })).service_id).toBe("SV1");
    expect((await client.stopService("SV1")).desired_state).toBe("STOPPED");
    expect((await client.getJobTimeline("J1")).telemetry.runtime_ms).toBe(42);
  });
});
