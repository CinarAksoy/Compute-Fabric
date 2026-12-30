import { randomBytes } from "node:crypto";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { describe, expect, it } from "vitest";
import {
  ClientConfig,
  FabricClient,
  ForbiddenError,
  IdempotencyConflictError,
  ServiceUnavailableError,
  decodeOutputText,
  type SubmitJobRequest,
} from "../src/index.js";

const LIVE = process.env.FABRIC_E2E_LIVE === "1";

describe.skipIf(!LIVE)("Live Controller E2E (TypeScript SDK)", () => {
  it("completes full pinned-CA workflow, wrong-CA rejection, snapshot/artifact, batch pause/resume, sessions, monitoring, 403, and token rotation", async () => {
    const profileDir = process.env.FABRIC_E2E_PROFILE_DIR;
    expect(profileDir).toBeTruthy();

    const cfg = ClientConfig.fromProfile(profileDir!);
    const client = new FabricClient(cfg);
    try {
      // 1. Negative TLS check: wrong CA MUST fail verification (no global TLS pollution).
      const wrongCa = process.env.FABRIC_E2E_WRONG_CA;
      if (wrongCa) {
        const badClient = new FabricClient(
          new ClientConfig({
            controllerUrl: cfg.controllerUrl,
            trustedCa: wrongCa,
            tokenFile: cfg.tokenFile,
          }),
        );
        try {
          await expect(badClient.listDevices()).rejects.toThrow(ServiceUnavailableError);
        } finally {
          badClient.close();
        }
      }

      // 2. Discover devices
      const devices = await client.listDevices();
      expect(devices.some((d) => d.availability === "READY" && d.fresh)).toBe(true);

      // 3. Submit sum + idempotency replay + 409 IdempotencyConflictError
      const sumKey = `ts-e2e-sum-${randomBytes(8).toString("hex")}`;
      const sumSpec: SubmitJobRequest = {
        command_id: "sum",
        arguments: ["1", "100"],
        workspace_id: "demo",
        requirements: { logical_cpu_cores: 1, memory_mib: 64, os: "ANY", architecture: "ANY" },
        timeout_seconds: 60,
        retry_policy: { max_execution_attempts: 1, retry_on_failure: false, retry_on_loss: false },
      };
      const sub1 = await client.submitJob(sumSpec, { idempotencyKey: sumKey });
      expect(Boolean(sub1.replayed)).toBe(false);
      const sub2 = await client.submitJob(sumSpec, { idempotencyKey: sumKey });
      expect(sub2.replayed).toBe(true);
      expect(sub2.job_id).toBe(sub1.job_id);

      await expect(
        client.submitJob({ ...sumSpec, arguments: ["1", "200"] }, { idempotencyKey: sumKey }),
      ).rejects.toThrow(IdempotencyConflictError);

      const doneSum = await client.waitJob(sub1.job_id, { pollIntervalMs: 250, timeoutMs: 30_000 });
      expect(doneSum.state).toBe("SUCCEEDED");
      expect(decodeOutputText(doneSum.latest_attempt?.result?.stdout).trim()).toBe("5050");

      // 4. Snapshot upload + inventory + SHA-256 verified artifact download
      const td = fs.mkdtempSync(path.join(os.tmpdir(), "fabric-ts-e2e-"));
      try {
        const ws = path.join(td, "ws");
        fs.mkdirSync(path.join(ws, "nested"), { recursive: true });
        fs.writeFileSync(path.join(ws, ".env"), "SECRET=excluded\n");
        fs.writeFileSync(path.join(ws, "hello.txt"), "hello typescript sdk\n");
        fs.writeFileSync(path.join(ws, "nested", "info.json"), '{"sdk":"typescript"}\n');

        const up = await client.uploadSnapshot(ws);
        expect(up.file_count).toBe(2);
        expect(up.excluded_count).toBeGreaterThanOrEqual(1);

        const invSub = await client.submitJob({
          command_id: "inventory",
          arguments: [],
          workspace_id: "demo",
          requirements: { logical_cpu_cores: 1, memory_mib: 64, os: "ANY", architecture: "ANY" },
          timeout_seconds: 60,
          retry_policy: { max_execution_attempts: 1, retry_on_failure: false, retry_on_loss: false },
          snapshot: { snapshot_id: up.snapshot_id, manifest_digest: up.manifest_digest },
        });
        const invDone = await client.waitJob(invSub.job_id, { pollIntervalMs: 250, timeoutMs: 30_000 });
        expect(invDone.state).toBe("SUCCEEDED");

        const arts = await client.listArtifacts(invSub.job_id);
        const invRef = arts.artifacts.find((a) => a.name === "inventory.json");
        expect(invRef).toBeDefined();
        const artDest = path.join(td, "inventory.json");
        await client.downloadArtifact(invSub.job_id, invRef!.artifact_id, artDest);
        const invDoc = JSON.parse(fs.readFileSync(artDest, "utf-8")) as {
          file_count: number;
          computed_manifest_digest: string;
        };
        expect(invDoc.file_count).toBe(2);
        expect(invDoc.computed_manifest_digest).toBe(up.manifest_digest);
      } finally {
        fs.rmSync(td, { recursive: true, force: true });
      }

      // 5. Batch pause -> checkpoint -> resume -> SUCCEEDED
      const batchSub = await client.submitJob({
        command_id: "batch",
        arguments: ["500000"],
        workspace_id: "demo",
        requirements: { logical_cpu_cores: 1, memory_mib: 64, os: "ANY", architecture: "ANY" },
        timeout_seconds: 120,
        retry_policy: { max_execution_attempts: 2, retry_on_failure: false, retry_on_loss: false },
        checkpoint_policy: { version: 1, format_version: 1, runtime_version: 1 },
      });
      let paused = false;
      let pauseSent = false;
      const dl = Date.now() + 30_000;
      while (Date.now() < dl) {
        const cur = await client.getJob(batchSub.job_id);
        if ((cur.state === "ASSIGNED" || cur.state === "RUNNING") && !pauseSent) {
          await client.pauseJob(batchSub.job_id);
          pauseSent = true;
        }
        if (cur.state === "PAUSED") {
          paused = true;
          expect(cur.current_checkpoint).toBeTruthy();
          await client.resumeJob(batchSub.job_id);
          break;
        }
        if (cur.state === "SUCCEEDED" || cur.state === "FAILED" || cur.state === "LOST") {
          break;
        }
        await new Promise((r) => setTimeout(r, 50));
      }
      expect(paused).toBe(true);
      const batchDone = await client.waitJob(batchSub.job_id, { pollIntervalMs: 250, timeoutMs: 60_000 });
      expect(batchDone.state).toBe("SUCCEEDED");

      // 6. Agent session create -> close & monitoring summary
      const sess = await client.createSession({ state_json: { step: "ts-e2e" } });
      expect(sess.state).toBe("ACTIVE");
      const closed = await client.closeSession(sess.session_id, { reason: "ts e2e complete" });
      expect(closed.state).toBe("CLOSED");

      const mon = await client.getMonitoringSummary({ window: "24h" });
      expect((mon.jobs.succeeded ?? 0) >= 1).toBe(true);

      // 7. ForbiddenError (403) on read-only caller attempting submitJob
      const roTokFile = process.env.FABRIC_E2E_READONLY_TOKEN_FILE;
      if (roTokFile) {
        const roClient = new FabricClient(
          new ClientConfig({
            controllerUrl: cfg.controllerUrl,
            trustedCa: cfg.trustedCa,
            tokenFile: roTokFile,
          }),
        );
        try {
          expect((await roClient.listDevices()).length).toBeGreaterThanOrEqual(1);
          await expect(roClient.submitJob(sumSpec)).rejects.toThrow(ForbiddenError);
        } finally {
          roClient.close();
        }
      }

      // 8. Live token-file rotation reload without recreating FabricClient
      const rotTok = process.env.FABRIC_E2E_ROTATED_TOKEN;
      if (rotTok && cfg.tokenFile) {
        const origTok = fs.readFileSync(cfg.tokenFile, "utf-8");
        try {
          fs.writeFileSync(cfg.tokenFile, `${rotTok.trim()}\n`, "utf-8");
          expect((await client.listDevices()).length).toBeGreaterThanOrEqual(1);
        } finally {
          fs.writeFileSync(cfg.tokenFile, origTok, "utf-8");
        }
      }
    } finally {
      client.close();
    }
  });
});
