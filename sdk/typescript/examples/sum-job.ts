import { FabricClient, decodeOutputText } from "../dist/index.js";

async function main(): Promise<void> {
  const client = process.env.FABRIC_CONTROLLER_URL
    ? FabricClient.fromEnv()
    : FabricClient.fromProfile();
  try {
    const devices = await client.listDevices();
    console.log(`Discovered ${devices.length} device(s):`);
    for (const d of devices) {
      console.log(`  - ${d.device_id} (${d.display_name}): ${d.availability} fresh=${d.fresh}`);
    }
    const sub = await client.submitJob({
      command_id: "sum",
      arguments: ["1", "100"],
      workspace_id: "demo",
      requirements: { logical_cpu_cores: 1, memory_mib: 64, os: "ANY", architecture: "ANY" },
      timeout_seconds: 60,
      retry_policy: { max_execution_attempts: 1, retry_on_failure: false, retry_on_loss: false },
    });
    console.log(`Submitted job ${sub.job_id} (replayed=${Boolean(sub.replayed)})`);
    const job = await client.waitJob(sub.job_id, { pollIntervalMs: 500, timeoutMs: 60_000 });
    console.log(
      `Job ${job.job_id} finished: state=${job.state} stdout=${decodeOutputText(job.latest_attempt?.result?.stdout).trim()}`,
    );
  } finally {
    client.close();
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
