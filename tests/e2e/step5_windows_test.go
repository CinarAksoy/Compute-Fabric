package e2e

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/client"
)

func TestStep5LegacyClientAndWorker(t *testing.T) {
	release := os.Getenv("FABRIC_STEP4_LEGACY_RELEASE")
	if release == "" {
		t.Skip("recorded Step 4 legacy release is required")
	}
	h := newHarness(t)
	id := h.enroll(false)
	h.startWorker()
	h.ready(id)
	out, err := h.command(h.fabric, h.cliEnv, "", "run", "sum", "1", "100")
	must(t, err)
	fields := strings.Fields(out)
	key, job := fields[2], fields[len(fields)-1]
	h.waitJob(job, "SUCCEEDED")
	h.stopWorker()
	h.fabric = filepath.Join(release, "fabric.exe")
	h.worker = filepath.Join(release, "worker.exe")
	h.startWorker()
	h.ready(id)
	out, err = h.command(h.fabric, h.cliEnv, "", "retry", key)
	must(t, err)
	fields = strings.Fields(out)
	require(t, fields[len(fields)-1] == job, "legacy replay changed original job ID")
	second := h.submit()
	h.waitJob(second, "SUCCEEDED")
	out, err = h.command(h.fabric, h.cliEnv, "", "job", second)
	must(t, err)
	require(t, strings.Contains(out, "5050"), "legacy result mismatch")
	h.stopWorker()
	t.Logf("actual baseline Step 4 binaries replayed %s and ran %s on the GPU-aware Controller", job, second)
}

func TestOracleStep5CPURegression(t *testing.T) {
	key, release := os.Getenv("FABRIC_STEP5_SSH_KEY"), os.Getenv("FABRIC_STEP5_RELEASE")
	if key == "" || release == "" {
		t.Skip("dedicated Oracle deployment opt-in required")
	}
	o := &oracle{t: t, key: key, release: release, host: "ubuntu@51.170.38.26", https: port(t), grpc: port(t)}
	o.tunnel(o.https, "18443")
	o.tunnel(o.grpc, "18444")
	var err error
	o.client, err = client.NewHTTP("https://"+o.https, filepath.Join(release, "ca.pem"))
	must(t, err)
	w := o.worker(t, "step5-owner", false)
	w.workerEnv = append(w.workerEnv, "FABRIC_IDLE_ONLY=false", "FABRIC_GPU_EXECUTABLE=")
	id := w.enrollRemote(false)
	w.startWorker()
	w.readyRemote()
	start := time.Now()
	out, err := w.command(w.fabric, w.cliEnv, "", "run", "sum", "1", "100")
	must(t, err)
	fields := strings.Fields(out)
	job, keyID := fields[len(fields)-1], fields[2]
	before := w.jobRemote(job, "SUCCEEDED")
	elapsed := time.Since(start)
	out, err = w.command(w.fabric, w.cliEnv, "", "job", job)
	must(t, err)
	require(t, strings.Contains(out, "5050") && strings.Contains(out, "Exit code: 0"), "remote CPU regression result mismatch")
	w.stopWorker()
	o.remote("", "docker compose restart controller")
	o.client.Client.CloseIdleConnections()
	after := w.jobRemote(job, "SUCCEEDED")
	a, _ := json.Marshal(before)
	b, _ := json.Marshal(after)
	require(t, string(a) == string(b), "result changed after restart")
	out, err = w.command(w.fabric, w.cliEnv, "", "retry", keyID)
	must(t, err)
	fields = strings.Fields(out)
	require(t, fields[len(fields)-1] == job, "remote replay changed ID")
	t.Logf("Step 5 remote CPU regression: %s on %s, attempt %v, 5050, exit 0, completion %v; restart and replay preserved result", job, id, before["latest_attempt"], elapsed)
}

func TestOracleStep5IdleCPU(t *testing.T) {
	key, release := os.Getenv("FABRIC_STEP5_SSH_KEY"), os.Getenv("FABRIC_STEP5_RELEASE")
	if key == "" || release == "" || os.Getenv("FABRIC_STEP5_IDLE_CPU_TRIAL") != "1" {
		t.Skip("interactive idle trial opt-in required")
	}
	o := &oracle{t: t, key: key, release: release, host: "ubuntu@51.170.38.26", https: port(t), grpc: port(t)}
	o.tunnel(o.https, "18443")
	o.tunnel(o.grpc, "18444")
	var err error
	o.client, err = client.NewHTTP("https://"+o.https, filepath.Join(release, "ca.pem"))
	must(t, err)
	w := o.worker(t, "step5-owner", false)
	w.workerEnv = append(w.workerEnv, "FABRIC_IDLE_ONLY=true", "FABRIC_IDLE_THRESHOLD=1s", "FABRIC_GPU_EXECUTABLE="+filepath.Join(release, "gpu_demo.exe"))
	id := w.enrollRemote(false)
	start := time.Now()
	w.startWorker()
	// Allow interactive use to keep the Worker blocked. No input is injected.
	for time.Since(start) < 25*time.Second {
		d := w.deviceRemote()
		if d != nil && d["fresh"] == true && d["availability"] == "READY" {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	d := w.deviceRemote()
	if d == nil || d["availability"] != "READY" || d["fresh"] != true {
		w.stopWorker()
		t.Skip("interactive session did not reach a valid idle interval during the trial")
	}
	readyElapsed := time.Since(start)
	gpu := d["capabilities"].(map[string]any)["gpu"].(map[string]any)
	t.Logf("real idle-only Worker %s ready after %v, NVIDIA runtime-compatible GPU count %d", id, readyElapsed, len(gpu["devices"].([]any)))
	job := w.submit()
	w.jobRemote(job, "SUCCEEDED")
	out, err := w.command(w.fabric, w.cliEnv, "", "job", job)
	must(t, err)
	require(t, strings.Contains(out, "5050") && strings.Contains(out, "Exit code: 0"), "idle CPU result mismatch")
	w.stopWorker()
	t.Logf("Step 5 actual idle CPU remote result %s: 5050", job)
}
