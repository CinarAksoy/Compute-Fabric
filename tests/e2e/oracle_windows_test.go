package e2e

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/client"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"golang.org/x/sys/windows"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

// This opt-in suite uses the dedicated Step 4 Compose deployment. Its SSH
// streams are independent; closing the Worker stream never stops the server.
type oracle struct {
	t                               *testing.T
	key, host, release, https, grpc string
	client                          *client.HTTP
}

func oracleSSHHost(t *testing.T) string {
	t.Helper()
	host := strings.TrimSpace(os.Getenv("FABRIC_ORACLE_SSH_HOST"))
	if host == "" {
		t.Skip("FABRIC_ORACLE_SSH_HOST (e.g. ubuntu@<oracle-host>) is required for Oracle remote tests")
	}
	return host
}

func (o *oracle) ssh(args ...string) *exec.Cmd {
	base := []string{"-i", o.key, "-o", "BatchMode=yes", "-o", "IdentitiesOnly=yes", "-o", "StrictHostKeyChecking=yes", "-o", "ConnectTimeout=10"}
	return exec.Command("ssh", append(base, args...)...)
}

func (o *oracle) remote(input, command string) string {
	o.t.Helper()
	cmd := o.ssh(o.host, "cd ~/compute-fabric-step4 && "+command)
	cmd.Stdin = strings.NewReader(input)
	out, err := cmd.Output()
	if err != nil {
		o.t.Fatalf("dedicated deployment operation failed: %v", err)
	}
	return strings.TrimSpace(string(out))
}

func (o *oracle) tunnel(local, remote string) func() {
	o.t.Helper()
	cmd := o.ssh("-N", "-o", "ExitOnForwardFailure=yes", "-L", local+":127.0.0.1:"+remote, o.host)
	must(o.t, cmd.Start())
	stopped := false
	stop := func() {
		if !stopped {
			stopped = true
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}
	o.t.Cleanup(stop)
	poll(o.t, 12*time.Second, "SSH tunnel "+local, func() bool {
		conn, err := net.DialTimeout("tcp", local, 200*time.Millisecond)
		if err != nil {
			return false
		}
		conn.Close()
		return true
	})
	return stop
}

type oracleWorker struct {
	*harness
	o                               *oracle
	owner, token, id, workerAddress string
	stopTunnel                      func()
}

func (o *oracle) worker(t *testing.T, owner string, fixture bool) *oracleWorker {
	t.Helper()
	dir := t.TempDir()
	h := &harness{t: t, dir: dir, state: filepath.Join(dir, "state"), cliState: filepath.Join(dir, "cli"), workspace: filepath.Join(dir, "workspace"), worker: filepath.Join(o.release, "worker.exe"), fabric: filepath.Join(o.release, "fabric.exe")}
	must(t, os.Mkdir(h.workspace, 0700))
	ca := filepath.Join(o.release, "ca.pem")
	token := o.remote("", "cat secrets/"+owner+"-token")
	w := &oracleWorker{harness: h, o: o, owner: owner, token: token, workerAddress: port(t)}
	w.stopTunnel = o.tunnel(w.workerAddress, "18444")
	common := append(os.Environ(), "FABRIC_CONTROLLER_URL=https://"+o.https, "FABRIC_TRUSTED_CA="+ca)
	executable := "sum.exe"
	if fixture {
		executable = "process.exe"
	}
	w.workerEnv = append(append([]string(nil), common...), "FABRIC_GRPC_ADDRESS="+w.workerAddress, "FABRIC_WORKER_STATE="+h.state, "FABRIC_DEMO_WORKSPACE="+h.workspace, "FABRIC_SUM_EXECUTABLE="+filepath.Join(o.release, executable), "FABRIC_DEVICE_NAME="+owner)
	w.cliEnv = append(append([]string(nil), common...), "FABRIC_CLI_STATE="+h.cliState, "FABRIC_CALLER_TOKEN="+token, "FABRIC_CALLER_TOKEN_FILE=")
	t.Cleanup(func() {
		w.killWorker()
		if t.Failed() {
			data, _ := os.ReadFile(w.workerLog)
			t.Logf("Worker log:\n%s", data)
		}
		if w.id != "" {
			o.remote("", "docker compose exec -T controller /controller revoke-device "+w.id)
		}
	})
	return w
}

func (w *oracleWorker) enrollRemote(replace bool) string {
	w.t.Helper()
	var token string
	must(w.t, json.Unmarshal([]byte(w.o.remote("", "docker compose exec -T controller /controller issue-token "+w.owner)), &token))
	args := []string{"enroll"}
	if replace {
		args = append(args, "--replace")
	}
	out, err := w.command(w.worker, w.workerEnv, token, args...)
	must(w.t, err)
	w.id = out
	return out
}

func (w *oracleWorker) lookup(path string) map[string]any {
	var out map[string]any
	if w.o.client.Request(context.Background(), "GET", path, w.token, "", nil, &out) != nil {
		return nil
	}
	return out
}

func (w *oracleWorker) deviceRemote() map[string]any {
	d := w.lookup("/v1/devices")
	if d == nil {
		return nil
	}
	for _, item := range d["devices"].([]any) {
		device := item.(map[string]any)
		if device["device_id"] == w.id {
			return device
		}
	}
	return nil
}

func (w *oracleWorker) readyRemote() {
	poll(w.t, 25*time.Second, "remote device ready", func() bool {
		d := w.deviceRemote()
		return d != nil && d["fresh"] == true && d["availability"] == "READY"
	})
}

func (w *oracleWorker) jobRemote(job, state string) map[string]any {
	var d map[string]any
	poll(w.t, 50*time.Second, job+" "+state, func() bool { d = w.lookup("/v1/jobs/" + job); return d != nil && d["state"] == state })
	return d
}

func (w *oracleWorker) log() []byte { data, _ := os.ReadFile(w.workerLog); return data }

func (w *oracleWorker) reconnect() { w.stopTunnel = w.o.tunnel(w.workerAddress, "18444") }

func (w *oracleWorker) rpc() pb.WorkerServiceClient {
	_, pair, err := client.LoadIdentity(w.state, w.o.client.Roots)
	must(w.t, err)
	conn, err := grpc.NewClient(w.o.grpc, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{RootCAs: w.o.client.Roots, Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS13})))
	must(w.t, err)
	w.t.Cleanup(func() { conn.Close() })
	return pb.NewWorkerServiceClient(conn)
}

func (w *oracleWorker) stale(job string, attempt map[string]any) {
	fence, err := strconv.ParseUint(attempt["fencing_token"].(string), 10, 64)
	must(w.t, err)
	zero := int32(0)
	truncated := false
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = w.rpc().ReportResult(ctx, &pb.ReportResultRequest{Attempt: &pb.AttemptRef{JobId: job, AttemptId: attempt["attempt_id"].(string), FencingToken: fence}, Result: &pb.Result{Outcome: pb.ResultOutcome_RESULT_OUTCOME_EXITED, ExitCode: &zero, Stdout: &pb.CapturedOutput{Data: []byte("stale"), Truncated: &truncated}, Stderr: &pb.CapturedOutput{Truncated: &truncated}}})
	require(w.t, status.Code(err) == codes.FailedPrecondition, "stale result must be fenced: "+fmt.Sprint(err))
}

func TestOracleStep4(t *testing.T) {
	key, release := os.Getenv("FABRIC_STEP4_SSH_KEY"), os.Getenv("FABRIC_STEP4_RELEASE")
	if key == "" || release == "" {
		t.Skip("dedicated Oracle deployment opt-in required")
	}
	o := &oracle{t: t, key: key, release: release, host: oracleSSHHost(t), https: port(t), grpc: port(t)}
	o.tunnel(o.https, "18443")
	o.tunnel(o.grpc, "18444")
	var err error
	o.client, err = client.NewHTTP("https://"+o.https, filepath.Join(release, "ca.pem"))
	must(t, err)
	if !t.Run("RemoteSum", func(t *testing.T) {
		w := o.worker(t, "step4-sum", false)
		start := time.Now()
		id := w.enrollRemote(false)
		w.startWorker()
		w.readyRemote()
		t.Logf("enrollment to ready: %v device=%s", time.Since(start), id)
		w.stopWorker()
		w.startWorker()
		w.readyRemote()
		require(t, w.id == id, "device identity changed")
		out, err := w.command(w.fabric, w.cliEnv, "", "devices")
		must(t, err)
		require(t, strings.Contains(out, id), "remote discovery missing device")
		_, err = w.command(w.fabric, append(append([]string(nil), w.cliEnv...), "FABRIC_CALLER_TOKEN=invalid"), "", "devices")
		require(t, exitCode(err) == 3, "invalid credential accepted")
		_, err = w.command(w.fabric, append(append([]string(nil), w.cliEnv...), "FABRIC_CALLER_TOKEN="), "", "devices")
		require(t, err != nil, "missing credential accepted")
		for _, pairs := range [][]tls.Certificate{nil, {func() tls.Certificate { _, cert := pki(t, t.TempDir()); return cert }()}} {
			conn, err := grpc.NewClient(o.grpc, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{RootCAs: o.client.Roots, Certificates: pairs, MinVersion: tls.VersionTLS13})))
			must(t, err)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			_, err = pb.NewWorkerServiceClient(conn).ClaimWork(ctx, &pb.ClaimWorkRequest{})
			cancel()
			conn.Close()
			require(t, err != nil, "unauthenticated gRPC client accepted")
		}
		start = time.Now()
		out, err = w.command(w.fabric, w.cliEnv, "", "run", "sum", "1", "100")
		must(t, err)
		fields := strings.Fields(out)
		job, key := fields[len(fields)-1], fields[2]
		before := w.jobRemote(job, "SUCCEEDED")
		t.Logf("remote completion: %v job=%s attempt=%v", time.Since(start), job, before["latest_attempt"])
		out, err = w.command(w.fabric, w.cliEnv, "", "job", job)
		must(t, err)
		require(t, strings.Contains(out, "5050") && strings.Contains(out, "Exit code: 0"), "unexpected result: "+out)
		w.stopWorker()
		require(t, bytes.Count(w.log(), []byte("process launched")) == 1, "unexpected launch count")
		o.remote("", "docker compose restart controller")
		o.client.Client.CloseIdleConnections()
		after := w.jobRemote(job, "SUCCEEDED")
		a, _ := json.Marshal(before)
		b, _ := json.Marshal(after)
		require(t, bytes.Equal(a, b), "persisted result changed")
		out, err = w.command(w.fabric, w.cliEnv, "", "retry", key)
		must(t, err)
		replayFields := strings.Fields(out)
		require(t, len(replayFields) > 0 && replayFields[len(replayFields)-1] == job, "submission replay changed job: "+out)
		t.Logf("one launch, exit 0, stdout 5050, repeat lookup/replay after restart: %s", job)
	}) {
		return
	}
	for _, scenario := range []string{"LostWorkerDefault", "OwnerLocalStopOfflineBeforeExpiry", "OwnerLocalStopOfflineThroughExpiry", "RevokeDeviceDuringLease"} {
		if !t.Run(scenario, func(t *testing.T) {
			w := o.worker(t, "step4-fault", true)
			id := w.enrollRemote(false)
			w.startWorker()
			w.readyRemote()
			job := w.submit()
			w.jobRemote(job, "RUNNING")
			ids := w.processIDs(1)
			for _, pid := range ids {
				handle, err := windows.OpenProcess(windows.SYNCHRONIZE, false, pid)
				must(t, err)
				state, err := windows.WaitForSingleObject(handle, 0)
				windows.CloseHandle(handle)
				must(t, err)
				require(t, state == uint32(windows.WAIT_TIMEOUT), "fixture already exited")
			}
			poll(t, 20*time.Second, "renewal", func() bool { return bytes.Contains(w.log(), []byte("lease renewed")) })
			renewedAt := time.Now()
			var safeMS int
			for _, line := range bytes.Split(w.log(), []byte("\n")) {
				var event struct {
					Message string `json:"msg"`
					SafeMS  int    `json:"safe_ms"`
				}
				if json.Unmarshal(line, &event) == nil && event.Message == "lease renewed" {
					safeMS = event.SafeMS
				}
			}
			require(t, safeMS > 0, "missing renewal deadline")
			var err error
			attempt := w.lookup("/v1/jobs/" + job)["latest_attempt"].(map[string]any)
			t.Logf("job=%s device=%s pids=%v grant=%v local safe_ms=%d", job, id, ids, attempt, safeMS)
			start := time.Now()
			if scenario == "RevokeDeviceDuringLease" {
				o.remote("", "docker compose exec -T controller /controller revoke-device "+id)
			} else {
				w.stopTunnel()
			}
			if strings.HasPrefix(scenario, "OwnerLocalStop") {
				_, err = w.command(w.worker, w.workerEnv, "", "stop")
				must(t, err)
			}
			poll(t, 30*time.Second, "process tree exit", func() bool { return bytes.Contains(w.log(), []byte("process tree exited")) })
			w.assertExited(ids)
			t.Logf("observed process exit after trigger=%v after renewal observation=%v log=%s", time.Since(start), time.Since(renewedAt), strings.TrimSpace(string(w.log())))
			require(t, time.Since(renewedAt) < time.Duration(safeMS)*time.Millisecond, "process exceeded observed local safe deadline")
			if scenario == "OwnerLocalStopOfflineBeforeExpiry" {
				w.reconnect()
				done := make(chan error, 1)
				go func() { done <- w.work.Wait() }()
				select {
				case err := <-done:
					must(t, err)
					w.work = nil
				case <-time.After(12 * time.Second):
					t.Fatal("Worker stop timed out")
				}
				w.startWorker()
				d := w.jobRemote(job, "FAILED")
				t.Logf("confirmed result: %v", d["latest_attempt"])
				require(t, strings.Contains(fmt.Sprint(d), "LOCAL_STOP"), "missing local stop outcome")
				w.stopWorker()
			} else {
				d := w.deviceRemote()
				require(t, d != nil && d["slot_reserved"] == true, "reservation released ahead of expiry")
				result := w.jobRemote(job, "LOST")
				require(t, result["execution_attempts_used"] == float64(1), "unexpected retry")
				require(t, w.deviceRemote()["slot_reserved"] == false, "slot still reserved after LOST")
				if scenario == "RevokeDeviceDuringLease" {
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					_, err = w.rpc().ClaimWork(ctx, &pb.ClaimWorkRequest{})
					cancel()
					require(t, status.Code(err) == codes.PermissionDenied, "revoked identity accepted")
					w.stopWorker()
					require(t, w.enrollRemote(true) != id, "replacement ID unchanged")
					w.startWorker()
					w.readyRemote()
					w.stopWorker()
				} else {
					w.reconnect()
					w.stale(job, attempt)
					if scenario == "LostWorkerDefault" {
						w.stopWorker()
					} else {
						w.killWorker()
					}
				}
				t.Logf("authoritative expiry: %v; final state LOST, one execution attempt, slot released", attempt["lease_expires_at"])
			}
		}) {
			return
		}
	}
	t.Run("RealSumAfterFaults", func(t *testing.T) {
		w := o.worker(t, "step4-sum", false)
		w.enrollRemote(false)
		w.startWorker()
		w.readyRemote()
		job := w.submit()
		w.jobRemote(job, "SUCCEEDED")
		out, err := w.command(w.fabric, w.cliEnv, "", "job", job)
		must(t, err)
		require(t, strings.Contains(out, "5050"), "sum regression")
		w.stopWorker()
		t.Logf("sum regression job=%s: %s", job, out)
	})
}
