package e2e

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/client"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"github.com/jackc/pgx/v5"
	"golang.org/x/sys/windows"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

const callerToken = "runtime-test-submitter"

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func require(t *testing.T, ok bool, msg string) {
	t.Helper()
	if !ok {
		t.Fatal(msg)
	}
}
func poll(t *testing.T, timeout time.Duration, description string, check func() bool) {
	t.Helper()
	until := time.Now().Add(timeout)
	for time.Now().Before(until) {
		if check() {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("timed out waiting for " + description)
}
func port(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	addr := l.Addr().String()
	must(t, l.Close())
	return addr
}
func pki(t *testing.T, dir string) (*x509.CertPool, tls.Certificate) {
	t.Helper()
	now := time.Now()
	public, key, err := ed25519.GenerateKey(rand.Reader)
	must(t, err)
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "Runtime test CA"}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(90 * 24 * time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, public, key)
	must(t, err)
	write := func(name, kind string, der []byte) {
		must(t, os.WriteFile(filepath.Join(dir, name), pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}), 0600))
	}
	write("ca.pem", "CERTIFICATE", der)
	caKey, err := x509.MarshalPKCS8PrivateKey(key)
	must(t, err)
	write("ca.key", "PRIVATE KEY", caKey)
	roots := x509.NewCertPool()
	cert, err := x509.ParseCertificate(der)
	must(t, err)
	roots.AddCert(cert)
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	must(t, err)
	leaf := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "localhost"}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(24 * time.Hour), IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err = x509.CreateCertificate(rand.Reader, leaf, ca, pub, key)
	must(t, err)
	write("server.pem", "CERTIFICATE", der)
	leafKey, err := x509.MarshalPKCS8PrivateKey(priv)
	must(t, err)
	write("server.key", "PRIVATE KEY", leafKey)
	pair, err := tls.LoadX509KeyPair(filepath.Join(dir, "server.pem"), filepath.Join(dir, "server.key"))
	must(t, err)
	return roots, pair
}

type harness struct {
	t                                            *testing.T
	dir, state, workspace, cliState, artifactDir string
	controller, worker, fabric, sum, helper      string
	controllerEnv, workerEnv, cliEnv             []string
	httpAddr, grpcAddr                           string
	roots                                        *x509.CertPool
	pair                                         tls.Certificate
	db                                           *pgx.Conn
	ctl, work                                    *exec.Cmd
	ctlLog, workerLog                            string
	http                                         *client.HTTP
	proxy                                        *httptest.Server
	drop                                         atomic.Bool
	dropPath                                     atomic.Value
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	if runtime.GOOS != "windows" {
		t.Skip("Windows process adapter required")
	}
	base := os.Getenv("FABRIC_TEST_DATABASE_URL")
	if base == "" {
		t.Skip("real PostgreSQL test database required")
	}
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, base)
	must(t, err)
	schema := fmt.Sprintf("fabric_runtime_%d", time.Now().UnixNano())
	_, err = admin.Exec(ctx, "CREATE SCHEMA "+schema)
	must(t, err)
	t.Cleanup(func() {
		_, err := admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE")
		if err != nil {
			t.Error(err)
		}
		admin.Close(ctx)
	})
	u, err := url.Parse(base)
	must(t, err)
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	db, err := pgx.Connect(ctx, u.String())
	must(t, err)
	t.Cleanup(func() { db.Close(ctx) })
	dir := t.TempDir()
	build := func(name, pkg string) string {
		path := filepath.Join(dir, name+".exe")
		cmd := exec.Command("go", "build", "-o", path, pkg)
		cmd.Dir = "../.."
		if log, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("building %s: %v %s", name, err, log)
		}
		return path
	}
	h := &harness{t: t, dir: dir, state: filepath.Join(dir, "worker-state"), workspace: filepath.Join(dir, "demo"), cliState: filepath.Join(dir, "cli-state"), artifactDir: filepath.Join(dir, "artifacts"), db: db, httpAddr: port(t), grpcAddr: port(t)}
	h.controller = build("controller", "./cmd/controller")
	h.worker = build("worker", "./cmd/worker")
	h.fabric = build("fabric", "./cmd/fabric")
	h.sum = build("sum", "./cmd/sum")
	h.helper = build("process", "./tests/helpers/process")
	must(t, os.Mkdir(h.workspace, 0700))
	must(t, os.Mkdir(h.artifactDir, 0700))
	h.roots, h.pair = pki(t, dir)
	digest := sha256.Sum256([]byte(callerToken))
	foreignDigest := sha256.Sum256([]byte("runtime-foreign-caller"))
	limitedDigest := sha256.Sum256([]byte("runtime-no-artifacts"))
	noProfilesDigest := sha256.Sum256([]byte("runtime-no-profiles"))
	hashOf := func(s string) string { sum := sha256.Sum256([]byte(s)); return hex.EncodeToString(sum[:]) }
	callers, _ := json.Marshal([]map[string]any{
		{"owner": "runtime-owner", "subject": "runtime-cli", "sha256": hex.EncodeToString(digest[:]), "scopes": []string{"jobs:submit", "jobs:read", "jobs:control", "devices:read", "workspaces:write", "workspaces:read", "artifacts:read", "profiles:run"}},
		{"owner": "runtime-owner", "subject": "foreign-cli", "sha256": hex.EncodeToString(foreignDigest[:]), "scopes": []string{"jobs:submit", "jobs:read", "jobs:control", "devices:read", "workspaces:write", "workspaces:read", "artifacts:read", "profiles:run"}},
		{"owner": "runtime-owner", "subject": "runtime-cli", "sha256": hex.EncodeToString(limitedDigest[:]), "scopes": []string{"jobs:submit", "jobs:read", "devices:read"}},
		{"owner": "runtime-owner", "subject": "runtime-cli", "sha256": hex.EncodeToString(noProfilesDigest[:]), "scopes": []string{"jobs:submit", "jobs:read", "devices:read", "workspaces:write", "workspaces:read", "artifacts:read"}},
		{"owner": "runtime-owner", "subject": "runtime-owner-human", "type": "static", "sha256": hashOf("runtime-owner-approver"), "scopes": []string{"jobs:read", "jobs:control", "devices:read", "approvals:decide", "audit:read"}},
		{"owner": "runtime-owner", "subject": "mcp-readonly", "type": "delegated", "sha256": hashOf("mcp-readonly-token"), "scopes": []string{"devices:read"}, "delegation": map[string]any{"allowed_projects": []string{"calc-demo"}, "preapproved_profiles": []string{}}},
		{"owner": "runtime-owner", "subject": "mcp-agent", "type": "delegated", "sha256": hashOf("mcp-agent-token"), "scopes": []string{"devices:read", "workspaces:write", "workspaces:read", "jobs:submit", "jobs:read", "jobs:control", "artifacts:read", "profiles:run", "approvals:request"}, "delegation": map[string]any{"allowed_projects": []string{"calc-demo"}, "preapproved_profiles": []string{"go-test"}, "max_cpu_cores": 2, "max_memory_mib": 1024, "max_timeout_seconds": 120}},
		{"owner": "runtime-owner", "subject": "mcp-approval-agent", "type": "delegated", "sha256": hashOf("mcp-approval-token"), "scopes": []string{"devices:read", "workspaces:write", "workspaces:read", "jobs:submit", "jobs:read", "jobs:control", "artifacts:read", "approvals:request"}, "delegation": map[string]any{"allowed_projects": []string{"calc-demo"}, "preapproved_profiles": []string{}, "requestable_profiles": []string{"go-test"}, "max_cpu_cores": 2, "max_memory_mib": 1024, "max_timeout_seconds": 120}},
		{"owner": "runtime-owner", "subject": "mcp-foreign-agent", "type": "delegated", "sha256": hashOf("mcp-foreign-token"), "scopes": []string{"devices:read", "workspaces:write", "workspaces:read", "jobs:submit", "jobs:read", "jobs:control", "artifacts:read", "profiles:run", "approvals:request"}, "delegation": map[string]any{"allowed_projects": []string{"calc-demo"}, "preapproved_profiles": []string{"go-test"}, "max_cpu_cores": 2, "max_memory_mib": 1024, "max_timeout_seconds": 120}},
	})
	must(t, os.WriteFile(filepath.Join(dir, "callers.json"), callers, 0600))
	h.controllerEnv = append(os.Environ(), "FABRIC_DATABASE_URL="+u.String(), "FABRIC_HTTP_ADDR="+h.httpAddr, "FABRIC_GRPC_ADDR="+h.grpcAddr, "FABRIC_TLS_CERT="+filepath.Join(dir, "server.pem"), "FABRIC_TLS_KEY="+filepath.Join(dir, "server.key"), "FABRIC_CA_CERT="+filepath.Join(dir, "ca.pem"), "FABRIC_CA_KEY="+filepath.Join(dir, "ca.key"), "FABRIC_CALLERS_FILE="+filepath.Join(dir, "callers.json"), "FABRIC_ARTIFACT_DIR="+h.artifactDir)
	h.http, err = client.NewHTTP("https://"+h.httpAddr, filepath.Join(dir, "ca.pem"))
	must(t, err)
	h.dropPath.Store("")
	h.proxy = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req, err := http.NewRequestWithContext(r.Context(), r.Method, h.http.URL+r.URL.RequestURI(), r.Body)
		if err != nil {
			w.WriteHeader(500)
			return
		}
		req.Header = r.Header.Clone()
		resp, err := h.http.Client.Do(req)
		if err != nil {
			w.WriteHeader(503)
			return
		}
		defer resp.Body.Close()
		if r.URL.Path == h.dropPath.Load().(string) && h.drop.CompareAndSwap(true, false) && (resp.StatusCode == 200 || resp.StatusCode == 201) {
			io.Copy(io.Discard, resp.Body)
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				conn.Close()
			}
			return
		}
		for k, v := range resp.Header {
			w.Header()[k] = v
		}
		w.WriteHeader(resp.StatusCode)
		io.Copy(w, resp.Body)
	}))
	h.proxy.TLS = &tls.Config{Certificates: []tls.Certificate{h.pair}, MinVersion: tls.VersionTLS13}
	h.proxy.StartTLS()
	t.Cleanup(h.proxy.Close)
	common := []string{"FABRIC_CONTROLLER_URL=" + h.proxy.URL, "FABRIC_TRUSTED_CA=" + filepath.Join(dir, "ca.pem")}
	h.workerEnv = append(append(os.Environ(), common...), "FABRIC_WORKER_STATE="+h.state, "FABRIC_DEMO_WORKSPACE="+h.workspace, "FABRIC_SUM_EXECUTABLE="+h.sum, "FABRIC_DEVICE_NAME=runtime-worker", "FABRIC_GRPC_ADDRESS="+h.grpcAddr)
	h.cliEnv = append(append(os.Environ(), common...), "FABRIC_CLI_STATE="+h.cliState, "FABRIC_CALLER_TOKEN="+callerToken, "FABRIC_CALLER_TOKEN_FILE=")
	t.Cleanup(func() {
		h.killWorker()
		h.stopController()
		if t.Failed() {
			if data, err := os.ReadFile(h.workerLog); err == nil {
				t.Logf("Worker log:\n%s", data)
			}
		}
	})
	h.startController()
	return h
}
func (h *harness) command(binary string, env []string, input string, args ...string) (string, error) {
	cmd := exec.Command(binary, args...)
	cmd.Env = env
	cmd.Stdin = strings.NewReader(input)
	data, err := cmd.CombinedOutput()
	return strings.TrimSpace(string(data)), err
}
func (h *harness) admin(input string, args ...string) string {
	h.t.Helper()
	out, err := h.command(h.controller, h.controllerEnv, input, args...)
	must(h.t, err)
	return out
}
func (h *harness) issue() string {
	var token string
	must(h.t, json.Unmarshal([]byte(h.admin("", "issue-token", "runtime-owner")), &token))
	return token
}
func (h *harness) startController() {
	h.t.Helper()
	h.ctlLog = filepath.Join(h.dir, "controller.log")
	file, err := os.OpenFile(h.ctlLog, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0600)
	must(h.t, err)
	h.ctl = exec.Command(h.controller)
	h.ctl.Env = h.controllerEnv
	h.ctl.Stderr = file
	h.ctl.Stdout = file
	must(h.t, h.ctl.Start())
	file.Close()
	poll(h.t, 15*time.Second, "Controller readiness", func() bool {
		data, _ := os.ReadFile(h.ctlLog)
		return bytes.Contains(data, []byte("Controller ready:"))
	})
}
func (h *harness) stopController() {
	if h.ctl != nil {
		h.ctl.Process.Kill()
		h.ctl.Wait()
		h.ctl = nil
	}
	h.http.Client.CloseIdleConnections()
}
func (h *harness) startWorker() {
	h.t.Helper()
	h.workerLog = filepath.Join(h.dir, fmt.Sprintf("worker-%d.log", time.Now().UnixNano()))
	file, err := os.Create(h.workerLog)
	must(h.t, err)
	h.work = exec.Command(h.worker, "start")
	h.work.Env = h.workerEnv
	h.work.Stderr = file
	h.work.Stdout = file
	must(h.t, h.work.Start())
	file.Close()
}
func (h *harness) killWorker() {
	if h.work != nil {
		h.work.Process.Kill()
		h.work.Wait()
		h.work = nil
	}
}
func (h *harness) stopWorker() {
	h.t.Helper()
	out, err := h.command(h.worker, h.workerEnv, "", "stop")
	if err != nil {
		h.t.Fatalf("owner stop: %v %s", err, out)
	}
	done := make(chan error, 1)
	go func() { done <- h.work.Wait() }()
	select {
	case err := <-done:
		must(h.t, err)
		h.work = nil
	case <-time.After(12 * time.Second):
		h.t.Fatal("Worker shutdown timed out")
	}
}
func (h *harness) get(path string) map[string]any {
	var out map[string]any
	err := h.http.Request(context.Background(), "GET", path, callerToken, "", nil, &out)
	if err != nil {
		return nil
	}
	return out
}
func (h *harness) device(id string) map[string]any {
	out := h.get("/v1/devices")
	if out == nil {
		return nil
	}
	for _, v := range out["devices"].([]any) {
		d := v.(map[string]any)
		if d["device_id"] == id {
			return d
		}
	}
	return nil
}
func (h *harness) ready(id string) {
	poll(h.t, 20*time.Second, "Worker "+id+" READY", func() bool { d := h.device(id); return d != nil && d["fresh"] == true && d["availability"] == "READY" })
}
func (h *harness) enroll(replace bool) string {
	args := []string{"enroll"}
	if replace {
		args = append(args, "--replace")
	}
	out, err := h.command(h.worker, h.workerEnv, h.issue(), args...)
	if err != nil {
		h.t.Fatalf("enroll: %v %s", err, out)
	}
	return out
}
func (h *harness) submit() string {
	h.t.Helper()
	out, err := h.command(h.fabric, h.cliEnv, "", "run", "sum", "1", "100")
	must(h.t, err)
	fields := strings.Fields(out)
	return fields[len(fields)-1]
}
func (h *harness) waitJob(job, state string) {
	h.t.Helper()
	var last map[string]any
	deadline := time.Now().Add(45 * time.Second)
	for time.Now().Before(deadline) {
		last = h.get("/v1/jobs/" + job)
		if last != nil && last["state"] == state {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	h.t.Fatalf("job %s did not reach %s; last state %v", job, state, last["state"])
}
func (h *harness) processIDs(launches int) []uint32 {
	h.t.Helper()
	var ids []uint32
	poll(h.t, 10*time.Second, "process and descendant IDs", func() bool {
		data, _ := os.ReadFile(filepath.Join(h.workspace, "pids"))
		fields := strings.Fields(string(data))
		if len(fields) < 2*launches {
			return false
		}
		ids = nil
		for _, field := range fields[2*(launches-1) : 2*launches] {
			id, err := strconv.ParseUint(field, 10, 32)
			if err != nil {
				return false
			}
			ids = append(ids, uint32(id))
		}
		return true
	})
	return ids
}
func (h *harness) assertExited(ids []uint32) {
	h.t.Helper()
	for _, id := range ids {
		proc, err := windows.OpenProcess(windows.SYNCHRONIZE, false, id)
		if err == windows.ERROR_INVALID_PARAMETER {
			continue
		}
		must(h.t, err)
		event, err := windows.WaitForSingleObject(proc, 1000)
		windows.CloseHandle(proc)
		must(h.t, err)
		require(h.t, event == windows.WAIT_OBJECT_0, fmt.Sprintf("process %d survived", id))
	}
	h.t.Logf("confirmed process IDs exited: %v", ids)
}
func TestLocalBinaryWorkflow(t *testing.T) {
	h := newHarness(t)
	badCA := t.TempDir()
	pki(t, badCA)
	wrongTrust := append(append([]string(nil), h.workerEnv...), "FABRIC_TRUSTED_CA="+filepath.Join(badCA, "ca.pem"))
	untrustedToken := h.issue()
	_, err := h.command(h.worker, wrongTrust, untrustedToken, "enroll")
	require(t, err != nil, "untrusted HTTPS Controller accepted")
	var rejected map[string]any
	must(t, json.Unmarshal([]byte(h.admin(untrustedToken, "inspect-token", "-")), &rejected))
	require(t, rejected["device_id"] == nil, "untrusted Controller consumed enrollment")
	h.admin(untrustedToken, "revoke-token", "-")
	// Lose a committed enrollment reply and recover with the administrator.
	token := h.issue()
	h.dropPath.Store("/v1/enrollments")
	h.drop.Store(true)
	_, err = h.command(h.worker, h.workerEnv, token, "enroll")
	require(t, err != nil && !h.drop.Load(), "expected committed enrollment reply loss")
	var inspected map[string]any
	must(t, json.Unmarshal([]byte(h.admin(token, "inspect-token", "-")), &inspected))
	require(t, inspected["device_id"] != nil, "lost enrollment did not commit")
	t.Log("lost enrollment reconciled by administrator")
	h.admin(token, "revoke-token", "-")
	old := h.enroll(false)
	oldID, oldCert, err := client.LoadIdentity(h.state, h.roots)
	must(t, err)
	require(t, oldID.Device == old, "saved identity mismatch")
	badConfig := append(append([]string(nil), h.workerEnv...), "FABRIC_DEMO_WORKSPACE=relative")
	invalid, err := h.command(h.worker, badConfig, "", "start")
	require(t, err != nil && strings.Contains(invalid, "absolute executable and workspace"), "invalid Worker configuration accepted")
	normalEnv := append([]string(nil), h.workerEnv...)
	h.workerEnv = append(h.workerEnv, "FABRIC_SUM_EXECUTABLE="+filepath.Join(h.dir, "missing.exe"))
	h.startWorker()
	poll(t, 10*time.Second, "blocked runner heartbeat", func() bool {
		d := h.device(old)
		return d != nil && d["fresh"] == true && d["availability"] == "BLOCKED"
	})
	h.stopWorker()
	h.workerEnv = normalEnv
	h.startWorker()
	h.ready(old)
	concurrent, err := h.command(h.worker, h.workerEnv, "", "start")
	require(t, err != nil, "second Worker unexpectedly started: "+concurrent)
	copyDir := t.TempDir()
	saved, err := os.ReadFile(filepath.Join(h.state, "identity.json"))
	must(t, err)
	must(t, os.WriteFile(filepath.Join(copyDir, "identity.json"), saved, 0600))
	copyEnv := append(append([]string(nil), h.workerEnv...), "FABRIC_WORKER_STATE="+copyDir)
	out, err := h.command(h.worker, copyEnv, "", "start")
	require(t, err != nil && strings.Contains(out, "certificate already in use"), "duplicate certificate started from another state directory")
	oldID.Device = "W999"
	badIdentity, err := json.Marshal(oldID)
	must(t, err)
	must(t, os.WriteFile(filepath.Join(copyDir, "identity.json"), badIdentity, 0600))
	out, err = h.command(h.worker, copyEnv, "", "start")
	require(t, err != nil && strings.Contains(out, "invalid or expired Worker identity"), "mismatched identity accepted")
	h.stopWorker()
	poll(t, 20*time.Second, "stale heartbeat", func() bool { d := h.device(old); return d != nil && d["fresh"] == false })
	h.startWorker()
	h.ready(old)
	h.stopWorker()
	h.admin("", "revoke-device", old)
	id := h.enroll(true)
	require(t, id != old, "replacement must have new device ID")
	conn, err := grpc.NewClient(h.grpcAddr, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{RootCAs: h.roots, Certificates: []tls.Certificate{oldCert}, MinVersion: tls.VersionTLS13})))
	must(t, err)
	defer conn.Close()
	call, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	_, err = pb.NewWorkerServiceClient(conn).ClaimWork(call, &pb.ClaimWorkRequest{})
	cancel()
	require(t, status.Code(err) == codes.PermissionDenied, "old identity should be denied")
	h.startWorker()
	h.ready(id)
	out, err = h.command(h.fabric, h.cliEnv, "", "devices")
	must(t, err)
	require(t, strings.Contains(out, id) && strings.Contains(out, "slot_reserved") && strings.Contains(out, "fresh") && strings.Contains(out, "capabilities"), "CLI device discovery missing fields")
	_, err = h.command(h.fabric, h.cliEnv, "", "run", "sum", "0", "100")
	require(t, exitCode(err) == 2, "CLI validation exit code")
	_, err = h.command(h.fabric, append(append([]string(nil), h.cliEnv...), "FABRIC_CALLER_TOKEN=wrong"), "", "devices")
	require(t, exitCode(err) == 3, "CLI unauthorized exit code")
	_, err = h.command(h.fabric, h.cliEnv, "", "job", "J999")
	require(t, exitCode(err) == 4, "CLI missing job exit code")
	h.dropPath.Store("/v1/jobs")
	h.drop.Store(true)
	out, err = h.command(h.fabric, h.cliEnv, "", "run", "sum", "1", "100")
	require(t, err != nil && !h.drop.Load(), "first submission reply should be lost")
	fields := strings.Fields(out)
	require(t, len(fields) > 2 && fields[0] == "Submission" && fields[1] == "key:", "missing durable submission key")
	key := fields[2]
	out, err = h.command(h.fabric, h.cliEnv, "", "retry", key)
	if err != nil {
		t.Fatalf("retry: %v %s", err, out)
	}
	fields = strings.Fields(out)
	job := fields[len(fields)-1]
	h.waitJob(job, "SUCCEEDED")
	var count int
	must(t, h.db.QueryRow(context.Background(), "SELECT count(*) FROM jobs").Scan(&count))
	require(t, count == 1, "submission replay created extra jobs")
	var conflict map[string]any
	err = h.http.Request(context.Background(), "POST", "/v1/jobs", callerToken, key, []byte(`{"command_id":"sum","arguments":["1","101"],"workspace_id":"demo","requirements":{"logical_cpu_cores":1,"memory_mib":64},"timeout_seconds":60}`), &conflict)
	require(t, err != nil && strings.Contains(err.Error(), "409"), "changed input did not conflict")
	out, err = h.command(h.fabric, h.cliEnv, "", "job", job)
	must(t, err)
	require(t, strings.Contains(out, "SUCCEEDED") && strings.Contains(out, "5050") && strings.Contains(out, "Exit code: 0"), "incorrect CLI result: "+out)
	before := h.get("/v1/jobs/" + job)
	h.stopWorker()
	log, _ := os.ReadFile(h.workerLog)
	require(t, bytes.Count(log, []byte("process launched")) == 1, "expected exactly one actual launch")
	require(t, !bytes.Contains(log, []byte(token)) && !bytes.Contains(log, []byte(callerToken)) && !bytes.Contains(log, []byte("PRIVATE KEY")), "credential leaked into Worker log")
	h.stopController()
	h.startController()
	after := h.get("/v1/jobs/" + job)
	a, _ := json.Marshal(before)
	b, _ := json.Marshal(after)
	require(t, bytes.Equal(a, b), "saved result changed after restart")
	t.Logf("job %s on device %s, one launch, CLI output 5050, identical result after Controller restart", job, id)
}
func exitCode(err error) int {
	if e, ok := err.(*exec.ExitError); ok {
		return e.ExitCode()
	}
	return -1
}
func TestRuntimeLeaseOutage(t *testing.T) {
	h := newHarness(t)
	h.workerEnv = append(h.workerEnv, "FABRIC_SUM_EXECUTABLE="+h.helper)
	id := h.enroll(false)
	h.startWorker()
	h.ready(id)
	job := h.submit()
	h.waitJob(job, "RUNNING")
	ids := h.processIDs(1)
	poll(t, 20*time.Second, "first successful renewal", func() bool { data, _ := os.ReadFile(h.workerLog); return bytes.Contains(data, []byte("lease renewed")) })
	h.stopController()
	h.startController()
	poll(t, 20*time.Second, "second successful renewal after Controller restart", func() bool {
		data, _ := os.ReadFile(h.workerLog)
		return bytes.Count(data, []byte("lease renewed")) >= 2
	})
	h.stopController()
	start := time.Now()
	poll(t, 28*time.Second, "local tree cleanup with Controller offline", func() bool {
		data, _ := os.ReadFile(h.workerLog)
		return bytes.Contains(data, []byte("process tree exited"))
	})
	h.assertExited(ids)
	t.Logf("Controller outage to local process cleanup: %v", time.Since(start))
	h.startController()
	h.waitJob(job, "FAILED")
	// The stopped process cannot be revived by a recovered connection.
	log, _ := os.ReadFile(h.workerLog)
	require(t, bytes.Count(log, []byte("process launched")) == 1, "stopped assignment relaunched")
	// Keep the Controller down past the authoritative lease expiry on the next job.
	h.ready(id)
	job = h.submit()
	h.waitJob(job, "RUNNING")
	ids = h.processIDs(2)
	h.stopController()
	start = time.Now()
	poll(t, 28*time.Second, "second local process cleanup", func() bool {
		data, _ := os.ReadFile(h.workerLog)
		return bytes.Count(data, []byte("process tree exited")) == 2
	})
	h.assertExited(ids)
	t.Logf("prolonged outage local cleanup: %v", time.Since(start))
	if remaining := 32*time.Second - time.Since(start); remaining > 0 {
		time.Sleep(remaining)
	}
	h.startController()
	h.waitJob(job, "LOST")
	h.ready(id)
	log, _ = os.ReadFile(h.workerLog)
	require(t, bytes.Count(log, []byte("process launched")) == 2, "expired attempt relaunched")
	h.stopWorker()
}

func TestRuntimeOwnerStopAndRevocation(t *testing.T) {
	h := newHarness(t)
	h.workerEnv = append(h.workerEnv, "FABRIC_SUM_EXECUTABLE="+h.helper)
	id := h.enroll(false)
	h.startWorker()
	h.ready(id)
	job := h.submit()
	h.waitJob(job, "RUNNING")
	ids := h.processIDs(1)
	h.stopController()
	start := time.Now()
	out, err := h.command(h.worker, h.workerEnv, "", "stop")
	if err != nil {
		t.Fatalf("owner stop: %v %s", err, out)
	}
	poll(t, 3*time.Second, "offline owner stop cleanup", func() bool {
		log, _ := os.ReadFile(h.workerLog)
		return bytes.Contains(log, []byte("process tree exited"))
	})
	h.assertExited(ids)
	t.Logf("offline owner stop to observed cleanup: %v", time.Since(start))
	done := make(chan error, 1)
	go func() { done <- h.work.Wait() }()
	select {
	case err := <-done:
		must(t, err)
		h.work = nil
	case <-time.After(12 * time.Second):
		t.Fatal("offline Worker shutdown timed out")
	}
	h.startController()
	h.startWorker()
	h.waitJob(job, "FAILED")
	h.ready(id)
	job = h.submit()
	h.waitJob(job, "RUNNING")
	ids = h.processIDs(2)
	start = time.Now()
	h.admin("", "revoke-device", id)
	poll(t, 9*time.Second, "revocation process cleanup", func() bool {
		log, _ := os.ReadFile(h.workerLog)
		return bytes.Contains(log, []byte("process tree exited"))
	})
	h.assertExited(ids)
	t.Logf("device revocation to observed cleanup: %v", time.Since(start))
	h.stopWorker()
	h.waitJob(job, "LOST")

	// Explicit retry-on-loss allows one new attempt after a real Worker crash.
	id = h.enroll(true)
	h.startWorker()
	h.ready(id)
	var submitted map[string]any
	must(t, h.http.Request(context.Background(), "POST", "/v1/jobs", callerToken, "retry-crash", []byte(`{"command_id":"sum","arguments":["1","100"],"workspace_id":"demo","requirements":{"logical_cpu_cores":1,"memory_mib":64},"timeout_seconds":60,"retry_policy":{"max_execution_attempts":2,"retry_on_failure":false,"retry_on_loss":true}}`), &submitted))
	job = submitted["job_id"].(string)
	h.waitJob(job, "RUNNING")
	ids = h.processIDs(3)
	old := h.get("/v1/jobs/" + job)["latest_attempt"].(map[string]any)
	fence, err := strconv.ParseUint(old["fencing_token"].(string), 10, 64)
	must(t, err)
	start = time.Now()
	h.killWorker()
	h.assertExited(ids)
	t.Logf("actual Worker crash to tree exit: %v", time.Since(start))
	h.startWorker()
	h.ready(id)
	var newer map[string]any
	poll(t, 40*time.Second, "new attempt after lease expiry", func() bool {
		d := h.get("/v1/jobs/" + job)
		if d == nil || d["state"] != "RUNNING" {
			return false
		}
		newer = d["latest_attempt"].(map[string]any)
		return newer["attempt_id"] != old["attempt_id"]
	})
	ids = h.processIDs(4)
	_, pair, err := client.LoadIdentity(h.state, h.roots)
	must(t, err)
	conn, err := grpc.NewClient(h.grpcAddr, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{RootCAs: h.roots, Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS13})))
	must(t, err)
	defer conn.Close()
	zero := int32(0)
	truncated := false
	call, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	_, err = pb.NewWorkerServiceClient(conn).ReportResult(call, &pb.ReportResultRequest{Attempt: &pb.AttemptRef{JobId: job, AttemptId: old["attempt_id"].(string), FencingToken: fence}, Result: &pb.Result{Outcome: pb.ResultOutcome_RESULT_OUTCOME_EXITED, ExitCode: &zero, Stdout: &pb.CapturedOutput{Data: []byte("stale"), Truncated: &truncated}, Stderr: &pb.CapturedOutput{Truncated: &truncated}}})
	cancel()
	require(t, status.Code(err) == codes.FailedPrecondition, "old attempt result should be fenced")
	actual := h.get("/v1/jobs/" + job)["latest_attempt"].(map[string]any)
	require(t, actual["attempt_id"] == newer["attempt_id"] && actual["state"] == "RUNNING", "stale result changed newer attempt")
	t.Logf("old attempt %s fenced; newer attempt %s retained", old["attempt_id"], newer["attempt_id"])
	h.stopWorker()
	h.assertExited(ids)
	h.waitJob(job, "FAILED")
}
