package integration

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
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
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/store"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const sum = `{"command_id":"sum","arguments":["1","100"],"workspace_id":"demo","requirements":{"logical_cpu_cores":1,"memory_mib":64},"timeout_seconds":60}`
const token = "test-submitter"

var buildOnce sync.Once
var binary, buildDir string
var buildErr error

func TestMain(m *testing.M) {
	code := m.Run()
	if buildDir != "" {
		_ = os.RemoveAll(buildDir)
	}
	os.Exit(code)
}
func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func equal(t testing.TB, got, want any) {
	t.Helper()
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("got %v; want %v", got, want)
	}
}

type harness struct {
	t                  *testing.T
	dsn                string
	dir                string
	artifactDir        string
	db                 *pgx.Conn
	env                []string
	cmd                *exec.Cmd
	httpAddr, grpcAddr string
	client             *http.Client
	roots              *x509.CertPool
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	base := os.Getenv("FABRIC_TEST_DATABASE_URL")
	if base == "" {
		t.Skip("FABRIC_TEST_DATABASE_URL is required for real PostgreSQL acceptance")
	}
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, base)
	must(t, err)
	schema := fmt.Sprintf("fabric_test_%d", time.Now().UnixNano())
	_, err = admin.Exec(ctx, "CREATE SCHEMA "+schema)
	must(t, err)
	t.Cleanup(func() {
		_, err := admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE")
		if err != nil {
			t.Error(err)
		}
		_ = admin.Close(ctx)
	})
	u, err := url.Parse(base)
	must(t, err)
	if u.Scheme != "postgres" && u.Scheme != "postgresql" {
		t.Fatal("integration DSN must be a postgres URL")
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	dsn := u.String()
	db, err := pgx.Connect(ctx, dsn)
	must(t, err)
	t.Cleanup(func() { _ = db.Close(ctx) })
	buildOnce.Do(func() {
		buildDir, buildErr = os.MkdirTemp("", "fabric-controller-test-")
		if buildErr != nil {
			return
		}
		binary = filepath.Join(buildDir, "controller")
		if runtime.GOOS == "windows" {
			binary += ".exe"
		}
		cmd := exec.Command("go", "build", "-o", binary, "./cmd/controller")
		cmd.Dir = "../.."
		out, err := cmd.CombinedOutput()
		if err != nil {
			buildErr = fmt.Errorf("build controller: %w: %s", err, out)
		}
	})
	must(t, buildErr)
	dir := t.TempDir()
	artDir := filepath.Join(dir, "artifacts")
	must(t, os.MkdirAll(artDir, 0700))
	roots := makePKI(t, dir)
	callers := []map[string]any{
		{"owner": "owner", "subject": "subject", "sha256": hex.EncodeToString(store.Digest(token)), "scopes": []string{"jobs:submit", "jobs:read", "jobs:control", "devices:read", "workspaces:write", "workspaces:read", "artifacts:read", "profiles:run"}},
		{"owner": "owner", "subject": "subject", "sha256": hex.EncodeToString(store.Digest("rotated")), "scopes": []string{"jobs:read", "jobs:submit", "jobs:control", "workspaces:write", "workspaces:read", "artifacts:read", "profiles:run"}},
		{"owner": "owner", "subject": "other", "sha256": hex.EncodeToString(store.Digest("foreign")), "scopes": []string{"jobs:submit", "jobs:read", "jobs:control", "workspaces:write", "workspaces:read", "artifacts:read", "profiles:run"}},
		{"owner": "other", "subject": "subject", "sha256": hex.EncodeToString(store.Digest("other-owner")), "scopes": []string{"jobs:read", "jobs:control", "devices:read", "workspaces:write", "workspaces:read", "artifacts:read", "profiles:run"}},
		{"owner": "owner", "subject": "subject", "sha256": hex.EncodeToString(store.Digest("limited")), "scopes": []string{"devices:read"}},
		{"owner": "owner", "subject": "subject", "sha256": hex.EncodeToString(store.Digest("no-control")), "scopes": []string{"jobs:submit", "jobs:read", "devices:read"}},
		{"owner": "owner", "subject": "subject", "sha256": hex.EncodeToString(store.Digest("no-profiles")), "scopes": []string{"jobs:submit", "jobs:read", "devices:read", "workspaces:write", "workspaces:read", "artifacts:read"}},
		{"owner": "owner", "subject": "subject", "sha256": hex.EncodeToString(store.Digest("restricted-profile")), "scopes": []string{"jobs:submit", "jobs:read", "devices:read", "workspaces:write", "workspaces:read", "artifacts:read", "profiles:run"}, "allowed_profiles": []string{"other-profile"}},
		{"owner": "owner", "subject": "subject", "sha256": hex.EncodeToString(store.Digest("ws-write-only")), "scopes": []string{"workspaces:write"}},
		{"owner": "owner", "subject": "subject", "sha256": hex.EncodeToString(store.Digest("ws-read-only")), "scopes": []string{"workspaces:read"}},
		{"owner": "owner", "subject": "subject", "sha256": hex.EncodeToString(store.Digest("art-read-only")), "scopes": []string{"artifacts:read"}},
		{"owner": "owner", "subject": "owner-human", "type": "static", "sha256": hex.EncodeToString(store.Digest("owner-approver")), "scopes": []string{"jobs:read", "jobs:control", "devices:read", "approvals:decide", "audit:read"}},
		{"owner": "other", "subject": "other-human", "type": "static", "sha256": hex.EncodeToString(store.Digest("other-approver")), "scopes": []string{"approvals:decide", "audit:read"}},
		{"owner": "owner", "subject": "agent-readonly", "type": "delegated", "sha256": hex.EncodeToString(store.Digest("agent-readonly")), "scopes": []string{"devices:read"}, "delegation": map[string]any{"allowed_projects": []string{"calc-demo"}, "preapproved_profiles": []string{}}},
		{"owner": "owner", "subject": "agent-empty", "type": "delegated", "sha256": hex.EncodeToString(store.Digest("agent-empty")), "scopes": []string{"devices:read", "workspaces:write", "workspaces:read", "jobs:submit", "jobs:read", "jobs:control", "artifacts:read", "profiles:run", "approvals:request"}, "delegation": map[string]any{"allowed_projects": []string{}, "preapproved_profiles": []string{}}},
		{"owner": "owner", "subject": "agent-preapproved", "type": "delegated", "sha256": hex.EncodeToString(store.Digest("agent-preapproved")), "scopes": []string{"devices:read", "workspaces:write", "workspaces:read", "jobs:submit", "jobs:read", "jobs:control", "artifacts:read", "profiles:run", "approvals:request"}, "delegation": map[string]any{"allowed_projects": []string{"calc-demo"}, "preapproved_profiles": []string{"go-test"}, "max_cpu_cores": 2, "max_memory_mib": 1024, "max_timeout_seconds": 120}},
		{"owner": "owner", "subject": "agent-requestable", "type": "delegated", "sha256": hex.EncodeToString(store.Digest("agent-requestable")), "scopes": []string{"devices:read", "workspaces:write", "workspaces:read", "jobs:submit", "jobs:read", "jobs:control", "artifacts:read", "approvals:request"}, "delegation": map[string]any{"allowed_projects": []string{"calc-demo"}, "preapproved_profiles": []string{}, "requestable_profiles": []string{"go-test"}, "prohibited_profiles": []string{"blocked-profile"}, "max_cpu_cores": 2, "max_memory_mib": 1024, "max_timeout_seconds": 120}},
		{"owner": "owner", "subject": "owner-exec-cli", "type": "static", "sha256": hex.EncodeToString(store.Digest("owner-exec")), "scopes": []string{"jobs:submit", "jobs:exec", "jobs:read", "jobs:control", "jobs:admin", "devices:read", "workspaces:write", "workspaces:read", "artifacts:read", "audit:read"}},
		{"owner": "owner", "subject": "agent-foreign", "type": "delegated", "sha256": hex.EncodeToString(store.Digest("agent-foreign")), "scopes": []string{"devices:read", "workspaces:write", "workspaces:read", "jobs:submit", "jobs:read", "jobs:control", "artifacts:read", "profiles:run", "approvals:request"}, "delegation": map[string]any{"allowed_projects": []string{"calc-demo"}, "preapproved_profiles": []string{"go-test"}, "max_cpu_cores": 2, "max_memory_mib": 1024, "max_timeout_seconds": 120}},
	}
	data, err := json.Marshal(callers)
	must(t, err)
	must(t, os.WriteFile(filepath.Join(dir, "callers.json"), data, 0600))
	h := &harness{t: t, dsn: dsn, dir: dir, artifactDir: artDir, db: db, roots: roots,
		client: &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13}}, Timeout: 5 * time.Second}}
	h.env = append(os.Environ(), "FABRIC_DATABASE_URL="+dsn, "FABRIC_HTTP_ADDR=127.0.0.1:0", "FABRIC_GRPC_ADDR=127.0.0.1:0",
		"FABRIC_TLS_CERT="+filepath.Join(dir, "server.pem"), "FABRIC_TLS_KEY="+filepath.Join(dir, "server.key"),
		"FABRIC_CA_CERT="+filepath.Join(dir, "ca.pem"), "FABRIC_CA_KEY="+filepath.Join(dir, "ca.key"),
		"FABRIC_CALLERS_FILE="+filepath.Join(dir, "callers.json"), "FABRIC_ARTIFACT_DIR="+artDir)
	t.Cleanup(h.stop)
	h.start()
	return h
}
func makePKI(t *testing.T, dir string) *x509.CertPool {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	must(t, err)
	now := time.Now()
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "Test root"}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(365 * 24 * time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	caDER, err := x509.CreateCertificate(rand.Reader, ca, ca, pub, key)
	must(t, err)
	writeKey := func(name string, key ed25519.PrivateKey) {
		der, err := x509.MarshalPKCS8PrivateKey(key)
		must(t, err)
		must(t, os.WriteFile(filepath.Join(dir, name), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0600))
	}
	must(t, os.WriteFile(filepath.Join(dir, "ca.pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0600))
	writeKey("ca.key", key)
	serverPub, serverKey, err := ed25519.GenerateKey(rand.Reader)
	must(t, err)
	server := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "localhost"}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(365 * 24 * time.Hour),
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	serverDER, err := x509.CreateCertificate(rand.Reader, server, ca, serverPub, key)
	must(t, err)
	must(t, os.WriteFile(filepath.Join(dir, "server.pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: serverDER}), 0600))
	writeKey("server.key", serverKey)
	roots := x509.NewCertPool()
	cert, err := x509.ParseCertificate(caDER)
	must(t, err)
	roots.AddCert(cert)
	return roots
}
func (h *harness) start() {
	h.t.Helper()
	h.cmd = exec.Command(binary)
	h.cmd.Env = h.env
	stderr, err := h.cmd.StderrPipe()
	must(h.t, err)
	must(h.t, h.cmd.Start())
	lines := make(chan string, 1)
	go func() {
		buf := make([]byte, 1)
		var line strings.Builder
		for {
			_, err := io.ReadFull(stderr, buf)
			if err != nil {
				close(lines)
				return
			}
			if buf[0] == '\n' {
				if strings.Contains(line.String(), "Controller ready:") {
					lines <- line.String()
				}
				line.Reset()
			} else {
				line.WriteByte(buf[0])
			}
		}
	}()
	select {
	case line := <-lines:
		_, after, ok := strings.Cut(line, "Controller ready: HTTPS ")
		if !ok {
			h.t.Fatal("controller exited before readiness")
		}
		h.httpAddr, h.grpcAddr, _ = strings.Cut(strings.TrimSpace(after), ", gRPC ")
	case <-time.After(20 * time.Second):
		h.t.Fatal("controller startup timed out")
	}
}
func (h *harness) stop() {
	if h.cmd != nil {
		_ = h.cmd.Process.Kill()
		_ = h.cmd.Wait()
		h.cmd = nil
	}
	h.client.CloseIdleConnections()
}
func (h *harness) restart() { h.stop(); h.start() }
func (h *harness) request(method, path, credential, key, payload string) (int, map[string]any, string) {
	h.t.Helper()
	code, out, location, err := h.requestRaw(method, path, credential, key, payload)
	must(h.t, err)
	return code, out, location
}
func (h *harness) requestRaw(method, path, credential, key, payload string) (int, map[string]any, string, error) {
	req, err := http.NewRequest(method, "https://"+h.httpAddr+path, strings.NewReader(payload))
	if err != nil {
		return 0, nil, "", err
	}
	req.Header.Set("Authorization", "Bearer "+credential)
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	resp, err := h.client.Do(req)
	if err != nil {
		return 0, nil, "", err
	}
	defer resp.Body.Close()
	var out map[string]any
	err = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out, resp.Header.Get("Location"), err
}
func (h *harness) submit(key, payload string) string {
	h.t.Helper()
	code, out, _ := h.request("POST", "/v1/jobs", token, key, payload)
	equal(h.t, code, 201)
	return out["job_id"].(string)
}
func (h *harness) job(id string) map[string]any {
	h.t.Helper()
	code, out, _ := h.request("GET", "/v1/jobs/"+id, token, "", "")
	equal(h.t, code, 200)
	return out
}
func (h *harness) exec(sql string, args ...any) {
	h.t.Helper()
	_, err := h.db.Exec(context.Background(), sql, args...)
	must(h.t, err)
}
func (h *harness) count(sql string) int {
	h.t.Helper()
	var n int
	must(h.t, h.db.QueryRow(context.Background(), sql).Scan(&n))
	return n
}
func TestSubmitReplayAfterRestart(t *testing.T) {
	h := newHarness(t)
	conn, err := tls.Dial("tcp", h.httpAddr, &tls.Config{RootCAs: h.roots, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS13})
	must(t, err)
	_, err = fmt.Fprintf(conn, "POST /v1/jobs HTTP/1.1\r\nHost: %s\r\nAuthorization: Bearer %s\r\nIdempotency-Key: sum-01\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s", h.httpAddr, token, len(sum), sum)
	must(t, err)
	deadline := time.Now().Add(5 * time.Second)
	for h.count("SELECT count(*) FROM jobs") == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	equal(t, h.count("SELECT count(*) FROM jobs"), 1)
	var id int64
	must(t, h.db.QueryRow(context.Background(), "SELECT id FROM jobs").Scan(&id))
	_ = conn.Close() // The submitting client never reads its committed response.
	h.restart()
	code, out, location := h.request("POST", "/v1/jobs", "rotated", "sum-01", sum)
	equal(t, code, 200)
	equal(t, out["replayed"], true)
	equal(t, out["job_id"], store.ID("J", id))
	equal(t, location, "/v1/jobs/"+store.ID("J", id))
	job := h.job(store.ID("J", id))
	equal(t, job["state"], "QUEUED")
	equal(t, job["execution_attempts_used"], 0)
	equal(t, h.count("SELECT count(*) FROM attempts"), 0)
	equal(t, h.count("SELECT count(*) FROM jobs"), 1)
}
func TestSubmitKeyConflict(t *testing.T) {
	h := newHarness(t)
	id := h.submit("sum-01", sum)
	code, _, _ := h.request("POST", "/v1/jobs", token, "sum-01", strings.Replace(sum, `"100"`, `"101"`, 1))
	equal(t, code, 409)
	reordered := `{"timeout_seconds":6e1,"workspace_id":"demo","requirements":{"architecture":"ANY","memory_mib":64.0,"os":"ANY","logical_cpu_cores":1e0},"arguments":["1","100"],"retry_policy":{"max_execution_attempts":1,"retry_on_failure":false,"retry_on_loss":false},"command_id":"sum"}`
	code, out, _ := h.request("POST", "/v1/jobs", token, "sum-01", reordered)
	equal(t, code, 200)
	equal(t, out["job_id"], id)
	type response struct {
		code int
		id   any
		err  error
	}
	ch := make(chan response, 2)
	for range 2 {
		go func() {
			code, out, _, err := h.requestRaw("POST", "/v1/jobs", token, "race", sum)
			ch <- response{code, out["job_id"], err}
		}()
	}
	a, b := <-ch, <-ch
	must(t, a.err)
	must(t, b.err)
	equal(t, a.code+b.code, 401)
	equal(t, a.id, b.id)
	equal(t, h.count("SELECT count(*) FROM jobs"), 2)
	for _, invalid := range []string{strings.Replace(sum, `"command_id":"sum"`, `"command_id":"sum","command_id":"sum"`, 1), strings.Replace(sum, `"memory_mib":64`, `"memory_mib":null`, 1), strings.Replace(sum, `"100"`, `"01"`, 1), strings.Replace(sum, `"timeout_seconds":60`, `"timeout_seconds":60,"extra":1`, 1)} {
		code, _, _ = h.request("POST", "/v1/jobs", token, "bad", invalid)
		equal(t, code, 400)
	}
	code, _, _ = h.request("GET", "/v1/jobs/"+id, "foreign", "", "")
	equal(t, code, 404)
	code, _, _ = h.request("GET", "/v1/jobs/"+id, "other-owner", "", "")
	equal(t, code, 404)
	code, _, _ = h.request("POST", "/v1/jobs", "limited", "bad", sum)
	equal(t, code, 403)
	code, _, _ = h.request("GET", "/v1/jobs/"+id, "limited", "", "")
	equal(t, code, 403)
}

func (h *harness) admin(args ...string) string {
	h.t.Helper()
	cmd := exec.Command(binary, args...)
	cmd.Env = h.env
	b, err := cmd.CombinedOutput()
	must(h.t, err)
	return strings.TrimSpace(string(b))
}

type testWorker struct {
	id     string
	conn   *grpc.ClientConn
	client pb.WorkerServiceClient
}

func (h *harness) enrollment(owner string) (string, string, ed25519.PrivateKey) {
	h.t.Helper()
	var credential string
	must(h.t, json.Unmarshal([]byte(h.admin("issue-token", owner)), &credential))
	_, key, err := ed25519.GenerateKey(rand.Reader)
	must(h.t, err)
	der, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{Subject: pkix.Name{CommonName: "ignored"}}, key)
	must(h.t, err)
	csr := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: der})
	payload, err := json.Marshal(map[string]string{"display_name": "test-worker", "csr_pem": string(csr)})
	must(h.t, err)
	return credential, string(payload), key
}
func (h *harness) enroll(owner string) *testWorker {
	h.t.Helper()
	credential, payload, key := h.enrollment(owner)
	code, out, _ := h.request("POST", "/v1/enrollments", credential, "", payload)
	equal(h.t, code, 201)
	return h.connect(out, key)
}
func (h *harness) connect(out map[string]any, key ed25519.PrivateKey) *testWorker {
	h.t.Helper()
	der, err := x509.MarshalPKCS8PrivateKey(key)
	must(h.t, err)
	chain := out["certificate_pem"].(string)
	for _, c := range out["issuer_chain_pem"].([]any) {
		chain += c.(string)
	}
	cert, err := tls.X509KeyPair([]byte(chain), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
	must(h.t, err)
	conn, err := grpc.NewClient(h.grpcAddr, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{RootCAs: h.roots, Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13})))
	must(h.t, err)
	h.t.Cleanup(func() { _ = conn.Close() })
	return &testWorker{id: out["device_id"].(string), conn: conn, client: pb.NewWorkerServiceClient(conn)}
}
func rpcContext() context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	context.AfterFunc(ctx, cancel)
	return ctx
}
func (w *testWorker) heartbeat(t *testing.T) {
	t.Helper()
	_, err := w.client.Heartbeat(rpcContext(), &pb.HeartbeatRequest{Capabilities: &pb.Capabilities{Os: 1, Architecture: 1, LogicalCpuCores: 4, MemoryMib: 4096, SupportedCommands: []*pb.CommandWorkspace{{CommandId: "sum", WorkspaceId: "demo"}}}, Availability: 1})
	must(t, err)
}
func (w *testWorker) claim(t *testing.T) *pb.ClaimWorkResponse {
	t.Helper()
	r, err := w.client.ClaimWork(rpcContext(), &pb.ClaimWorkRequest{})
	must(t, err)
	return r
}
func (w *testWorker) accept(t *testing.T, a *pb.AttemptRef) *pb.AcceptAttemptResponse {
	t.Helper()
	r, err := w.client.AcceptAttempt(rpcContext(), &pb.AcceptAttemptRequest{Attempt: a})
	must(t, err)
	return r
}
func result(a *pb.AttemptRef, code int32, text string) *pb.ReportResultRequest {
	return &pb.ReportResultRequest{Attempt: a, Result: &pb.Result{Outcome: 1, ExitCode: proto.Int32(code), Stdout: &pb.CapturedOutput{Data: []byte(text), Truncated: proto.Bool(false)}, Stderr: &pb.CapturedOutput{Truncated: proto.Bool(false)}}}
}
func (w *testWorker) report(t *testing.T, r *pb.ReportResultRequest) *pb.ReportResultResponse {
	t.Helper()
	out, err := w.client.ReportResult(rpcContext(), r)
	must(t, err)
	return out
}
func (h *harness) expire(a *pb.AttemptRef) {
	h.t.Helper()
	h.exec("UPDATE attempts SET expires=clock_timestamp()-interval '1 second' WHERE id=$1", a.AttemptId[1:])
}
func TestEnrollmentRecoveryAndScopes(t *testing.T) {
	h := newHarness(t)
	credential, payload, key := h.enrollment("owner")
	code, _, _ := h.request("POST", "/v1/enrollments", credential, "", `{"display_name":"worker","csr_pem":"invalid"}`)
	equal(t, code, 400)
	code, out, _ := h.request("POST", "/v1/enrollments", credential, "", payload)
	equal(t, code, 201)
	w := h.connect(out, key)
	code, _, _ = h.request("POST", "/v1/enrollments", credential, "", payload)
	equal(t, code, 401)
	code, list, _ := h.request("GET", "/v1/devices", token, "", "")
	equal(t, code, 200)
	d := list["devices"].([]any)[0].(map[string]any)
	equal(t, d["availability"], "UNKNOWN")
	equal(t, d["fresh"], false)
	w.heartbeat(t)
	_, list, _ = h.request("GET", "/v1/devices", token, "", "")
	d = list["devices"].([]any)[0].(map[string]any)
	equal(t, d["availability"], "READY")
	equal(t, d["fresh"], true)
	_, list, _ = h.request("GET", "/v1/devices", "other-owner", "", "")
	equal(t, len(list["devices"].([]any)), 0)
	cmd := exec.Command(binary, "revoke-token", "-")
	cmd.Env = h.env
	cmd.Stdin = bytes.NewBufferString(credential)
	_, err := cmd.CombinedOutput()
	must(t, err)
	_, err = w.client.ClaimWork(rpcContext(), &pb.ClaimWorkRequest{})
	equal(t, status.Code(err), codes.PermissionDenied)
	replacement := h.enroll("owner")
	if replacement.id == w.id {
		t.Fatal("reused device id")
	}
}

func (h *harness) running(payload string) (*testWorker, *pb.AttemptRef) {
	h.t.Helper()
	id := h.submit("sum-01", payload)
	w := h.enroll("owner")
	w.heartbeat(h.t)
	a := w.claim(h.t).GetOffer().GetAttempt()
	equal(h.t, a.GetJobId(), id)
	w.accept(h.t, a)
	return w, a
}
func TestConcurrentClaims(t *testing.T) {
	h := newHarness(t)
	id := h.submit("sum", sum)
	w1, w2 := h.enroll("owner"), h.enroll("owner")
	w1.heartbeat(t)
	w2.heartbeat(t)
	type reply struct {
		r   *pb.ClaimWorkResponse
		err error
	}
	ch := make(chan reply, 2)
	for _, w := range []*testWorker{w1, w2} {
		go func(w *testWorker) {
			r, err := w.client.ClaimWork(rpcContext(), &pb.ClaimWorkRequest{})
			ch <- reply{r, err}
		}(w)
	}
	a, b := <-ch, <-ch
	must(t, a.err)
	must(t, b.err)
	if a.r.GetOffer() == nil {
		a, b = b, a
	}
	equal(t, a.r.GetOffer().GetAttempt().GetJobId(), id)
	equal(t, b.r.GetNoWork().GetReason(), pb.NoWorkReason_NO_WORK_REASON_NO_ELIGIBLE_JOB)
	equal(t, h.count("SELECT count(*) FROM attempts WHERE state='OFFERED'"), 1)
}
func TestSameWorkerClaimReplay(t *testing.T) {
	h := newHarness(t)
	id := h.submit("sum", sum)
	h.submit("next", sum)
	w := h.enroll("owner")
	w.heartbeat(t)
	a, b := w.claim(t).GetOffer(), w.claim(t).GetOffer()
	equal(t, a.GetAttempt().GetJobId(), id)
	if !proto.Equal(a.Attempt, b.Attempt) || !proto.Equal(a.Offer.ExpiresAt, b.Offer.ExpiresAt) {
		t.Fatal("offer replay changed assignment")
	}
	w.accept(t, a.Attempt)
	equal(t, w.claim(t).GetNoWork().GetReason(), pb.NoWorkReason_NO_WORK_REASON_SLOT_BUSY)
	equal(t, h.count("SELECT count(*) FROM attempts"), 1)
}
func TestOfferExpiry(t *testing.T) {
	h := newHarness(t)
	id := h.submit("sum", sum)
	w := h.enroll("owner")
	w.heartbeat(t)
	a := w.claim(t).GetOffer().Attempt
	h.expire(a)
	job := h.job(id)
	equal(t, job["state"], "QUEUED")
	equal(t, job["execution_attempts_used"], 0)
	equal(t, job["latest_attempt"].(map[string]any)["state"], "EXPIRED")
	_, err := w.client.AcceptAttempt(rpcContext(), &pb.AcceptAttemptRequest{Attempt: a})
	equal(t, status.Code(err), codes.FailedPrecondition)
	b := w.claim(t).GetOffer().Attempt
	equal(t, b.FencingToken, 2)
}
func TestLostAcceptReply(t *testing.T) {
	h := newHarness(t)
	id := h.submit("sum", sum)
	w := h.enroll("owner")
	w.heartbeat(t)
	a := w.claim(t).GetOffer().Attempt
	first, second := w.accept(t, a), w.accept(t, a)
	equal(t, second.Replayed, true)
	if !proto.Equal(first.Grant.ExpiresAt, second.Grant.ExpiresAt) {
		t.Fatal("accept replay extended lease")
	}
	equal(t, h.job(id)["execution_attempts_used"], 1)
}
func TestDeclineRefund(t *testing.T) {
	h := newHarness(t)
	w, a := h.running(sum)
	r := &pb.RejectAttemptRequest{Attempt: a, ConfirmedNeverLaunched: proto.Bool(true), Reason: 1}
	first, err := w.client.RejectAttempt(rpcContext(), r)
	must(t, err)
	equal(t, first.Replayed, false)
	second, err := w.client.RejectAttempt(rpcContext(), r)
	must(t, err)
	equal(t, second.Replayed, true)
	job := h.job(a.JobId)
	equal(t, job["state"], "QUEUED")
	equal(t, job["execution_attempts_used"], 0)
	r.Reason = 2
	_, err = w.client.RejectAttempt(rpcContext(), r)
	equal(t, status.Code(err), codes.AlreadyExists)
	b := w.claim(t).GetOffer().Attempt
	equal(t, b.FencingToken, 2)
	r.Reason = 1
	_, err = w.client.RejectAttempt(rpcContext(), r)
	equal(t, status.Code(err), codes.FailedPrecondition)
}
func TestRenewReplayAndDelay(t *testing.T) {
	h := newHarness(t)
	w, a := h.running(sum)
	r := &pb.RenewLeaseRequest{Attempt: a, RenewalSequence: 1}
	first, err := w.client.RenewLease(rpcContext(), r)
	must(t, err)
	time.Sleep(25 * time.Millisecond)
	second, err := w.client.RenewLease(rpcContext(), r)
	must(t, err)
	equal(t, second.Replayed, true)
	if !proto.Equal(first.Grant.ExpiresAt, second.Grant.ExpiresAt) || second.Grant.RemainingMs >= first.Grant.RemainingMs {
		t.Fatal("invalid renewal replay")
	}
	for _, seq := range []uint32{0, 3} {
		r.RenewalSequence = seq
		_, err = w.client.RenewLease(rpcContext(), r)
		equal(t, status.Code(err), codes.FailedPrecondition)
	}
}
func TestLostWorkerDefault(t *testing.T) {
	h := newHarness(t)
	w, a := h.running(sum)
	h.expire(a)
	job := h.job(a.JobId)
	equal(t, job["state"], "LOST")
	equal(t, job["execution_attempts_used"], 1)
	_, err := w.client.ReportResult(rpcContext(), result(a, 0, "5050"))
	equal(t, status.Code(err), codes.FailedPrecondition)
}

const retryFailure = `,"retry_policy":{"max_execution_attempts":2,"retry_on_failure":true,"retry_on_loss":false}}`
const retryLoss = `,"retry_policy":{"max_execution_attempts":2,"retry_on_failure":false,"retry_on_loss":true}}`

func TestRetryFailureAndExhaustion(t *testing.T) {
	h := newHarness(t)
	w, a := h.running(strings.TrimSuffix(sum, "}") + retryFailure)
	first := w.report(t, result(a, 1, "first"))
	equal(t, first.JobState, pb.JobState_JOB_STATE_QUEUED)
	equal(t, h.job(a.JobId)["latest_attempt"].(map[string]any)["state"], "FAILED")
	b := w.claim(t).GetOffer().Attempt
	equal(t, b.FencingToken, 2)
	w.accept(t, b)
	last := w.report(t, result(b, 1, "second"))
	equal(t, last.JobState, pb.JobState_JOB_STATE_FAILED)
	job := h.job(a.JobId)
	equal(t, job["execution_attempts_used"], 2)
	equal(t, job["state"], "FAILED")
}
func TestRetryLossStaleResult(t *testing.T) {
	h := newHarness(t)
	w, a := h.running(strings.TrimSuffix(sum, "}") + retryLoss)
	h.expire(a)
	w2 := h.enroll("owner")
	w2.heartbeat(t)
	b := w2.claim(t).GetOffer().Attempt
	w2.accept(t, b)
	equal(t, b.FencingToken, 2)
	_, err := w.client.ReportResult(rpcContext(), result(a, 0, "stale"))
	equal(t, status.Code(err), codes.FailedPrecondition)
	_, err = w.client.ReportResult(rpcContext(), result(b, 0, "stolen"))
	equal(t, status.Code(err), codes.PermissionDenied)
	w2.report(t, result(b, 0, "5050"))
	equal(t, h.job(a.JobId)["state"], "SUCCEEDED")
}
func TestRestartBeforeExpiry(t *testing.T) {
	h := newHarness(t)
	w, a := h.running(sum)
	deadline := h.job(a.JobId)["latest_attempt"].(map[string]any)["lease_expires_at"]
	// Keep the client credentials and reconnect to the new listener by
	// restarting on the same loopback addresses.
	h.restartSameAddress()
	equal(t, h.job(a.JobId)["latest_attempt"].(map[string]any)["lease_expires_at"], deadline)
	_, err := w.client.RenewLease(rpcContext(), &pb.RenewLeaseRequest{Attempt: a, RenewalSequence: 1})
	must(t, err)
	equal(t, h.job(a.JobId)["state"], "RUNNING")
}
func (h *harness) restartSameAddress() {
	h.t.Helper()
	h.env = append(h.env, "FABRIC_HTTP_ADDR="+h.httpAddr, "FABRIC_GRPC_ADDR="+h.grpcAddr)
	h.restart()
}
func TestRestartAfterExpiry(t *testing.T) {
	h := newHarness(t)
	w, a := h.running(sum)
	h.stop()
	h.expire(a)
	h.restartSameAddress()
	equal(t, h.job(a.JobId)["state"], "LOST")
	equal(t, h.count("SELECT count(*) FROM attempts WHERE state='LOST'"), 1)
	_, err := w.client.RenewLease(rpcContext(), &pb.RenewLeaseRequest{Attempt: a, RenewalSequence: 1})
	equal(t, status.Code(err), codes.FailedPrecondition)
}
func TestRevokeDeviceDuringLease(t *testing.T) {
	h := newHarness(t)
	w, a := h.running(sum)
	h.admin("revoke-device", w.id)
	_, err := w.client.RenewLease(rpcContext(), &pb.RenewLeaseRequest{Attempt: a, RenewalSequence: 1})
	equal(t, status.Code(err), codes.PermissionDenied)
	_, err = w.client.ReportResult(rpcContext(), result(a, 0, "5050"))
	equal(t, status.Code(err), codes.PermissionDenied)
	equal(t, h.job(a.JobId)["state"], "RUNNING")
	h.expire(a)
	equal(t, h.job(a.JobId)["state"], "LOST")
}
func TestOwnerLocalStopOffline(t *testing.T) {
	h := newHarness(t)
	w, a := h.running(sum)
	r := result(a, 0, "")
	r.Result.Outcome = pb.ResultOutcome_RESULT_OUTCOME_LOCAL_STOP
	out := w.report(t, r)
	equal(t, out.JobState, pb.JobState_JOB_STATE_FAILED)
	equal(t, h.job(a.JobId)["state"], "FAILED")
}
func TestLostCompletionReply(t *testing.T) {
	h := newHarness(t)
	w, a := h.running(sum)
	r := result(a, 0, "5050")
	w.report(t, r)
	h.expire(a)
	out := w.report(t, r)
	equal(t, out.Replayed, true)
	equal(t, out.JobState, pb.JobState_JOB_STATE_SUCCEEDED)
}
func TestConflictingResultReplay(t *testing.T) {
	h := newHarness(t)
	w, a := h.running(sum)
	w.report(t, result(a, 0, "5050"))
	_, err := w.client.ReportResult(rpcContext(), result(a, 0, "5051"))
	equal(t, status.Code(err), codes.AlreadyExists)
	equal(t, h.job(a.JobId)["latest_attempt"].(map[string]any)["result"].(map[string]any)["stdout"].(map[string]any)["data"], "NTA1MA==")
}
func TestLocalAndRemoteSum(t *testing.T) {
	h := newHarness(t)
	w, a := h.running(sum)
	_, err := w.client.RenewLease(rpcContext(), &pb.RenewLeaseRequest{Attempt: a, RenewalSequence: 1})
	must(t, err)
	w.report(t, result(a, 0, "5050"))
	_ = w.conn.Close()
	h.restart()
	job := h.job(a.JobId)
	equal(t, job["state"], "SUCCEEDED")
	equal(t, job["latest_attempt"].(map[string]any)["result"].(map[string]any)["stdout"].(map[string]any)["data"], "NTA1MA==")
	equal(t, h.count("SELECT count(*) FROM attempts WHERE state IN ('OFFERED','RUNNING')"), 0)
}
func TestPostgresConstraintsAndRollback(t *testing.T) {
	h := newHarness(t)
	w, a := h.running(sum)
	other, err := pgx.Connect(context.Background(), h.dsn)
	must(t, err)
	defer other.Close(context.Background())
	tx, err := other.Begin(context.Background())
	must(t, err)
	_, err = tx.Exec(context.Background(), "UPDATE jobs SET used=2 WHERE id=$1", a.JobId[1:])
	must(t, err)
	_, err = tx.Exec(context.Background(), "INSERT INTO attempts(job,device,fence,state,expires) VALUES($1,$2,2,'OFFERED',clock_timestamp()+interval '10 seconds')", a.JobId[1:], w.id[1:])
	if err == nil {
		t.Fatal("duplicate live reservation accepted")
	}
	must(t, tx.Rollback(context.Background()))
	equal(t, h.job(a.JobId)["execution_attempts_used"], 1)
}
func TestClockAfterLock(t *testing.T) {
	h := newHarness(t)
	w, a := h.running(sum)
	tx, err := h.db.Begin(context.Background())
	must(t, err)
	_, err = tx.Exec(context.Background(), "SELECT pg_advisory_xact_lock(60824101)")
	must(t, err)
	_, err = tx.Exec(context.Background(), "UPDATE attempts SET expires=clock_timestamp()+interval '250 milliseconds' WHERE id=$1", a.AttemptId[1:])
	must(t, err)
	ch := make(chan error, 1)
	go func() { _, err := w.client.ReportResult(rpcContext(), result(a, 0, "5050")); ch <- err }()
	time.Sleep(400 * time.Millisecond)
	must(t, tx.Commit(context.Background()))
	equal(t, status.Code(<-ch), codes.FailedPrecondition)
	equal(t, h.job(a.JobId)["state"], "LOST")
}
