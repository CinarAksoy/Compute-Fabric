package dashboard

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/CinarAksoy/Compute-Fabric/internal/client"
)

const testOwnerToken = "super-secret-owner-token-9f8e7d6c5b4a"

func newTestBFF(t *testing.T, upstream http.Handler) (*Server, *bytes.Buffer) {
	t.Helper()
	ts := httptest.NewTLSServer(upstream)
	t.Cleanup(ts.Close)

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	hc := &client.HTTP{
		URL:    ts.URL,
		Client: ts.Client(),
	}
	srv, err := newServerWithClient(Config{
		ListenAddr:    "127.0.0.1:18080",
		ControllerURL: ts.URL,
		Token:         testOwnerToken,
		Logger:        logger,
	}, "127.0.0.1:18080", hc)
	if err != nil {
		t.Fatalf("newServerWithClient: %v", err)
	}
	return srv, &logBuf
}

func TestLoopbackListenAndDevProxyValidation(t *testing.T) {
	for _, bad := range []string{
		"0.0.0.0:18080",
		":::18080",
		"[::]:18080",
		"192.168.1.5:18080",
		"10.0.0.1:18080",
		"localhost:18080",
		"example.com:18080",
		"not-an-addr",
		"127.0.0.1:99999",
	} {
		if _, err := ParseLoopbackListen(bad); err == nil {
			t.Fatalf("expected non-loopback/invalid listen %q to fail", bad)
		}
	}
	for _, good := range []string{"127.0.0.1:18080", "127.0.0.1:0", "[::1]:18080"} {
		if _, err := ParseLoopbackListen(good); err != nil {
			t.Fatalf("expected loopback listen %q to succeed: %v", good, err)
		}
	}
	if _, err := ParseLoopbackProxyURL("http://0.0.0.0:5173"); err == nil {
		t.Fatal("expected non-loopback dev proxy to fail")
	}
	if _, err := ParseLoopbackProxyURL("http://localhost:5173"); err == nil {
		t.Fatal("expected hostname dev proxy to fail")
	}
	if _, err := ParseLoopbackProxyURL("http://127.0.0.1:5173"); err != nil {
		t.Fatalf("expected loopback dev proxy to succeed: %v", err)
	}
}

func TestHostCSRFOriginAndTokenIsolation(t *testing.T) {
	var lastAuth, lastTrace, lastKey string
	artifactBody := "hello diagnostic\n"
	artSum := sha256.Sum256([]byte(artifactBody))
	artSHA := hex.EncodeToString(artSum[:])

	upstream := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastAuth = r.Header.Get("Authorization")
		lastTrace = r.Header.Get("X-Fabric-Trace-Id")
		lastKey = r.Header.Get("Idempotency-Key")
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == "GET" && r.URL.Path == "/v1/devices":
			_, _ = w.Write([]byte(`{"devices":[{"device_id":"W1","display_name":"home","registration_status":"ACTIVE","availability":"READY","fresh":true,"slot_reserved":false,"capabilities":null}]}`))
		case r.Method == "GET" && r.URL.Path == "/v1/jobs":
			w.WriteHeader(404)
			_, _ = w.Write([]byte(`{"code":"NOT_FOUND","message":"unknown route"}`))
		case r.Method == "GET" && r.URL.Path == "/v1/monitoring/summary":
			_, _ = w.Write([]byte(`{"window":"24h","generated_at":"2026-12-30T10:00:00Z","devices":{"total":1,"active":1,"fresh":1,"ready":1,"busy":0},"queue":{"queued":0,"leased":0,"running":0,"checkpointing":0,"paused":0},"jobs":{"total":0,"succeeded":0,"failed":0,"lost":0,"cancelled":0,"active":0},"interruptions":{"owner_activity":0,"manual_pause":0,"checkpoints_committed":0,"checkpoint_records_preserved":0},"latencies_ms":{"queue_p50":0,"queue_p95":0,"staging_p50":0,"staging_p95":0,"runtime_p50":0,"runtime_p95":0,"checkpoint_p50":0,"checkpoint_p95":0},"usage":{"caller_reported":true,"records_count":0,"input_tokens":0,"output_tokens":0,"estimated_cost_usd":0}}`))
		case r.Method == "GET" && r.URL.Path == "/v1/approvals":
			w.WriteHeader(403)
			_, _ = w.Write([]byte(`{"code":"FORBIDDEN","message":"leaked ` + testOwnerToken + `"}`))
		case r.Method == "GET" && r.URL.Path == "/v1/agent-sessions":
			_, _ = w.Write([]byte(`{"sessions":[]}`))
		case r.Method == "GET" && r.URL.Path == "/v1/services":
			_, _ = w.Write([]byte(`{"services":[{"service_id":"SV1","owner":"owner","subject":"owner","alias":"demo","profile_id":"service-demo","profile_version":1,"profile_revision":"1111111111111111111111111111111111111111111111111111111111111111","desired_state":"RUNNING","state":"HEALTHY","cpu_cores":1,"memory_mib":64,"restart_policy":"always","endpoint":{"host":"0.0.0.0","port":19100,"health_path":"/healthz","auth_required":false,"access_hint":"http://0.0.0.0:19100"},"created_at":"2026-12-30T10:00:00Z","updated_at":"2026-12-30T10:00:00Z"}]}`))
		case r.Method == "GET" && r.URL.Path == "/v1/audit-events":
			_, _ = w.Write([]byte(`{"events":[]}`))
		case r.Method == "POST" && r.URL.Path == "/v1/approvals/P1/decision":
			_, _ = w.Write([]byte(`{"approval_id":"P1","owner":"owner","requester_subject":"agent","operation":"SUBMIT_GO_TEST","state":"APPROVED","project_alias":"calc","snapshot_id":"S1","manifest_digest":"1111111111111111111111111111111111111111111111111111111111111111","profile_id":"go-test","profile_version":1,"profile_revision":"2222222222222222222222222222222222222222222222222222222222222222","target_os":"LINUX","target_arch":"AMD64","cpu_cores":2,"memory_mib":512,"timeout_seconds":60,"submission_key":"k1","summary":{"file_count":1,"total_bytes":10,"sample_files":["a.go"]},"created_at":"2026-12-30T10:00:00Z","expires_at":"2026-12-30T10:10:00Z"}`))
		case r.Method == "GET" && r.URL.Path == "/v1/jobs/J1/artifacts/R1":
			_, _ = w.Write([]byte(`{"artifact_id":"R1","job_id":"J1","attempt_id":"A1","name":"diag/../test.txt","media_type":"text/plain","size":17,"sha256":"` + artSHA + `","created_at":"2026-12-30T10:00:00Z","expires_at":"2026-12-31T10:00:00Z","expired":false}`))
		case r.Method == "GET" && r.URL.Path == "/v1/jobs/J1/artifacts/R1/content":
			w.Header().Set("Content-Type", "text/html")
			w.Header().Set("X-Content-SHA256", artSHA)
			if r.Header.Get("Range") == "bytes=0-4" {
				w.Header().Set("Content-Range", "bytes 0-4/17")
				w.WriteHeader(206)
				_, _ = w.Write([]byte(artifactBody[:5]))
				return
			}
			_, _ = w.Write([]byte(artifactBody))
		default:
			w.WriteHeader(404)
			_, _ = w.Write([]byte(`{"code":"NOT_FOUND","message":"not found"}`))
		}
	})

	srv, logBuf := newTestBFF(t, upstream)
	handler := srv.Handler()

	// 1. DNS-rebinding Host header rejected on HTML and API.
	for _, target := range []string{"/", "/api/bootstrap"} {
		req := httptest.NewRequest("GET", target, nil)
		req.Host = "evil.example.com:18080"
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)
		if rr.Code != 403 {
			t.Fatalf("expected 403 for Host rebinding on %s, got %d", target, rr.Code)
		}
	}

	// 2. HTML sets strict security headers + HttpOnly SameSite=Strict cookie.
	req := httptest.NewRequest("GET", "/", nil)
	req.Host = "127.0.0.1:18080"
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)
	if rr.Code != 200 {
		t.Fatalf("GET / status=%d", rr.Code)
	}
	if rr.Header().Get("Content-Security-Policy") != ContentSecurityValue {
		t.Fatalf("unexpected CSP: %q", rr.Header().Get("Content-Security-Policy"))
	}
	if rr.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatal("missing nosniff header")
	}
	if rr.Header().Get("X-Frame-Options") != "DENY" {
		t.Fatal("missing X-Frame-Options header")
	}
	var sessionCookie *http.Cookie
	for _, c := range rr.Result().Cookies() {
		if c.Name == SessionCookieName {
			sessionCookie = c
		}
	}
	if sessionCookie == nil || !sessionCookie.HttpOnly || sessionCookie.SameSite != http.SameSiteStrictMode {
		t.Fatalf("invalid session cookie: %+v", sessionCookie)
	}
	if strings.Contains(rr.Body.String(), testOwnerToken) {
		t.Fatal("raw Controller token leaked into HTML")
	}

	// 3. Bootstrap returns CSRF token and capability flags, never Controller token.
	req = httptest.NewRequest("GET", "/api/bootstrap", nil)
	req.Host = "127.0.0.1:18080"
	rr = httptest.NewRecorder()
	handler.ServeHTTP(rr, req)
	if rr.Code != 200 {
		t.Fatalf("GET /api/bootstrap status=%d body=%s", rr.Code, rr.Body.String())
	}
	if rr.Header().Get("Cache-Control") != "no-store" {
		t.Fatal("missing Cache-Control: no-store on /api/bootstrap")
	}
	if strings.Contains(rr.Body.String(), testOwnerToken) {
		t.Fatal("raw Controller token leaked into /api/bootstrap")
	}
	var boot struct {
		CSRFToken    string            `json:"csrf_token"`
		Capabilities map[string]string `json:"capabilities"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &boot); err != nil {
		t.Fatalf("decode bootstrap: %v", err)
	}
	if boot.CSRFToken == "" || boot.Capabilities["jobs_list"] != "unsupported" || boot.Capabilities["approvals"] != "forbidden" {
		t.Fatalf("unexpected bootstrap payload: %+v", boot)
	}

	// 4. Error body containing raw token is redacted before leaving BFF.
	req = httptest.NewRequest("GET", "/api/approvals", nil)
	req.Host = "127.0.0.1:18080"
	rr = httptest.NewRecorder()
	handler.ServeHTTP(rr, req)
	if rr.Code != 403 || strings.Contains(rr.Body.String(), testOwnerToken) {
		t.Fatalf("expected redacted 403, got %d body=%s", rr.Code, rr.Body.String())
	}

	// 5. :step13 Controller 404 on /v1/jobs maps cleanly to JOBS_LIST_UNSUPPORTED.
	req = httptest.NewRequest("GET", "/api/jobs", nil)
	req.Host = "127.0.0.1:18080"
	rr = httptest.NewRecorder()
	handler.ServeHTTP(rr, req)
	if rr.Code != 404 || !strings.Contains(rr.Body.String(), "JOBS_LIST_UNSUPPORTED") {
		t.Fatalf("expected JOBS_LIST_UNSUPPORTED, got %d body=%s", rr.Code, rr.Body.String())
	}

	// 6. Non-loopback service host is sanitized to loopback.
	req = httptest.NewRequest("GET", "/api/services", nil)
	req.Host = "127.0.0.1:18080"
	rr = httptest.NewRecorder()
	handler.ServeHTTP(rr, req)
	if rr.Code != 200 || strings.Contains(rr.Body.String(), "0.0.0.0") {
		t.Fatalf("expected sanitized loopback service host, got %d body=%s", rr.Code, rr.Body.String())
	}

	// 7. Mutations fail closed on bad Origin, cross-site Sec-Fetch-Site, missing cookie, missing CSRF.
	post := func(origin, sfs, csrf string, withCookie bool) *httptest.ResponseRecorder {
		r := httptest.NewRequest("POST", "/api/approvals/P1/approve", strings.NewReader(`{"note":"ok"}`))
		r.Host = "127.0.0.1:18080"
		r.Header.Set("Content-Type", "application/json")
		if origin != "" {
			r.Header.Set("Origin", origin)
		}
		if sfs != "" {
			r.Header.Set("Sec-Fetch-Site", sfs)
		}
		if csrf != "" {
			r.Header.Set(CSRFHeaderName, csrf)
		}
		if withCookie {
			r.AddCookie(sessionCookie)
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		return w
	}
	if w := post("http://evil.example.com", "same-origin", boot.CSRFToken, true); w.Code != 403 {
		t.Fatalf("bad Origin got %d", w.Code)
	}
	if w := post("http://127.0.0.1:18080", "cross-site", boot.CSRFToken, true); w.Code != 403 {
		t.Fatalf("cross-site Sec-Fetch-Site got %d", w.Code)
	}
	if w := post("", "", boot.CSRFToken, true); w.Code != 403 {
		t.Fatalf("missing Origin and Sec-Fetch-Site got %d", w.Code)
	}
	if w := post("http://127.0.0.1:18080", "same-origin", "", true); w.Code != 403 {
		t.Fatalf("missing CSRF got %d", w.Code)
	}
	if w := post("http://127.0.0.1:18080", "same-origin", "wrong-csrf", true); w.Code != 403 {
		t.Fatalf("wrong CSRF got %d", w.Code)
	}
	if w := post("http://127.0.0.1:18080", "same-origin", boot.CSRFToken, false); w.Code != 403 {
		t.Fatalf("missing session cookie got %d", w.Code)
	}

	// Valid mutation forwards Bearer token server-side, fresh trace ID, and generated Idempotency-Key.
	okResp := post("http://127.0.0.1:18080", "same-origin", boot.CSRFToken, true)
	if okResp.Code != 200 {
		t.Fatalf("valid approve got %d body=%s", okResp.Code, okResp.Body.String())
	}
	if lastAuth != "Bearer "+testOwnerToken || !strings.HasPrefix(lastTrace, "tr_") || lastKey == "" {
		t.Fatalf("unexpected upstream headers auth_set=%t trace=%q key=%q", lastAuth != "", lastTrace, lastKey)
	}

	// 8. Classic job submit blocks non-classic workloads.
	badJob := httptest.NewRequest("POST", "/api/jobs", strings.NewReader(`{"command_id":"go-test","arguments":[]}`))
	badJob.Host = "127.0.0.1:18080"
	badJob.Header.Set("Content-Type", "application/json")
	badJob.Header.Set("Origin", "http://127.0.0.1:18080")
	badJob.Header.Set("Sec-Fetch-Site", "same-origin")
	badJob.Header.Set(CSRFHeaderName, boot.CSRFToken)
	badJob.AddCookie(sessionCookie)
	rr = httptest.NewRecorder()
	handler.ServeHTTP(rr, badJob)
	if rr.Code != 400 {
		t.Fatalf("expected 400 for go-test via classic BFF submit, got %d", rr.Code)
	}

	// 9. Artifact preview marks untrusted_data=true; download forces safe attachment + octet-stream.
	prevReq := httptest.NewRequest("GET", "/api/jobs/J1/artifacts/R1/preview?offset=0&length=5", nil)
	prevReq.Host = "127.0.0.1:18080"
	rr = httptest.NewRecorder()
	handler.ServeHTTP(rr, prevReq)
	if rr.Code != 200 {
		t.Fatalf("preview got %d body=%s", rr.Code, rr.Body.String())
	}
	var prev struct {
		Untrusted bool   `json:"untrusted_data"`
		Truncated bool   `json:"truncated"`
		Content   string `json:"content"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &prev)
	if !prev.Untrusted || !prev.Truncated || prev.Content != "hello" {
		t.Fatalf("unexpected preview: %+v", prev)
	}

	dlReq := httptest.NewRequest("GET", "/api/jobs/J1/artifacts/R1/content", nil)
	dlReq.Host = "127.0.0.1:18080"
	rr = httptest.NewRecorder()
	handler.ServeHTTP(rr, dlReq)
	rawDL, _ := io.ReadAll(rr.Body)
	if rr.Code != 200 || rr.Header().Get("Content-Type") != "application/octet-stream" ||
		!strings.HasPrefix(rr.Header().Get("Content-Disposition"), "attachment;") ||
		strings.Contains(rr.Header().Get("Content-Disposition"), "..") ||
		string(rawDL) != artifactBody {
		t.Fatalf("unsafe download response code=%d ct=%q cd=%q", rr.Code, rr.Header().Get("Content-Type"), rr.Header().Get("Content-Disposition"))
	}

	// 10. Logs never contain the raw Controller token or CSRF token.
	logs := logBuf.String()
	if strings.Contains(logs, testOwnerToken) || strings.Contains(logs, boot.CSRFToken) || strings.Contains(logs, sessionCookie.Value) {
		t.Fatalf("secret leaked into BFF logs: %s", logs)
	}
}
