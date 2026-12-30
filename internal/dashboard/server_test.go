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
	"sync"
	"sync/atomic"
	"testing"

	"github.com/CinarAksoy/Compute-Fabric/internal/client"
)

const (
	testOwnerToken = "super-secret-owner-token-9f8e7d6c5b4a"
	testHost       = "127.0.0.1:18080"
	testOrigin     = "http://127.0.0.1:18080"
)

type testBFF struct {
	srv      *Server
	handler  http.Handler
	logs     *bytes.Buffer
	upstream *atomic.Int64
	ts       *httptest.Server
}

func newTestBFF(t *testing.T, upstream http.Handler, mutate ...func(*Config)) *testBFF {
	t.Helper()
	var calls atomic.Int64
	ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		upstream.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	hc := &client.HTTP{
		URL:    ts.URL,
		Client: ts.Client(),
	}
	cfg := Config{
		ListenAddr:    testHost,
		ControllerURL: ts.URL,
		Token:         testOwnerToken,
		Logger:        logger,
	}
	for _, m := range mutate {
		m(&cfg)
	}
	srv, err := newServerWithClient(cfg, testHost, hc)
	if err != nil {
		t.Fatalf("newServerWithClient: %v", err)
	}
	return &testBFF{srv: srv, handler: srv.Handler(), logs: &logBuf, upstream: &calls, ts: ts}
}

type reqOpts struct {
	body    string
	origin  string
	sfs     string
	csrf    string
	cookie  *http.Cookie
	ctype   string
	rawHost string
}

func (b *testBFF) do(method, target string, o reqOpts) *httptest.ResponseRecorder {
	var body io.Reader
	if o.body != "" {
		body = strings.NewReader(o.body)
	}
	r := httptest.NewRequest(method, target, body)
	r.Host = testHost
	if o.rawHost != "" {
		r.Host = o.rawHost
	}
	if o.body != "" {
		ct := o.ctype
		if ct == "" {
			ct = "application/json"
		}
		r.Header.Set("Content-Type", ct)
	}
	if o.origin != "" {
		r.Header.Set("Origin", o.origin)
	}
	if o.sfs != "" {
		r.Header.Set("Sec-Fetch-Site", o.sfs)
	}
	if o.csrf != "" {
		r.Header.Set(CSRFHeaderName, o.csrf)
	}
	if o.cookie != nil {
		r.AddCookie(o.cookie)
	}
	w := httptest.NewRecorder()
	b.handler.ServeHTTP(w, r)
	return w
}

func launchTokenOf(t *testing.T, launchURL string) string {
	t.Helper()
	prefix := "http://" + testHost + "/#" + LaunchFragmentKey + "="
	if !strings.HasPrefix(launchURL, prefix) {
		t.Fatalf("unexpected launch URL shape %q", launchURL)
	}
	tok := strings.TrimPrefix(launchURL, prefix)
	if len(tok) != 64 {
		t.Fatalf("launch token must be 32 random bytes in hex, got %d chars", len(tok))
	}
	return tok
}

func sessionCookieFrom(rr *httptest.ResponseRecorder) *http.Cookie {
	for _, c := range rr.Result().Cookies() {
		if c.Name == SessionCookieName {
			return c
		}
	}
	return nil
}

// exchange mints a browser session the way the SPA does and returns the
// session cookie and CSRF token.
func (b *testBFF) exchange(t *testing.T) (*http.Cookie, string) {
	t.Helper()
	tok := launchTokenOf(t, b.srv.LaunchURL())
	rr := b.do("POST", "/api/auth/exchange", reqOpts{body: `{"launch_token":"` + tok + `"}`, origin: testOrigin, sfs: "same-origin"})
	if rr.Code != 200 {
		t.Fatalf("exchange status=%d body=%s", rr.Code, rr.Body.String())
	}
	var out struct {
		Authenticated bool   `json:"authenticated"`
		CSRFToken     string `json:"csrf_token"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &out); err != nil || !out.Authenticated || out.CSRFToken == "" {
		t.Fatalf("unexpected exchange body %s (%v)", rr.Body.String(), err)
	}
	c := sessionCookieFrom(rr)
	if c == nil || !c.HttpOnly || c.SameSite != http.SameSiteStrictMode || c.Path != "/" {
		t.Fatalf("invalid session cookie: %+v", c)
	}
	return c, out.CSRFToken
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
		"127.0.0.2:18080",
		"127.1.2.3:18080",
		"127.0.0.1:+80",
		"127.0.0.1:-1",
		"127.0.0.1:",
		"127.0.0.1:0x50",
		"127.0.0.1:080800",
		"[0:0:0:0:0:0:0:1]:18080",
		"[::ffff:127.0.0.1]:18080",
	} {
		if _, err := ParseLoopbackListen(bad); err == nil {
			t.Fatalf("expected non-loopback/invalid listen %q to fail", bad)
		}
	}
	for good, want := range map[string]string{
		"127.0.0.1:18080": "127.0.0.1:18080",
		"127.0.0.1:0":     "127.0.0.1:0",
		"127.0.0.1:08080": "127.0.0.1:8080",
		"[::1]:18080":     "[::1]:18080",
	} {
		got, err := ParseLoopbackListen(good)
		if err != nil || got != want {
			t.Fatalf("ParseLoopbackListen(%q) = %q, %v; want %q", good, got, err, want)
		}
	}
	for _, bad := range []string{
		"http://0.0.0.0:5173",
		"http://localhost:5173",
		"http://127.0.0.2:5173",
		"http://127.0.0.1",
		"http://127.0.0.1:0",
		"http://user@127.0.0.1:5173",
	} {
		if _, err := ParseLoopbackProxyURL(bad); err == nil {
			t.Fatalf("expected dev proxy %q to fail", bad)
		}
	}
	for _, good := range []string{"http://127.0.0.1:5173", "http://[::1]:5173"} {
		if _, err := ParseLoopbackProxyURL(good); err != nil {
			t.Fatalf("expected loopback dev proxy %q to succeed: %v", good, err)
		}
	}
}

// A local process that can reach the loopback port but never saw the launch
// URL (for example a sandboxed agent without file access) must get 401 and
// cause zero Controller calls, even when it forges browser headers.
func TestUnauthenticatedLocalProcessGetsNoSessionOrUpstreamAccess(t *testing.T) {
	var launched []string
	var launchedMu sync.Mutex
	b := newTestBFF(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"approval_id":"P1","state":"APPROVED"}`))
	}), func(c *Config) {
		c.OnLaunchURL = func(u string) {
			launchedMu.Lock()
			launched = append(launched, u)
			launchedMu.Unlock()
		}
	})
	forged := reqOpts{origin: testOrigin, sfs: "same-origin", csrf: "guessed-csrf"}

	// Static SPA assets load without minting a session.
	rr := b.do("GET", "/", reqOpts{})
	if rr.Code != 200 || sessionCookieFrom(rr) != nil {
		t.Fatalf("GET / status=%d cookie=%v; static assets must not mint a session", rr.Code, sessionCookieFrom(rr))
	}
	for _, h := range []string{"Content-Security-Policy", "X-Content-Type-Options", "X-Frame-Options"} {
		if rr.Header().Get(h) == "" {
			t.Fatalf("missing %s on GET /", h)
		}
	}

	// Bootstrap without a session returns 401, no cookie, and no CSRF token.
	rr = b.do("GET", "/api/bootstrap", forged)
	if rr.Code != 401 || sessionCookieFrom(rr) != nil || strings.Contains(rr.Body.String(), "csrf") ||
		!strings.Contains(rr.Body.String(), `"UNAUTHENTICATED"`) {
		t.Fatalf("unauthenticated bootstrap: status=%d body=%s", rr.Code, rr.Body.String())
	}

	// Forged Origin + Sec-Fetch-Site cannot approve, read, or mutate anything.
	approve := forged
	approve.body = `{"note":"self-approve"}`
	if rr = b.do("POST", "/api/approvals/P1/approve", approve); rr.Code != 401 {
		t.Fatalf("forged approve got %d body=%s", rr.Code, rr.Body.String())
	}
	for _, target := range []string{"/api/overview", "/api/jobs", "/api/approvals", "/api/jobs/J1/artifacts/R1/content", "/api/unknown"} {
		if rr = b.do("GET", target, forged); rr.Code != 401 {
			t.Fatalf("GET %s without session got %d", target, rr.Code)
		}
	}
	bogus := forged
	bogus.cookie = &http.Cookie{Name: SessionCookieName, Value: "forged-session-value"}
	if rr = b.do("GET", "/api/bootstrap", bogus); rr.Code != 401 {
		t.Fatalf("forged session cookie got %d", rr.Code)
	}

	// Health stays public and carries nothing sensitive.
	if rr = b.do("GET", "/api/health", reqOpts{}); rr.Code != 200 || strings.Contains(rr.Body.String(), "csrf") {
		t.Fatalf("health status=%d body=%s", rr.Code, rr.Body.String())
	}

	// Wrong, empty, and malformed launch tokens are rejected.
	for _, body := range []string{
		`{"launch_token":"` + strings.Repeat("0", 64) + `"}`,
		`{"launch_token":""}`,
		`{"launch_token":"short"}`,
		`{"launch_token":"x","extra":1}`,
	} {
		rr = b.do("POST", "/api/auth/exchange", reqOpts{body: body, origin: testOrigin, sfs: "same-origin"})
		if rr.Code != 401 && rr.Code != 400 {
			t.Fatalf("bad exchange %s got %d", body, rr.Code)
		}
		if sessionCookieFrom(rr) != nil {
			t.Fatalf("bad exchange %s minted a cookie", body)
		}
	}

	if n := b.upstream.Load(); n != 0 {
		t.Fatalf("unauthenticated requests reached the Controller %d times", n)
	}

	// A cross-site exchange is refused before the token is checked or consumed.
	firstURL := b.srv.LaunchURL()
	tok := launchTokenOf(t, firstURL)
	if rr = b.do("POST", "/api/auth/exchange", reqOpts{body: `{"launch_token":"` + tok + `"}`, origin: "http://evil.example", sfs: "cross-site"}); rr.Code != 403 {
		t.Fatalf("cross-site exchange got %d", rr.Code)
	}
	if rr = b.do("POST", "/api/auth/exchange", reqOpts{body: `{"launch_token":"` + tok + `"}`}); rr.Code != 403 {
		t.Fatalf("exchange without Origin or Sec-Fetch-Site got %d", rr.Code)
	}

	// The real launch token mints the session exactly once, then rotates.
	cookie, csrf := b.exchange(t)
	if rr = b.do("POST", "/api/auth/exchange", reqOpts{body: `{"launch_token":"` + tok + `"}`, origin: testOrigin, sfs: "same-origin"}); rr.Code != 401 {
		t.Fatalf("replayed launch token got %d", rr.Code)
	}
	launchedMu.Lock()
	if len(launched) != 1 || launched[0] == firstURL || launched[0] != b.srv.LaunchURL() {
		t.Fatalf("expected one rotated launch URL announcement, got %q", launched)
	}
	launchedMu.Unlock()

	// With the cookie, bootstrap returns the same CSRF token for every tab.
	rr = b.do("GET", "/api/bootstrap", reqOpts{cookie: cookie})
	var boot struct {
		CSRFToken string `json:"csrf_token"`
	}
	if rr.Code != 200 || json.Unmarshal(rr.Body.Bytes(), &boot) != nil || boot.CSRFToken != csrf || sessionCookieFrom(rr) != nil {
		t.Fatalf("authenticated bootstrap status=%d body=%s", rr.Code, rr.Body.String())
	}
	if rr = b.do("POST", "/api/approvals/P1/approve", reqOpts{body: `{}`, origin: testOrigin, sfs: "same-origin", csrf: csrf, cookie: cookie}); rr.Code != 200 {
		t.Fatalf("authenticated approve got %d body=%s", rr.Code, rr.Body.String())
	}

	logs := b.logs.String()
	for _, secret := range []string{tok, launchTokenOf(t, b.srv.LaunchURL()), cookie.Value, csrf, testOwnerToken} {
		if strings.Contains(logs, secret) {
			t.Fatalf("secret leaked into BFF logs: %s", logs)
		}
	}
}

func TestHostCSRFOriginAndTokenIsolation(t *testing.T) {
	var lastAuth, lastTrace, lastKey string
	var mu sync.Mutex
	artifactBody := "hello diagnostic\n"
	artSum := sha256.Sum256([]byte(artifactBody))
	artSHA := hex.EncodeToString(artSum[:])

	upstream := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		lastAuth = r.Header.Get("Authorization")
		lastTrace = r.Header.Get("X-Fabric-Trace-Id")
		lastKey = r.Header.Get("Idempotency-Key")
		mu.Unlock()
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

	b := newTestBFF(t, upstream)

	// 1. DNS-rebinding Host header rejected on HTML, API, and the exchange.
	for _, target := range []string{"/", "/api/bootstrap", "/api/health"} {
		if rr := b.do("GET", target, reqOpts{rawHost: "evil.example.com:18080"}); rr.Code != 403 {
			t.Fatalf("expected 403 for Host rebinding on %s, got %d", target, rr.Code)
		}
	}
	tok := launchTokenOf(t, b.srv.LaunchURL())
	if rr := b.do("POST", "/api/auth/exchange", reqOpts{rawHost: "evil.example.com:18080", body: `{"launch_token":"` + tok + `"}`, origin: testOrigin, sfs: "same-origin"}); rr.Code != 403 {
		t.Fatalf("expected 403 for rebinding exchange, got %d", rr.Code)
	}

	// 2. HTML sets strict security headers and never embeds the Controller token.
	rr := b.do("GET", "/", reqOpts{})
	if rr.Code != 200 {
		t.Fatalf("GET / status=%d", rr.Code)
	}
	if rr.Header().Get("Content-Security-Policy") != ContentSecurityValue {
		t.Fatalf("unexpected CSP: %q", rr.Header().Get("Content-Security-Policy"))
	}
	if rr.Header().Get("X-Content-Type-Options") != "nosniff" || rr.Header().Get("X-Frame-Options") != "DENY" {
		t.Fatal("missing nosniff or X-Frame-Options header")
	}
	if strings.Contains(rr.Body.String(), testOwnerToken) {
		t.Fatal("raw Controller token leaked into HTML")
	}

	// 3. The launch exchange mints the session; bootstrap returns capability flags, never the Controller token.
	sessionCookie, csrf := b.exchange(t)
	rr = b.do("GET", "/api/bootstrap", reqOpts{cookie: sessionCookie})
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
	if boot.CSRFToken != csrf || boot.Capabilities["jobs_list"] != "unsupported" || boot.Capabilities["approvals"] != "forbidden" {
		t.Fatalf("unexpected bootstrap payload: %+v", boot)
	}

	// 4. Error body containing raw token is redacted before leaving BFF.
	rr = b.do("GET", "/api/approvals", reqOpts{cookie: sessionCookie})
	if rr.Code != 403 || strings.Contains(rr.Body.String(), testOwnerToken) {
		t.Fatalf("expected redacted 403, got %d body=%s", rr.Code, rr.Body.String())
	}

	// 5. :step13 Controller 404 on /v1/jobs maps cleanly to JOBS_LIST_UNSUPPORTED.
	rr = b.do("GET", "/api/jobs", reqOpts{cookie: sessionCookie})
	if rr.Code != 404 || !strings.Contains(rr.Body.String(), "JOBS_LIST_UNSUPPORTED") {
		t.Fatalf("expected JOBS_LIST_UNSUPPORTED, got %d body=%s", rr.Code, rr.Body.String())
	}

	// 6. Non-loopback service host is sanitized to loopback.
	rr = b.do("GET", "/api/services", reqOpts{cookie: sessionCookie})
	if rr.Code != 200 || strings.Contains(rr.Body.String(), "0.0.0.0") {
		t.Fatalf("expected sanitized loopback service host, got %d body=%s", rr.Code, rr.Body.String())
	}

	// 7. Mutations fail closed on bad Origin, cross-site Sec-Fetch-Site, missing CSRF (403) and missing session (401).
	post := func(origin, sfs, csrfVal string, withCookie bool) *httptest.ResponseRecorder {
		o := reqOpts{body: `{"note":"ok"}`, origin: origin, sfs: sfs, csrf: csrfVal}
		if withCookie {
			o.cookie = sessionCookie
		}
		return b.do("POST", "/api/approvals/P1/approve", o)
	}
	if w := post("http://evil.example.com", "same-origin", csrf, true); w.Code != 403 {
		t.Fatalf("bad Origin got %d", w.Code)
	}
	if w := post(testOrigin, "cross-site", csrf, true); w.Code != 403 {
		t.Fatalf("cross-site Sec-Fetch-Site got %d", w.Code)
	}
	if w := post("", "", csrf, true); w.Code != 403 {
		t.Fatalf("missing Origin and Sec-Fetch-Site got %d", w.Code)
	}
	if w := post(testOrigin, "same-origin", "", true); w.Code != 403 {
		t.Fatalf("missing CSRF got %d", w.Code)
	}
	if w := post(testOrigin, "same-origin", "wrong-csrf", true); w.Code != 403 {
		t.Fatalf("wrong CSRF got %d", w.Code)
	}
	if w := post(testOrigin, "same-origin", csrf, false); w.Code != 401 {
		t.Fatalf("missing session cookie got %d", w.Code)
	}

	// Valid mutation forwards Bearer token server-side, fresh trace ID, and generated Idempotency-Key.
	okResp := post(testOrigin, "same-origin", csrf, true)
	if okResp.Code != 200 {
		t.Fatalf("valid approve got %d body=%s", okResp.Code, okResp.Body.String())
	}
	mu.Lock()
	if lastAuth != "Bearer "+testOwnerToken || !strings.HasPrefix(lastTrace, "tr_") || lastKey == "" {
		t.Fatalf("unexpected upstream headers auth_set=%t trace=%q key=%q", lastAuth != "", lastTrace, lastKey)
	}
	mu.Unlock()

	// 8. Classic job submit blocks non-classic workloads.
	rr = b.do("POST", "/api/jobs", reqOpts{body: `{"command_id":"go-test","arguments":[]}`, origin: testOrigin, sfs: "same-origin", csrf: csrf, cookie: sessionCookie})
	if rr.Code != 400 {
		t.Fatalf("expected 400 for go-test via classic BFF submit, got %d", rr.Code)
	}

	// 9. Artifact preview marks untrusted_data=true and carries the trace ID upstream; download forces safe attachment + octet-stream.
	mu.Lock()
	lastTrace = ""
	mu.Unlock()
	rr = b.do("GET", "/api/jobs/J1/artifacts/R1/preview?offset=0&length=5", reqOpts{cookie: sessionCookie})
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
	mu.Lock()
	if !strings.HasPrefix(lastTrace, "tr_") {
		t.Fatalf("ReadArtifactRange did not send X-Fabric-Trace-Id (got %q)", lastTrace)
	}
	mu.Unlock()

	rr = b.do("GET", "/api/jobs/J1/artifacts/R1/content", reqOpts{cookie: sessionCookie})
	rawDL, _ := io.ReadAll(rr.Body)
	if rr.Code != 200 || rr.Header().Get("Content-Type") != "application/octet-stream" ||
		!strings.HasPrefix(rr.Header().Get("Content-Disposition"), "attachment;") ||
		strings.Contains(rr.Header().Get("Content-Disposition"), "..") ||
		string(rawDL) != artifactBody {
		t.Fatalf("unsafe download response code=%d ct=%q cd=%q", rr.Code, rr.Header().Get("Content-Type"), rr.Header().Get("Content-Disposition"))
	}

	// 10. Logs never contain the raw Controller token, CSRF token, session, or launch token.
	logs := b.logs.String()
	for _, secret := range []string{testOwnerToken, csrf, sessionCookie.Value, tok} {
		if strings.Contains(logs, secret) {
			t.Fatalf("secret leaked into BFF logs: %s", logs)
		}
	}
}

func TestUpstreamErrorMapping(t *testing.T) {
	b := newTestBFF(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/v1/devices":
			w.WriteHeader(401)
			_, _ = w.Write([]byte(`{"code":"UNAUTHENTICATED","message":"Bearer ` + testOwnerToken + ` revoked","request_id":"rq_401"}`))
		case r.URL.Path == "/v1/jobs/J1/resume":
			w.WriteHeader(409)
			_, _ = w.Write([]byte(`{"code":"FAILED_PRECONDITION","message":"job is not paused","retryable":false,"request_id":"rq_409","guidance":"retry with ` + testOwnerToken + `"}`))
		case r.URL.Path == "/v1/services":
			w.WriteHeader(503)
			_, _ = w.Write([]byte(`{"code":"UNAVAILABLE","message":"database unavailable","retryable":true,"request_id":"rq_503"}`))
		default:
			w.WriteHeader(404)
			_, _ = w.Write([]byte(`{"code":"NOT_FOUND","message":"not found"}`))
		}
	}))
	cookie, csrf := b.exchange(t)

	type apiErr struct {
		Code      string `json:"code"`
		Message   string `json:"message"`
		Retryable bool   `json:"retryable"`
		RequestID string `json:"request_id"`
		Guidance  string `json:"guidance"`
	}
	decode := func(rr *httptest.ResponseRecorder) apiErr {
		t.Helper()
		var e apiErr
		if err := json.Unmarshal(rr.Body.Bytes(), &e); err != nil {
			t.Fatalf("decode %s: %v", rr.Body.String(), err)
		}
		if strings.Contains(rr.Body.String(), testOwnerToken) {
			t.Fatalf("owner token leaked in error body %s", rr.Body.String())
		}
		return e
	}

	// Upstream 401 keeps its status but a distinct code from the BFF session 401.
	rr := b.do("GET", "/api/devices", reqOpts{cookie: cookie})
	if e := decode(rr); rr.Code != 401 || e.Code != "CONTROLLER_UNAUTHENTICATED" || e.RequestID != "rq_401" || e.Retryable {
		t.Fatalf("upstream 401 mapped to %d %+v", rr.Code, e)
	}

	// Upstream 409 passes through with request ID and a redacted guidance string.
	rr = b.do("POST", "/api/jobs/J1/resume", reqOpts{body: `{}`, origin: testOrigin, sfs: "same-origin", csrf: csrf, cookie: cookie})
	if e := decode(rr); rr.Code != 409 || e.Code != "FAILED_PRECONDITION" || e.RequestID != "rq_409" || !strings.Contains(e.Guidance, "[REDACTED]") {
		t.Fatalf("upstream 409 mapped to %d %+v", rr.Code, e)
	}

	// Upstream 503 stays retryable.
	rr = b.do("GET", "/api/services", reqOpts{cookie: cookie})
	if e := decode(rr); rr.Code != 503 || e.Code != "UNAVAILABLE" || !e.Retryable || e.RequestID != "rq_503" {
		t.Fatalf("upstream 503 mapped to %d %+v", rr.Code, e)
	}

	// A Controller that cannot be reached maps to a retryable 503.
	b.ts.Close()
	rr = b.do("GET", "/api/devices", reqOpts{cookie: cookie})
	if e := decode(rr); rr.Code != 503 || e.Code != "UNAVAILABLE" || !e.Retryable {
		t.Fatalf("unreachable Controller mapped to %d %+v", rr.Code, e)
	}
}

func TestArtifactDownloadVerifiesBytesAndBoundsConcurrency(t *testing.T) {
	recorded := "expected artifact bytes"
	sum := sha256.Sum256([]byte(recorded))
	digest := hex.EncodeToString(sum[:])
	tampered := "tampered artifact bytes" // same length, different content
	b := newTestBFF(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/jobs/J1/artifacts/R1", "/v1/jobs/J1/artifacts/R2":
			w.Header().Set("Content-Type", "application/json")
			id := strings.TrimPrefix(r.URL.Path, "/v1/jobs/J1/artifacts/")
			_, _ = w.Write([]byte(`{"artifact_id":"` + id + `","job_id":"J1","attempt_id":"A1","name":"out.txt","media_type":"text/plain","size":23,"sha256":"` + digest + `","created_at":"2026-12-30T10:00:00Z","expires_at":"2026-12-31T10:00:00Z","expired":false}`))
		case "/v1/jobs/J1/artifacts/R1/content":
			// Honest digest header, corrupted body: only hashing the bytes catches it.
			w.Header().Set("X-Content-SHA256", digest)
			_, _ = w.Write([]byte(tampered))
		case "/v1/jobs/J1/artifacts/R2/content":
			w.Header().Set("X-Content-SHA256", digest)
			_, _ = w.Write([]byte(recorded))
		default:
			w.WriteHeader(404)
		}
	}))
	cookie, _ := b.exchange(t)

	if rr := b.do("GET", "/api/jobs/J1/artifacts/R1/content", reqOpts{cookie: cookie}); rr.Code != 502 || !strings.Contains(rr.Body.String(), "INTEGRITY_ERROR") {
		t.Fatalf("tampered download got %d body=%s", rr.Code, rr.Body.String())
	}
	if rr := b.do("GET", "/api/jobs/J1/artifacts/R1/preview", reqOpts{cookie: cookie}); rr.Code != 502 || !strings.Contains(rr.Body.String(), "INTEGRITY_ERROR") {
		t.Fatalf("tampered full preview got %d body=%s", rr.Code, rr.Body.String())
	}
	if rr := b.do("GET", "/api/jobs/J1/artifacts/R2/content", reqOpts{cookie: cookie}); rr.Code != 200 || rr.Body.String() != recorded {
		t.Fatalf("verified download got %d body=%q", rr.Code, rr.Body.String())
	}

	// With every download slot busy, a new download is refused without touching the Controller.
	for range MaxConcurrentDLs {
		b.srv.downloads <- struct{}{}
	}
	before := b.upstream.Load()
	rr := b.do("GET", "/api/jobs/J1/artifacts/R2/content", reqOpts{cookie: cookie})
	if rr.Code != 429 || !strings.Contains(rr.Body.String(), `"retryable":true`) || b.upstream.Load() != before {
		t.Fatalf("saturated download got %d body=%s upstream_delta=%d", rr.Code, rr.Body.String(), b.upstream.Load()-before)
	}
	for range MaxConcurrentDLs {
		<-b.srv.downloads
	}
	if rr := b.do("GET", "/api/jobs/J1/artifacts/R2/content", reqOpts{cookie: cookie}); rr.Code != 200 {
		t.Fatalf("download after slots freed got %d", rr.Code)
	}
}

func TestTokenProviderRotationAndRedaction(t *testing.T) {
	const tokA = "rotating-owner-token-AAAA-1111"
	const tokB = "rotating-owner-token-BBBB-2222"
	var mu sync.Mutex
	current := tokA
	providerErr := false
	var seenAuth []string
	b := newTestBFF(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seenAuth = append(seenAuth, r.Header.Get("Authorization"))
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(403)
		_, _ = w.Write([]byte(`{"code":"FORBIDDEN","message":"tokens ` + tokA + ` and ` + tokB + `","guidance":"` + tokA + `"}`))
	}), func(c *Config) {
		c.Token = ""
		c.TokenProvider = func() (string, error) {
			mu.Lock()
			defer mu.Unlock()
			if providerErr {
				return "", io.ErrUnexpectedEOF
			}
			return current, nil
		}
	})
	cookie, _ := b.exchange(t)

	b.do("GET", "/api/devices", reqOpts{cookie: cookie})
	mu.Lock()
	current = tokB
	mu.Unlock()
	rr := b.do("GET", "/api/devices", reqOpts{cookie: cookie})
	mu.Lock()
	if len(seenAuth) != 2 || seenAuth[0] != "Bearer "+tokA || seenAuth[1] != "Bearer "+tokB {
		t.Fatalf("token rotation not picked up per request: %q", seenAuth)
	}
	mu.Unlock()
	if body := rr.Body.String(); strings.Contains(body, tokA) || strings.Contains(body, tokB) {
		t.Fatalf("rotated tokens not redacted: %s", body)
	}

	mu.Lock()
	providerErr = true
	mu.Unlock()
	before := b.upstream.Load()
	rr = b.do("GET", "/api/devices", reqOpts{cookie: cookie})
	if rr.Code != 503 || !strings.Contains(rr.Body.String(), "credential source unreadable") || b.upstream.Load() != before {
		t.Fatalf("unreadable credential source got %d body=%s", rr.Code, rr.Body.String())
	}
}

func TestOverviewPartsSkipForbiddenCapabilities(t *testing.T) {
	var mu sync.Mutex
	paths := map[string]int{}
	b := newTestBFF(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths[r.URL.Path]++
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/devices":
			_, _ = w.Write([]byte(`{"devices":[]}`))
		case "/v1/services":
			_, _ = w.Write([]byte(`{"services":[]}`))
		default:
			w.WriteHeader(403)
			_, _ = w.Write([]byte(`{"code":"FORBIDDEN","message":"missing scope"}`))
		}
	}))
	cookie, _ := b.exchange(t)

	rr := b.do("GET", "/api/overview?parts=devices,services", reqOpts{cookie: cookie})
	if rr.Code != 200 || strings.Contains(rr.Body.String(), "FORBIDDEN") {
		t.Fatalf("filtered overview got %d body=%s", rr.Code, rr.Body.String())
	}
	mu.Lock()
	if len(paths) != 2 || paths["/v1/devices"] != 1 || paths["/v1/services"] != 1 {
		t.Fatalf("filtered overview called %v", paths)
	}
	mu.Unlock()
	for _, bad := range []string{"devices,secrets", "devices,", ",", "DEVICES"} {
		if rr := b.do("GET", "/api/overview?parts="+bad, reqOpts{cookie: cookie}); rr.Code != 400 {
			t.Fatalf("parts=%q got %d", bad, rr.Code)
		}
	}
	before := b.upstream.Load()
	if rr := b.do("GET", "/api/overview", reqOpts{cookie: cookie}); rr.Code != 200 || b.upstream.Load()-before != int64(len(overviewParts)) {
		t.Fatalf("unfiltered overview got %d with %d upstream calls", rr.Code, b.upstream.Load()-before)
	}
}

func TestNewServerRequiresReadableCredential(t *testing.T) {
	hc := &client.HTTP{URL: "https://127.0.0.1:1", Client: http.DefaultClient}
	if _, err := newServerWithClient(Config{TokenProvider: func() (string, error) { return "", io.EOF }}, testHost, hc); err == nil {
		t.Fatal("expected unreadable token provider to fail at startup")
	}
	if _, err := NewServer(Config{ListenAddr: testHost, ControllerURL: "https://127.0.0.1:1"}); err == nil {
		t.Fatal("expected missing credentials to fail")
	}
}
