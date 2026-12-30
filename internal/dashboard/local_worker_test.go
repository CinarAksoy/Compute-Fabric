package dashboard

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/localcontrol"
)

func exchangeSession(t *testing.T, b *testBFF) (*http.Cookie, string) {
	t.Helper()
	launch := b.srv.LaunchURL()
	const marker = "#launch="
	idx := bytes.Index([]byte(launch), []byte(marker))
	if idx < 0 {
		t.Fatalf("missing launch fragment in %q", launch)
	}
	tok := launch[idx+len(marker):]
	rec := b.do(http.MethodPost, "/api/auth/exchange", reqOpts{
		body:   `{"launch_token":"` + tok + `"}`,
		origin: testOrigin,
	})
	if rec.Code != 200 {
		t.Fatalf("exchange failed: %d %s", rec.Code, rec.Body.String())
	}
	var res struct {
		CSRFToken string `json:"csrf_token"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
		t.Fatal(err)
	}
	cookies := rec.Result().Cookies()
	if len(cookies) == 0 {
		t.Fatal("missing session cookie")
	}
	return cookies[0], res.CSRFToken
}

func TestLocalWorkerRoutesDisabledByDefault(t *testing.T) {
	b := newTestBFF(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
		_, _ = w.Write([]byte(`{}`))
	}))
	cookie, _ := exchangeSession(t, b)
	rec := b.do(http.MethodGet, "/api/local-worker/status", reqOpts{cookie: cookie})
	if rec.Code != 404 || !bytes.Contains(rec.Body.Bytes(), []byte("LOCAL_WORKER_DISABLED")) {
		t.Fatalf("expected 404 LOCAL_WORKER_DISABLED, got %d %s", rec.Code, rec.Body.String())
	}
}

func TestLocalWorkerRoutesAuthCSRFAndActions(t *testing.T) {
	dir := t.TempDir()
	now := time.Now().UTC()
	if err := localcontrol.WriteStatus(dir, localcontrol.StatusSnapshot{
		WorkerPID:      os.Getpid(),
		StartedAt:      now.Format(time.RFC3339Nano),
		DeviceID:       "W1",
		Connectivity:   localcontrol.ConnConnected,
		AdmissionState: localcontrol.StateReady,
		UpdatedAt:      now.Format(time.RFC3339Nano),
	}); err != nil {
		t.Fatal(err)
	}
	swept := false
	b := newTestBFF(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
		_, _ = w.Write([]byte(`{}`))
	}), func(c *Config) {
		c.LocalWorkerStateDir = dir
		c.LocalStopWait = 200 * time.Millisecond
		c.LocalServiceSweep = func(context.Context) ([]string, error) {
			swept = true
			return []string{"svc1"}, nil
		}
	})

	// Unauthenticated request rejected before touching Worker files.
	if rec := b.do(http.MethodGet, "/api/local-worker/status", reqOpts{}); rec.Code != 401 {
		t.Fatalf("expected 401 without session, got %d", rec.Code)
	}

	cookie, csrf := exchangeSession(t, b)

	// Missing CSRF on mutation rejected with 403.
	if rec := b.do(http.MethodPost, "/api/local-worker/policy", reqOpts{
		cookie: cookie,
		origin: testOrigin,
		body:   `{"version":1,"idle_only":true,"idle_threshold_seconds":120}`,
	}); rec.Code != 403 {
		t.Fatalf("expected 403 without CSRF, got %d", rec.Code)
	}

	// Foreign Origin rejected with 403.
	if rec := b.do(http.MethodPost, "/api/local-worker/pause", reqOpts{
		cookie: cookie,
		origin: "http://evil.example",
		csrf:   csrf,
		body:   `{"paused":true}`,
	}); rec.Code != 403 {
		t.Fatalf("expected 403 for foreign origin, got %d", rec.Code)
	}

	// Foreign Host rejected with 403.
	if rec := b.do(http.MethodGet, "/api/local-worker/status", reqOpts{
		cookie:  cookie,
		rawHost: "attacker.example:18080",
	}); rec.Code != 403 {
		t.Fatalf("expected 403 for foreign host, got %d", rec.Code)
	}

	// Reject invalid blocked_executables with path.
	if rec := b.do(http.MethodPost, "/api/local-worker/policy", reqOpts{
		cookie: cookie,
		origin: testOrigin,
		csrf:   csrf,
		body:   `{"version":1,"idle_only":true,"idle_threshold_seconds":120,"blocked_executables":["C:\\Windows\\notepad.exe"]}`,
	}); rec.Code != 400 {
		t.Fatalf("expected 400 for path in blocked_executables, got %d %s", rec.Code, rec.Body.String())
	}

	// Accept valid policy.json update.
	if rec := b.do(http.MethodPost, "/api/local-worker/policy", reqOpts{
		cookie: cookie,
		origin: testOrigin,
		csrf:   csrf,
		body:   `{"version":1,"idle_only":true,"idle_threshold_seconds":120,"cooldown_seconds":3,"quiet_hours":[{"start":"22:00","end":"07:00"}],"blocked_executables":["obs64.exe"]}`,
	}); rec.Code != 200 {
		t.Fatalf("expected 200 for valid policy, got %d %s", rec.Code, rec.Body.String())
	}
	pol, exists, perr := localcontrol.ReadPolicy(dir)
	if perr != nil || !exists || !pol.EffectiveIdleOnly() || pol.EffectiveThresholdSeconds() != 120 || len(pol.BlockedExecutables) != 1 {
		t.Fatalf("persisted policy mismatch: %+v exists=%v err=%v", pol, exists, perr)
	}

	// Pause and resume.
	if rec := b.do(http.MethodPost, "/api/local-worker/pause", reqOpts{
		cookie: cookie, origin: testOrigin, csrf: csrf, body: `{"paused":true,"checkpoint_running":true}`,
	}); rec.Code != 200 || !localcontrol.IsPaused(dir) {
		t.Fatalf("pause failed: %d %s", rec.Code, rec.Body.String())
	}
	if rec := b.do(http.MethodPost, "/api/local-worker/pause", reqOpts{
		cookie: cookie, origin: testOrigin, csrf: csrf, body: `{"paused":false}`,
	}); rec.Code != 200 || localcontrol.IsPaused(dir) {
		t.Fatalf("resume failed: %d %s", rec.Code, rec.Body.String())
	}

	// Emergency stop requires confirm=true.
	if rec := b.do(http.MethodPost, "/api/local-worker/stop", reqOpts{
		cookie: cookie, origin: testOrigin, csrf: csrf, body: `{"confirm":false}`,
	}); rec.Code != 400 {
		t.Fatalf("expected 400 without confirm=true, got %d", rec.Code)
	}
	// The status.json Worker PID (this test process) stays alive, so the stop
	// is reported as requested but not confirmed.
	srec := b.do(http.MethodPost, "/api/local-worker/stop", reqOpts{
		cookie: cookie, origin: testOrigin, csrf: csrf, body: `{"confirm":true}`,
	})
	if srec.Code != 200 || !swept || !localcontrol.IsStopped(dir) {
		t.Fatalf("emergency stop failed: %d %s swept=%v", srec.Code, srec.Body.String(), swept)
	}
	var stopRes struct {
		Status localcontrol.StatusView `json:"status"`
	}
	if err := json.Unmarshal(srec.Body.Bytes(), &stopRes); err != nil {
		t.Fatal(err)
	}
	if stopRes.Status.StopConfirmed || stopRes.Status.AdmissionState != localcontrol.StateStoppingEmergency {
		t.Fatalf("running Worker must not be reported stopped: %s", srec.Body.String())
	}

	// The Worker's final snapshot confirms the stop.
	if err := localcontrol.WriteStatus(dir, localcontrol.StatusSnapshot{
		WorkerPID:      os.Getpid(),
		AdmissionState: localcontrol.StateStoppedEmergency,
		UpdatedAt:      time.Now().UTC().Format(time.RFC3339Nano),
	}); err != nil {
		t.Fatal(err)
	}
	grec := b.do(http.MethodGet, "/api/local-worker/status", reqOpts{cookie: cookie})
	if grec.Code != 200 || !bytes.Contains(grec.Body.Bytes(), []byte(`"admission_state":"STOPPED_EMERGENCY"`)) || !bytes.Contains(grec.Body.Bytes(), []byte(`"stop_confirmed":true`)) {
		t.Fatalf("unexpected status response: %d %s", grec.Code, grec.Body.String())
	}
	if bytes.Contains(grec.Body.Bytes(), []byte(testOwnerToken)) {
		t.Fatalf("status leaked owner token")
	}
}

func newLocalWorkerBFF(t *testing.T, dir string) (*testBFF, *http.Cookie, string) {
	t.Helper()
	b := newTestBFF(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
		_, _ = w.Write([]byte(`{}`))
	}), func(c *Config) {
		c.LocalWorkerStateDir = dir
		c.LocalStopWait = 100 * time.Millisecond
	})
	cookie, csrf := exchangeSession(t, b)
	return b, cookie, csrf
}

func TestLocalWorkerPolicyRequiresJSONContentType(t *testing.T) {
	dir := t.TempDir()
	b, cookie, csrf := newLocalWorkerBFF(t, dir)
	for _, ct := range []string{"text/plain", "application/json; charset=latin1", "application/jsonx"} {
		rec := b.do(http.MethodPost, "/api/local-worker/policy", reqOpts{
			cookie: cookie, origin: testOrigin, csrf: csrf, ctype: ct,
			body: `{"version":1,"idle_threshold_seconds":120}`,
		})
		if rec.Code != 415 {
			t.Fatalf("Content-Type %q: expected 415, got %d %s", ct, rec.Code, rec.Body.String())
		}
	}
	if _, exists, _ := localcontrol.ReadPolicy(dir); exists {
		t.Fatal("policy.json written despite a rejected Content-Type")
	}
}

// C1: the Dashboard neither fabricates idle_only:false for a missing
// policy.json nor writes idle_only when the owner left it unset.
func TestLocalWorkerPolicyKeepsStartupIdleOnly(t *testing.T) {
	dir := t.TempDir()
	b, cookie, csrf := newLocalWorkerBFF(t, dir)
	grec := b.do(http.MethodGet, "/api/local-worker/status", reqOpts{cookie: cookie})
	if grec.Code != 200 || bytes.Contains(grec.Body.Bytes(), []byte(`"policy":`)) {
		t.Fatalf("missing policy.json must not be reported as a policy: %d %s", grec.Code, grec.Body.String())
	}
	rec := b.do(http.MethodPost, "/api/local-worker/policy", reqOpts{
		cookie: cookie, origin: testOrigin, csrf: csrf,
		body: `{"version":1,"quiet_hours":[{"start":"22:00","end":"07:00"}],"blocked_executables":[]}`,
	})
	if rec.Code != 200 {
		t.Fatalf("policy save failed: %d %s", rec.Code, rec.Body.String())
	}
	raw, err := os.ReadFile(filepath.Join(dir, localcontrol.PolicyFile))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte(`"idle_only"`)) || bytes.Contains(raw, []byte(`"idle_threshold_seconds"`)) {
		t.Fatalf("Dashboard save wrote fields the owner did not set: %s", raw)
	}
}

// Minor 1: local file errors reach the browser without filesystem paths.
func TestLocalWorkerErrorsOmitPaths(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{localcontrol.PolicyFile, localcontrol.PauseFile, localcontrol.StatusFile} {
		if err := os.Mkdir(filepath.Join(dir, name), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	b, cookie, _ := newLocalWorkerBFF(t, dir)
	rec := b.do(http.MethodGet, "/api/local-worker/status", reqOpts{cookie: cookie})
	if rec.Code != 200 {
		t.Fatalf("status failed: %d %s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	for _, key := range []string{`"policy_error"`, `"pause_error"`, `"status_error"`} {
		if !strings.Contains(body, key) {
			t.Fatalf("expected %s in %s", key, body)
		}
	}
	if strings.Contains(body, dir) || strings.Contains(body, strings.ReplaceAll(dir, `\`, `\\`)) {
		t.Fatalf("local-worker payload leaked the state directory path: %s", body)
	}
}
