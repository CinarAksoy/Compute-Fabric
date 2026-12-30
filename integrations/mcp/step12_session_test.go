package mcpserver

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// A saved session that the owner closes on the Controller must never block
// Step 11 go-test submissions, must be forgotten locally, and must not keep
// lending its trace to later tool calls.
func TestStep12StaleSavedSessionDoesNotBlockSubmits(t *testing.T) {
	type jobPost struct{ session, trace string }
	var (
		mu           sync.Mutex
		sessionState = "ACTIVE"
		posts        []jobPost
		nextJob      = 1
	)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		sessionBody := func() map[string]any {
			return map[string]any{
				"session_id": "AS7", "owner": "owner", "subject": "agent-s12",
				"project_alias": "calc-demo", "state": sessionState, "state_json": map[string]any{},
				"version": 1, "trace_id": "tr_00000000000000aa",
				"created_at": time.Now().UTC(), "updated_at": time.Now().UTC(), "expires_at": time.Now().UTC().Add(time.Hour),
			}
		}
		switch {
		case r.Method == "POST" && r.URL.Path == "/v1/agent-sessions":
			w.WriteHeader(201)
			_ = json.NewEncoder(w).Encode(sessionBody())
		case r.Method == "GET" && r.URL.Path == "/v1/agent-sessions/AS7":
			body := sessionBody()
			body["jobs"], body["approvals"], body["artifacts"] = []any{}, []any{}, []any{}
			body["usage_summary"] = map[string]any{"caller_reported": true}
			_ = json.NewEncoder(w).Encode(body)
		case r.Method == "POST" && r.URL.Path == "/v1/jobs":
			sid := r.Header.Get("X-Fabric-Session-Id")
			posts = append(posts, jobPost{session: sid, trace: r.Header.Get("X-Fabric-Trace-Id")})
			if sid != "" && sessionState != "ACTIVE" {
				w.WriteHeader(409)
				_ = json.NewEncoder(w).Encode(map[string]any{"code": "STATE_CONFLICT", "message": "Agent session is closed or expired.", "guidance": "do_not_retry"})
				return
			}
			w.WriteHeader(201)
			_ = json.NewEncoder(w).Encode(map[string]any{"job_id": "J" + strconv.Itoa(nextJob), "replayed": false})
			nextJob++
		default:
			w.WriteHeader(404)
		}
	}))
	defer srv.Close()

	cfg, _ := makeTestConfig(t, srv.URL, writeServerCAPEM(t, srv), "tok-s12-stale", map[string]ProjectConfig{
		"calc-demo": {Root: t.TempDir(), Preference: PreferenceAuto},
	})
	s, err := NewServer(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	sess, _ := connectInMemoryMCP(t, s)

	if res, text := callInMemoryTool(t, sess, "fabric_session", map[string]any{"action": "create", "operation_id": "stale-op-1", "project_alias": "calc-demo"}); res.IsError {
		t.Fatalf("create session failed: %s", text)
	}
	if rec, ok, _ := s.journal.LoadActiveSession(); !ok || rec.SessionID != "AS7" {
		t.Fatalf("expected AS7 saved locally, got %+v ok=%v", rec, ok)
	}

	// The owner closes AS7 on the Controller (for example with fabric sessions close AS7).
	mu.Lock()
	sessionState = "CLOSED"
	mu.Unlock()

	// go-test submission without session_id succeeds and carries no session header.
	res, text := callInMemoryTool(t, sess, "fabric_submit_tests", map[string]any{
		"project_alias": "calc-demo", "operation_id": "stale-gotest-1",
		"snapshot_id": "S1", "manifest_digest": strings.Repeat("a", 64),
		"profile_id": "go-test", "profile_version": 1, "profile_revision": strings.Repeat("b", 64),
		"target_os": "LINUX", "target_arch": "AMD64",
	})
	if res.IsError {
		t.Fatalf("go-test submit must not be blocked by a closed saved session: %s", text)
	}
	var testsOut SubmitTestsOutput
	_ = json.Unmarshal([]byte(text), &testsOut)
	if testsOut.JobID != "J1" {
		t.Fatalf("unexpected go-test submit output: %+v", testsOut)
	}

	// A batch submission that auto-attaches the dead saved session gets a clear
	// conflict, and the saved session is forgotten.
	batchArgs := map[string]any{"command_id": "batch", "operation_id": "stale-batch-1", "records": 1000, "timeout_seconds": 120}
	res, text = callInMemoryTool(t, sess, "fabric_submit_job", batchArgs)
	if !res.IsError || !strings.Contains(text, "STATE_CONFLICT") || !strings.Contains(text, "retry_same_operation") {
		t.Fatalf("expected STATE_CONFLICT with retry guidance for dead saved session, got %s", text)
	}
	if _, ok, _ := s.journal.LoadActiveSession(); ok {
		t.Fatal("dead saved session must be cleared after a session-bound 409")
	}

	// Retrying the same operation_id now submits without a session.
	res, text = callInMemoryTool(t, sess, "fabric_submit_job", batchArgs)
	if res.IsError {
		t.Fatalf("retry after clearing the dead session failed: %s", text)
	}
	var jobOut SubmitJobOutput
	_ = json.Unmarshal([]byte(text), &jobOut)
	if jobOut.JobID != "J2" || jobOut.SessionID != "" {
		t.Fatalf("unexpected retry output: %+v", jobOut)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(posts) != 3 || posts[0].session != "" || posts[1].session != "AS7" || posts[2].session != "" {
		t.Fatalf("unexpected session headers on job submissions: %+v", posts)
	}
	traces := map[string]bool{}
	for _, p := range posts {
		if !strings.HasPrefix(p.trace, "tr_") || p.trace == "tr_00000000000000aa" || traces[p.trace] {
			t.Fatalf("each tool call needs its own fresh trace, got %+v", posts)
		}
		traces[p.trace] = true
	}
}

// An agent token with sessions:write but no sessions:read cannot confirm the
// session state; a session-bound batch conflict must still clear it.
func TestStep12DeadSessionClearedWithoutSessionsRead(t *testing.T) {
	var (
		mu     sync.Mutex
		closed bool
		posts  []string
	)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == "POST" && r.URL.Path == "/v1/agent-sessions":
			w.WriteHeader(201)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"session_id": "AS9", "owner": "owner", "subject": "agent-s12", "state": "ACTIVE",
				"state_json": map[string]any{}, "version": 1,
				"created_at": time.Now().UTC(), "updated_at": time.Now().UTC(), "expires_at": time.Now().UTC().Add(time.Hour),
			})
		case r.Method == "GET" && r.URL.Path == "/v1/agent-sessions/AS9":
			w.WriteHeader(403)
			_ = json.NewEncoder(w).Encode(map[string]any{"code": "FORBIDDEN", "message": "Required scope is missing.", "guidance": "do_not_retry"})
		case r.Method == "POST" && r.URL.Path == "/v1/jobs":
			sid := r.Header.Get("X-Fabric-Session-Id")
			posts = append(posts, sid)
			if sid != "" && closed {
				w.WriteHeader(409)
				_ = json.NewEncoder(w).Encode(map[string]any{"code": "STATE_CONFLICT", "message": "Agent session is closed or expired.", "guidance": "do_not_retry"})
				return
			}
			w.WriteHeader(201)
			_ = json.NewEncoder(w).Encode(map[string]any{"job_id": "J1", "replayed": false})
		default:
			w.WriteHeader(404)
		}
	}))
	defer srv.Close()
	cfg, _ := makeTestConfig(t, srv.URL, writeServerCAPEM(t, srv), "tok-s12-noread", map[string]ProjectConfig{
		"calc-demo": {Root: t.TempDir(), Preference: PreferenceAuto},
	})
	s, err := NewServer(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	sess, _ := connectInMemoryMCP(t, s)
	if res, text := callInMemoryTool(t, sess, "fabric_session", map[string]any{"action": "create", "operation_id": "noread-op-1"}); res.IsError {
		t.Fatalf("create failed: %s", text)
	}
	mu.Lock()
	closed = true
	mu.Unlock()

	batchArgs := map[string]any{"command_id": "batch", "operation_id": "noread-batch-1", "records": 1000, "timeout_seconds": 120}
	if res, text := callInMemoryTool(t, sess, "fabric_submit_job", batchArgs); !res.IsError || !strings.Contains(text, "retry_same_operation") {
		t.Fatalf("expected STATE_CONFLICT with retry guidance, got %s", text)
	}
	if _, ok, _ := s.journal.LoadActiveSession(); ok {
		t.Fatal("dead saved session must be cleared even without sessions:read")
	}
	if res, text := callInMemoryTool(t, sess, "fabric_submit_job", batchArgs); res.IsError {
		t.Fatalf("retry without the dead session failed: %s", text)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(posts) != 2 || posts[0] != "AS9" || posts[1] != "" {
		t.Fatalf("unexpected session headers: %+v", posts)
	}
}

func TestStep12SessionRecoverAndGetForgetDeadSession(t *testing.T) {
	var (
		mu           sync.Mutex
		sessionState = "ACTIVE"
	)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		body := map[string]any{
			"session_id": "AS3", "owner": "owner", "subject": "agent-s12", "state": sessionState,
			"state_json": map[string]any{}, "version": 1,
			"created_at": time.Now().UTC(), "updated_at": time.Now().UTC(), "expires_at": time.Now().UTC().Add(time.Hour),
		}
		switch {
		case r.Method == "POST" && r.URL.Path == "/v1/agent-sessions":
			w.WriteHeader(201)
			_ = json.NewEncoder(w).Encode(body)
		case r.Method == "GET" && r.URL.Path == "/v1/agent-sessions/AS3":
			body["jobs"], body["approvals"], body["artifacts"] = []any{}, []any{}, []any{}
			body["usage_summary"] = map[string]any{"caller_reported": true}
			_ = json.NewEncoder(w).Encode(body)
		case r.Method == "GET" && r.URL.Path == "/v1/agent-sessions":
			_ = json.NewEncoder(w).Encode(map[string]any{"sessions": []any{}})
		default:
			w.WriteHeader(404)
		}
	}))
	defer srv.Close()
	cfg, _ := makeTestConfig(t, srv.URL, writeServerCAPEM(t, srv), "tok-s12-forget", map[string]ProjectConfig{
		"calc-demo": {Root: t.TempDir(), Preference: PreferenceAuto},
	})
	s, err := NewServer(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	sess, _ := connectInMemoryMCP(t, s)

	// recover finding nothing ACTIVE or IDLE forgets the saved session.
	if res, text := callInMemoryTool(t, sess, "fabric_session", map[string]any{"action": "create", "operation_id": "forget-op-1"}); res.IsError {
		t.Fatalf("create failed: %s", text)
	}
	res, text := callInMemoryTool(t, sess, "fabric_session", map[string]any{"action": "recover"})
	var recOut SessionOutput
	_ = json.Unmarshal([]byte(text), &recOut)
	if res.IsError || recOut.Recovered {
		t.Fatalf("expected recovered=false, got %s", text)
	}
	if _, ok, _ := s.journal.LoadActiveSession(); ok {
		t.Fatal("recover with no active session must clear the saved session")
	}

	// get returning EXPIRED forgets the saved session.
	if res, text := callInMemoryTool(t, sess, "fabric_session", map[string]any{"action": "create", "operation_id": "forget-op-2"}); res.IsError {
		t.Fatalf("create failed: %s", text)
	}
	mu.Lock()
	sessionState = "EXPIRED"
	mu.Unlock()
	if res, text := callInMemoryTool(t, sess, "fabric_session", map[string]any{"action": "get"}); res.IsError {
		t.Fatalf("get failed: %s", text)
	}
	if _, ok, _ := s.journal.LoadActiveSession(); ok {
		t.Fatal("get returning EXPIRED must clear the saved session")
	}
}
