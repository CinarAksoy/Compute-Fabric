package transport

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/CinarAksoy/Compute-Fabric/internal/identity"
)

func decodeLogLines(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var lines []map[string]any
	for _, raw := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		var m map[string]any
		if err := json.Unmarshal([]byte(raw), &m); err != nil {
			t.Fatalf("log line is not JSON: %q", raw)
		}
		lines = append(lines, m)
	}
	return lines
}

func TestRequestLogsCarryRouteAndIDsWithoutCredentials(t *testing.T) {
	const secret = "tok-super-secret-value"
	sum := sha256.Sum256([]byte(secret))
	var buf bytes.Buffer
	h := HTTP{
		Callers: identity.Callers{{Owner: "owner", Subject: "dash", Type: identity.CallerTypeStatic, Scopes: []string{"devices:read"}, Digest: hex.EncodeToString(sum[:])}},
		Logger:  slog.New(slog.NewJSONHandler(&buf, nil)),
	}
	srv := h.Handler()

	// Unauthenticated: route template, status, IDs; no raw path, query, or header values.
	req := httptest.NewRequest("GET", "/v1/jobs/J42?debug=leak-query", nil)
	req.Header.Set("Authorization", "Bearer wrong-"+secret)
	req.Header.Set("X-Fabric-Trace-Id", "tr_0123456789abcdef")
	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)

	// Authenticated but missing scope: owner and subject are recorded.
	req = httptest.NewRequest("GET", "/v1/jobs/J43", nil)
	req.Header.Set("Authorization", "Bearer "+secret)
	rr2 := httptest.NewRecorder()
	srv.ServeHTTP(rr2, req)

	// Invalid trace header is rejected before routing but still logged without echoing it.
	req = httptest.NewRequest("GET", "/v1/devices", nil)
	req.Header.Set("X-Fabric-Trace-Id", "bogus\r\ninjected")
	rr3 := httptest.NewRecorder()
	srv.ServeHTTP(rr3, req)

	out := buf.String()
	for _, leak := range []string{secret, "leak-query", "J42", "J43", "Bearer", "injected", "bogus"} {
		if strings.Contains(out, leak) {
			t.Fatalf("request log leaked %q: %s", leak, out)
		}
	}
	lines := decodeLogLines(t, &buf)
	if len(lines) != 3 {
		t.Fatalf("expected 3 log lines, got %d: %s", len(lines), out)
	}
	first, second, third := lines[0], lines[1], lines[2]
	if first["route"] != "GET /v1/jobs/{id}" || first["method"] != "GET" || first["status"] != float64(401) ||
		first["trace_id"] != "tr_0123456789abcdef" || first["request_id"] != rr.Header().Get("X-Request-Id") || first["owner"] != nil {
		t.Fatalf("unexpected unauthenticated log line: %v", first)
	}
	if _, ok := first["duration_ms"].(float64); !ok {
		t.Fatalf("missing duration_ms: %v", first)
	}
	if second["status"] != float64(403) || second["owner"] != "owner" || second["subject"] != "dash" ||
		second["trace_id"] != rr2.Header().Get("X-Fabric-Trace-Id") {
		t.Fatalf("unexpected authenticated log line: %v", second)
	}
	if third["route"] != "GET /v1/devices" || third["status"] != float64(400) || third["trace_id"] != nil {
		t.Fatalf("unexpected invalid-trace log line: %v", third)
	}
}

func TestRequestLoggingDisabledWithoutLogger(t *testing.T) {
	srv := HTTP{}.Handler()
	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, httptest.NewRequest("GET", "/v1/jobs/J1", nil))
	if rr.Code != 401 {
		t.Fatalf("expected 401 without credentials, got %d", rr.Code)
	}
}
