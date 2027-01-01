package transport

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"mime"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/CinarAksoy/Compute-Fabric/internal/demo"
	"github.com/CinarAksoy/Compute-Fabric/internal/identity"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	"github.com/CinarAksoy/Compute-Fabric/internal/store"
	"github.com/CinarAksoy/Compute-Fabric/internal/workspace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type HTTP struct {
	Store        *store.Store
	Callers      identity.Callers
	CallerSource identity.CallerSource
	Authority    *identity.Authority
	// Logger receives one structured line per request. Nil disables logging.
	Logger *slog.Logger
}

const (
	maxJobBodyBytes      = 16384
	maxSessionBodyBytes  = 32768
	maxManifestBodyBytes = 512 << 10
	maxBlobChunkBytes    = 1 << 20
)

type requestIDKey struct{}
type traceIDKey struct{}
type requestLogKey struct{}

// requestLogInfo collects the authenticated identity for the request log line.
type requestLogInfo struct {
	owner, subject string
}

// statusRecorder captures the response status for request logging.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	if r.status == 0 {
		r.status = code
	}
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.ResponseWriter.Write(b)
}

func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

// baseWriter returns the server's own ResponseWriter so http.MaxBytesReader
// can still mark oversized requests for connection close.
func baseWriter(w http.ResponseWriter) http.ResponseWriter {
	if rec, ok := w.(*statusRecorder); ok {
		return rec.ResponseWriter
	}
	return w
}

// logRequest emits route templates and identifiers only: never raw paths,
// query strings, headers, tokens, or bodies.
func (h HTTP) logRequest(mux *http.ServeMux, rec *statusRecorder, r *http.Request, info *requestLogInfo, start time.Time) {
	route := r.Pattern
	if route == "" {
		_, route = mux.Handler(r)
	}
	if route == "" {
		route = "unmatched"
	}
	status := rec.status
	if status == 0 {
		status = http.StatusOK
	}
	level := slog.LevelInfo
	if status >= 500 {
		level = slog.LevelWarn
	}
	attrs := []slog.Attr{
		slog.String("method", r.Method),
		slog.String("route", route),
		slog.Int("status", status),
		slog.Int64("duration_ms", time.Since(start).Milliseconds()),
		slog.String("request_id", rec.Header().Get("X-Request-Id")),
	}
	if tid := rec.Header().Get("X-Fabric-Trace-Id"); tid != "" {
		attrs = append(attrs, slog.String("trace_id", tid))
	}
	if info.owner != "" {
		attrs = append(attrs, slog.String("owner", info.owner), slog.String("subject", info.subject))
	}
	h.Logger.LogAttrs(context.Background(), level, "http request", attrs...)
}

func newRequestID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "req_" + hex.EncodeToString(b[:])
}

func requestID(w http.ResponseWriter) string {
	return w.Header().Get("X-Request-Id")
}

func traceID(w http.ResponseWriter) string {
	return w.Header().Get("X-Fabric-Trace-Id")
}

func (h HTTP) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/jobs", h.listJobs)
	mux.HandleFunc("POST /v1/jobs", h.submit)
	mux.HandleFunc("GET /v1/jobs/{id}", h.getJob)
	mux.HandleFunc("GET /v1/jobs/{id}/output", h.getJobOutput)
	mux.HandleFunc("POST /v1/jobs/{id}/pause", h.pauseJob)
	mux.HandleFunc("POST /v1/jobs/{id}/resume", h.resumeJob)
	mux.HandleFunc("POST /v1/jobs/{id}/cancel", h.cancelJob)
	mux.HandleFunc("POST /v1/approvals", h.requestApproval)
	mux.HandleFunc("GET /v1/approvals", h.listApprovals)
	mux.HandleFunc("GET /v1/approvals/{id}", h.getApproval)
	mux.HandleFunc("POST /v1/approvals/{id}/decision", h.decideApproval)
	mux.HandleFunc("POST /v1/approvals/{id}/revoke", h.revokeApproval)
	mux.HandleFunc("GET /v1/audit-events", h.listAuditEvents)
	mux.HandleFunc("POST /v1/agent-sessions", h.createAgentSession)
	mux.HandleFunc("GET /v1/agent-sessions", h.listAgentSessions)
	mux.HandleFunc("GET /v1/agent-sessions/{id}", h.getAgentSession)
	mux.HandleFunc("PATCH /v1/agent-sessions/{id}", h.updateAgentSession)
	mux.HandleFunc("POST /v1/agent-sessions/{id}/close", h.closeAgentSession)
	mux.HandleFunc("POST /v1/agent-sessions/{id}/usage", h.recordAgentSessionUsage)
	mux.HandleFunc("GET /v1/monitoring/summary", h.monitoringSummary)
	mux.HandleFunc("GET /v1/monitoring/jobs/{id}/timeline", h.jobTimeline)
	mux.HandleFunc("POST /v1/services", h.deployService)
	mux.HandleFunc("GET /v1/services", h.listServices)
	mux.HandleFunc("GET /v1/services/{id}", h.getService)
	mux.HandleFunc("POST /v1/services/{id}/stop", h.stopService)
	mux.HandleFunc("POST /v1/services/{id}/start", h.startService)
	mux.HandleFunc("GET /v1/services/{id}/events", h.listServiceEvents)
	mux.HandleFunc("GET /v1/devices", h.devices)
	mux.HandleFunc("POST /v1/enrollments", h.enroll)
	mux.HandleFunc("POST /v1/workspace-uploads", h.beginUpload)
	mux.HandleFunc("GET /v1/workspace-uploads/{id}", h.getUpload)
	mux.HandleFunc("DELETE /v1/workspace-uploads/{id}", h.cancelUpload)
	mux.HandleFunc("PATCH /v1/workspace-uploads/{id}/blobs/{digest}", h.uploadBlobChunk)
	mux.HandleFunc("POST /v1/workspace-uploads/{id}/commit", h.commitSnapshot)
	mux.HandleFunc("GET /v1/snapshots/{id}", h.getSnapshot)
	mux.HandleFunc("GET /v1/jobs/{id}/artifacts", h.listArtifacts)
	mux.HandleFunc("GET /v1/jobs/{id}/artifacts/{artifact_id}", h.getArtifact)
	mux.HandleFunc("GET /v1/jobs/{id}/artifacts/{artifact_id}/content", h.downloadArtifact)
	mux.HandleFunc("POST /v1/replays", h.createReplay)
	mux.HandleFunc("GET /v1/replays", h.listReplays)
	mux.HandleFunc("GET /v1/replays/{id}", h.getReplay)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		info := &requestLogInfo{}
		routed := r
		if h.Logger != nil {
			start := time.Now()
			rec := &statusRecorder{ResponseWriter: w}
			w = rec
			defer func() { h.logRequest(mux, rec, routed, info, start) }()
		}
		rid := newRequestID()
		w.Header().Set("X-Request-Id", rid)
		tid := ""
		if rawTraces := r.Header.Values("X-Fabric-Trace-Id"); len(rawTraces) > 1 {
			invalid(w)
			return
		} else if len(rawTraces) == 1 && rawTraces[0] != "" {
			if !scheduler.ValidTraceID(rawTraces[0]) {
				invalid(w)
				return
			}
			tid = rawTraces[0]
		} else {
			tid = scheduler.NewTraceID()
		}
		w.Header().Set("X-Fabric-Trace-Id", tid)
		timeout := 5 * time.Second
		if strings.Contains(r.URL.Path, "/blobs/") || strings.HasSuffix(r.URL.Path, "/content") {
			timeout = 30 * time.Second
		}
		ctx := context.WithValue(r.Context(), requestIDKey{}, rid)
		ctx = context.WithValue(ctx, traceIDKey{}, tid)
		ctx = context.WithValue(ctx, requestLogKey{}, info)
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		// ServeMux records the matched route template on this request.
		routed = r.WithContext(ctx)
		mux.ServeHTTP(w, routed)
	})
}
func writeJSON(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
}
func failure(w http.ResponseWriter, code int, kind, message string) {
	failureWithGuidance(w, code, kind, message, "")
}
func failureWithDescriptor(w http.ResponseWriter, code int, kind, message, guidance string, desc *store.ApprovalDescriptor) {
	if code == 401 {
		w.Header().Set("WWW-Authenticate", "Bearer")
	}
	payload := map[string]any{
		"code":      kind,
		"message":   message,
		"retryable": code == 503,
	}
	if rid := requestID(w); rid != "" {
		payload["request_id"] = rid
	}
	if guidance != "" {
		payload["guidance"] = guidance
	}
	if desc != nil {
		payload["approval_descriptor"] = desc
	}
	if code == 503 {
		payload["retry_after_seconds"] = 1
	}
	writeJSON(w, code, payload)
}
func failureWithGuidance(w http.ResponseWriter, code int, kind, message, guidance string) {
	failureWithDescriptor(w, code, kind, message, guidance, nil)
}
func invalid(w http.ResponseWriter) {
	failureWithGuidance(w, 400, "INVALID_ARGUMENT", "Invalid request fields.", "repair_inputs")
}
func handleError(w http.ResponseWriter, err error) {
	var appErr *store.ApprovalRequiredError
	if errors.As(err, &appErr) {
		failureWithDescriptor(w, 403, "APPROVAL_REQUIRED", appErr.Error(), "request_approval", appErr.Descriptor)
		return
	}
	switch {
	case errors.Is(err, store.ErrSessionLimit):
		failureWithGuidance(w, 409, "STATE_CONFLICT", "Active agent session limit reached; close an existing session first.", "do_not_retry")
		return
	case errors.Is(err, store.ErrSessionInactive):
		failureWithGuidance(w, 409, "STATE_CONFLICT", "Agent session is closed or expired; create or recover a session, or submit without one.", "do_not_retry")
		return
	case errors.Is(err, store.ErrExpired):
		failureWithGuidance(w, 410, "EXPIRED", "Resource has expired.", "repair_inputs")
		return
	case errors.Is(err, store.ErrQuotaExceeded):
		failureWithGuidance(w, 507, "QUOTA_EXCEEDED", "Storage quota exceeded.", "repair_inputs")
		return
	case errors.Is(err, store.ErrOffsetConflict):
		failure(w, 409, "OFFSET_CONFLICT", "Upload offset does not match or overlaps with conflicting bytes.")
		return
	case errors.Is(err, store.ErrIntegrity):
		failureWithGuidance(w, 422, "INTEGRITY_ERROR", "Uploaded content failed integrity verification.", "repair_inputs")
		return
	case errors.Is(err, store.ErrStorageUnavailable):
		failureWithGuidance(w, 503, "UNAVAILABLE", "Artifact storage is temporarily unavailable.", "wait")
		return
	}
	switch status.Code(err) {
	case codes.InvalidArgument:
		invalid(w)
	case codes.Unauthenticated:
		failure(w, 401, "UNAUTHENTICATED", "Valid credentials required.")
	case codes.PermissionDenied:
		failureWithGuidance(w, 403, "FORBIDDEN", "Required scope is missing.", "do_not_retry")
	case codes.NotFound:
		failure(w, 404, "NOT_FOUND", "Resource not found.")
	case codes.AlreadyExists:
		failure(w, 409, "IDEMPOTENCY_CONFLICT", "Submission key is already in use.")
	case codes.FailedPrecondition:
		failure(w, 409, "STATE_CONFLICT", "Resource cannot perform the requested transition in its current state.")
	default:
		failureWithGuidance(w, 503, "UNAVAILABLE", "Controller temporarily unavailable.", "wait")
	}
}
func bearer(r *http.Request) string {
	values := r.Header.Values("Authorization")
	if len(values) != 1 {
		return ""
	}
	parts := strings.Fields(values[0])
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
		return ""
	}
	return parts[1]
}
func (h HTTP) authenticate(r *http.Request) (identity.Caller, bool) {
	token := bearer(r)
	if token == "" {
		return identity.Caller{}, false
	}
	var c identity.Caller
	var ok bool
	if h.CallerSource != nil {
		c, ok = h.CallerSource.Authenticate(token)
	} else {
		c, ok = h.Callers.Authenticate(token)
	}
	if info, _ := r.Context().Value(requestLogKey{}).(*requestLogInfo); ok && info != nil {
		info.owner, info.subject = c.Owner, c.Subject
	}
	return c, ok
}
func (h HTTP) caller(w http.ResponseWriter, r *http.Request, scope string) (identity.Caller, bool) {
	c, ok := h.authenticate(r)
	if !ok {
		handleError(w, scheduler.Unauthenticated())
		return c, false
	}
	if !c.Has(scope) {
		if h.Store != nil {
			h.Store.RecordAudit(r.Context(), store.AuditInput{
				ActorType: "caller", Owner: c.Owner, Subject: c.Subject,
				Action: "auth.scope_denied", ResourceID: r.URL.Path, Outcome: "FORBIDDEN",
				Detail: "missing scope " + scope, RequestID: requestID(w), TraceID: traceID(w),
			})
		}
		handleError(w, scheduler.Denied())
		return c, false
	}
	return c, true
}

// Parse object members recursively so duplicate keys and nulls cannot be
// silently accepted by encoding/json's struct decoder.
func value(d *json.Decoder, depth int) (any, error) {
	if depth > 16 {
		return nil, scheduler.Invalid()
	}
	t, err := d.Token()
	if err != nil || t == nil {
		return nil, scheduler.Invalid()
	}
	switch t {
	case json.Delim('{'):
		m := map[string]any{}
		for d.More() {
			key, err := d.Token()
			if err != nil {
				return nil, scheduler.Invalid()
			}
			k, ok := key.(string)
			if !ok {
				return nil, scheduler.Invalid()
			}
			if _, exists := m[k]; exists {
				return nil, scheduler.Invalid()
			}
			v, err := value(d, depth+1)
			if err != nil {
				return nil, err
			}
			m[k] = v
		}
		if t, err = d.Token(); err != nil || t != json.Delim('}') {
			return nil, scheduler.Invalid()
		}
		return m, nil
	case json.Delim('['):
		a := []any{}
		for d.More() {
			v, err := value(d, depth+1)
			if err != nil {
				return nil, err
			}
			a = append(a, v)
		}
		if t, err = d.Token(); err != nil || t != json.Delim(']') {
			return nil, scheduler.Invalid()
		}
		return a, nil
	default:
		return t, nil
	}
}
func body(w http.ResponseWriter, r *http.Request) (map[string]any, bool) {
	return bodyLimit(w, r, maxJobBodyBytes)
}
func bodyLimit(w http.ResponseWriter, r *http.Request, limit int64) (map[string]any, bool) {
	media, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" || (params["charset"] != "" && !strings.EqualFold(params["charset"], "utf-8")) {
		failure(w, 415, "UNSUPPORTED_MEDIA_TYPE", "Expected application/json encoded as UTF-8.")
		return nil, false
	}
	raw, err := io.ReadAll(http.MaxBytesReader(baseWriter(w), r.Body, limit))
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		failure(w, 413, "PAYLOAD_TOO_LARGE", "Request body too large.")
		return nil, false
	}
	if err != nil || !utf8.Valid(raw) {
		invalid(w)
		return nil, false
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	v, err := value(d, 0)
	m, ok := v.(map[string]any)
	_, end := d.Token()
	if err != nil || !ok || end != io.EOF {
		invalid(w)
		return nil, false
	}
	return m, true
}
func fields(m map[string]any, required, optional []string) bool {
	if m == nil {
		return false
	}
	for _, k := range required {
		if _, ok := m[k]; !ok {
			return false
		}
	}
	for k := range m {
		found := false
		for _, allowed := range required {
			if k == allowed {
				found = true
			}
		}
		for _, allowed := range optional {
			if k == allowed {
				found = true
			}
		}
		if !found {
			return false
		}
	}
	return true
}
func integer(v any, lo, hi uint32) (uint32, bool) {
	n, ok := v.(json.Number)
	if !ok {
		return 0, false
	}
	// Limit the exponent before constructing a rational to avoid enormous
	// allocations from adversarial numbers. Large positive/negative exponents
	// cannot represent a nonzero integer in the supported range.
	s := string(n)
	if i := strings.IndexAny(s, "eE"); i >= 0 {
		exponent, err := strconv.Atoi(s[i+1:])
		if err != nil || exponent > 16384 || exponent < -16384 {
			return 0, false
		}
	}
	r, ok := new(big.Rat).SetString(s)
	if !ok || !r.IsInt() || !r.Num().IsUint64() {
		return 0, false
	}
	u := r.Num().Uint64()
	return uint32(u), u >= uint64(lo) && u <= uint64(hi)
}

var keyPattern = regexp.MustCompile(`^[A-Za-z0-9._~-]{1,128}$`)
var argumentPattern = regexp.MustCompile(`^(?:[1-9][0-9]{0,5}|1000000)$`)
var namePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9 _.-]{0,63}$`)

func integer64(v any, lo, hi int64) (int64, bool) {
	n, ok := v.(json.Number)
	if !ok {
		return 0, false
	}
	s := string(n)
	if i := strings.IndexAny(s, "eE"); i >= 0 {
		exponent, err := strconv.Atoi(s[i+1:])
		if err != nil || exponent > 16384 || exponent < -16384 {
			return 0, false
		}
	}
	r, ok := new(big.Rat).SetString(s)
	if !ok || !r.IsInt() || !r.Num().IsInt64() {
		return 0, false
	}
	u := r.Num().Int64()
	return u, u >= lo && u <= hi
}

func normalize(m map[string]any) (scheduler.Spec, error) {
	s := scheduler.Spec{Command: "sum", Workspace: "demo", Arguments: []string{}, Requirements: scheduler.Requirements{OS: "ANY", Arch: "ANY"}, Retry: scheduler.Retry{Max: 1}}
	if !fields(m, []string{"command_id", "arguments", "workspace_id", "requirements", "timeout_seconds"}, []string{"retry_policy", "checkpoint_policy", "snapshot", "execution_profile"}) ||
		(m["command_id"] != "sum" && m["command_id"] != "gpu_demo" && m["command_id"] != "batch" && m["command_id"] != "inventory" && m["command_id"] != scheduler.ProfileIDGoTest && m["command_id"] != scheduler.CommandExec) || m["workspace_id"] != "demo" {
		return s, scheduler.Invalid()
	}
	s.Command = m["command_id"].(string)
	a, ok := m["arguments"].([]any)
	if !ok {
		return s, scheduler.Invalid()
	}
	if s.Command == scheduler.CommandExec {
		if len(a) < 1 || len(a) > scheduler.MaxExecArguments {
			return s, scheduler.Invalid()
		}
		for _, v := range a {
			arg, ok := v.(string)
			if !ok {
				return s, scheduler.Invalid()
			}
			s.Arguments = append(s.Arguments, arg)
		}
		if !scheduler.ValidExecArguments(s.Arguments) {
			return s, scheduler.Invalid()
		}
	} else {
		expectedArgs := 2
		switch s.Command {
		case "batch":
			expectedArgs = 1
		case "inventory", scheduler.ProfileIDGoTest:
			expectedArgs = 0
		}
		if len(a) != expectedArgs {
			return s, scheduler.Invalid()
		}
		for _, v := range a {
			arg, ok := v.(string)
			if !ok || !argumentPattern.MatchString(arg) {
				return s, scheduler.Invalid()
			}
			s.Arguments = append(s.Arguments, arg)
		}
		switch s.Command {
		case "sum":
			if _, err := demo.Sum(s.Arguments); err != nil {
				return s, scheduler.Invalid()
			}
		case "gpu_demo":
			if _, _, err := demo.GPUArguments(s.Arguments); err != nil {
				return s, scheduler.Invalid()
			}
		case "batch":
			if _, err := demo.BatchArguments(s.Arguments); err != nil {
				return s, scheduler.Invalid()
			}
		}
	}
	r, ok := m["requirements"].(map[string]any)
	if !ok || !fields(r, []string{"logical_cpu_cores", "memory_mib"}, []string{"os", "architecture", "gpu"}) {
		return s, scheduler.Invalid()
	}
	var valid bool
	s.Requirements.CPU, valid = integer(r["logical_cpu_cores"], 1, 64)
	if !valid {
		return s, scheduler.Invalid()
	}
	s.Requirements.Memory, valid = integer(r["memory_mib"], 1, 1048576)
	if !valid {
		return s, scheduler.Invalid()
	}
	if v, exists := r["os"]; exists {
		os, ok := v.(string)
		if !ok || (os != "WINDOWS" && os != "LINUX" && os != "ANY") {
			return s, scheduler.Invalid()
		}
		s.Requirements.OS = os
	}
	if v, exists := r["architecture"]; exists {
		arch, ok := v.(string)
		if !ok || (arch != "AMD64" && arch != "ARM64" && arch != "ANY") {
			return s, scheduler.Invalid()
		}
		s.Requirements.Arch = arch
	}
	if raw, exists := r["gpu"]; exists {
		gpu, ok := raw.(map[string]any)
		if s.Command != "gpu_demo" || !ok || !fields(gpu, []string{"version", "runtime", "min_vram_mib"}, nil) || gpu["runtime"] != scheduler.GPURuntime {
			return s, scheduler.Invalid()
		}
		version, ok := integer(gpu["version"], scheduler.GPUVersion, scheduler.GPUVersion)
		if !ok {
			return s, scheduler.Invalid()
		}
		vram, ok := integer(gpu["min_vram_mib"], scheduler.MinGPUVRAM, scheduler.MaxMemoryMiB)
		if !ok {
			return s, scheduler.Invalid()
		}
		s.Requirements.GPU = &scheduler.GPURequirements{Version: version, Runtime: scheduler.GPURuntime, MinVRAM: vram}
	} else if s.Command == "gpu_demo" {
		return s, scheduler.Invalid()
	}
	if raw, exists := m["checkpoint_policy"]; exists {
		cp, ok := raw.(map[string]any)
		if (s.Command != "batch" && s.Command != scheduler.CommandExec) || !ok || !fields(cp, []string{"version", "format_version", "runtime_version"}, []string{"migratable"}) {
			return s, scheduler.Invalid()
		}
		v, ok1 := integer(cp["version"], scheduler.CheckpointVersion, scheduler.CheckpointVersion)
		fv, ok2 := integer(cp["format_version"], scheduler.CheckpointFormatVersion, scheduler.CheckpointFormatVersion)
		rv, ok3 := integer(cp["runtime_version"], scheduler.CheckpointRuntimeVersion, scheduler.CheckpointRuntimeVersion)
		if !ok1 || !ok2 || !ok3 {
			return s, scheduler.Invalid()
		}
		var migratable bool
		if rawMig, hasMig := cp["migratable"]; hasMig {
			b, okB := rawMig.(bool)
			if !okB {
				return s, scheduler.Invalid()
			}
			migratable = b
		}
		s.Checkpoint = &scheduler.CheckpointPolicy{Version: v, FormatVersion: fv, RuntimeVersion: rv, Migratable: migratable}
	} else if s.Command == "batch" {
		return s, scheduler.Invalid()
	}
	if raw, exists := m["snapshot"]; exists {
		sn, ok := raw.(map[string]any)
		if (s.Command != "inventory" && s.Command != scheduler.ProfileIDGoTest && s.Command != scheduler.CommandExec) || !ok || !fields(sn, []string{"snapshot_id", "manifest_digest"}, nil) {
			return s, scheduler.Invalid()
		}
		sid, ok1 := sn["snapshot_id"].(string)
		digest, ok2 := sn["manifest_digest"].(string)
		if !ok1 || !ok2 || !scheduler.ValidSHA256(digest) {
			return s, scheduler.Invalid()
		}
		if _, err := scheduler.ParseID(sid, 'S'); err != nil {
			return s, scheduler.Invalid()
		}
		s.Snapshot = &scheduler.SnapshotRef{SnapshotID: sid, ManifestDigest: digest}
	} else if s.Command == "inventory" || s.Command == scheduler.ProfileIDGoTest {
		return s, scheduler.Invalid()
	}
	if raw, exists := m["execution_profile"]; exists {
		ep, ok := raw.(map[string]any)
		if s.Command != scheduler.ProfileIDGoTest || !ok || !fields(ep, []string{"profile_id", "version", "revision", "target_os", "target_arch"}, nil) {
			return s, scheduler.Invalid()
		}
		pid, ok1 := ep["profile_id"].(string)
		ver, ok2 := integer(ep["version"], scheduler.ProfileVersionGoTest, scheduler.ProfileVersionGoTest)
		rev, ok3 := ep["revision"].(string)
		tos, ok4 := ep["target_os"].(string)
		tarch, ok5 := ep["target_arch"].(string)
		if !ok1 || !ok2 || !ok3 || !ok4 || !ok5 ||
			pid != scheduler.ProfileIDGoTest || !scheduler.ValidSHA256(rev) ||
			tos != "LINUX" || (tarch != "AMD64" && tarch != "ARM64") {
			return s, scheduler.Invalid()
		}
		s.ExecutionProfile = &scheduler.ExecutionProfileRef{
			ProfileID:  pid,
			Version:    ver,
			Revision:   rev,
			TargetOS:   tos,
			TargetArch: tarch,
		}
	} else if s.Command == scheduler.ProfileIDGoTest {
		return s, scheduler.Invalid()
	}
	maxTimeout := uint32(300)
	if s.Command == scheduler.CommandExec {
		maxTimeout = scheduler.MaxExecTimeoutSeconds
	}
	s.Timeout, valid = integer(m["timeout_seconds"], 1, maxTimeout)
	if !valid {
		return s, scheduler.Invalid()
	}
	if v, exists := m["retry_policy"]; exists {
		p, ok := v.(map[string]any)
		if !ok || !fields(p, []string{"max_execution_attempts", "retry_on_failure", "retry_on_loss"}, nil) {
			return s, scheduler.Invalid()
		}
		s.Retry.Max, valid = integer(p["max_execution_attempts"], 1, 3)
		if !valid {
			return s, scheduler.Invalid()
		}
		s.Retry.Failure, valid = p["retry_on_failure"].(bool)
		if !valid {
			return s, scheduler.Invalid()
		}
		s.Retry.Loss, valid = p["retry_on_loss"].(bool)
		if !valid {
			return s, scheduler.Invalid()
		}
	}
	return s, nil
}
func (h HTTP) submit(w http.ResponseWriter, r *http.Request) {
	c, ok := h.caller(w, r, "jobs:submit")
	if !ok {
		return
	}
	keys := r.Header.Values("Idempotency-Key")
	if len(keys) != 1 || !keyPattern.MatchString(keys[0]) {
		invalid(w)
		return
	}
	m, ok := body(w, r)
	if !ok {
		return
	}
	spec, err := normalize(m)
	if err != nil {
		invalid(w)
		return
	}
	if spec.Command == scheduler.CommandExec && !c.CanExecCommands() {
		if h.Store != nil {
			h.Store.RecordAudit(r.Context(), store.AuditInput{
				ActorType: "caller", Owner: c.Owner, Subject: c.Subject,
				Action: "auth.scope_denied", ResourceID: r.URL.Path, Outcome: "FORBIDDEN",
				Detail: "command exec requires non-delegated owner scope jobs:exec", RequestID: requestID(w), TraceID: traceID(w),
			})
		}
		handleError(w, scheduler.Denied())
		return
	}
	var approvalID *int64
	if rawApp := r.Header.Values("X-Fabric-Approval-Id"); len(rawApp) > 1 {
		invalid(w)
		return
	} else if len(rawApp) == 1 && rawApp[0] != "" {
		aid, err := scheduler.ParseID(rawApp[0], 'P')
		if err != nil {
			invalid(w)
			return
		}
		approvalID = &aid
	}
	var sessionID *int64
	if rawSess := r.Header.Values("X-Fabric-Session-Id"); len(rawSess) > 1 {
		invalid(w)
		return
	} else if len(rawSess) == 1 && rawSess[0] != "" {
		sid, err := scheduler.ParseSessionID(rawSess[0])
		if err != nil {
			invalid(w)
			return
		}
		sessionID = &sid
	}
	canonical, err := json.Marshal(spec)
	if err != nil {
		handleError(w, err)
		return
	}
	id, replay, err := h.Store.SubmitWithOptions(r.Context(), c, keys[0], canonical, store.SubmitOptions{
		ApprovalID: approvalID,
		SessionID:  sessionID,
		RequestID:  requestID(w),
		TraceID:    traceID(w),
	})
	if err != nil {
		handleError(w, err)
		return
	}
	code := 201
	if replay {
		code = 200
	}
	w.Header().Set("Location", "/v1/jobs/"+id)
	writeJSON(w, code, map[string]any{"job_id": id, "replayed": replay})
}
func (h HTTP) listJobs(w http.ResponseWriter, r *http.Request) {
	c, ok := h.authenticate(r)
	if !ok {
		handleError(w, scheduler.Unauthenticated())
		return
	}
	if !c.Has("jobs:read") && !c.CanInspectAnyJob() {
		if h.Store != nil {
			h.Store.RecordAudit(r.Context(), store.AuditInput{
				ActorType: "caller", Owner: c.Owner, Subject: c.Subject,
				Action: "auth.scope_denied", ResourceID: r.URL.Path, Outcome: "FORBIDDEN",
				Detail: "missing jobs:read, jobs:admin, monitoring:read, or audit:read", RequestID: requestID(w), TraceID: traceID(w),
			})
		}
		handleError(w, scheduler.Denied())
		return
	}
	q := r.URL.Query()
	filter := store.ListJobsFilter{
		State:     q.Get("state"),
		CommandID: q.Get("command_id"),
		Subject:   q.Get("subject"),
		Limit:     25,
	}
	if len(filter.Subject) > 64 {
		invalid(w)
		return
	}
	if rawLim := q.Get("limit"); rawLim != "" {
		n, err := strconv.Atoi(rawLim)
		if err != nil || n < 1 || n > 100 {
			invalid(w)
			return
		}
		filter.Limit = n
	}
	if rawCur := q.Get("cursor"); rawCur != "" {
		cur, err := strconv.ParseInt(rawCur, 10, 64)
		if err != nil || cur < 1 || cur > scheduler.MaxID {
			invalid(w)
			return
		}
		filter.Cursor = cur
	}
	if !c.CanInspectAnyJob() && filter.Subject != "" && filter.Subject != c.Subject {
		if h.Store != nil {
			h.Store.RecordAudit(r.Context(), store.AuditInput{
				ActorType: "caller", Owner: c.Owner, Subject: c.Subject,
				Action: "job.list", ResourceID: r.URL.Path, Outcome: "FORBIDDEN",
				Detail: "foreign subject filter denied", RequestID: requestID(w), TraceID: traceID(w),
			})
		}
		handleError(w, scheduler.Denied())
		return
	}
	out, err := h.Store.ListJobs(r.Context(), c, filter)
	if err != nil {
		handleError(w, err)
		return
	}
	writeJSON(w, 200, out)
}
func (h HTTP) getJob(w http.ResponseWriter, r *http.Request) {
	c, ok := h.authenticate(r)
	if !ok {
		handleError(w, scheduler.Unauthenticated())
		return
	}
	if !c.Has("jobs:read") && !c.CanInspectAnyJob() {
		if h.Store != nil {
			h.Store.RecordAudit(r.Context(), store.AuditInput{
				ActorType: "caller", Owner: c.Owner, Subject: c.Subject,
				Action: "auth.scope_denied", ResourceID: r.URL.Path, Outcome: "FORBIDDEN",
				Detail: "missing jobs:read, jobs:admin, monitoring:read, or audit:read", RequestID: requestID(w), TraceID: traceID(w),
			})
		}
		handleError(w, scheduler.Denied())
		return
	}
	id, err := scheduler.ParseID(r.PathValue("id"), 'J')
	if err != nil {
		invalid(w)
		return
	}
	out, err := h.Store.GetJobForCaller(r.Context(), c, id)
	if err != nil {
		handleError(w, err)
		return
	}
	writeJSON(w, 200, out)
}
func (h HTTP) getJobOutput(w http.ResponseWriter, r *http.Request) {
	c, ok := h.authenticate(r)
	if !ok {
		handleError(w, scheduler.Unauthenticated())
		return
	}
	if !c.Has("jobs:read") && !c.CanInspectAnyJob() {
		if h.Store != nil {
			h.Store.RecordAudit(r.Context(), store.AuditInput{
				ActorType: "caller", Owner: c.Owner, Subject: c.Subject,
				Action: "auth.scope_denied", ResourceID: r.URL.Path, Outcome: "FORBIDDEN",
				Detail: "missing jobs:read, jobs:admin, monitoring:read, or audit:read", RequestID: requestID(w), TraceID: traceID(w),
			})
		}
		handleError(w, scheduler.Denied())
		return
	}
	id, err := scheduler.ParseID(r.PathValue("id"), 'J')
	if err != nil {
		invalid(w)
		return
	}
	q := r.URL.Query()
	var after uint64
	if rawAfter := q.Get("after"); rawAfter != "" {
		v, perr := strconv.ParseUint(rawAfter, 10, 64)
		if perr != nil {
			invalid(w)
			return
		}
		after = v
	}
	var wait time.Duration
	if rawWait := q.Get("wait_ms"); rawWait != "" {
		ms, perr := strconv.Atoi(rawWait)
		if perr != nil || ms < 0 || ms > 10000 {
			invalid(w)
			return
		}
		wait = time.Duration(ms) * time.Millisecond
	}
	out, err := h.Store.ReadLiveOutput(r.Context(), c, id, after, wait)
	if err != nil {
		handleError(w, err)
		return
	}
	writeJSON(w, 200, out)
}
func (h HTTP) pauseJob(w http.ResponseWriter, r *http.Request) {
	c, ok := h.authenticate(r)
	if !ok {
		handleError(w, scheduler.Unauthenticated())
		return
	}
	if !c.Has("jobs:control") && !c.CanAdminJobs() {
		if h.Store != nil {
			h.Store.RecordAudit(r.Context(), store.AuditInput{
				ActorType: "caller", Owner: c.Owner, Subject: c.Subject,
				Action: "auth.scope_denied", ResourceID: r.URL.Path, Outcome: "FORBIDDEN",
				Detail: "missing jobs:control or jobs:admin", RequestID: requestID(w), TraceID: traceID(w),
			})
		}
		handleError(w, scheduler.Denied())
		return
	}
	keys := r.Header.Values("Idempotency-Key")
	if len(keys) != 1 || !keyPattern.MatchString(keys[0]) {
		invalid(w)
		return
	}
	id, err := scheduler.ParseID(r.PathValue("id"), 'J')
	if err != nil {
		invalid(w)
		return
	}
	m, ok := body(w, r)
	if !ok {
		return
	}
	if !fields(m, []string{"mode"}, nil) || m["mode"] != "CHECKPOINT" {
		invalid(w)
		return
	}
	out, err := h.Store.PauseJobForCaller(r.Context(), c, id, keys[0], []byte(`{"mode":"CHECKPOINT"}`), requestID(w), traceID(w))
	if err != nil {
		handleError(w, err)
		return
	}
	writeJSON(w, 200, out)
}
func (h HTTP) resumeJob(w http.ResponseWriter, r *http.Request) {
	c, ok := h.authenticate(r)
	if !ok {
		handleError(w, scheduler.Unauthenticated())
		return
	}
	if !c.Has("jobs:control") && !c.CanAdminJobs() {
		if h.Store != nil {
			h.Store.RecordAudit(r.Context(), store.AuditInput{
				ActorType: "caller", Owner: c.Owner, Subject: c.Subject,
				Action: "auth.scope_denied", ResourceID: r.URL.Path, Outcome: "FORBIDDEN",
				Detail: "missing jobs:control or jobs:admin", RequestID: requestID(w), TraceID: traceID(w),
			})
		}
		handleError(w, scheduler.Denied())
		return
	}
	keys := r.Header.Values("Idempotency-Key")
	if len(keys) != 1 || !keyPattern.MatchString(keys[0]) {
		invalid(w)
		return
	}
	id, err := scheduler.ParseID(r.PathValue("id"), 'J')
	if err != nil {
		invalid(w)
		return
	}
	m, ok := body(w, r)
	if !ok {
		return
	}
	if !fields(m, nil, nil) {
		invalid(w)
		return
	}
	out, err := h.Store.ResumeJobForCaller(r.Context(), c, id, keys[0], []byte(`{}`), requestID(w), traceID(w))
	if err != nil {
		handleError(w, err)
		return
	}
	writeJSON(w, 200, out)
}
func (h HTTP) cancelJob(w http.ResponseWriter, r *http.Request) {
	c, ok := h.authenticate(r)
	if !ok {
		handleError(w, scheduler.Unauthenticated())
		return
	}
	if !c.Has("jobs:control") && !c.CanAdminJobs() {
		if h.Store != nil {
			h.Store.RecordAudit(r.Context(), store.AuditInput{
				ActorType: "caller", Owner: c.Owner, Subject: c.Subject,
				Action: "auth.scope_denied", ResourceID: r.URL.Path, Outcome: "FORBIDDEN",
				Detail: "missing jobs:control or jobs:admin", RequestID: requestID(w), TraceID: traceID(w),
			})
		}
		handleError(w, scheduler.Denied())
		return
	}
	keys := r.Header.Values("Idempotency-Key")
	if len(keys) != 1 || !keyPattern.MatchString(keys[0]) {
		invalid(w)
		return
	}
	id, err := scheduler.ParseID(r.PathValue("id"), 'J')
	if err != nil {
		invalid(w)
		return
	}
	m, ok := body(w, r)
	if !ok {
		return
	}
	if !fields(m, nil, []string{"reason"}) {
		invalid(w)
		return
	}
	var reason string
	if raw, has := m["reason"]; has {
		s, ok := raw.(string)
		if !ok || !scheduler.ValidDetail(s) {
			invalid(w)
			return
		}
		reason = s
	}
	canonicalReq := []byte(`{}`)
	if reason != "" {
		canonicalReq, _ = json.Marshal(map[string]string{"reason": reason})
	}
	out, err := h.Store.CancelJobForCaller(r.Context(), c, id, keys[0], reason, canonicalReq, requestID(w), traceID(w))
	if err != nil {
		handleError(w, err)
		return
	}
	writeJSON(w, 200, out)
}
func (h HTTP) requestApproval(w http.ResponseWriter, r *http.Request) {
	c, ok := h.caller(w, r, "approvals:request")
	if !ok {
		return
	}
	keys := r.Header.Values("Idempotency-Key")
	if len(keys) != 1 || !keyPattern.MatchString(keys[0]) {
		invalid(w)
		return
	}
	m, ok := body(w, r)
	if !ok {
		return
	}
	if !fields(m,
		[]string{"operation", "project_alias", "snapshot_id", "manifest_digest", "profile_id", "profile_version", "profile_revision", "target_os", "target_arch", "cpu_cores", "memory_mib", "timeout_seconds", "submission_key"},
		[]string{"reason", "expires_in_seconds"},
	) {
		invalid(w)
		return
	}
	op, ok1 := m["operation"].(string)
	proj, ok2 := m["project_alias"].(string)
	snapID, ok3 := m["snapshot_id"].(string)
	digest, ok4 := m["manifest_digest"].(string)
	profID, ok5 := m["profile_id"].(string)
	profVer, ok6 := integer(m["profile_version"], 1, 1)
	profRev, ok7 := m["profile_revision"].(string)
	tos, ok8 := m["target_os"].(string)
	tarch, ok9 := m["target_arch"].(string)
	cpus, ok10 := integer(m["cpu_cores"], 1, 64)
	mem, ok11 := integer(m["memory_mib"], 256, scheduler.MaxMemoryMiB)
	timeout, ok12 := integer(m["timeout_seconds"], 1, 300)
	subKey, ok13 := m["submission_key"].(string)
	if !ok1 || !ok2 || !ok3 || !ok4 || !ok5 || !ok6 || !ok7 || !ok8 || !ok9 || !ok10 || !ok11 || !ok12 || !ok13 || !keyPattern.MatchString(subKey) {
		invalid(w)
		return
	}
	var sessionID *int64
	if rawSess := r.Header.Values("X-Fabric-Session-Id"); len(rawSess) > 1 {
		invalid(w)
		return
	} else if len(rawSess) == 1 && rawSess[0] != "" {
		sid, err := scheduler.ParseSessionID(rawSess[0])
		if err != nil {
			invalid(w)
			return
		}
		sessionID = &sid
	}
	in := store.CreateApprovalInput{
		Operation:       op,
		ProjectAlias:    proj,
		SnapshotID:      snapID,
		ManifestDigest:  digest,
		ProfileID:       profID,
		ProfileVersion:  profVer,
		ProfileRevision: profRev,
		TargetOS:        tos,
		TargetArch:      tarch,
		CPUCores:        cpus,
		MemoryMiB:       mem,
		TimeoutSeconds:  timeout,
		SubmissionKey:   subKey,
		RequestID:       requestID(w),
		SessionID:       sessionID,
		TraceID:         traceID(w),
	}
	if raw, has := m["reason"]; has {
		s, ok := raw.(string)
		if !ok || !scheduler.ValidBoundedASCII(s, 256) {
			invalid(w)
			return
		}
		in.Reason = s
	}
	if raw, has := m["expires_in_seconds"]; has {
		sec, ok := integer(raw, 60, 3600)
		if !ok {
			invalid(w)
			return
		}
		in.ExpiresInSeconds = sec
	}
	out, err := h.Store.CreateApproval(r.Context(), c, keys[0], in)
	if err != nil {
		handleError(w, err)
		return
	}
	code := 201
	if out.Replayed != nil && *out.Replayed {
		code = 200
	}
	w.Header().Set("Location", "/v1/approvals/"+out.ApprovalID)
	writeJSON(w, code, out)
}
func (h HTTP) listApprovals(w http.ResponseWriter, r *http.Request) {
	c, ok := h.caller(w, r, "approvals:decide")
	if !ok {
		return
	}
	if !c.CanDecideApprovals() {
		h.Store.RecordAudit(r.Context(), store.AuditInput{
			ActorType: "caller", Owner: c.Owner, Subject: c.Subject,
			Action: "approval.list", ResourceID: "/v1/approvals", Outcome: "FORBIDDEN",
			Detail: "delegated caller cannot review approvals", RequestID: requestID(w),
		})
		handleError(w, scheduler.Denied())
		return
	}
	stateFilter := r.URL.Query().Get("state")
	if stateFilter != "" {
		switch stateFilter {
		case "PENDING", "APPROVED", "DENIED", "EXPIRED", "CONSUMED", "REVOKED":
		default:
			invalid(w)
			return
		}
	}
	limit := 25
	if raw := r.URL.Query().Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > 50 {
			invalid(w)
			return
		}
		limit = n
	}
	out, err := h.Store.ListApprovals(r.Context(), c.Owner, stateFilter, limit)
	if err != nil {
		handleError(w, err)
		return
	}
	writeJSON(w, 200, map[string]any{"approvals": out})
}
func (h HTTP) getApproval(w http.ResponseWriter, r *http.Request) {
	c, ok := h.authenticate(r)
	if !ok {
		handleError(w, scheduler.Unauthenticated())
		return
	}
	if !c.Has("approvals:request") && !c.CanDecideApprovals() {
		h.Store.RecordAudit(r.Context(), store.AuditInput{
			ActorType: "caller", Owner: c.Owner, Subject: c.Subject,
			Action: "auth.scope_denied", ResourceID: r.URL.Path, Outcome: "FORBIDDEN",
			Detail: "missing approvals:request or approvals:decide", RequestID: requestID(w),
		})
		handleError(w, scheduler.Denied())
		return
	}
	id, err := scheduler.ParseID(r.PathValue("id"), 'P')
	if err != nil {
		invalid(w)
		return
	}
	out, err := h.Store.GetApproval(r.Context(), c, id)
	if err != nil {
		handleError(w, err)
		return
	}
	writeJSON(w, 200, out)
}
func (h HTTP) decideApproval(w http.ResponseWriter, r *http.Request) {
	c, ok := h.caller(w, r, "approvals:decide")
	if !ok {
		return
	}
	if !c.CanDecideApprovals() {
		h.Store.RecordAudit(r.Context(), store.AuditInput{
			ActorType: "caller", Owner: c.Owner, Subject: c.Subject,
			Action: "approval.decision", ResourceID: r.PathValue("id"), Outcome: "FORBIDDEN",
			Detail: "delegated caller cannot decide approvals", RequestID: requestID(w),
		})
		handleError(w, scheduler.Denied())
		return
	}
	keys := r.Header.Values("Idempotency-Key")
	if len(keys) != 1 || !keyPattern.MatchString(keys[0]) {
		invalid(w)
		return
	}
	id, err := scheduler.ParseID(r.PathValue("id"), 'P')
	if err != nil {
		invalid(w)
		return
	}
	m, ok := body(w, r)
	if !ok {
		return
	}
	if !fields(m, []string{"decision"}, []string{"note"}) {
		invalid(w)
		return
	}
	dec, ok := m["decision"].(string)
	if !ok || (dec != "APPROVE" && dec != "DENY") {
		invalid(w)
		return
	}
	var note string
	if raw, has := m["note"]; has {
		s, ok := raw.(string)
		if !ok || !scheduler.ValidBoundedASCII(s, 256) {
			invalid(w)
			return
		}
		note = s
	}
	out, err := h.Store.DecideApproval(r.Context(), c, id, keys[0], dec, note, requestID(w))
	if err != nil {
		handleError(w, err)
		return
	}
	writeJSON(w, 200, out)
}
func (h HTTP) revokeApproval(w http.ResponseWriter, r *http.Request) {
	c, ok := h.caller(w, r, "approvals:decide")
	if !ok {
		return
	}
	if !c.CanDecideApprovals() {
		handleError(w, scheduler.Denied())
		return
	}
	keys := r.Header.Values("Idempotency-Key")
	if len(keys) != 1 || !keyPattern.MatchString(keys[0]) {
		invalid(w)
		return
	}
	id, err := scheduler.ParseID(r.PathValue("id"), 'P')
	if err != nil {
		invalid(w)
		return
	}
	m, ok := body(w, r)
	if !ok {
		return
	}
	if !fields(m, nil, []string{"note"}) {
		invalid(w)
		return
	}
	var note string
	if raw, has := m["note"]; has {
		s, ok := raw.(string)
		if !ok || !scheduler.ValidBoundedASCII(s, 256) {
			invalid(w)
			return
		}
		note = s
	}
	out, err := h.Store.RevokeApproval(r.Context(), c, id, keys[0], note, requestID(w))
	if err != nil {
		handleError(w, err)
		return
	}
	writeJSON(w, 200, out)
}
func (h HTTP) listAuditEvents(w http.ResponseWriter, r *http.Request) {
	c, ok := h.caller(w, r, "audit:read")
	if !ok {
		return
	}
	if !c.CanReadAudit() {
		handleError(w, scheduler.Denied())
		return
	}
	limit := 50
	if raw := r.URL.Query().Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > 100 {
			invalid(w)
			return
		}
		limit = n
	}
	action := r.URL.Query().Get("action")
	if len(action) > 64 {
		invalid(w)
		return
	}
	subject := r.URL.Query().Get("subject")
	if len(subject) > 64 {
		invalid(w)
		return
	}
	events, err := h.Store.ListAuditEvents(r.Context(), c.Owner, action, subject, limit)
	if err != nil {
		handleError(w, err)
		return
	}
	writeJSON(w, 200, map[string]any{"events": events})
}

func sessionIdempotencyKey(r *http.Request) (string, bool) {
	fKeys := r.Header.Values("X-Fabric-Idempotency-Key")
	stdKeys := r.Header.Values("Idempotency-Key")
	if len(fKeys) > 1 || len(stdKeys) > 1 {
		return "", false
	}
	if len(fKeys) == 1 && len(stdKeys) == 1 && fKeys[0] != stdKeys[0] {
		return "", false
	}
	var key string
	if len(fKeys) == 1 {
		key = fKeys[0]
	} else if len(stdKeys) == 1 {
		key = stdKeys[0]
	}
	if !keyPattern.MatchString(key) {
		return "", false
	}
	return key, true
}

func floatVal(v any) (float64, bool) {
	n, ok := v.(json.Number)
	if !ok {
		return 0, false
	}
	f, err := strconv.ParseFloat(string(n), 64)
	if err != nil {
		return 0, false
	}
	return f, true
}

func (h HTTP) createAgentSession(w http.ResponseWriter, r *http.Request) {
	c, ok := h.caller(w, r, "sessions:write")
	if !ok {
		return
	}
	key, ok := sessionIdempotencyKey(r)
	if !ok {
		invalid(w)
		return
	}
	m, ok := bodyLimit(w, r, maxSessionBodyBytes)
	if !ok {
		return
	}
	if !fields(m, nil, []string{"project_alias", "state_json", "expires_in_seconds"}) {
		invalid(w)
		return
	}
	in := store.CreateSessionInput{
		RequestID: requestID(w),
		TraceID:   traceID(w),
	}
	if raw, has := m["project_alias"]; has {
		s, ok := raw.(string)
		if !ok || !scheduler.ValidProjectAlias(s) {
			invalid(w)
			return
		}
		in.ProjectAlias = s
	}
	if raw, has := m["state_json"]; has {
		obj, ok := raw.(map[string]any)
		if !ok {
			invalid(w)
			return
		}
		in.StateJSON = obj
	}
	if raw, has := m["expires_in_seconds"]; has {
		sec, ok := integer(raw, 60, 604800)
		if !ok {
			invalid(w)
			return
		}
		in.ExpiresInSeconds = sec
	}
	out, err := h.Store.CreateAgentSession(r.Context(), c, key, in)
	if err != nil {
		handleError(w, err)
		return
	}
	code := 201
	if out.Replayed != nil && *out.Replayed {
		code = 200
	}
	w.Header().Set("Location", "/v1/agent-sessions/"+out.SessionID)
	writeJSON(w, code, out)
}

func (h HTTP) listAgentSessions(w http.ResponseWriter, r *http.Request) {
	c, ok := h.authenticate(r)
	if !ok {
		handleError(w, scheduler.Unauthenticated())
		return
	}
	if !c.Has("sessions:read") && !c.CanInspectAnySession() {
		h.Store.RecordAudit(r.Context(), store.AuditInput{
			ActorType: "caller", Owner: c.Owner, Subject: c.Subject,
			Action: "auth.scope_denied", ResourceID: r.URL.Path, Outcome: "FORBIDDEN",
			Detail: "missing sessions:read, sessions:admin, or audit:read", RequestID: requestID(w), TraceID: traceID(w),
		})
		handleError(w, scheduler.Denied())
		return
	}
	subject := r.URL.Query().Get("subject")
	if len(subject) > 64 {
		invalid(w)
		return
	}
	state := r.URL.Query().Get("state")
	if state != "" {
		switch state {
		case "ACTIVE", "IDLE", "CLOSED", "EXPIRED":
		default:
			invalid(w)
			return
		}
	}
	limit := 25
	if raw := r.URL.Query().Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > 100 {
			invalid(w)
			return
		}
		limit = n
	}
	out, err := h.Store.ListAgentSessions(r.Context(), c, subject, state, limit)
	if err != nil {
		handleError(w, err)
		return
	}
	writeJSON(w, 200, map[string]any{"sessions": out})
}

func (h HTTP) getAgentSession(w http.ResponseWriter, r *http.Request) {
	c, ok := h.authenticate(r)
	if !ok {
		handleError(w, scheduler.Unauthenticated())
		return
	}
	if !c.Has("sessions:read") && !c.CanInspectAnySession() {
		h.Store.RecordAudit(r.Context(), store.AuditInput{
			ActorType: "caller", Owner: c.Owner, Subject: c.Subject,
			Action: "auth.scope_denied", ResourceID: r.URL.Path, Outcome: "FORBIDDEN",
			Detail: "missing sessions:read, sessions:admin, or audit:read", RequestID: requestID(w), TraceID: traceID(w),
		})
		handleError(w, scheduler.Denied())
		return
	}
	id, err := scheduler.ParseSessionID(r.PathValue("id"))
	if err != nil {
		invalid(w)
		return
	}
	out, err := h.Store.GetAgentSession(r.Context(), c, id)
	if err != nil {
		handleError(w, err)
		return
	}
	writeJSON(w, 200, out)
}

func (h HTTP) updateAgentSession(w http.ResponseWriter, r *http.Request) {
	c, ok := h.caller(w, r, "sessions:write")
	if !ok {
		return
	}
	id, err := scheduler.ParseSessionID(r.PathValue("id"))
	if err != nil {
		invalid(w)
		return
	}
	m, ok := bodyLimit(w, r, maxSessionBodyBytes)
	if !ok {
		return
	}
	if !fields(m, []string{"expected_version"}, []string{"state", "state_json", "extend_ttl_seconds"}) {
		invalid(w)
		return
	}
	ver, ok := integer(m["expected_version"], 1, 1000000000)
	if !ok {
		invalid(w)
		return
	}
	in := store.UpdateSessionInput{
		ExpectedVersion: int(ver),
		RequestID:       requestID(w),
		TraceID:         traceID(w),
	}
	if raw, has := m["state"]; has {
		s, ok := raw.(string)
		if !ok || (s != "ACTIVE" && s != "IDLE") {
			invalid(w)
			return
		}
		in.State = s
	}
	if raw, has := m["state_json"]; has {
		obj, ok := raw.(map[string]any)
		if !ok {
			invalid(w)
			return
		}
		in.StateJSON = obj
		in.HasStateJSON = true
	}
	if raw, has := m["extend_ttl_seconds"]; has {
		sec, ok := integer(raw, 60, 604800)
		if !ok {
			invalid(w)
			return
		}
		in.ExtendTTLSeconds = sec
	}
	out, err := h.Store.UpdateAgentSession(r.Context(), c, id, in)
	if err != nil {
		handleError(w, err)
		return
	}
	writeJSON(w, 200, out)
}

func (h HTTP) closeAgentSession(w http.ResponseWriter, r *http.Request) {
	c, ok := h.authenticate(r)
	if !ok {
		handleError(w, scheduler.Unauthenticated())
		return
	}
	if !c.Has("sessions:write") && !c.CanAdminSessions() {
		h.Store.RecordAudit(r.Context(), store.AuditInput{
			ActorType: "caller", Owner: c.Owner, Subject: c.Subject,
			Action: "auth.scope_denied", ResourceID: r.URL.Path, Outcome: "FORBIDDEN",
			Detail: "missing sessions:write or sessions:admin", RequestID: requestID(w), TraceID: traceID(w),
		})
		handleError(w, scheduler.Denied())
		return
	}
	id, err := scheduler.ParseSessionID(r.PathValue("id"))
	if err != nil {
		invalid(w)
		return
	}
	var reason string
	if r.ContentLength != 0 {
		m, ok := body(w, r)
		if !ok {
			return
		}
		if !fields(m, nil, []string{"reason"}) {
			invalid(w)
			return
		}
		if raw, has := m["reason"]; has {
			s, ok := raw.(string)
			if !ok || !scheduler.ValidBoundedASCII(s, 256) {
				invalid(w)
				return
			}
			reason = s
		}
	}
	out, err := h.Store.CloseAgentSession(r.Context(), c, id, reason, requestID(w), traceID(w))
	if err != nil {
		handleError(w, err)
		return
	}
	writeJSON(w, 200, out)
}

func (h HTTP) recordAgentSessionUsage(w http.ResponseWriter, r *http.Request) {
	c, ok := h.caller(w, r, "sessions:write")
	if !ok {
		return
	}
	id, err := scheduler.ParseSessionID(r.PathValue("id"))
	if err != nil {
		invalid(w)
		return
	}
	m, ok := body(w, r)
	if !ok {
		return
	}
	if !fields(m, []string{"model", "input_tokens", "output_tokens"}, []string{"job_id", "estimated_cost_usd"}) {
		invalid(w)
		return
	}
	model, ok1 := m["model"].(string)
	inTok, ok2 := integer64(m["input_tokens"], 0, 100000000)
	outTok, ok3 := integer64(m["output_tokens"], 0, 100000000)
	if !ok1 || !ok2 || !ok3 || !scheduler.ValidBoundedASCII(model, 64) {
		invalid(w)
		return
	}
	in := store.RecordUsageInput{
		Model:        model,
		InputTokens:  inTok,
		OutputTokens: outTok,
		RequestID:    requestID(w),
		TraceID:      traceID(w),
	}
	if raw, has := m["job_id"]; has {
		s, ok := raw.(string)
		if !ok {
			invalid(w)
			return
		}
		if _, err := scheduler.ParseID(s, 'J'); err != nil {
			invalid(w)
			return
		}
		in.JobID = s
	}
	if raw, has := m["estimated_cost_usd"]; has {
		f, ok := floatVal(raw)
		if !ok || f < 0 || f > 10000 {
			invalid(w)
			return
		}
		in.EstimatedCostUSD = f
	}
	out, err := h.Store.RecordSessionUsage(r.Context(), c, id, in)
	if err != nil {
		handleError(w, err)
		return
	}
	writeJSON(w, 201, out)
}

func (h HTTP) monitoringSummary(w http.ResponseWriter, r *http.Request) {
	c, ok := h.authenticate(r)
	if !ok {
		handleError(w, scheduler.Unauthenticated())
		return
	}
	if !c.CanReadMonitoring() {
		h.Store.RecordAudit(r.Context(), store.AuditInput{
			ActorType: "caller", Owner: c.Owner, Subject: c.Subject,
			Action: "auth.scope_denied", ResourceID: r.URL.Path, Outcome: "FORBIDDEN",
			Detail: "missing owner monitoring:read or audit:read scope", RequestID: requestID(w), TraceID: traceID(w),
		})
		handleError(w, scheduler.Denied())
		return
	}
	window := r.URL.Query().Get("window")
	subject := r.URL.Query().Get("subject")
	if len(subject) > 64 {
		invalid(w)
		return
	}
	out, err := h.Store.GetMonitoringSummary(r.Context(), c.Owner, window, subject)
	if err != nil {
		handleError(w, err)
		return
	}
	writeJSON(w, 200, out)
}

func (h HTTP) jobTimeline(w http.ResponseWriter, r *http.Request) {
	c, ok := h.authenticate(r)
	if !ok {
		handleError(w, scheduler.Unauthenticated())
		return
	}
	if !c.CanReadMonitoring() {
		h.Store.RecordAudit(r.Context(), store.AuditInput{
			ActorType: "caller", Owner: c.Owner, Subject: c.Subject,
			Action: "auth.scope_denied", ResourceID: r.URL.Path, Outcome: "FORBIDDEN",
			Detail: "missing owner monitoring:read or audit:read scope", RequestID: requestID(w), TraceID: traceID(w),
		})
		handleError(w, scheduler.Denied())
		return
	}
	id, err := scheduler.ParseID(r.PathValue("id"), 'J')
	if err != nil {
		invalid(w)
		return
	}
	out, err := h.Store.GetJobTimeline(r.Context(), c.Owner, id)
	if err != nil {
		handleError(w, err)
		return
	}
	writeJSON(w, 200, out)
}
func (h HTTP) devices(w http.ResponseWriter, r *http.Request) {
	c, ok := h.caller(w, r, "devices:read")
	if !ok {
		return
	}
	out, err := h.Store.Devices(r.Context(), c.Owner)
	if err != nil {
		handleError(w, err)
		return
	}
	writeJSON(w, 200, map[string]any{"devices": out})
}
func (h HTTP) enroll(w http.ResponseWriter, r *http.Request) {
	token := bearer(r)
	raw, err := base64.RawURLEncoding.Strict().DecodeString(token)
	if err != nil || len(raw) != 32 || len(token) != 43 {
		handleError(w, scheduler.Unauthenticated())
		return
	}
	m, ok := body(w, r)
	if !ok {
		return
	}
	name, ok1 := m["display_name"].(string)
	csr, ok2 := m["csr_pem"].(string)
	if !fields(m, []string{"display_name", "csr_pem"}, nil) || !ok1 || !ok2 || !namePattern.MatchString(name) {
		invalid(w)
		return
	}
	key, err := identity.ParseCSR(csr)
	if err != nil {
		invalid(w)
		return
	}
	out, err := h.Store.Enroll(r.Context(), token, name, key, h.Authority)
	if err != nil {
		handleError(w, err)
		return
	}
	writeJSON(w, 201, out)
}

func (h HTTP) beginUpload(w http.ResponseWriter, r *http.Request) {
	c, ok := h.caller(w, r, "workspaces:write")
	if !ok {
		return
	}
	keys := r.Header.Values("Idempotency-Key")
	if len(keys) != 1 || !keyPattern.MatchString(keys[0]) {
		invalid(w)
		return
	}
	m, ok := bodyLimit(w, r, maxManifestBodyBytes)
	if !ok {
		return
	}
	if !fields(m, []string{"manifest_version", "manifest_digest", "files"}, []string{"provenance", "project_alias"}) {
		invalid(w)
		return
	}
	var projectAlias string
	if rawPA, has := m["project_alias"]; has {
		s, ok := rawPA.(string)
		if !ok || !scheduler.ValidProjectAlias(s) {
			invalid(w)
			return
		}
		projectAlias = s
	}
	if !c.AllowsProject(projectAlias) {
		h.Store.RecordAudit(r.Context(), store.AuditInput{
			ActorType: "caller", Owner: c.Owner, Subject: c.Subject,
			Action: "upload.begin", ResourceID: keys[0], Outcome: "denied_project",
			Detail: "project alias outside delegation grant", ProjectAlias: projectAlias,
			OperationID: keys[0], RequestID: requestID(w),
		})
		failureWithGuidance(w, 403, "FORBIDDEN", "Project alias is not authorized for this caller.", "do_not_retry")
		return
	}
	ver, ok := integer(m["manifest_version"], workspace.ManifestVersion, workspace.ManifestVersion)
	if !ok {
		invalid(w)
		return
	}
	digest, ok := m["manifest_digest"].(string)
	if !ok || !scheduler.ValidSHA256(digest) {
		invalid(w)
		return
	}
	rawFiles, ok := m["files"].([]any)
	if !ok || len(rawFiles) > workspace.DefaultMaxFiles {
		invalid(w)
		return
	}
	files := make([]workspace.FileEntry, 0, len(rawFiles))
	for _, rf := range rawFiles {
		fm, ok := rf.(map[string]any)
		if !ok || !fields(fm, []string{"path", "size", "sha256"}, nil) {
			invalid(w)
			return
		}
		p, ok1 := fm["path"].(string)
		sz, ok2 := integer64(fm["size"], 0, workspace.DefaultMaxFile)
		sha, ok3 := fm["sha256"].(string)
		if !ok1 || !ok2 || !ok3 || !scheduler.ValidSHA256(sha) {
			invalid(w)
			return
		}
		files = append(files, workspace.FileEntry{Path: p, Size: sz, SHA256: sha})
	}
	var prov *workspace.Provenance
	if rawProv, exists := m["provenance"]; exists {
		pm, ok := rawProv.(map[string]any)
		if !ok || !fields(pm, nil, []string{"git_revision", "dirty"}) {
			invalid(w)
			return
		}
		p := &workspace.Provenance{}
		if v, has := pm["git_revision"]; has {
			s, ok := v.(string)
			if !ok {
				invalid(w)
				return
			}
			p.GitRevision = s
		}
		if v, has := pm["dirty"]; has {
			b, ok := v.(bool)
			if !ok {
				invalid(w)
				return
			}
			p.Dirty = &b
		}
		if err := workspace.ValidateProvenance(p); err != nil {
			invalid(w)
			return
		}
		prov = p
	}
	out, err := h.Store.BeginUploadSessionWithProject(r.Context(), c.Owner, c.Subject, keys[0], int(ver), digest, files, prov, projectAlias, requestID(w))
	if err != nil {
		handleError(w, err)
		return
	}
	code := 201
	if out.Replayed {
		code = 200
	}
	w.Header().Set("Location", "/v1/workspace-uploads/"+out.SessionID)
	writeJSON(w, code, out)
}

func (h HTTP) getUpload(w http.ResponseWriter, r *http.Request) {
	c, ok := h.caller(w, r, "workspaces:write")
	if !ok {
		return
	}
	id, err := scheduler.ParseID(r.PathValue("id"), 'U')
	if err != nil {
		invalid(w)
		return
	}
	out, err := h.Store.GetUploadSession(r.Context(), c.Owner, c.Subject, id)
	if err != nil {
		handleError(w, err)
		return
	}
	writeJSON(w, 200, out)
}

func (h HTTP) cancelUpload(w http.ResponseWriter, r *http.Request) {
	c, ok := h.caller(w, r, "workspaces:write")
	if !ok {
		return
	}
	id, err := scheduler.ParseID(r.PathValue("id"), 'U')
	if err != nil {
		invalid(w)
		return
	}
	if err := h.Store.CancelUploadSession(r.Context(), c.Owner, c.Subject, id); err != nil {
		handleError(w, err)
		return
	}
	writeJSON(w, 200, map[string]any{"session_id": store.ID("U", id), "state": "CANCELLED"})
}

func (h HTTP) uploadBlobChunk(w http.ResponseWriter, r *http.Request) {
	c, ok := h.caller(w, r, "workspaces:write")
	if !ok {
		return
	}
	id, err := scheduler.ParseID(r.PathValue("id"), 'U')
	if err != nil {
		invalid(w)
		return
	}
	digest := r.PathValue("digest")
	if !scheduler.ValidSHA256(digest) {
		invalid(w)
		return
	}
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/octet-stream" {
		failure(w, 415, "UNSUPPORTED_MEDIA_TYPE", "Expected application/octet-stream.")
		return
	}
	rawOff := r.Header.Values("Upload-Offset")
	if len(rawOff) != 1 {
		invalid(w)
		return
	}
	offset, err := strconv.ParseInt(rawOff[0], 10, 64)
	if err != nil || offset < 0 {
		invalid(w)
		return
	}
	limited := http.MaxBytesReader(baseWriter(w), r.Body, maxBlobChunkBytes)
	out, err := h.Store.WriteUploadBlobChunk(r.Context(), c.Owner, c.Subject, id, digest, offset, limited, maxBlobChunkBytes)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			failure(w, 413, "PAYLOAD_TOO_LARGE", "Blob chunk exceeds limit.")
			return
		}
		handleError(w, err)
		return
	}
	writeJSON(w, 200, out)
}

func (h HTTP) commitSnapshot(w http.ResponseWriter, r *http.Request) {
	c, ok := h.caller(w, r, "workspaces:write")
	if !ok {
		return
	}
	id, err := scheduler.ParseID(r.PathValue("id"), 'U')
	if err != nil {
		invalid(w)
		return
	}
	m, ok := body(w, r)
	if !ok {
		return
	}
	if !fields(m, []string{"manifest_digest"}, nil) {
		invalid(w)
		return
	}
	digest, ok := m["manifest_digest"].(string)
	if !ok || !scheduler.ValidSHA256(digest) {
		invalid(w)
		return
	}
	out, err := h.Store.CommitSnapshot(r.Context(), c.Owner, c.Subject, id, digest)
	if err != nil {
		handleError(w, err)
		return
	}
	code := 201
	if out.Replayed {
		code = 200
	}
	w.Header().Set("Location", "/v1/snapshots/"+out.SnapshotID)
	writeJSON(w, code, out)
}

func (h HTTP) getSnapshot(w http.ResponseWriter, r *http.Request) {
	c, ok := h.caller(w, r, "workspaces:read")
	if !ok {
		return
	}
	id, err := scheduler.ParseID(r.PathValue("id"), 'S')
	if err != nil {
		invalid(w)
		return
	}
	out, err := h.Store.GetSnapshot(r.Context(), c.Owner, c.Subject, id)
	if err != nil {
		handleError(w, err)
		return
	}
	writeJSON(w, 200, out)
}

func (h HTTP) listArtifacts(w http.ResponseWriter, r *http.Request) {
	c, ok := h.authenticate(r)
	if !ok {
		handleError(w, scheduler.Unauthenticated())
		return
	}
	if !c.Has("artifacts:read") && !c.CanAdminJobs() {
		if h.Store != nil {
			h.Store.RecordAudit(r.Context(), store.AuditInput{
				ActorType: "caller", Owner: c.Owner, Subject: c.Subject,
				Action: "auth.scope_denied", ResourceID: r.URL.Path, Outcome: "FORBIDDEN",
				Detail: "missing artifacts:read or jobs:admin", RequestID: requestID(w), TraceID: traceID(w),
			})
		}
		handleError(w, scheduler.Denied())
		return
	}
	jobID, err := scheduler.ParseID(r.PathValue("id"), 'J')
	if err != nil {
		invalid(w)
		return
	}
	q := r.URL.Query()
	var attemptID *int64
	if rawAtt := q.Get("attempt_id"); rawAtt != "" {
		aid, err := scheduler.ParseID(rawAtt, 'A')
		if err != nil {
			invalid(w)
			return
		}
		attemptID = &aid
	}
	limit := 50
	if rawLim := q.Get("limit"); rawLim != "" {
		v, err := strconv.Atoi(rawLim)
		if err != nil || v < 1 || v > 100 {
			invalid(w)
			return
		}
		limit = v
	}
	var cursor int64
	if rawCur := q.Get("cursor"); rawCur != "" {
		v, err := strconv.ParseInt(rawCur, 10, 64)
		if err != nil || v < 0 {
			invalid(w)
			return
		}
		cursor = v
	}
	out, err := h.Store.ListJobArtifactsForCaller(r.Context(), c, jobID, attemptID, limit, cursor)
	if err != nil {
		handleError(w, err)
		return
	}
	writeJSON(w, 200, out)
}

func (h HTTP) getArtifact(w http.ResponseWriter, r *http.Request) {
	c, ok := h.authenticate(r)
	if !ok {
		handleError(w, scheduler.Unauthenticated())
		return
	}
	if !c.Has("artifacts:read") && !c.CanAdminJobs() {
		if h.Store != nil {
			h.Store.RecordAudit(r.Context(), store.AuditInput{
				ActorType: "caller", Owner: c.Owner, Subject: c.Subject,
				Action: "auth.scope_denied", ResourceID: r.URL.Path, Outcome: "FORBIDDEN",
				Detail: "missing artifacts:read or jobs:admin", RequestID: requestID(w), TraceID: traceID(w),
			})
		}
		handleError(w, scheduler.Denied())
		return
	}
	jobID, err := scheduler.ParseID(r.PathValue("id"), 'J')
	if err != nil {
		invalid(w)
		return
	}
	artID, err := scheduler.ParseID(r.PathValue("artifact_id"), 'R')
	if err != nil {
		invalid(w)
		return
	}
	out, err := h.Store.GetJobArtifactForCaller(r.Context(), c, jobID, artID)
	if err != nil {
		handleError(w, err)
		return
	}
	writeJSON(w, 200, out)
}

func parseByteRange(hdr string, size int64) (start, end int64, hasRange bool, err error) {
	if hdr == "" {
		return 0, size - 1, false, nil
	}
	if !strings.HasPrefix(hdr, "bytes=") {
		return 0, 0, true, errors.New("invalid range unit")
	}
	spec := strings.TrimPrefix(hdr, "bytes=")
	if strings.Contains(spec, ",") {
		return 0, 0, true, errors.New("multi-range not supported")
	}
	parts := strings.SplitN(spec, "-", 2)
	if len(parts) != 2 || size == 0 {
		return 0, 0, true, errors.New("invalid range")
	}
	if parts[0] == "" {
		// Suffix range: bytes=-N
		suffix, err := strconv.ParseInt(parts[1], 10, 64)
		if err != nil || suffix <= 0 {
			return 0, 0, true, errors.New("invalid suffix")
		}
		if suffix >= size {
			return 0, size - 1, true, nil
		}
		return size - suffix, size - 1, true, nil
	}
	s, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || s < 0 || s >= size {
		return 0, 0, true, errors.New("start out of range")
	}
	if parts[1] == "" {
		return s, size - 1, true, nil
	}
	e, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil || e < s {
		return 0, 0, true, errors.New("end out of range")
	}
	if e >= size {
		e = size - 1
	}
	return s, e, true, nil
}

func (h HTTP) downloadArtifact(w http.ResponseWriter, r *http.Request) {
	c, ok := h.authenticate(r)
	if !ok {
		handleError(w, scheduler.Unauthenticated())
		return
	}
	if !c.Has("artifacts:read") && !c.CanAdminJobs() {
		if h.Store != nil {
			h.Store.RecordAudit(r.Context(), store.AuditInput{
				ActorType: "caller", Owner: c.Owner, Subject: c.Subject,
				Action: "auth.scope_denied", ResourceID: r.URL.Path, Outcome: "FORBIDDEN",
				Detail: "missing artifacts:read or jobs:admin", RequestID: requestID(w), TraceID: traceID(w),
			})
		}
		handleError(w, scheduler.Denied())
		return
	}
	jobID, err := scheduler.ParseID(r.PathValue("id"), 'J')
	if err != nil {
		invalid(w)
		return
	}
	artID, err := scheduler.ParseID(r.PathValue("artifact_id"), 'R')
	if err != nil {
		invalid(w)
		return
	}
	meta, pf, err := h.Store.OpenJobArtifactContentForCaller(r.Context(), c, jobID, artID)
	if err != nil {
		handleError(w, err)
		return
	}
	defer pf.Close()

	start, end, hasRange, rerr := parseByteRange(r.Header.Get("Range"), meta.Size)
	if rerr != nil {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", meta.Size))
		failure(w, 416, "RANGE_NOT_SATISFIABLE", "Requested byte range is outside artifact bounds.")
		return
	}

	w.Header().Set("Content-Type", meta.MediaType)
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("ETag", `"sha256:`+meta.SHA256+`"`)
	w.Header().Set("X-Content-SHA256", meta.SHA256)
	w.Header().Set("X-Content-Type-Options", "nosniff")

	if meta.Size == 0 {
		w.Header().Set("Content-Length", "0")
		w.WriteHeader(200)
		return
	}
	length := end - start + 1
	if _, err := pf.Seek(start, io.SeekStart); err != nil {
		handleError(w, err)
		return
	}
	w.Header().Set("Content-Length", strconv.FormatInt(length, 10))
	if hasRange {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, meta.Size))
		w.WriteHeader(206)
	} else {
		w.WriteHeader(200)
	}
	_, _ = io.CopyBuffer(w, io.LimitReader(pf, length), make([]byte, 32*1024))
}

func (h HTTP) serviceIdempotencyKey(r *http.Request) (string, bool) {
	vals := r.Header.Values("X-Fabric-Idempotency-Key")
	if len(vals) == 0 {
		vals = r.Header.Values("Idempotency-Key")
	}
	if len(vals) != 1 || !scheduler.ValidBoundedASCII(vals[0], 128) {
		return "", false
	}
	return vals[0], true
}

func (h HTTP) deployService(w http.ResponseWriter, r *http.Request) {
	c, ok := h.caller(w, r, "services:manage")
	if !ok {
		return
	}
	if !c.CanManageServices() {
		handleError(w, scheduler.Denied())
		return
	}
	key, ok := h.serviceIdempotencyKey(r)
	if !ok {
		invalid(w)
		return
	}
	r.Body = http.MaxBytesReader(baseWriter(w), r.Body, maxJobBodyBytes)
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		if strings.Contains(err.Error(), "too large") {
			failure(w, 413, "PAYLOAD_TOO_LARGE", "Request body too large.")
			return
		}
		invalid(w)
		return
	}
	var in store.DeployServiceInput
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&in); err != nil {
		invalid(w)
		return
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		invalid(w)
		return
	}
	in.RequestID = requestID(w)
	in.TraceID = traceID(w)
	out, err := h.Store.DeployService(r.Context(), c, key, in)
	if err != nil {
		handleError(w, err)
		return
	}
	statusCode := 201
	if out.Replayed != nil && *out.Replayed {
		statusCode = 200
	}
	writeJSON(w, statusCode, out)
}

func (h HTTP) listServices(w http.ResponseWriter, r *http.Request) {
	c, ok := h.caller(w, r, "services:read")
	if !ok {
		return
	}
	stateFilter := r.URL.Query().Get("state")
	out, err := h.Store.ListServices(r.Context(), c, stateFilter)
	if err != nil {
		handleError(w, err)
		return
	}
	writeJSON(w, 200, map[string]any{"services": out})
}

func (h HTTP) getService(w http.ResponseWriter, r *http.Request) {
	c, ok := h.caller(w, r, "services:read")
	if !ok {
		return
	}
	id, err := scheduler.ParseServiceID(r.PathValue("id"))
	if err != nil {
		invalid(w)
		return
	}
	out, err := h.Store.GetService(r.Context(), c, id)
	if err != nil {
		handleError(w, err)
		return
	}
	writeJSON(w, 200, out)
}

func (h HTTP) stopService(w http.ResponseWriter, r *http.Request) {
	c, ok := h.caller(w, r, "services:manage")
	if !ok {
		return
	}
	if !c.CanManageServices() {
		handleError(w, scheduler.Denied())
		return
	}
	key, ok := h.serviceIdempotencyKey(r)
	if !ok {
		invalid(w)
		return
	}
	id, err := scheduler.ParseServiceID(r.PathValue("id"))
	if err != nil {
		invalid(w)
		return
	}
	out, err := h.Store.StopService(r.Context(), c, id, key, requestID(w), traceID(w))
	if err != nil {
		handleError(w, err)
		return
	}
	writeJSON(w, 200, out)
}

func (h HTTP) startService(w http.ResponseWriter, r *http.Request) {
	c, ok := h.caller(w, r, "services:manage")
	if !ok {
		return
	}
	if !c.CanManageServices() {
		handleError(w, scheduler.Denied())
		return
	}
	key, ok := h.serviceIdempotencyKey(r)
	if !ok {
		invalid(w)
		return
	}
	id, err := scheduler.ParseServiceID(r.PathValue("id"))
	if err != nil {
		invalid(w)
		return
	}
	out, err := h.Store.StartService(r.Context(), c, id, key, requestID(w), traceID(w))
	if err != nil {
		handleError(w, err)
		return
	}
	writeJSON(w, 200, out)
}

func (h HTTP) listServiceEvents(w http.ResponseWriter, r *http.Request) {
	c, ok := h.caller(w, r, "services:read")
	if !ok {
		return
	}
	id, err := scheduler.ParseServiceID(r.PathValue("id"))
	if err != nil {
		invalid(w)
		return
	}
	limit := store.DefaultServiceEventsLimit
	if raw := r.URL.Query().Get("limit"); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v < 1 || v > store.MaxServiceEventsLimit {
			invalid(w)
			return
		}
		limit = v
	}
	out, err := h.Store.ListServiceEvents(r.Context(), c, id, limit)
	if err != nil {
		handleError(w, err)
		return
	}
	writeJSON(w, 200, map[string]any{"service_id": r.PathValue("id"), "events": out})
}
