package dashboard

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/CinarAksoy/Compute-Fabric/internal/client"
	"github.com/CinarAksoy/Compute-Fabric/internal/demo"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
)

const (
	SessionCookieName    = "fabric_dash_session"
	CSRFHeaderName       = "X-Fabric-CSRF"
	DefaultListenAddr    = "127.0.0.1:18080"
	BFFVersion           = "1.8.0"
	MaxPreviewBytes      = 64 << 10 // 64 KiB
	MaxDownloadBytes     = 256 << 20 // 256 MiB
	MaxBFFBodyBytes      = 16 << 10 // 16 KiB
	MaxConcurrentDLs     = 4
	LaunchFragmentKey    = "launch"
	launchTokenHexLen    = 64
	maxObservedTokens    = 8
	authExchangePath     = "/api/auth/exchange"
	healthPath           = "/api/health"
	ContentSecurityValue = "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; font-src 'self'; connect-src 'self'; object-src 'none'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'"
)

var (
	keyPattern      = regexp.MustCompile(`^[A-Za-z0-9._~-]{1,128}$`)
	cursorPattern   = regexp.MustCompile(`^[1-9][0-9]{0,17}$`)
	bearerRedactRe  = regexp.MustCompile(`(?i)bearer\s+[A-Za-z0-9._~+/=-]+`)
	authHdrRedactRe = regexp.MustCompile(`(?i)authorization\s*:\s*[^\r\n,;]+`)
	safeFilenameRe  = regexp.MustCompile(`[^A-Za-z0-9._-]`)
	portRe          = regexp.MustCompile(`^[0-9]{1,5}$`)

	errTokenUnavailable = errors.New("owner credential source unreadable")
)

type Config struct {
	ListenAddr    string
	ControllerURL string
	TrustedCA     string
	// Token is a static owner bearer token (FABRIC_CALLER_TOKEN).
	Token string
	// TokenProvider, when set, supplies the bearer token for every upstream
	// request instead of Token, so a rotated FABRIC_CALLER_TOKEN_FILE takes
	// effect without restarting the BFF.
	TokenProvider func() (string, error)
	DevProxyURL   string
	Logger        *slog.Logger
	// OnLaunchURL receives the next one-time launch URL after a browser
	// consumes the current one. fabric-dashboard prints it to stdout only.
	OnLaunchURL func(launchURL string)
	// Optional same-host local Worker state directory (FABRIC_WORKER_STATE).
	// When empty, /api/local-worker/* routes return 404 LOCAL_WORKER_DISABLED.
	LocalWorkerStateDir  string
	LocalWorkerDockerBin string
	LocalServiceSweep    func(context.Context) ([]string, error)
	// LocalStopWait bounds how long POST /api/local-worker/stop waits for the
	// Worker to confirm the emergency stop (default 5s).
	LocalStopWait time.Duration
}

type Server struct {
	cfg           Config
	agent         *client.AgentClient
	tokens        *tokenSource
	controllerURL string
	allowedHost   string
	allowedOrigin string
	sessionToken  string
	csrfToken     string
	authMu        sync.Mutex
	launchToken   string
	downloads     chan struct{}
	staticFS      fs.FS
	devProxy      *httputil.ReverseProxy
	logger        *slog.Logger
}

// tokenSource supplies the Controller bearer token per upstream request and
// remembers the most recent distinct tokens so redact() also scrubs a token
// that was rotated out while a request was in flight.
type tokenSource struct {
	provider func() (string, error)
	mu       sync.Mutex
	seen     []string
}

func (t *tokenSource) Token() (string, error) {
	tok, err := t.provider()
	if err != nil || tok == "" {
		return "", errTokenUnavailable
	}
	t.observe(tok)
	return tok, nil
}

func (t *tokenSource) observe(tok string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, s := range t.seen {
		if s == tok {
			return
		}
	}
	t.seen = append(t.seen, tok)
	if len(t.seen) > maxObservedTokens {
		t.seen = t.seen[len(t.seen)-maxObservedTokens:]
	}
}

func (t *tokenSource) observed() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]string(nil), t.seen...)
}

// parseLoopbackPort accepts only a plain decimal port (no sign, at most five
// digits) in 0..65535.
func parseLoopbackPort(raw string) (int, bool) {
	if !portRe.MatchString(raw) {
		return 0, false
	}
	port, err := strconv.Atoi(raw)
	if err != nil || port > 65535 {
		return 0, false
	}
	return port, true
}

// ParseLoopbackListen validates that addr is exactly 127.0.0.1:<port> or
// [::1]:<port> with a plain numeric port. Hostnames such as localhost, other
// 127.0.0.0/8 addresses, wildcard addresses (0.0.0.0, ::), and LAN IPs are
// rejected so DNS or interface config cannot expose the owner dashboard.
func ParseLoopbackListen(addr string) (string, error) {
	if addr == "" {
		addr = DefaultListenAddr
	}
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return "", fmt.Errorf("invalid --listen address %q: expected 127.0.0.1:<port> or [::1]:<port>", addr)
	}
	if host != "127.0.0.1" && host != "::1" {
		return "", fmt.Errorf("refusing non-loopback listen address %q: dashboard must bind strictly to 127.0.0.1 or [::1]", addr)
	}
	port, ok := parseLoopbackPort(portStr)
	if !ok {
		return "", fmt.Errorf("invalid port in --listen address %q", addr)
	}
	return net.JoinHostPort(host, strconv.Itoa(port)), nil
}

// ParseLoopbackProxyURL validates the development-only Vite proxy target.
func ParseLoopbackProxyURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("invalid --dev-proxy URL %q", raw)
	}
	if host := u.Hostname(); host != "127.0.0.1" && host != "::1" {
		return nil, fmt.Errorf("refusing non-loopback --dev-proxy host %q: must use 127.0.0.1 or [::1]", host)
	}
	if port, ok := parseLoopbackPort(u.Port()); !ok || port == 0 {
		return nil, fmt.Errorf("--dev-proxy URL %q must include an explicit numeric port", raw)
	}
	return u, nil
}

func randomSecret() (string, error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b[:]), nil
}

func randomKey() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func randomLaunchToken() (string, error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func NewServer(cfg Config) (*Server, error) {
	normalizedListen, err := ParseLoopbackListen(cfg.ListenAddr)
	if err != nil {
		return nil, err
	}
	if cfg.Token == "" && cfg.TokenProvider == nil {
		return nil, errors.New("caller token required (prefer FABRIC_CALLER_TOKEN_FILE)")
	}
	httpClient, err := client.NewHTTP(cfg.ControllerURL, cfg.TrustedCA)
	if err != nil {
		return nil, err
	}
	return newServerWithClient(cfg, normalizedListen, httpClient)
}

func newServerWithClient(cfg Config, normalizedListen string, httpClient *client.HTTP) (*Server, error) {
	sessionTok, err := randomSecret()
	if err != nil {
		return nil, err
	}
	csrfTok, err := randomSecret()
	if err != nil {
		return nil, err
	}
	launchTok, err := randomLaunchToken()
	if err != nil {
		return nil, err
	}
	staticFS, err := distFS()
	if err != nil {
		return nil, err
	}
	var devProxy *httputil.ReverseProxy
	if cfg.DevProxyURL != "" {
		target, perr := ParseLoopbackProxyURL(cfg.DevProxyURL)
		if perr != nil {
			return nil, perr
		}
		devProxy = httputil.NewSingleHostReverseProxy(target)
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	provider := cfg.TokenProvider
	if provider == nil {
		static := cfg.Token
		provider = func() (string, error) { return static, nil }
	}
	tokens := &tokenSource{provider: provider}
	// Fail fast on an unreadable credential source; this also seeds redaction.
	if _, err := tokens.Token(); err != nil {
		return nil, err
	}
	agent := client.NewAgentClient(httpClient, "")
	agent.TokenProvider = tokens.Token
	// Keep upstream BFF reads snappy and bounded.
	agent.HTTP.Client.Timeout = 10 * time.Second
	cfg.ListenAddr = normalizedListen
	return &Server{
		cfg:           cfg,
		agent:         agent,
		tokens:        tokens,
		controllerURL: httpClient.URL,
		allowedHost:   normalizedListen,
		allowedOrigin: "http://" + normalizedListen,
		sessionToken:  sessionTok,
		csrfToken:     csrfTok,
		launchToken:   launchTok,
		downloads:     make(chan struct{}, MaxConcurrentDLs),
		staticFS:      staticFS,
		devProxy:      devProxy,
		logger:        logger,
	}, nil
}

// SetAllowedHost updates the exact loopback Host/Origin value after binding an
// ephemeral port (port 0) in tests or startup.
func (s *Server) SetAllowedHost(hostPort string) {
	s.allowedHost = hostPort
	s.allowedOrigin = "http://" + hostPort
}

func (s *Server) AllowedHost() string { return s.allowedHost }

// LaunchURL returns the current one-time launch URL. The token travels in the
// fragment, which browsers never send in requests or Referer headers.
func (s *Server) LaunchURL() string {
	s.authMu.Lock()
	defer s.authMu.Unlock()
	return s.launchURLLocked()
}

func (s *Server) launchURLLocked() string {
	return "http://" + s.allowedHost + "/#" + LaunchFragmentKey + "=" + s.launchToken
}

// consumeLaunchToken accepts the current launch token exactly once and then
// rotates it, so a replayed or leaked URL cannot mint another session.
func (s *Server) consumeLaunchToken(candidate string) bool {
	if len(candidate) != launchTokenHexLen {
		return false
	}
	s.authMu.Lock()
	ok := len(s.launchToken) == launchTokenHexLen &&
		subtle.ConstantTimeCompare([]byte(candidate), []byte(s.launchToken)) == 1
	var next string
	if ok {
		fresh, err := randomLaunchToken()
		if err != nil {
			// An empty token fails the length check, so no URL is valid until restart.
			fresh = ""
		}
		s.launchToken = fresh
		if fresh != "" {
			next = s.launchURLLocked()
		}
	}
	s.authMu.Unlock()
	if next != "" && s.cfg.OnLaunchURL != nil {
		s.cfg.OnLaunchURL(next)
	}
	return ok
}

func (s *Server) hasSession(r *http.Request) bool {
	cookie, err := r.Cookie(SessionCookieName)
	return err == nil && subtle.ConstantTimeCompare([]byte(cookie.Value), []byte(s.sessionToken)) == 1
}

// isPublicAPI lists the only /api/* routes reachable without a session:
// a liveness probe and the launch-token exchange that mints the session.
func isPublicAPI(r *http.Request) bool {
	switch r.URL.Path {
	case healthPath:
		return r.Method == http.MethodGet || r.Method == http.MethodHead
	case authExchangePath:
		return r.Method == http.MethodPost
	}
	return false
}

func (s *Server) redact(msg string) string {
	if msg == "" {
		return ""
	}
	for _, tok := range s.tokens.observed() {
		msg = strings.ReplaceAll(msg, tok, "[REDACTED]")
	}
	msg = bearerRedactRe.ReplaceAllString(msg, "Bearer [REDACTED]")
	msg = authHdrRedactRe.ReplaceAllString(msg, "Authorization: [REDACTED]")
	if len(msg) > 512 {
		msg = msg[:512]
	}
	return msg
}

func (s *Server) ListenAndServe(ctx context.Context, onReady func(url string)) error {
	ln, err := net.Listen("tcp", s.cfg.ListenAddr)
	if err != nil {
		return err
	}
	defer ln.Close()
	s.SetAllowedHost(ln.Addr().String())
	urlStr := "http://" + s.allowedHost
	httpSrv := &http.Server{
		Handler:           s.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	errCh := make(chan error, 1)
	go func() {
		err := httpSrv.Serve(ln)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		errCh <- err
	}()
	if onReady != nil {
		onReady(urlStr)
	}
	select {
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutCtx)
		return <-errCh
	case err := <-errCh:
		return err
	}
}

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

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET "+healthPath, s.handleHealth)
	mux.HandleFunc("POST "+authExchangePath, s.handleAuthExchange)
	mux.HandleFunc("GET /api/bootstrap", s.handleBootstrap)
	mux.HandleFunc("GET /api/overview", s.handleOverview)
	mux.HandleFunc("GET /api/devices", s.handleDevices)
	mux.HandleFunc("GET /api/jobs", s.handleListJobs)
	mux.HandleFunc("POST /api/jobs", s.handleSubmitJob)
	mux.HandleFunc("GET /api/jobs/{id}", s.handleGetJob)
	mux.HandleFunc("GET /api/jobs/{id}/timeline", s.handleJobTimeline)
	mux.HandleFunc("GET /api/jobs/{id}/artifacts", s.handleListArtifacts)
	mux.HandleFunc("GET /api/jobs/{id}/artifacts/{artifact_id}", s.handleGetArtifact)
	mux.HandleFunc("GET /api/jobs/{id}/artifacts/{artifact_id}/preview", s.handlePreviewArtifact)
	mux.HandleFunc("GET /api/jobs/{id}/artifacts/{artifact_id}/content", s.handleDownloadArtifact)
	mux.HandleFunc("POST /api/jobs/{id}/pause", s.handlePauseJob)
	mux.HandleFunc("POST /api/jobs/{id}/resume", s.handleResumeJob)
	mux.HandleFunc("POST /api/jobs/{id}/cancel", s.handleCancelJob)
	mux.HandleFunc("GET /api/approvals", s.handleListApprovals)
	mux.HandleFunc("GET /api/approvals/{id}", s.handleGetApproval)
	mux.HandleFunc("POST /api/approvals/{id}/approve", s.handleApprovalDecision("APPROVE"))
	mux.HandleFunc("POST /api/approvals/{id}/deny", s.handleApprovalDecision("DENY"))
	mux.HandleFunc("POST /api/approvals/{id}/revoke", s.handleRevokeApproval)
	mux.HandleFunc("GET /api/sessions", s.handleListSessions)
	mux.HandleFunc("GET /api/sessions/{id}", s.handleGetSession)
	mux.HandleFunc("POST /api/sessions/{id}/close", s.handleCloseSession)
	mux.HandleFunc("GET /api/services", s.handleListServices)
	mux.HandleFunc("POST /api/services", s.handleDeployService)
	mux.HandleFunc("GET /api/services/{id}", s.handleGetService)
	mux.HandleFunc("GET /api/services/{id}/events", s.handleListServiceEvents)
	mux.HandleFunc("POST /api/services/{id}/stop", s.handleStopService)
	mux.HandleFunc("POST /api/services/{id}/start", s.handleStartService)
	mux.HandleFunc("GET /api/monitoring/summary", s.handleMonitoringSummary)
	mux.HandleFunc("GET /api/audit-events", s.handleAuditEvents)
	mux.HandleFunc("GET /api/local-worker/status", s.handleLocalWorkerStatus)
	mux.HandleFunc("POST /api/local-worker/policy", s.handleLocalWorkerPolicy)
	mux.HandleFunc("POST /api/local-worker/pause", s.handleLocalWorkerPause)
	mux.HandleFunc("POST /api/local-worker/stop", s.handleLocalWorkerStop)
	mux.HandleFunc("/api/", func(w http.ResponseWriter, r *http.Request) {
		s.writeError(w, 404, "NOT_FOUND", "API endpoint not found.", false)
	})
	mux.HandleFunc("/", s.handleStatic)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w}
		tid := scheduler.NewTraceID()

		// Strict browser security headers on every response.
		rec.Header().Set("Content-Security-Policy", ContentSecurityValue)
		rec.Header().Set("X-Content-Type-Options", "nosniff")
		rec.Header().Set("X-Frame-Options", "DENY")
		rec.Header().Set("Referrer-Policy", "no-referrer")
		isAPI := strings.HasPrefix(r.URL.Path, "/api/")
		if isAPI {
			rec.Header().Set("Cache-Control", "no-store")
		}

		// Anti-DNS-rebinding Host validation (rejects foreign Host headers on all routes).
		if r.Host != s.allowedHost {
			s.writeError(rec, 403, "FORBIDDEN", "Invalid Host header for loopback dashboard.", false)
			s.logReq(r, mux, rec.status, start, tid)
			return
		}

		// Every /api/* route except health and the launch exchange requires the
		// session cookie, which only the exchange mints. A local process that
		// can reach the port but never saw the launch URL stops here, before
		// any Controller call, whatever Origin or Fetch Metadata it forges.
		if isAPI && !isPublicAPI(r) && !s.hasSession(r) {
			s.writeError(rec, 401, "UNAUTHENTICATED", "Dashboard session required; open the one-time launch URL printed by fabric-dashboard.", false)
			s.logReq(r, mux, rec.status, start, tid)
			return
		}

		// Origin / Sec-Fetch-Site on every mutating API request, plus the CSRF
		// token on every mutation except the exchange that issues it.
		if isAPI && r.Method != http.MethodGet && r.Method != http.MethodHead {
			if !s.sameOriginRequest(r) || (r.URL.Path != authExchangePath && !s.validCSRF(r)) {
				s.writeError(rec, 403, "FORBIDDEN", "Cross-origin or missing CSRF token rejected.", false)
				s.logReq(r, mux, rec.status, start, tid)
				return
			}
		}

		ctx := client.WithTraceID(r.Context(), tid)
		mux.ServeHTTP(rec, r.WithContext(ctx))
		s.logReq(r, mux, rec.status, start, tid)
	})
}

func (s *Server) logReq(r *http.Request, mux *http.ServeMux, status int, start time.Time, tid string) {
	_, route := mux.Handler(r)
	if route == "" {
		route = "static"
	}
	if status == 0 {
		status = http.StatusOK
	}
	// Never log query strings, cookies, Authorization headers, CSRF tokens, or bodies.
	s.logger.LogAttrs(context.Background(), slog.LevelInfo, "dashboard request",
		slog.String("method", r.Method),
		slog.String("route", route),
		slog.Int("status", status),
		slog.Int64("duration_ms", time.Since(start).Milliseconds()),
		slog.String("trace_id", tid),
	)
}

func (s *Server) sameOriginRequest(r *http.Request) bool {
	sfs := r.Header.Get("Sec-Fetch-Site")
	if sfs != "" && sfs != "same-origin" {
		return false
	}
	origin := r.Header.Get("Origin")
	if origin != "" && origin != s.allowedOrigin {
		return false
	}
	return origin != "" || sfs == "same-origin"
}

func (s *Server) validCSRF(r *http.Request) bool {
	return s.hasSession(r) && subtle.ConstantTimeCompare([]byte(r.Header.Get(CSRFHeaderName)), []byte(s.csrfToken)) == 1
}

func (s *Server) setSessionCookie(w http.ResponseWriter) {
	http.SetCookie(w, &http.Cookie{
		Name:     SessionCookieName,
		Value:    s.sessionToken,
		Path:     "/",
		HttpOnly: true,
		SameSite: http.SameSiteStrictMode,
	})
}

func (s *Server) writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func (s *Server) writeError(w http.ResponseWriter, status int, code, message string, retryable bool) {
	s.writeJSON(w, status, map[string]any{
		"code":      code,
		"message":   s.redact(message),
		"retryable": retryable,
	})
}

func (s *Server) writeUpstreamError(w http.ResponseWriter, err error, jobsListEndpoint bool) {
	var apiErr *client.APIError
	if errors.As(err, &apiErr) {
		code := apiErr.Code
		msg := s.redact(apiErr.Message)
		switch {
		case jobsListEndpoint && apiErr.Status == 404:
			code = "JOBS_LIST_UNSUPPORTED"
			msg = "Connected Controller does not expose GET /v1/jobs yet (requires Step 14 / OpenAPI v1.8.0)."
		case apiErr.Status == 401:
			// Distinct from the BFF's own UNAUTHENTICATED (missing dashboard
			// session) so the SPA never mistakes a revoked owner token for a
			// lost browser session.
			code = "CONTROLLER_UNAUTHENTICATED"
			msg = "Controller rejected the dashboard owner token (revoked, expired, or rotated); check FABRIC_CALLER_TOKEN_FILE."
		}
		s.writeJSON(w, apiErr.Status, map[string]any{
			"code":       code,
			"message":    msg,
			"retryable":  apiErr.Retryable,
			"request_id": apiErr.RequestID,
			"guidance":   s.redact(apiErr.Guidance),
		})
		return
	}
	if errors.Is(err, errTokenUnavailable) {
		s.writeError(w, 503, "UNAVAILABLE", "Owner credential source unreadable; check FABRIC_CALLER_TOKEN_FILE.", true)
		return
	}
	if errors.Is(err, client.ErrUnavailable) || errors.Is(err, context.DeadlineExceeded) {
		s.writeError(w, 503, "UNAVAILABLE", "Controller connection failed or timed out.", true)
		return
	}
	s.writeError(w, 502, "UPSTREAM_ERROR", err.Error(), false)
}

// requireJSONContentType accepts only application/json with an absent or
// UTF-8 charset, and writes 415 otherwise.
func (s *Server) requireJSONContentType(w http.ResponseWriter, r *http.Request) bool {
	media, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" || (params["charset"] != "" && !strings.EqualFold(params["charset"], "utf-8")) {
		s.writeError(w, 415, "UNSUPPORTED_MEDIA_TYPE", "Expected application/json.", false)
		return false
	}
	return true
}

func (s *Server) readJSONBody(w http.ResponseWriter, r *http.Request, dst any, allowEmpty bool) bool {
	if allowEmpty && r.ContentLength == 0 {
		return true
	}
	if !s.requireJSONContentType(w, r) {
		return false
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxBFFBodyBytes))
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		s.writeError(w, 413, "PAYLOAD_TOO_LARGE", "Request body too large.", false)
		return false
	}
	if err != nil || !utf8.Valid(raw) {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid request body.", false)
		return false
	}
	if allowEmpty && len(bytes.TrimSpace(raw)) == 0 {
		return true
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid JSON fields.", false)
		return false
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Unexpected trailing JSON content.", false)
		return false
	}
	return true
}

func (s *Server) idempotencyKey(r *http.Request) (string, bool) {
	vals := r.Header.Values("Idempotency-Key")
	if len(vals) == 0 {
		key, err := randomKey()
		return key, err == nil
	}
	if len(vals) != 1 || !keyPattern.MatchString(vals[0]) {
		return "", false
	}
	return vals[0], true
}

func (s *Server) sanitizeService(svc client.ServiceInfo) client.ServiceInfo {
	host := svc.Endpoint.Host
	if ip := net.ParseIP(host); ip == nil || !ip.IsLoopback() {
		svc.Endpoint.Host = "127.0.0.1"
		svc.Endpoint.AccessHint = "Non-loopback host suppressed; verify Worker loopback binding."
	}
	if svc.Instance != nil && svc.Instance.LastDiagnostic != "" {
		svc.Instance.LastDiagnostic = s.redact(svc.Instance.LastDiagnostic)
	}
	return svc
}

func sanitizeServiceEvents(events []client.ServiceHealthEvent, redact func(string) string) []client.ServiceHealthEvent {
	out := make([]client.ServiceHealthEvent, len(events))
	copy(out, events)
	for i := range out {
		if out[i].Diagnostic != "" {
			out[i].Diagnostic = redact(out[i].Diagnostic)
		}
	}
	return out
}

func (s *Server) handleStatic(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		s.writeError(w, 405, "METHOD_NOT_ALLOWED", "Method not allowed.", false)
		return
	}
	if s.devProxy != nil {
		s.devProxy.ServeHTTP(w, r)
		return
	}
	clean := path.Clean("/" + r.URL.Path)
	if strings.Contains(clean, "..") {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid path.", false)
		return
	}
	rel := strings.TrimPrefix(clean, "/")
	if rel != "" {
		if info, err := fs.Stat(s.staticFS, rel); err == nil && !info.IsDir() {
			http.FileServerFS(s.staticFS).ServeHTTP(w, r)
			return
		}
	}
	// SPA fallback serves index.html. Static assets hold no secrets and never
	// mint a session; only POST /api/auth/exchange does.
	data, err := fs.ReadFile(s.staticFS, "index.html")
	if err != nil {
		s.writeError(w, 500, "INTERNAL", "Dashboard assets unavailable.", false)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(200)
	if r.Method == http.MethodGet {
		_, _ = w.Write(data)
	}
}

func capStatus(err error) string {
	if err == nil {
		return "ok"
	}
	var apiErr *client.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.Status {
		case 401:
			return "unauthenticated"
		case 403:
			return "forbidden"
		case 404:
			return "unsupported"
		default:
			return "error"
		}
	}
	return "unavailable"
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	s.writeJSON(w, 200, map[string]any{"status": "ok", "version": BFFVersion})
}

// handleAuthExchange trades the one-time launch token for the HttpOnly
// session cookie and returns the in-memory CSRF token.
func (s *Server) handleAuthExchange(w http.ResponseWriter, r *http.Request) {
	var body struct {
		LaunchToken string `json:"launch_token"`
	}
	if !s.readJSONBody(w, r, &body, false) {
		return
	}
	if !s.consumeLaunchToken(body.LaunchToken) {
		s.writeError(w, 401, "UNAUTHENTICATED", "Launch token is invalid or already used; use the latest launch URL printed by fabric-dashboard.", false)
		return
	}
	s.setSessionCookie(w)
	s.writeJSON(w, 200, map[string]any{"authenticated": true, "csrf_token": s.csrfToken})
}

// handleBootstrap is reachable only with a valid session cookie (see Handler).
func (s *Server) handleBootstrap(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	var (
		wg               sync.WaitGroup
		devicesErr       error
		jobsListErr      error
		monitoringErr    error
		approvalsErr     error
		sessionsErr      error
		servicesErr      error
		auditErr         error
		devicesCount     int
		controllerStatus = "connected"
	)

	probe := func(fn func(context.Context) error, dst *error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			pctx, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()
			*dst = fn(pctx)
		}()
	}

	probe(func(c context.Context) error {
		devs, err := s.agent.ListDeviceInfos(c)
		if err == nil {
			devicesCount = len(devs)
		}
		return err
	}, &devicesErr)
	probe(func(c context.Context) error {
		_, err := s.agent.ListJobs(c, client.ListJobsOptions{Subject: "all", Limit: 1})
		return err
	}, &jobsListErr)
	probe(func(c context.Context) error {
		_, err := s.agent.GetMonitoringSummary(c, "24h", "all")
		return err
	}, &monitoringErr)
	probe(func(c context.Context) error {
		_, err := s.agent.ListApprovals(c, "PENDING", 1)
		return err
	}, &approvalsErr)
	probe(func(c context.Context) error {
		_, err := s.agent.ListAgentSessions(c, "all", "", 1)
		return err
	}, &sessionsErr)
	probe(func(c context.Context) error {
		_, err := s.agent.ListServices(c, "")
		return err
	}, &servicesErr)
	probe(func(c context.Context) error {
		_, err := s.agent.ListAuditEvents(c, "", "", 1)
		return err
	}, &auditErr)
	wg.Wait()

	var controllerError string
	if devicesErr != nil {
		controllerStatus = capStatus(devicesErr)
		controllerError = s.redact(devicesErr.Error())
	}

	s.writeJSON(w, 200, map[string]any{
		"csrf_token":           s.csrfToken,
		"controller_url":       s.controllerURL,
		"listen_addr":          s.allowedHost,
		"version":              BFFVersion,
		"connected":            devicesErr == nil,
		"controller_status":    controllerStatus,
		"controller_error":     controllerError,
		"device_count":         devicesCount,
		"local_worker_enabled": s.localWorkerEnabled(),
		"capabilities": map[string]string{
			"devices":    capStatus(devicesErr),
			"jobs_list":  capStatus(jobsListErr),
			"monitoring": capStatus(monitoringErr),
			"approvals":  capStatus(approvalsErr),
			"sessions":   capStatus(sessionsErr),
			"services":   capStatus(servicesErr),
			"audit":      capStatus(auditErr),
		},
	})
}

var overviewParts = []string{"devices", "monitoring", "approvals", "services", "audit_events", "jobs_list"}

// parseOverviewParts reads the optional comma-separated parts filter, which
// lets the SPA skip capabilities bootstrap reported as forbidden instead of
// re-triggering a Controller denial audit on every poll.
func parseOverviewParts(raw string) (map[string]bool, bool) {
	want := map[string]bool{}
	if raw == "" {
		for _, p := range overviewParts {
			want[p] = true
		}
		return want, true
	}
	for _, p := range strings.Split(raw, ",") {
		if !slices.Contains(overviewParts, p) {
			return nil, false
		}
		want[p] = true
	}
	return want, true
}

func (s *Server) handleOverview(w http.ResponseWriter, r *http.Request) {
	want, ok := parseOverviewParts(r.URL.Query().Get("parts"))
	if !ok {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid overview parts filter.", false)
		return
	}
	ctx := r.Context()
	var (
		wg                sync.WaitGroup
		mu                sync.Mutex
		devices           = []client.DeviceInfo{}
		monitoring        *client.MonitoringSummary
		pendingApprovals  = []client.Approval{}
		services          = []client.ServiceInfo{}
		auditEvents       = []client.AuditEvent{}
		jobsListSupported = true
		errs              = map[string]string{}
	)
	recordErr := func(key string, err error) {
		if err == nil {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		var apiErr *client.APIError
		if errors.As(err, &apiErr) && key == "jobs_list" && apiErr.Status == 404 {
			jobsListSupported = false
		}
		errs[key] = s.redact(err.Error())
	}
	runPart := func(key string, fn func(context.Context) error) {
		if !want[key] {
			return
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			pctx, cancel := context.WithTimeout(ctx, 4*time.Second)
			defer cancel()
			recordErr(key, fn(pctx))
		}()
	}

	runPart("devices", func(c context.Context) error {
		d, err := s.agent.ListDeviceInfos(c)
		if err == nil && d != nil {
			mu.Lock()
			devices = d
			mu.Unlock()
		}
		return err
	})
	runPart("monitoring", func(c context.Context) error {
		m, err := s.agent.GetMonitoringSummary(c, "24h", "all")
		if err == nil {
			mu.Lock()
			monitoring = m
			mu.Unlock()
		}
		return err
	})
	runPart("approvals", func(c context.Context) error {
		a, err := s.agent.ListApprovals(c, "PENDING", 50)
		if err == nil && a != nil {
			mu.Lock()
			pendingApprovals = a
			mu.Unlock()
		}
		return err
	})
	runPart("services", func(c context.Context) error {
		svcs, err := s.agent.ListServices(c, "")
		if err == nil && svcs != nil {
			sanitized := make([]client.ServiceInfo, 0, len(svcs))
			for _, sv := range svcs {
				sanitized = append(sanitized, s.sanitizeService(sv))
			}
			mu.Lock()
			services = sanitized
			mu.Unlock()
		}
		return err
	})
	runPart("audit_events", func(c context.Context) error {
		ev, err := s.agent.ListAuditEvents(c, "", "", 15)
		if err == nil && ev != nil {
			mu.Lock()
			auditEvents = ev
			mu.Unlock()
		}
		return err
	})
	runPart("jobs_list", func(c context.Context) error {
		_, err := s.agent.ListJobs(c, client.ListJobsOptions{Subject: "all", Limit: 1})
		return err
	})
	wg.Wait()

	s.writeJSON(w, 200, map[string]any{
		"generated_at":        time.Now().UTC(),
		"controller_url":      s.controllerURL,
		"devices":             devices,
		"monitoring":          monitoring,
		"pending_approvals":   pendingApprovals,
		"services":            services,
		"audit_events":        auditEvents,
		"jobs_list_supported": jobsListSupported,
		"errors":              errs,
	})
}

func (s *Server) handleDevices(w http.ResponseWriter, r *http.Request) {
	devs, err := s.agent.ListDeviceInfos(r.Context())
	if err != nil {
		s.writeUpstreamError(w, err, false)
		return
	}
	if devs == nil {
		devs = []client.DeviceInfo{}
	}
	s.writeJSON(w, 200, map[string]any{"devices": devs})
}

func (s *Server) handleListJobs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	opts := client.ListJobsOptions{
		State:     q.Get("state"),
		CommandID: q.Get("command_id"),
		Subject:   q.Get("subject"),
		Limit:     25,
	}
	if opts.Subject == "" {
		opts.Subject = "all"
	}
	if len(opts.Subject) > 64 {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid subject filter.", false)
		return
	}
	if opts.State != "" {
		switch opts.State {
		case "QUEUED", "LEASED", "RUNNING", "CHECKPOINTING", "PAUSED", "SUCCEEDED", "FAILED", "LOST", "CANCELLED":
		default:
			s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid state filter.", false)
			return
		}
	}
	if opts.CommandID != "" {
		switch opts.CommandID {
		case "sum", "gpu_demo", "batch", "inventory", scheduler.ProfileIDGoTest, scheduler.CommandExec:
		default:
			s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid command_id filter.", false)
			return
		}
	}
	if rawLim := q.Get("limit"); rawLim != "" {
		n, err := strconv.Atoi(rawLim)
		if err != nil || n < 1 || n > 100 {
			s.writeError(w, 400, "INVALID_ARGUMENT", "Limit must be between 1 and 100.", false)
			return
		}
		opts.Limit = n
	}
	if rawCur := q.Get("cursor"); rawCur != "" {
		if !cursorPattern.MatchString(rawCur) {
			s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid cursor.", false)
			return
		}
		opts.Cursor = rawCur
	}
	list, err := s.agent.ListJobs(r.Context(), opts)
	if err != nil {
		s.writeUpstreamError(w, err, true)
		return
	}
	if list.Jobs == nil {
		list.Jobs = []client.JobSummary{}
	}
	s.writeJSON(w, 200, list)
}

func (s *Server) handleSubmitJob(w http.ResponseWriter, r *http.Request) {
	key, ok := s.idempotencyKey(r)
	if !ok {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid Idempotency-Key header.", false)
		return
	}
	var req struct {
		CommandID      string   `json:"command_id"`
		Arguments      []string `json:"arguments"`
		CPUCores       uint32   `json:"cpu_cores"`
		MemoryMiB      uint32   `json:"memory_mib"`
		TimeoutSeconds uint32   `json:"timeout_seconds"`
		MinVRAMMiB     uint32   `json:"min_vram_mib"`
		RetryMax       uint32   `json:"retry_max"`
		RetryOnFailure bool     `json:"retry_on_failure"`
		RetryOnLoss    bool     `json:"retry_on_loss"`
	}
	if !s.readJSONBody(w, r, &req, false) {
		return
	}
	if req.RetryMax == 0 {
		req.RetryMax = 1
	}
	if req.RetryMax > 3 {
		s.writeError(w, 400, "INVALID_ARGUMENT", "retry_max must be between 1 and 3.", false)
		return
	}
	spec := scheduler.Spec{
		Command:      req.CommandID,
		Arguments:    req.Arguments,
		Workspace:    "demo",
		Requirements: scheduler.Requirements{CPU: max(req.CPUCores, uint32(1)), Memory: max(req.MemoryMiB, uint32(64)), OS: "ANY", Arch: "ANY"},
		Timeout:      max(req.TimeoutSeconds, uint32(60)),
		Retry:        scheduler.Retry{Max: req.RetryMax, Failure: req.RetryOnFailure, Loss: req.RetryOnLoss},
	}
	switch req.CommandID {
	case "sum":
		if _, err := demo.Sum(req.Arguments); err != nil {
			s.writeError(w, 400, "INVALID_ARGUMENT", "sum requires two valid integer endpoints.", false)
			return
		}
	case "batch":
		if _, err := demo.BatchArguments(req.Arguments); err != nil {
			s.writeError(w, 400, "INVALID_ARGUMENT", "batch requires one valid record count.", false)
			return
		}
		if req.TimeoutSeconds == 0 {
			spec.Timeout = 300
		}
		spec.Checkpoint = &scheduler.CheckpointPolicy{
			Version:        scheduler.CheckpointVersion,
			FormatVersion:  scheduler.CheckpointFormatVersion,
			RuntimeVersion: scheduler.CheckpointRuntimeVersion,
		}
	case scheduler.CommandExec:
		if !scheduler.ValidExecArguments(req.Arguments) {
			s.writeError(w, 400, "INVALID_ARGUMENT", "exec requires a valid non-absolute command name and arguments.", false)
			return
		}
		if req.MemoryMiB == 0 {
			spec.Requirements.Memory = 256
		}
		if req.TimeoutSeconds == 0 {
			spec.Timeout = 3600
		}
	case "gpu_demo":
		if _, _, err := demo.GPUArguments(req.Arguments); err != nil {
			s.writeError(w, 400, "INVALID_ARGUMENT", "gpu_demo requires element count and rounds.", false)
			return
		}
		spec.Requirements.OS = "WINDOWS"
		spec.Requirements.Arch = "AMD64"
		if req.MemoryMiB == 0 {
			spec.Requirements.Memory = 256
		}
		vram := req.MinVRAMMiB
		if vram == 0 {
			vram = scheduler.MinGPUVRAM
		}
		spec.Requirements.GPU = &scheduler.GPURequirements{
			Version: scheduler.GPUVersion,
			Runtime: scheduler.GPURuntime,
			MinVRAM: vram,
		}
	default:
		s.writeError(w, 400, "INVALID_ARGUMENT", "Dashboard submit supports owner workloads: exec, batch, sum.", false)
		return
	}
	res, err := s.agent.SubmitJob(r.Context(), key, spec)
	if err != nil {
		s.writeUpstreamError(w, err, false)
		return
	}
	code := 201
	if res.Replayed {
		code = 200
	}
	s.writeJSON(w, code, res)
}

func (s *Server) handleGetJob(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := scheduler.ParseID(id, 'J'); err != nil {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid job ID.", false)
		return
	}
	job, err := s.agent.GetJob(r.Context(), id)
	if err != nil {
		s.writeUpstreamError(w, err, false)
		return
	}
	s.writeJSON(w, 200, job)
}

func (s *Server) handleJobTimeline(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := scheduler.ParseID(id, 'J'); err != nil {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid job ID.", false)
		return
	}
	tl, err := s.agent.GetJobTimeline(r.Context(), id)
	if err != nil {
		s.writeUpstreamError(w, err, false)
		return
	}
	s.writeJSON(w, 200, tl)
}

func (s *Server) handleListArtifacts(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := scheduler.ParseID(id, 'J'); err != nil {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid job ID.", false)
		return
	}
	q := r.URL.Query()
	opts := client.ListArtifactsOptions{
		AttemptID: q.Get("attempt_id"),
		Cursor:    q.Get("cursor"),
		Limit:     50,
	}
	if opts.AttemptID != "" {
		if _, err := scheduler.ParseID(opts.AttemptID, 'A'); err != nil {
			s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid attempt_id.", false)
			return
		}
	}
	if rawLim := q.Get("limit"); rawLim != "" {
		n, err := strconv.Atoi(rawLim)
		if err != nil || n < 1 || n > 100 {
			s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid limit.", false)
			return
		}
		opts.Limit = n
	}
	list, err := s.agent.ListArtifacts(r.Context(), id, opts)
	if err != nil {
		s.writeUpstreamError(w, err, false)
		return
	}
	if list.Artifacts == nil {
		list.Artifacts = []client.ArtifactInfo{}
	}
	s.writeJSON(w, 200, list)
}

func (s *Server) handleGetArtifact(w http.ResponseWriter, r *http.Request) {
	jobID := r.PathValue("id")
	artID := r.PathValue("artifact_id")
	if _, err := scheduler.ParseID(jobID, 'J'); err != nil {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid job ID.", false)
		return
	}
	if _, err := scheduler.ParseID(artID, 'R'); err != nil {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid artifact ID.", false)
		return
	}
	meta, err := s.agent.GetArtifact(r.Context(), jobID, artID)
	if err != nil {
		s.writeUpstreamError(w, err, false)
		return
	}
	s.writeJSON(w, 200, meta)
}

func (s *Server) handlePreviewArtifact(w http.ResponseWriter, r *http.Request) {
	jobID := r.PathValue("id")
	artID := r.PathValue("artifact_id")
	if _, err := scheduler.ParseID(jobID, 'J'); err != nil {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid job ID.", false)
		return
	}
	if _, err := scheduler.ParseID(artID, 'R'); err != nil {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid artifact ID.", false)
		return
	}
	q := r.URL.Query()
	var offset int64
	if raw := q.Get("offset"); raw != "" {
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || v < 0 {
			s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid offset.", false)
			return
		}
		offset = v
	}
	length := int64(MaxPreviewBytes)
	if raw := q.Get("length"); raw != "" {
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || v < 1 || v > MaxPreviewBytes {
			s.writeError(w, 400, "INVALID_ARGUMENT", "Preview length must be 1..65536.", false)
			return
		}
		length = v
	}
	meta, err := s.agent.GetArtifact(r.Context(), jobID, artID)
	if err != nil {
		s.writeUpstreamError(w, err, false)
		return
	}
	if meta.Expired {
		s.writeError(w, 410, "EXPIRED", "Artifact has expired.", false)
		return
	}
	if meta.Size == 0 {
		s.writeJSON(w, 200, map[string]any{
			"artifact_id":    meta.ArtifactID,
			"name":           meta.Name,
			"media_type":     meta.MediaType,
			"size":           0,
			"sha256":         meta.SHA256,
			"offset":         0,
			"length":         0,
			"truncated":      false,
			"untrusted_data": true,
			"content":        "",
		})
		return
	}
	if offset >= meta.Size {
		s.writeError(w, 416, "RANGE_NOT_SATISFIABLE", "Requested offset exceeds artifact size.", false)
		return
	}
	end := min(offset+length-1, meta.Size-1)
	raw, hdrSHA, err := s.agent.ReadArtifactRange(r.Context(), jobID, artID, offset, end)
	if err != nil {
		s.writeUpstreamError(w, err, false)
		return
	}
	if hdrSHA != "" && hdrSHA != meta.SHA256 {
		s.writeError(w, 502, "INTEGRITY_ERROR", "Upstream artifact digest mismatch.", false)
		return
	}
	truncated := end+1 < meta.Size
	if offset == 0 && !truncated && !bytesMatchDigest(raw, meta.Size, meta.SHA256) {
		s.writeError(w, 502, "INTEGRITY_ERROR", "Artifact bytes do not match the recorded SHA-256.", false)
		return
	}
	s.writeJSON(w, 200, map[string]any{
		"artifact_id":    meta.ArtifactID,
		"name":           meta.Name,
		"media_type":     meta.MediaType,
		"size":           meta.Size,
		"sha256":         meta.SHA256,
		"offset":         offset,
		"length":         len(raw),
		"truncated":      truncated,
		"untrusted_data": true,
		"content":        string(raw),
	})
}

func (s *Server) handleDownloadArtifact(w http.ResponseWriter, r *http.Request) {
	jobID := r.PathValue("id")
	artID := r.PathValue("artifact_id")
	if _, err := scheduler.ParseID(jobID, 'J'); err != nil {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid job ID.", false)
		return
	}
	if _, err := scheduler.ParseID(artID, 'R'); err != nil {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid artifact ID.", false)
		return
	}
	// Each download buffers up to MaxDownloadBytes for verification, so bound
	// how many run at once instead of queueing against the write timeout.
	select {
	case s.downloads <- struct{}{}:
		defer func() { <-s.downloads }()
	default:
		s.writeError(w, 429, "RESOURCE_EXHAUSTED", "Too many concurrent artifact downloads; retry shortly.", true)
		return
	}
	meta, err := s.agent.GetArtifact(r.Context(), jobID, artID)
	if err != nil {
		s.writeUpstreamError(w, err, false)
		return
	}
	if meta.Expired {
		s.writeError(w, 410, "EXPIRED", "Artifact has expired.", false)
		return
	}
	if meta.Size > MaxDownloadBytes {
		s.writeError(w, 413, "PAYLOAD_TOO_LARGE", "Artifact exceeds BFF download limit; use CLI.", false)
		return
	}
	var data []byte
	if meta.Size > 0 {
		var hdrSHA string
		data, hdrSHA, err = s.agent.ReadArtifactRange(r.Context(), jobID, artID, 0, meta.Size-1)
		if err != nil {
			s.writeUpstreamError(w, err, false)
			return
		}
		if hdrSHA != "" && hdrSHA != meta.SHA256 {
			s.writeError(w, 502, "INTEGRITY_ERROR", "Upstream artifact digest mismatch.", false)
			return
		}
	}
	if !bytesMatchDigest(data, meta.Size, meta.SHA256) {
		s.writeError(w, 502, "INTEGRITY_ERROR", "Artifact bytes do not match the recorded SHA-256.", false)
		return
	}
	safeName := strings.ReplaceAll(safeFilenameRe.ReplaceAllString(path.Base(strings.ReplaceAll(meta.Name, `\`, "/")), "_"), "..", "_")
	if safeName == "" || safeName == "." || safeName == "_" {
		safeName = meta.ArtifactID + ".bin"
	}
	// Force safe attachment download; never render workload bytes inline.
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", `attachment; filename="`+safeName+`"`)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("X-Content-SHA256", meta.SHA256)
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.WriteHeader(200)
	_, _ = w.Write(data)
}

// bytesMatchDigest reports whether data is exactly the recorded artifact.
func bytesMatchDigest(data []byte, size int64, wantSHA string) bool {
	if int64(len(data)) != size {
		return false
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]) == strings.ToLower(wantSHA)
}

func (s *Server) handlePauseJob(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := scheduler.ParseID(id, 'J'); err != nil {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid job ID.", false)
		return
	}
	key, ok := s.idempotencyKey(r)
	if !ok {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid Idempotency-Key header.", false)
		return
	}
	var body struct {
		Mode string `json:"mode"`
	}
	if !s.readJSONBody(w, r, &body, true) {
		return
	}
	if body.Mode != "" && body.Mode != "CHECKPOINT" {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Only CHECKPOINT pause mode is supported.", false)
		return
	}
	resp, err := s.agent.PauseJob(r.Context(), id, key)
	if err != nil {
		s.writeUpstreamError(w, err, false)
		return
	}
	s.writeJSON(w, 200, resp)
}

func (s *Server) handleResumeJob(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := scheduler.ParseID(id, 'J'); err != nil {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid job ID.", false)
		return
	}
	key, ok := s.idempotencyKey(r)
	if !ok {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid Idempotency-Key header.", false)
		return
	}
	var body struct{}
	if !s.readJSONBody(w, r, &body, true) {
		return
	}
	resp, err := s.agent.ResumeJob(r.Context(), id, key)
	if err != nil {
		s.writeUpstreamError(w, err, false)
		return
	}
	s.writeJSON(w, 200, resp)
}

func (s *Server) handleCancelJob(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := scheduler.ParseID(id, 'J'); err != nil {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid job ID.", false)
		return
	}
	key, ok := s.idempotencyKey(r)
	if !ok {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid Idempotency-Key header.", false)
		return
	}
	var body struct {
		Reason string `json:"reason"`
	}
	if !s.readJSONBody(w, r, &body, true) {
		return
	}
	if body.Reason != "" && !scheduler.ValidDetail(body.Reason) {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid cancel reason.", false)
		return
	}
	resp, err := s.agent.CancelJob(r.Context(), id, key, body.Reason)
	if err != nil {
		s.writeUpstreamError(w, err, false)
		return
	}
	s.writeJSON(w, 200, resp)
}

func (s *Server) handleListApprovals(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	state := q.Get("state")
	if state != "" {
		switch state {
		case "PENDING", "APPROVED", "DENIED", "EXPIRED", "CONSUMED", "REVOKED":
		default:
			s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid approval state filter.", false)
			return
		}
	}
	limit := 25
	if raw := q.Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > 50 {
			s.writeError(w, 400, "INVALID_ARGUMENT", "Approval limit must be 1..50.", false)
			return
		}
		limit = n
	}
	items, err := s.agent.ListApprovals(r.Context(), state, limit)
	if err != nil {
		s.writeUpstreamError(w, err, false)
		return
	}
	if items == nil {
		items = []client.Approval{}
	}
	s.writeJSON(w, 200, map[string]any{"approvals": items})
}

func (s *Server) handleGetApproval(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := scheduler.ParseID(id, 'P'); err != nil {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid approval ID.", false)
		return
	}
	item, err := s.agent.GetApproval(r.Context(), id)
	if err != nil {
		s.writeUpstreamError(w, err, false)
		return
	}
	s.writeJSON(w, 200, item)
}

func (s *Server) handleApprovalDecision(decision string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if _, err := scheduler.ParseID(id, 'P'); err != nil {
			s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid approval ID.", false)
			return
		}
		key, ok := s.idempotencyKey(r)
		if !ok {
			s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid Idempotency-Key header.", false)
			return
		}
		var body struct {
			Note string `json:"note"`
		}
		if !s.readJSONBody(w, r, &body, true) {
			return
		}
		if body.Note != "" && !scheduler.ValidBoundedASCII(body.Note, 256) {
			s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid decision note.", false)
			return
		}
		item, err := s.agent.DecideApproval(r.Context(), id, key, decision, body.Note)
		if err != nil {
			s.writeUpstreamError(w, err, false)
			return
		}
		s.writeJSON(w, 200, item)
	}
}

func (s *Server) handleRevokeApproval(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := scheduler.ParseID(id, 'P'); err != nil {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid approval ID.", false)
		return
	}
	key, ok := s.idempotencyKey(r)
	if !ok {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid Idempotency-Key header.", false)
		return
	}
	var body struct {
		Note string `json:"note"`
	}
	if !s.readJSONBody(w, r, &body, true) {
		return
	}
	if body.Note != "" && !scheduler.ValidBoundedASCII(body.Note, 256) {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid revoke note.", false)
		return
	}
	item, err := s.agent.RevokeApproval(r.Context(), id, key, body.Note)
	if err != nil {
		s.writeUpstreamError(w, err, false)
		return
	}
	s.writeJSON(w, 200, item)
}

func (s *Server) handleListSessions(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	subject := q.Get("subject")
	if subject == "" {
		subject = "all"
	}
	if len(subject) > 64 {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid subject filter.", false)
		return
	}
	state := q.Get("state")
	if state != "" {
		switch state {
		case "ACTIVE", "IDLE", "CLOSED", "EXPIRED":
		default:
			s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid session state filter.", false)
			return
		}
	}
	limit := 25
	if raw := q.Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > 100 {
			s.writeError(w, 400, "INVALID_ARGUMENT", "Session limit must be 1..100.", false)
			return
		}
		limit = n
	}
	items, err := s.agent.ListAgentSessions(r.Context(), subject, state, limit)
	if err != nil {
		s.writeUpstreamError(w, err, false)
		return
	}
	if items == nil {
		items = []client.AgentSession{}
	}
	s.writeJSON(w, 200, map[string]any{"sessions": items})
}

func (s *Server) handleGetSession(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := scheduler.ParseSessionID(id); err != nil {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid session ID.", false)
		return
	}
	item, err := s.agent.GetAgentSession(r.Context(), id)
	if err != nil {
		s.writeUpstreamError(w, err, false)
		return
	}
	s.writeJSON(w, 200, item)
}

func (s *Server) handleCloseSession(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := scheduler.ParseSessionID(id); err != nil {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid session ID.", false)
		return
	}
	var body struct {
		Reason string `json:"reason"`
	}
	if !s.readJSONBody(w, r, &body, true) {
		return
	}
	if body.Reason != "" && !scheduler.ValidBoundedASCII(body.Reason, 256) {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid close reason.", false)
		return
	}
	item, err := s.agent.CloseAgentSession(r.Context(), id, body.Reason)
	if err != nil {
		s.writeUpstreamError(w, err, false)
		return
	}
	s.writeJSON(w, 200, item)
}

func (s *Server) handleListServices(w http.ResponseWriter, r *http.Request) {
	state := r.URL.Query().Get("state")
	if state != "" {
		switch state {
		case "PENDING", "STARTING", "HEALTHY", "UNHEALTHY", "CRASH_LOOP_BACKOFF", "STOPPING", "STOPPED", "LOST":
		default:
			s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid service state filter.", false)
			return
		}
	}
	svcs, err := s.agent.ListServices(r.Context(), state)
	if err != nil {
		s.writeUpstreamError(w, err, false)
		return
	}
	out := make([]client.ServiceInfo, 0, len(svcs))
	for _, sv := range svcs {
		out = append(out, s.sanitizeService(sv))
	}
	s.writeJSON(w, 200, map[string]any{"services": out})
}

func (s *Server) handleGetService(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := scheduler.ParseServiceID(id); err != nil {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid service ID.", false)
		return
	}
	sv, err := s.agent.GetService(r.Context(), id)
	if err != nil {
		s.writeUpstreamError(w, err, false)
		return
	}
	s.writeJSON(w, 200, s.sanitizeService(sv))
}

func (s *Server) handleListServiceEvents(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := scheduler.ParseServiceID(id); err != nil {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid service ID.", false)
		return
	}
	limit := 20
	if raw := r.URL.Query().Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > 100 {
			s.writeError(w, 400, "INVALID_ARGUMENT", "Event limit must be 1..100.", false)
			return
		}
		limit = n
	}
	events, err := s.agent.ListServiceEvents(r.Context(), id, limit)
	if err != nil {
		s.writeUpstreamError(w, err, false)
		return
	}
	s.writeJSON(w, 200, map[string]any{"service_id": id, "events": sanitizeServiceEvents(events, s.redact)})
}

func (s *Server) handleDeployService(w http.ResponseWriter, r *http.Request) {
	key, ok := s.idempotencyKey(r)
	if !ok {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid Idempotency-Key header.", false)
		return
	}
	var req client.DeployServiceRequest
	if !s.readJSONBody(w, r, &req, false) {
		return
	}
	if !scheduler.ValidProjectAlias(req.Alias) || req.ProfileID == "" {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Valid alias and profile_id are required.", false)
		return
	}
	sv, err := s.agent.DeployService(r.Context(), key, req)
	if err != nil {
		s.writeUpstreamError(w, err, false)
		return
	}
	code := 201
	if sv.Replayed != nil && *sv.Replayed {
		code = 200
	}
	s.writeJSON(w, code, s.sanitizeService(sv))
}

func (s *Server) handleStopService(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := scheduler.ParseServiceID(id); err != nil {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid service ID.", false)
		return
	}
	key, ok := s.idempotencyKey(r)
	if !ok {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid Idempotency-Key header.", false)
		return
	}
	res, err := s.agent.StopService(r.Context(), id, key)
	if err != nil {
		s.writeUpstreamError(w, err, false)
		return
	}
	s.writeJSON(w, 200, res)
}

func (s *Server) handleStartService(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := scheduler.ParseServiceID(id); err != nil {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid service ID.", false)
		return
	}
	key, ok := s.idempotencyKey(r)
	if !ok {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid Idempotency-Key header.", false)
		return
	}
	res, err := s.agent.StartService(r.Context(), id, key)
	if err != nil {
		s.writeUpstreamError(w, err, false)
		return
	}
	s.writeJSON(w, 200, res)
}

func (s *Server) handleMonitoringSummary(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	window := q.Get("window")
	if window == "" {
		window = "24h"
	}
	subject := q.Get("subject")
	if len(subject) > 64 {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid subject filter.", false)
		return
	}
	sum, err := s.agent.GetMonitoringSummary(r.Context(), window, subject)
	if err != nil {
		s.writeUpstreamError(w, err, false)
		return
	}
	s.writeJSON(w, 200, sum)
}

func (s *Server) handleAuditEvents(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	action := q.Get("action")
	subject := q.Get("subject")
	if len(action) > 64 || len(subject) > 64 {
		s.writeError(w, 400, "INVALID_ARGUMENT", "Invalid audit filter.", false)
		return
	}
	limit := 50
	if raw := q.Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > 100 {
			s.writeError(w, 400, "INVALID_ARGUMENT", "Audit limit must be 1..100.", false)
			return
		}
		limit = n
	}
	events, err := s.agent.ListAuditEvents(r.Context(), action, subject, limit)
	if err != nil {
		s.writeUpstreamError(w, err, false)
		return
	}
	if events == nil {
		events = []client.AuditEvent{}
	}
	s.writeJSON(w, 200, map[string]any{"events": events})
}
