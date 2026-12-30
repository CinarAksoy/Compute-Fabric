// Command service_demo is a minimal, owner-approved private reference HTTP
// service for Step 13 acceptance testing. It exposes /healthz plus optional
// bearer-authenticated /status and /echo endpoints with zero external deps.
package main

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

type config struct {
	bind       string
	failHealth bool
	token      string
	crashAfter time.Duration
}

// loadConfig reads the service environment. When FABRIC_SERVICE_AUTH_REQUIRED
// is true it refuses an empty token instead of serving every request open.
func loadConfig(getenv func(string) string) (config, error) {
	cfg := config{
		bind:       strings.TrimSpace(getenv("SERVICE_DEMO_BIND")),
		failHealth: strings.EqualFold(strings.TrimSpace(getenv("SERVICE_DEMO_FAIL_HEALTH")), "true"),
		token:      strings.TrimSpace(getenv("FABRIC_SERVICE_TOKEN")),
	}
	if cfg.bind == "" {
		// Default to loopback when invoked standalone on a host. Inside a
		// container, the owner-approved profile sets SERVICE_DEMO_BIND=:8080
		// while Docker publishes strictly 127.0.0.1:<host_port>:8080.
		cfg.bind = "127.0.0.1:8080"
	}
	switch strings.ToLower(strings.TrimSpace(getenv("FABRIC_SERVICE_AUTH_REQUIRED"))) {
	case "", "false":
	case "true":
		if cfg.token == "" {
			return cfg, errors.New("FABRIC_SERVICE_AUTH_REQUIRED=true but FABRIC_SERVICE_TOKEN is empty; refusing to serve without auth")
		}
	default:
		return cfg, errors.New("FABRIC_SERVICE_AUTH_REQUIRED must be true or false")
	}
	if rawCrash := strings.TrimSpace(getenv("SERVICE_DEMO_CRASH_AFTER_MS")); rawCrash != "" {
		ms, err := strconv.Atoi(rawCrash)
		if err != nil || ms < 50 || ms > 600000 {
			return cfg, errors.New("invalid SERVICE_DEMO_CRASH_AFTER_MS")
		}
		cfg.crashAfter = time.Duration(ms) * time.Millisecond
	}
	return cfg, nil
}

func main() {
	cfg, err := loadConfig(os.Getenv)
	if err != nil {
		log.Fatalf("service_demo: %v", err)
	}
	bind, failHealth, token := cfg.bind, cfg.failHealth, cfg.token
	startedAt := time.Now().UTC()

	if cfg.crashAfter > 0 {
		go func() {
			time.Sleep(cfg.crashAfter)
			log.Printf("service_demo exiting on configured crash timer (%dms)", cfg.crashAfter.Milliseconds())
			os.Exit(1)
		}()
	}

	authorized := func(r *http.Request) bool {
		if token == "" {
			return true
		}
		auth := r.Header.Get("Authorization")
		if !strings.HasPrefix(auth, "Bearer ") {
			return false
		}
		got := strings.TrimPrefix(auth, "Bearer ")
		return subtle.ConstantTimeCompare([]byte(got), []byte(token)) == 1
	}

	writeJSON := func(w http.ResponseWriter, code int, v any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(v)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		if failHealth {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{
				"status":    "unhealthy",
				"service":   "service-demo",
				"uptime_ms": time.Since(startedAt).Milliseconds(),
			})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"status":    "ok",
			"service":   "service-demo",
			"uptime_ms": time.Since(startedAt).Milliseconds(),
		})
	})

	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(r) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeJSON(w, http.StatusUnauthorized, map[string]string{"code": "UNAUTHENTICATED"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"service":       "service-demo",
			"status":        map[bool]string{true: "unhealthy", false: "ok"}[failHealth],
			"auth_required": token != "",
			"started_at":    startedAt.Format(time.RFC3339),
			"uptime_ms":     time.Since(startedAt).Milliseconds(),
		})
	})

	mux.HandleFunc("POST /echo", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(r) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeJSON(w, http.StatusUnauthorized, map[string]string{"code": "UNAUTHENTICATED"})
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, 4096)
		body, err := io.ReadAll(r.Body)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"code": "INVALID_ARGUMENT"})
			return
		}
		var payload map[string]any
		if err := json.Unmarshal(body, &payload); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"code": "INVALID_ARGUMENT"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"service": "service-demo",
			"echo":    payload,
		})
	})

	srv := &http.Server{
		Addr:              bind,
		Handler:           mux,
		ReadHeaderTimeout: 3 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      5 * time.Second,
		IdleTimeout:       15 * time.Second,
		MaxHeaderBytes:    4096,
	}
	log.Printf("service_demo listening on %s (auth=%t fail_health=%t)", bind, token != "", failHealth)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("service_demo server failed: %v", err)
	}
}
