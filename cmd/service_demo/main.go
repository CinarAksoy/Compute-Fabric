// Command service_demo is a minimal, owner-approved private reference HTTP
// service for Step 13 acceptance testing. It exposes /healthz plus optional
// bearer-authenticated /status and /echo endpoints with zero external deps.
package main

import (
	"crypto/subtle"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

func main() {
	bind := strings.TrimSpace(os.Getenv("SERVICE_DEMO_BIND"))
	if bind == "" {
		// Default to loopback when invoked standalone on a host. Inside a
		// container, the owner-approved profile sets SERVICE_DEMO_BIND=:8080
		// while Docker publishes strictly 127.0.0.1:<host_port>:8080.
		bind = "127.0.0.1:8080"
	}
	failHealth := strings.EqualFold(strings.TrimSpace(os.Getenv("SERVICE_DEMO_FAIL_HEALTH")), "true")
	token := strings.TrimSpace(os.Getenv("FABRIC_SERVICE_TOKEN"))
	startedAt := time.Now().UTC()

	if rawCrash := strings.TrimSpace(os.Getenv("SERVICE_DEMO_CRASH_AFTER_MS")); rawCrash != "" {
		ms, err := strconv.Atoi(rawCrash)
		if err != nil || ms < 50 || ms > 600000 {
			log.Fatalf("invalid SERVICE_DEMO_CRASH_AFTER_MS")
		}
		go func() {
			time.Sleep(time.Duration(ms) * time.Millisecond)
			log.Printf("service_demo exiting on configured crash timer (%dms)", ms)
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
