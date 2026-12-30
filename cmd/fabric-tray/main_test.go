package main

import (
	"testing"
	"time"
)

func TestParseConfigValidation(t *testing.T) {
	dir := t.TempDir()
	cfg, err := parseConfig([]string{"--state-dir", dir, "--dashboard-url", "http://127.0.0.1:18080", "--poll-interval", "500ms"})
	if err != nil {
		t.Fatalf("parseConfig: %v", err)
	}
	if cfg.dashboardURL != "http://127.0.0.1:18080" || cfg.pollInterval != 500*time.Millisecond {
		t.Fatalf("unexpected config: %+v", cfg)
	}
	if _, err := parseConfig([]string{"--state-dir", dir, "--dashboard-url", "http://example.com"}); err == nil {
		t.Fatal("expected non-loopback dashboard URL rejected")
	}
	if _, err := parseConfig([]string{"--state-dir", dir, "--poll-interval", "10ms"}); err == nil {
		t.Fatal("expected too-short poll interval rejected")
	}
}
