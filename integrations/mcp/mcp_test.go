package mcpserver

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeTestCA(t *testing.T, dir string) string {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "Test CA"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, priv)
	if err != nil {
		t.Fatal(err)
	}
	caPath := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600); err != nil {
		t.Fatal(err)
	}
	return caPath
}

func TestConfigSecurityBoundaries(t *testing.T) {
	outer := t.TempDir()
	projDir := filepath.Join(outer, "proj")
	if err := os.MkdirAll(projDir, 0700); err != nil {
		t.Fatal(err)
	}
	stateDir := filepath.Join(outer, "state")
	caPath := writeTestCA(t, outer)
	tokPath := filepath.Join(outer, "token.txt")
	if err := os.WriteFile(tokPath, []byte("secret-delegated-token-123\n"), 0600); err != nil {
		t.Fatal(err)
	}

	writeCfg := func(path string, v any) {
		t.Helper()
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, b, 0600); err != nil {
			t.Fatal(err)
		}
	}

	// 1. Valid config outside repository succeeds and normalizes limits.
	validCfgPath := filepath.Join(outer, "mcp.json")
	writeCfg(validCfgPath, map[string]any{
		"controller_url":  "https://127.0.0.1:18443",
		"trusted_ca_file": caPath,
		"token_file":      tokPath,
		"state_dir":       stateDir,
		"projects": map[string]any{
			"calc-demo": map[string]any{"root": projDir},
		},
	})
	cfg, err := LoadConfig(validCfgPath)
	if err != nil {
		t.Fatalf("expected valid config, got: %v", err)
	}
	if cfg.Limits.MaxCPUCores != DefaultMaxCPUCores || cfg.Limits.MaxResponseBytes != DefaultMaxResponseBytes {
		t.Fatalf("unexpected default limits: %+v", cfg.Limits)
	}

	// 2. Reject untrusted config placed INSIDE project root!
	inRepoCfg := filepath.Join(projDir, "mcp.json")
	writeCfg(inRepoCfg, map[string]any{
		"controller_url":  "https://127.0.0.1:18443",
		"trusted_ca_file": caPath,
		"token_file":      tokPath,
		"state_dir":       stateDir,
		"projects": map[string]any{
			"calc-demo": map[string]any{"root": projDir},
		},
	})
	if _, err := LoadConfig(inRepoCfg); err == nil {
		t.Fatal("expected rejection of MCP config located inside project root")
	}

	// 3. Reject state_dir inside project root!
	badStateCfg := filepath.Join(outer, "bad-state.json")
	writeCfg(badStateCfg, map[string]any{
		"controller_url":  "https://127.0.0.1:18443",
		"trusted_ca_file": caPath,
		"token_file":      tokPath,
		"state_dir":       filepath.Join(projDir, ".state"),
		"projects": map[string]any{
			"calc-demo": map[string]any{"root": projDir},
		},
	})
	if _, err := LoadConfig(badStateCfg); err == nil {
		t.Fatal("expected rejection of state_dir inside project root")
	}

	// 4. Reject unknown JSON fields in config!
	unknownCfg := filepath.Join(outer, "unknown.json")
	writeCfg(unknownCfg, map[string]any{
		"controller_url":  "https://127.0.0.1:18443",
		"trusted_ca_file": caPath,
		"token_file":      tokPath,
		"state_dir":       stateDir,
		"projects":        map[string]any{"calc-demo": map[string]any{"root": projDir}},
		"allow_shell":     true,
	})
	if _, err := LoadConfig(unknownCfg); err == nil {
		t.Fatal("expected rejection of unknown config field")
	}

	// 5. Reject non-HTTPS controller URL.
	httpCfg := filepath.Join(outer, "http.json")
	writeCfg(httpCfg, map[string]any{
		"controller_url":  "http://127.0.0.1:18443",
		"trusted_ca_file": caPath,
		"token_file":      tokPath,
		"state_dir":       stateDir,
		"projects":        map[string]any{"calc-demo": map[string]any{"root": projDir}},
	})
	if _, err := LoadConfig(httpCfg); err == nil {
		t.Fatal("expected rejection of non-HTTPS controller_url")
	}
}

func TestStrictDecodingAndRedaction(t *testing.T) {
	var in DiscoverProfilesInput
	if err := decodeStrict(json.RawMessage(`{"profile_id":"go-test","extra":true}`), &in); err == nil {
		t.Fatal("expected error for unknown field")
	}
	if err := decodeStrict(json.RawMessage(`{"profile_id":"go-test","profile_id":"go-test"}`), &in); err == nil {
		t.Fatal("expected error for duplicate JSON key")
	}
	if err := decodeStrict(json.RawMessage(`{"profile_id":"go-test"}{}`), &in); err == nil {
		t.Fatal("expected error for trailing JSON object")
	}
	if err := decodeStrict(json.RawMessage(`{"profile_id":"go-test","target_os":"LINUX"}`), &in); err != nil {
		t.Fatalf("expected valid decode, got %v", err)
	}

	tok := "super-secret-bearer-token"
	redacted := RedactMessage("auth failed for "+tok+" on endpoint", tok)
	if strings.Contains(redacted, tok) || !strings.Contains(redacted, "[REDACTED]") {
		t.Fatalf("token was not redacted: %q", redacted)
	}
}

func TestJournalPersistence(t *testing.T) {
	dir := t.TempDir()
	j, err := OpenJournal(dir)
	if err != nil {
		t.Fatal(err)
	}
	want := &SubmitJournalEntry{
		OperationID:     "op-1",
		SubmissionKey:   "mcp-job-abc",
		ProjectAlias:    "calc-demo",
		SnapshotID:      "S1",
		ManifestDigest:  strings.Repeat("a", 64),
		ProfileID:       "go-test",
		ProfileVersion:  1,
		ProfileRevision: strings.Repeat("b", 64),
		TargetOS:        "LINUX",
		TargetArch:      "AMD64",
		CPUCores:        2,
		MemoryMiB:       1024,
		TimeoutSeconds:  90,
		JobID:           "J1",
	}
	if err := j.SaveSubmit(want); err != nil {
		t.Fatal(err)
	}
	// Simulate restart by opening a fresh Journal instance on the same dir.
	j2, err := OpenJournal(dir)
	if err != nil {
		t.Fatal(err)
	}
	got, ok, err := j2.LoadSubmit("op-1")
	if err != nil || !ok || got.JobID != "J1" || got.SubmissionKey != "mcp-job-abc" {
		t.Fatalf("journal reload mismatch: ok=%v err=%v got=%+v", ok, err, got)
	}
}
