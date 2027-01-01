package bootstrap

import (
	"crypto/tls"
	"crypto/x509"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/CinarAksoy/Compute-Fabric/internal/identity"
)

func TestEnsureIdempotentAndValidPKI(t *testing.T) {
	dir := t.TempDir()
	exportDir := filepath.Join(dir, "export")
	m1, err := Ensure(dir, Options{
		Owner:               "test-owner",
		Subject:             "test-cli",
		ExtraHosts:          []string{"my-box.local,10.0.0.5"},
		ExportDir:           exportDir,
		PublicControllerURL: "https://127.0.0.1:18443",
	})
	if err != nil {
		t.Fatalf("Ensure first run: %v", err)
	}
	if len(m1.OwnerToken) != 43 {
		t.Fatalf("expected 43-char base64url owner token, got len=%d", len(m1.OwnerToken))
	}

	// Verify Authority and TLS cert chain against generated CA.
	auth, err := identity.LoadAuthority(m1.CACertPath, m1.CAKeyPath)
	if err != nil {
		t.Fatalf("LoadAuthority: %v", err)
	}
	pair, err := tls.LoadX509KeyPair(m1.TLSCertPath, m1.TLSKeyPath)
	if err != nil {
		t.Fatalf("LoadX509KeyPair: %v", err)
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}
	for _, host := range []string{"localhost", "127.0.0.1", "controller", "my-box.local", "10.0.0.5"} {
		if _, verr := leaf.Verify(x509.VerifyOptions{
			DNSName:   host,
			Roots:     auth.Roots,
			KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		}); verr != nil {
			t.Fatalf("server cert failed verification for %s: %v", host, verr)
		}
	}

	// Verify callers.json grants jobs:exec and jobs:admin to static owner.
	callers, err := identity.LoadCallers(m1.CallersPath)
	if err != nil {
		t.Fatalf("LoadCallers: %v", err)
	}
	caller, ok := callers.Authenticate(m1.OwnerToken)
	if !ok || !caller.CanExecCommands() || !caller.CanAdminJobs() {
		t.Fatalf("expected authenticated owner with CanExecCommands & CanAdminJobs: ok=%v caller=%+v", ok, caller)
	}

	// Verify export directory files.
	expTok, err := os.ReadFile(filepath.Join(exportDir, "owner.token"))
	if err != nil || strings.TrimSpace(string(expTok)) != m1.OwnerToken {
		t.Fatalf("exported owner.token mismatch: err=%v", err)
	}

	// Second run must preserve identical token and CA certificate.
	caBefore, _ := os.ReadFile(m1.CACertPath)
	m2, err := Ensure(dir, Options{Owner: "test-owner", Subject: "test-cli"})
	if err != nil {
		t.Fatalf("Ensure second run: %v", err)
	}
	caAfter, _ := os.ReadFile(m2.CACertPath)
	if m2.OwnerToken != m1.OwnerToken || string(caBefore) != string(caAfter) {
		t.Fatal("Ensure was not idempotent across second invocation")
	}
}

func TestEnsureWorldReadableExportIntoExistingDir(t *testing.T) {
	dir := t.TempDir()
	exportDir := filepath.Join(dir, "fabric-local")
	if err := os.MkdirAll(exportDir, 0755); err != nil {
		t.Fatalf("mkdir exportDir: %v", err)
	}
	m, err := Ensure(dir, Options{
		Owner:               "local-owner",
		Subject:             "owner-cli",
		ExportDir:           exportDir,
		PublicControllerURL: "https://127.0.0.1:8443",
		WorldReadableExport: true,
	})
	if err != nil {
		t.Fatalf("Ensure with existing exportDir: %v", err)
	}
	for _, tc := range []struct {
		name string
		want string
	}{
		{"owner.token", m.OwnerToken},
		{"endpoint.txt", "https://127.0.0.1:8443"},
	} {
		raw, rerr := os.ReadFile(filepath.Join(exportDir, tc.name))
		if rerr != nil {
			t.Fatalf("read exported %s: %v", tc.name, rerr)
		}
		if strings.TrimSpace(string(raw)) != tc.want {
			t.Fatalf("exported %s = %q, want %q", tc.name, strings.TrimSpace(string(raw)), tc.want)
		}
	}
	caRaw, err := os.ReadFile(filepath.Join(exportDir, "ca.pem"))
	if err != nil || !strings.Contains(string(caRaw), "BEGIN CERTIFICATE") {
		t.Fatalf("exported ca.pem invalid: err=%v", err)
	}
	// Re-running Ensure against the populated exportDir must succeed cleanly.
	if _, err := Ensure(dir, Options{
		Owner:               "local-owner",
		Subject:             "owner-cli",
		ExportDir:           exportDir,
		PublicControllerURL: "https://127.0.0.1:8443",
		WorldReadableExport: true,
	}); err != nil {
		t.Fatalf("Ensure second run into populated exportDir: %v", err)
	}
}
