package client

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestProfileRoundTripAndRejectsSecretField(t *testing.T) {
	dir := t.TempDir()
	caPath := filepath.Join(dir, "ca.pem")
	tokPath := filepath.Join(dir, "token")
	if err := SaveProfile(dir, Profile{
		ControllerURL: "https://127.0.0.1:8443/",
		TrustedCA:     caPath,
		TokenFile:     tokPath,
	}); err != nil {
		t.Fatalf("SaveProfile: %v", err)
	}
	got, ok, err := LoadProfile(dir)
	if err != nil || !ok || got == nil {
		t.Fatalf("LoadProfile: got=%v ok=%v err=%v", got, ok, err)
	}
	if got.ControllerURL != "https://127.0.0.1:8443" {
		t.Fatalf("unexpected origin: %q", got.ControllerURL)
	}
	if got.TrustedCA != caPath || got.TokenFile != tokPath {
		t.Fatalf("unexpected paths: %+v", got)
	}

	// Secret field injection must fail closed.
	bad := `{"version":1,"controller_url":"https://127.0.0.1:8443","trusted_ca":"` + filepath.ToSlash(caPath) + `","token_file":"` + filepath.ToSlash(tokPath) + `","token":"secret-leak"}`
	if err := os.WriteFile(filepath.Join(dir, ProfileFileName), []byte(bad), 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := LoadProfile(dir); err == nil {
		t.Fatal("expected unknown secret field in client.json to be rejected")
	}

	// HTTP (non-TLS) URL must be rejected.
	if err := SaveProfile(dir, Profile{
		ControllerURL: "http://127.0.0.1:8443",
		TrustedCA:     caPath,
		TokenFile:     tokPath,
	}); err == nil {
		t.Fatal("expected http:// controller URL to be rejected")
	}

	// Relative paths must be rejected.
	if err := SaveProfile(dir, Profile{
		ControllerURL: "https://127.0.0.1:8443",
		TrustedCA:     "ca.pem",
		TokenFile:     tokPath,
	}); err == nil {
		t.Fatal("expected relative trusted_ca path to be rejected")
	}
}

func TestSaveTokenFileRejectsWhitespace(t *testing.T) {
	dir := t.TempDir()
	if _, err := SaveTokenFile(dir, "   "); err == nil {
		t.Fatal("expected empty token to fail")
	}
	if _, err := SaveTokenFile(dir, "abc def"); err == nil {
		t.Fatal("expected token with spaces to fail")
	}
	tokPath, err := SaveTokenFile(dir, "  valid-token-value \n")
	if err != nil {
		t.Fatalf("SaveTokenFile: %v", err)
	}
	raw, err := os.ReadFile(tokPath)
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(string(raw)) != "valid-token-value" {
		t.Fatalf("unexpected token content: %q", string(raw))
	}
}

func TestCAFingerprints(t *testing.T) {
	dir := t.TempDir()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	caPath := filepath.Join(dir, "ca.pem")
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	if err := os.WriteFile(caPath, pemBytes, 0600); err != nil {
		t.Fatal(err)
	}
	fps, err := CAFingerprints(caPath)
	if err != nil {
		t.Fatalf("CAFingerprints: %v", err)
	}
	want := sha256.Sum256(der)
	if len(fps) != 1 || fps[0] != hex.EncodeToString(want[:]) {
		t.Fatalf("got %v, want %s", fps, hex.EncodeToString(want[:]))
	}
}
