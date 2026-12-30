package main

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/client"
)

func writeTestCA(t *testing.T, dir string) (string, *x509.Certificate, *ecdsa.PrivateKey) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(42),
		Subject:               pkix.Name{CommonName: "fabric-test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:              []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	caPath := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600); err != nil {
		t.Fatal(err)
	}
	return caPath, cert, key
}

func TestInitClientSavesProfileWithoutSecretLeak(t *testing.T) {
	dir := t.TempDir()
	cliState := filepath.Join(dir, "cli-state")
	t.Setenv("FABRIC_CLI_STATE", cliState)
	caPath, caCert, caKey := writeTestCA(t, dir)

	const wantToken = "owner-secret-bearer-token-value-12345"
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/devices" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+wantToken {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"devices":[]}`))
	}))
	srv.TLS = &tls.Config{
		MinVersion: tls.VersionTLS13,
		Certificates: []tls.Certificate{{
			Certificate: [][]byte{caCert.Raw},
			PrivateKey:  caKey,
		}},
	}
	srv.StartTLS()
	defer srv.Close()

	// Bad token must fail without persisting client.json or token.
	var out, errOut bytes.Buffer
	if err := runInit([]string{"client", "--controller-url", srv.URL, "--ca", caPath, "--token-stdin", "--yes"}, strings.NewReader("wrong-token\n"), &out, &errOut); err == nil {
		t.Fatal("expected bad token to fail verification")
	}
	if _, err := os.Stat(filepath.Join(cliState, client.ProfileFileName)); !os.IsNotExist(err) {
		t.Fatal("client.json must not be written when auth verification fails")
	}

	// Valid token saves non-secret client.json + separate token file.
	out.Reset()
	errOut.Reset()
	if err := runInit([]string{"client", "--controller-url", srv.URL, "--ca", caPath, "--token-stdin", "--yes"}, strings.NewReader(wantToken+"\n"), &out, &errOut); err != nil {
		t.Fatalf("runInit client failed: %v\nstderr=%s", err, errOut.String())
	}
	if strings.Contains(out.String(), wantToken) || strings.Contains(errOut.String(), wantToken) {
		t.Fatal("bearer token leaked in output")
	}
	profRaw, err := os.ReadFile(filepath.Join(cliState, client.ProfileFileName))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(profRaw), wantToken) {
		t.Fatal("bearer token leaked inside client.json")
	}
	var prof client.Profile
	if err := json.Unmarshal(profRaw, &prof); err != nil {
		t.Fatal(err)
	}
	if prof.ControllerURL != srv.URL || prof.TrustedCA != caPath {
		t.Fatalf("unexpected profile: %+v", prof)
	}
	tokRaw, err := os.ReadFile(prof.TokenFile)
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(string(tokRaw)) != wantToken {
		t.Fatal("saved token file mismatch")
	}
}

func TestInitRejectsTokenFlag(t *testing.T) {
	var out, errOut bytes.Buffer
	if err := runInit([]string{"client", "--token", "secret"}, strings.NewReader(""), &out, &errOut); err == nil {
		t.Fatal("expected --token flag to be rejected")
	}
	if err := runInit([]string{"worker", "--token", "secret"}, strings.NewReader(""), &out, &errOut); err == nil {
		t.Fatal("expected --token flag to be rejected")
	}
}

func TestSanitizeDeviceNameAndCleanEnv(t *testing.T) {
	if got := sanitizeDeviceName("My$PC/Home!"); got != "MyPCHome" {
		t.Fatalf("sanitizeDeviceName got %q", got)
	}
	if got := sanitizeDeviceName("!!!"); got != "fabric-worker" {
		t.Fatalf("sanitizeDeviceName fallback got %q", got)
	}
	cleaned := cleanFabricEnv([]string{
		"PATH=/usr/bin",
		"FABRIC_CALLER_TOKEN=secret1",
		"fabric_service_token=secret2",
		"FABRIC_DATABASE_URL=postgres://secret",
		"FABRIC_CONTROLLER_URL=https://ok",
	})
	joined := strings.Join(cleaned, ";")
	if strings.Contains(joined, "secret") || !strings.Contains(joined, "FABRIC_CONTROLLER_URL=https://ok") {
		t.Fatalf("unexpected cleaned env: %v", cleaned)
	}
}
