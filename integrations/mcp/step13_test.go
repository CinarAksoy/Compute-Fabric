package mcpserver

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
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

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func testTLSFixture(t *testing.T, handler http.Handler) (serverURL, caFile, tokenFile string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "127.0.0.1"},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, _ := x509.MarshalECPrivateKey(key)
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	_ = keyPEM

	srv := httptest.NewUnstartedServer(handler)
	srv.EnableHTTP2 = false
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	srv.TLS = nil
	srv.StartTLS()
	t.Cleanup(srv.Close)

	dir := t.TempDir()
	caFile = filepath.Join(dir, "ca.pem")
	caBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	if err := os.WriteFile(caFile, caBytes, 0600); err != nil {
		t.Fatal(err)
	}
	_ = caPEM
	_ = cert
	tokenFile = filepath.Join(dir, "token")
	if err := os.WriteFile(tokenFile, []byte("tok-mcp-s13-test\n"), 0600); err != nil {
		t.Fatal(err)
	}
	return srv.URL, caFile, tokenFile
}

func TestDiscoverServicesToolReadOnlyAndRedacted(t *testing.T) {
	statusMode := 200
	svcState := "HEALTHY"
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/services" || r.Method != "GET" {
			t.Errorf("unexpected HTTP call: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(403)
			return
		}
		if statusMode == 403 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(403)
			_, _ = w.Write([]byte(`{"code":"FORBIDDEN","message":"Required scope is missing.","guidance":"do_not_retry"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		resp := map[string]any{
			"services": []map[string]any{
				{
					"service_id":          "SV1",
					"alias":               "demo-api",
					"profile_id":          "service-demo",
					"profile_version":     1,
					"desired_state":       "RUNNING",
					"state":               svcState,
					"target_device_id":    "W1",
					"target_availability": "READY",
					"cpu_cores":           1,
					"memory_mib":          64,
					"endpoint": map[string]any{
						"host":          "127.0.0.1",
						"port":          19100,
						"health_path":   "/healthz",
						"auth_required": true,
						"access_hint":   "loopback 127.0.0.1:19100 via owner-authorized SSH tunnel or private tailnet",
					},
					"instance": map[string]any{
						"instance_id":       "SI1",
						"state":             svcState,
						"restart_count":     1,
						"last_probe_status": 200,
						"last_diagnostic":   "internal-container-path-should-not-leak",
					},
				},
			},
		}
		_ = json.NewEncoder(w).Encode(resp)
	})

	url, caFile, tokFile := testTLSFixture(t, handler)
	cfg := &Config{
		ControllerURL: url,
		TrustedCAFile: caFile,
		TokenFile:     tokFile,
		StateDir:      t.TempDir(),
		Projects:      map[string]ProjectConfig{},
	}
	srv, err := NewServer(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	t1, t2 := mcp.NewInMemoryTransports()
	serverSession, err := srv.MCPServer().Connect(ctx, t1, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer serverSession.Close()
	cli := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1.0"}, nil)
	clientSession, err := cli.Connect(ctx, t2, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer clientSession.Close()

	// Ensure NO mutating service tools are exposed over MCP.
	tools, err := clientSession.ListTools(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	hasDiscover := false
	for _, tool := range tools.Tools {
		if tool.Name == "fabric_discover_services" {
			hasDiscover = true
		}
		if strings.Contains(tool.Name, "deploy_service") || strings.Contains(tool.Name, "stop_service") || strings.Contains(tool.Name, "start_service") {
			t.Fatalf("unexpected mutating service tool exposed: %s", tool.Name)
		}
	}
	if !hasDiscover {
		t.Fatal("fabric_discover_services tool missing")
	}

	// Discover HEALTHY service; verify safe fields only (no raw diagnostic/host paths/tokens).
	res, err := clientSession.CallTool(ctx, &mcp.CallToolParams{
		Name:      "fabric_discover_services",
		Arguments: map[string]any{"alias": "demo-api"},
	})
	if err != nil || res.IsError {
		t.Fatalf("discover failed: err=%v res=%+v", err, res)
	}
	text := res.Content[0].(*mcp.TextContent).Text
	if !strings.Contains(text, `"demo-api"`) || !strings.Contains(text, `"HEALTHY"`) || !strings.Contains(text, `127.0.0.1:19100`) {
		t.Fatalf("unexpected output: %s", text)
	}
	if strings.Contains(text, "internal-container-path-should-not-leak") || strings.Contains(text, "tok-mcp-s13-test") {
		t.Fatalf("leaked internal/secret field: %s", text)
	}

	// Reflect UNHEALTHY / LOST accurately.
	svcState = "LOST"
	res, err = clientSession.CallTool(ctx, &mcp.CallToolParams{
		Name:      "fabric_discover_services",
		Arguments: map[string]any{"state": "LOST"},
	})
	if err != nil || res.IsError {
		t.Fatalf("discover LOST failed: err=%v res=%+v", err, res)
	}
	if !strings.Contains(res.Content[0].(*mcp.TextContent).Text, `"LOST"`) {
		t.Fatalf("expected LOST state in output")
	}

	// Missing services:read returns FORBIDDEN with do_not_retry.
	statusMode = 403
	res, err = clientSession.CallTool(ctx, &mcp.CallToolParams{
		Name:      "fabric_discover_services",
		Arguments: map[string]any{},
	})
	if err != nil || !res.IsError {
		t.Fatalf("expected error on 403, got err=%v res=%+v", err, res)
	}
	errText := res.Content[0].(*mcp.TextContent).Text
	if !strings.Contains(errText, `"FORBIDDEN"`) || !strings.Contains(errText, `"do_not_retry"`) {
		t.Fatalf("expected FORBIDDEN do_not_retry, got: %s", errText)
	}
}
