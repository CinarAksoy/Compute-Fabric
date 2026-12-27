package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/store"
	"github.com/jackc/pgx/v5"
)

func TestGracefulShutdown(t *testing.T) {
	dsn := os.Getenv("FABRIC_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("FABRIC_TEST_DATABASE_URL is required")
	}
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	db, err := pgx.Connect(context.Background(), dsn)
	check(err)
	defer db.Close(context.Background())
	schema := fmt.Sprintf("fabric_shutdown_%d", time.Now().UnixNano())
	_, err = db.Exec(context.Background(), "CREATE SCHEMA "+schema)
	check(err)
	defer func() { _, err := db.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE"); check(err) }()
	u, err := url.Parse(dsn)
	check(err)
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	dir := t.TempDir()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	check(err)
	now := time.Now()
	cert := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: now.Add(-time.Hour), NotAfter: now.Add(365 * 24 * time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, pub, key)
	check(err)
	certPath, keyPath, callers := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem"), filepath.Join(dir, "callers.json")
	check(os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600))
	der, err = x509.MarshalPKCS8PrivateKey(key)
	check(err)
	check(os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0600))
	check(os.WriteFile(callers, []byte(fmt.Sprintf(`[{"owner":"test","subject":"test","scopes":["jobs:read"],"sha256":"%s"}]`, hex.EncodeToString(store.Digest("test")))), 0600))
	// Reserve two distinct temporary addresses before launching.
	first, err := net.Listen("tcp", "127.0.0.1:0")
	check(err)
	second, err := net.Listen("tcp", "127.0.0.1:0")
	check(err)
	httpAddr, grpcAddr := first.Addr().String(), second.Addr().String()
	check(first.Close())
	check(second.Close())
	for k, v := range map[string]string{"FABRIC_DATABASE_URL": u.String(), "FABRIC_TLS_CERT": certPath, "FABRIC_TLS_KEY": keyPath, "FABRIC_CA_CERT": certPath, "FABRIC_CA_KEY": keyPath, "FABRIC_CALLERS_FILE": callers, "FABRIC_HTTP_ADDR": httpAddr, "FABRIC_GRPC_ADDR": grpcAddr} {
		t.Setenv(k, v)
	}
	for range 2 {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- run(ctx, nil) }()
		deadline := time.Now().Add(10 * time.Second)
		for {
			conn, err := net.DialTimeout("tcp", httpAddr, 100*time.Millisecond)
			if err == nil {
				_ = conn.Close()
				break
			}
			select {
			case err := <-done:
				cancel()
				t.Fatalf("startup failed: %v", err)
			default:
			}
			if time.Now().After(deadline) {
				cancel()
				t.Fatal("startup timed out")
			}
			time.Sleep(20 * time.Millisecond)
		}
		cancel()
		select {
		case err := <-done:
			check(err)
		case <-time.After(6 * time.Second):
			t.Fatal("shutdown deadline exceeded")
		}
		for _, addr := range []string{httpAddr, grpcAddr} {
			l, err := net.Listen("tcp", addr)
			check(err)
			check(l.Close())
		}
	}
}
