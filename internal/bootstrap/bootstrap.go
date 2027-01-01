package bootstrap

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/identity"
	"github.com/CinarAksoy/Compute-Fabric/internal/localstate"
)

// AllOwnerScopes returns the complete static-owner scope set including jobs:exec
// and jobs:admin for local and self-hosted single-owner deployments.
func AllOwnerScopes() []string {
	return []string{
		"jobs:submit",
		"jobs:exec",
		"jobs:read",
		"jobs:control",
		"jobs:admin",
		"devices:read",
		"workspaces:write",
		"workspaces:read",
		"artifacts:read",
		"profiles:run",
		"approvals:request",
		"approvals:decide",
		"audit:read",
		"sessions:write",
		"sessions:read",
		"sessions:admin",
		"monitoring:read",
		"services:manage",
		"services:read",
	}
}

type Options struct {
	Owner               string
	Subject             string
	ExtraHosts          []string
	ExportDir           string
	PublicControllerURL string
	WorldReadableExport bool
}

type Material struct {
	IdentityDir string
	CACertPath  string
	CAKeyPath   string
	TLSCertPath string
	TLSKeyPath  string
	CallersPath string
	TokenPath   string
	Owner       string
	Subject     string
	OwnerToken  string
}

// Ensure idempotently creates or loads Ed25519 CA/TLS certificates and owner
// caller credentials under dir/identity without requiring external OpenSSL.
func Ensure(dir string, opts Options) (*Material, error) {
	if strings.TrimSpace(dir) == "" {
		return nil, errors.New("bootstrap directory required")
	}
	absDir, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	idDir := filepath.Join(absDir, "identity")
	if err := os.MkdirAll(idDir, 0700); err != nil {
		return nil, err
	}

	owner := strings.TrimSpace(opts.Owner)
	if owner == "" {
		owner = "local-owner"
	}
	subject := strings.TrimSpace(opts.Subject)
	if subject == "" {
		subject = "owner-cli"
	}

	caCertPath := filepath.Join(idDir, "ca.pem")
	caKeyPath := filepath.Join(idDir, "ca.key")
	tlsCertPath := filepath.Join(idDir, "server.pem")
	tlsKeyPath := filepath.Join(idDir, "server.key")
	callersPath := filepath.Join(idDir, "callers.json")
	tokenPath := filepath.Join(idDir, "owner.token")

	now := time.Now().UTC()
	caValid := certFileValidFor(caCertPath, caKeyPath, now, 35*24*time.Hour)
	if !caValid {
		if err := generateCA(caCertPath, caKeyPath, now); err != nil {
			return nil, fmt.Errorf("generate CA: %w", err)
		}
	}
	if !caValid || !certFileValidFor(tlsCertPath, tlsKeyPath, now, 7*24*time.Hour) {
		if err := generateServerCert(caCertPath, caKeyPath, tlsCertPath, tlsKeyPath, opts.ExtraHosts, now); err != nil {
			return nil, fmt.Errorf("generate server TLS cert: %w", err)
		}
	}

	ownerToken := ""
	if rawTok, rerr := os.ReadFile(tokenPath); rerr == nil {
		tok := strings.TrimSpace(string(rawTok))
		if tok != "" && !strings.ContainsAny(tok, " \t\r\n") {
			if callers, lerr := identity.LoadCallers(callersPath); lerr == nil {
				if c, ok := callers.Authenticate(tok); ok && c.CanExecCommands() {
					ownerToken = tok
					owner = c.Owner
					subject = c.Subject
				}
			}
		}
	}
	if ownerToken == "" {
		tok, err := randomToken32()
		if err != nil {
			return nil, err
		}
		sum := sha256.Sum256([]byte(tok))
		digest := hex.EncodeToString(sum[:])
		entries := []identity.Caller{
			{
				Owner:   owner,
				Subject: subject,
				Type:    identity.CallerTypeStatic,
				Scopes:  AllOwnerScopes(),
				Digest:  digest,
			},
		}
		callersJSON, err := json.MarshalIndent(entries, "", "  ")
		if err != nil {
			return nil, err
		}
		callersJSON = append(callersJSON, '\n')
		if err := localstate.Write(callersPath, callersJSON); err != nil {
			return nil, err
		}
		if err := localstate.Write(tokenPath, []byte(tok+"\n")); err != nil {
			return nil, err
		}
		_ = os.Chmod(tokenPath, 0600)
		ownerToken = tok
	}

	if expDir := strings.TrimSpace(opts.ExportDir); expDir != "" {
		if err := exportLocalBundle(expDir, caCertPath, ownerToken, opts.PublicControllerURL, opts.WorldReadableExport); err != nil {
			return nil, fmt.Errorf("export client bundle: %w", err)
		}
	}

	return &Material{
		IdentityDir: idDir,
		CACertPath:  caCertPath,
		CAKeyPath:   caKeyPath,
		TLSCertPath: tlsCertPath,
		TLSKeyPath:  tlsKeyPath,
		CallersPath: callersPath,
		TokenPath:   tokenPath,
		Owner:       owner,
		Subject:     subject,
		OwnerToken:  ownerToken,
	}, nil
}

func exportLocalBundle(exportDir, caCertPath, token, publicURL string, worldReadable bool) error {
	dirPerm := os.FileMode(0700)
	if worldReadable {
		dirPerm = 0755
	}
	if err := os.MkdirAll(exportDir, dirPerm); err != nil {
		return err
	}
	if worldReadable {
		_ = os.Chmod(exportDir, 0755)
	}
	caBytes, err := os.ReadFile(caCertPath)
	if err != nil {
		return err
	}
	caDest := filepath.Join(exportDir, "ca.pem")
	if err := os.WriteFile(caDest, caBytes, 0644); err != nil {
		return err
	}
	_ = os.Chmod(caDest, 0644)
	tokPerm := os.FileMode(0600)
	if worldReadable {
		tokPerm = 0644
	}
	tokDest := filepath.Join(exportDir, "owner.token")
	if err := os.WriteFile(tokDest, []byte(token+"\n"), tokPerm); err != nil {
		return err
	}
	_ = os.Chmod(tokDest, tokPerm)

	urlVal := strings.TrimSpace(publicURL)
	if urlVal == "" {
		urlVal = "https://127.0.0.1:8443"
	}
	epDest := filepath.Join(exportDir, "endpoint.txt")
	if err := os.WriteFile(epDest, []byte(urlVal+"\n"), 0644); err != nil {
		return err
	}
	_ = os.Chmod(epDest, 0644)
	return nil
}

func certFileValidFor(certPath, keyPath string, now time.Time, minRemaining time.Duration) bool {
	pair, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil || len(pair.Certificate) == 0 {
		return false
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		return false
	}
	return !now.Before(leaf.NotBefore) && now.Add(minRemaining).Before(leaf.NotAfter)
}

func randomSerial() (*big.Int, error) {
	return rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
}

func randomToken32() (string, error) {
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(raw[:]), nil
}

func generateCA(certPath, keyPath string, now time.Time) error {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return err
	}
	serial, err := randomSerial()
	if err != nil {
		return err
	}
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: "Compute Fabric Local CA"},
		NotBefore:             now.Add(-5 * time.Minute),
		NotAfter:              now.Add(365 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, priv)
	if err != nil {
		return err
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		return err
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	if err := localstate.Write(keyPath, keyPEM); err != nil {
		return err
	}
	_ = os.Chmod(keyPath, 0600)
	if err := localstate.Write(certPath, certPEM); err != nil {
		return err
	}
	return nil
}

func generateServerCert(caCertPath, caKeyPath, certPath, keyPath string, extraHosts []string, now time.Time) error {
	auth, err := identity.LoadAuthority(caCertPath, caKeyPath)
	if err != nil {
		return err
	}
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return err
	}
	serial, err := randomSerial()
	if err != nil {
		return err
	}

	dnsSet := map[string]bool{"localhost": true, "controller": true}
	ips := []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")}
	ipSeen := map[string]bool{"127.0.0.1": true, "::1": true}
	for _, h := range extraHosts {
		for _, tok := range strings.Split(h, ",") {
			tok = strings.TrimSpace(tok)
			if tok == "" {
				continue
			}
			if hostOnly, _, splitErr := net.SplitHostPort(tok); splitErr == nil && hostOnly != "" {
				tok = hostOnly
			}
			if ip := net.ParseIP(tok); ip != nil {
				if !ipSeen[ip.String()] {
					ipSeen[ip.String()] = true
					ips = append(ips, ip)
				}
			} else {
				dnsSet[tok] = true
			}
		}
	}
	dnsNames := make([]string, 0, len(dnsSet))
	for d := range dnsSet {
		dnsNames = append(dnsNames, d)
	}

	notAfter := now.Add(90 * 24 * time.Hour)
	if notAfter.After(auth.Certificate.NotAfter) {
		notAfter = auth.Certificate.NotAfter
	}
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: "localhost"},
		NotBefore:             now.Add(-5 * time.Minute),
		NotAfter:              notAfter,
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		DNSNames:              dnsNames,
		IPAddresses:           ips,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, auth.Certificate, pub, auth.Key)
	if err != nil {
		return err
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		return err
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	if err := localstate.Write(keyPath, keyPEM); err != nil {
		return err
	}
	_ = os.Chmod(keyPath, 0600)
	if err := localstate.Write(certPath, certPEM); err != nil {
		return err
	}
	return nil
}
