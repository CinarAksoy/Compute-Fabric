package identity

import (
	"bytes"
	"crypto"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"math/big"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
)

type Caller struct {
	Owner           string   `json:"owner"`
	Subject         string   `json:"subject"`
	Scopes          []string `json:"scopes"`
	AllowedProfiles []string `json:"allowed_profiles,omitempty"`
	Digest          string   `json:"sha256"`
}
type Callers []Caller

func LoadCallers(path string) (Callers, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, errors.New("caller credential file unreadable")
	}
	var callers Callers
	if json.Unmarshal(data, &callers) != nil || len(callers) == 0 {
		return nil, errors.New("invalid caller credentials")
	}
	seen := map[string]bool{}
	for _, c := range callers {
		b, err := hex.DecodeString(c.Digest)
		if err != nil || len(b) != 32 || c.Owner == "" || c.Subject == "" || seen[strings.ToLower(c.Digest)] {
			return nil, errors.New("invalid caller credentials")
		}
		seen[strings.ToLower(c.Digest)] = true
		for _, scope := range c.Scopes {
			switch scope {
			case "jobs:submit", "jobs:read", "jobs:control", "devices:read", "workspaces:write", "workspaces:read", "artifacts:read", "profiles:run":
			default:
				return nil, errors.New("invalid caller scope")
			}
		}
	}
	return callers, nil
}
func (cs Callers) Authenticate(token string) (Caller, bool) {
	h := sha256.Sum256([]byte(token))
	for _, c := range cs {
		digest, _ := hex.DecodeString(c.Digest)
		if subtle.ConstantTimeCompare(digest, h[:]) == 1 {
			return c, true
		}
	}
	return Caller{}, false
}
func (c Caller) Has(scope string) bool {
	for _, s := range c.Scopes {
		if s == scope {
			return true
		}
	}
	return false
}
func (c Caller) AllowsProfile(profileID string) bool {
	if !c.Has("profiles:run") {
		return false
	}
	if len(c.AllowedProfiles) == 0 {
		return true
	}
	for _, p := range c.AllowedProfiles {
		if p == profileID {
			return true
		}
	}
	return false
}

type Authority struct {
	Certificate *x509.Certificate
	Key         crypto.Signer
	Chain       []string
	Roots       *x509.CertPool
}

func LoadAuthority(certPath, keyPath string) (*Authority, error) {
	pair, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil || len(pair.Certificate) == 0 || len(pair.Certificate) > 4 {
		return nil, errors.New("invalid signing authority")
	}
	key, ok := pair.PrivateKey.(crypto.Signer)
	if !ok {
		return nil, errors.New("invalid signing key")
	}
	a := &Authority{Key: key, Roots: x509.NewCertPool()}
	for i, der := range pair.Certificate {
		cert, err := x509.ParseCertificate(der)
		if err != nil || !cert.IsCA || cert.KeyUsage&x509.KeyUsageCertSign == 0 {
			return nil, errors.New("invalid CA certificate")
		}
		if i == 0 {
			a.Certificate = cert
		}
		if i == len(pair.Certificate)-1 {
			a.Roots.AddCert(cert)
		}
		a.Chain = append(a.Chain, string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})))
	}
	intermediates := x509.NewCertPool()
	for _, der := range pair.Certificate[1:len(pair.Certificate)] {
		cert, _ := x509.ParseCertificate(der)
		intermediates.AddCert(cert)
	}
	if _, err = a.Certificate.Verify(x509.VerifyOptions{Roots: a.Roots, Intermediates: intermediates, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageAny}}); err != nil {
		return nil, errors.New("invalid CA chain")
	}
	return a, nil
}

func ParseCSR(value string) (ed25519.PublicKey, error) {
	const begin = "-----BEGIN CERTIFICATE REQUEST-----"
	const end = "-----END CERTIFICATE REQUEST-----"
	text := strings.ReplaceAll(value, "\r\n", "\n")
	text = strings.TrimSuffix(text, "\n")
	if len(value) > 8192 || !strings.HasPrefix(text, begin+"\n") ||
		!strings.HasSuffix(text, "\n"+end) || strings.Count(text, begin) != 1 || strings.Count(text, end) != 1 {
		return nil, scheduler.Invalid()
	}
	block, rest := pem.Decode([]byte(value))
	if block == nil || block.Type != "CERTIFICATE REQUEST" || len(bytes.TrimSpace(rest)) != 0 {
		return nil, scheduler.Invalid()
	}
	csr, err := x509.ParseCertificateRequest(block.Bytes)
	if err != nil || csr.CheckSignature() != nil {
		return nil, scheduler.Invalid()
	}
	key, ok := csr.PublicKey.(ed25519.PublicKey)
	if !ok {
		return nil, scheduler.Invalid()
	}
	return key, nil
}

func (a *Authority) Sign(device string, now time.Time, key ed25519.PublicKey) ([]byte, string, time.Time, error) {
	now = now.UTC().Truncate(time.Second)
	expires := now.Add(30 * 24 * time.Hour)
	if now.Before(a.Certificate.NotBefore) || expires.After(a.Certificate.NotAfter) {
		return nil, "", time.Time{}, errors.New("signing authority validity too short")
	}
	uri, _ := url.Parse("urn:fabric:worker:" + device)
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return nil, "", time.Time{}, err
	}
	template := &x509.Certificate{SerialNumber: serial, Subject: pkix.Name{CommonName: device}, NotBefore: now, NotAfter: expires,
		URIs: []*url.URL{uri}, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, BasicConstraintsValid: true}
	der, err := x509.CreateCertificate(rand.Reader, template, a.Certificate, key, a.Key)
	if err != nil {
		return nil, "", time.Time{}, err
	}
	fingerprint := sha256.Sum256(der)
	return fingerprint[:], string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})), expires, nil
}

type Worker struct {
	ID                  int64
	Fingerprint         []byte
	NotBefore, NotAfter time.Time
}

func WorkerFromCertificate(cert *x509.Certificate) (Worker, error) {
	if cert == nil || len(cert.URIs) != 1 {
		return Worker{}, scheduler.Denied()
	}
	id, err := scheduler.ParseID(strings.TrimPrefix(cert.URIs[0].String(), "urn:fabric:worker:"), 'W')
	if err != nil || !strings.HasPrefix(cert.URIs[0].String(), "urn:fabric:worker:") {
		return Worker{}, scheduler.Denied()
	}
	fingerprint := sha256.Sum256(cert.Raw)
	return Worker{id, fingerprint[:], cert.NotBefore, cert.NotAfter}, nil
}
