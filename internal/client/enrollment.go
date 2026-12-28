package client

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/localstate"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
)

type Identity struct {
	Device      string    `json:"device_id"`
	Certificate string    `json:"certificate_pem"`
	Chain       []string  `json:"issuer_chain_pem"`
	Expires     time.Time `json:"expires_at"`
	Key         string    `json:"private_key_pem"`
}

func (i Identity) Verify(roots *x509.CertPool) (tls.Certificate, error) {
	invalid := errors.New("invalid or expired Worker identity")
	if _, err := scheduler.ParseID(i.Device, 'W'); err != nil || len(i.Chain) == 0 || len(i.Chain) > 4 {
		return tls.Certificate{}, invalid
	}
	pair, err := tls.X509KeyPair([]byte(i.Certificate+strings.Join(i.Chain, "")), []byte(i.Key))
	if err != nil || len(pair.Certificate) != len(i.Chain)+1 {
		return tls.Certificate{}, invalid
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil || leaf.IsCA || len(leaf.URIs) != 1 || leaf.URIs[0].String() != "urn:fabric:worker:"+i.Device || !leaf.NotAfter.Equal(i.Expires) || leaf.NotAfter.Sub(leaf.NotBefore) != 30*24*time.Hour || leaf.KeyUsage&x509.KeyUsageDigitalSignature == 0 || len(leaf.ExtKeyUsage) != 1 || leaf.ExtKeyUsage[0] != x509.ExtKeyUsageClientAuth {
		return tls.Certificate{}, invalid
	}
	if _, ok := leaf.PublicKey.(ed25519.PublicKey); !ok {
		return tls.Certificate{}, invalid
	}
	intermediates := x509.NewCertPool()
	previous := leaf
	for _, der := range pair.Certificate[1:] {
		cert, err := x509.ParseCertificate(der)
		if err != nil || previous.CheckSignatureFrom(cert) != nil {
			return tls.Certificate{}, invalid
		}
		intermediates.AddCert(cert)
		previous = cert
	}
	if _, err = leaf.Verify(x509.VerifyOptions{Roots: roots, Intermediates: intermediates, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}); err != nil {
		return tls.Certificate{}, invalid
	}
	pair.Leaf = leaf
	return pair, nil
}
func LoadIdentity(dir string, roots *x509.CertPool) (Identity, tls.Certificate, error) {
	var id Identity
	data, err := os.ReadFile(filepath.Join(dir, "identity.json"))
	if err != nil || json.Unmarshal(data, &id) != nil {
		return id, tls.Certificate{}, errors.New("Worker identity missing or incomplete; enroll first")
	}
	pair, err := id.Verify(roots)
	return id, pair, err
}
func (h *HTTP) Enroll(ctx context.Context, dir, name, token string, replace bool) (string, error) {
	path := filepath.Join(dir, "identity.json")
	if _, err := os.Stat(path); err == nil && !replace {
		return "", errors.New("identity exists; revoke it before enroll --replace")
	} else if err != nil && !os.IsNotExist(err) {
		return "", err
	}
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return "", err
	}
	csr, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{}, key)
	if err != nil {
		return "", err
	}
	body, _ := json.Marshal(map[string]string{"display_name": name, "csr_pem": string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: csr}))})
	var id Identity
	if err = h.Request(ctx, "POST", "/v1/enrollments", token, "", body, &id); err != nil {
		return "", err
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return "", err
	}
	id.Key = string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
	if _, err = id.Verify(h.Roots); err != nil {
		return "", err
	}
	data, err := json.Marshal(id)
	if err != nil {
		return "", err
	}
	if err = localstate.Write(path, data); err != nil {
		return "", err
	}
	return id.Device, nil
}
