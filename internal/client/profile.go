package client

import (
	"bytes"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/localstate"
)

const (
	ProfileVersion  = 1
	ProfileFileName = "client.json"
	TokenFileName   = "token"
	MaxProfileBytes = 8 * 1024
	MaxCAPEMBytes   = 1 << 20
)

// Profile holds strictly non-secret owner client connection settings.
// Bearer tokens live separately in TokenFile with owner-only ACLs.
type Profile struct {
	Version       int    `json:"version"`
	ControllerURL string `json:"controller_url"`
	TrustedCA     string `json:"trusted_ca"`
	TokenFile     string `json:"token_file"`
	UpdatedAt     string `json:"updated_at,omitempty"`
}

func ValidateControllerOrigin(endpoint string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(endpoint))
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return "", errors.New("controller URL must be an HTTPS origin (e.g. https://host:8443)")
	}
	return "https://" + u.Host, nil
}

func (p Profile) Validate() (Profile, error) {
	if p.Version != ProfileVersion {
		return Profile{}, fmt.Errorf("unsupported client profile version %d", p.Version)
	}
	origin, err := ValidateControllerOrigin(p.ControllerURL)
	if err != nil {
		return Profile{}, err
	}
	ca := strings.TrimSpace(p.TrustedCA)
	tok := strings.TrimSpace(p.TokenFile)
	if !filepath.IsAbs(ca) {
		return Profile{}, errors.New("trusted_ca must be an absolute path")
	}
	if !filepath.IsAbs(tok) {
		return Profile{}, errors.New("token_file must be an absolute path")
	}
	return Profile{
		Version:       ProfileVersion,
		ControllerURL: origin,
		TrustedCA:     filepath.Clean(ca),
		TokenFile:     filepath.Clean(tok),
		UpdatedAt:     p.UpdatedAt,
	}, nil
}

func LoadProfile(dir string) (*Profile, bool, error) {
	path := filepath.Join(dir, ProfileFileName)
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, false, nil
		}
		return nil, false, errors.New("client profile unreadable")
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, MaxProfileBytes+1))
	if err != nil {
		return nil, true, errors.New("client profile unreadable")
	}
	if len(data) > MaxProfileBytes {
		return nil, true, errors.New("client profile exceeds size limit")
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var raw Profile
	if err := dec.Decode(&raw); err != nil {
		return nil, true, errors.New("client profile invalid (must contain only version, controller_url, trusted_ca, token_file, updated_at)")
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return nil, true, errors.New("client profile contains trailing data")
	}
	valid, err := raw.Validate()
	if err != nil {
		return nil, true, err
	}
	return &valid, true, nil
}

func SaveProfile(dir string, p Profile) error {
	p.Version = ProfileVersion
	if p.UpdatedAt == "" {
		p.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
	}
	valid, err := p.Validate()
	if err != nil {
		return err
	}
	encoded, err := json.MarshalIndent(valid, "", "  ")
	if err != nil {
		return err
	}
	encoded = append(encoded, '\n')
	return localstate.Write(filepath.Join(dir, ProfileFileName), encoded)
}

func SaveTokenFile(dir, token string) (string, error) {
	tok := strings.TrimSpace(token)
	if tok == "" {
		return "", errors.New("bearer token must not be empty")
	}
	if strings.ContainsAny(tok, " \t\r\n") {
		return "", errors.New("bearer token must not contain whitespace")
	}
	path := filepath.Join(dir, TokenFileName)
	if err := localstate.Write(path, []byte(tok+"\n")); err != nil {
		return "", err
	}
	if err := os.Chmod(path, 0600); err != nil {
		return "", err
	}
	return path, nil
}

// CAFingers returns SHA-256 hex fingerprints of all certificates in a PEM bundle.
func CAFingerprints(caPath string) ([]string, error) {
	f, err := os.Open(caPath)
	if err != nil {
		return nil, errors.New("trusted CA file unreadable")
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, MaxCAPEMBytes+1))
	if err != nil || len(data) > MaxCAPEMBytes {
		return nil, errors.New("trusted CA file unreadable or exceeds 1 MiB")
	}
	var out []string
	rest := data
	for {
		var blk *pem.Block
		blk, rest = pem.Decode(rest)
		if blk == nil {
			break
		}
		if blk.Type != "CERTIFICATE" {
			continue
		}
		cert, err := x509.ParseCertificate(blk.Bytes)
		if err != nil {
			return nil, errors.New("trusted CA contains invalid certificate")
		}
		sum := sha256.Sum256(cert.Raw)
		out = append(out, hex.EncodeToString(sum[:]))
	}
	if len(out) == 0 {
		return nil, errors.New("trusted CA file contains no PEM certificates")
	}
	return out, nil
}

// ResolveLocalComposeBundle checks whether the current directory (or an ancestor)
// holds a `.fabric-local` bootstrap export directory created by `docker compose up`.
func ResolveLocalComposeBundle() (controllerURL, caPath, tokenFile string, ok bool) {
	cwd, err := os.Getwd()
	if err != nil {
		return "", "", "", false
	}
	dir := cwd
	for depth := 0; depth < 6; depth++ {
		cand := filepath.Join(dir, ".fabric-local")
		ca := filepath.Join(cand, "ca.pem")
		tok := filepath.Join(cand, "owner.token")
		caInfo, caErr := os.Stat(ca)
		tokInfo, tokErr := os.Stat(tok)
		if caErr == nil && tokErr == nil && caInfo.Mode().IsRegular() && tokInfo.Mode().IsRegular() {
			urlVal := "https://127.0.0.1:8443"
			if rawEP, epErr := os.ReadFile(filepath.Join(cand, "endpoint.txt")); epErr == nil {
				if parsed, verr := ValidateControllerOrigin(string(rawEP)); verr == nil {
					urlVal = parsed
				}
			}
			absCA, err1 := filepath.Abs(ca)
			absTok, err2 := filepath.Abs(tok)
			if err1 == nil && err2 == nil {
				return urlVal, absCA, absTok, true
			}
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	return "", "", "", false
}
