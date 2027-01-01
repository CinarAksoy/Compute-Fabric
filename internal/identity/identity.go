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
	"sync"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
)

const (
	CallerTypeStatic    = "static"
	CallerTypeDelegated = "delegated"
)

type ProfileDecision int

const (
	ProfileProhibited ProfileDecision = iota
	ProfileRequestable
	ProfilePreapproved
)

// DelegationPolicy governs a delegated coding-agent identity separately from
// legacy static callers. Empty allowlists grant zero projects and zero profiles.
type DelegationPolicy struct {
	AllowedProjects     []string `json:"allowed_projects"`
	AllowedServices     []string `json:"allowed_services,omitempty"`
	PreapprovedProfiles []string `json:"preapproved_profiles,omitempty"`
	RequestableProfiles []string `json:"requestable_profiles,omitempty"`
	ProhibitedProfiles  []string `json:"prohibited_profiles,omitempty"`
	MaxCPUCores         uint32   `json:"max_cpu_cores,omitempty"`
	MaxMemoryMiB        uint32   `json:"max_memory_mib,omitempty"`
	MaxTimeoutSeconds   uint32   `json:"max_timeout_seconds,omitempty"`
}

type Caller struct {
	Owner           string            `json:"owner"`
	Subject         string            `json:"subject"`
	Type            string            `json:"type,omitempty"`
	Revoked         bool              `json:"revoked,omitempty"`
	Scopes          []string          `json:"scopes"`
	AllowedProfiles []string          `json:"allowed_profiles,omitempty"`
	Delegation      *DelegationPolicy `json:"delegation,omitempty"`
	Digest          string            `json:"sha256"`
}
type Callers []Caller

// CallerSource authenticates bearer tokens against static or live-reloaded caller credentials.
type CallerSource interface {
	Authenticate(token string) (Caller, bool)
}

func ParseCallers(data []byte) (Callers, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var callers Callers
	if err := dec.Decode(&callers); err != nil || len(callers) == 0 {
		return nil, errors.New("invalid caller credentials")
	}
	seen := map[string]bool{}
	for i := range callers {
		c := &callers[i]
		b, err := hex.DecodeString(c.Digest)
		if err != nil || len(b) != 32 || c.Owner == "" || c.Subject == "" || seen[strings.ToLower(c.Digest)] {
			return nil, errors.New("invalid caller credentials")
		}
		seen[strings.ToLower(c.Digest)] = true
		if c.Type == "" {
			c.Type = CallerTypeStatic
		}
		switch c.Type {
		case CallerTypeStatic:
			if c.Delegation != nil {
				return nil, errors.New("static caller cannot carry delegation policy")
			}
		case CallerTypeDelegated:
			if c.Delegation == nil || len(c.AllowedProfiles) > 0 {
				return nil, errors.New("invalid delegated caller policy")
			}
			for _, p := range c.Delegation.AllowedProjects {
				if !scheduler.ValidProjectAlias(p) {
					return nil, errors.New("invalid delegated project alias")
				}
			}
			for _, svc := range c.Delegation.AllowedServices {
				if !scheduler.ValidProjectAlias(svc) {
					return nil, errors.New("invalid delegated service alias")
				}
			}
			if c.Delegation.MaxCPUCores > 64 || c.Delegation.MaxMemoryMiB > scheduler.MaxMemoryMiB || c.Delegation.MaxTimeoutSeconds > 300 {
				return nil, errors.New("invalid delegated resource ceiling")
			}
		default:
			return nil, errors.New("invalid caller type")
		}
		for _, scope := range c.Scopes {
			switch scope {
			case "jobs:submit", "jobs:exec", "jobs:read", "jobs:control", "jobs:admin", "devices:read",
				"workspaces:write", "workspaces:read", "artifacts:read", "profiles:run",
				"approvals:request", "approvals:decide", "audit:read",
				"sessions:write", "sessions:read", "sessions:admin", "monitoring:read",
				"services:manage", "services:read":
			default:
				return nil, errors.New("invalid caller scope")
			}
			if c.Type == CallerTypeDelegated && (scope == "jobs:exec" || scope == "jobs:admin" || scope == "approvals:decide" || scope == "audit:read" || scope == "sessions:admin" || scope == "monitoring:read" || scope == "services:manage") {
				return nil, errors.New("delegated caller cannot hold owner exec, admin, decision, monitoring, service manage, or audit scopes")
			}
		}
	}
	return callers, nil
}

func LoadCallers(path string) (Callers, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, errors.New("caller credential file unreadable")
	}
	return ParseCallers(data)
}

func (cs Callers) Authenticate(token string) (Caller, bool) {
	if token == "" {
		return Caller{}, false
	}
	h := sha256.Sum256([]byte(token))
	for _, c := range cs {
		digest, _ := hex.DecodeString(c.Digest)
		if subtle.ConstantTimeCompare(digest, h[:]) == 1 {
			if c.Revoked {
				return Caller{}, false
			}
			return c, true
		}
	}
	return Caller{}, false
}

// ReloadableCallers monitors a callers file on disk so credential rotation and
// revocation take effect immediately during an active Controller session.
type ReloadableCallers struct {
	path    string
	mu      sync.RWMutex
	callers Callers
	modTime time.Time
	size    int64
}

func NewReloadableCallers(path string) (*ReloadableCallers, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, errors.New("caller credential file unreadable")
	}
	cs, err := LoadCallers(path)
	if err != nil {
		return nil, err
	}
	return &ReloadableCallers{
		path:    path,
		callers: cs,
		modTime: info.ModTime(),
		size:    info.Size(),
	}, nil
}

func (rc *ReloadableCallers) Authenticate(token string) (Caller, bool) {
	if rc == nil {
		return Caller{}, false
	}
	if info, err := os.Stat(rc.path); err == nil {
		rc.mu.RLock()
		changed := !info.ModTime().Equal(rc.modTime) || info.Size() != rc.size
		rc.mu.RUnlock()
		if changed {
			if updated, lerr := LoadCallers(rc.path); lerr == nil {
				rc.mu.Lock()
				rc.callers = updated
				rc.modTime = info.ModTime()
				rc.size = info.Size()
				rc.mu.Unlock()
			}
		}
	}
	rc.mu.RLock()
	cs := rc.callers
	rc.mu.RUnlock()
	return cs.Authenticate(token)
}

func (c Caller) IsDelegated() bool {
	return c.Type == CallerTypeDelegated
}

func (c Caller) Has(scope string) bool {
	for _, s := range c.Scopes {
		if s == scope {
			return true
		}
	}
	return false
}

func (c Caller) CanDecideApprovals() bool {
	return !c.IsDelegated() && c.Has("approvals:decide")
}

func (c Caller) CanReadAudit() bool {
	return !c.IsDelegated() && c.Has("audit:read")
}

// CanInspectAnyJob allows read-only listing and lookup of every subject's jobs
// under the caller's owner namespace.
func (c Caller) CanInspectAnyJob() bool {
	return !c.IsDelegated() && (c.Has("jobs:admin") || c.Has("monitoring:read") || c.Has("audit:read"))
}

// CanAdminJobs allows owner-wide artifact reads and emergency pause/resume/cancel
// on jobs submitted by the owner's delegated agents. Read-only audit:read and
// monitoring:read tokens are deliberately insufficient.
func (c Caller) CanAdminJobs() bool {
	return !c.IsDelegated() && c.Has("jobs:admin")
}

// CanExecCommands allows non-delegated owner identities holding jobs:exec to
// submit custom argv commands (command_id == "exec"). Delegated coding agents
// are strictly barred from custom command execution at every layer.
func (c Caller) CanExecCommands() bool {
	return !c.IsDelegated() && c.Has("jobs:exec")
}

// CanInspectAnySession allows read-only listing and inspection of every
// subject's sessions under the caller's owner namespace.
func (c Caller) CanInspectAnySession() bool {
	return !c.IsDelegated() && (c.Has("sessions:admin") || c.Has("audit:read"))
}

// CanAdminSessions allows mutating (closing) another subject's session.
// Read-only audit:read is deliberately insufficient.
func (c Caller) CanAdminSessions() bool {
	return !c.IsDelegated() && c.Has("sessions:admin")
}

func (c Caller) CanReadMonitoring() bool {
	return !c.IsDelegated() && (c.Has("monitoring:read") || c.Has("audit:read"))
}

func (c Caller) CanManageServices() bool {
	return !c.IsDelegated() && c.Has("services:manage")
}

func (c Caller) CanReadServices() bool {
	return c.Has("services:read")
}

// AllowsService gates read/discovery access to private services. Non-delegated
// owners with services:read see all services in their owner namespace; delegated
// agents see only explicitly allowlisted aliases in delegation.allowed_services.
func (c Caller) AllowsService(alias string) bool {
	if !c.CanReadServices() || !scheduler.ValidProjectAlias(alias) {
		return false
	}
	if !c.IsDelegated() {
		return true
	}
	if c.Delegation == nil {
		return false
	}
	return containsString(c.Delegation.AllowedServices, alias)
}

func containsString(list []string, target string) bool {
	for _, s := range list {
		if s == target {
			return true
		}
	}
	return false
}

func (c Caller) AllowsProject(projectAlias string) bool {
	if !c.IsDelegated() {
		return projectAlias == "" || scheduler.ValidProjectAlias(projectAlias)
	}
	if c.Delegation == nil || !scheduler.ValidProjectAlias(projectAlias) {
		return false
	}
	return containsString(c.Delegation.AllowedProjects, projectAlias)
}

func (c Caller) WithinDelegationLimits(cpu, mem, timeout uint32) bool {
	if !c.IsDelegated() {
		return true
	}
	if c.Delegation == nil {
		return false
	}
	if c.Delegation.MaxCPUCores > 0 && cpu > c.Delegation.MaxCPUCores {
		return false
	}
	if c.Delegation.MaxMemoryMiB > 0 && mem > c.Delegation.MaxMemoryMiB {
		return false
	}
	if c.Delegation.MaxTimeoutSeconds > 0 && timeout > c.Delegation.MaxTimeoutSeconds {
		return false
	}
	return true
}

func (c Caller) ProfilePolicy(profileID string) ProfileDecision {
	if c.IsDelegated() {
		if c.Delegation == nil {
			return ProfileProhibited
		}
		if containsString(c.Delegation.ProhibitedProfiles, profileID) {
			return ProfileProhibited
		}
		// For delegated agents, an empty preapproved_profiles list grants ZERO profiles.
		if c.Has("profiles:run") && containsString(c.Delegation.PreapprovedProfiles, profileID) {
			return ProfilePreapproved
		}
		if c.Has("approvals:request") && containsString(c.Delegation.RequestableProfiles, profileID) {
			return ProfileRequestable
		}
		return ProfileProhibited
	}
	// Legacy static callers retain Step 8 semantics.
	if !c.Has("profiles:run") {
		if c.Has("approvals:request") {
			return ProfileRequestable
		}
		return ProfileProhibited
	}
	if len(c.AllowedProfiles) == 0 || containsString(c.AllowedProfiles, profileID) {
		return ProfilePreapproved
	}
	if c.Has("approvals:request") {
		return ProfileRequestable
	}
	return ProfileProhibited
}

func (c Caller) AllowsProfile(profileID string) bool {
	return c.ProfilePolicy(profileID) == ProfilePreapproved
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
