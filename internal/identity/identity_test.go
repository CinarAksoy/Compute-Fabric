package identity

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func digest(tok string) string {
	h := sha256.Sum256([]byte(tok))
	return hex.EncodeToString(h[:])
}

func TestDelegatedVsStaticCallerPolicies(t *testing.T) {
	raw, err := json.Marshal(Callers{
		{
			Owner:   "alice",
			Subject: "legacy-all",
			Scopes:  []string{"jobs:submit", "profiles:run"},
			Digest:  digest("tok-legacy"),
		},
		{
			Owner:   "alice",
			Subject: "agent-empty",
			Type:    CallerTypeDelegated,
			Scopes:  []string{"devices:read", "jobs:submit", "profiles:run", "approvals:request"},
			Delegation: &DelegationPolicy{
				AllowedProjects:     []string{},
				PreapprovedProfiles: []string{},
			},
			Digest: digest("tok-empty"),
		},
		{
			Owner:   "alice",
			Subject: "agent-scoped",
			Type:    CallerTypeDelegated,
			Scopes:  []string{"devices:read", "workspaces:write", "jobs:submit", "jobs:read", "jobs:control", "artifacts:read", "profiles:run", "approvals:request"},
			Delegation: &DelegationPolicy{
				AllowedProjects:     []string{"calc-demo"},
				PreapprovedProfiles: []string{"go-test"},
				RequestableProfiles: []string{"go-test-large"},
				ProhibitedProfiles:  []string{"shell-exec"},
				MaxCPUCores:         2,
				MaxMemoryMiB:        1024,
				MaxTimeoutSeconds:   120,
			},
			Digest: digest("tok-scoped"),
		},
		{
			Owner:   "alice",
			Subject: "agent-requestable",
			Type:    CallerTypeDelegated,
			Scopes:  []string{"devices:read", "workspaces:write", "jobs:submit", "jobs:read", "approvals:request"},
			Delegation: &DelegationPolicy{
				AllowedProjects:     []string{"calc-demo"},
				PreapprovedProfiles: []string{},
				RequestableProfiles: []string{"go-test"},
				ProhibitedProfiles:  []string{"forbidden-prof"},
				MaxCPUCores:         2,
				MaxMemoryMiB:        768,
				MaxTimeoutSeconds:   90,
			},
			Digest: digest("tok-req"),
		},
		{
			Owner:   "alice",
			Subject: "alice-owner",
			Type:    CallerTypeStatic,
			Scopes:  []string{"approvals:decide", "audit:read", "jobs:read"},
			Digest:  digest("tok-owner"),
		},
		{
			Owner:   "alice",
			Subject: "revoked-agent",
			Type:    CallerTypeDelegated,
			Revoked: true,
			Scopes:  []string{"devices:read"},
			Delegation: &DelegationPolicy{
				AllowedProjects: []string{"calc-demo"},
			},
			Digest: digest("tok-revoked"),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	cs, err := ParseCallers(raw)
	if err != nil {
		t.Fatalf("ParseCallers failed: %v", err)
	}

	// Legacy caller with empty allowed_profiles still allows go-test.
	leg, ok := cs.Authenticate("tok-legacy")
	if !ok || leg.IsDelegated() || !leg.AllowsProfile("go-test") {
		t.Fatalf("legacy caller semantics broken: %+v ok=%v", leg, ok)
	}

	// Delegated caller with empty allowlists grants ZERO projects and ZERO profiles.
	emp, ok := cs.Authenticate("tok-empty")
	if !ok || !emp.IsDelegated() || emp.AllowsProject("calc-demo") || emp.AllowsProfile("go-test") || emp.ProfilePolicy("go-test") != ProfileProhibited {
		t.Fatalf("empty delegated policy must grant zero access: %+v", emp)
	}

	// Scoped delegated caller enforces projects, profiles, and ceilings.
	sc, ok := cs.Authenticate("tok-scoped")
	if !ok || !sc.AllowsProject("calc-demo") || sc.AllowsProject("other-proj") {
		t.Fatalf("project boundary mismatch: %+v", sc)
	}
	if sc.ProfilePolicy("go-test") != ProfilePreapproved || sc.ProfilePolicy("go-test-large") != ProfileRequestable || sc.ProfilePolicy("shell-exec") != ProfileProhibited {
		t.Fatalf("profile policy classification mismatch")
	}
	if !sc.WithinDelegationLimits(2, 1024, 120) || sc.WithinDelegationLimits(3, 1024, 120) || sc.WithinDelegationLimits(2, 2048, 120) || sc.WithinDelegationLimits(2, 1024, 121) {
		t.Fatalf("delegation ceiling check failed")
	}

	// Requestable-only delegated caller cannot directly run go-test, only request it.
	req, ok := cs.Authenticate("tok-req")
	if !ok || req.AllowsProfile("go-test") || req.ProfilePolicy("go-test") != ProfileRequestable {
		t.Fatalf("requestable profile policy failed: %+v", req)
	}

	// Owner can decide approvals and read audit.
	own, ok := cs.Authenticate("tok-owner")
	if !ok || !own.CanDecideApprovals() || !own.CanReadAudit() {
		t.Fatalf("owner scopes failed: %+v", own)
	}

	// Revoked caller cannot authenticate.
	if _, ok := cs.Authenticate("tok-revoked"); ok {
		t.Fatal("revoked caller must fail authentication")
	}
}

func TestParseCallersRejectsInvalidDelegations(t *testing.T) {
	cases := []struct {
		name   string
		caller Caller
	}{
		{
			name: "delegated with approvals:decide",
			caller: Caller{
				Owner:      "alice",
				Subject:    "bad-agent",
				Type:       CallerTypeDelegated,
				Scopes:     []string{"approvals:decide"},
				Delegation: &DelegationPolicy{AllowedProjects: []string{"calc-demo"}},
				Digest:     digest("t1"),
			},
		},
		{
			name: "delegated with audit:read",
			caller: Caller{
				Owner:      "alice",
				Subject:    "bad-agent2",
				Type:       CallerTypeDelegated,
				Scopes:     []string{"audit:read"},
				Delegation: &DelegationPolicy{AllowedProjects: []string{"calc-demo"}},
				Digest:     digest("t2"),
			},
		},
		{
			name: "delegated with sessions:admin",
			caller: Caller{
				Owner:      "alice",
				Subject:    "bad-agent-sa",
				Type:       CallerTypeDelegated,
				Scopes:     []string{"sessions:admin"},
				Delegation: &DelegationPolicy{AllowedProjects: []string{"calc-demo"}},
				Digest:     digest("tsa"),
			},
		},
		{
			name: "delegated with monitoring:read",
			caller: Caller{
				Owner:      "alice",
				Subject:    "bad-agent-mon",
				Type:       CallerTypeDelegated,
				Scopes:     []string{"monitoring:read"},
				Delegation: &DelegationPolicy{AllowedProjects: []string{"calc-demo"}},
				Digest:     digest("tmon"),
			},
		},
		{
			name: "delegated missing delegation block",
			caller: Caller{
				Owner:   "alice",
				Subject: "bad-agent3",
				Type:    CallerTypeDelegated,
				Scopes:  []string{"devices:read"},
				Digest:  digest("t3"),
			},
		},
		{
			name: "delegated mixing legacy allowed_profiles",
			caller: Caller{
				Owner:           "alice",
				Subject:         "bad-agent4",
				Type:            CallerTypeDelegated,
				Scopes:          []string{"devices:read"},
				AllowedProfiles: []string{"go-test"},
				Delegation:      &DelegationPolicy{AllowedProjects: []string{"calc-demo"}},
				Digest:          digest("t4"),
			},
		},
		{
			name: "static carrying delegation policy",
			caller: Caller{
				Owner:      "alice",
				Subject:    "bad-static",
				Type:       CallerTypeStatic,
				Scopes:     []string{"devices:read"},
				Delegation: &DelegationPolicy{AllowedProjects: []string{"calc-demo"}},
				Digest:     digest("t5"),
			},
		},
		{
			name: "delegated with invalid project alias",
			caller: Caller{
				Owner:      "alice",
				Subject:    "bad-proj",
				Type:       CallerTypeDelegated,
				Scopes:     []string{"devices:read"},
				Delegation: &DelegationPolicy{AllowedProjects: []string{"../escape"}},
				Digest:     digest("t6"),
			},
		},
	}
	for _, tc := range cases {
		raw, _ := json.Marshal(Callers{tc.caller})
		if _, err := ParseCallers(raw); err == nil {
			t.Fatalf("case %q: expected ParseCallers error", tc.name)
		}
	}
}

func TestReloadableCallersRotationAndRevocation(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "callers.json")
	write := func(cs Callers) {
		t.Helper()
		b, err := json.Marshal(cs)
		if err != nil {
			t.Fatal(err)
		}
		tmp := path + ".tmp"
		if err := os.WriteFile(tmp, b, 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(tmp, path); err != nil {
			t.Fatal(err)
		}
		// Advance mtime explicitly so fast filesystems always observe a change.
		now := time.Now().Add(2 * time.Second)
		_ = os.Chtimes(path, now, now)
	}

	write(Callers{{Owner: "alice", Subject: "agent", Type: CallerTypeDelegated, Scopes: []string{"devices:read"}, Delegation: &DelegationPolicy{AllowedProjects: []string{"demo"}}, Digest: digest("tok-v1")}})
	rc, err := NewReloadableCallers(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := rc.Authenticate("tok-v1"); !ok {
		t.Fatal("v1 token should authenticate")
	}

	// Rotate: both v1 and v2 valid during cutover.
	write(Callers{
		{Owner: "alice", Subject: "agent", Type: CallerTypeDelegated, Scopes: []string{"devices:read"}, Delegation: &DelegationPolicy{AllowedProjects: []string{"demo"}}, Digest: digest("tok-v1")},
		{Owner: "alice", Subject: "agent", Type: CallerTypeDelegated, Scopes: []string{"devices:read"}, Delegation: &DelegationPolicy{AllowedProjects: []string{"demo"}}, Digest: digest("tok-v2")},
	})
	if _, ok := rc.Authenticate("tok-v2"); !ok {
		t.Fatal("v2 token should authenticate after reload")
	}
	if _, ok := rc.Authenticate("tok-v1"); !ok {
		t.Fatal("v1 token should still authenticate during overlap")
	}

	// Revoke v1 and keep v2, then revoke v2.
	write(Callers{
		{Owner: "alice", Subject: "agent", Type: CallerTypeDelegated, Revoked: true, Scopes: []string{"devices:read"}, Delegation: &DelegationPolicy{AllowedProjects: []string{"demo"}}, Digest: digest("tok-v1")},
		{Owner: "alice", Subject: "agent", Type: CallerTypeDelegated, Scopes: []string{"devices:read"}, Delegation: &DelegationPolicy{AllowedProjects: []string{"demo"}}, Digest: digest("tok-v2")},
	})
	if _, ok := rc.Authenticate("tok-v1"); ok {
		t.Fatal("revoked v1 token must fail immediately")
	}
	if _, ok := rc.Authenticate("tok-v2"); !ok {
		t.Fatal("v2 token must remain valid")
	}
}

func TestSessionInspectionIsSeparateFromSessionAdmin(t *testing.T) {
	cases := []struct {
		name                string
		caller              Caller
		inspect, administer bool
	}{
		{"audit read only", Caller{Type: CallerTypeStatic, Scopes: []string{"audit:read"}}, true, false},
		{"sessions admin", Caller{Type: CallerTypeStatic, Scopes: []string{"sessions:admin"}}, true, true},
		{"legacy static with sessions admin", Caller{Scopes: []string{"sessions:admin"}}, true, true},
		{"sessions read only", Caller{Type: CallerTypeStatic, Scopes: []string{"sessions:read", "sessions:write"}}, false, false},
		{"delegated never admin", Caller{Type: CallerTypeDelegated, Scopes: []string{"sessions:admin", "audit:read"}}, false, false},
	}
	for _, tc := range cases {
		if got := tc.caller.CanInspectAnySession(); got != tc.inspect {
			t.Errorf("%s: CanInspectAnySession=%v want %v", tc.name, got, tc.inspect)
		}
		if got := tc.caller.CanAdminSessions(); got != tc.administer {
			t.Errorf("%s: CanAdminSessions=%v want %v", tc.name, got, tc.administer)
		}
	}
}
