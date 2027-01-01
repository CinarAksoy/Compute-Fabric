package identity

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"testing"
)

func TestDelegatedCallerCannotHoldJobsExec(t *testing.T) {
	sum := sha256.Sum256([]byte("agent-tok"))
	digest := hex.EncodeToString(sum[:])

	// Delegated caller attempting to hold jobs:exec must fail closed at config load.
	badJSON, _ := json.Marshal([]map[string]any{
		{
			"owner":   "owner",
			"subject": "agent",
			"type":    "delegated",
			"sha256":  digest,
			"scopes":  []string{"jobs:submit", "jobs:exec", "profiles:run"},
			"delegation": map[string]any{
				"allowed_projects":     []string{"demo-proj"},
				"preapproved_profiles": []string{"go-test"},
			},
		},
	})
	if _, err := ParseCallers(badJSON); err == nil {
		t.Fatal("expected ParseCallers to reject delegated caller holding jobs:exec")
	}

	// Valid delegated caller without jobs:exec can never pass CanExecCommands.
	goodAgentJSON, _ := json.Marshal([]map[string]any{
		{
			"owner":   "owner",
			"subject": "agent",
			"type":    "delegated",
			"sha256":  digest,
			"scopes":  []string{"jobs:submit", "profiles:run"},
			"delegation": map[string]any{
				"allowed_projects":     []string{"demo-proj"},
				"preapproved_profiles": []string{"go-test"},
			},
		},
	})
	cs, err := ParseCallers(goodAgentJSON)
	if err != nil {
		t.Fatalf("ParseCallers valid delegated: %v", err)
	}
	c, ok := cs.Authenticate("agent-tok")
	if !ok || c.CanExecCommands() {
		t.Fatalf("delegated caller must not pass CanExecCommands: ok=%v caller=%+v", ok, c)
	}

	// Static caller without jobs:exec cannot pass CanExecCommands; with jobs:exec it can.
	sumOwner := sha256.Sum256([]byte("owner-tok"))
	ownerJSON, _ := json.Marshal([]map[string]any{
		{
			"owner":   "owner",
			"subject": "cli-no-exec",
			"type":    "static",
			"sha256":  digest,
			"scopes":  []string{"jobs:submit", "jobs:admin"},
		},
		{
			"owner":   "owner",
			"subject": "cli-exec",
			"type":    "static",
			"sha256":  hex.EncodeToString(sumOwner[:]),
			"scopes":  []string{"jobs:submit", "jobs:exec"},
		},
	})
	ocs, err := ParseCallers(ownerJSON)
	if err != nil {
		t.Fatalf("ParseCallers static: %v", err)
	}
	noExec, _ := ocs.Authenticate("agent-tok")
	if noExec.CanExecCommands() {
		t.Fatal("static caller without jobs:exec passed CanExecCommands")
	}
	withExec, _ := ocs.Authenticate("owner-tok")
	if !withExec.CanExecCommands() {
		t.Fatal("static owner with jobs:exec failed CanExecCommands")
	}
}
