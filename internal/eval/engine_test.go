package eval

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func sampleMigratedBundle() TraceBundle {
	return TraceBundle{
		EvalID:     "EV1",
		Owner:      "owner",
		Subject:    "owner-cli",
		SourceType: "job",
		SourceID:   "J8",
		TraceID:    "tr_1919191919191919",
		CreatedAt:  time.Date(2026, 12, 31, 10, 5, 0, 0, time.UTC),
		Jobs: []TraceJob{{
			JobID:               "J8",
			Owner:               "owner",
			Subject:             "owner-cli",
			CommandID:           "batch",
			State:               "SUCCEEDED",
			ProjectAlias:        "calc-demo",
			CPUCores:            2,
			MemoryMiB:           512,
			TimeoutSeconds:      300,
			RequiredOS:          "ANY",
			RequiredArch:        "ANY",
			MigratableRequested: true,
			MaxAttempts:         3,
			AttemptsUsed:        2,
			RuntimeMS:           4200,
			CheckpointMS:        680,
			ProcessedRecords:    10000,
			TotalRecords:        10000,
			Attempts: []TraceAttempt{
				{
					AttemptID:            "A2",
					WorkerID:             "W2",
					WorkerOS:             "LINUX",
					WorkerArch:           "ARM64",
					State:                "SUCCEEDED",
					ResumeCheckpointID:   "C1",
					MigratedFromDeviceID: "W1",
					RuntimeMS:            2100,
					CheckpointMS:         0,
				},
				{
					AttemptID:             "A1",
					WorkerID:              "W1",
					WorkerOS:              "WINDOWS",
					WorkerArch:            "AMD64",
					State:                 "CHECKPOINTED",
					PauseReason:           "OWNER_ACTIVITY",
					CommittedCheckpointID: "C1",
					RuntimeMS:             2100,
					CheckpointMS:          680,
				},
			},
			Checkpoints: []TraceCheckpoint{{
				CheckpointID:     "C1",
				JobID:            "J8",
				SourceAttemptID:  "A1",
				DeviceID:         "W1",
				Generation:       1,
				ProcessedRecords: 5000,
				TotalRecords:     10000,
				StorageMode:      "DURABLE_CONTROLLER",
				Portable:         true,
				SourceOS:         "WINDOWS",
				SourceArch:       "AMD64",
				DurableBlobCount: 2,
				DurableBytes:     128000,
				PauseReason:      "OWNER_ACTIVITY",
			}},
		}},
		AuditEvents: []TraceAuditEvent{
			{ID: 4, ActorType: "worker", Subject: "W2", Action: "attempt.report", ResourceID: "A2", Outcome: "SUCCEEDED"},
			{ID: 1, ActorType: "caller", Subject: "owner-cli", Action: "job.submit", ResourceID: "J8", Outcome: "QUEUED"},
		},
	}
}

func TestEvaluateDeterminismByteIdentical(t *testing.T) {
	b1 := sampleMigratedBundle()
	b2 := sampleMigratedBundle()
	// Reverse input slices in b2 to prove canonical ordering makes output byte-identical.
	b2.Jobs[0].Attempts[0], b2.Jobs[0].Attempts[1] = b2.Jobs[0].Attempts[1], b2.Jobs[0].Attempts[0]
	b2.AuditEvents[0], b2.AuditEvents[1] = b2.AuditEvents[1], b2.AuditEvents[0]

	policy := ReplayPolicy{
		AllowedProjects:              []string{"zeta-proj", "calc-demo", "calc-demo"},
		RequireMigratableCheckpoints: true,
		PreferTargetOS:               "LINUX",
		PreferTargetArch:             "ARM64",
		ExpectTerminalState:          "SUCCEEDED",
	}
	r1, err := Evaluate(b1, SideEffectsDisabled, policy)
	if err != nil {
		t.Fatalf("Evaluate b1 failed: %v", err)
	}
	r2, err := Evaluate(b2, SideEffectsDisabled, policy)
	if err != nil {
		t.Fatalf("Evaluate b2 failed: %v", err)
	}
	j1, err := json.Marshal(r1)
	if err != nil {
		t.Fatal(err)
	}
	j2, err := json.Marshal(r2)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(j1, j2) {
		t.Fatalf("non-deterministic output:\n%s\nvs\n%s", j1, j2)
	}
	if r1.Failed != 0 || r1.PassRate != 1.0 || !r1.Redacted {
		t.Fatalf("expected full pass and redacted=true, got %+v", r1)
	}
	if r1.Summary.MigrationsObserved != 1 || len(r1.Summary.MigratedFromDeviceIDs) != 1 || r1.Summary.MigratedFromDeviceIDs[0] != "W1" {
		t.Fatalf("unexpected summary: %+v", r1.Summary)
	}
}

func TestEvaluateRejectsNonDisabledSideEffects(t *testing.T) {
	bundle := sampleMigratedBundle()
	for _, mode := range []string{"", "enabled", "live", "dry_run", "DISABLED"} {
		_, err := Evaluate(bundle, mode, ReplayPolicy{})
		if !errors.Is(err, ErrSideEffectsNotDisabled) {
			t.Fatalf("mode %q: expected ErrSideEffectsNotDisabled, got %v", mode, err)
		}
	}
}

func TestEvaluatePolicyDiffs(t *testing.T) {
	bundle := TraceBundle{
		Owner:      "owner",
		Subject:    "agent-1",
		SourceType: "job",
		SourceID:   "J12",
		Jobs: []TraceJob{{
			JobID:             "J12",
			CommandID:         "go-test",
			ProfileID:         "go-test",
			ProfileTargetOS:   "LINUX",
			ProfileTargetArch: "AMD64",
			ProjectAlias:      "calc-demo",
			State:             "SUCCEEDED",
			CPUCores:          4,
			MemoryMiB:         2048,
			TimeoutSeconds:    120,
			Attempts: []TraceAttempt{{
				AttemptID:  "A1",
				WorkerID:   "W3",
				WorkerOS:   "LINUX",
				WorkerArch: "AMD64",
				State:      "SUCCEEDED",
			}},
			Checkpoints: []TraceCheckpoint{{
				CheckpointID:     "C1",
				DeviceID:         "W3",
				Generation:       1,
				ProcessedRecords: 10,
				TotalRecords:     10,
				StorageMode:      "LOCAL_ONLY",
				Portable:         false,
			}},
		}},
	}

	strict := ReplayPolicy{
		AllowedProjects:              []string{"other-project"},
		RequestableProfiles:          []string{"go-test"},
		MaxCPUCores:                  2,
		MaxMemoryMiB:                 1024,
		MaxTimeoutSeconds:            60,
		RequireMigratableCheckpoints: true,
		PreferTargetOS:               "WINDOWS",
		PreferTargetArch:             "ARM64",
		ExpectTerminalState:          "FAILED",
	}

	report, err := Evaluate(bundle, SideEffectsDisabled, strict)
	if err != nil {
		t.Fatalf("Evaluate failed: %v", err)
	}
	wantFailed := map[string]string{
		"terminal_state":        "TERMINAL_STATE_MISMATCH",
		"allowed_projects":      "POLICY_PROJECT_DENIED",
		"profile_policy":        "POLICY_APPROVAL_REQUIRED",
		"resource_limits":       "POLICY_RESOURCE_EXCEEDED",
		"routing_target_os":     "ROUTING_OS_MISMATCH",
		"routing_target_arch":   "ROUTING_ARCH_MISMATCH",
		"checkpoint_migratable": "CHECKPOINT_NOT_MIGRATABLE",
	}
	got := map[string]EvalCheckDiff{}
	for _, d := range report.Diffs {
		got[d.Check] = d
	}
	for chk, wantReason := range wantFailed {
		d, ok := got[chk]
		if !ok {
			t.Fatalf("missing expected check %q in diffs %+v", chk, report.Diffs)
		}
		if d.Passed {
			t.Fatalf("check %q should have failed, got %+v", chk, d)
		}
		if d.ReasonCode != wantReason {
			t.Fatalf("check %q: want reason %q, got %q", chk, wantReason, d.ReasonCode)
		}
	}

	// Verify prohibited profile also flags POLICY_PROFILE_PROHIBITED.
	prohib := ReplayPolicy{ProhibitedProfiles: []string{"go-test"}}
	r2, err := Evaluate(bundle, SideEffectsDisabled, prohib)
	if err != nil {
		t.Fatal(err)
	}
	foundProhib := false
	for _, d := range r2.Diffs {
		if d.Check == "profile_policy" && !d.Passed && d.ReasonCode == "POLICY_PROFILE_PROHIBITED" {
			foundProhib = true
		}
	}
	if !foundProhib {
		t.Fatalf("expected POLICY_PROFILE_PROHIBITED diff, got %+v", r2.Diffs)
	}
}

func TestRedactionStripsSecretsAndPaths(t *testing.T) {
	secrets := []string{
		"Bearer abcdef1234567890_secret",
		"-----BEGIN PRIVATE KEY-----\nMIIEvAIBADANBg\n-----END PRIVATE KEY-----",
		"sk-testkey0123456789abcdef",
		"ghp_1234567890abcdef1234567890",
		"AKIAIOSFODNN7EXAMPLE",
		"token=topsecret999",
		"password=my_db_pass",
		"api_key=xyz_secret_123",
		`C:\Users\alice\secrets\callers.json`,
		`/home/bob/.ssh/id_ed25519`,
	}
	for _, sample := range secrets {
		redacted := RedactString("prefix " + sample + " suffix")
		for _, leaked := range []string{
			"abcdef1234567890_secret",
			"MIIEvAIBADANBg",
			"sk-testkey0123456789abcdef",
			"ghp_1234567890abcdef1234567890",
			"AKIAIOSFODNN7EXAMPLE",
			"topsecret999",
			"my_db_pass",
			"xyz_secret_123",
			`callers.json`,
			`id_ed25519`,
		} {
			if strings.Contains(redacted, leaked) {
				t.Fatalf("redaction leaked %q in %q (input %q)", leaked, redacted, sample)
			}
		}
	}
}

func TestSanitizeReportCapsSizeAt128KiB(t *testing.T) {
	r := EvalReport{
		EvalID:      "EV99",
		Owner:       "owner",
		Subject:     "owner-cli",
		SourceType:  "trace",
		SourceID:    "tr_1234567890abcdef",
		SideEffects: SideEffectsDisabled,
		Redacted:    true,
		CreatedAt:   time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC),
	}
	// Construct ~1500 diffs (~300 KiB raw JSON) to force deterministic truncation.
	for i := 0; i < 1500; i++ {
		r.Diffs = append(r.Diffs, EvalCheckDiff{
			Check:      fmt.Sprintf("check_%04d", i),
			Passed:     true,
			Recorded:   strings.Repeat("a", 120),
			Candidate:  strings.Repeat("b", 120),
			ReasonCode: "MATCH",
			Detail:     strings.Repeat("c", 120),
		})
	}
	r.TotalChecks = len(r.Diffs)
	r.Passed = len(r.Diffs)
	r.PassRate = 1.0

	capped, raw, err := SanitizeReport(r)
	if err != nil {
		t.Fatalf("SanitizeReport failed: %v", err)
	}
	if len(raw) > MaxReportBytes {
		t.Fatalf("capped report size %d exceeds MaxReportBytes (%d)", len(raw), MaxReportBytes)
	}
	if !capped.Redacted {
		t.Fatal("expected Redacted=true")
	}
	if len(capped.Diffs) == 0 || capped.Diffs[len(capped.Diffs)-1].ReasonCode != "SIZE_CAPPED" {
		t.Fatalf("expected trailing SIZE_CAPPED marker diff, got last=%+v", capped.Diffs[len(capped.Diffs)-1])
	}
}

func TestRunSuitePassAndRegression(t *testing.T) {
	dir := t.TempDir()
	passFix := EvalFixture{
		Name:        "pass-case",
		SideEffects: SideEffectsDisabled,
		Policy: ReplayPolicy{
			RequireMigratableCheckpoints: true,
			ExpectTerminalState:          "SUCCEEDED",
		},
		Bundle: sampleMigratedBundle(),
	}
	b, err := json.Marshal(passFix)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "01-pass.json"), b, 0600); err != nil {
		t.Fatal(err)
	}

	// Default run passes.
	res, err := RunSuite(dir, nil)
	if err != nil {
		t.Fatalf("RunSuite failed: %v", err)
	}
	if !res.AllPassed || res.PassedCases != 1 || res.FailedCases != 0 {
		t.Fatalf("expected suite pass, got %+v", res)
	}

	// Strict override triggers regression failure.
	strict := ReplayPolicy{
		PreferTargetOS:      "WINDOWS",
		ExpectTerminalState: "SUCCEEDED",
	}
	resReg, err := RunSuite(dir, &strict)
	if err != nil {
		t.Fatalf("RunSuite override failed: %v", err)
	}
	if resReg.AllPassed || resReg.FailedCases != 1 {
		t.Fatalf("expected suite regression failure, got %+v", resReg)
	}
}
