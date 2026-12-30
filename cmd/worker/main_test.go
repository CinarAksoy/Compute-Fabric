package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/localcontrol"
)

// C1: worker policy set on a state directory without policy.json writes only
// the given flags, so the Worker keeps its startup FABRIC_IDLE_ONLY setting.
func TestPolicySetKeepsStartupIdleOnly(t *testing.T) {
	dir := t.TempDir()
	var out bytes.Buffer
	if err := runPolicy(dir, []string{"set", "--quiet-hours", "22:00-07:00"}, &out); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, localcontrol.PolicyFile))
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{`"idle_only"`, `"idle_threshold_seconds"`, `"cooldown_seconds"`} {
		if strings.Contains(string(raw), key) {
			t.Fatalf("policy set --quiet-hours wrote %s: %s", key, raw)
		}
	}
	pol, _, err := localcontrol.ReadPolicy(dir)
	if err != nil {
		t.Fatal(err)
	}
	// The Worker resolves unset fields from its startup policy on reload.
	eff := pol.Resolve(localcontrol.DefaultLocalPolicy(true, 420, 2))
	if !eff.EffectiveIdleOnly() || eff.EffectiveThresholdSeconds() != 420 || len(eff.QuietHours) != 1 {
		t.Fatalf("startup idle-only lost: %+v", eff)
	}

	// An explicit opt-out is honored and earlier fields are preserved.
	if err := runPolicy(dir, []string{"set", "--idle-only", "false"}, &out); err != nil {
		t.Fatal(err)
	}
	pol, _, err = localcontrol.ReadPolicy(dir)
	if err != nil || pol.IdleOnly == nil || *pol.IdleOnly || len(pol.QuietHours) != 1 {
		t.Fatalf("explicit --idle-only=false not stored: %+v err=%v", pol, err)
	}
}

func TestPolicySetBlockExeErrorOmitsName(t *testing.T) {
	err := runPolicy(t.TempDir(), []string{"set", "--block-exe", `obs64.exe,C:\Games\SecretGame.exe`}, &bytes.Buffer{})
	if err == nil || !strings.Contains(err.Error(), "entry 2") || strings.Contains(strings.ToLower(err.Error()), "secretgame") {
		t.Fatalf("expected an index-only error, got %v", err)
	}
}

// M2: worker status shows a pending stop, not a completed one, while the
// Worker process is still running.
func TestStatusReportsPendingEmergencyStop(t *testing.T) {
	dir := t.TempDir()
	if err := localcontrol.WriteStatus(dir, localcontrol.StatusSnapshot{
		WorkerPID:      os.Getpid(),
		Connectivity:   localcontrol.ConnConnected,
		AdmissionState: localcontrol.StateBusy,
		ActiveJob:      &localcontrol.ActiveJobSummary{JobID: "J1", AttemptID: "A1", CommandID: "batch"},
		UpdatedAt:      time.Now().UTC().Format(time.RFC3339Nano),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := localcontrol.TriggerEmergencyStop(context.Background(), dir, nil); err != nil {
		t.Fatal(err)
	}
	var text bytes.Buffer
	if err := runStatus(dir, nil, &text); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(text.String(), localcontrol.StateStoppingEmergency) || !strings.Contains(text.String(), "waiting for worker exit") {
		t.Fatalf("expected a pending stop, got:\n%s", text.String())
	}
	var js bytes.Buffer
	if err := runStatus(dir, []string{"--json"}, &js); err != nil {
		t.Fatal(err)
	}
	var payload struct {
		Status localcontrol.StatusView `json:"status"`
	}
	if err := json.Unmarshal(js.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	if payload.Status.StopConfirmed || payload.Status.AdmissionState != localcontrol.StateStoppingEmergency {
		t.Fatalf("JSON must report an unconfirmed stop, got %+v", payload.Status)
	}
}
