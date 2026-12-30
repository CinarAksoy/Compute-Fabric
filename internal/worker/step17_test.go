package worker

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/execution"
	"github.com/CinarAksoy/Compute-Fabric/internal/localcontrol"
	"github.com/CinarAksoy/Compute-Fabric/internal/policy"
	"github.com/CinarAksoy/Compute-Fabric/internal/telemetry"
)

func TestAllocatableCapsAndIdleReserveOrdering(t *testing.T) {
	w := &Worker{
		Runner:                  execution.Runner{State: t.TempDir()},
		AllocatableCPUCap:       2,
		AllocatableMemoryMiBCap: 1024,
		Expires:                 time.Now().Add(time.Hour),
	}
	caps := w.capabilities()
	if caps.LogicalCpuCores > 2 {
		t.Fatalf("expected CPU capped at 2, got %d", caps.LogicalCpuCores)
	}
	if caps.MemoryMib > 1024 {
		t.Fatalf("expected memory capped at 1024 MiB, got %d", caps.MemoryMib)
	}
	// With idle-only active, idle reserve subtracts from capped values so
	// advertised capacity never exceeds owner-configured allocatable caps.
	w.Idle = &policy.IdleGate{Threshold: 5 * time.Minute}
	w.DefaultIdleOnly = true
	w.initLocalControl()
	capsIdle := w.capabilities()
	if capsIdle.LogicalCpuCores > 2 || capsIdle.MemoryMib > 1024 {
		t.Fatalf("idle caps exceeded owner cap: cpu=%d mem=%d", capsIdle.LogicalCpuCores, capsIdle.MemoryMib)
	}
	if caps.MemoryMib == 1024 && capsIdle.MemoryMib != 512 {
		t.Fatalf("expected idle reserve subtraction from 1024 -> 512 MiB, got %d", capsIdle.MemoryMib)
	}
}

func TestHeadlessIdleOnlyFailsClosedWithDiagnostic(t *testing.T) {
	dir := t.TempDir()
	w := &Worker{
		Runner:               execution.Runner{State: dir},
		Idle:                 &policy.IdleGate{Threshold: 5 * time.Second},
		DefaultIdleOnly:      true,
		DefaultIdleThreshold: 5 * time.Second,
		ActivityProbe:        func() telemetry.Activity { return telemetry.Activity{} },
		Expires:              time.Now().Add(time.Hour),
	}
	w.initLocalControl()
	w.observeActivity()
	if w.idleAllowed() {
		t.Fatal("expected invalid headless activity sample to fail closed")
	}
	snap := w.buildStatusSnapshot(context.Background(), false)
	if snap.AdmissionState != localcontrol.StateBlockedActivity {
		t.Fatalf("expected BLOCKED_ACTIVITY, got %s", snap.AdmissionState)
	}
	if snap.LastErrorCode != "ACTIVITY_PROBE_UNAVAILABLE" {
		t.Fatalf("expected ACTIVITY_PROBE_UNAVAILABLE diagnostic, got %q (%q)", snap.LastErrorCode, snap.LastError)
	}
}

func TestAlwaysOnServerHonorsLocalPauseQuietHoursAndStop(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 12, 31, 23, 30, 0, 0, time.Local)
	w := &Worker{
		Runner:          execution.Runner{State: dir},
		DefaultIdleOnly: false,
		Now:             func() time.Time { return now },
		Expires:         now.Add(24 * time.Hour),
	}
	w.initLocalControl()
	w.evaluateLocalControl()
	if w.localPolicyBlocked() || !w.idleAllowed() {
		t.Fatal("expected always-on server mode to admit when unpaused and outside quiet hours")
	}

	// Pause marker blocks admission immediately.
	if err := localcontrol.SetPaused(dir, "maintenance", true); err != nil {
		t.Fatal(err)
	}
	w.evaluateLocalControl()
	if !w.localPolicyBlocked() || w.buildStatusSnapshot(context.Background(), false).AdmissionState != localcontrol.StatePausedLocal {
		t.Fatal("expected local pause to block always-on Worker")
	}
	if err := localcontrol.ClearPaused(dir); err != nil {
		t.Fatal(err)
	}
	w.evaluateLocalControl()

	// Quiet hours block admission on always-on server mode too.
	pol := localcontrol.LocalPolicy{
		Version:    1,
		QuietHours: []localcontrol.QuietHourWindow{{Start: "22:00", End: "07:00"}},
	}
	if err := localcontrol.WritePolicy(dir, pol); err != nil {
		t.Fatal(err)
	}
	w.evaluateLocalControl()
	if !w.localPolicyBlocked() || w.buildStatusSnapshot(context.Background(), false).AdmissionState != localcontrol.StateBlockedQuietHours {
		t.Fatal("expected quiet hours to block always-on Worker")
	}

	// Emergency stop marker blocks hard.
	if err := os.WriteFile(filepath.Join(dir, localcontrol.StopFile), []byte("stop"), 0600); err != nil {
		t.Fatal(err)
	}
	if !w.hardBlocked(context.Background()) {
		t.Fatal("expected stop marker to hard-block always-on Worker")
	}
}
