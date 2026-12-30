package tray

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/localcontrol"
)

func findMenuItem(items []MenuItem, label string) (MenuItem, bool) {
	for _, it := range items {
		if it.Label == label {
			return it, true
		}
		if found, ok := findMenuItem(it.Children, label); ok {
			return found, true
		}
	}
	return MenuItem{}, false
}

func liveView(state string, idleOnly bool) localcontrol.StatusView {
	return localcontrol.StatusView{Live: true, StatusSnapshot: localcontrol.StatusSnapshot{
		AdmissionState:  state,
		Connectivity:    localcontrol.ConnConnected,
		EffectivePolicy: localcontrol.PolicySummary{IdleOnly: idleOnly, IdleThresholdSeconds: 600, Source: localcontrol.PolicySourceEnv},
	}}
}

// With no policy.json, every quick edit must leave idle_only unset so the
// Worker keeps its startup FABRIC_IDLE_ONLY setting.
func TestQuickEditsNeverWriteIdleOnly(t *testing.T) {
	for _, id := range []uint32{IDToggleQuietNight, IDIdle10m, IDClearQuietHours, IDEditPolicy} {
		dir := t.TempDir()
		res := Dispatch(context.Background(), id, dir, ActionOptions{})
		if res.IsError {
			t.Fatalf("action %d failed: %+v", id, res)
		}
		raw, err := os.ReadFile(filepath.Join(dir, localcontrol.PolicyFile))
		if err != nil {
			t.Fatalf("action %d wrote no policy.json: %v", id, err)
		}
		if strings.Contains(string(raw), `"idle_only"`) {
			t.Fatalf("action %d wrote idle_only into a new policy.json: %s", id, raw)
		}
	}
}

func TestIdleOnlyMenuFollowsEffectivePolicy(t *testing.T) {
	// Worker started idle-only and policy.json only sets quiet hours.
	pol := localcontrol.LocalPolicy{Version: 1, QuietHours: []localcontrol.QuietHourWindow{{Start: "22:00", End: "07:00"}}}
	vm := Present(liveView(localcontrol.StateReady, true), pol, true, nil, DefaultDashboardURL)
	item, ok := findMenuItem(vm.Menu, "Idle-Only Mode")
	if !ok || !item.Checked || item.ID != IDIdleOnlyOff || !vm.IdleOnly {
		t.Fatalf("inherited idle-only must show checked with an explicit Off action, got %+v", item)
	}
	if th, ok := findMenuItem(vm.Menu, "10 min"); !ok || !th.Checked {
		t.Fatalf("inherited threshold must be checked, got %+v", th)
	}

	off := false
	pol.IdleOnly = &off
	vm = Present(liveView(localcontrol.StateReady, true), pol, true, nil, DefaultDashboardURL)
	if item, _ := findMenuItem(vm.Menu, "Idle-Only Mode"); item.Checked || item.ID != IDIdleOnlyOn {
		t.Fatalf("explicit idle_only=false must show unchecked with an On action, got %+v", item)
	}
}

func TestPauseAndResumeAreExplicit(t *testing.T) {
	dir := t.TempDir()
	for i := 0; i < 2; i++ {
		if res := Dispatch(context.Background(), IDPauseWork, dir, ActionOptions{}); res.IsError || !localcontrol.IsPaused(dir) {
			t.Fatalf("pause #%d did not leave work paused: %+v", i+1, res)
		}
	}
	for i := 0; i < 2; i++ {
		if res := Dispatch(context.Background(), IDResumeWork, dir, ActionOptions{}); res.IsError || localcontrol.IsPaused(dir) {
			t.Fatalf("resume #%d did not leave work resumed: %+v", i+1, res)
		}
	}
	paused := liveView(localcontrol.StatePausedLocal, false)
	paused.Paused = true
	if item, ok := findMenuItem(Present(paused, localcontrol.LocalPolicy{}, false, nil, "").Menu, "Resume Work"); !ok || item.ID != IDResumeWork {
		t.Fatalf("paused menu must offer an explicit Resume action, got %+v", item)
	}
	if item, ok := findMenuItem(Present(liveView(localcontrol.StateReady, false), localcontrol.LocalPolicy{}, false, nil, "").Menu, "Pause Work (Local)"); !ok || item.ID != IDPauseWork {
		t.Fatalf("running menu must offer an explicit Pause action, got %+v", item)
	}
}

func TestEmergencyStopReportsPendingUntilWorkerConfirms(t *testing.T) {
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
	res := Dispatch(context.Background(), IDEmergencyStop, dir, ActionOptions{WaitStopped: 200 * time.Millisecond})
	if res.IsError || strings.Contains(res.Message, "completed") || !strings.Contains(res.Message, "waiting for worker exit") {
		t.Fatalf("running Worker must not be reported as stopped: %+v", res)
	}
	view, _ := localcontrol.ReadStatus(dir, time.Now().UTC())
	vm := Present(view, localcontrol.LocalPolicy{}, false, nil, "")
	if vm.Icon != IconRed || !strings.Contains(vm.Tooltip, "PENDING") || !strings.Contains(vm.ErrorLine, "waiting for worker exit") {
		t.Fatalf("pending stop must render as pending, got %+v", vm)
	}

	// The Worker's final snapshot confirms the stop.
	go func() {
		time.Sleep(100 * time.Millisecond)
		_ = localcontrol.WriteStatus(dir, localcontrol.StatusSnapshot{
			WorkerPID:      os.Getpid(),
			AdmissionState: localcontrol.StateStoppedEmergency,
			UpdatedAt:      time.Now().UTC().Format(time.RFC3339Nano),
		})
	}()
	res = Dispatch(context.Background(), IDEmergencyStop, dir, ActionOptions{WaitStopped: 3 * time.Second})
	if res.IsError || !strings.Contains(res.Message, "Emergency stop completed") {
		t.Fatalf("confirmed stop must report completion: %+v", res)
	}
}
