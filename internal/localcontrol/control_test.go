package localcontrol

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestPolicyValidationAndRoundTrip(t *testing.T) {
	dir := t.TempDir()
	cd, th, on := 5, 180, true
	p := LocalPolicy{
		Version:              1,
		IdleOnly:             &on,
		IdleThresholdSeconds: &th,
		CooldownSeconds:      &cd,
		QuietHours:           []QuietHourWindow{{Start: "22:00", End: "07:00"}},
		BlockedExecutables:   []string{"cyberpunk2077.exe", "obs64.exe"},
	}
	if err := WritePolicy(dir, p); err != nil {
		t.Fatalf("WritePolicy: %v", err)
	}
	got, exists, err := ReadPolicy(dir)
	if err != nil || !exists {
		t.Fatalf("ReadPolicy: exists=%v err=%v", exists, err)
	}
	if !got.EffectiveIdleOnly() || got.EffectiveThresholdSeconds() != 180 || got.EffectiveCooldownSeconds() != 5 || len(got.BlockedExecutables) != 2 {
		t.Fatalf("unexpected policy: %+v", got)
	}
	summary := got.Summary(PolicySourceFile)
	if summary.BlockedExecutablesCount != 2 || summary.QuietHoursCount != 1 {
		t.Fatalf("unexpected summary: %+v", summary)
	}

	// Reject malformed / dangerous policies (fail closed).
	badCases := map[string]string{
		"empty":         "",
		"bad json":      "{broken",
		"unknown field": `{"idle_only":true,"idle_threshold_seconds":60,"extra":1}`,
		"trailing":      `{"idle_only":true,"idle_threshold_seconds":60} {}`,
		"zero thresh":   `{"idle_only":true,"idle_threshold_seconds":0}`,
		"huge thresh":   `{"idle_only":true,"idle_threshold_seconds":90000}`,
		"bad cooldown":  `{"idle_only":true,"idle_threshold_seconds":60,"cooldown_seconds":5000}`,
		"bad quiet":     `{"idle_only":true,"idle_threshold_seconds":60,"quiet_hours":[{"start":"25:00","end":"07:00"}]}`,
		"equal quiet":   `{"idle_only":true,"idle_threshold_seconds":60,"quiet_hours":[{"start":"22:00","end":"22:00"}]}`,
		"exe with path": `{"idle_only":true,"idle_threshold_seconds":60,"blocked_executables":["C:\\Windows\\notepad.exe"]}`,
		"exe uppercase": `{"idle_only":true,"idle_threshold_seconds":60,"blocked_executables":["Notepad.exe"]}`,
		"exe wildcard":  `{"idle_only":true,"idle_threshold_seconds":60,"blocked_executables":["game*.exe"]}`,
		"exe non-exe":   `{"idle_only":true,"idle_threshold_seconds":60,"blocked_executables":["notepad.dll"]}`,
		"exe duplicate": `{"idle_only":true,"idle_threshold_seconds":60,"blocked_executables":["obs64.exe","obs64.exe"]}`,
		"bad version":   `{"version":2,"idle_only":true,"idle_threshold_seconds":60}`,
		"oversized":     `{"idle_only":true,"idle_threshold_seconds":60,"pad":"` + strings.Repeat("a", MaxPolicyBytes) + `"}`,
	}
	for name, raw := range badCases {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(dir, PolicyFile)
			if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
				t.Fatal(err)
			}
			_, exists, err := ReadPolicy(dir)
			if !exists || err == nil {
				t.Fatalf("%s: expected exists=true and error, got exists=%v err=%v", name, exists, err)
			}
		})
	}
}

func TestNormalizeExecutableName(t *testing.T) {
	got, err := NormalizeExecutableName("  OBS64.EXE ")
	if err != nil || got != "obs64.exe" {
		t.Fatalf("got %q, %v", got, err)
	}
	for _, bad := range []string{"", `C:\foo\a.exe`, "../a.exe", "foo*.exe", "a.bat"} {
		if _, err := NormalizeExecutableName(bad); err == nil {
			t.Fatalf("expected error for %q", bad)
		}
	}
}

func TestStatusFreshnessAndDeadPID(t *testing.T) {
	dir := t.TempDir()
	now := time.Now().UTC()
	snap := StatusSnapshot{
		WorkerPID:      os.Getpid(),
		StartedAt:      now.Add(-time.Minute).Format(time.RFC3339Nano),
		DeviceID:       "W1",
		Connectivity:   ConnConnected,
		AdmissionState: StateReady,
		LastError:      "Authorization: Bearer super-secret-token",
		UpdatedAt:      now.Format(time.RFC3339Nano),
	}
	if err := WriteStatus(dir, snap); err != nil {
		t.Fatalf("WriteStatus: %v", err)
	}
	raw, _ := os.ReadFile(filepath.Join(dir, StatusFile))
	if strings.Contains(string(raw), "super-secret-token") {
		t.Fatalf("status.json leaked secret: %s", raw)
	}

	view, err := ReadStatus(dir, now.Add(time.Second))
	if err != nil || !view.Live || view.AdmissionState != StateReady {
		t.Fatalf("expected live READY, got %+v err=%v", view, err)
	}

	// Stale timestamp -> OFFLINE even when PID is alive.
	staleView, err := ReadStatus(dir, now.Add(StatusStaleAfter+time.Second))
	if err != nil || staleView.Live || !staleView.Stale || staleView.AdmissionState != StateOffline {
		t.Fatalf("expected stale OFFLINE, got %+v err=%v", staleView, err)
	}

	// Dead PID -> OFFLINE even with fresh timestamp.
	snap.WorkerPID = 99999999
	snap.UpdatedAt = now.Format(time.RFC3339Nano)
	if err := WriteStatus(dir, snap); err != nil {
		t.Fatal(err)
	}
	deadView, err := ReadStatus(dir, now)
	if err != nil || deadView.Live || deadView.AdmissionState != StateOffline {
		t.Fatalf("expected dead-PID OFFLINE, got %+v err=%v", deadView, err)
	}

	// Persistent stop marker shows STOPPED_EMERGENCY even after Worker exits.
	if _, err := TriggerEmergencyStop(context.Background(), dir, nil); err != nil {
		t.Fatal(err)
	}
	stoppedView, err := ReadStatus(dir, now)
	if err != nil || !stoppedView.StopMarker || !stoppedView.StopConfirmed || stoppedView.AdmissionState != StateStoppedEmergency {
		t.Fatalf("expected STOPPED_EMERGENCY, got %+v err=%v", stoppedView, err)
	}
}

func TestPauseMarkerAndFailClosedCorruptPause(t *testing.T) {
	dir := t.TempDir()
	if IsPaused(dir) {
		t.Fatal("expected unpaused")
	}
	if err := SetPaused(dir, "owner meeting", false); err != nil {
		t.Fatal(err)
	}
	m, paused, err := ReadPause(dir)
	if err != nil || !paused || m.Reason != "owner meeting" || m.CheckpointRunning {
		t.Fatalf("unexpected pause marker: %+v paused=%v err=%v", m, paused, err)
	}
	// Corrupt pause marker must fail closed as paused with checkpoint_running=true.
	if err := os.WriteFile(filepath.Join(dir, PauseFile), []byte("{corrupt"), 0600); err != nil {
		t.Fatal(err)
	}
	m, paused, err = ReadPause(dir)
	if !paused || !m.CheckpointRunning || err == nil {
		t.Fatalf("expected fail-closed pause, got %+v paused=%v err=%v", m, paused, err)
	}
	if err := ClearPaused(dir); err != nil {
		t.Fatal(err)
	}
	if IsPaused(dir) {
		t.Fatal("expected cleared")
	}
}

func TestTriggerEmergencyStopWritesMarkerEvenIfSweepFails(t *testing.T) {
	dir := t.TempDir()
	wantErr := errors.New("docker down")
	_, err := TriggerEmergencyStop(context.Background(), dir, func(context.Context) ([]string, error) {
		if !IsStopped(dir) {
			t.Fatal("stop marker must be written before sweep runs")
		}
		return nil, wantErr
	})
	if !errors.Is(err, wantErr) || !IsStopped(dir) {
		t.Fatalf("expected marker persisted and sweep error returned, got %v", err)
	}
}
