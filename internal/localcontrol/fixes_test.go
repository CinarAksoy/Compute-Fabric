package localcontrol

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestLoadOrSeedPolicyWritesOnlyChangedFields(t *testing.T) {
	dir := t.TempDir()
	pol, err := LoadOrSeedPolicy(dir)
	if err != nil {
		t.Fatal(err)
	}
	if pol.Version != PolicyVersion || pol.IdleOnly != nil || pol.IdleThresholdSeconds != nil || pol.CooldownSeconds != nil {
		t.Fatalf("seed must be an empty override set, got %+v", pol)
	}
	pol.QuietHours = []QuietHourWindow{{Start: "22:00", End: "07:00"}}
	if err := WritePolicy(dir, pol); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, PolicyFile))
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{`"idle_only"`, `"idle_threshold_seconds"`, `"cooldown_seconds"`} {
		if strings.Contains(string(raw), key) {
			t.Fatalf("seeded policy.json must not write %s: %s", key, raw)
		}
	}

	// An invalid existing file is never silently replaced.
	if err := os.WriteFile(filepath.Join(dir, PolicyFile), []byte("{bad"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadOrSeedPolicy(dir); err == nil {
		t.Fatal("expected error for invalid policy.json")
	}
}

func TestResolveKeepsStartupValuesForUnsetOverrides(t *testing.T) {
	base := DefaultLocalPolicy(true, 600, 3)
	got := LocalPolicy{Version: 1, QuietHours: []QuietHourWindow{{Start: "22:00", End: "07:00"}}}.Resolve(base)
	if !got.EffectiveIdleOnly() || got.EffectiveThresholdSeconds() != 600 || got.EffectiveCooldownSeconds() != 3 || len(got.QuietHours) != 1 {
		t.Fatalf("unset overrides must inherit startup values, got %+v", got)
	}
	sum := got.Summary(PolicySourceFile)
	if !sum.IdleOnly || sum.IdleThresholdSeconds != 600 || sum.QuietHoursCount != 1 {
		t.Fatalf("unexpected summary %+v", sum)
	}

	off, th := false, 60
	explicit := LocalPolicy{Version: 1, IdleOnly: &off, IdleThresholdSeconds: &th}.Resolve(base)
	if explicit.EffectiveIdleOnly() || explicit.EffectiveThresholdSeconds() != 60 || explicit.EffectiveCooldownSeconds() != 3 {
		t.Fatalf("explicit overrides must win, got %+v", explicit)
	}
	// Resolve copies values instead of aliasing the base policy.
	*explicit.CooldownSeconds = 9
	if base.EffectiveCooldownSeconds() != 3 {
		t.Fatal("Resolve aliased the base policy")
	}
}

func TestPolicyErrorsNeverEchoValues(t *testing.T) {
	cases := map[string]string{
		"bad list entry":    `{"blocked_executables":["SecretGame.exe"]}`,
		"path list entry":   `{"blocked_executables":["C:\\Games\\SecretGame.exe"]}`,
		"duplicate entry":   `{"blocked_executables":["secretgame.exe","secretgame.exe"]}`,
		"unknown key":       `{"SecretGame.exe":true}`,
		"lowercase key":     `{"secretgame":true}`,
		"updated_at value":  `{"updated_at":"SecretGame.exe"}`,
		"unquoted entry":    `{"blocked_executables":[SecretGame.exe]}`,
		"wrong entry type":  `{"blocked_executables":"SecretGame.exe"}`,
		"truncated":         `{"blocked_executables":["SecretGame.exe"`,
		"quiet hours value": `{"quiet_hours":[{"start":"SecretGame","end":"07:00"}]}`,
	}
	for name, raw := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := ParsePolicy([]byte(raw))
			if err == nil {
				t.Fatal("expected a validation error")
			}
			if strings.Contains(strings.ToLower(err.Error()), "secretgame") {
				t.Fatalf("error echoes the offending value: %v", err)
			}
		})
	}
	_, err := ParsePolicy([]byte(`{"blocked_executables":["obs64.exe","SecretGame.exe"]}`))
	if err == nil || !strings.Contains(err.Error(), "blocked_executables[1]") {
		t.Fatalf("error should name the index, got %v", err)
	}
	if _, err := NormalizeExecutableName(`C:\Games\SecretGame.exe`); err == nil || strings.Contains(strings.ToLower(err.Error()), "secretgame") {
		t.Fatalf("NormalizeExecutableName must not echo its input: %v", err)
	}
}

func TestFileErrorsAndSanitizeErrorOmitPaths(t *testing.T) {
	dir := t.TempDir()
	// A directory where policy.json should be makes the read fail with an OS path error.
	if err := os.Mkdir(filepath.Join(dir, PolicyFile), 0o700); err != nil {
		t.Fatal(err)
	}
	_, exists, err := ReadPolicy(dir)
	if !exists || err == nil {
		t.Fatalf("expected an unreadable policy.json, got exists=%v err=%v", exists, err)
	}
	if strings.Contains(err.Error(), dir) || !strings.Contains(err.Error(), PolicyFile) {
		t.Fatalf("file error must name only the base file: %v", err)
	}

	cases := map[string]string{
		`open C:\Users\alice\fabric\policy.json: Access is denied.`: "alice",
		`read /home/alice/fabric/pause: is a directory`:             "alice",
		`open \\fileserver\alice\status.json: denied`:               "alice",
		`stat d:/Users/alice/x: missing`:                            "alice",
	}
	for raw, secret := range cases {
		if got := SanitizeError(raw); strings.Contains(got, secret) || !strings.Contains(got, "[path]") {
			t.Fatalf("SanitizeError(%q) = %q", raw, got)
		}
	}
	for _, keep := range []string{"blocked_executables[0]: duplicates an earlier entry", "checkpoint 2911/50000", "health probe HTTP 503"} {
		if got := SanitizeError(keep); got != keep {
			t.Fatalf("SanitizeError altered non-path text: %q -> %q", keep, got)
		}
	}
}

func TestUTF8BOMTolerated(t *testing.T) {
	dir := t.TempDir()
	bom := "\xef\xbb\xbf"
	if err := os.WriteFile(filepath.Join(dir, PolicyFile), []byte(bom+`{"version":1,"idle_only":true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	pol, exists, err := ReadPolicy(dir)
	if err != nil || !exists || !pol.EffectiveIdleOnly() {
		t.Fatalf("BOM-prefixed policy.json rejected: %+v %v", pol, err)
	}
	if err := os.WriteFile(filepath.Join(dir, PauseFile), []byte(bom+`{"reason":"lunch","checkpoint_running":false}`), 0o600); err != nil {
		t.Fatal(err)
	}
	m, paused, err := ReadPause(dir)
	if err != nil || !paused || m.Reason != "lunch" || m.CheckpointRunning {
		t.Fatalf("BOM-prefixed pause rejected: %+v %v", m, err)
	}
	now := time.Now().UTC()
	status := `{"schema_version":1,"worker_pid":` + strconv.Itoa(os.Getpid()) + `,"connectivity":"CONNECTED","admission_state":"READY","updated_at":"` + now.Format(time.RFC3339Nano) + `"}`
	if err := os.WriteFile(filepath.Join(dir, StatusFile), []byte(bom+status), 0o600); err != nil {
		t.Fatal(err)
	}
	view, err := ReadStatus(dir, now)
	if err != nil || !view.Live || view.AdmissionState != StateReady {
		t.Fatalf("BOM-prefixed status.json rejected: %+v %v", view, err)
	}
}

func TestFutureDatedStatusIsStale(t *testing.T) {
	dir := t.TempDir()
	now := time.Now().UTC()
	if err := WriteStatus(dir, StatusSnapshot{
		WorkerPID:      os.Getpid(),
		Connectivity:   ConnConnected,
		AdmissionState: StateReady,
		UpdatedAt:      now.Add(time.Hour).Format(time.RFC3339Nano),
	}); err != nil {
		t.Fatal(err)
	}
	view, err := ReadStatus(dir, now)
	if err != nil || view.Live || !view.Stale || view.AdmissionState != StateOffline {
		t.Fatalf("future-dated status must be stale OFFLINE, got %+v err=%v", view, err)
	}
	// Small clock skew within the freshness window is still live.
	if err := WriteStatus(dir, StatusSnapshot{
		WorkerPID:      os.Getpid(),
		Connectivity:   ConnConnected,
		AdmissionState: StateReady,
		UpdatedAt:      now.Add(2 * time.Second).Format(time.RFC3339Nano),
	}); err != nil {
		t.Fatal(err)
	}
	if view, err := ReadStatus(dir, now); err != nil || !view.Live {
		t.Fatalf("2s skew should stay live, got %+v err=%v", view, err)
	}
}

// A running Worker that has not yet halted must never be reported as a
// confirmed emergency stop.
func TestEmergencyStopConfirmationIsTruthful(t *testing.T) {
	now := time.Now().UTC()
	job := &ActiveJobSummary{JobID: "J1", AttemptID: "A1", CommandID: "batch"}
	write := func(t *testing.T, dir string, pid int, state string, active *ActiveJobSummary, updated time.Time) {
		t.Helper()
		if err := WriteStatus(dir, StatusSnapshot{
			WorkerPID:      pid,
			Connectivity:   ConnConnected,
			AdmissionState: state,
			ActiveJob:      active,
			UpdatedAt:      updated.Format(time.RFC3339Nano),
		}); err != nil {
			t.Fatal(err)
		}
	}
	stop := func(t *testing.T, dir string) {
		t.Helper()
		if _, err := TriggerEmergencyStop(context.Background(), dir, nil); err != nil {
			t.Fatal(err)
		}
	}
	cases := []struct {
		name      string
		setup     func(t *testing.T, dir string)
		wantState string
	}{
		{"live busy worker after fresh marker", func(t *testing.T, dir string) {
			write(t, dir, os.Getpid(), StateBusy, job, now)
			stop(t, dir)
		}, StateStoppingEmergency},
		{"worker reports stopping with no job", func(t *testing.T, dir string) {
			write(t, dir, os.Getpid(), StateStoppingEmergency, nil, now)
			stop(t, dir)
		}, StateStoppingEmergency},
		{"stopped snapshot still holding a job", func(t *testing.T, dir string) {
			write(t, dir, os.Getpid(), StateStoppedEmergency, job, now)
			stop(t, dir)
		}, StateStoppingEmergency},
		{"stale snapshot from live pid (hung worker)", func(t *testing.T, dir string) {
			write(t, dir, os.Getpid(), StateBusy, job, now.Add(-time.Minute))
			stop(t, dir)
		}, StateStoppingEmergency},
		{"corrupt status with marker", func(t *testing.T, dir string) {
			if err := os.WriteFile(filepath.Join(dir, StatusFile), []byte("{corrupt"), 0o600); err != nil {
				t.Fatal(err)
			}
			stop(t, dir)
		}, StateStoppingEmergency},
		{"worker final snapshot", func(t *testing.T, dir string) {
			write(t, dir, os.Getpid(), StateStoppedEmergency, nil, now)
			stop(t, dir)
		}, StateStoppedEmergency},
		{"worker process exited", func(t *testing.T, dir string) {
			write(t, dir, 99999999, StateBusy, job, now)
			stop(t, dir)
		}, StateStoppedEmergency},
		{"no worker ever published", func(t *testing.T, dir string) {
			stop(t, dir)
		}, StateStoppedEmergency},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			tc.setup(t, dir)
			view, _ := ReadStatus(dir, now)
			if view.AdmissionState != tc.wantState {
				t.Fatalf("state=%s, want %s (%+v)", view.AdmissionState, tc.wantState, view)
			}
			if view.StopConfirmed != (tc.wantState == StateStoppedEmergency) {
				t.Fatalf("stop_confirmed=%v for state %s", view.StopConfirmed, view.AdmissionState)
			}
		})
	}
}

func TestWaitStopConfirmed(t *testing.T) {
	dir := t.TempDir()
	now := time.Now().UTC()
	if err := WriteStatus(dir, StatusSnapshot{WorkerPID: os.Getpid(), AdmissionState: StateBusy, UpdatedAt: now.Format(time.RFC3339Nano)}); err != nil {
		t.Fatal(err)
	}
	if _, err := TriggerEmergencyStop(context.Background(), dir, nil); err != nil {
		t.Fatal(err)
	}
	if view, ok := WaitStopConfirmed(context.Background(), dir, 150*time.Millisecond); ok || view.AdmissionState != StateStoppingEmergency {
		t.Fatalf("live worker must stay unconfirmed, got ok=%v %+v", ok, view)
	}
	go func() {
		time.Sleep(150 * time.Millisecond)
		_ = WriteStatus(dir, StatusSnapshot{WorkerPID: os.Getpid(), AdmissionState: StateStoppedEmergency, UpdatedAt: time.Now().UTC().Format(time.RFC3339Nano)})
	}()
	if view, ok := WaitStopConfirmed(context.Background(), dir, 3*time.Second); !ok || view.AdmissionState != StateStoppedEmergency {
		t.Fatalf("worker confirmation not observed, got ok=%v %+v", ok, view)
	}
}
