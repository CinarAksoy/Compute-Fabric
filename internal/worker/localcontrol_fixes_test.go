package worker

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/apps/tray"
	"github.com/CinarAksoy/Compute-Fabric/internal/execution"
	"github.com/CinarAksoy/Compute-Fabric/internal/localcontrol"
	"github.com/CinarAksoy/Compute-Fabric/internal/policy"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
)

var fixedAfternoon = time.Date(2026, 12, 30, 14, 0, 0, 0, time.Local)

// newIdleOnlyWorker mirrors worker start with FABRIC_IDLE_ONLY=true and
// FABRIC_IDLE_THRESHOLD=7m and no policy.json.
func newIdleOnlyWorker(t *testing.T) *Worker {
	t.Helper()
	return &Worker{
		Runner:               execution.Runner{State: t.TempDir()},
		Idle:                 &policy.IdleGate{Threshold: 7 * time.Minute},
		DefaultIdleOnly:      true,
		DefaultIdleThreshold: 7 * time.Minute,
		DefaultCooldown:      policy.ActivityCooldown,
		Expires:              fixedAfternoon.Add(24 * time.Hour),
		Now:                  func() time.Time { return fixedAfternoon },
	}
}

// C1: creating policy.json through any owner control must not switch off the
// Worker's startup idle-only protection.
func TestPolicyEditsKeepStartupIdleOnly(t *testing.T) {
	quiet := []localcontrol.QuietHourWindow{{Start: "22:00", End: "07:00"}}
	cases := []struct {
		name          string
		write         func(t *testing.T, dir string)
		wantQuiet     int
		wantThreshold int
	}{
		{"tray quiet hours toggle", func(t *testing.T, dir string) {
			if res := tray.Dispatch(context.Background(), tray.IDToggleQuietNight, dir, tray.ActionOptions{}); res.IsError {
				t.Fatalf("tray action failed: %+v", res)
			}
		}, 1, 420},
		{"tray idle threshold preset", func(t *testing.T, dir string) {
			if res := tray.Dispatch(context.Background(), tray.IDIdle10m, dir, tray.ActionOptions{}); res.IsError {
				t.Fatalf("tray action failed: %+v", res)
			}
		}, 0, 600},
		{"tray edit policy.json", func(t *testing.T, dir string) {
			if res := tray.Dispatch(context.Background(), tray.IDEditPolicy, dir, tray.ActionOptions{}); res.IsError || res.EditFile == "" {
				t.Fatalf("tray action failed: %+v", res)
			}
		}, 0, 420},
		{"cli policy set --quiet-hours read-modify-write", func(t *testing.T, dir string) {
			pol, err := localcontrol.LoadOrSeedPolicy(dir)
			if err != nil {
				t.Fatal(err)
			}
			pol.QuietHours = quiet
			if err := localcontrol.WritePolicy(dir, pol); err != nil {
				t.Fatal(err)
			}
		}, 1, 420},
		{"dashboard save with idle-only inherited", func(t *testing.T, dir string) {
			pol, err := localcontrol.ParsePolicy([]byte(`{"version":1,"quiet_hours":[{"start":"22:00","end":"07:00"}],"blocked_executables":[]}`))
			if err != nil {
				t.Fatal(err)
			}
			if err := localcontrol.WritePolicy(dir, pol); err != nil {
				t.Fatal(err)
			}
		}, 1, 420},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := newIdleOnlyWorker(t)
			w.evaluateLocalControl()
			if !w.idleOnlyActive() {
				t.Fatal("startup idle-only not active")
			}
			tc.write(t, w.Runner.State)
			raw, err := os.ReadFile(filepath.Join(w.Runner.State, localcontrol.PolicyFile))
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(string(raw), `"idle_only"`) {
				t.Fatalf("writer stored idle_only without an explicit owner choice: %s", raw)
			}
			w.evaluateLocalControl()
			snap := w.buildStatusSnapshot(context.Background(), false)
			eff := snap.EffectivePolicy
			// Prove the reload happened before trusting idle_only.
			if eff.Source != localcontrol.PolicySourceFile || eff.QuietHoursCount != tc.wantQuiet || eff.IdleThresholdSeconds != tc.wantThreshold {
				t.Fatalf("policy.json not reloaded as expected: %+v", eff)
			}
			if !eff.IdleOnly || !w.idleOnlyActive() || w.currentIdle() == nil {
				t.Fatalf("idle-only dropped after reload: %+v", eff)
			}
		})
	}

	t.Run("explicit tray opt-out", func(t *testing.T) {
		w := newIdleOnlyWorker(t)
		w.evaluateLocalControl()
		if res := tray.Dispatch(context.Background(), tray.IDIdleOnlyOff, w.Runner.State, tray.ActionOptions{}); res.IsError {
			t.Fatalf("tray action failed: %+v", res)
		}
		w.evaluateLocalControl()
		if eff := w.buildStatusSnapshot(context.Background(), false).EffectivePolicy; eff.IdleOnly || w.idleOnlyActive() {
			t.Fatalf("explicit idle_only=false ignored: %+v", eff)
		}
	})
}

// M1: an invalid policy.json never puts executable names or local paths into
// status.json.
func TestInvalidPolicyNeverLeaksIntoStatus(t *testing.T) {
	cases := map[string]string{
		"mixed-case entry": `{"version":1,"blocked_executables":["SecretGame.exe"]}`,
		"path entry":       `{"version":1,"blocked_executables":["C:\\Users\\owner\\Games\\SecretGame.exe"]}`,
		"duplicate entry":  `{"version":1,"blocked_executables":["secretgame.exe","secretgame.exe"]}`,
		"name as key":      `{"version":1,"SecretGame.exe":true}`,
		"name as value":    `{"version":1,"updated_at":"SecretGame.exe"}`,
		"unreadable file":  "",
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, localcontrol.PolicyFile)
			var err error
			if body == "" {
				err = os.Mkdir(path, 0o700)
			} else {
				err = os.WriteFile(path, []byte(body), 0o600)
			}
			if err != nil {
				t.Fatal(err)
			}
			w := &Worker{Runner: execution.Runner{State: dir}, Expires: time.Now().Add(time.Hour)}
			w.evaluateLocalControl()
			w.publishStatus(context.Background(), false)
			raw, err := os.ReadFile(filepath.Join(dir, localcontrol.StatusFile))
			if err != nil {
				t.Fatal(err)
			}
			text := string(raw)
			if !strings.Contains(text, localcontrol.StatePolicyError) || !strings.Contains(text, `"last_error":"`) {
				t.Fatalf("expected POLICY_ERROR with a last_error, got %s", raw)
			}
			if strings.Contains(strings.ToLower(text), "secretgame") {
				t.Fatalf("status.json leaked an executable name: %s", raw)
			}
			if strings.Contains(text, dir) || strings.Contains(text, strings.ReplaceAll(dir, `\`, `\\`)) {
				t.Fatalf("status.json leaked the state directory path: %s", raw)
			}
		})
	}
}

// M2: while the Worker is still running after a stop marker, its snapshots
// say STOPPING_EMERGENCY; only the final snapshot confirms the stop.
func TestStatusSnapshotConfirmsStopOnlyOnExit(t *testing.T) {
	dir := t.TempDir()
	w := &Worker{Runner: execution.Runner{State: dir}, Expires: time.Now().Add(time.Hour)}
	w.initLocalControl()
	w.setActiveJob("J1", "A1", "batch", "")
	if _, err := localcontrol.TriggerEmergencyStop(context.Background(), dir, nil); err != nil {
		t.Fatal(err)
	}
	check := func(snap localcontrol.StatusSnapshot, wantState string, wantConfirmed bool) {
		t.Helper()
		if snap.AdmissionState != wantState {
			t.Fatalf("snapshot state=%s, want %s", snap.AdmissionState, wantState)
		}
		if err := localcontrol.WriteStatus(dir, snap); err != nil {
			t.Fatal(err)
		}
		view, err := localcontrol.ReadStatus(dir, time.Now().UTC())
		if err != nil || view.StopConfirmed != wantConfirmed {
			t.Fatalf("reader stop_confirmed=%v (state %s), want %v; err=%v", view.StopConfirmed, view.AdmissionState, wantConfirmed, err)
		}
	}
	running := w.buildStatusSnapshot(context.Background(), false)
	if running.ActiveJob == nil {
		t.Fatal("active job missing while stopping")
	}
	check(running, localcontrol.StateStoppingEmergency, false)
	w.clearActiveJob()
	check(w.buildStatusSnapshot(context.Background(), false), localcontrol.StateStoppingEmergency, false)
	final := w.buildStatusSnapshot(context.Background(), true)
	if final.ActiveJob != nil || len(final.ActiveServices) != 0 {
		t.Fatalf("final snapshot must carry no work: %+v", final)
	}
	check(final, localcontrol.StateStoppedEmergency, true)
}

// M3: enabling idle_only in policy.json at runtime reaches the service
// supervisor through the Worker, so ALWAYS_ON services follow the startup rule.
func TestWorkerPolicyIdleOnlyReachesServiceSupervisor(t *testing.T) {
	f := newServiceFixture(t)
	w := &Worker{Runner: execution.Runner{State: f.dir}, Services: f.sup, Expires: time.Now().Add(time.Hour)}
	w.attachServices()
	w.evaluateLocalControl()
	if f.sup.RefreshCapabilities(context.Background()) == nil {
		t.Fatal("ALWAYS_ON services should be advertised without idle-only")
	}
	if err := os.WriteFile(filepath.Join(f.dir, localcontrol.PolicyFile), []byte(`{"version":1,"idle_only":true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	w.evaluateLocalControl()
	if !w.idleOnlyActive() {
		t.Fatal("policy.json idle_only not applied")
	}
	if f.sup.Capabilities() != nil || f.sup.RefreshCapabilities(context.Background()) != nil {
		t.Fatal("idle-only Worker still advertises ALWAYS_ON service capability")
	}
	f.sup.Step(context.Background())
	if f.rt.startCalls != 0 || f.rt.count() != 0 {
		t.Fatalf("idle-only Worker launched an always-on service (starts=%d running=%d)", f.rt.startCalls, f.rt.count())
	}
	if err := os.Remove(filepath.Join(f.dir, localcontrol.PolicyFile)); err != nil {
		t.Fatal(err)
	}
	w.evaluateLocalControl()
	if w.idleOnlyActive() || f.sup.RefreshCapabilities(context.Background()) == nil {
		t.Fatal("removing policy.json must restore the startup service policy")
	}
}

// M3: a running always-on service stops once idle-only turns on at runtime,
// whether or not the Controller is reachable, and is never relaunched.
func TestRuntimeIdleOnlyStopsAlwaysOnServices(t *testing.T) {
	cases := []struct {
		name    string
		policy  string
		restart pb.ServiceRestartPolicy
		offline bool
		stops   bool
	}{
		{"ALWAYS_ON policy, controller reachable", execution.ServicePolicyAlwaysOn, pb.ServiceRestartPolicy_SERVICE_RESTART_POLICY_ON_FAILURE, false, true},
		{"ALWAYS_ON policy, controller offline", execution.ServicePolicyAlwaysOn, pb.ServiceRestartPolicy_SERVICE_RESTART_POLICY_ON_FAILURE, true, true},
		{"always-restart service, controller reachable", execution.ServicePolicyOnDemand, pb.ServiceRestartPolicy_SERVICE_RESTART_POLICY_ALWAYS, false, true},
		{"always-restart service, controller offline", execution.ServicePolicyOnDemand, pb.ServiceRestartPolicy_SERVICE_RESTART_POLICY_ALWAYS, true, true},
		{"on-demand on-failure service keeps running", execution.ServicePolicyOnDemand, pb.ServiceRestartPolicy_SERVICE_RESTART_POLICY_ON_FAILURE, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newServiceFixture(t)
			f.sup.Policy = tc.policy
			f.rpc.desired[0].RestartPolicy = tc.restart
			var idleOnly atomic.Bool
			f.sup.IdleOnlyFn = idleOnly.Load
			f.launch(t)

			idleOnly.Store(true)
			f.rpc.mu.Lock()
			f.rpc.offline = tc.offline
			f.rpc.mu.Unlock()
			for i := 0; i < 3; i++ {
				f.sup.Step(context.Background())
			}
			if tc.stops {
				if f.rt.count() != 0 {
					t.Fatalf("service still running after idle-only enabled (%d containers)", f.rt.count())
				}
				if f.rt.startCalls != 1 {
					t.Fatalf("service relaunched under idle-only (starts=%d)", f.rt.startCalls)
				}
				return
			}
			if f.rt.count() != 1 {
				t.Fatalf("idle-only must not stop an on-demand on-failure service (%d containers)", f.rt.count())
			}
		})
	}
}
