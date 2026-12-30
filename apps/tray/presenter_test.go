package tray

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/localcontrol"
)

func TestPresentStatesAndTooltipLimit(t *testing.T) {
	cases := []struct {
		name string
		view localcontrol.StatusView
		want IconKind
	}{
		{"ready connected", localcontrol.StatusView{Live: true, StatusSnapshot: localcontrol.StatusSnapshot{AdmissionState: localcontrol.StateReady, Connectivity: localcontrol.ConnConnected}}, IconGreen},
		{"ready with service", localcontrol.StatusView{Live: true, StatusSnapshot: localcontrol.StatusSnapshot{AdmissionState: localcontrol.StateReady, Connectivity: localcontrol.ConnConnected, ActiveServices: []localcontrol.ServiceSummary{{ServiceID: "SV1"}}}}, IconBlue},
		{"busy job", localcontrol.StatusView{Live: true, StatusSnapshot: localcontrol.StatusSnapshot{AdmissionState: localcontrol.StateBusy, Connectivity: localcontrol.ConnConnected, ActiveJob: &localcontrol.ActiveJobSummary{JobID: "J12", CommandID: "batch"}}}, IconBlue},
		{"disconnected", localcontrol.StatusView{Live: true, StatusSnapshot: localcontrol.StatusSnapshot{AdmissionState: localcontrol.StateReady, Connectivity: localcontrol.ConnDisconnected}}, IconAmber},
		{"paused local", localcontrol.StatusView{Live: true, Paused: true, StatusSnapshot: localcontrol.StatusSnapshot{AdmissionState: localcontrol.StatePausedLocal, Connectivity: localcontrol.ConnConnected}}, IconAmber},
		{"blocked app", localcontrol.StatusView{Live: true, StatusSnapshot: localcontrol.StatusSnapshot{AdmissionState: localcontrol.StateBlockedApp, Connectivity: localcontrol.ConnConnected}}, IconAmber},
		{"emergency stop", localcontrol.StatusView{StopMarker: true, StatusSnapshot: localcontrol.StatusSnapshot{AdmissionState: localcontrol.StateStoppedEmergency, Connectivity: localcontrol.ConnDisconnected}}, IconRed},
		{"emergency stop pending", localcontrol.StatusView{Live: true, StopMarker: true, StatusSnapshot: localcontrol.StatusSnapshot{AdmissionState: localcontrol.StateStoppingEmergency, Connectivity: localcontrol.ConnConnected}}, IconRed},
		{"policy error", localcontrol.StatusView{Live: true, StatusSnapshot: localcontrol.StatusSnapshot{AdmissionState: localcontrol.StatePolicyError, Connectivity: localcontrol.ConnConnected}}, IconRed},
		{"offline", localcontrol.StatusView{Live: false, StatusSnapshot: localcontrol.StatusSnapshot{AdmissionState: localcontrol.StateOffline, Connectivity: localcontrol.ConnDisconnected}}, IconGray},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			vm := Present(tc.view, localcontrol.LocalPolicy{}, false, nil, DefaultDashboardURL)
			if vm.Icon != tc.want {
				t.Fatalf("got icon %s want %s", vm.Icon, tc.want)
			}
			if len([]rune(vm.Tooltip)) > MaxTooltipLen {
				t.Fatalf("tooltip exceeds %d chars: %q", MaxTooltipLen, vm.Tooltip)
			}
			if len(vm.Menu) < 5 {
				t.Fatalf("menu unexpectedly short: %d", len(vm.Menu))
			}
		})
	}
}

func TestDispatchActionsAndCorruptPolicySafety(t *testing.T) {
	dir := t.TempDir()

	// Pause and resume.
	res := Dispatch(context.Background(), IDPauseWork, dir, ActionOptions{})
	if res.IsError || !localcontrol.IsPaused(dir) {
		t.Fatalf("pause failed: %+v", res)
	}
	res = Dispatch(context.Background(), IDResumeWork, dir, ActionOptions{})
	if res.IsError || localcontrol.IsPaused(dir) {
		t.Fatalf("resume failed: %+v", res)
	}

	// Idle-only on, preset, and quiet hours.
	res = Dispatch(context.Background(), IDIdleOnlyOn, dir, ActionOptions{})
	if res.IsError {
		t.Fatalf("toggle idle-only: %+v", res)
	}
	res = Dispatch(context.Background(), IDIdle10m, dir, ActionOptions{})
	if res.IsError {
		t.Fatalf("set idle 10m: %+v", res)
	}
	res = Dispatch(context.Background(), IDToggleQuietNight, dir, ActionOptions{})
	if res.IsError {
		t.Fatalf("toggle quiet night: %+v", res)
	}
	pol, exists, err := localcontrol.ReadPolicy(dir)
	if err != nil || !exists || !pol.EffectiveIdleOnly() || pol.EffectiveThresholdSeconds() != 600 || len(pol.QuietHours) != 1 {
		t.Fatalf("unexpected policy after actions: %+v exists=%v err=%v", pol, exists, err)
	}

	// Corrupt policy.json must refuse quick-toggle overwrite (fail closed).
	if err := os.WriteFile(filepath.Join(dir, localcontrol.PolicyFile), []byte("{bad"), 0600); err != nil {
		t.Fatal(err)
	}
	res = Dispatch(context.Background(), IDIdleOnlyOff, dir, ActionOptions{})
	if !res.IsError {
		t.Fatal("expected corrupt policy.json toggle to return error")
	}

	// Quit must NOT write emergency stop marker.
	quitRes := Dispatch(context.Background(), IDQuit, dir, ActionOptions{})
	if !quitRes.Quit || localcontrol.IsStopped(dir) {
		t.Fatalf("quit must exit cleanly without stopping Worker: %+v", quitRes)
	}

	// Emergency stop writes marker and invokes sweeper.
	swept := false
	stopRes := Dispatch(context.Background(), IDEmergencyStop, dir, ActionOptions{
		WaitStopped: 50 * time.Millisecond,
		Sweep: func(context.Context) ([]string, error) {
			swept = true
			return []string{"cid1"}, nil
		},
	})
	if stopRes.IsError || !swept || !localcontrol.IsStopped(dir) {
		t.Fatalf("emergency stop failed: %+v swept=%v", stopRes, swept)
	}
}

func TestValidateDashboardURL(t *testing.T) {
	if u, err := ValidateDashboardURL(""); err != nil || u != DefaultDashboardURL {
		t.Fatalf("default URL: %q %v", u, err)
	}
	if _, err := ValidateDashboardURL("http://127.0.0.1:18080"); err != nil {
		t.Fatalf("valid loopback rejected: %v", err)
	}
	for _, bad := range []string{"http://0.0.0.0:18080", "http://example.com", "javascript:alert(1)", "ftp://127.0.0.1"} {
		if _, err := ValidateDashboardURL(bad); err == nil {
			t.Fatalf("expected rejection for %q", bad)
		}
	}
}

func TestRenderIconBGRA(t *testing.T) {
	for _, kind := range []IconKind{IconGreen, IconBlue, IconAmber, IconRed, IconGray} {
		bgra, mask := RenderIconBGRA(kind, 32)
		if len(bgra) != 32*32*4 || len(mask) != 32*4 {
			t.Fatalf("%s: unexpected icon sizes bgra=%d mask=%d", kind, len(bgra), len(mask))
		}
		// Corner pixel must be transparent.
		if bgra[3] != 0 || mask[0]&0x80 == 0 {
			t.Fatalf("%s: expected transparent corner pixel", kind)
		}
	}
}
