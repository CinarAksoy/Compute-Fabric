package worker

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/execution"
	"github.com/CinarAksoy/Compute-Fabric/internal/localcontrol"
	"github.com/CinarAksoy/Compute-Fabric/internal/telemetry"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type recordingRPC struct {
	fakeRPC
	mu         sync.Mutex
	heartbeats []*pb.HeartbeatRequest
	hbErr      error
	claimErr   error
}

func (r *recordingRPC) Heartbeat(_ context.Context, req *pb.HeartbeatRequest, _ ...grpc.CallOption) (*pb.HeartbeatResponse, error) {
	r.mu.Lock()
	r.heartbeats = append(r.heartbeats, proto.CloneOf(req))
	err := r.hbErr
	r.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return &pb.HeartbeatResponse{}, nil
}

func (r *recordingRPC) ClaimWork(_ context.Context, _ *pb.ClaimWorkRequest, _ ...grpc.CallOption) (*pb.ClaimWorkResponse, error) {
	r.mu.Lock()
	err := r.claimErr
	r.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return &pb.ClaimWorkResponse{}, nil
}

func (r *recordingRPC) latestAvailability() (pb.Availability, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.heartbeats) == 0 {
		return pb.Availability_AVAILABILITY_UNSPECIFIED, false
	}
	return r.heartbeats[len(r.heartbeats)-1].Availability, true
}

func (r *recordingRPC) anyHeartbeatContains(needle string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	low := strings.ToLower(needle)
	for _, hb := range r.heartbeats {
		if strings.Contains(strings.ToLower(hb.String()), low) {
			return true
		}
	}
	return false
}

func waitLocalCond(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestLocalPausePolicyHotReloadAndPrivacy(t *testing.T) {
	rpc := &recordingRPC{}
	rpc.accept = func(int) (*pb.AcceptAttemptResponse, error) {
		return &pb.AcceptAttemptResponse{Grant: grant(28000)}, nil
	}
	w := testWorker(t, &rpc.fakeRPC)
	w.Client = rpc

	var mu sync.Mutex
	currentFG := "explorer.exe"
	currentNow := time.Date(2026, 12, 30, 14, 0, 0, 0, time.Local)
	w.Expires = currentNow.Add(24 * time.Hour)
	w.ForegroundProbe = func() (string, bool) {
		mu.Lock()
		defer mu.Unlock()
		return currentFG, true
	}
	w.ActivityProbe = func() telemetry.Activity {
		return telemetry.Activity{Idle: 10 * time.Minute, Valid: true}
	}
	w.Now = func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return currentNow
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	waited := false
	defer func() {
		cancel()
		if !waited {
			<-done
		}
	}()

	getNow := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return currentNow
	}

	// Wait until Worker is READY and published in status.json.
	waitLocalCond(t, 4*time.Second, "initial READY status", func() bool {
		v, err := localcontrol.ReadStatus(w.Runner.State, getNow())
		return err == nil && v.Live && v.AdmissionState == localcontrol.StateReady && v.Connectivity == localcontrol.ConnConnected
	})

	// 1. Local pause marker blocks admission in < 500ms without Controller interaction.
	pauseAt := time.Now()
	if err := localcontrol.SetPaused(w.Runner.State, "owner-break", true); err != nil {
		t.Fatal(err)
	}
	waitLocalCond(t, 500*time.Millisecond, "PAUSED_LOCAL admission block", func() bool {
		v, err := localcontrol.ReadStatus(w.Runner.State, getNow())
		return err == nil && v.AdmissionState == localcontrol.StatePausedLocal && !w.announcedReady.Load()
	})
	t.Logf("local pause reaction: %v", time.Since(pauseAt))
	waitLocalCond(t, 2*time.Second, "AVAILABILITY_BLOCKED heartbeat on pause", func() bool {
		a, ok := rpc.latestAvailability()
		return ok && a == pb.Availability_AVAILABILITY_BLOCKED
	})

	// Resume clears block.
	if err := localcontrol.ClearPaused(w.Runner.State); err != nil {
		t.Fatal(err)
	}
	waitLocalCond(t, 1500*time.Millisecond, "READY after resume", func() bool {
		v, err := localcontrol.ReadStatus(w.Runner.State, getNow())
		return err == nil && v.AdmissionState == localcontrol.StateReady
	})

	// 2. Policy hot-reload: blocked foreground executable (privacy check: never sent to Controller or status.json).
	secretGame := "secretgame99.exe"
	cd, th, idleOff := 0, 60, false
	pol := localcontrol.LocalPolicy{
		Version:              1,
		IdleOnly:             &idleOff,
		IdleThresholdSeconds: &th,
		CooldownSeconds:      &cd,
		QuietHours:           []localcontrol.QuietHourWindow{{Start: "22:00", End: "07:00"}},
		BlockedExecutables:   []string{secretGame},
	}
	if err := localcontrol.WritePolicy(w.Runner.State, pol); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	currentFG = secretGame
	mu.Unlock()
	waitLocalCond(t, 500*time.Millisecond, "BLOCKED_APP state", func() bool {
		v, err := localcontrol.ReadStatus(w.Runner.State, getNow())
		return err == nil && v.AdmissionState == localcontrol.StateBlockedApp
	})
	waitLocalCond(t, 2*time.Second, "AVAILABILITY_BLOCKED heartbeat on app guard", func() bool {
		a, ok := rpc.latestAvailability()
		return ok && a == pb.Availability_AVAILABILITY_BLOCKED
	})
	rawStatus, _ := os.ReadFile(filepath.Join(w.Runner.State, localcontrol.StatusFile))
	if strings.Contains(strings.ToLower(string(rawStatus)), secretGame) {
		t.Fatalf("status.json leaked blocked executable name: %s", rawStatus)
	}
	if rpc.anyHeartbeatContains(secretGame) {
		t.Fatalf("Controller heartbeat leaked foreground executable name %q", secretGame)
	}

	// Switch foreground away -> recovers to READY.
	mu.Lock()
	currentFG = "explorer.exe"
	mu.Unlock()
	waitLocalCond(t, 500*time.Millisecond, "READY after app unfocused", func() bool {
		v, err := localcontrol.ReadStatus(w.Runner.State, getNow())
		return err == nil && v.AdmissionState == localcontrol.StateReady
	})

	// 3. Quiet hours window blocks admission (advance clock by 3s to avoid synthetic staleness race).
	mu.Lock()
	currentNow = time.Date(2026, 12, 30, 23, 15, 0, 0, time.Local)
	mu.Unlock()
	waitLocalCond(t, 1500*time.Millisecond, "BLOCKED_QUIET_HOURS state", func() bool {
		v, err := localcontrol.ReadStatus(w.Runner.State, getNow())
		if err != nil {
			return false
		}
		// After clock jumps forward, wait until the Worker republishes with the new clock.
		return v.StatusSnapshot.AdmissionState == localcontrol.StateBlockedQuietHours && v.Live
	})
	mu.Lock()
	currentNow = currentNow.Add(time.Second)
	mu.Unlock()
	// Also test exiting quiet hours with a real-ish clock step that keeps freshness valid.
	pol.QuietHours = nil
	if err := localcontrol.WritePolicy(w.Runner.State, pol); err != nil {
		t.Fatal(err)
	}
	waitLocalCond(t, 1500*time.Millisecond, "READY after quiet hours cleared", func() bool {
		v, err := localcontrol.ReadStatus(w.Runner.State, getNow())
		return err == nil && v.Live && v.AdmissionState == localcontrol.StateReady
	})

	// 4. Malformed policy.json fails closed to POLICY_ERROR (never loosens admission).
	if err := os.WriteFile(filepath.Join(w.Runner.State, localcontrol.PolicyFile), []byte("{invalid-json"), 0600); err != nil {
		t.Fatal(err)
	}
	waitLocalCond(t, 500*time.Millisecond, "POLICY_ERROR fail-closed state", func() bool {
		v, err := localcontrol.ReadStatus(w.Runner.State, getNow())
		return err == nil && v.AdmissionState == localcontrol.StatePolicyError && v.PolicyError && !w.announcedReady.Load()
	})
	waitLocalCond(t, 2*time.Second, "AVAILABILITY_BLOCKED on policy error", func() bool {
		a, ok := rpc.latestAvailability()
		return ok && a == pb.Availability_AVAILABILITY_BLOCKED
	})

	// Removing policy.json restores startup policy.
	if err := os.Remove(filepath.Join(w.Runner.State, localcontrol.PolicyFile)); err != nil {
		t.Fatal(err)
	}
	waitLocalCond(t, 500*time.Millisecond, "READY after policy.json removed", func() bool {
		v, err := localcontrol.ReadStatus(w.Runner.State, getNow())
		return err == nil && v.AdmissionState == localcontrol.StateReady
	})

	// 5. Offline emergency stop while Controller RPCs are failing persists STOPPED_EMERGENCY.
	rpc.mu.Lock()
	rpc.hbErr = status.Error(codes.Unavailable, "controller offline")
	rpc.claimErr = status.Error(codes.Unavailable, "controller offline")
	rpc.mu.Unlock()

	if _, err := localcontrol.TriggerEmergencyStop(context.Background(), w.Runner.State, nil); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		waited = true
		if err != nil {
			t.Fatalf("Worker.Run returned error on stop: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Worker did not exit on offline emergency stop")
	}
	// The Worker runs in-process, so its PID stays alive: only the Worker's
	// own final snapshot can confirm the stop here.
	finalView, err := localcontrol.ReadStatus(w.Runner.State, getNow())
	if err != nil || !finalView.StopMarker || !finalView.StopConfirmed || finalView.AdmissionState != localcontrol.StateStoppedEmergency {
		t.Fatalf("expected confirmed STOPPED_EMERGENCY after offline stop, got %+v err=%v", finalView, err)
	}

	// Ensure status.json matches valid schema JSON and contains no unexpected secret keys.
	data, _ := os.ReadFile(filepath.Join(w.Runner.State, localcontrol.StatusFile))
	var parsed map[string]any
	if err := json.Unmarshal(data, &parsed); err != nil {
		t.Fatalf("invalid final status.json: %v", err)
	}
	if _, has := parsed["blocked_executables"]; has {
		t.Fatalf("status.json must not embed blocked_executables: %s", data)
	}
	_ = execution.Clock()
}

func TestLocalPauseInterruptFlagSemantics(t *testing.T) {
	w := &Worker{Runner: execution.Runner{State: t.TempDir()}}
	if err := localcontrol.SetPaused(w.Runner.State, "drain-only", false); err != nil {
		t.Fatal(err)
	}
	w.evaluateLocalControl()
	if !w.localPolicyBlocked() || w.localInterruptsRunning() {
		t.Fatal("checkpoint_running=false must block new admission without interrupting active work")
	}
	if err := localcontrol.SetPaused(w.Runner.State, "checkpoint-now", true); err != nil {
		t.Fatal(err)
	}
	w.evaluateLocalControl()
	if !w.localPolicyBlocked() || !w.localInterruptsRunning() {
		t.Fatal("checkpoint_running=true must both block admission and interrupt active work")
	}
}
