package policy

import (
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/telemetry"
)

func TestIdleGateThresholdGapAndFlapping(t *testing.T) {
	g := &IdleGate{Threshold: 3 * time.Second}
	start := time.Hour
	for i := 0; i <= 30; i++ {
		now := start + time.Duration(i)*100*time.Millisecond
		g.Observe(now, telemetry.Activity{Idle: time.Duration(i) * 100 * time.Millisecond, Valid: true})
		if g.Allowed(now) != (i == 30) {
			t.Fatalf("threshold at %d", i)
		}
	}
	now := start + 3100*time.Millisecond
	g.Observe(now, telemetry.Activity{Valid: true})
	if g.Allowed(now) {
		t.Fatal("input did not block")
	}
	g.Observe(now+100*time.Millisecond, telemetry.Activity{})
	if g.Allowed(now + 100*time.Millisecond) {
		t.Fatal("invalid sample admitted")
	}
	g.Observe(now+200*time.Millisecond, telemetry.Activity{Idle: time.Hour, Valid: true})
	if g.Allowed(now + 200*time.Millisecond) {
		t.Fatal("unknown recovery admitted early")
	}
	for i := 3; i <= 32; i++ {
		at := now + time.Duration(i)*100*time.Millisecond
		g.Observe(at, telemetry.Activity{Idle: time.Hour, Valid: true})
		if g.Allowed(at) != (i == 32) {
			t.Fatalf("recovery threshold at %d", i)
		}
	}
	if g.Allowed(now + 4*time.Second) {
		t.Fatal("stale sample admitted")
	}
	g.Observe(now+4*time.Second, telemetry.Activity{Idle: time.Hour, Valid: true})
	if g.Allowed(now + 4*time.Second) {
		t.Fatal("resume gap admitted")
	}
}
