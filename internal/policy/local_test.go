package policy

import (
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/telemetry"
)

func TestQuietHoursDaytimeAndOvernight(t *testing.T) {
	night, err := ParseQuietWindow("22:00", "07:00")
	if err != nil {
		t.Fatal(err)
	}
	day, err := ParseQuietWindow("09:30", "17:00")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ParseQuietWindow("12:00", "12:00"); err == nil {
		t.Fatal("expected equal start/end rejected")
	}
	if _, err := ParseQuietWindow("24:00", "07:00"); err == nil {
		t.Fatal("expected invalid hour rejected")
	}
	at := func(h, m int) time.Time {
		return time.Date(2026, 12, 30, h, m, 0, 0, time.Local)
	}
	cases := []struct {
		h, m int
		want bool
	}{
		{21, 59, false},
		{22, 0, true},
		{23, 45, true},
		{0, 0, true},
		{6, 59, true},
		{7, 0, false},
		{9, 29, false},
		{9, 30, true},
		{16, 59, true},
		{17, 0, false},
	}
	windows := []QuietWindow{night, day}
	for _, tc := range cases {
		if got := InQuietHours(at(tc.h, tc.m), windows); got != tc.want {
			t.Fatalf("%02d:%02d: got %v want %v", tc.h, tc.m, got, tc.want)
		}
	}
}

func TestMatchBlockedExecutable(t *testing.T) {
	blocked := []string{"cyberpunk2077.exe", "obs64.exe"}
	if !MatchBlockedExecutable("OBS64.EXE", blocked) {
		t.Fatal("expected case-insensitive basename match")
	}
	if MatchBlockedExecutable(`C:\Games\cyberpunk2077.exe`, blocked) {
		t.Fatal("path must not match directly")
	}
	if MatchBlockedExecutable("notepad.exe", blocked) {
		t.Fatal("unexpected match")
	}
	if MatchBlockedExecutable("", blocked) {
		t.Fatal("empty exe matched")
	}
}

func TestIdleGateSetPolicyHotReload(t *testing.T) {
	g := &IdleGate{Threshold: 10 * time.Second}
	start := time.Hour
	g.Observe(start, telemetry.Activity{Idle: 5 * time.Second, Valid: true})
	if g.Allowed(start) {
		t.Fatal("expected blocked before 10s threshold")
	}
	g.SetPolicy(2*time.Second, 0)
	th, cd := g.Config()
	if th != 2*time.Second || cd != 0 {
		t.Fatalf("unexpected config: th=%v cd=%v", th, cd)
	}
	for i := 0; i <= 20; i++ {
		at := start + time.Duration(i)*100*time.Millisecond
		g.Observe(at, telemetry.Activity{Idle: 5*time.Second + time.Duration(i)*100*time.Millisecond, Valid: true})
	}
	if !g.Allowed(start + 2*time.Second) {
		t.Fatal("expected allowed after hot-reload to 2s threshold and 0s cooldown")
	}
}
