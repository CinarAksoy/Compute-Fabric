package execution

import (
	"testing"
	"time"
)

func TestServiceProfileValidationAndRevision(t *testing.T) {
	digest := "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	p1, err := DefaultServiceDemoProfile("compute-fabric/service-demo@"+digest, "", "ARM64")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	rev1, err := p1.Revision()
	if err != nil || len(rev1) != 64 {
		t.Fatalf("invalid revision: %q err=%v", rev1, err)
	}
	p2, err := DefaultServiceDemoProfile("compute-fabric/service-demo@"+digest, "", "ARM64")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	rev2, err := p2.Revision()
	if err != nil || rev1 != rev2 {
		t.Fatalf("revision not deterministic: %s != %s", rev1, rev2)
	}

	// Mutating security-relevant field changes revision.
	p2.MaxMemoryMiB = 256
	rev3, err := p2.Revision()
	if err != nil || rev3 == rev1 {
		t.Fatalf("expected revision to change when limits change")
	}

	// Reject non-loopback bindings (0.0.0.0, ::, wildcard).
	for _, host := range []string{"0.0.0.0", "::", "*", "", "192.168.1.5"} {
		bad := p1
		bad.BindHost = host
		if err := bad.Validate(); err == nil {
			t.Errorf("expected error for bind_host=%q", host)
		}
	}

	// Reject unpinned image / mismatched digest.
	for _, ref := range []string{"alpine:latest", "myrepo/service:v1", "", "other@sha256:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"} {
		bad := p1
		bad.ImageRef = ref
		if err := bad.Validate(); err == nil {
			t.Errorf("expected error for image_ref=%q", ref)
		}
	}

	// Reject weakened hardening flags or root user or Docker auto-restart.
	bad := p1
	bad.ReadOnlyRoot = false
	if bad.Validate() == nil {
		t.Error("expected error when ReadOnlyRoot=false")
	}
	bad = p1
	bad.DropAllCaps = false
	if bad.Validate() == nil {
		t.Error("expected error when DropAllCaps=false")
	}
	bad = p1
	bad.NoNewPrivileges = false
	if bad.Validate() == nil {
		t.Error("expected error when NoNewPrivileges=false")
	}
	bad = p1
	bad.RestartFlag = "always"
	if bad.Validate() == nil {
		t.Error("expected error when RestartFlag=always")
	}
	bad = p1
	bad.User = "0:0"
	if bad.Validate() == nil {
		t.Error("expected error for root user")
	}
	bad = p1
	bad.EnvAllowlist = []string{"FABRIC_SERVICE_TOKEN=leak"}
	if bad.Validate() == nil {
		t.Error("expected error when secret token in env_allowlist")
	}
	bad = p1
	bad.HealthPath = "/healthz/../etc/passwd"
	if bad.Validate() == nil {
		t.Error("expected error for traversal health_path")
	}
}

func TestRestartBackoff(t *testing.T) {
	wants := []time.Duration{
		1 * time.Second,
		2 * time.Second,
		4 * time.Second,
		8 * time.Second,
		16 * time.Second,
		32 * time.Second,
		60 * time.Second,
		60 * time.Second,
	}
	for i, want := range wants {
		got := RestartBackoff(i+1, time.Second, 60*time.Second)
		if got != want {
			t.Errorf("attempt %d: got %v, want %v", i+1, got, want)
		}
	}
}
