package execution

import (
	"testing"
)

func TestContainerProfileRevisionDeterminismAndValidation(t *testing.T) {
	digest := "sha256:8bee1901f1e530bfb4a7850aa7a479d17ae3a18beb6e09064ed54cfd245b7191"
	p1, err := DefaultGoTestProfile("golang@"+digest, digest)
	if err != nil {
		t.Fatal(err)
	}
	rev1, err := p1.Revision()
	if err != nil || len(rev1) != 64 {
		t.Fatalf("unexpected revision: %q err=%v", rev1, err)
	}

	p2, err := DefaultGoTestProfile("golang@"+digest, digest)
	if err != nil {
		t.Fatal(err)
	}
	rev2, err := p2.Revision()
	if err != nil || rev1 != rev2 {
		t.Fatalf("revision not deterministic: %s != %s", rev1, rev2)
	}

	// Changing any limit or image digest MUST produce a different revision.
	p2.MaxMemoryMiB = 2048
	rev3, err := p2.Revision()
	if err != nil || rev3 == rev1 {
		t.Fatalf("changing memory limit did not change revision: %s", rev3)
	}

	// Reject insecure overrides.
	bad := p1
	bad.NetworkMode = "bridge"
	if err := bad.Validate(); err == nil {
		t.Fatal("expected bridge network to be rejected")
	}
	bad = p1
	bad.User = "0:0"
	if err := bad.Validate(); err == nil {
		t.Fatal("expected root user to be rejected")
	}
	bad = p1
	bad.ReadOnlyRoot = false
	if err := bad.Validate(); err == nil {
		t.Fatal("expected writable rootfs to be rejected")
	}
	bad = p1
	bad.ImageRef = "golang:1.24-alpine"
	if err := bad.Validate(); err == nil {
		t.Fatal("expected unpinned image tag to be rejected")
	}
}

func TestDefaultGoTestProfileForArchDeterminism(t *testing.T) {
	digest := "sha256:8bee1901f1e530bfb4a7850aa7a479d17ae3a18beb6e09064ed54cfd245b7191"
	amd, err := DefaultGoTestProfileForArch("golang@"+digest, digest, "amd64")
	if err != nil {
		t.Fatalf("amd64 profile failed: %v", err)
	}
	arm, err := DefaultGoTestProfileForArch("golang@"+digest, digest, "ARM64")
	if err != nil {
		t.Fatalf("arm64 profile failed: %v", err)
	}
	if amd.TargetArch != "AMD64" || amd.PlatformString() != "linux/amd64" {
		t.Fatalf("unexpected amd64 target: %+v", amd)
	}
	if arm.TargetArch != "ARM64" || arm.PlatformString() != "linux/arm64" {
		t.Fatalf("unexpected arm64 target: %+v", arm)
	}
	amdRev, err := amd.Revision()
	if err != nil {
		t.Fatal(err)
	}
	armRev, err := arm.Revision()
	if err != nil {
		t.Fatal(err)
	}
	if amdRev == armRev {
		t.Fatalf("AMD64 and ARM64 profiles must have distinct revisions: %s", amdRev)
	}
	arm2, err := DefaultGoTestProfileForArch("golang@"+digest, digest, "arm64")
	if err != nil {
		t.Fatal(err)
	}
	armRev2, err := arm2.Revision()
	if err != nil || armRev2 != armRev {
		t.Fatalf("arm64 revision not deterministic: %s != %s err=%v", armRev2, armRev, err)
	}
	if _, err := DefaultGoTestProfileForArch("golang@"+digest, digest, "RISCV64"); err == nil {
		t.Fatal("expected unsupported arch to be rejected")
	}
}
