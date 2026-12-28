package telemetry

import (
	"testing"
	"time"

	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
)

func TestGPUInventoryStaleAndMissing(t *testing.T) {
	var clock time.Duration
	devices := []*pb.GpuDevice{{Id: "fixture"}}
	g := NewGPUInventory(func() time.Duration { return clock }, func() []*pb.GpuDevice { return devices })
	if g.sample() != true || len(g.Snapshot().Devices) != 1 {
		t.Fatal("sample missing")
	}
	clock += gpuLocalFreshness
	if len(g.Snapshot().Devices) != 0 {
		t.Fatal("stale sample admitted")
	}
	devices = nil
	if !g.sample() || len(g.Snapshot().Devices) != 0 {
		t.Fatal("missing driver retained capacity")
	}
}

func TestLocalNVIDIAProbe(t *testing.T) {
	devices := ProbeNVIDIA()
	t.Logf("actual local NVIDIA runtime-compatible devices discovered: %d", len(devices))
}

func TestLocalActivityProbe(t *testing.T) {
	sample := SampleActivity()
	t.Logf("actual local activity adapter valid=%v elapsed_idle=%v", sample.Valid, sample.Idle)
}
