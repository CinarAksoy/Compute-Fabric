package telemetry

import (
	"context"
	"sync"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"google.golang.org/protobuf/proto"
)

const gpuProbeInterval = time.Second
const gpuLocalFreshness = 3 * time.Second
const GPUProbeTimeout = 1500 * time.Millisecond
const GPUReserveMiB = 256

// GPUInventory isolates potentially slow vendor driver calls from the activity
// watcher, lease watchdog, and heartbeat. Only one query can be outstanding.
type GPUInventory struct {
	Probe   func() []*pb.GpuDevice
	Clock   func() time.Duration
	mu      sync.Mutex
	devices []*pb.GpuDevice
	sampled time.Duration
	valid   bool
	refresh chan chan bool
}

func NewGPUInventory(clock func() time.Duration, probe func() []*pb.GpuDevice) *GPUInventory {
	return &GPUInventory{Clock: clock, Probe: probe, refresh: make(chan chan bool)}
}

func (g *GPUInventory) Run(ctx context.Context) {
	ticker := time.NewTicker(gpuProbeInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			g.sample()
		case done := <-g.refresh:
			done <- g.sample()
		}
	}
}

func (g *GPUInventory) sample() bool {
	start := g.Clock()
	devices := g.Probe()
	valid := g.Clock()-start < GPUProbeTimeout
	g.mu.Lock()
	defer g.mu.Unlock()
	g.devices, g.sampled, g.valid = devices, start, valid
	return valid
}

func (g *GPUInventory) Snapshot() *pb.GpuCapabilities {
	result := &pb.GpuCapabilities{Version: scheduler.GPUVersion}
	g.mu.Lock()
	defer g.mu.Unlock()
	age := g.Clock() - g.sampled
	if !g.valid || age < 0 || age >= gpuLocalFreshness {
		return result
	}
	for _, device := range g.devices {
		if device == nil {
			continue
		}
		copy := proto.CloneOf(device)
		copy.SampleAgeMs = uint32(age / time.Millisecond)
		result.Devices = append(result.Devices, copy)
	}
	return result
}

func (g *GPUInventory) Refresh(ctx context.Context) bool {
	ctx, cancel := context.WithTimeout(ctx, GPUProbeTimeout)
	defer cancel()
	done := make(chan bool, 1)
	select {
	case g.refresh <- done:
	case <-ctx.Done():
		return false
	}
	select {
	case ok := <-done:
		return ok
	case <-ctx.Done():
		return false
	}
}
