package worker

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/execution"
	"github.com/CinarAksoy/Compute-Fabric/internal/policy"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	"github.com/CinarAksoy/Compute-Fabric/internal/telemetry"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"golang.org/x/sys/windows"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func await(t *testing.T, description string, timeout time.Duration, check func() bool) {
	t.Helper()
	until := time.Now().Add(timeout)
	for time.Now().Before(until) {
		if check() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timeout: %s", description)
}

func idleTestWorker(t *testing.T, w *Worker, probe func() telemetry.Activity) context.Context {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	w.Idle = &policy.IdleGate{Threshold: time.Second}
	w.ActivityProbe = probe
	w.activityRefresh = make(chan chan bool)
	go w.monitorActivity(ctx)
	await(t, "initial idle", 5*time.Second, w.idleAllowed)
	w.lastHeartbeat.Store(int64(execution.Clock()))
	return ctx
}

func simulatedInput() (*atomic.Int64, func() telemetry.Activity) {
	last := new(atomic.Int64)
	last.Store(int64(execution.Clock() - 10*time.Second))
	return last, func() telemetry.Activity {
		return telemetry.Activity{Idle: execution.Clock() - time.Duration(last.Load()), Valid: true}
	}
}

func TestOwnerInputRacingAcceptanceDeclines(t *testing.T) {
	last, probe := simulatedInput()
	rpc := &fakeRPC{accept: func(int) (*pb.AcceptAttemptResponse, error) {
		last.Store(int64(execution.Clock()))
		return &pb.AcceptAttemptResponse{Grant: grant(30000)}, nil
	}}
	w := testWorker(t, rpc)
	ctx := idleTestWorker(t, w, probe)
	w.handle(ctx, offer("A1", []string{"3", "100"}), execution.Clock())
	if len(rpc.declines) != 1 || !rpc.declines[0].GetConfirmedNeverLaunched() || len(rpc.reports) != 0 {
		t.Fatalf("expected confirmed decline: %v %v", rpc.declines, rpc.reports)
	}
	if _, err := os.Stat(filepath.Join(w.Runner.Workspace, "launches")); !os.IsNotExist(err) {
		t.Fatal("process executed after input")
	}
	if w.available(ctx, false) != pb.Availability_AVAILABILITY_BLOCKED {
		t.Fatal("stale Controller readiness overrode local policy")
	}
}

func TestOwnerInputStopsOfflineTree(t *testing.T) {
	last, probe := simulatedInput()
	var offline atomic.Bool
	rpc := &fakeRPC{accept: func(int) (*pb.AcceptAttemptResponse, error) {
		return &pb.AcceptAttemptResponse{Grant: grant(30000)}, nil
	}, report: func(int) (*pb.ReportResultResponse, error) {
		if offline.Load() {
			return nil, status.Error(codes.Unavailable, "simulated offline")
		}
		return &pb.ReportResultResponse{}, nil
	}}
	w := testWorker(t, rpc)
	ctx := idleTestWorker(t, w, probe)
	done := make(chan struct{})
	go func() { w.handle(ctx, offer("A1", []string{"1", "100"}), execution.Clock()); close(done) }()
	t.Cleanup(func() { offline.Store(false) })
	var ids []string
	await(t, "fixture parent and child", 5*time.Second, func() bool {
		data, _ := os.ReadFile(filepath.Join(w.Runner.Workspace, "pids"))
		ids = strings.Fields(string(data))
		return len(ids) == 2
	})
	offline.Store(true)
	w.connected.Store(false)
	start := execution.Clock()
	last.Store(int64(start))
	await(t, "local block while offline", 2*time.Second, func() bool { return !w.idleAllowed() })
	block := execution.Clock() - start
	await(t, "tree cleanup while offline", 4*time.Second, func() bool { _, err := os.Stat(filepath.Join(w.Runner.State, "active-job")); return os.IsNotExist(err) })
	for _, pid := range ids {
		id, err := strconv.ParseUint(pid, 10, 32)
		if err != nil {
			t.Fatal(err)
		}
		h, err := windows.OpenProcess(windows.SYNCHRONIZE, false, uint32(id))
		if err == windows.ERROR_INVALID_PARAMETER {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		event, err := windows.WaitForSingleObject(h, 0)
		windows.CloseHandle(h)
		if err != nil || event != windows.WAIT_OBJECT_0 {
			t.Fatal("descendant survived cleanup")
		}
	}
	t.Logf("simulated input to local block %v, confirmed tree exit %v", block, execution.Clock()-start)
	if w.idleAllowed() {
		t.Fatal("cooldown omitted")
	}
	offline.Store(false)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("result did not reconcile")
	}
	if len(rpc.reports) == 0 || rpc.reports[len(rpc.reports)-1].Result.GetLocalStopReason() != "OWNER_ACTIVITY" {
		t.Fatal("wrong interruption result")
	}
}

func TestGPUCapacityChangesAfterAccept(t *testing.T) {
	_, probe := simulatedInput()
	var free atomic.Uint32
	free.Store(4096)
	const id = "GPU-00000000-0000-0000-0000-000000000001"
	rpc := &fakeRPC{accept: func(int) (*pb.AcceptAttemptResponse, error) {
		free.Store(0)
		return &pb.AcceptAttemptResponse{Grant: grant(30000)}, nil
	}}
	w := testWorker(t, rpc)
	ctx := idleTestWorker(t, w, probe)
	w.GPUExecutable = w.Runner.Executable
	w.GPU = telemetry.NewGPUInventory(execution.Clock, func() []*pb.GpuDevice {
		return []*pb.GpuDevice{{Id: id, Runtime: scheduler.GPURuntime, TotalVramMib: 8192, FreeVramMib: free.Load(), AvailableVramMib: free.Load(), CudaDriverVersion: 12080}}
	})
	go w.GPU.Run(ctx)
	if !w.GPU.Refresh(ctx) {
		t.Fatal("fixture GPU probe not ready")
	}
	a := offer("A1", []string{"3", "100"})
	a.Job.CommandId = "gpu_demo"
	a.Job.Requirements.Gpu = &pb.GpuRequirements{Version: 1, Runtime: scheduler.GPURuntime, MinVramMib: 256}
	a.SelectedGpuId = proto.String(id)
	w.handle(ctx, a, execution.Clock())
	if len(rpc.accepts) != 1 || len(rpc.declines) != 1 || !rpc.declines[0].GetConfirmedNeverLaunched() || len(rpc.reports) != 0 {
		t.Fatal("stale GPU offer was not declined safely")
	}
	if _, err := os.Stat(filepath.Join(w.Runner.Workspace, "launches")); !os.IsNotExist(err) {
		t.Fatal("GPU fixture executed without capacity")
	}
}
