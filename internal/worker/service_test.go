package worker

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/execution"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakeServiceRuntime struct {
	mu          sync.Mutex
	profiles    []execution.ServiceProfile
	containers  map[string]*execution.OwnedServiceContainer
	unrelated   map[string]bool
	startCalls  int
	removedIDs  []string
	nextCID     int
	startErr    error
	probeErr    error
	removeErr   error // fails StopAndRemove and ForceRemove, leaving the container
	listErr     error
	defaultExit int
	// inspectGate blocks the first Inspect call (ignoring ctx, outside f.mu)
	// until closed; inspectEntered is closed when that call arrives.
	inspectGate    chan struct{}
	inspectEntered chan struct{}
}

func newFakeServiceRuntime(p execution.ServiceProfile) *fakeServiceRuntime {
	return &fakeServiceRuntime{
		profiles:   []execution.ServiceProfile{p},
		containers: map[string]*execution.OwnedServiceContainer{},
		unrelated:  map[string]bool{"unrelated-game-server": true},
	}
}

func (f *fakeServiceRuntime) Probe(context.Context) (string, []execution.ServiceProfile, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.probeErr != nil {
		return "", nil, f.probeErr
	}
	return "DOCKER_LINUX", f.profiles, nil
}

func (f *fakeServiceRuntime) ListOwned(context.Context) ([]execution.OwnedServiceContainer, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.listErr != nil {
		return nil, f.listErr
	}
	var out []execution.OwnedServiceContainer
	for _, c := range f.containers {
		out = append(out, *c)
	}
	return out, nil
}

func (f *fakeServiceRuntime) Inspect(_ context.Context, cid string) (execution.ServiceContainerState, bool, error) {
	f.mu.Lock()
	gate, entered := f.inspectGate, f.inspectEntered
	f.inspectGate = nil
	f.mu.Unlock()
	if gate != nil {
		close(entered)
		<-gate
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	c, ok := f.containers[cid]
	if !ok {
		return execution.ServiceContainerState{}, false, nil
	}
	return execution.ServiceContainerState{
		ID:        c.ID,
		Name:      "fake-" + c.ID,
		Running:   c.Running,
		ExitCode:  c.ExitCode,
		OOMKilled: c.OOMKilled,
	}, true, nil
}

func (f *fakeServiceRuntime) Start(_ context.Context, spec execution.ServiceLaunchSpec) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.startCalls++
	if f.startErr != nil {
		return "", f.startErr
	}
	f.nextCID++
	cid := fmt.Sprintf("svc-cid-%d", f.nextCID)
	rev, _ := spec.Profile.Revision()
	f.containers[cid] = &execution.OwnedServiceContainer{
		ID:                cid,
		ServiceID:         spec.ServiceID,
		ServiceInstanceID: spec.ServiceInstanceID,
		Generation:        spec.Generation,
		ProfileID:         spec.Profile.ID,
		ProfileRevision:   rev,
		Running:           true,
	}
	return cid, nil
}

func (f *fakeServiceRuntime) remove(cid string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.unrelated[cid] {
		return fmt.Errorf("BUG: attempted to touch unrelated container %s", cid)
	}
	if f.removeErr != nil {
		return f.removeErr
	}
	delete(f.containers, cid)
	f.removedIDs = append(f.removedIDs, cid)
	return nil
}

func (f *fakeServiceRuntime) StopAndRemove(_ context.Context, cid string) error { return f.remove(cid) }

func (f *fakeServiceRuntime) ForceRemove(_ context.Context, cid string) error { return f.remove(cid) }

func (f *fakeServiceRuntime) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.containers)
}

func (f *fakeServiceRuntime) kill(cid string, code int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if c, ok := f.containers[cid]; ok {
		c.Running = false
		c.ExitCode = code
	}
}

type fakeWorkerRPC struct {
	pb.WorkerServiceClient
	mu            sync.Mutex
	desired       []*pb.DesiredServiceAssignment
	reports       []*pb.ReportServiceStatusRequest
	offline       bool
	denyErr       error
	reportDenyErr error // denies ReportServiceStatus only
	respState     pb.ServiceDesiredState
	// syncGate makes SyncServices block until the gate closes or the call's
	// context ends; syncCancelled records a context cancellation.
	syncGate      chan struct{}
	syncEntered   chan struct{}
	syncCancelled bool
}

func (f *fakeWorkerRPC) SyncServices(ctx context.Context, _ *pb.SyncServicesRequest, _ ...grpc.CallOption) (*pb.SyncServicesResponse, error) {
	f.mu.Lock()
	gate, entered := f.syncGate, f.syncEntered
	f.syncGate = nil
	f.mu.Unlock()
	if gate != nil {
		close(entered)
		select {
		case <-gate:
		case <-ctx.Done():
			f.mu.Lock()
			f.syncCancelled = true
			f.mu.Unlock()
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.denyErr != nil {
		return nil, f.denyErr
	}
	if f.offline {
		return nil, status.Error(codes.Unavailable, "controller offline")
	}
	return &pb.SyncServicesResponse{Services: f.desired}, nil
}

func (f *fakeWorkerRPC) ReportServiceStatus(_ context.Context, req *pb.ReportServiceStatusRequest, _ ...grpc.CallOption) (*pb.ReportServiceStatusResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.denyErr != nil {
		return nil, f.denyErr
	}
	if f.reportDenyErr != nil {
		return nil, f.reportDenyErr
	}
	if f.offline {
		return nil, status.Error(codes.Unavailable, "controller offline")
	}
	f.reports = append(f.reports, req)
	ds := f.respState
	if ds == pb.ServiceDesiredState_SERVICE_DESIRED_STATE_UNSPECIFIED {
		ds = pb.ServiceDesiredState_SERVICE_DESIRED_STATE_RUNNING
	}
	return &pb.ReportServiceStatusResponse{Accepted: true, DesiredState: ds}, nil
}

func (f *fakeWorkerRPC) confirmedStopped(instanceID string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, r := range f.reports {
		if r.InstanceId == instanceID && r.State == pb.ServiceState_SERVICE_STATE_STOPPED && r.GetConfirmedStopped() {
			return true
		}
	}
	return false
}

func loopbackPort(t *testing.T, srv *httptest.Server) uint32 {
	t.Helper()
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	_, p, err := net.SplitHostPort(u.Host)
	if err != nil {
		t.Fatal(err)
	}
	n, err := strconv.Atoi(p)
	if err != nil {
		t.Fatal(err)
	}
	return uint32(n)
}

func TestServiceSupervisorLifecycleRestartAndCrashLoop(t *testing.T) {
	dir := t.TempDir()
	healthy := true
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if healthy {
			w.WriteHeader(200)
			_, _ = w.Write([]byte(`{"status":"ok"}`))
			return
		}
		w.WriteHeader(503)
	}))
	defer srv.Close()
	port := loopbackPort(t, srv)

	digest := "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	prof, err := execution.DefaultServiceDemoProfile("service-demo@"+digest, "", "AMD64")
	if err != nil {
		t.Fatal(err)
	}
	prof.HealthIntervalS = 1
	prof.UnhealthyThreshold = 1
	prof.StartupGraceS = 1
	prof.MaxRestartsInWindow = 2
	prof.RestartWindowS = 60
	rev, _ := prof.Revision()

	rt := newFakeServiceRuntime(prof)
	rpc := &fakeWorkerRPC{
		desired: []*pb.DesiredServiceAssignment{{
			ServiceId:       "SV1",
			Alias:           "demo-api",
			InstanceId:      "SI1",
			Generation:      1,
			DesiredState:    pb.ServiceDesiredState_SERVICE_DESIRED_STATE_RUNNING,
			ProfileId:       prof.ID,
			ProfileVersion:  prof.Version,
			ProfileRevision: rev,
			ImageDigest:     digest,
			CpuCores:        1,
			MemoryMib:       64,
			HostPort:        port,
			HealthPath:      "/healthz",
			RestartPolicy:   pb.ServiceRestartPolicy_SERVICE_RESTART_POLICY_ALWAYS,
		}},
	}
	now := time.Now()
	sup := &ServiceSupervisor{
		Client:         rpc,
		Runtime:        rt,
		Profiles:       []execution.ServiceProfile{prof},
		StateDir:       dir,
		Device:         "W1",
		Policy:         execution.ServicePolicyAlwaysOn,
		MaxCPU:         2,
		MaxMemoryMiB:   512,
		PortRangeStart: port,
		PortRangeEnd:   port + 10,
		BackoffBase:    10 * time.Millisecond,
		BackoffMax:     50 * time.Millisecond,
		Now:            func() time.Time { return now },
	}
	ctx := context.Background()

	// Step 1: starts container and reports STARTING.
	if sup.Step(ctx) {
		t.Fatal("unexpected stop")
	}
	if rt.startCalls != 1 {
		t.Fatalf("expected 1 start call, got %d", rt.startCalls)
	}
	last := rpc.reports[len(rpc.reports)-1]
	if last.State != pb.ServiceState_SERVICE_STATE_STARTING {
		t.Fatalf("expected STARTING, got %s", last.State)
	}
	// Step 2: probes loopback /healthz and transitions STARTING -> HEALTHY.
	sup.Step(ctx)
	last = rpc.reports[len(rpc.reports)-1]
	if last.State != pb.ServiceState_SERVICE_STATE_HEALTHY {
		t.Fatalf("expected HEALTHY, got %s", last.State)
	}

	// Kill container #1 -> restart #1 scheduled with backoff -> relaunches -> HEALTHY.
	rt.kill("svc-cid-1", 137)
	sup.Step(ctx)
	last = rpc.reports[len(rpc.reports)-1]
	if last.State != pb.ServiceState_SERVICE_STATE_UNHEALTHY || last.RestartCount != 1 {
		t.Fatalf("expected UNHEALTHY restart=1, got state=%s restarts=%d", last.State, last.RestartCount)
	}
	now = now.Add(2 * time.Second)
	sup.Step(ctx)
	if rt.startCalls != 2 {
		t.Fatalf("expected restart #1 (startCalls=2), got %d", rt.startCalls)
	}
	sup.Step(ctx)
	last = rpc.reports[len(rpc.reports)-1]
	if last.State != pb.ServiceState_SERVICE_STATE_HEALTHY {
		t.Fatalf("expected recovery to HEALTHY, got %s", last.State)
	}

	// Kill container #2 -> restart #2 scheduled -> relaunches.
	rt.kill("svc-cid-2", 1)
	sup.Step(ctx)
	now = now.Add(2 * time.Second)
	sup.Step(ctx)
	if rt.startCalls != 3 {
		t.Fatalf("expected restart #2 (startCalls=3), got %d", rt.startCalls)
	}

	// Kill container #3 -> hits MaxRestartsInWindow=2 -> CRASH_LOOP_BACKOFF, stops thrashing!
	rt.kill("svc-cid-3", 1)
	sup.Step(ctx)
	last = rpc.reports[len(rpc.reports)-1]
	if last.State != pb.ServiceState_SERVICE_STATE_CRASH_LOOP_BACKOFF {
		t.Fatalf("expected CRASH_LOOP_BACKOFF, got %s", last.State)
	}
	now = now.Add(10 * time.Second)
	sup.Step(ctx)
	if rt.startCalls != 3 {
		t.Fatalf("circuit breaker failed: container restarted after CRASH_LOOP_BACKOFF (startCalls=%d)", rt.startCalls)
	}
	// Verify unrelated container remained untouched.
	if !rt.unrelated["unrelated-game-server"] {
		t.Fatal("unrelated container missing")
	}
}

func TestServiceSupervisorEmergencyStopDuringPartitionAndOrphanReconcile(t *testing.T) {
	dir := t.TempDir()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
	}))
	defer srv.Close()
	port := loopbackPort(t, srv)

	digest := "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	prof, err := execution.DefaultServiceDemoProfile("service-demo@"+digest, "", "AMD64")
	if err != nil {
		t.Fatal(err)
	}
	rev, _ := prof.Revision()

	rt := newFakeServiceRuntime(prof)
	// Seed an orphaned container from before a crash.
	rt.containers["orphan-old"] = &execution.OwnedServiceContainer{
		ID:                "orphan-old",
		ServiceID:         "SV99",
		ServiceInstanceID: "SI99",
		Generation:        1,
		Running:           true,
	}
	rpc := &fakeWorkerRPC{
		desired: []*pb.DesiredServiceAssignment{{
			ServiceId:       "SV1",
			Alias:           "demo-api",
			InstanceId:      "SI1",
			Generation:      1,
			DesiredState:    pb.ServiceDesiredState_SERVICE_DESIRED_STATE_RUNNING,
			ProfileId:       prof.ID,
			ProfileVersion:  prof.Version,
			ProfileRevision: rev,
			ImageDigest:     digest,
			CpuCores:        1,
			MemoryMib:       64,
			HostPort:        port,
			HealthPath:      "/healthz",
			RestartPolicy:   pb.ServiceRestartPolicy_SERVICE_RESTART_POLICY_ALWAYS,
		}},
	}
	ctx := context.Background()
	sup := &ServiceSupervisor{
		Client:         rpc,
		Runtime:        rt,
		Profiles:       []execution.ServiceProfile{prof},
		StateDir:       dir,
		Device:         "W1",
		Policy:         execution.ServicePolicyAlwaysOn,
		MaxCPU:         2,
		MaxMemoryMiB:   512,
		PortRangeStart: port,
		PortRangeEnd:   port + 10,
	}
	if err := sup.loadState(); err != nil {
		t.Fatal(err)
	}
	owned, _ := rt.ListOwned(ctx)
	for _, c := range owned {
		sup.orphans[c.ID] = c
	}
	sup.Step(ctx)
	// Orphan must be removed cleanly while SV1 runs.
	if _, exists := rt.containers["orphan-old"]; exists {
		t.Fatal("expected orphaned container orphan-old to be removed")
	}
	if len(rt.containers) != 1 {
		t.Fatalf("expected 1 running container for SV1, got %d", len(rt.containers))
	}

	// Simulate Controller partition + local `worker stop`.
	rpc.mu.Lock()
	rpc.offline = true
	rpc.mu.Unlock()
	if err := os.WriteFile(filepath.Join(dir, "stop"), []byte("owner stop"), 0600); err != nil {
		t.Fatal(err)
	}
	if !sup.Step(ctx) {
		t.Fatal("expected Step to return true on emergency stop")
	}
	if len(rt.containers) != 0 {
		t.Fatalf("expected 0 local service containers after emergency stop, got %d", len(rt.containers))
	}

	// Partition heals + restart clears stop file -> pending STOPPED flushed!
	_ = os.Remove(filepath.Join(dir, "stop"))
	rpc.mu.Lock()
	rpc.offline = false
	rpc.desired = nil
	rpc.mu.Unlock()

	sup2 := &ServiceSupervisor{
		Client:         rpc,
		Runtime:        rt,
		Profiles:       []execution.ServiceProfile{prof},
		StateDir:       dir,
		Device:         "W1",
		Policy:         execution.ServicePolicyAlwaysOn,
		MaxCPU:         2,
		MaxMemoryMiB:   512,
		PortRangeStart: port,
		PortRangeEnd:   port + 10,
	}
	sup2.Step(ctx)
	foundStopped := false
	for _, rep := range rpc.reports {
		if rep.ServiceId == "SV1" && rep.State == pb.ServiceState_SERVICE_STATE_STOPPED && rep.GetConfirmedStopped() {
			foundStopped = true
		}
	}
	if !foundStopped {
		t.Fatal("expected confirmed STOPPED report flushed on reconnect")
	}
}

func TestServiceSupervisorIdleOnlyRefusesAlwaysOn(t *testing.T) {
	dir := t.TempDir()
	digest := "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	prof, err := execution.DefaultServiceDemoProfile("service-demo@"+digest, "", "AMD64")
	if err != nil {
		t.Fatal(err)
	}
	rev, _ := prof.Revision()
	rt := newFakeServiceRuntime(prof)
	rpc := &fakeWorkerRPC{
		desired: []*pb.DesiredServiceAssignment{{
			ServiceId:       "SV1",
			Alias:           "always-svc",
			InstanceId:      "SI1",
			Generation:      1,
			DesiredState:    pb.ServiceDesiredState_SERVICE_DESIRED_STATE_RUNNING,
			ProfileId:       prof.ID,
			ProfileVersion:  prof.Version,
			ProfileRevision: rev,
			ImageDigest:     digest,
			CpuCores:        1,
			MemoryMib:       64,
			HostPort:        19100,
			HealthPath:      "/healthz",
			RestartPolicy:   pb.ServiceRestartPolicy_SERVICE_RESTART_POLICY_ALWAYS,
		}},
	}
	sup := &ServiceSupervisor{
		Client:         rpc,
		Runtime:        rt,
		Profiles:       []execution.ServiceProfile{prof},
		StateDir:       dir,
		Device:         "W1",
		Policy:         execution.ServicePolicyOnDemand,
		IdleOnly:       true,
		MaxCPU:         2,
		MaxMemoryMiB:   512,
		PortRangeStart: 19100,
		PortRangeEnd:   19110,
	}
	if caps := sup.RefreshCapabilities(context.Background()); caps == nil || caps.Policy != pb.ServicePolicyMode_SERVICE_POLICY_MODE_ON_DEMAND {
		t.Fatalf("unexpected caps: %+v", caps)
	}
	sup.Step(context.Background())
	if rt.startCalls != 0 {
		t.Fatalf("idle-only worker launched always-on service!")
	}
	if len(rpc.reports) != 1 || rpc.reports[0].State != pb.ServiceState_SERVICE_STATE_STOPPED {
		t.Fatalf("expected STOPPED refusal report, got %+v", rpc.reports)
	}
	// ALWAYS_ON policy on idle-only worker advertises nil capabilities.
	supAlways := &ServiceSupervisor{
		Runtime:  rt,
		Profiles: []execution.ServiceProfile{prof},
		Policy:   execution.ServicePolicyAlwaysOn,
		IdleOnly: true,
	}
	if supAlways.RefreshCapabilities(context.Background()) != nil {
		t.Fatal("expected nil caps for idle-only ALWAYS_ON worker")
	}
}
