package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/execution"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type serviceFixture struct {
	dir  string
	prof execution.ServiceProfile
	rt   *fakeServiceRuntime
	rpc  *fakeWorkerRPC
	sup  *ServiceSupervisor
}

func newServiceFixture(t *testing.T) *serviceFixture {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
	}))
	t.Cleanup(srv.Close)
	port := loopbackPort(t, srv)
	digest := "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	prof, err := execution.DefaultServiceDemoProfile("service-demo@"+digest, "", "AMD64")
	if err != nil {
		t.Fatal(err)
	}
	rev, _ := prof.Revision()
	dir := t.TempDir()
	rt := newFakeServiceRuntime(prof)
	rpc := &fakeWorkerRPC{desired: []*pb.DesiredServiceAssignment{{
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
	}}}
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
		SyncInterval:   50 * time.Millisecond,
	}
	return &serviceFixture{dir: dir, prof: prof, rt: rt, rpc: rpc, sup: sup}
}

// launch runs one Step and requires the SV1 container to be running.
func (f *serviceFixture) launch(t *testing.T) {
	t.Helper()
	if f.sup.Step(context.Background()) {
		t.Fatal("unexpected terminal step")
	}
	if f.rt.count() != 1 {
		t.Fatalf("expected 1 running service container, got %d", f.rt.count())
	}
}

func (f *serviceFixture) journal(t *testing.T) map[string]*managedServiceRecord {
	t.Helper()
	records, err := readServiceJournal(f.dir, "W1")
	if err != nil {
		t.Fatal(err)
	}
	return records
}

func (f *serviceFixture) pendingConfirmed(t *testing.T, instanceID string) bool {
	t.Helper()
	pending, err := readPendingServiceReports(f.dir, "W1")
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range pending {
		if strings.HasPrefix(p.Key, instanceID+":") && strings.Contains(p.Key, "SERVICE_STATE_STOPPED") {
			return true
		}
	}
	return false
}

func (f *serviceFixture) writeStop(t *testing.T) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(f.dir, "stop"), []byte("owner stop"), 0600); err != nil {
		t.Fatal(err)
	}
}

func waitFor(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", d, what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// C2: an auth denial on ReportServiceStatus happens while Step holds s.mu. The
// teardown must run under that lock without deadlocking and stop every service.
func TestServiceSupervisorReportDenialTearsDownWithoutDeadlock(t *testing.T) {
	f := newServiceFixture(t)
	f.launch(t)
	denied := make(chan struct{})
	f.sup.OnDenied = func() { close(denied) }
	f.rpc.mu.Lock()
	f.rpc.reportDenyErr = status.Error(codes.PermissionDenied, "revoked")
	f.rpc.mu.Unlock()

	done := make(chan bool, 1)
	go func() { done <- f.sup.Step(context.Background()) }()
	select {
	case terminal := <-done:
		if !terminal {
			t.Fatal("expected Step to terminate supervision on report denial")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Step deadlocked on report denial")
	}
	select {
	case <-denied:
	default:
		t.Fatal("OnDenied was not called")
	}
	if f.rt.count() != 0 {
		t.Fatalf("expected every service container removed after revocation, got %d", f.rt.count())
	}
	if len(f.journal(t)) != 0 {
		t.Fatal("expected verified teardown to clear the journal")
	}
	if !f.pendingConfirmed(t, "SI1") {
		t.Fatal("expected a journaled STOPPED confirmation for SI1")
	}
	if f.sup.Capabilities() != nil {
		t.Fatal("revoked supervisor still advertises service capabilities")
	}
	// The mutex must be free again.
	locked := make(chan struct{})
	go func() { f.sup.mu.Lock(); f.sup.mu.Unlock(); close(locked) }()
	select {
	case <-locked:
	case <-time.After(time.Second):
		t.Fatal("supervisor mutex left locked")
	}
}

// M1: a failed removal never produces confirmed_stopped; the record stays
// journaled and teardown is retried until removal succeeds.
func TestServiceSupervisorFailedRemovalNeverConfirmsStopped(t *testing.T) {
	t.Run("controller stop", func(t *testing.T) {
		f := newServiceFixture(t)
		f.launch(t)
		f.rt.mu.Lock()
		f.rt.removeErr = execution.ErrUncertain
		f.rt.mu.Unlock()
		f.rpc.mu.Lock()
		f.rpc.desired[0].DesiredState = pb.ServiceDesiredState_SERVICE_DESIRED_STATE_STOPPED
		f.rpc.mu.Unlock()
		for i := 0; i < 3; i++ {
			f.sup.Step(context.Background())
			if f.rpc.confirmedStopped("SI1") {
				t.Fatalf("pass %d reported confirmed_stopped although removal failed", i)
			}
			rec := f.journal(t)["SI1"]
			if rec == nil || rec.ContainerID != "svc-cid-1" || rec.DesiredState != localTombstone {
				t.Fatalf("pass %d: expected tombstone record keeping svc-cid-1, got %+v", i, rec)
			}
			if f.rt.count() != 1 {
				t.Fatal("fake container vanished despite removal failure")
			}
		}
		f.rt.mu.Lock()
		f.rt.removeErr = nil
		f.rt.mu.Unlock()
		f.sup.Step(context.Background())
		if !f.rpc.confirmedStopped("SI1") {
			t.Fatal("expected confirmed STOPPED once removal succeeded")
		}
		if len(f.journal(t)) != 0 || f.rt.count() != 0 {
			t.Fatal("expected journal and containers cleared after verified removal")
		}
	})
	t.Run("emergency stop", func(t *testing.T) {
		f := newServiceFixture(t)
		f.launch(t)
		f.rt.mu.Lock()
		f.rt.removeErr = execution.ErrUncertain
		f.rt.mu.Unlock()
		if err := f.sup.EmergencyStop(context.Background()); err == nil {
			t.Fatal("expected EmergencyStop to report the failed removal")
		}
		if f.rpc.confirmedStopped("SI1") || f.pendingConfirmed(t, "SI1") {
			t.Fatal("emergency stop confirmed STOPPED although removal failed")
		}
		rec := f.journal(t)["SI1"]
		if rec == nil || rec.ContainerID != "svc-cid-1" || rec.DesiredState != localTombstone {
			t.Fatalf("expected tombstone keeping svc-cid-1, got %+v", rec)
		}
		f.rt.mu.Lock()
		f.rt.removeErr = nil
		f.rt.mu.Unlock()
		if err := f.sup.EmergencyStop(context.Background()); err != nil {
			t.Fatalf("retry failed: %v", err)
		}
		if !f.rpc.confirmedStopped("SI1") {
			t.Fatal("expected confirmed STOPPED after the retried removal")
		}
		if len(f.journal(t)) != 0 {
			t.Fatal("expected journal cleared after verified removal")
		}
	})
}

// M2: the stop watcher removes containers promptly while Step is blocked on a
// hanging RPC or a hanging Docker call that holds s.mu.
func TestServiceSupervisorStopWatcherPreemptsBlockedStep(t *testing.T) {
	t.Run("hanging SyncServices", func(t *testing.T) {
		f := newServiceFixture(t)
		f.launch(t)
		gate, entered := make(chan struct{}), make(chan struct{})
		defer close(gate)
		f.rpc.mu.Lock()
		f.rpc.syncGate, f.rpc.syncEntered = gate, entered
		f.rpc.mu.Unlock()
		runDone := make(chan error, 1)
		go func() { runDone <- f.sup.Run(context.Background()) }()
		<-entered
		stopAt := time.Now()
		f.writeStop(t)
		waitFor(t, 2*time.Second, "containers removed while SyncServices hangs", func() bool { return f.rt.count() == 0 })
		t.Logf("containers removed %s after the stop marker", time.Since(stopAt).Round(time.Millisecond))
		select {
		case err := <-runDone:
			if err != nil {
				t.Fatalf("Run returned %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("Run did not return after emergency stop")
		}
		f.rpc.mu.Lock()
		cancelled := f.rpc.syncCancelled
		f.rpc.mu.Unlock()
		if !cancelled {
			t.Fatal("expected the in-flight SyncServices context to be cancelled")
		}
		if !f.rpc.confirmedStopped("SI1") {
			t.Fatal("expected confirmed STOPPED after the watcher sweep")
		}
	})
	t.Run("hanging Docker call under s.mu", func(t *testing.T) {
		f := newServiceFixture(t)
		f.launch(t)
		gate, entered := make(chan struct{}), make(chan struct{})
		f.rt.mu.Lock()
		f.rt.inspectGate, f.rt.inspectEntered = gate, entered
		f.rt.mu.Unlock()
		runDone := make(chan error, 1)
		go func() { runDone <- f.sup.Run(context.Background()) }()
		<-entered // Step now holds s.mu inside a Docker call that ignores ctx.
		f.writeStop(t)
		waitFor(t, 2*time.Second, "containers removed while Step holds s.mu", func() bool { return f.rt.count() == 0 })
		if f.sup.mu.TryLock() {
			f.sup.mu.Unlock()
			t.Fatal("test precondition failed: Step was not holding s.mu")
		}
		close(gate)
		select {
		case err := <-runDone:
			if err != nil {
				t.Fatalf("Run returned %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("Run did not return after emergency stop")
		}
		if !f.rpc.confirmedStopped("SI1") {
			t.Fatal("expected confirmed STOPPED after emergency stop")
		}
		f.rpc.mu.Lock()
		defer f.rpc.mu.Unlock()
		for _, r := range f.rpc.reports {
			if r.InstanceId == "SI1" && r.RestartCount > 0 {
				t.Fatalf("emergency stop produced a spurious restart report: %+v", r)
			}
		}
	})
}

// C1: a normal Worker shutdown removes every managed service container but
// keeps desired-RUNNING services journaled, and the next run relaunches them.
func TestServiceSupervisorShutdownRemovesContainersAndRelaunches(t *testing.T) {
	f := newServiceFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- f.sup.Run(ctx) }()
	waitFor(t, 3*time.Second, "service launch", func() bool { return f.rt.count() == 1 })
	cancel()
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Run returned %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return on shutdown")
	}
	if f.rt.count() != 0 {
		t.Fatalf("container outlived the Worker shutdown: %d left", f.rt.count())
	}
	if f.rpc.confirmedStopped("SI1") {
		t.Fatal("shutdown must not confirm STOPPED for a desired-RUNNING service")
	}
	rec := f.journal(t)["SI1"]
	if rec == nil || rec.ContainerID != "" || rec.DesiredState == localTombstone {
		t.Fatalf("expected relaunchable journal record without container, got %+v", rec)
	}

	sup2 := &ServiceSupervisor{
		Client:         f.sup.Client,
		Runtime:        f.sup.Runtime,
		Profiles:       f.sup.Profiles,
		StateDir:       f.sup.StateDir,
		Device:         f.sup.Device,
		Policy:         f.sup.Policy,
		MaxCPU:         f.sup.MaxCPU,
		MaxMemoryMiB:   f.sup.MaxMemoryMiB,
		PortRangeStart: f.sup.PortRangeStart,
		PortRangeEnd:   f.sup.PortRangeEnd,
		SyncInterval:   f.sup.SyncInterval,
	}
	if sup2.Step(context.Background()) {
		t.Fatal("unexpected terminal step after restart")
	}
	if f.rt.count() != 1 || f.rt.startCalls != 2 {
		t.Fatalf("expected relaunch after restart (containers=%d starts=%d)", f.rt.count(), f.rt.startCalls)
	}
}

// Orphaned containers from a previous run are adopted only when local policy
// would launch them now; otherwise they are removed.
func TestServiceSupervisorOrphanAdoptionAppliesLaunchGates(t *testing.T) {
	cases := []struct {
		name        string
		mutate      func(f *serviceFixture, c *execution.OwnedServiceContainer)
		adopt       bool
		wantStarted int
	}{
		{"matching container adopted", func(*serviceFixture, *execution.OwnedServiceContainer) {}, true, 0},
		{"profile revision mismatch removed", func(f *serviceFixture, c *execution.OwnedServiceContainer) {
			bad := strings.Repeat("f", 64)
			c.ProfileRevision = bad
			f.rpc.desired[0].ProfileRevision = bad
		}, false, 0},
		{"orphan revision mismatch replaced by fresh launch", func(_ *serviceFixture, c *execution.OwnedServiceContainer) {
			c.ProfileRevision = strings.Repeat("f", 64)
		}, false, 1},
		{"port outside range removed", func(f *serviceFixture, _ *execution.OwnedServiceContainer) {
			f.sup.PortRangeEnd = f.sup.PortRangeStart - 1
		}, false, 0},
		{"idle-only always-on removed", func(f *serviceFixture, _ *execution.OwnedServiceContainer) {
			f.sup.IdleOnly = true
			f.sup.Policy = execution.ServicePolicyOnDemand
		}, false, 0},
		{"services disabled removed", func(f *serviceFixture, _ *execution.OwnedServiceContainer) {
			f.sup.Policy = execution.ServicePolicyDisabled
		}, false, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newServiceFixture(t)
			rev, _ := f.prof.Revision()
			orphan := &execution.OwnedServiceContainer{
				ID: "orphan-SI1", ServiceID: "SV1", ServiceInstanceID: "SI1", Generation: 1,
				ProfileID: f.prof.ID, ProfileRevision: rev, Running: true,
			}
			tc.mutate(f, orphan)
			f.rt.containers[orphan.ID] = orphan
			f.sup.Step(context.Background())
			_, stillThere := f.rt.containers["orphan-SI1"]
			if stillThere != tc.adopt {
				t.Fatalf("orphan present=%t, want adopted=%t", stillThere, tc.adopt)
			}
			if f.rt.startCalls != tc.wantStarted {
				t.Fatalf("startCalls=%d, want %d", f.rt.startCalls, tc.wantStarted)
			}
		})
	}
}

// A drain-only supervisor (services disabled) tears down leftover journaled
// services, confirms them STOPPED, and exits once nothing remains.
func TestServiceSupervisorDrainConfirmsLeftoversAndExits(t *testing.T) {
	f := newServiceFixture(t)
	f.launch(t)
	drain := &ServiceSupervisor{Client: f.rpc, Runtime: f.rt, StateDir: f.dir, Device: "W1", Policy: execution.ServicePolicyDisabled, Drain: true}
	if drain.RefreshCapabilities(context.Background()) != nil {
		t.Fatal("drain supervisor must not advertise service capabilities")
	}
	if drain.Step(context.Background()) {
		t.Fatal("drain finished before the Controller dropped the assignment")
	}
	if f.rt.count() != 0 || !f.rpc.confirmedStopped("SI1") {
		t.Fatalf("expected leftover container removed and confirmed (containers=%d)", f.rt.count())
	}
	if f.rt.startCalls != 1 {
		t.Fatal("drain supervisor launched a container")
	}
	f.rpc.mu.Lock()
	f.rpc.desired = nil
	f.rpc.mu.Unlock()
	if !drain.Step(context.Background()) {
		t.Fatal("expected drain to complete once no assignment remains")
	}
}

func TestServiceReservationsAndWorkerLeaseRecheck(t *testing.T) {
	f := newServiceFixture(t)
	if cpu, mem := f.sup.Reservations(); cpu != 0 || mem != 0 {
		t.Fatalf("expected no reservations before launch, got %d/%d", cpu, mem)
	}
	f.launch(t)
	if cpu, mem := f.sup.Reservations(); cpu != 1 || mem != 64 {
		t.Fatalf("expected 1 CPU / 64 MiB reserved, got %d/%d", cpu, mem)
	}
	var nilSup *ServiceSupervisor
	if cpu, mem := nilSup.Reservations(); cpu != 0 || mem != 0 {
		t.Fatal("nil supervisor must reserve nothing")
	}
	w := &Worker{Services: f.sup, Expires: time.Now().Add(time.Hour)}
	w.Runner.State = f.dir
	raw, job := w.capabilities(), w.jobCapabilities()
	if raw.LogicalCpuCores > 1 && job.LogicalCpuCores != raw.LogicalCpuCores-1 {
		t.Fatalf("lease recheck did not subtract the service CPU: raw=%d job=%d", raw.LogicalCpuCores, job.LogicalCpuCores)
	}
	if raw.MemoryMib > 64 {
		// Available host RAM can shift slightly between the two OS queries;
		// allow modest jitter while proving the 64 MiB reservation was subtracted.
		diff := int64(raw.MemoryMib) - int64(job.MemoryMib)
		if diff < 32 || diff > 128 {
			t.Fatalf("lease recheck did not subtract the 64 MiB service memory: raw=%d job=%d (diff=%d)", raw.MemoryMib, job.MemoryMib, diff)
		}
	}
}

func TestWorkerWithdrawsServiceCapabilitiesWhenStopped(t *testing.T) {
	f := newServiceFixture(t)
	if f.sup.RefreshCapabilities(context.Background()) == nil {
		t.Fatal("expected service capabilities")
	}
	w := &Worker{Services: f.sup, Expires: time.Now().Add(time.Hour)}
	w.Runner.State = f.dir
	if w.capabilities().Service == nil {
		t.Fatal("expected capabilities.service while unblocked")
	}
	w.unsafe.Store(true) // A Linux service-only Worker is always unsafe for jobs.
	if w.capabilities().Service == nil {
		t.Fatal("unsafe job cleanup must not withdraw service capabilities")
	}
	f.writeStop(t)
	if w.capabilities().Service != nil {
		t.Fatal("owner stop must withdraw capabilities.service")
	}
	if err := os.Remove(filepath.Join(f.dir, "stop")); err != nil {
		t.Fatal(err)
	}
	w.denied.Store(true)
	if w.capabilities().Service != nil {
		t.Fatal("authority denial (and the final BLOCKED heartbeat) must withdraw capabilities.service")
	}
	w.denied.Store(false)
	w.Expires = time.Now().Add(-time.Second)
	if w.capabilities().Service != nil {
		t.Fatal("expired identity must withdraw capabilities.service")
	}
}

func TestServiceJournalTombstoneAndState(t *testing.T) {
	f := newServiceFixture(t)
	if has, err := HasServiceState(f.dir, "W1"); err != nil || has {
		t.Fatalf("expected no service state, got %t %v", has, err)
	}
	f.launch(t)
	if has, err := HasServiceState(f.dir, "W1"); err != nil || !has {
		t.Fatalf("expected journaled service state, got %t %v", has, err)
	}
	n, err := TombstoneServiceJournal(f.dir, "W1", diagOwnerStop)
	if err != nil || n != 1 {
		t.Fatalf("tombstone: n=%d err=%v", n, err)
	}
	rec := f.journal(t)["SI1"]
	if rec.DesiredState != localTombstone || rec.State != "STOPPING" {
		t.Fatalf("expected tombstone, got %+v", rec)
	}
	// The next supervisor confirms the tombstone instead of relaunching it.
	f.rt.containers = map[string]*execution.OwnedServiceContainer{}
	sup := &ServiceSupervisor{Client: f.rpc, Runtime: f.rt, Profiles: f.sup.Profiles, StateDir: f.dir, Device: "W1",
		Policy: execution.ServicePolicyAlwaysOn, PortRangeStart: f.sup.PortRangeStart, PortRangeEnd: f.sup.PortRangeEnd}
	sup.Step(context.Background())
	if f.rt.startCalls != 1 || !f.rpc.confirmedStopped("SI1") {
		t.Fatalf("expected tombstone confirmed without relaunch (starts=%d)", f.rt.startCalls)
	}
}

// Unverified discovery forbids confirming STOPPED for an instance with no
// journal record, because an untracked container could still exist.
func TestServiceSupervisorNoConfirmationWithoutDiscovery(t *testing.T) {
	f := newServiceFixture(t)
	f.rt.listErr = execution.ErrRuntimeUnavailable
	f.sup.Policy = execution.ServicePolicyDisabled
	f.sup.Step(context.Background())
	if f.rpc.confirmedStopped("SI1") {
		t.Fatal("confirmed STOPPED without a successful container listing")
	}
	f.rt.mu.Lock()
	f.rt.listErr = nil
	f.rt.mu.Unlock()
	f.sup.Step(context.Background())
	if !f.rpc.confirmedStopped("SI1") {
		t.Fatal("expected confirmation once the listing succeeds")
	}
}

func TestServiceDiagnosticsCarryNoHostDetail(t *testing.T) {
	secret := `C:\Users\owner\secrets\service-token.txt`
	errs := []error{
		fmt.Errorf("%w: token file unreadable", execution.ErrServiceTokenUnavailable),
		fmt.Errorf("%w: image registry.local/service@sha256:abc missing locally", execution.ErrProfileUnavailable),
		fmt.Errorf("%w: docker create failed", execution.ErrRuntimeUnavailable),
		errors.New("open " + secret + ": access denied"),
	}
	for _, err := range errs {
		d := serviceStartDiagnostic(err)
		if !strings.HasPrefix(d, "start failed: ") || strings.ContainsAny(d, `/\@`) || strings.Contains(d, "secrets") {
			t.Fatalf("diagnostic %q leaks detail from %v", d, err)
		}
	}
	probe := errors.New(`Get "http://127.0.0.1:19100/healthz": dial tcp 127.0.0.1:19100: connectex: No connection could be made because the target machine actively refused it.`)
	if got := probeDiagnostic(probe); got != "health probe error: CONNECTION_REFUSED" {
		t.Fatalf("probe diagnostic = %q", got)
	}
	if got := probeDiagnostic(context.DeadlineExceeded); got != "health probe error: TIMEOUT" {
		t.Fatalf("probe diagnostic = %q", got)
	}
	raw, _ := json.Marshal(serviceStartDiagnostic(errs[3]))
	if strings.Contains(string(raw), "owner") {
		t.Fatal("start diagnostic leaked the token path")
	}
}
