package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/checkpoint"
	"github.com/CinarAksoy/Compute-Fabric/internal/demo"
	"github.com/CinarAksoy/Compute-Fabric/internal/execution"
	"github.com/CinarAksoy/Compute-Fabric/internal/localcontrol"
	"github.com/CinarAksoy/Compute-Fabric/internal/localstate"
	"github.com/CinarAksoy/Compute-Fabric/internal/outputrpc"
	"github.com/CinarAksoy/Compute-Fabric/internal/policy"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	"github.com/CinarAksoy/Compute-Fabric/internal/telemetry"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func defaultForegroundProbe() (string, bool) { return telemetry.ForegroundApp() }

const (
	rpcTimeout                   = 3 * time.Second
	cooldown                     = 2 * time.Second
	stopMargin                   = 5 * time.Second
	cleanupMargin                = time.Second
	defaultOwnerCheckpointGrace  = 4 * time.Second
	defaultManualCheckpointGrace = 15 * time.Second
)

type Worker struct {
	Client                                          pb.WorkerServiceClient
	OutputClient                                    outputrpc.Client
	Runner                                          execution.Runner
	Expires                                         time.Time
	Device                                          string
	Idle                                            *policy.IdleGate
	ActivityProbe                                   func() telemetry.Activity
	ForegroundProbe                                 func() (string, bool)
	Now                                             func() time.Time
	DefaultIdleOnly                                 bool
	DefaultIdleThreshold                            time.Duration
	DefaultCooldown                                 time.Duration
	AllocatableCPUCap                               uint32
	AllocatableMemoryMiBCap                         uint32
	DisableStatusWriter                             bool
	GPU                                             *telemetry.GPUInventory
	GPUExecutable                                   string
	BatchExecutable                                 string
	BatchExtraArgs                                  []string // Test-only pacing/barrier flags; never populated from job args.
	InventoryExecutable                             string
	AllowOwnerExec                                  bool
	Container                                       *execution.ContainerRunner
	Services                                        *ServiceSupervisor
	MaxSnapshotBytes                                uint64
	MaxArtifactBytes                                uint64
	HookAfterStaging                                func(ref *pb.AttemptRef, inputDir string) error // Test hook.
	HookFailArtifactUpload                          bool                                            // Test hook.
	CheckpointGrace                                 time.Duration
	ManualCheckpointGrace                           time.Duration
	activityRefresh                                 chan chan bool
	statusKick                                      chan struct{}
	containerCaps                                   atomic.Value // *pb.ContainerCapabilities
	connected, announcedReady, busy, denied, unsafe atomic.Bool
	activityProbeUnavailable                        atomic.Bool
	localPaused, localPauseCheckpoint               atomic.Bool
	quietHoursBlocked, appBlocked                   atomic.Bool
	localPauseReason                                atomic.Value // string
	policyError                                     atomic.Value // string
	effectiveIdle                                   atomic.Pointer[policy.IdleGate]
	localMu                                         sync.Mutex
	localInitialized                                atomic.Bool
	envPolicy                                       localcontrol.LocalPolicy
	activePolicy                                    localcontrol.LocalPolicy
	quietWindows                                    []policy.QuietWindow
	policySource                                    string
	policyDigest                                    [32]byte
	policyFileSeen                                  bool
	savedIdle                                       *policy.IdleGate
	supervisionMode                                 string
	workerStartedAt                                 time.Time
	activeJobMu                                     sync.Mutex
	activeJob                                       *localcontrol.ActiveJobSummary
	lastHeartbeat                                   atomic.Int64
	pauseTarget                                     atomic.Value
	cancelTarget                                    atomic.Value
	kick                                            chan struct{}
	lastAttempt                                     int64
}

type pendingCheckpoint struct {
	Request      []byte `json:"request"`
	JobID        string `json:"job_id"`
	AttemptID    string `json:"attempt_id"`
	NewManifest  string `json:"new_manifest"`
	PrevManifest string `json:"prev_manifest"`
}

func Stopped(dir string) bool {
	_, err := os.Stat(filepath.Join(dir, "stop"))
	return !os.IsNotExist(err)
}
func (w *Worker) hardBlocked(ctx context.Context) bool {
	return ctx.Err() != nil || Stopped(w.Runner.State) || w.denied.Load() || w.unsafe.Load() || !time.Now().Before(w.Expires)
}
func (w *Worker) blocked(ctx context.Context) bool {
	return w.hardBlocked(ctx) || !w.idleAllowed() || w.localPolicyBlocked()
}
func (w *Worker) idleAllowed() bool {
	g := w.currentIdle()
	return g == nil || g.Allowed(execution.Clock())
}
func (w *Worker) observeActivity() {
	g := w.currentIdle()
	if g == nil {
		return
	}
	probe := w.ActivityProbe
	if probe == nil {
		probe = telemetry.SampleActivity
	}
	start := execution.Clock()
	sample := probe()
	if execution.Clock()-start >= policy.ActivityFreshness {
		sample.Valid = false
	}
	w.activityProbeUnavailable.Store(!sample.Valid)
	g.Observe(start, sample)
}
func (w *Worker) monitorActivity(ctx context.Context) {
	ticker := time.NewTicker(policy.ActivityInterval)
	defer ticker.Stop()
	last := false
	poll := func() bool {
		if w.currentIdle() == nil {
			last = true
			return true
		}
		w.observeActivity()
		allowed := w.idleAllowed()
		if allowed != last {
			if !allowed {
				w.announcedReady.Store(false)
			}
			slog.Info("owner activity policy", "admission_allowed", allowed)
			w.notify()
			w.kickStatus()
			last = allowed
		}
		return allowed
	}
	poll()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			poll()
		case done := <-w.activityRefresh:
			done <- poll()
		}
	}
}
func (w *Worker) refreshActivity(ctx context.Context) bool {
	if w.currentIdle() == nil {
		return true
	}
	ctx, cancel := context.WithTimeout(ctx, policy.ActivityFreshness)
	defer cancel()
	done := make(chan bool, 1)
	select {
	case w.activityRefresh <- done:
	case <-ctx.Done():
		return false
	}
	select {
	case ok := <-done:
		return ok && w.idleAllowed()
	case <-ctx.Done():
		return false
	}
}
func (w *Worker) capabilities() *pb.Capabilities {
	c := telemetry.Capabilities(w.Runner.Configured())
	if w.AllocatableCPUCap > 0 && c.LogicalCpuCores > w.AllocatableCPUCap {
		c.LogicalCpuCores = w.AllocatableCPUCap
	}
	if w.AllocatableMemoryMiBCap > 0 && c.MemoryMib > w.AllocatableMemoryMiBCap {
		c.MemoryMib = w.AllocatableMemoryMiBCap
	}
	idleActive := w.currentIdle() != nil
	if idleActive {
		if c.LogicalCpuCores > 1 {
			c.LogicalCpuCores--
		}
		c.MemoryMib -= min(c.MemoryMib, 512)
	}
	if w.GPU != nil && idleActive && w.gpuRunner().Configured() {
		c.Gpu = w.GPU.Snapshot()
		if c.Os == pb.OperatingSystem_OPERATING_SYSTEM_WINDOWS && c.Architecture == pb.Architecture_ARCHITECTURE_AMD64 {
			c.SupportedCommands = append(c.SupportedCommands, &pb.CommandWorkspace{CommandId: "gpu_demo", WorkspaceId: "demo"})
		}
	}
	if w.BatchExecutable != "" && w.batchRunner().Configured() {
		c.Checkpoint = &pb.CheckpointCapabilities{
			Version:        scheduler.CheckpointMigrationVersion,
			FormatVersion:  scheduler.CheckpointFormatVersion,
			RuntimeVersion: scheduler.CheckpointRuntimeVersion,
		}
		c.SupportedCommands = append(c.SupportedCommands, &pb.CommandWorkspace{CommandId: "batch", WorkspaceId: "demo"})
	}
	if w.InventoryExecutable != "" && w.inventoryRunner().Configured() {
		c.Workspace = &pb.WorkspaceCapabilities{
			Version:          scheduler.WorkspaceVersion,
			MaxSnapshotBytes: w.maxSnapshotBytes(),
			MaxArtifactBytes: w.maxArtifactBytes(),
		}
		c.SupportedCommands = append(c.SupportedCommands, &pb.CommandWorkspace{CommandId: "inventory", WorkspaceId: "demo"})
	}
	if w.AllowOwnerExec && w.Runner.Configured() {
		if c.Workspace == nil {
			c.Workspace = &pb.WorkspaceCapabilities{
				Version:          scheduler.WorkspaceVersion,
				MaxSnapshotBytes: w.maxSnapshotBytes(),
				MaxArtifactBytes: w.maxArtifactBytes(),
			}
		}
		if c.Checkpoint == nil {
			c.Checkpoint = &pb.CheckpointCapabilities{
				Version:        scheduler.CheckpointMigrationVersion,
				FormatVersion:  scheduler.CheckpointFormatVersion,
				RuntimeVersion: scheduler.CheckpointRuntimeVersion,
			}
		}
		c.SupportedCommands = append(c.SupportedCommands, &pb.CommandWorkspace{CommandId: scheduler.CommandExec, WorkspaceId: "demo"})
	}
	if w.Container != nil && w.Container.Configured() {
		if cc, ok := w.containerCaps.Load().(*pb.ContainerCapabilities); ok && cc != nil && len(cc.Profiles) > 0 {
			if c.Workspace == nil {
				c.Workspace = &pb.WorkspaceCapabilities{
					Version:          scheduler.WorkspaceVersion,
					MaxSnapshotBytes: w.maxSnapshotBytes(),
					MaxArtifactBytes: w.maxArtifactBytes(),
				}
			}
			c.Container = cc
			c.SupportedCommands = append(c.SupportedCommands, &pb.CommandWorkspace{CommandId: scheduler.ProfileIDGoTest, WorkspaceId: "demo"})
		}
	}
	if w.Services != nil && !w.servicesWithdrawn() {
		if sc := w.Services.Capabilities(); sc != nil {
			c.Service = sc
		}
	}
	return c
}

// attachServices connects the service supervisor to this Worker's client,
// identity, live idle-only setting, and status notifications.
func (w *Worker) attachServices() {
	if w.Services.Client == nil {
		w.Services.Client = w.Client
	}
	if w.Services.StateDir == "" {
		w.Services.StateDir = w.Runner.State
	}
	if w.Services.Device == "" {
		w.Services.Device = w.Device
	}
	if w.Services.IdleOnlyFn == nil {
		// policy.json can enable idle-only at runtime; the supervisor applies
		// the same ALWAYS_ON refusal as at startup.
		w.Services.IdleOnlyFn = w.idleOnlyActive
	}
	if w.Services.OnDenied == nil {
		w.Services.OnDenied = func() {
			w.denied.Store(true)
			w.connected.Store(false)
			w.announcedReady.Store(false)
			w.kickStatus()
		}
	}
	if w.Services.OnCapsChanged == nil {
		w.Services.OnCapsChanged = func() {
			w.notify()
			w.kickStatus()
		}
	}
}

// servicesWithdrawn reports an owner stop, authority denial, or expired
// identity, after which the Worker stops advertising capabilities.service so
// the Controller places no new service on it. It deliberately ignores unsafe
// and runner readiness: a service-only Linux Worker is always BLOCKED for jobs.
func (w *Worker) servicesWithdrawn() bool {
	return Stopped(w.Runner.State) || w.denied.Load() || !time.Now().Before(w.Expires)
}
func (w *Worker) refreshContainerCapabilities(ctx context.Context) *pb.ContainerCapabilities {
	if w.Container == nil || !w.Container.Configured() {
		w.containerCaps.Store((*pb.ContainerCapabilities)(nil))
		return nil
	}
	runtimeName, ready, err := w.Container.Probe(ctx)
	if err != nil || len(ready) == 0 {
		w.containerCaps.Store((*pb.ContainerCapabilities)(nil))
		return nil
	}
	cc := &pb.ContainerCapabilities{
		Version: scheduler.ContainerVersion,
		Runtime: runtimeName,
	}
	for _, p := range ready {
		rev, rerr := p.Revision()
		if rerr != nil {
			continue
		}
		cc.Profiles = append(cc.Profiles, &pb.ExecutionProfileCapability{
			ProfileId:         p.ID,
			Version:           p.Version,
			Revision:          rev,
			TargetOs:          pb.OperatingSystem(pb.OperatingSystem_value["OPERATING_SYSTEM_"+p.TargetOS]),
			TargetArch:        pb.Architecture(pb.Architecture_value["ARCHITECTURE_"+p.TargetArch]),
			ImageDigest:       p.ImageDigest,
			MaxCpuCores:       p.MaxCPUCores,
			MaxMemoryMib:      p.MaxMemoryMiB,
			MaxTimeoutSeconds: p.MaxTimeoutSeconds,
			MaxPids:           p.MaxPIDs,
			MaxTmpMib:         p.TmpMiB,
		})
	}
	if len(cc.Profiles) == 0 {
		w.containerCaps.Store((*pb.ContainerCapabilities)(nil))
		return nil
	}
	w.containerCaps.Store(cc)
	return cc
}
func (w *Worker) monitorContainer(ctx context.Context) {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	lastCount := -1
	poll := func() {
		cc := w.refreshContainerCapabilities(ctx)
		n := 0
		if cc != nil {
			n = len(cc.Profiles)
		}
		if n != lastCount {
			lastCount = n
			slog.Info("container runtime probe", "ready_profiles", n)
			w.notify()
		}
	}
	poll()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			poll()
		}
	}
}
func (w *Worker) gpuRunner() execution.Runner {
	runner := w.Runner
	runner.Executable = w.GPUExecutable
	return runner
}
func (w *Worker) batchRunner() execution.Runner {
	runner := w.Runner
	runner.Executable = w.BatchExecutable
	return runner
}
func (w *Worker) inventoryRunner() execution.Runner {
	runner := w.Runner
	runner.Executable = w.InventoryExecutable
	return runner
}
func (w *Worker) available(ctx context.Context, busy bool) pb.Availability {
	return w.availability(ctx, busy, w.capabilities())
}
func (w *Worker) availability(ctx context.Context, busy bool, caps *pb.Capabilities) pb.Availability {
	connected := w.connected.Load() && execution.Clock()-time.Duration(w.lastHeartbeat.Load()) < scheduler.Freshness
	return policy.Availability(connected, w.blocked(ctx), w.Runner.Ready(), busy, caps)
}
func (w *Worker) notify() {
	select {
	case w.kick <- struct{}{}:
	default:
	}
}
func attemptKey(ref *pb.AttemptRef) string {
	if ref == nil {
		return ""
	}
	return fmt.Sprintf("%s:%s:%d", ref.JobId, ref.AttemptId, ref.FencingToken)
}
func (w *Worker) isPauseRequested(ref *pb.AttemptRef) bool {
	v, ok := w.pauseTarget.Load().(string)
	return ok && v != "" && v == attemptKey(ref)
}
func (w *Worker) isCancelRequested(ref *pb.AttemptRef) bool {
	v, ok := w.cancelTarget.Load().(string)
	return ok && v != "" && v == attemptKey(ref)
}
func (w *Worker) rpcError(err error) {
	if err == nil {
		return
	}
	switch status.Code(err) {
	case codes.Unauthenticated, codes.PermissionDenied:
		w.denied.Store(true)
		slog.Warn("Worker authority denied", "code", status.Code(err).String())
	}
	w.connected.Store(false)
	w.announcedReady.Store(false)
	w.notify()
}
func transient(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled, codes.Unknown, codes.Internal:
		return true
	}
	return false
}
func sleep(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}
func rpcContext(ctx context.Context, deadline time.Duration) (context.Context, context.CancelFunc) {
	remaining := deadline - execution.Clock()
	return context.WithTimeout(ctx, min(rpcTimeout, max(remaining, 0)))
}
func (w *Worker) heartbeat(ctx, ownerCtx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	changes := time.NewTicker(250 * time.Millisecond)
	defer changes.Stop()
	for {
		caps := w.capabilities()
		availability := w.availability(ownerCtx, w.busy.Load(), caps)
		start := execution.Clock()
		call, cancel := context.WithTimeout(ctx, rpcTimeout)
		reply, err := w.Client.Heartbeat(call, &pb.HeartbeatRequest{Capabilities: caps, Availability: availability})
		cancel()
		if err != nil {
			// Heartbeat failures are retried at the bounded cadence; avoid a tight loop.
			if status.Code(err) == codes.PermissionDenied || status.Code(err) == codes.Unauthenticated {
				if !w.denied.Swap(true) {
					slog.Warn("Worker heartbeat authority denied", "code", status.Code(err).String())
				}
			}
			w.connected.Store(false)
			w.announcedReady.Store(false)
		} else {
			w.lastHeartbeat.Store(int64(start))
			if target := reply.GetPauseRequestedAttempt(); target != nil {
				w.pauseTarget.Store(attemptKey(target))
			} else {
				w.pauseTarget.Store("")
			}
			if target := reply.GetCancelRequestedAttempt(); target != nil {
				w.cancelTarget.Store(attemptKey(target))
			} else {
				w.cancelTarget.Store("")
			}
			wasConnected := w.connected.Swap(true)
			w.announcedReady.Store(availability == pb.Availability_AVAILABILITY_READY)
			if !wasConnected {
				w.notify()
			}
		}
	wait:
		for {
			select {
			case <-ctx.Done():
				return
			case <-w.kick:
				break wait
			case <-ticker.C:
				break wait
			case <-changes.C:
				current := w.capabilities()
				state := w.availability(ownerCtx, w.busy.Load(), current)
				// Memory estimates vary constantly; send early for changes to admission,
				// and publish resource measurements on the regular heartbeat cadence.
				if state != availability || len(current.SupportedCommands) != len(caps.SupportedCommands) {
					break wait
				}
			}
		}
	}
}
func (w *Worker) attemptPath() string { return filepath.Join(w.Runner.State, "last-"+w.Device) }
func (w *Worker) pendingPath() string { return filepath.Join(w.Runner.State, "result-"+w.Device) }
func (w *Worker) pendingCheckpointPath() string {
	return filepath.Join(w.Runner.State, "checkpoint-"+w.Device)
}

func (w *Worker) Run(ctx context.Context) error {
	w.kick = make(chan struct{}, 1)
	w.pauseTarget.Store("")
	w.cancelTarget.Store("")
	w.containerCaps.Store((*pb.ContainerCapabilities)(nil))
	w.initLocalControl()
	if err := w.Runner.Recover(); err != nil {
		w.unsafe.Store(true)
		slog.Error("startup cleanup unavailable; admission blocked")
	}
	cr := w.Container
	if cr == nil {
		if _, err := os.Stat(filepath.Join(w.Runner.State, "active-container")); err == nil {
			cr = &execution.ContainerRunner{State: w.Runner.State, DeviceID: w.Device}
		}
	}
	if cr != nil {
		if cr.State == "" {
			cr.State = w.Runner.State
		}
		if cr.DeviceID == "" {
			cr.DeviceID = w.Device
		}
		if err := cr.Recover(ctx); err != nil {
			w.unsafe.Store(true)
			slog.Error("startup container cleanup unavailable; admission blocked", "error", err.Error())
		}
	}
	if data, err := os.ReadFile(w.attemptPath()); err == nil {
		n, e := strconv.ParseInt(string(data), 10, 64)
		if e != nil || n < 1 {
			return errors.New("invalid local attempt journal")
		}
		w.lastAttempt = n
	} else if !os.IsNotExist(err) {
		return err
	}
	hbCtx, cancel := context.WithCancel(context.Background())
	if w.GPU != nil {
		go w.GPU.Run(hbCtx)
	}
	if w.Container != nil && w.Container.Configured() {
		w.refreshContainerCapabilities(hbCtx)
		go w.monitorContainer(hbCtx)
	}
	w.evaluateLocalControl()
	localDone := make(chan struct{})
	go func() { defer close(localDone); w.monitorLocalControl(hbCtx) }()
	w.activityRefresh = make(chan chan bool)
	go w.monitorActivity(hbCtx)
	statusDone := make(chan struct{})
	go func() { defer close(statusDone); w.statusLoop(hbCtx, ctx) }()
	done := make(chan struct{})
	svcDone := make(chan struct{})
	// Outstanding reports or checkpoint commits are reconciled before admission is enabled.
	w.busy.Store(true)
	go func() { defer close(done); w.heartbeat(hbCtx, ctx) }()
	if w.Services != nil {
		w.attachServices()
		go func() {
			defer close(svcDone)
			if err := w.Services.Run(hbCtx); err != nil {
				slog.Error("service supervisor stopped with error", "error", err.Error())
			}
		}()
	} else {
		close(svcDone)
	}
	defer func() {
		cancel()
		<-svcDone
		<-done
		<-localDone
		<-statusDone
		w.publishStatus(ctx, true)
	}()
	w.notify()
	if data, err := os.ReadFile(w.pendingPath()); err == nil {
		var request pb.ReportResultRequest
		if proto.Unmarshal(data, &request) != nil || request.Attempt == nil || scheduler.ValidateResult(request.Result) != nil {
			return errors.New("invalid pending result journal")
		}
		if _, err := scheduler.ParseID(request.Attempt.JobId, 'J'); err != nil {
			return errors.New("invalid pending result job reference")
		}
		if _, err := scheduler.ParseID(request.Attempt.AttemptId, 'A'); err != nil || request.Attempt.FencingToken < 1 || request.Attempt.FencingToken > scheduler.MaxID {
			return errors.New("invalid pending result attempt reference")
		}
		if !w.unsafe.Load() && !w.sendResult(&request, ctx) {
			w.unsafe.Store(true)
			slog.Warn("pending result unresolved; restart to retry")
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	if data, err := os.ReadFile(w.pendingCheckpointPath()); err == nil {
		var pending pendingCheckpoint
		if json.Unmarshal(data, &pending) != nil || len(pending.Request) == 0 {
			return errors.New("invalid pending checkpoint journal")
		}
		var req pb.CommitCheckpointRequest
		if proto.Unmarshal(pending.Request, &req) != nil || req.Attempt == nil || req.Manifest == nil {
			return errors.New("invalid pending checkpoint request")
		}
		if !w.unsafe.Load() && !w.sendCheckpoint(&pending, &req, ctx) {
			w.unsafe.Store(true)
			slog.Warn("pending checkpoint unresolved; restart to retry")
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	w.busy.Store(false)
	w.notify()
	slog.Info("worker started", "device", w.Device, "supervision_mode", w.supervisionMode)
	for ctx.Err() == nil && !Stopped(w.Runner.State) {
		if w.blocked(ctx) || !w.announcedReady.Load() || w.available(ctx, false) != pb.Availability_AVAILABILITY_READY {
			if !sleep(ctx, 100*time.Millisecond) {
				break
			}
			continue
		}
		caps := w.capabilities()
		start := execution.Clock()
		call, cancel := context.WithTimeout(ctx, rpcTimeout)
		reply, err := w.Client.ClaimWork(call, &pb.ClaimWorkRequest{
			GpuVersion:        caps.GetGpu().GetVersion(),
			CheckpointVersion: caps.GetCheckpoint().GetVersion(),
			WorkspaceVersion:  caps.GetWorkspace().GetVersion(),
			ContainerVersion:  caps.GetContainer().GetVersion(),
			CancelVersion:     scheduler.CancelVersion,
		})
		cancel()
		if err != nil {
			w.rpcError(err)
		} else if offer := reply.GetOffer(); offer != nil {
			w.busy.Store(true)
			w.announcedReady.Store(false)
			w.notify()
			w.kickStatus()
			w.handle(ctx, offer, start)
			w.clearActiveJob()
			w.busy.Store(false)
			w.notify()
			w.kickStatus()
		} else if reply.GetNoWork().GetReason() == pb.NoWorkReason_NO_WORK_REASON_HEARTBEAT_STALE {
			w.notify()
		}
		if !sleep(ctx, cooldown) {
			break
		}
	}
	// The owner-stop marker and cancellation also apply during an active run.
	w.denied.Store(true)
	// Cancelling the supervisor tears down every managed service container
	// before it returns: after an owner stop it confirms them STOPPED, and on
	// a normal shutdown it keeps desired-RUNNING services journaled for the
	// next start (see ADR-010).
	cancel()
	<-svcDone
	<-done
	<-localDone
	<-statusDone
	// The job slot and service supervisor have halted, so the final snapshot
	// can confirm an emergency stop without waiting on the heartbeat below,
	// which takes a full RPC timeout when the Controller is unreachable.
	w.publishStatus(ctx, true)
	// denied is set, so this final BLOCKED heartbeat carries no service capability.
	call, stop := context.WithTimeout(context.Background(), rpcTimeout)
	_, _ = w.Client.Heartbeat(call, &pb.HeartbeatRequest{Capabilities: w.capabilities(), Availability: pb.Availability_AVAILABILITY_BLOCKED})
	stop()
	slog.Info("worker stopped", "device", w.Device)
	return nil
}
func (w *Worker) remember(n int64) bool {
	if err := localstate.Write(w.attemptPath(), []byte(strconv.FormatInt(n, 10))); err != nil {
		w.unsafe.Store(true)
		slog.Error("cannot persist launch decision")
		return false
	}
	w.lastAttempt = n
	return true
}
func (w *Worker) decline(ref *pb.AttemptRef, reason pb.DeclineReason) {
	w.declineWithDetail(ref, reason, "")
}
func (w *Worker) declineWithDetail(ref *pb.AttemptRef, reason pb.DeclineReason, detail string) {
	confirmed := true
	request := &pb.RejectAttemptRequest{Attempt: ref, ConfirmedNeverLaunched: &confirmed, Reason: reason}
	if detail != "" {
		if len(detail) > 128 {
			detail = detail[:128]
		}
		request.Detail = &detail
	}
	deadline := execution.Clock() + 10*time.Second
	for execution.Clock() < deadline {
		call, cancel := rpcContext(context.Background(), deadline)
		_, err := w.Client.RejectAttempt(call, request)
		cancel()
		if err == nil {
			return
		}
		w.rpcError(err)
		if !transient(err) {
			slog.Warn("decline rejected", "code", status.Code(err).String())
			return
		}
		time.Sleep(time.Second)
	}
}
func grantDeadline(start time.Duration, g *pb.LeaseGrant, maximum time.Duration) time.Duration {
	if g == nil || g.ExpiresAt == nil || g.ExpiresAt.CheckValid() != nil || g.RemainingMs == 0 || time.Duration(g.RemainingMs)*time.Millisecond > maximum {
		return 0
	}
	return start + time.Duration(g.RemainingMs)*time.Millisecond
}
func (w *Worker) validJob(ctx context.Context, j *pb.JobSpec, selected string) bool {
	maxTimeout := uint32(300)
	if j != nil && j.CommandId == scheduler.CommandExec {
		maxTimeout = scheduler.MaxExecTimeoutSeconds
	}
	if w.available(ctx, false) != pb.Availability_AVAILABILITY_READY || !policy.Matches(j, w.jobCapabilities(), selected) || j.TimeoutSeconds < 1 || j.TimeoutSeconds > maxTimeout {
		return false
	}
	switch j.CommandId {
	case "gpu_demo":
		if w.currentIdle() == nil || w.GPU == nil || !w.gpuRunner().Ready() {
			return false
		}
		_, _, err := demo.GPUArguments(j.Arguments)
		return err == nil
	case "batch":
		if w.BatchExecutable == "" || !w.batchRunner().Ready() || j.CheckpointPolicy == nil {
			return false
		}
		_, err := demo.BatchArguments(j.Arguments)
		return err == nil
	case "inventory":
		if w.InventoryExecutable == "" || !w.inventoryRunner().Ready() || j.Snapshot == nil || len(j.Arguments) != 0 {
			return false
		}
		return scheduler.ValidSHA256(j.Snapshot.ManifestDigest)
	case scheduler.CommandExec:
		if !w.AllowOwnerExec || !w.Runner.Ready() || j.ExecutionProfile != nil || j.Requirements.GetGpu() != nil || !scheduler.ValidExecArguments(j.Arguments) {
			return false
		}
		if j.Snapshot != nil && !scheduler.ValidSHA256(j.Snapshot.ManifestDigest) {
			return false
		}
		return true
	case scheduler.ProfileIDGoTest:
		if w.Container == nil || !w.Container.Configured() || j.Snapshot == nil || j.ExecutionProfile == nil || len(j.Arguments) != 0 {
			return false
		}
		if !scheduler.ValidSHA256(j.Snapshot.ManifestDigest) {
			return false
		}
		ep := j.ExecutionProfile
		_, ok := w.Container.FindProfile(ep.ProfileId, ep.Version, ep.Revision, scheduler.OS(ep.TargetOs), scheduler.Arch(ep.TargetArch))
		return ok
	default:
		_, err := demo.Sum(j.Arguments)
		return err == nil
	}
}

// jobCapabilities is the capacity left for a job beside the services this
// Worker has journaled. The Controller subtracts its own view of the service
// reservations; this local recheck holds even when that view is stale.
func (w *Worker) jobCapabilities() *pb.Capabilities {
	caps := w.capabilities()
	cpu, mem := w.Services.Reservations()
	return scheduler.SubtractServiceCapacity(caps, cpu, mem)
}

func (w *Worker) refreshJob(ctx context.Context, j *pb.JobSpec, selected string) bool {
	if !w.validJob(ctx, j, selected) {
		return false
	}
	if j.CommandId == "gpu_demo" && !w.GPU.Refresh(ctx) {
		return false
	}
	if j.CommandId == scheduler.ProfileIDGoTest && w.refreshContainerCapabilities(ctx) == nil {
		return false
	}
	return w.validJob(ctx, j, selected)
}

func (w *Worker) verifyResumeCheckpoint(j *pb.JobSpec, cp *pb.CheckpointRef) (string, error) {
	if cp == nil {
		return "", nil
	}
	sourceDeviceID := w.Device
	if cp.DeviceId != w.Device {
		if cp.GetStorageMode() != pb.CheckpointStorageMode_CHECKPOINT_STORAGE_MODE_DURABLE_CONTROLLER || !cp.GetPortable() {
			return "", errors.New("checkpoint belongs to different device")
		}
		sourceDeviceID = cp.DeviceId
	}
	total, expectedInputDigest, opaque, err := checkpointJobExpectations(j, cp.TotalRecords)
	if err != nil {
		return "", err
	}
	if cp.TotalRecords != total || cp.InputDigest != expectedInputDigest {
		return "", errors.New("checkpoint input mismatch")
	}
	jobDir, err := checkpoint.JobDir(w.Runner.Workspace, cp.JobId)
	if err != nil {
		return "", errors.New("checkpoint workspace missing")
	}
	manifestName := checkpoint.ManifestFilename(cp.Generation)
	processed := cp.ProcessedRecords
	_, _, _, err = checkpoint.VerifyManifest(jobDir, "manifests", manifestName, checkpoint.Binding{
		FormatVersion:    cp.FormatVersion,
		RuntimeVersion:   cp.RuntimeVersion,
		JobID:            cp.JobId,
		SourceAttemptID:  cp.SourceAttemptId,
		DeviceID:         sourceDeviceID,
		TotalRecords:     total,
		InputDigest:      cp.InputDigest,
		ManifestDigest:   cp.ManifestDigest,
		Generation:       cp.Generation,
		ProcessedRecords: &processed,
		OpaqueSegments:   opaque,
	})
	if err != nil {
		return "", err
	}
	return manifestName, nil
}

func sanitizeDetail(err error) string {
	if err == nil {
		return "CHECKPOINT_UNAVAILABLE"
	}
	s := strings.Map(func(r rune) rune {
		if r >= 0x20 && r <= 0x7e {
			return r
		}
		return ' '
	}, err.Error())
	s = strings.TrimSpace(s)
	if s == "" {
		return "CHECKPOINT_UNAVAILABLE"
	}
	if len(s) > 128 {
		s = s[:128]
	}
	return s
}

func (w *Worker) handle(ctx context.Context, offer *pb.WorkOffer, start time.Duration) {
	ref := offer.Attempt
	if ref == nil || ref.FencingToken < 1 || ref.FencingToken > scheduler.MaxID {
		return
	}
	n, err := scheduler.ParseID(ref.AttemptId, 'A')
	if err != nil {
		return
	}
	if _, err = scheduler.ParseID(ref.JobId, 'J'); err != nil {
		return
	}
	if n <= w.lastAttempt {
		slog.Warn("previous local attempt ignored", "attempt", ref.AttemptId)
		return
	}
	offerEnd := grantDeadline(start, offer.Offer, scheduler.OfferDuration)
	selected := offer.GetSelectedGpuId()
	if selected != "" && !scheduler.ValidGPUId(selected) {
		return
	}
	resume := offer.GetResumeCheckpoint()
	var resumeManifest string
	var resumeID *string
	if resume != nil {
		if offer.Job.GetCommandId() != "batch" && (offer.Job.GetCommandId() != scheduler.CommandExec || offer.Job.GetCheckpointPolicy() == nil) {
			return
		}
		var name string
		var verifyErr error
		if resume.GetDeviceId() != w.Device {
			if resume.GetStorageMode() != pb.CheckpointStorageMode_CHECKPOINT_STORAGE_MODE_DURABLE_CONTROLLER || !resume.GetPortable() {
				verifyErr = errors.New("cross-device checkpoint is not durable and portable")
			} else {
				name, verifyErr = w.downloadAndVerifyCheckpoint(ctx, ref, offer.Job, resume, offerEnd)
			}
		} else {
			name, verifyErr = w.verifyResumeCheckpoint(offer.Job, resume)
		}
		if verifyErr != nil {
			slog.Warn("resume checkpoint unavailable before accept", "attempt", ref.AttemptId, "checkpoint", resume.CheckpointId, "error", verifyErr.Error())
			if w.remember(n) {
				w.declineWithDetail(ref, pb.DeclineReason_DECLINE_REASON_CHECKPOINT_UNAVAILABLE, sanitizeDetail(verifyErr))
			}
			return
		}
		resumeManifest = name
		id := resume.CheckpointId
		resumeID = &id
	}
	var snapshotID *string
	if snap := offer.Job.GetSnapshot(); snap != nil {
		id := snap.SnapshotId
		snapshotID = &id
	}
	var profileRev, imageDigest *string
	if ep := offer.Job.GetExecutionProfile(); ep != nil {
		rev := ep.Revision
		profileRev = &rev
	}
	if img := offer.GetSelectedImageDigest(); img != "" {
		imageDigest = &img
	}
	reason := pb.DeclineReason_DECLINE_REASON_LOCAL_POLICY
	var deadline, grantStart time.Duration
	var manualPause atomic.Bool
	var cancelRequested atomic.Bool
	for execution.Clock() < offerEnd && w.refreshJob(ctx, offer.Job, selected) {
		grantStart = execution.Clock()
		call, cancel := rpcContext(ctx, offerEnd)
		ack, err := w.Client.AcceptAttempt(call, &pb.AcceptAttemptRequest{
			Attempt:            ref,
			SelectedGpuId:      offer.SelectedGpuId,
			ResumeCheckpointId: resumeID,
			SnapshotId:         snapshotID,
			ProfileRevision:    profileRev,
			ImageDigest:        imageDigest,
		})
		cancel()
		if err == nil {
			deadline = grantDeadline(grantStart, ack.Grant, scheduler.LeaseDuration) - stopMargin
			if ack.GetPauseRequested() {
				manualPause.Store(true)
			}
			reason = pb.DeclineReason_DECLINE_REASON_GRANT_TOO_LATE
			break
		}
		// The prior successful claim establishes connectivity for a safe accept replay.
		// Transport ambiguity cannot authorize launch; retry only the same reference.
		if !transient(err) {
			w.rpcError(err)
			break
		}
		if !sleep(ctx, time.Second) {
			break
		}
	}
	if deadline <= execution.Clock()+cleanupMargin || execution.Clock() >= offerEnd || !w.validJob(ctx, offer.Job, selected) {
		if !w.idleAllowed() {
			reason = pb.DeclineReason_DECLINE_REASON_LOCAL_POLICY
		} else if offer.Job.GetCommandId() == scheduler.ProfileIDGoTest && w.Container != nil {
			if _, _, perr := w.Container.Probe(ctx); errors.Is(perr, execution.ErrProfileUnavailable) {
				reason = pb.DeclineReason_DECLINE_REASON_PROFILE_UNAVAILABLE
			} else if perr != nil {
				reason = pb.DeclineReason_DECLINE_REASON_RUNTIME_UNAVAILABLE
			}
		} else if selected != "" && !policy.Matches(offer.Job, w.capabilities(), selected) {
			reason = pb.DeclineReason_DECLINE_REASON_RESOURCES_UNAVAILABLE
		}
		if w.remember(n) {
			w.decline(ref, reason)
		}
		return
	}
	if !w.remember(n) {
		w.decline(ref, pb.DeclineReason_DECLINE_REASON_OTHER)
		return
	}
	var liveUntil atomic.Int64
	liveUntil.Store(int64(deadline))
	traceID := offer.GetTraceId()
	slog.Info("lease accepted", "attempt", ref.AttemptId, "job", ref.JobId, "trace_id", traceID, "safe_ms", (deadline - execution.Clock()).Milliseconds())
	runCtx, cancel := context.WithCancel(ctx)
	renewed := make(chan struct{})
	isBatch := offer.Job.GetCommandId() == "batch"
	isInventory := offer.Job.GetCommandId() == "inventory"
	isExec := offer.Job.GetCommandId() == scheduler.CommandExec
	hasCheckpoint := isBatch || (isExec && offer.Job.GetCheckpointPolicy() != nil)
	isGoTest := offer.Job.GetCommandId() == scheduler.ProfileIDGoTest
	go func() {
		defer close(renewed)
		w.renew(runCtx, ref, grantStart, &liveUntil, &manualPause, &cancelRequested)
	}()
	var stopRenewOnce sync.Once
	stopRenew := func() {
		stopRenewOnce.Do(func() {
			cancel()
			<-renewed
		})
	}
	defer stopRenew()

	initProgress := ""
	if resume != nil {
		initProgress = fmt.Sprintf("%d/%d", resume.ProcessedRecords, resume.TotalRecords)
	}
	w.setActiveJob(ref.JobId, ref.AttemptId, offer.Job.GetCommandId(), initProgress)
	defer w.clearActiveJob()

	var ownerInterrupted atomic.Bool
	if isGoTest {
		w.handleGoTest(ctx, runCtx, cancel, renewed, offer, ref, &liveUntil, &ownerInterrupted, &cancelRequested)
		return
	}
	var checkpointUnavailable atomic.Bool
	var checkpointUnavailableDetail atomic.Value
	checkpointUnavailableDetail.Store("")
	var pauseCause atomic.Value
	pauseCause.Store("")

	var runner execution.Runner
	var args []string
	var layout checkpoint.Layout
	var execStateDir string
	var staged attemptWorkspace
	var stagingMS uint64
	if isBatch {
		var layoutErr error
		layout, layoutErr = checkpoint.PrepareLayout(w.Runner.Workspace, ref.JobId, ref.AttemptId)
		if layoutErr != nil {
			cancel()
			<-renewed
			w.decline(ref, pb.DeclineReason_DECLINE_REASON_OTHER)
			return
		}
		runner = w.batchRunner()
		runner.Workspace = layout.StageDir
		args = []string{
			"--total", offer.Job.Arguments[0],
			"--job-id", ref.JobId,
			"--attempt-id", ref.AttemptId,
			"--device-id", w.Device,
			"--job-dir", layout.JobDir,
			"--request-file", layout.RequestFile,
			"--stage-dir", layout.StageDir,
		}
		if resume != nil {
			args = append(args,
				"--resume-manifest", resumeManifest,
				"--resume-digest", resume.ManifestDigest,
				"--resume-generation", strconv.FormatUint(uint64(resume.Generation), 10),
				"--resume-device-id", resume.DeviceId,
			)
		}
		if len(w.BatchExtraArgs) > 0 {
			args = append(args, w.BatchExtraArgs...)
		}
	} else if isExec {
		if offer.Job.Snapshot != nil {
			stageStart := execution.Clock()
			var stageErr error
			staged, stageErr = w.stageSnapshot(runCtx, ref, offer.Job.Snapshot, &liveUntil, &ownerInterrupted)
			if stageErr != nil {
				slog.Warn("snapshot staging failed before exec launch", "attempt", ref.AttemptId, "error", stageErr.Error())
				if ownerInterrupted.Load() && w.currentIdle() != nil {
					w.currentIdle().Reset(execution.Clock())
				}
				cancel()
				<-renewed
				declineReason := pb.DeclineReason_DECLINE_REASON_STAGING_FAILED
				if ownerInterrupted.Load() || !w.idleAllowed() {
					declineReason = pb.DeclineReason_DECLINE_REASON_LOCAL_POLICY
				}
				w.declineWithDetail(ref, declineReason, sanitizeDetail(stageErr))
				return
			}
			stagingMS = uint64(max((execution.Clock() - stageStart).Milliseconds(), 0))
		} else {
			var prepErr error
			staged, prepErr = prepareAttemptWorkspace(w.Runner.Workspace, ref.AttemptId)
			if prepErr != nil {
				cancel()
				<-renewed
				w.decline(ref, pb.DeclineReason_DECLINE_REASON_OTHER)
				return
			}
		}
		extraEnv := map[string]string{
			"FABRIC_JOB_ID":     ref.JobId,
			"FABRIC_ATTEMPT_ID": ref.AttemptId,
			"FABRIC_DEVICE_ID":  w.Device,
		}
		if hasCheckpoint {
			var layoutErr error
			layout, layoutErr = checkpoint.PrepareLayout(w.Runner.Workspace, ref.JobId, ref.AttemptId)
			if layoutErr != nil {
				staged.Cleanup()
				cancel()
				<-renewed
				w.decline(ref, pb.DeclineReason_DECLINE_REASON_OTHER)
				return
			}
			execStateDir = filepath.Join(layout.AttemptDir, "state")
			if mkErr := os.MkdirAll(execStateDir, 0700); mkErr != nil {
				checkpoint.RemoveAttemptDir(layout.JobDir, ref.AttemptId)
				staged.Cleanup()
				cancel()
				<-renewed
				w.decline(ref, pb.DeclineReason_DECLINE_REASON_OTHER)
				return
			}
			if resume != nil {
				snapDigest := ""
				if offer.Job.Snapshot != nil {
					snapDigest = offer.Job.Snapshot.ManifestDigest
				}
				processed := resume.ProcessedRecords
				restErr := checkpoint.RestoreStateDir(layout.JobDir, resumeManifest, execStateDir, checkpoint.Binding{
					FormatVersion:    resume.FormatVersion,
					RuntimeVersion:   resume.RuntimeVersion,
					JobID:            resume.JobId,
					SourceAttemptID:  resume.SourceAttemptId,
					DeviceID:         resume.DeviceId,
					TotalRecords:     resume.TotalRecords,
					InputDigest:      scheduler.ExecInputDigest(offer.Job.Arguments, snapDigest),
					ManifestDigest:   resume.ManifestDigest,
					Generation:       resume.Generation,
					ProcessedRecords: &processed,
					OpaqueSegments:   true,
				})
				if restErr != nil {
					checkpoint.RemoveAttemptDir(layout.JobDir, ref.AttemptId)
					staged.Cleanup()
					cancel()
					<-renewed
					w.declineWithDetail(ref, pb.DeclineReason_DECLINE_REASON_CHECKPOINT_UNAVAILABLE, sanitizeDetail(restErr))
					return
				}
			}
			nextGen := uint32(1)
			if resume != nil {
				nextGen = resume.Generation + 1
			}
			extraEnv["FABRIC_CHECKPOINT_REQUEST_FILE"] = layout.RequestFile
			extraEnv["FABRIC_CHECKPOINT_STATE_DIR"] = execStateDir
			extraEnv["FABRIC_CHECKPOINT_GENERATION"] = strconv.FormatUint(uint64(nextGen), 10)
			extraEnv["FABRIC_CHECKPOINT_EXIT_CODE"] = strconv.Itoa(checkpoint.ExitCodeCheckpointed)
		}
		resolvedExe, resErr := execution.ResolveExecBinary(offer.Job.Arguments[0], staged.Input)
		if resErr != nil {
			stopRenew()
			if hasCheckpoint {
				checkpoint.RemoveAttemptDir(layout.JobDir, ref.AttemptId)
			}
			staged.Cleanup()
			detail := sanitizeDetail(errors.New(localcontrol.SanitizeError(resErr.Error())))
			emptyFalse := false
			report := &pb.ReportResultRequest{
				Attempt: ref,
				Result: &pb.Result{
					Outcome:       pb.ResultOutcome_RESULT_OUTCOME_START_FAILED,
					FailureDetail: &detail,
					Stdout:        &pb.CapturedOutput{Data: []byte{}, Truncated: &emptyFalse},
					Stderr:        &pb.CapturedOutput{Data: []byte{}, Truncated: &emptyFalse},
				},
				Timings: &pb.AttemptTimings{StagingMs: stagingMS},
			}
			if data, merr := proto.Marshal(report); merr == nil && localstate.Write(w.pendingPath(), data) == nil {
				if !w.sendResult(report, ctx) {
					w.unsafe.Store(true)
				}
			} else {
				w.unsafe.Store(true)
			}
			return
		}
		runner = w.Runner
		runner.Executable = resolvedExe
		runner.Workspace = staged.Input
		runner.Env = execution.CleanExecEnv(staged.Input, staged.Scratch, staged.Output, extraEnv)
		args = offer.Job.Arguments[1:]
	} else if isInventory {
		stageStart := execution.Clock()
		var stageErr error
		staged, stageErr = w.stageSnapshot(runCtx, ref, offer.Job.Snapshot, &liveUntil, &ownerInterrupted)
		if stageErr != nil {
			slog.Warn("snapshot staging failed before launch", "attempt", ref.AttemptId, "error", stageErr.Error())
			if ownerInterrupted.Load() && w.currentIdle() != nil {
				w.currentIdle().Reset(execution.Clock())
			}
			cancel()
			<-renewed
			declineReason := pb.DeclineReason_DECLINE_REASON_STAGING_FAILED
			if ownerInterrupted.Load() || !w.idleAllowed() {
				declineReason = pb.DeclineReason_DECLINE_REASON_LOCAL_POLICY
			}
			w.declineWithDetail(ref, declineReason, sanitizeDetail(stageErr))
			return
		}
		stagingMS = uint64(max((execution.Clock() - stageStart).Milliseconds(), 0))
		runner = w.inventoryRunner()
		runner.Workspace = staged.Scratch
		args = []string{
			"--input", staged.Input,
			"--output", staged.Output,
			"--job-id", ref.JobId,
			"--attempt-id", ref.AttemptId,
			"--snapshot-id", offer.Job.Snapshot.SnapshotId,
			"--manifest-digest", offer.Job.Snapshot.ManifestDigest,
		}
	} else {
		runner, args = w.Runner, offer.Job.Arguments
		if selected != "" {
			runner = w.gpuRunner()
			args = append(append([]string(nil), args...), selected, strconv.FormatUint(uint64(offer.Job.Requirements.Gpu.MinVramMib), 10))
		}
	}

	guard := execution.Guard{
		Launch: func() bool {
			if cancelRequested.Load() || w.isCancelRequested(ref) {
				cancelRequested.Store(true)
				return false
			}
			if !w.refreshActivity(ctx) {
				ownerInterrupted.Store(true)
				return false
			}
			valid := w.refreshJob(ctx, offer.Job, selected)
			if valid && selected != "" {
				valid = w.refreshActivity(ctx) && w.validJob(ctx, offer.Job, selected)
			}
			if valid && hasCheckpoint && resume != nil {
				if _, err := w.verifyResumeCheckpoint(offer.Job, resume); err != nil {
					checkpointUnavailable.Store(true)
					checkpointUnavailableDetail.Store(sanitizeDetail(err))
					return false
				}
			}
			if !w.idleAllowed() {
				ownerInterrupted.Store(true)
			}
			return valid
		},
		Continue: func() bool {
			if cancelRequested.Load() || w.isCancelRequested(ref) {
				cancelRequested.Store(true)
				return false
			}
			if hasCheckpoint {
				// Hard stops (emergency stop, auth denial, cert expiry, lease deadline)
				// immediately terminate even during a cooperative save.
				return !w.hardBlocked(ctx) && execution.Clock()+cleanupMargin < time.Duration(liveUntil.Load())
			}
			if !w.idleAllowed() || w.localInterruptsRunning() {
				ownerInterrupted.Store(true)
			}
			return !w.hardBlocked(ctx) && w.idleAllowed() && !w.localInterruptsRunning() && execution.Clock()+cleanupMargin < time.Duration(liveUntil.Load())
		},
	}

	var checkpointSignalAt atomic.Int64
	if hasCheckpoint {
		ownerGrace := w.CheckpointGrace
		if ownerGrace <= 0 {
			ownerGrace = defaultOwnerCheckpointGrace
		}
		manualGrace := w.ManualCheckpointGrace
		if manualGrace <= 0 {
			manualGrace = defaultManualCheckpointGrace
		}
		guard.CheckpointFile = layout.RequestFile
		guard.CheckpointRequested = func() (string, time.Duration, bool) {
			if !w.idleAllowed() || w.localInterruptsRunning() {
				ownerInterrupted.Store(true)
				pauseCause.Store("OWNER_ACTIVITY")
				return "OWNER_ACTIVITY", ownerGrace, true
			}
			if manualPause.Load() || w.isPauseRequested(ref) {
				pauseCause.Store("MANUAL")
				return "MANUAL", manualGrace, true
			}
			return "", 0, false
		}
		guard.OnCheckpointSignal = func(reason string) {
			checkpointSignalAt.CompareAndSwap(0, int64(execution.Clock()))
			pr := pb.PauseReason_PAUSE_REASON_OWNER_ACTIVITY
			if reason == "MANUAL" {
				pr = pb.PauseReason_PAUSE_REASON_MANUAL
			}
			call, stopCall := context.WithTimeout(runCtx, rpcTimeout)
			defer stopCall()
			_, err := w.Client.BeginCheckpoint(call, &pb.BeginCheckpointRequest{Attempt: ref, Reason: pr})
			if err != nil {
				slog.Warn("begin checkpoint RPC failed; continuing local save", "attempt", ref.AttemptId, "trace_id", traceID, "code", status.Code(err).String())
			} else {
				slog.Info("checkpoint acknowledged by controller", "attempt", ref.AttemptId, "trace_id", traceID, "reason", reason)
			}
		}
	}

	streamer := newOutputStreamer(runCtx, w.OutputClient, ref)
	if streamer != nil {
		guard.OnStdout = func(p []byte) { streamer.Write("stdout", p) }
		guard.OnStderr = func(p []byte) { streamer.Write("stderr", p) }
	}
	runStart := execution.Clock()
	outcome, err := runner.Run(runCtx, args, ref.AttemptId, time.Duration(offer.Job.TimeoutSeconds)*time.Second, guard)
	if streamer != nil {
		streamer.Close()
	}
	runEnd := execution.Clock()
	runtimeMS := uint64(max((runEnd - runStart).Milliseconds(), 0))
	var checkpointMS uint64
	if sigAt := checkpointSignalAt.Load(); sigAt > 0 && runEnd > time.Duration(sigAt) {
		checkpointMS = uint64(max((runEnd - time.Duration(sigAt)).Milliseconds(), 0))
	}
	if ownerInterrupted.Load() && w.currentIdle() != nil {
		w.currentIdle().Reset(execution.Clock())
	}
	if errors.Is(err, execution.ErrNotLaunched) {
		cancel()
		<-renewed
		if hasCheckpoint {
			checkpoint.RemoveAttemptDir(layout.JobDir, ref.AttemptId)
		}
		if isInventory || isExec {
			staged.Cleanup()
		}
		if checkpointUnavailable.Load() {
			detail, _ := checkpointUnavailableDetail.Load().(string)
			w.declineWithDetail(ref, pb.DeclineReason_DECLINE_REASON_CHECKPOINT_UNAVAILABLE, detail)
			return
		}
		if cancelRequested.Load() {
			w.decline(ref, pb.DeclineReason_DECLINE_REASON_JOB_CANCELLED)
			return
		}
		reason := pb.DeclineReason_DECLINE_REASON_LOCAL_POLICY
		if selected != "" && w.idleAllowed() {
			reason = pb.DeclineReason_DECLINE_REASON_RESOURCES_UNAVAILABLE
		}
		w.decline(ref, reason)
		return
	}
	if err != nil {
		cancel()
		<-renewed
		if isInventory || isExec {
			staged.Cleanup()
		}
		w.unsafe.Store(true)
		slog.Error("process cleanup uncertain; admission blocked", "attempt", ref.AttemptId)
		return
	}

	// Keep the lease active while uploading bounded declared outputs for
	// snapshot-backed and owner-exec jobs, then clean up the private attempt dir.
	if isInventory || isExec {
		succeeded := outcome.Outcome == pb.ResultOutcome_RESULT_OUTCOME_EXITED && outcome.GetExitCode() == 0
		isCheckpointedExec := isExec && hasCheckpoint && outcome.Outcome == pb.ResultOutcome_RESULT_OUTCOME_EXITED && outcome.GetExitCode() == int32(checkpoint.ExitCodeCheckpointed)
		if outcome.Outcome == pb.ResultOutcome_RESULT_OUTCOME_EXITED && !isCheckpointedExec {
			arts, uploadErr := w.uploadDeclaredArtifacts(runCtx, ref, offer.Job.CommandId, staged.Output, succeeded, &liveUntil)
			if uploadErr != nil {
				slog.Error("artifact upload failed", "attempt", ref.AttemptId, "error", uploadErr.Error())
				if succeeded && isInventory {
					// A failed required upload must never produce a SUCCEEDED job.
					outcome.Outcome = pb.ResultOutcome_RESULT_OUTCOME_TRANSFER_FAILED
					outcome.ExitCode = nil
					detail := sanitizeDetail(uploadErr)
					outcome.FailureDetail = &detail
				}
			} else if len(arts) > 0 {
				outcome.Artifacts = arts
			}
		}
		staged.Cleanup()
	}
	// Cooperative checkpoint path for batch and checkpointed owner exec jobs.
	// Keep runCtx and lease renewal active into handleCheckpointExit when durable migration upload is enabled.
	if hasCheckpoint && outcome.Outcome == pb.ResultOutcome_RESULT_OUTCOME_EXITED && outcome.GetExitCode() == int32(checkpoint.ExitCodeCheckpointed) {
		var execSummary *checkpoint.Summary
		if isExec {
			snapDigest := ""
			if offer.Job.Snapshot != nil {
				snapDigest = offer.Job.Snapshot.ManifestDigest
			}
			packed, packErr := checkpoint.PackStateDir(
				layout.JobDir,
				execStateDir,
				ref.JobId,
				ref.AttemptId,
				w.Device,
				scheduler.ExecInputDigest(offer.Job.Arguments, snapDigest),
				resumeManifest,
			)
			if packErr != nil {
				stopRenew()
				slog.Error("exec checkpoint state packaging failed", "attempt", ref.AttemptId, "error", packErr.Error())
				w.discardUncommittedCheckpoint(layout.JobDir, ref.AttemptId, resumeManifest)
				w.failAttempt(ctx, ref, outcome, pauseCause.Load().(string) == "OWNER_ACTIVITY")
				return
			}
			execSummary = &packed
		}
		w.handleCheckpointExit(ctx, runCtx, stopRenew, &liveUntil, ref, offer.Job, layout, resumeManifest, outcome, execSummary, pauseCause.Load().(string), &pb.AttemptTimings{
			StagingMs:    stagingMS,
			RuntimeMs:    runtimeMS,
			CheckpointMs: checkpointMS,
		})
		return
	}
	stopRenew()

	if isExec && hasCheckpoint {
		keep := []string{}
		if resumeManifest != "" {
			keep = append(keep, resumeManifest)
		}
		if outcome.Outcome == pb.ResultOutcome_RESULT_OUTCOME_EXITED && outcome.GetExitCode() == 0 {
			keep = nil
		}
		_ = checkpoint.PruneUnreferenced(layout.JobDir, keep)
		checkpoint.RemoveAttemptDir(layout.JobDir, ref.AttemptId)
	}
	if isBatch {
		// On normal completion or failure, clean up unreferenced attempt files
		// while preserving either output/final-manifest.json or the last committed generation.
		keep := []string{}
		if resumeManifest != "" {
			keep = append(keep, resumeManifest)
		}
		if outcome.Outcome == pb.ResultOutcome_RESULT_OUTCOME_EXITED && outcome.GetExitCode() == 0 {
			total, _ := demo.BatchArguments(offer.Job.Arguments)
			if _, _, verifyErr := checkpoint.VerifyFinalOutput(layout.JobDir, checkpoint.Binding{
				FormatVersion:  checkpoint.FormatVersion,
				RuntimeVersion: checkpoint.RuntimeVersion,
				JobID:          ref.JobId,
				DeviceID:       w.Device,
				TotalRecords:   total,
				InputDigest:    demo.BatchInputDigest(total),
			}); verifyErr != nil {
				slog.Error("final batch output verification failed", "attempt", ref.AttemptId, "error", verifyErr.Error())
				code := int32(1)
				outcome.ExitCode = &code
			} else {
				// Final output verified; older checkpoint manifests can be pruned after completion.
				keep = nil
			}
		}
		_ = checkpoint.PruneUnreferenced(layout.JobDir, keep)
		checkpoint.RemoveAttemptDir(layout.JobDir, ref.AttemptId)
	}

	if cancelRequested.Load() && outcome.Outcome == pb.ResultOutcome_RESULT_OUTCOME_LOCAL_STOP {
		outcome.Outcome = pb.ResultOutcome_RESULT_OUTCOME_CANCELLED
		outcome.ExitCode = nil
		outcome.LocalStopReason = nil
	} else if ownerInterrupted.Load() && outcome.Outcome == pb.ResultOutcome_RESULT_OUTCOME_LOCAL_STOP {
		outcome.LocalStopReason = proto.String("OWNER_ACTIVITY")
	}
	report := &pb.ReportResultRequest{
		Attempt: ref,
		Result:  outcome,
		Timings: &pb.AttemptTimings{
			StagingMs:    stagingMS,
			RuntimeMs:    runtimeMS,
			CheckpointMs: checkpointMS,
		},
	}
	data, err := proto.Marshal(report)
	if err != nil || localstate.Write(w.pendingPath(), data) != nil {
		w.unsafe.Store(true)
		slog.Error("result journal unavailable")
		return
	}
	if !w.sendResult(report, ctx) {
		w.unsafe.Store(true)
		slog.Warn("result remains pending; restart to retry")
	}
}

func (w *Worker) handleCheckpointExit(ctx, runCtx context.Context, stopRenew func(), liveUntil *atomic.Int64, ref *pb.AttemptRef, job *pb.JobSpec, layout checkpoint.Layout, prevManifest string, outcome *pb.Result, prepackedSummary *checkpoint.Summary, cause string, timings *pb.AttemptTimings) {
	defer stopRenew()
	migratable := job.GetCheckpointPolicy().GetMigratable()
	if !migratable {
		stopRenew()
	}
	var summary checkpoint.Summary
	if prepackedSummary != nil {
		summary = *prepackedSummary
	} else if err := json.Unmarshal(outcome.Stdout.Data, &summary); err != nil || summary.Status != "CHECKPOINTED" || summary.ManifestFile == "" {
		stopRenew()
		slog.Error("invalid checkpoint summary from batch process", "attempt", ref.AttemptId)
		w.discardUncommittedCheckpoint(layout.JobDir, ref.AttemptId, prevManifest)
		w.failAttempt(ctx, ref, outcome, cause == "OWNER_ACTIVITY")
		return
	}
	total, expectedInputDigest, opaque, err := checkpointJobExpectations(job, summary.TotalRecords)
	if err != nil {
		stopRenew()
		w.discardUncommittedCheckpoint(layout.JobDir, ref.AttemptId, prevManifest)
		w.failAttempt(ctx, ref, outcome, cause == "OWNER_ACTIVITY")
		return
	}
	processed := summary.ProcessedRecords
	manifest, digest, totalBytes, err := checkpoint.VerifyManifest(layout.JobDir, "manifests", summary.ManifestFile, checkpoint.Binding{
		FormatVersion:    checkpoint.FormatVersion,
		RuntimeVersion:   checkpoint.RuntimeVersion,
		JobID:            ref.JobId,
		SourceAttemptID:  ref.AttemptId,
		DeviceID:         w.Device,
		TotalRecords:     total,
		InputDigest:      expectedInputDigest,
		ManifestDigest:   summary.ManifestDigest,
		Generation:       summary.Generation,
		ProcessedRecords: &processed,
		OpaqueSegments:   opaque,
	})
	if err != nil {
		stopRenew()
		slog.Error("checkpoint verification failed before commit", "attempt", ref.AttemptId, "error", err.Error())
		w.discardUncommittedCheckpoint(layout.JobDir, ref.AttemptId, prevManifest)
		w.failAttempt(ctx, ref, outcome, cause == "OWNER_ACTIVITY")
		return
	}
	slog.Info("checkpoint verified", "attempt", ref.AttemptId, "generation", manifest.Generation, "processed_records", manifest.ProcessedRecords)
	w.updateActiveJobCheckpoint(fmt.Sprintf("%d/%d", manifest.ProcessedRecords, manifest.TotalRecords))
	var uploadID *string
	var portable *bool
	if migratable {
		id, uploadErr := w.uploadDurableCheckpoint(runCtx, ref, layout.JobDir, summary.ManifestFile, manifest, digest, liveUntil)
		stopRenew()
		if uploadErr != nil {
			slog.Warn("durable checkpoint upload failed; falling back to LOCAL_ONLY commit", "attempt", ref.AttemptId, "error", uploadErr.Error())
		} else {
			uploadID = proto.String(id)
			portable = proto.Bool(true)
		}
	}
	pr := pb.PauseReason_PAUSE_REASON_OWNER_ACTIVITY
	if cause == "MANUAL" {
		pr = pb.PauseReason_PAUSE_REASON_MANUAL
	}
	exited, verified := true, true
	req := &pb.CommitCheckpointRequest{
		Attempt:                ref,
		Reason:                 pr,
		ConfirmedProcessExited: &exited,
		ConfirmedFilesVerified: &verified,
		Manifest: &pb.CheckpointManifest{
			FormatVersion:    manifest.FormatVersion,
			RuntimeVersion:   manifest.RuntimeVersion,
			ProcessedRecords: manifest.ProcessedRecords,
			TotalRecords:     manifest.TotalRecords,
			InputDigest:      manifest.InputDigest,
			ManifestDigest:   digest,
			SegmentCount:     uint32(len(manifest.Segments)),
			TotalBytes:       uint64(totalBytes),
		},
		Timings:            timings,
		CheckpointUploadId: uploadID,
		Portable:           portable,
	}
	rawReq, err := proto.Marshal(req)
	if err != nil {
		w.unsafe.Store(true)
		return
	}
	pending := pendingCheckpoint{
		Request:      rawReq,
		JobID:        ref.JobId,
		AttemptID:    ref.AttemptId,
		NewManifest:  summary.ManifestFile,
		PrevManifest: prevManifest,
	}
	journalData, err := json.Marshal(pending)
	if err != nil || localstate.Write(w.pendingCheckpointPath(), journalData) != nil {
		w.unsafe.Store(true)
		slog.Error("checkpoint journal unavailable")
		return
	}
	if !w.sendCheckpoint(&pending, req, ctx) {
		w.unsafe.Store(true)
		slog.Warn("checkpoint commit remains pending; restart to reconcile")
	}
}

func (w *Worker) discardUncommittedCheckpoint(jobDir, attemptID, prevManifest string) {
	keep := []string{}
	if prevManifest != "" {
		keep = append(keep, prevManifest)
	}
	_ = checkpoint.PruneUnreferenced(jobDir, keep)
	checkpoint.RemoveAttemptDir(jobDir, attemptID)
}

func (w *Worker) failAttempt(ctx context.Context, ref *pb.AttemptRef, outcome *pb.Result, owner bool) {
	outcome.Outcome = pb.ResultOutcome_RESULT_OUTCOME_LOCAL_STOP
	outcome.ExitCode = nil
	if owner {
		outcome.LocalStopReason = proto.String("OWNER_ACTIVITY")
	}
	report := &pb.ReportResultRequest{Attempt: ref, Result: outcome}
	data, err := proto.Marshal(report)
	if err != nil || localstate.Write(w.pendingPath(), data) != nil {
		w.unsafe.Store(true)
		return
	}
	if !w.sendResult(report, ctx) {
		w.unsafe.Store(true)
	}
}

func (w *Worker) sendCheckpoint(pending *pendingCheckpoint, req *pb.CommitCheckpointRequest, ctx context.Context) bool {
	for {
		call, cancel := context.WithTimeout(context.Background(), rpcTimeout)
		ack, err := w.Client.CommitCheckpoint(call, req)
		cancel()
		if err == nil {
			slog.Info("checkpoint committed", "attempt", req.Attempt.AttemptId, "checkpoint", ack.GetCheckpoint().GetCheckpointId(), "replayed", ack.Replayed)
			if jobDir, dirErr := checkpoint.JobDir(w.Runner.Workspace, pending.JobID); dirErr == nil {
				_ = checkpoint.PruneUnreferenced(jobDir, []string{pending.NewManifest})
				checkpoint.RemoveAttemptDir(jobDir, pending.AttemptID)
			}
			return os.Remove(w.pendingCheckpointPath()) == nil
		}
		w.rpcError(err)
		if !transient(err) {
			slog.Warn("checkpoint commit rejected; retaining previous generation", "attempt", req.Attempt.AttemptId, "code", status.Code(err).String())
			if jobDir, dirErr := checkpoint.JobDir(w.Runner.Workspace, pending.JobID); dirErr == nil {
				w.discardUncommittedCheckpoint(jobDir, pending.AttemptID, pending.PrevManifest)
			}
			return os.Remove(w.pendingCheckpointPath()) == nil
		}
		if ctx.Err() != nil || Stopped(w.Runner.State) {
			return false
		}
		if !sleep(ctx, time.Second) {
			return false
		}
	}
}

func (w *Worker) renew(ctx context.Context, ref *pb.AttemptRef, previous time.Duration, deadline *atomic.Int64, manualPause, cancelRequested *atomic.Bool) {
	sequence := uint32(1)
	next := previous + 10*time.Second
	for ctx.Err() == nil {
		old := time.Duration(deadline.Load())
		now := execution.Clock()
		if now+cleanupMargin >= old || w.hardBlocked(ctx) || !w.idleAllowed() || w.localInterruptsRunning() {
			return
		}
		if now < next {
			if !sleep(ctx, min(next-now, 100*time.Millisecond)) {
				return
			}
			continue
		}
		start := execution.Clock()
		call, cancel := rpcContext(ctx, old-cleanupMargin)
		reply, err := w.Client.RenewLease(call, &pb.RenewLeaseRequest{Attempt: ref, RenewalSequence: sequence})
		cancel()
		if ctx.Err() != nil {
			return
		}
		if err == nil {
			if reply.GetPauseRequested() && manualPause != nil {
				manualPause.Store(true)
			}
			if reply.GetCancelRequested() && cancelRequested != nil {
				cancelRequested.Store(true)
			}
			updated := grantDeadline(start, reply.Grant, scheduler.LeaseDuration) - stopMargin
			if reply.RenewalSequence != sequence || execution.Clock()+cleanupMargin >= old || updated <= execution.Clock()+cleanupMargin {
				return
			}
			deadline.Store(int64(updated))
			sequence++
			next = start + 10*time.Second
			slog.Info("lease renewed", "attempt", ref.AttemptId, "sequence", sequence-1, "safe_ms", (updated - execution.Clock()).Milliseconds())
		} else if transient(err) {
			w.rpcError(err)
			next = execution.Clock() + time.Second
		} else {
			w.rpcError(err)
			deadline.Store(0)
			return
		}
	}
}
func (w *Worker) sendResult(request *pb.ReportResultRequest, ctx context.Context) bool {
	for {
		call, cancel := context.WithTimeout(context.Background(), rpcTimeout)
		ack, err := w.Client.ReportResult(call, request)
		cancel()
		if err == nil {
			slog.Info("result acknowledged", "attempt", request.Attempt.AttemptId, "job_state", ack.JobState.String(), "replayed", ack.Replayed)
			return os.Remove(w.pendingPath()) == nil
		}
		w.rpcError(err)
		if !transient(err) {
			slog.Warn("result rejected", "attempt", request.Attempt.AttemptId, "code", status.Code(err).String())
			return os.Remove(w.pendingPath()) == nil
		}
		if ctx.Err() != nil || Stopped(w.Runner.State) {
			return false
		}
		if !sleep(ctx, time.Second) {
			return false
		}
	}
}
