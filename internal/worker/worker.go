package worker

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/demo"
	"github.com/CinarAksoy/Compute-Fabric/internal/execution"
	"github.com/CinarAksoy/Compute-Fabric/internal/localstate"
	"github.com/CinarAksoy/Compute-Fabric/internal/policy"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	"github.com/CinarAksoy/Compute-Fabric/internal/telemetry"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	rpcTimeout    = 3 * time.Second
	cooldown      = 2 * time.Second
	stopMargin    = 5 * time.Second
	cleanupMargin = time.Second
)

type Worker struct {
	Client                                          pb.WorkerServiceClient
	Runner                                          execution.Runner
	Expires                                         time.Time
	Device                                          string
	Idle                                            *policy.IdleGate
	ActivityProbe                                   func() telemetry.Activity
	GPU                                             *telemetry.GPUInventory
	GPUExecutable                                   string
	activityRefresh                                 chan chan bool
	connected, announcedReady, busy, denied, unsafe atomic.Bool
	lastHeartbeat                                   atomic.Int64
	kick                                            chan struct{}
	lastAttempt                                     int64
}

func Stopped(dir string) bool {
	_, err := os.Stat(filepath.Join(dir, "stop"))
	return !os.IsNotExist(err)
}
func (w *Worker) blocked(ctx context.Context) bool {
	return ctx.Err() != nil || Stopped(w.Runner.State) || w.denied.Load() || w.unsafe.Load() || !time.Now().Before(w.Expires) || !w.idleAllowed()
}
func (w *Worker) idleAllowed() bool { return w.Idle == nil || w.Idle.Allowed(execution.Clock()) }
func (w *Worker) observeActivity() {
	probe := w.ActivityProbe
	if probe == nil {
		probe = telemetry.SampleActivity
	}
	start := execution.Clock()
	sample := probe()
	if execution.Clock()-start >= policy.ActivityFreshness {
		sample.Valid = false
	}
	w.Idle.Observe(start, sample)
}
func (w *Worker) monitorActivity(ctx context.Context) {
	ticker := time.NewTicker(policy.ActivityInterval)
	defer ticker.Stop()
	last := false
	poll := func() bool {
		w.observeActivity()
		allowed := w.idleAllowed()
		if allowed != last {
			if !allowed {
				w.announcedReady.Store(false)
			}
			slog.Info("owner activity policy", "admission_allowed", allowed)
			w.notify()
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
	if w.Idle == nil {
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
	if w.Idle != nil {
		if c.LogicalCpuCores > 1 {
			c.LogicalCpuCores--
		}
		c.MemoryMib -= min(c.MemoryMib, 512)
	}
	if w.GPU != nil && w.Idle != nil && w.gpuRunner().Configured() {
		c.Gpu = w.GPU.Snapshot()
		if c.Os == pb.OperatingSystem_OPERATING_SYSTEM_WINDOWS && c.Architecture == pb.Architecture_ARCHITECTURE_AMD64 {
			c.SupportedCommands = append(c.SupportedCommands, &pb.CommandWorkspace{CommandId: "gpu_demo", WorkspaceId: "demo"})
		}
	}
	return c
}
func (w *Worker) gpuRunner() execution.Runner {
	runner := w.Runner
	runner.Executable = w.GPUExecutable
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
		_, err := w.Client.Heartbeat(call, &pb.HeartbeatRequest{Capabilities: caps, Availability: availability})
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
func (w *Worker) Run(ctx context.Context) error {
	w.kick = make(chan struct{}, 1)
	if err := w.Runner.Recover(); err != nil {
		w.unsafe.Store(true)
		slog.Error("startup cleanup unavailable; admission blocked")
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
	if w.Idle != nil {
		w.activityRefresh = make(chan chan bool)
		go w.monitorActivity(hbCtx)
	}
	done := make(chan struct{})
	// An outstanding report is replayed before admission is enabled.
	w.busy.Store(true)
	go func() { defer close(done); w.heartbeat(hbCtx, ctx) }()
	defer func() { cancel(); <-done }()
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
	w.busy.Store(false)
	w.notify()
	slog.Info("worker started", "device", w.Device)
	for ctx.Err() == nil && !Stopped(w.Runner.State) {
		if w.blocked(ctx) || !w.announcedReady.Load() || w.available(ctx, false) != pb.Availability_AVAILABILITY_READY {
			if !sleep(ctx, 100*time.Millisecond) {
				break
			}
			continue
		}
		start := execution.Clock()
		call, cancel := context.WithTimeout(ctx, rpcTimeout)
		reply, err := w.Client.ClaimWork(call, &pb.ClaimWorkRequest{GpuVersion: w.capabilities().GetGpu().GetVersion()})
		cancel()
		if err != nil {
			w.rpcError(err)
		} else if offer := reply.GetOffer(); offer != nil {
			w.busy.Store(true)
			w.announcedReady.Store(false)
			w.notify()
			w.handle(ctx, offer, start)
			w.busy.Store(false)
			w.notify()
		} else if reply.GetNoWork().GetReason() == pb.NoWorkReason_NO_WORK_REASON_HEARTBEAT_STALE {
			w.notify()
		}
		if !sleep(ctx, cooldown) {
			break
		}
	}
	// The owner-stop marker and cancellation also apply during an active run.
	w.denied.Store(true)
	cancel()
	<-done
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
	confirmed := true
	request := &pb.RejectAttemptRequest{Attempt: ref, ConfirmedNeverLaunched: &confirmed, Reason: reason}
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
	if w.available(ctx, false) != pb.Availability_AVAILABILITY_READY || !policy.Matches(j, w.capabilities(), selected) || j.TimeoutSeconds < 1 || j.TimeoutSeconds > 300 {
		return false
	}
	if j.CommandId == "gpu_demo" {
		if w.Idle == nil || w.GPU == nil || !w.gpuRunner().Ready() {
			return false
		}
		_, _, err := demo.GPUArguments(j.Arguments)
		return err == nil
	}
	_, err := demo.Sum(j.Arguments)
	return err == nil
}
func (w *Worker) refreshJob(ctx context.Context, j *pb.JobSpec, selected string) bool {
	if !w.validJob(ctx, j, selected) {
		return false
	}
	if j.CommandId == "gpu_demo" && !w.GPU.Refresh(ctx) {
		return false
	}
	return w.validJob(ctx, j, selected)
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
	reason := pb.DeclineReason_DECLINE_REASON_LOCAL_POLICY
	var deadline, grantStart time.Duration
	for execution.Clock() < offerEnd && w.refreshJob(ctx, offer.Job, selected) {
		grantStart = execution.Clock()
		call, cancel := rpcContext(ctx, offerEnd)
		ack, err := w.Client.AcceptAttempt(call, &pb.AcceptAttemptRequest{Attempt: ref, SelectedGpuId: offer.SelectedGpuId})
		cancel()
		if err == nil {
			deadline = grantDeadline(grantStart, ack.Grant, scheduler.LeaseDuration) - stopMargin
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
	slog.Info("lease accepted", "attempt", ref.AttemptId, "safe_ms", (deadline - execution.Clock()).Milliseconds())
	runCtx, cancel := context.WithCancel(ctx)
	renewed := make(chan struct{})
	go func() { defer close(renewed); w.renew(runCtx, ref, grantStart, &liveUntil) }()
	allowed := func() bool {
		return !w.blocked(ctx) && execution.Clock()+cleanupMargin < time.Duration(liveUntil.Load())
	}
	var ownerInterrupted atomic.Bool
	guard := execution.Guard{Launch: func() bool {
		if !w.refreshActivity(ctx) {
			ownerInterrupted.Store(true)
			return false
		}
		valid := w.refreshJob(ctx, offer.Job, selected)
		// A driver refresh may have taken time. Sample owner input again after
		// that operation, before either CreateProcess or thread resume.
		if valid && selected != "" {
			valid = w.refreshActivity(ctx) && w.validJob(ctx, offer.Job, selected)
		}
		if !w.idleAllowed() {
			ownerInterrupted.Store(true)
		}
		return valid
	}, Continue: func() bool {
		if !w.idleAllowed() {
			ownerInterrupted.Store(true)
		}
		return allowed()
	}}
	runner, args := w.Runner, offer.Job.Arguments
	if selected != "" {
		runner = w.gpuRunner()
		args = append(append([]string(nil), args...), selected, strconv.FormatUint(uint64(offer.Job.Requirements.Gpu.MinVramMib), 10))
	}
	outcome, err := runner.Run(runCtx, args, ref.AttemptId, time.Duration(offer.Job.TimeoutSeconds)*time.Second, guard)
	if ownerInterrupted.Load() && w.Idle != nil {
		w.Idle.Reset(execution.Clock())
	}
	cancel()
	<-renewed
	if errors.Is(err, execution.ErrNotLaunched) {
		reason := pb.DeclineReason_DECLINE_REASON_LOCAL_POLICY
		if selected != "" && w.idleAllowed() {
			reason = pb.DeclineReason_DECLINE_REASON_RESOURCES_UNAVAILABLE
		}
		w.decline(ref, reason)
		return
	}
	if err != nil {
		w.unsafe.Store(true)
		slog.Error("process cleanup uncertain; admission blocked", "attempt", ref.AttemptId)
		return
	}
	if ownerInterrupted.Load() && outcome.Outcome == pb.ResultOutcome_RESULT_OUTCOME_LOCAL_STOP {
		outcome.LocalStopReason = proto.String("OWNER_ACTIVITY")
	}
	report := &pb.ReportResultRequest{Attempt: ref, Result: outcome}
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
func (w *Worker) renew(ctx context.Context, ref *pb.AttemptRef, previous time.Duration, deadline *atomic.Int64) {
	sequence := uint32(1)
	next := previous + 10*time.Second
	for ctx.Err() == nil {
		old := time.Duration(deadline.Load())
		now := execution.Clock()
		if now+cleanupMargin >= old || w.blocked(ctx) {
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
