package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/execution"
	"github.com/CinarAksoy/Compute-Fabric/internal/gotest"
	"github.com/CinarAksoy/Compute-Fabric/internal/localstate"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"google.golang.org/protobuf/proto"
)

func (w *Worker) handleGoTest(
	ctx, runCtx context.Context,
	cancel context.CancelFunc,
	renewed <-chan struct{},
	offer *pb.WorkOffer,
	ref *pb.AttemptRef,
	liveUntil *atomic.Int64,
	ownerInterrupted *atomic.Bool,
	cancelRequested *atomic.Bool,
) {
	ep := offer.Job.GetExecutionProfile()
	prof, ok := w.Container.FindProfile(ep.ProfileId, ep.Version, ep.Revision, scheduler.OS(ep.TargetOs), scheduler.Arch(ep.TargetArch))
	if !ok {
		cancel()
		<-renewed
		w.declineWithDetail(ref, pb.DeclineReason_DECLINE_REASON_PROFILE_UNAVAILABLE, "approved execution profile not found locally")
		return
	}
	if offer.GetSelectedImageDigest() != "" && offer.GetSelectedImageDigest() != prof.ImageDigest {
		cancel()
		<-renewed
		w.declineWithDetail(ref, pb.DeclineReason_DECLINE_REASON_PROFILE_UNAVAILABLE, "local image digest mismatch")
		return
	}

	stageStart := execution.Clock()
	staged, stageErr := w.stageSnapshot(runCtx, ref, offer.Job.Snapshot, liveUntil, ownerInterrupted)
	if stageErr != nil {
		slog.Warn("go-test snapshot staging failed before launch", "attempt", ref.AttemptId, "trace_id", offer.GetTraceId(), "error", stageErr.Error())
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
	stagingMS := uint64(max((execution.Clock() - stageStart).Milliseconds(), 0))
	defer staged.Cleanup()

	if runtime.GOOS != "windows" {
		// On native Linux DOCKER_LINUX, the read-only bind mount is read by
		// container UID 65532:65532. Host privacy stays protected by the 0700
		// parent attempt directory.
		chmodErr := os.Chmod(staged.Root, 0700)
		if chmodErr == nil {
			chmodErr = filepath.WalkDir(staged.Input, func(p string, d fs.DirEntry, werr error) error {
				if werr != nil {
					return werr
				}
				if d.Type()&os.ModeSymlink != 0 {
					return errors.New("unexpected symlink in staged snapshot")
				}
				if d.IsDir() {
					return os.Chmod(p, 0755)
				}
				if d.Type().IsRegular() {
					return os.Chmod(p, 0644)
				}
				return nil
			})
		}
		if chmodErr != nil {
			slog.Warn("go-test staged input chmod failed", "attempt", ref.AttemptId, "error", chmodErr.Error())
			cancel()
			<-renewed
			w.declineWithDetail(ref, pb.DeclineReason_DECLINE_REASON_STAGING_FAILED, sanitizeDetail(chmodErr))
			return
		}
	}

	cguard := execution.ContainerGuard{
		Launch: func() bool {
			if cancelRequested.Load() || w.isCancelRequested(ref) {
				cancelRequested.Store(true)
				return false
			}
			if !w.refreshActivity(ctx) {
				ownerInterrupted.Store(true)
				return false
			}
			valid := w.validJob(ctx, offer.Job, "")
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
			if !w.idleAllowed() || w.localInterruptsRunning() {
				ownerInterrupted.Store(true)
			}
			return !w.hardBlocked(ctx) && w.idleAllowed() && !w.localInterruptsRunning() && execution.Clock()+cleanupMargin < time.Duration(liveUntil.Load())
		},
		LeaseDeadlineUnixMs: func() int64 {
			rem := time.Duration(liveUntil.Load()) - execution.Clock() - cleanupMargin
			if rem < 0 {
				rem = 0
			}
			return time.Now().Add(rem).UnixMilli()
		},
	}

	cRes, runErr := w.Container.Run(runCtx, execution.ContainerRunRequest{
		JobID:      ref.JobId,
		AttemptID:  ref.AttemptId,
		Profile:    prof,
		InputDir:   staged.Input,
		ControlDir: staged.Control,
		CPUCores:   offer.Job.Requirements.LogicalCpuCores,
		MemoryMiB:  offer.Job.Requirements.MemoryMib,
		Timeout:    time.Duration(offer.Job.TimeoutSeconds) * time.Second,
	}, cguard)

	if ownerInterrupted.Load() && w.currentIdle() != nil {
		w.currentIdle().Reset(execution.Clock())
	}

	if runErr != nil {
		cancel()
		<-renewed
		switch {
		case errors.Is(runErr, execution.ErrNotLaunched):
			if cancelRequested.Load() {
				w.decline(ref, pb.DeclineReason_DECLINE_REASON_JOB_CANCELLED)
			} else {
				w.decline(ref, pb.DeclineReason_DECLINE_REASON_LOCAL_POLICY)
			}
			return
		case errors.Is(runErr, execution.ErrProfileUnavailable):
			w.refreshContainerCapabilities(ctx)
			w.declineWithDetail(ref, pb.DeclineReason_DECLINE_REASON_PROFILE_UNAVAILABLE, sanitizeDetail(runErr))
			return
		case errors.Is(runErr, execution.ErrRuntimeUnavailable):
			w.refreshContainerCapabilities(ctx)
			w.declineWithDetail(ref, pb.DeclineReason_DECLINE_REASON_RUNTIME_UNAVAILABLE, sanitizeDetail(runErr))
			return
		default:
			w.unsafe.Store(true)
			slog.Error("container cleanup uncertain; admission blocked", "attempt", ref.AttemptId, "error", runErr.Error())
			return
		}
	}

	outcome := cRes.Result
	if cancelRequested.Load() && outcome.Outcome == pb.ResultOutcome_RESULT_OUTCOME_LOCAL_STOP {
		outcome.Outcome = pb.ResultOutcome_RESULT_OUTCOME_CANCELLED
		outcome.ExitCode = nil
		outcome.LocalStopReason = nil
		cancel()
		<-renewed
		report := &pb.ReportResultRequest{
			Attempt: ref,
			Result:  outcome,
			Timings: &pb.AttemptTimings{
				StagingMs: stagingMS,
				RuntimeMs: uint64(max(cRes.Elapsed.Milliseconds(), 0)),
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
			slog.Warn("cancelled result remains pending; restart to retry")
		}
		return
	}
	if ownerInterrupted.Load() && outcome.Outcome == pb.ResultOutcome_RESULT_OUTCOME_LOCAL_STOP {
		outcome.LocalStopReason = proto.String("OWNER_ACTIVITY")
	}

	// Collect structured go-test report in trusted host-side collector (outside container).
	procStatus := gotest.ProcessStatus{
		Outcome:         outcome.Outcome.String()[len("RESULT_OUTCOME_"):],
		ExitCode:        outcome.ExitCode,
		OOMKilled:       cRes.OOMKilled,
		LocalStopReason: outcome.GetLocalStopReason(),
		Authoritative:   true,
	}
	collected, collectErr := gotest.Collect(gotest.CollectInput{
		Metadata: gotest.Metadata{
			JobID:           ref.JobId,
			AttemptID:       ref.AttemptId,
			SnapshotID:      offer.Job.Snapshot.SnapshotId,
			ManifestDigest:  offer.Job.Snapshot.ManifestDigest,
			ProfileID:       prof.ID,
			ProfileVersion:  prof.Version,
			ProfileRevision: ep.Revision,
			ImageDigest:     prof.ImageDigest,
			TargetOS:        prof.TargetOS,
			TargetArch:      prof.TargetArch,
			ElapsedMS:       cRes.Elapsed.Milliseconds(),
		},
		Process:         procStatus,
		RawStdout:       cRes.RawStdout,
		StdoutTruncated: cRes.RawStdoutTrunc,
		RawStderr:       cRes.RawStderr,
		StderrTruncated: cRes.RawStderrTrunc,
	})
	if collectErr != nil {
		slog.Error("go-test collector failed", "attempt", ref.AttemptId, "error", collectErr.Error())
		if outcome.Outcome == pb.ResultOutcome_RESULT_OUTCOME_EXITED && outcome.GetExitCode() == 0 {
			outcome.Outcome = pb.ResultOutcome_RESULT_OUTCOME_TRANSFER_FAILED
			outcome.ExitCode = nil
			detail := sanitizeDetail(collectErr)
			outcome.FailureDetail = &detail
		}
	} else {
		_ = os.WriteFile(filepath.Join(staged.Output, "test-report.json"), collected.ReportJSON, 0600)
		if len(collected.EventsJSONL) > 0 {
			_ = os.WriteFile(filepath.Join(staged.Output, "test-events.jsonl"), collected.EventsJSONL, 0600)
		}
		if len(collected.DiagnosticText) > 0 {
			_ = os.WriteFile(filepath.Join(staged.Output, "diagnostic.txt"), collected.DiagnosticText, 0600)
		}

		// Provide a small, structured summary in stdout so Job lookup immediately
		// exposes classification and counts while full diagnostics stay in artifacts.
		compact, _ := json.Marshal(map[string]any{
			"classification": collected.Report.Classification,
			"packages_total": collected.Report.Summary.PackagesTotal,
			"tests_passed":   collected.Report.Summary.TestsPassed,
			"tests_failed":   collected.Report.Summary.TestsFailed,
			"complete":       collected.Report.Evidence.Complete,
		})
		compact = append(compact, '\n')
		trunc := false
		outcome.Stdout = &pb.CapturedOutput{Data: compact, Truncated: &trunc}

		// Upload bounded reports under the active lease even for completed failing tests!
		succeeded := outcome.Outcome == pb.ResultOutcome_RESULT_OUTCOME_EXITED && outcome.GetExitCode() == 0
		if !w.hardBlocked(ctx) && execution.Clock()+cleanupMargin < time.Duration(liveUntil.Load()) {
			arts, uploadErr := w.uploadDeclaredArtifacts(runCtx, ref, scheduler.ProfileIDGoTest, staged.Output, succeeded, liveUntil)
			if uploadErr != nil {
				slog.Error("go-test artifact upload failed", "attempt", ref.AttemptId, "error", uploadErr.Error())
				if succeeded {
					outcome.Outcome = pb.ResultOutcome_RESULT_OUTCOME_TRANSFER_FAILED
					outcome.ExitCode = nil
					detail := sanitizeDetail(uploadErr)
					outcome.FailureDetail = &detail
				}
			} else if len(arts) > 0 {
				outcome.Artifacts = arts
			}
		} else if succeeded {
			outcome.Outcome = pb.ResultOutcome_RESULT_OUTCOME_TRANSFER_FAILED
			outcome.ExitCode = nil
			detail := "insufficient lease time remaining to upload required test-report.json"
			outcome.FailureDetail = &detail
		}
	}

	cancel()
	<-renewed

	report := &pb.ReportResultRequest{
		Attempt: ref,
		Result:  outcome,
		Timings: &pb.AttemptTimings{
			StagingMs: stagingMS,
			RuntimeMs: uint64(max(cRes.Elapsed.Milliseconds(), 0)),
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
