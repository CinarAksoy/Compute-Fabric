package worker

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/execution"
	"github.com/CinarAksoy/Compute-Fabric/internal/localcontrol"
	"github.com/CinarAksoy/Compute-Fabric/internal/policy"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
)

const (
	localControlInterval = 200 * time.Millisecond
	statusPublishPeriod  = time.Second
)

func (w *Worker) wallNow() time.Time {
	if w.Now != nil {
		return w.Now()
	}
	return time.Now()
}

func (w *Worker) initLocalControl() {
	if w.localInitialized.Load() {
		return
	}
	w.localMu.Lock()
	defer w.localMu.Unlock()
	if w.localInitialized.Load() {
		return
	}
	defaultThreshold := w.DefaultIdleThreshold
	if defaultThreshold <= 0 && w.Idle != nil {
		defaultThreshold, _ = w.Idle.Config()
	}
	if defaultThreshold < time.Second {
		defaultThreshold = time.Duration(localcontrol.DefaultThresholdSec) * time.Second
	}
	defaultCooldown := w.DefaultCooldown
	if defaultCooldown <= 0 {
		if w.Idle != nil {
			_, defaultCooldown = w.Idle.Config()
		} else {
			defaultCooldown = policy.ActivityCooldown
		}
	}
	defaultIdleOnly := w.DefaultIdleOnly || w.Idle != nil
	w.envPolicy = localcontrol.DefaultLocalPolicy(
		defaultIdleOnly,
		int(defaultThreshold/time.Second),
		int(defaultCooldown/time.Second),
	)
	w.activePolicy = w.envPolicy
	w.policySource = localcontrol.PolicySourceEnv
	if w.Idle != nil {
		w.savedIdle = w.Idle
		w.effectiveIdle.Store(w.Idle)
	}
	w.workerStartedAt = w.wallNow().UTC()
	w.supervisionMode = w.Runner.SupervisionMode()
	w.statusKick = make(chan struct{}, 1)
	w.policyError.Store("")
	w.localPauseReason.Store("")
	w.localInitialized.Store(true)
}

func (w *Worker) currentIdle() *policy.IdleGate {
	if w.localInitialized.Load() {
		return w.effectiveIdle.Load()
	}
	return w.Idle
}

// idleOnlyActive reports the live idle-only setting: the startup environment,
// overridden by a valid policy.json.
func (w *Worker) idleOnlyActive() bool {
	return w.currentIdle() != nil
}

func (w *Worker) policyErrorString() string {
	v, _ := w.policyError.Load().(string)
	return v
}

func (w *Worker) localPolicyBlocked() bool {
	return w.localPaused.Load() || w.quietHoursBlocked.Load() || w.appBlocked.Load() || w.policyErrorString() != ""
}

func (w *Worker) localInterruptsRunning() bool {
	return (w.localPaused.Load() && w.localPauseCheckpoint.Load()) ||
		w.quietHoursBlocked.Load() ||
		w.appBlocked.Load() ||
		w.policyErrorString() != ""
}

func (w *Worker) kickStatus() {
	if w.statusKick == nil {
		return
	}
	select {
	case w.statusKick <- struct{}{}:
	default:
	}
}

func (w *Worker) setActiveJob(jobID, attemptID, commandID, progress string) {
	w.activeJobMu.Lock()
	w.activeJob = &localcontrol.ActiveJobSummary{
		JobID:              jobID,
		AttemptID:          attemptID,
		CommandID:          commandID,
		CheckpointProgress: progress,
		StartedAt:          w.wallNow().UTC().Format(time.RFC3339Nano),
	}
	w.activeJobMu.Unlock()
	w.kickStatus()
}

func (w *Worker) updateActiveJobCheckpoint(progress string) {
	w.activeJobMu.Lock()
	if w.activeJob != nil {
		w.activeJob.CheckpointProgress = progress
	}
	w.activeJobMu.Unlock()
	w.kickStatus()
}

func (w *Worker) clearActiveJob() {
	w.activeJobMu.Lock()
	w.activeJob = nil
	w.activeJobMu.Unlock()
	w.kickStatus()
}

// applyIdlePolicyLocked applies a resolved policy (no unset overrides).
func (w *Worker) applyIdlePolicyLocked(p localcontrol.LocalPolicy) {
	if !p.EffectiveIdleOnly() {
		w.effectiveIdle.Store(nil)
		return
	}
	th := time.Duration(p.EffectiveThresholdSeconds()) * time.Second
	cd := time.Duration(p.EffectiveCooldownSeconds()) * time.Second
	wasDisabled := w.effectiveIdle.Load() == nil
	if w.savedIdle == nil {
		w.savedIdle = &policy.IdleGate{Threshold: th}
	}
	w.savedIdle.SetPolicy(th, cd)
	if wasDisabled {
		w.savedIdle.Reset(execution.Clock())
	}
	w.effectiveIdle.Store(w.savedIdle)
}

func (w *Worker) evaluateLocalControl() {
	if w.Runner.State == "" {
		return
	}
	w.initLocalControl()

	changed := false
	newlyBlocked := false

	// 1. Watch local pause marker (completely independent of Controller connectivity).
	pm, paused, pauseErr := localcontrol.ReadPause(w.Runner.State)
	if pauseErr != nil {
		slog.Warn("local pause marker unreadable; failing closed as paused")
	}
	if prev := w.localPaused.Swap(paused); prev != paused {
		changed = true
		if paused {
			newlyBlocked = true
		}
		slog.Info("local pause marker updated", "paused", paused, "checkpoint_running", pm.CheckpointRunning)
	}
	if paused {
		w.localPauseCheckpoint.Store(pm.CheckpointRunning)
		w.localPauseReason.Store(pm.Reason)
	} else {
		w.localPauseCheckpoint.Store(false)
		w.localPauseReason.Store("")
	}

	// 2. Hot-reload policy.json by bounded bytes + SHA-256 (fail closed on any invalid file).
	raw, digest, exists, readErr := localcontrol.ReadPolicyDigest(w.Runner.State)
	w.localMu.Lock()
	if !exists {
		if w.policyFileSeen || w.policyErrorString() != "" {
			w.policyFileSeen = false
			w.policyDigest = [32]byte{}
			w.activePolicy = w.envPolicy
			w.quietWindows = nil
			w.policySource = localcontrol.PolicySourceEnv
			w.policyError.Store("")
			w.applyIdlePolicyLocked(w.envPolicy)
			changed = true
			slog.Info("local policy.json removed; restored startup environment policy")
		}
	} else if readErr != nil {
		errMsg := localcontrol.SanitizeError(readErr.Error())
		if w.policyErrorString() != errMsg || !w.policyFileSeen {
			w.policyFileSeen = true
			w.policyDigest = [32]byte{}
			w.policySource = localcontrol.PolicySourceError
			w.policyError.Store(errMsg)
			changed = true
			newlyBlocked = true
			slog.Warn("local policy.json unreadable; failing closed to BLOCKED")
		}
	} else if !w.policyFileSeen || digest != w.policyDigest {
		w.policyFileSeen = true
		w.policyDigest = digest
		parsed, parseErr := localcontrol.ParsePolicy(raw)
		if parseErr != nil {
			errMsg := localcontrol.SanitizeError(parseErr.Error())
			w.policySource = localcontrol.PolicySourceError
			w.policyError.Store(errMsg)
			changed = true
			newlyBlocked = true
			slog.Warn("local policy.json invalid; failing closed to BLOCKED")
		} else {
			qws := make([]policy.QuietWindow, 0, len(parsed.QuietHours))
			var qwErr error
			for _, q := range parsed.QuietHours {
				qw, e := policy.ParseQuietWindow(q.Start, q.End)
				if e != nil {
					qwErr = e
					break
				}
				qws = append(qws, qw)
			}
			if qwErr != nil {
				errMsg := localcontrol.SanitizeError(qwErr.Error())
				w.policySource = localcontrol.PolicySourceError
				w.policyError.Store(errMsg)
				changed = true
				newlyBlocked = true
			} else {
				// Unset overrides keep the startup environment values, so a
				// policy.json that only adds quiet hours never drops idle-only.
				effective := parsed.Resolve(w.envPolicy)
				w.activePolicy = effective
				w.quietWindows = qws
				w.policySource = localcontrol.PolicySourceFile
				w.policyError.Store("")
				w.applyIdlePolicyLocked(effective)
				changed = true
				slog.Info("local policy.json reloaded",
					"idle_only", effective.EffectiveIdleOnly(),
					"idle_threshold_seconds", effective.EffectiveThresholdSeconds(),
					"quiet_hours_count", len(parsed.QuietHours),
					"blocked_executables_count", len(parsed.BlockedExecutables),
				)
			}
		}
	}
	qws := append([]policy.QuietWindow(nil), w.quietWindows...)
	blockedExes := append([]string(nil), w.activePolicy.BlockedExecutables...)
	w.localMu.Unlock()

	// 3. Evaluate local quiet hours (never reported verbatim to Controller).
	inQuiet := policy.InQuietHours(w.wallNow(), qws)
	if prev := w.quietHoursBlocked.Swap(inQuiet); prev != inQuiet {
		changed = true
		if inQuiet {
			newlyBlocked = true
		}
		slog.Info("local quiet-hours policy", "blocked", inQuiet)
	}

	// 4. Evaluate optional foreground executable basename guard (strictly local; zero logging of exe names).
	appMatch := false
	if len(blockedExes) > 0 {
		fgProbe := w.ForegroundProbe
		if fgProbe == nil {
			// Default privacy-preserving Win32 basename lookup.
			fgProbe = defaultForegroundProbe
		}
		if exe, ok := fgProbe(); ok {
			appMatch = policy.MatchBlockedExecutable(exe, blockedExes)
		}
	}
	if prev := w.appBlocked.Swap(appMatch); prev != appMatch {
		changed = true
		if appMatch {
			newlyBlocked = true
		}
		// Privacy boundary: log boolean state only, never the executable name.
		slog.Info("local foreground-app guard", "blocked", appMatch)
	}

	if newlyBlocked {
		w.announcedReady.Store(false)
	}
	if changed {
		w.notify()
		w.kickStatus()
	}
}

func (w *Worker) monitorLocalControl(ctx context.Context) {
	ticker := time.NewTicker(localControlInterval)
	defer ticker.Stop()
	w.evaluateLocalControl()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			w.evaluateLocalControl()
		}
	}
}

func (w *Worker) buildStatusSnapshot(ownerCtx context.Context, exiting bool) localcontrol.StatusSnapshot {
	w.initLocalControl()
	now := w.wallNow().UTC()
	connected := !exiting && w.connected.Load() && execution.Clock()-time.Duration(w.lastHeartbeat.Load()) < scheduler.Freshness
	connStr := localcontrol.ConnDisconnected
	if connected {
		connStr = localcontrol.ConnConnected
	}

	w.localMu.Lock()
	polSummary := w.activePolicy.Summary(w.policySource)
	w.localMu.Unlock()

	errCode := ""
	errText := ""
	polErr := w.policyErrorString()

	var state string
	switch {
	case Stopped(w.Runner.State) && exiting:
		// Only the final snapshot, written after the job slot and the service
		// supervisor have halted, confirms an emergency stop to local readers.
		state = localcontrol.StateStoppedEmergency
		errCode = "STOPPED_EMERGENCY"
		errText = "emergency stop completed; run worker start to resume"
	case Stopped(w.Runner.State):
		state = localcontrol.StateStoppingEmergency
		errCode = "STOPPING_EMERGENCY"
		errText = "emergency stop in progress"
	case exiting:
		state = localcontrol.StateStopped
	case w.denied.Load() || !now.Before(w.Expires):
		state = localcontrol.StateRevoked
		errCode = "AUTHORITY_REVOKED"
		errText = "Worker authority denied or certificate expired"
	case w.unsafe.Load():
		state = localcontrol.StateUnsafe
		errCode = "UNSAFE_STATE"
		errText = "startup cleanup or pending journal unresolved"
	case polErr != "":
		state = localcontrol.StatePolicyError
		errCode = "POLICY_INVALID"
		errText = polErr
	case w.localPaused.Load():
		state = localcontrol.StatePausedLocal
	case w.quietHoursBlocked.Load():
		state = localcontrol.StateBlockedQuietHours
	case w.appBlocked.Load():
		state = localcontrol.StateBlockedApp
	case !w.idleAllowed():
		state = localcontrol.StateBlockedActivity
		if w.activityProbeUnavailable.Load() {
			errCode = "ACTIVITY_PROBE_UNAVAILABLE"
			errText = "owner activity probe unavailable; admission blocked (fail-closed)"
		}
	case w.busy.Load():
		state = localcontrol.StateBusy
	case !w.Runner.Ready():
		state = localcontrol.StateUnsafe
		errCode = "RUNNER_NOT_READY"
		errText = "Worker execution adapter is not ready"
	default:
		state = localcontrol.StateReady
	}
	_ = ownerCtx

	var activeJob *localcontrol.ActiveJobSummary
	if !exiting {
		w.activeJobMu.Lock()
		if w.activeJob != nil {
			cp := *w.activeJob
			activeJob = &cp
		}
		w.activeJobMu.Unlock()
	}

	var services []localcontrol.ServiceSummary
	if !exiting && w.Services != nil {
		services = w.Services.Summaries()
		sort.Slice(services, func(i, j int) bool {
			return services[i].ServiceID < services[j].ServiceID
		})
	}

	return localcontrol.StatusSnapshot{
		SchemaVersion:   localcontrol.SchemaVersion,
		WorkerPID:       os.Getpid(),
		StartedAt:       w.workerStartedAt.Format(time.RFC3339Nano),
		DeviceID:        w.Device,
		Connectivity:    connStr,
		AdmissionState:  state,
		SupervisionMode: w.supervisionMode,
		EffectivePolicy: polSummary,
		ActiveJob:       activeJob,
		ActiveServices:  services,
		LastErrorCode:   errCode,
		LastError:       errText,
		UpdatedAt:       now.Format(time.RFC3339Nano),
	}
}

func (w *Worker) publishStatus(ownerCtx context.Context, exiting bool) {
	if w.DisableStatusWriter || w.Runner.State == "" {
		return
	}
	snap := w.buildStatusSnapshot(ownerCtx, exiting)
	var err error
	for attempt := 0; attempt < 4; attempt++ {
		if err = localcontrol.WriteStatus(w.Runner.State, snap); err == nil {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	slog.Warn("cannot publish local status.json", "error", fmt.Sprintf("%v", err))
}

func (w *Worker) statusLoop(ctx, ownerCtx context.Context) {
	ticker := time.NewTicker(statusPublishPeriod)
	defer ticker.Stop()
	w.publishStatus(ownerCtx, false)
	for {
		select {
		case <-ctx.Done():
			return
		case <-w.statusKick:
			w.publishStatus(ownerCtx, false)
		case <-ticker.C:
			w.publishStatus(ownerCtx, false)
		}
	}
}
