package eval

import (
	"fmt"
	"math"
	"slices"
	"strings"
)

// Evaluate executes a pure, deterministic, zero-side-effect evaluation of a
// recorded TraceBundle against a candidate ReplayPolicy.
//
// Repeated invocations with identical inputs always produce byte-identical
// EvalReports. Any sideEffects value other than "disabled" is strictly rejected.
func Evaluate(bundle TraceBundle, sideEffects string, policy ReplayPolicy) (EvalReport, error) {
	if sideEffects != SideEffectsDisabled {
		return EvalReport{}, ErrSideEffectsNotDisabled
	}
	if err := ValidatePolicy(policy); err != nil {
		return EvalReport{}, err
	}

	canonPolicy := policy.Canonical()
	jobs := canonicalJobs(bundle.Jobs)
	approvals := canonicalApprovals(bundle.Approvals)
	auditEvents := canonicalAuditEvents(bundle.AuditEvents)

	approvalByID := make(map[string]TraceApproval, len(approvals))
	for _, a := range approvals {
		approvalByID[a.ApprovalID] = a
	}

	summary := buildSummary(jobs, auditEvents)
	diffs := make([]EvalCheckDiff, 0, 8)
	multiJob := len(jobs) > 1

	checkName := func(base, jobID string) string {
		if !multiJob || jobID == "" {
			return base
		}
		return base + ":" + jobID
	}

	// 1. Hard side-effects guard (always first, always emitted).
	diffs = append(diffs, EvalCheckDiff{
		Check:      "side_effects_guard",
		Passed:     true,
		Recorded:   SideEffectsDisabled,
		Candidate:  SideEffectsDisabled,
		ReasonCode: "MATCH",
		Detail:     "replay evaluated offline with zero live worker/db mutations",
	})

	// 2. Expected terminal state check.
	if canonPolicy.ExpectTerminalState != "" {
		if len(jobs) == 0 {
			diffs = append(diffs, EvalCheckDiff{
				Check:      "terminal_state",
				Passed:     false,
				Recorded:   "NONE",
				Candidate:  canonPolicy.ExpectTerminalState,
				ReasonCode: "NO_JOBS_IN_TRACE",
				Detail:     "trace bundle contained no jobs",
			})
		} else {
			for _, j := range jobs {
				passed := j.State == canonPolicy.ExpectTerminalState
				reason := "MATCH"
				detail := ""
				if !passed {
					reason = "TERMINAL_STATE_MISMATCH"
					detail = fmt.Sprintf("job %s ended in %s, expected %s", j.JobID, j.State, canonPolicy.ExpectTerminalState)
				}
				diffs = append(diffs, EvalCheckDiff{
					Check:      checkName("terminal_state", j.JobID),
					Passed:     passed,
					Recorded:   j.State,
					Candidate:  canonPolicy.ExpectTerminalState,
					ReasonCode: reason,
					Detail:     detail,
				})
			}
		}
	}

	// 3. Delegation & profile policy checks per job.
	hasProfilePolicy := len(canonPolicy.PreapprovedProfiles) > 0 ||
		len(canonPolicy.RequestableProfiles) > 0 ||
		len(canonPolicy.ProhibitedProfiles) > 0
	hasResourcePolicy := canonPolicy.MaxCPUCores > 0 ||
		canonPolicy.MaxMemoryMiB > 0 ||
		canonPolicy.MaxTimeoutSeconds > 0

	for _, j := range jobs {
		// 3a. Allowed projects check.
		if len(canonPolicy.AllowedProjects) > 0 {
			allowedList := strings.Join(canonPolicy.AllowedProjects, ",")
			recordedProj := j.ProjectAlias
			if recordedProj == "" {
				recordedProj = "NONE"
			}
			passed := j.ProjectAlias != "" && slices.Contains(canonPolicy.AllowedProjects, j.ProjectAlias)
			reason := "MATCH"
			detail := ""
			if !passed {
				reason = "POLICY_PROJECT_DENIED"
				detail = fmt.Sprintf("job %s project %s not in candidate allowed_projects", j.JobID, recordedProj)
			}
			diffs = append(diffs, EvalCheckDiff{
				Check:      checkName("allowed_projects", j.JobID),
				Passed:     passed,
				Recorded:   recordedProj,
				Candidate:  allowedList,
				ReasonCode: reason,
				Detail:     detail,
			})
		}

		// 3b. Profile policy check (preapproved / requestable / prohibited).
		if hasProfilePolicy {
			profile := j.ProfileID
			if profile == "" {
				profile = j.CommandID
			}
			recordedDecision := "EXECUTED"
			if j.ApprovalID != "" {
				recordedDecision = "APPROVED:" + j.ApprovalID
			}
			var passed bool
			var candidateDecision, reason, detail string
			switch {
			case slices.Contains(canonPolicy.ProhibitedProfiles, profile):
				passed = false
				candidateDecision = "PROHIBITED:" + profile
				reason = "POLICY_PROFILE_PROHIBITED"
				detail = fmt.Sprintf("profile %s is prohibited by candidate policy", profile)
			case slices.Contains(canonPolicy.PreapprovedProfiles, profile):
				passed = true
				candidateDecision = "PREAPPROVED:" + profile
				reason = "MATCH"
			case slices.Contains(canonPolicy.RequestableProfiles, profile):
				candidateDecision = "REQUESTABLE:" + profile
				if hasSatisfiedApproval(j, approvalByID) {
					passed = true
					reason = "APPROVAL_SATISFIED"
				} else {
					passed = false
					reason = "POLICY_APPROVAL_REQUIRED"
					detail = fmt.Sprintf("profile %s requires approval under candidate policy", profile)
				}
			default:
				if len(canonPolicy.PreapprovedProfiles) == 0 && len(canonPolicy.RequestableProfiles) == 0 {
					passed = true
					candidateDecision = "ALLOWED:" + profile
					reason = "MATCH"
				} else {
					passed = false
					candidateDecision = "DENIED:" + profile
					reason = "POLICY_PROFILE_DENIED"
					detail = fmt.Sprintf("profile %s is not allowlisted by candidate policy", profile)
				}
			}
			diffs = append(diffs, EvalCheckDiff{
				Check:      checkName("profile_policy", j.JobID),
				Passed:     passed,
				Recorded:   recordedDecision + "(" + profile + ")",
				Candidate:  candidateDecision,
				ReasonCode: reason,
				Detail:     detail,
			})
		}

		// 3c. Resource ceiling checks.
		if hasResourcePolicy {
			var violations []string
			var recParts, candParts []string
			if canonPolicy.MaxCPUCores > 0 {
				recParts = append(recParts, fmt.Sprintf("cpu=%d", j.CPUCores))
				candParts = append(candParts, fmt.Sprintf("cpu<=%d", canonPolicy.MaxCPUCores))
				if j.CPUCores > canonPolicy.MaxCPUCores {
					violations = append(violations, fmt.Sprintf("cpu %d > %d", j.CPUCores, canonPolicy.MaxCPUCores))
				}
			}
			if canonPolicy.MaxMemoryMiB > 0 {
				recParts = append(recParts, fmt.Sprintf("mem=%dMiB", j.MemoryMiB))
				candParts = append(candParts, fmt.Sprintf("mem<=%dMiB", canonPolicy.MaxMemoryMiB))
				if j.MemoryMiB > canonPolicy.MaxMemoryMiB {
					violations = append(violations, fmt.Sprintf("memory %d MiB > %d MiB", j.MemoryMiB, canonPolicy.MaxMemoryMiB))
				}
			}
			if canonPolicy.MaxTimeoutSeconds > 0 {
				recParts = append(recParts, fmt.Sprintf("timeout=%ds", j.TimeoutSeconds))
				candParts = append(candParts, fmt.Sprintf("timeout<=%ds", canonPolicy.MaxTimeoutSeconds))
				if j.TimeoutSeconds > canonPolicy.MaxTimeoutSeconds {
					violations = append(violations, fmt.Sprintf("timeout %ds > %ds", j.TimeoutSeconds, canonPolicy.MaxTimeoutSeconds))
				}
			}
			passed := len(violations) == 0
			reason := "MATCH"
			detail := ""
			if !passed {
				reason = "POLICY_RESOURCE_EXCEEDED"
				detail = strings.Join(violations, "; ")
			}
			diffs = append(diffs, EvalCheckDiff{
				Check:      checkName("resource_limits", j.JobID),
				Passed:     passed,
				Recorded:   strings.Join(recParts, ","),
				Candidate:  strings.Join(candParts, ","),
				ReasonCode: reason,
				Detail:     detail,
			})
		}

		// 4. Compute routing preference checks (ADR-008).
		if canonPolicy.PreferTargetOS != "" && canonPolicy.PreferTargetOS != "ANY" {
			recOS := observedTargetOS(j)
			passed := recOS == canonPolicy.PreferTargetOS
			reason := "MATCH"
			detail := ""
			if !passed {
				reason = "ROUTING_OS_MISMATCH"
				detail = fmt.Sprintf("job %s executed on %s, candidate prefers %s", j.JobID, recOS, canonPolicy.PreferTargetOS)
			}
			diffs = append(diffs, EvalCheckDiff{
				Check:      checkName("routing_target_os", j.JobID),
				Passed:     passed,
				Recorded:   recOS,
				Candidate:  canonPolicy.PreferTargetOS,
				ReasonCode: reason,
				Detail:     detail,
			})
		}
		if canonPolicy.PreferTargetArch != "" && canonPolicy.PreferTargetArch != "ANY" {
			recArch := observedTargetArch(j)
			passed := recArch == canonPolicy.PreferTargetArch
			reason := "MATCH"
			detail := ""
			if !passed {
				reason = "ROUTING_ARCH_MISMATCH"
				detail = fmt.Sprintf("job %s executed on %s, candidate prefers %s", j.JobID, recArch, canonPolicy.PreferTargetArch)
			}
			diffs = append(diffs, EvalCheckDiff{
				Check:      checkName("routing_target_arch", j.JobID),
				Passed:     passed,
				Recorded:   recArch,
				Candidate:  canonPolicy.PreferTargetArch,
				ReasonCode: reason,
				Detail:     detail,
			})
		}

		// 5. Checkpoint portability & migration provenance checks.
		if canonPolicy.RequireMigratableCheckpoints || len(j.Checkpoints) > 0 || j.MigratableRequested {
			diffs = append(diffs, evaluateCheckpointMigratable(checkName("checkpoint_migratable", j.JobID), j, canonPolicy.RequireMigratableCheckpoints))
		}
		if len(j.Checkpoints) > 0 || hasMigratedAttempt(j) {
			diffs = append(diffs, evaluateCheckpointContinuity(checkName("checkpoint_continuity", j.JobID), j))
		}

		// 6. Retry budget consistency check (when max_attempts is recorded).
		if j.MaxAttempts > 0 {
			used := j.AttemptsUsed
			if used == 0 {
				used = len(j.Attempts)
			}
			passed := uint32(used) <= j.MaxAttempts
			reason := "MATCH"
			detail := ""
			if !passed {
				reason = "RETRY_BUDGET_EXCEEDED"
				detail = fmt.Sprintf("job %s used %d attempts exceeding budget %d", j.JobID, used, j.MaxAttempts)
			}
			diffs = append(diffs, EvalCheckDiff{
				Check:      checkName("retry_budget", j.JobID),
				Passed:     passed,
				Recorded:   fmt.Sprintf("%d", used),
				Candidate:  fmt.Sprintf("<=%d", j.MaxAttempts),
				ReasonCode: reason,
				Detail:     detail,
			})
		}
	}

	// If RequireMigratableCheckpoints was requested on a bundle with 0 jobs, flag it explicitly.
	if canonPolicy.RequireMigratableCheckpoints && len(jobs) == 0 {
		diffs = append(diffs, EvalCheckDiff{
			Check:      "checkpoint_migratable",
			Passed:     false,
			Recorded:   "NONE",
			Candidate:  "DURABLE_CONTROLLER",
			ReasonCode: "NO_JOBS_IN_TRACE",
			Detail:     "trace bundle contained no jobs to verify checkpoint portability",
		})
	}

	passedCount, failedCount := 0, 0
	for _, d := range diffs {
		if d.Passed {
			passedCount++
		} else {
			failedCount++
		}
	}
	passRate := 1.0
	if len(diffs) > 0 {
		passRate = math.Round(float64(passedCount)/float64(len(diffs))*10000) / 10000
	}

	var policyPtr *ReplayPolicy
	if !canonPolicy.IsEmpty() {
		p := canonPolicy
		policyPtr = &p
	}

	evalID := bundle.EvalID
	if evalID == "" {
		evalID = "EV1"
	}
	owner := bundle.Owner
	if owner == "" {
		owner = "owner"
	}
	subject := bundle.Subject
	if subject == "" {
		subject = "offline-eval"
	}
	sourceType := bundle.SourceType
	if sourceType == "" {
		sourceType = "fixture"
	}
	sourceID := bundle.SourceID
	if sourceID == "" {
		sourceID = "fixture"
	}

	report := EvalReport{
		EvalID:      evalID,
		Owner:       owner,
		Subject:     subject,
		SourceType:  sourceType,
		SourceID:    sourceID,
		TraceID:     bundle.TraceID,
		SideEffects: SideEffectsDisabled,
		Redacted:    true,
		TotalChecks: len(diffs),
		Passed:      passedCount,
		Failed:      failedCount,
		PassRate:    passRate,
		Policy:      policyPtr,
		Diffs:       diffs,
		Summary:     summary,
		CreatedAt:   bundle.CreatedAt.UTC(),
	}

	sanitized, _, err := SanitizeReport(report)
	if err != nil {
		return EvalReport{}, err
	}
	return sanitized, nil
}

func hasSatisfiedApproval(j TraceJob, approvalByID map[string]TraceApproval) bool {
	if j.ApprovalID == "" {
		return false
	}
	if a, ok := approvalByID[j.ApprovalID]; ok {
		return a.State == "APPROVED" || a.State == "CONSUMED"
	}
	return true
}

func observedTargetOS(j TraceJob) string {
	for i := len(j.Attempts) - 1; i >= 0; i-- {
		if j.Attempts[i].WorkerOS != "" && j.Attempts[i].WorkerOS != "ANY" {
			return j.Attempts[i].WorkerOS
		}
	}
	if j.ProfileTargetOS != "" && j.ProfileTargetOS != "ANY" {
		return j.ProfileTargetOS
	}
	if len(j.Checkpoints) > 0 {
		if last := j.Checkpoints[len(j.Checkpoints)-1]; last.SourceOS != "" {
			return last.SourceOS
		}
	}
	if j.RequiredOS != "" {
		return j.RequiredOS
	}
	return "UNKNOWN"
}

func observedTargetArch(j TraceJob) string {
	for i := len(j.Attempts) - 1; i >= 0; i-- {
		if j.Attempts[i].WorkerArch != "" && j.Attempts[i].WorkerArch != "ANY" {
			return j.Attempts[i].WorkerArch
		}
	}
	if j.ProfileTargetArch != "" && j.ProfileTargetArch != "ANY" {
		return j.ProfileTargetArch
	}
	if len(j.Checkpoints) > 0 {
		if last := j.Checkpoints[len(j.Checkpoints)-1]; last.SourceArch != "" {
			return last.SourceArch
		}
	}
	if j.RequiredArch != "" {
		return j.RequiredArch
	}
	return "UNKNOWN"
}

func hasMigratedAttempt(j TraceJob) bool {
	for _, a := range j.Attempts {
		if a.MigratedFromDeviceID != "" {
			return true
		}
	}
	return false
}

func evaluateCheckpointMigratable(check string, j TraceJob, required bool) EvalCheckDiff {
	if len(j.Checkpoints) == 0 {
		if required {
			if j.MigratableRequested {
				return EvalCheckDiff{
					Check:      check,
					Passed:     true,
					Recorded:   "MIGRATABLE_POLICY",
					Candidate:  "DURABLE_CONTROLLER",
					ReasonCode: "MATCH",
					Detail:     "job declared migratable checkpoint policy with no checkpoint needed",
				}
			}
			return EvalCheckDiff{
				Check:      check,
				Passed:     false,
				Recorded:   "LOCAL_ONLY",
				Candidate:  "DURABLE_CONTROLLER",
				ReasonCode: "CHECKPOINT_NOT_MIGRATABLE",
				Detail:     fmt.Sprintf("job %s lacks durable portable checkpoints", j.JobID),
			}
		}
		return EvalCheckDiff{
			Check:      check,
			Passed:     true,
			Recorded:   "MIGRATABLE_POLICY",
			Candidate:  "ANY",
			ReasonCode: "MATCH",
		}
	}

	allDurablePortable := true
	recordedMode := "DURABLE_CONTROLLER"
	nonPortableID := ""
	for _, cp := range j.Checkpoints {
		mode := cp.StorageMode
		if mode == "" {
			mode = "LOCAL_ONLY"
		}
		if mode != "DURABLE_CONTROLLER" || !cp.Portable {
			allDurablePortable = false
			recordedMode = mode
			nonPortableID = cp.CheckpointID
			break
		}
	}
	if allDurablePortable {
		return EvalCheckDiff{
			Check:      check,
			Passed:     true,
			Recorded:   "DURABLE_CONTROLLER",
			Candidate:  "DURABLE_CONTROLLER",
			ReasonCode: "MATCH",
		}
	}
	if required {
		return EvalCheckDiff{
			Check:      check,
			Passed:     false,
			Recorded:   recordedMode,
			Candidate:  "DURABLE_CONTROLLER",
			ReasonCode: "CHECKPOINT_NOT_MIGRATABLE",
			Detail:     fmt.Sprintf("checkpoint %s is %s (portable=false)", nonPortableID, recordedMode),
		}
	}
	return EvalCheckDiff{
		Check:      check,
		Passed:     true,
		Recorded:   recordedMode,
		Candidate:  "ANY",
		ReasonCode: "MATCH",
	}
}

func evaluateCheckpointContinuity(check string, j TraceJob) EvalCheckDiff {
	var prevGen uint32
	var prevProcessed uint64
	hasPortableDurable := false

	for _, cp := range j.Checkpoints {
		if cp.ProcessedRecords > cp.TotalRecords {
			return EvalCheckDiff{
				Check:      check,
				Passed:     false,
				Recorded:   fmt.Sprintf("%d/%d", cp.ProcessedRecords, cp.TotalRecords),
				Candidate:  "processed<=total",
				ReasonCode: "CHECKPOINT_CONTINUITY_VIOLATION",
				Detail:     fmt.Sprintf("checkpoint %s processed_records exceeds total_records", cp.CheckpointID),
			}
		}
		if cp.Generation <= prevGen {
			return EvalCheckDiff{
				Check:      check,
				Passed:     false,
				Recorded:   fmt.Sprintf("gen=%d after gen=%d", cp.Generation, prevGen),
				Candidate:  "strictly_increasing_generation",
				ReasonCode: "CHECKPOINT_CONTINUITY_VIOLATION",
				Detail:     fmt.Sprintf("checkpoint %s generation is not monotonic", cp.CheckpointID),
			}
		}
		if cp.ProcessedRecords < prevProcessed {
			return EvalCheckDiff{
				Check:      check,
				Passed:     false,
				Recorded:   fmt.Sprintf("records=%d after %d", cp.ProcessedRecords, prevProcessed),
				Candidate:  "monotonic_records",
				ReasonCode: "CHECKPOINT_CONTINUITY_VIOLATION",
				Detail:     fmt.Sprintf("checkpoint %s regressed processed_records", cp.CheckpointID),
			}
		}
		if cp.StorageMode == "DURABLE_CONTROLLER" && cp.Portable {
			hasPortableDurable = true
		}
		prevGen = cp.Generation
		prevProcessed = cp.ProcessedRecords
	}

	migrations := 0
	for _, a := range j.Attempts {
		if a.MigratedFromDeviceID == "" {
			continue
		}
		migrations++
		if a.MigratedFromDeviceID == a.WorkerID {
			return EvalCheckDiff{
				Check:      check,
				Passed:     false,
				Recorded:   fmt.Sprintf("%s->%s", a.MigratedFromDeviceID, a.WorkerID),
				Candidate:  "distinct_worker_migration",
				ReasonCode: "MIGRATION_PROVENANCE_INVALID",
				Detail:     fmt.Sprintf("attempt %s claims migration from same device %s", a.AttemptID, a.WorkerID),
			}
		}
		if !hasPortableDurable {
			return EvalCheckDiff{
				Check:      check,
				Passed:     false,
				Recorded:   fmt.Sprintf("migrated_from=%s without portable checkpoint", a.MigratedFromDeviceID),
				Candidate:  "DURABLE_CONTROLLER+portable",
				ReasonCode: "MIGRATION_PROVENANCE_INVALID",
				Detail:     fmt.Sprintf("attempt %s migrated without a durable portable checkpoint", a.AttemptID),
			}
		}
	}

	rec := fmt.Sprintf("checkpoints=%d,migrations=%d", len(j.Checkpoints), migrations)
	return EvalCheckDiff{
		Check:      check,
		Passed:     true,
		Recorded:   rec,
		Candidate:  "CONTINUOUS",
		ReasonCode: "MATCH",
	}
}

func canonicalJobs(in []TraceJob) []TraceJob {
	if len(in) == 0 {
		return nil
	}
	out := make([]TraceJob, len(in))
	for i, j := range in {
		cp := j
		if len(j.Attempts) > 0 {
			cp.Attempts = make([]TraceAttempt, len(j.Attempts))
			copy(cp.Attempts, j.Attempts)
			slices.SortFunc(cp.Attempts, func(a, b TraceAttempt) int {
				return strings.Compare(a.AttemptID, b.AttemptID)
			})
		}
		if len(j.Checkpoints) > 0 {
			cp.Checkpoints = make([]TraceCheckpoint, len(j.Checkpoints))
			copy(cp.Checkpoints, j.Checkpoints)
			slices.SortFunc(cp.Checkpoints, func(a, b TraceCheckpoint) int {
				if a.Generation != b.Generation {
					if a.Generation < b.Generation {
						return -1
					}
					return 1
				}
				return strings.Compare(a.CheckpointID, b.CheckpointID)
			})
		}
		out[i] = cp
	}
	slices.SortFunc(out, func(a, b TraceJob) int {
		return strings.Compare(a.JobID, b.JobID)
	})
	return out
}

func canonicalApprovals(in []TraceApproval) []TraceApproval {
	if len(in) == 0 {
		return nil
	}
	out := make([]TraceApproval, len(in))
	copy(out, in)
	slices.SortFunc(out, func(a, b TraceApproval) int {
		return strings.Compare(a.ApprovalID, b.ApprovalID)
	})
	return out
}

func canonicalAuditEvents(in []TraceAuditEvent) []TraceAuditEvent {
	if len(in) == 0 {
		return nil
	}
	out := make([]TraceAuditEvent, len(in))
	copy(out, in)
	slices.SortFunc(out, func(a, b TraceAuditEvent) int {
		if a.ID != b.ID {
			if a.ID < b.ID {
				return -1
			}
			return 1
		}
		if c := strings.Compare(a.Action, b.Action); c != 0 {
			return c
		}
		if c := strings.Compare(a.ResourceID, b.ResourceID); c != 0 {
			return c
		}
		return strings.Compare(a.Outcome, b.Outcome)
	})
	return out
}

func buildSummary(jobs []TraceJob, auditEvents []TraceAuditEvent) EvalTraceSummary {
	summary := EvalTraceSummary{
		JobsEvaluated:        len(jobs),
		AuditEventsEvaluated: len(auditEvents),
	}
	migratedSet := map[string]struct{}{}
	for _, j := range jobs {
		summary.AttemptsEvaluated += len(j.Attempts)
		summary.CheckpointsEvaluated += len(j.Checkpoints)
		var attRun, attCP int64
		for _, a := range j.Attempts {
			attRun += max(a.RuntimeMS, 0)
			attCP += max(a.CheckpointMS, 0)
			if a.MigratedFromDeviceID != "" {
				summary.MigrationsObserved++
				migratedSet[a.MigratedFromDeviceID] = struct{}{}
			}
		}
		if j.RuntimeMS > 0 {
			summary.TotalRuntimeMS += j.RuntimeMS
		} else {
			summary.TotalRuntimeMS += attRun
		}
		if j.CheckpointMS > 0 {
			summary.TotalCheckpointMS += j.CheckpointMS
		} else {
			summary.TotalCheckpointMS += attCP
		}
	}
	if len(migratedSet) > 0 {
		ids := make([]string, 0, len(migratedSet))
		for id := range migratedSet {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		summary.MigratedFromDeviceIDs = ids
	}
	return summary
}
