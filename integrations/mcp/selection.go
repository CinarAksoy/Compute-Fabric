package mcpserver

import (
	"fmt"
	"sort"

	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
)

// Route constants returned by EvaluateRoute.
const (
	RouteLocal       = "local"
	RouteFabric      = "fabric"
	RouteWait        = "wait"
	RouteBlocked     = "blocked"
	RouteUnsupported = "unsupported"
	RouteNoOp        = "no_op"
)

// Suggested next-action constants returned by EvaluateRoute.
const (
	ActionRunLocal          = "run_local"
	ActionPrepareSnapshot   = "prepare_snapshot"
	ActionWaitAndRefresh    = "wait_and_refresh"
	ActionReportBlocker     = "report_blocker"
	ActionReportUnsupported = "report_unsupported"
	ActionSkipTests         = "skip_tests"
)

// LocalCapacity constants distinguishing unknown capacity from known insufficiency.
const (
	LocalCapacitySufficient     = "sufficient"
	LocalCapacityInsufficient   = "insufficient"
	LocalCapacityIncompatibleOS = "incompatible_os"
	LocalCapacityUnknown        = "unknown"
	LocalCapacityNotApplicable  = "not_applicable"
)

// SummarizeProjects returns sorted safe project aliases and selection preferences
// without ever disclosing local filesystem paths, credentials, or excluded rules.
func SummarizeProjects(cfg *Config) ([]string, []ProjectPolicySummary) {
	aliases := make([]string, 0, len(cfg.Projects))
	for alias := range cfg.Projects {
		aliases = append(aliases, alias)
	}
	sort.Strings(aliases)

	permitted := make([]string, 0, len(aliases))
	summaries := make([]ProjectPolicySummary, 0, len(aliases))
	for _, alias := range aliases {
		p := cfg.Projects[alias]
		pref := NormalizePreference(p.Preference)
		remoteAllowed := !p.Disabled && pref != PreferenceLocalOnly
		if remoteAllowed {
			permitted = append(permitted, alias)
		}
		summaries = append(summaries, ProjectPolicySummary{
			Alias:         alias,
			Preference:    pref,
			Disabled:      p.Disabled,
			RemoteAllowed: remoteAllowed,
		})
	}
	return permitted, summaries
}

func toRecommendedTarget(t DiscoveredProfileTarget) *RecommendedTarget {
	return &RecommendedTarget{
		DeviceID:           t.DeviceID,
		DisplayName:        t.DisplayName,
		Status:             t.Status,
		Availability:       t.Availability,
		Fresh:              t.Fresh,
		ProfileID:          t.ProfileID,
		ProfileVersion:     t.ProfileVersion,
		ProfileRevision:    t.ProfileRevision,
		TargetOS:           t.TargetOS,
		TargetArch:         t.TargetArch,
		EffectiveMaxCPU:    t.EffectiveMaxCPU,
		EffectiveMaxMemMiB: t.EffectiveMaxMemMiB,
		EffectiveMaxSec:    t.EffectiveMaxSec,
	}
}

func targetFitsRequestedLimits(t DiscoveredProfileTarget, in DiscoverProfilesInput) bool {
	if in.CPUCores > 0 && t.EffectiveMaxCPU > 0 && in.CPUCores > t.EffectiveMaxCPU {
		return false
	}
	if in.MemoryMiB > 0 && t.EffectiveMaxMemMiB > 0 && in.MemoryMiB > t.EffectiveMaxMemMiB {
		return false
	}
	if in.TimeoutSeconds > 0 && t.EffectiveMaxSec > 0 && in.TimeoutSeconds > t.EffectiveMaxSec {
		return false
	}
	return true
}

func assessLocalCapacity(in DiscoverProfilesInput, reqOS, reqArch string) string {
	if in.WorkloadKind == "docs" {
		return LocalCapacityNotApplicable
	}
	if in.LocalGoAvailable != nil && !*in.LocalGoAvailable {
		return LocalCapacityInsufficient
	}
	if reqOS == "LINUX" && in.LocalOS != "" && in.LocalOS != "LINUX" && in.LocalOS != "UNKNOWN" {
		// A Windows/macOS host offering local Linux containers is eligible for Linux tests.
		if in.LocalLinuxContainers != nil && *in.LocalLinuxContainers {
			return LocalCapacitySufficient
		}
		return LocalCapacityIncompatibleOS
	}
	if reqOS == "WINDOWS" && in.LocalOS != "" && in.LocalOS != "WINDOWS" && in.LocalOS != "UNKNOWN" {
		return LocalCapacityIncompatibleOS
	}
	if reqArch != "" && reqArch != "ANY" && in.LocalArch != "" && in.LocalArch != "UNKNOWN" && in.LocalArch != reqArch {
		return LocalCapacityIncompatibleOS
	}
	if in.LocalGoAvailable != nil && *in.LocalGoAvailable {
		return LocalCapacitySufficient
	}
	return LocalCapacityUnknown
}

// EvaluateRoute computes a deterministic, explainable execution recommendation from
// owner-configured project policy, bounded workload facts, discovered Worker targets,
// and optional comparable historical timings. It never uploads source files or invokes
// project scripts; Controller and Worker still enforce placement and admission.
func EvaluateRoute(cfg *Config, in DiscoverProfilesInput, targets []DiscoveredProfileTarget, journal *Journal) RouteRecommendation {
	reqOS := in.RequiredOS
	if reqOS == "" {
		reqOS = in.TargetOS
	}
	if reqOS == "" {
		reqOS = "ANY"
	}
	reqArch := in.RequiredArch
	if reqArch == "" {
		reqArch = in.TargetArch
	}
	if reqArch == "" {
		reqArch = "ANY"
	}
	localCap := assessLocalCapacity(in, reqOS, reqArch)

	// 1. Explicit local-only request always takes precedence.
	if in.ExplicitLocalOnly {
		return RouteRecommendation{
			Route:               RouteLocal,
			ReasonCode:          "EXPLICIT_LOCAL_ONLY",
			Reason:              "Explicit local-only request: run locally if possible and keep all project data local.",
			LocalCapacityStatus: localCap,
			SuggestedNextAction: ActionRunLocal,
		}
	}

	// 2. Documentation edit with no requested test work avoids snapshots and jobs.
	if in.WorkloadKind == "docs" {
		return RouteRecommendation{
			Route:               RouteNoOp,
			ReasonCode:          "DOCS_NO_TEST_WORK",
			Reason:              "Documentation-only edit requires no snapshot upload or remote test execution.",
			LocalCapacityStatus: LocalCapacityNotApplicable,
			SuggestedNextAction: ActionSkipTests,
		}
	}

	// 3. Enforce owner-configured project authorization, disabled flag, and local_only preference.
	projectPref := PreferenceAuto
	resolvedAlias := in.ProjectAlias
	if resolvedAlias != "" {
		p, ok := cfg.Projects[resolvedAlias]
		if !ok {
			return RouteRecommendation{
				Route:               RouteBlocked,
				ReasonCode:          "PROJECT_UNAUTHORIZED",
				Reason:              fmt.Sprintf("Project alias %q is not authorized in owner MCP configuration.", resolvedAlias),
				LocalCapacityStatus: localCap,
				SuggestedNextAction: ActionReportBlocker,
			}
		}
		if p.Disabled {
			return RouteRecommendation{
				Route:               RouteLocal,
				ReasonCode:          "PROJECT_DISABLED",
				Reason:              fmt.Sprintf("Project %q is explicitly disabled for Compute Fabric; keep execution local.", resolvedAlias),
				LocalCapacityStatus: localCap,
				SuggestedNextAction: ActionRunLocal,
			}
		}
		projectPref = NormalizePreference(p.Preference)
		if projectPref == PreferenceLocalOnly {
			return RouteRecommendation{
				Route:               RouteLocal,
				ReasonCode:          "PROJECT_LOCAL_ONLY",
				Reason:              fmt.Sprintf("Project %q is configured as local_only; keep project data local and run locally if possible.", resolvedAlias),
				LocalCapacityStatus: localCap,
				SuggestedNextAction: ActionRunLocal,
			}
		}
	} else {
		permitted, summaries := SummarizeProjects(cfg)
		if len(summaries) > 0 && len(permitted) == 0 {
			return RouteRecommendation{
				Route:               RouteLocal,
				ReasonCode:          "PROJECT_LOCAL_ONLY",
				Reason:              "All configured projects are local_only or disabled; keep project data local.",
				LocalCapacityStatus: localCap,
				SuggestedNextAction: ActionRunLocal,
			}
		}
		if len(permitted) == 1 {
			resolvedAlias = permitted[0]
			projectPref = NormalizePreference(cfg.Projects[resolvedAlias].Preference)
		}
	}

	// 4. Route bounded multi-workload requests (batch, gpu_demo) when explicitly requested,
	// while keeping Step 11 go-test routing and arbitrary unsupported workload rejections unchanged.
	if in.WorkloadKind == "batch" || in.ProfileID == "batch" {
		return evaluateBatchRoute(in, targets, localCap)
	}
	if in.WorkloadKind == "gpu_demo" || in.ProfileID == "gpu_demo" {
		return evaluateGPUDemoRoute(in, targets, localCap)
	}
	if in.WorkloadKind != "" && in.WorkloadKind != scheduler.ProfileIDGoTest {
		return RouteRecommendation{
			Route:               RouteUnsupported,
			ReasonCode:          "UNSUPPORTED_WORKLOAD",
			Reason:              fmt.Sprintf("Workload kind %q is unsupported; supported bounded workloads are go-test, batch, and gpu_demo.", in.WorkloadKind),
			LocalCapacityStatus: localCap,
			SuggestedNextAction: ActionReportUnsupported,
		}
	}
	if in.ProfileID != "" && in.ProfileID != scheduler.ProfileIDGoTest {
		return RouteRecommendation{
			Route:               RouteUnsupported,
			ReasonCode:          "UNSUPPORTED_PROFILE",
			Reason:              fmt.Sprintf("Profile %q is unsupported; supported profiles/workloads are go-test, batch, and gpu_demo.", in.ProfileID),
			LocalCapacityStatus: localCap,
			SuggestedNextAction: ActionReportUnsupported,
		}
	}
	if in.RequiresNetwork || in.RequiresExternalServices {
		return RouteRecommendation{
			Route:               RouteUnsupported,
			ReasonCode:          "EXTERNAL_SERVICES_UNSUPPORTED",
			Reason:              "The go-test profile runs offline (network=none) and cannot run suites requiring network access or external services.",
			LocalCapacityStatus: localCap,
			SuggestedNextAction: ActionReportUnsupported,
		}
	}
	if reqOS == "WINDOWS" {
		return RouteRecommendation{
			Route:               RouteUnsupported,
			ReasonCode:          "INCOMPATIBLE_TARGET_OS",
			Reason:              "The go-test profile only supports LINUX container targets; WINDOWS targets are unsupported on Fabric.",
			LocalCapacityStatus: localCap,
			SuggestedNextAction: ActionReportUnsupported,
		}
	}

	// 5. Inspect discovered targets matching go-test, target platform, limits, freshness, and slot availability.
	var (
		readyTarget    *DiscoveredProfileTarget
		busyTarget     *DiscoveredProfileTarget
		limitsMismatch bool
		sawStaleOrOff  bool
	)
	for i := range targets {
		t := targets[i]
		if t.Status == "STALE" || t.Status == "OFFLINE" {
			sawStaleOrOff = true
			continue
		}
		if t.ProfileID != scheduler.ProfileIDGoTest || !t.Fresh {
			continue
		}
		if reqOS != "ANY" && t.TargetOS != reqOS {
			continue
		}
		if reqArch != "ANY" && t.TargetArch != reqArch {
			continue
		}
		if !targetFitsRequestedLimits(t, in) {
			limitsMismatch = true
			continue
		}
		if t.Status == "READY" && readyTarget == nil {
			cp := t
			readyTarget = &cp
		} else if t.Status == "BUSY" && busyTarget == nil {
			cp := t
			busyTarget = &cp
		}
	}

	var history *MeasuredTimingSummary
	if journal != nil && resolvedAlias != "" {
		cand := readyTarget
		if cand == nil {
			cand = busyTarget
		}
		if cand != nil {
			history = journal.ComparableTiming(resolvedAlias, cand.ProfileID, cand.ProfileRevision, cand.TargetOS, cand.TargetArch)
		}
	}

	// 6. Case A: Local execution cannot cover the workload (Linux required on non-Linux without local Linux containers, or local Go missing).
	if localCap == LocalCapacityIncompatibleOS || localCap == LocalCapacityInsufficient {
		if readyTarget != nil {
			code := "LINUX_TARGET_REQUIRED_FABRIC"
			msg := fmt.Sprintf("Target %s/%s cannot run natively on local host; use ready Compute Fabric Worker %s (%s rev %s).",
				readyTarget.TargetOS, readyTarget.TargetArch, readyTarget.DeviceID, readyTarget.ProfileID, shortRev(readyTarget.ProfileRevision))
			if localCap == LocalCapacityInsufficient {
				code = "LOCAL_TOOLCHAIN_MISSING_FABRIC_READY"
				msg = fmt.Sprintf("Local Go toolchain is unavailable; use ready Compute Fabric Worker %s (%s rev %s).",
					readyTarget.DeviceID, readyTarget.ProfileID, shortRev(readyTarget.ProfileRevision))
			}
			return RouteRecommendation{
				Route:               RouteFabric,
				ReasonCode:          code,
				Reason:              msg,
				LocalCapacityStatus: localCap,
				SuggestedNextAction: ActionPrepareSnapshot,
				MatchingTarget:      toRecommendedTarget(*readyTarget),
				MeasuredHistory:     history,
			}
		}
		if busyTarget != nil {
			return RouteRecommendation{
				Route:               RouteWait,
				ReasonCode:          "WORKER_BUSY",
				Reason:              fmt.Sprintf("Compatible Fabric Worker %s is currently busy (single slot occupied); wait and refresh discovery.", busyTarget.DeviceID),
				LocalCapacityStatus: localCap,
				SuggestedNextAction: ActionWaitAndRefresh,
				MatchingTarget:      toRecommendedTarget(*busyTarget),
				MeasuredHistory:     history,
			}
		}
		if limitsMismatch {
			return RouteRecommendation{
				Route:               RouteBlocked,
				ReasonCode:          "LIMITS_EXCEED_PROFILE",
				Reason:              "Requested CPU, memory, or timeout exceeds the effective limits of all compatible Fabric Workers.",
				LocalCapacityStatus: localCap,
				SuggestedNextAction: ActionReportBlocker,
			}
		}
		reason := "No fresh, compatible Compute Fabric Worker is available and local execution does not match the required target."
		if sawStaleOrOff {
			reason = "Fabric Worker is offline or stale and local execution does not match the required target; wait or report the blocker."
		}
		return RouteRecommendation{
			Route:               RouteBlocked,
			ReasonCode:          "NO_COMPATIBLE_WORKER",
			Reason:              reason,
			LocalCapacityStatus: localCap,
			SuggestedNextAction: ActionReportBlocker,
		}
	}

	// 7. Case B: Project owner policy prefers Fabric when a compatible profile fits.
	if projectPref == PreferencePreferFabric {
		if readyTarget != nil {
			return RouteRecommendation{
				Route:               RouteFabric,
				ReasonCode:          "POLICY_PREFER_FABRIC",
				Reason:              fmt.Sprintf("Project preference is prefer_fabric and Worker %s (%s %s/%s) fits; route to Compute Fabric.", readyTarget.DeviceID, readyTarget.ProfileID, readyTarget.TargetOS, readyTarget.TargetArch),
				PolicyAssisted:      true,
				LocalCapacityStatus: localCap,
				SuggestedNextAction: ActionPrepareSnapshot,
				MatchingTarget:      toRecommendedTarget(*readyTarget),
				MeasuredHistory:     history,
			}
		}
		if busyTarget != nil {
			return RouteRecommendation{
				Route:               RouteWait,
				ReasonCode:          "WORKER_BUSY",
				Reason:              fmt.Sprintf("Project prefers Compute Fabric, but Worker %s is currently busy; wait and refresh discovery.", busyTarget.DeviceID),
				PolicyAssisted:      true,
				LocalCapacityStatus: localCap,
				SuggestedNextAction: ActionWaitAndRefresh,
				MatchingTarget:      toRecommendedTarget(*busyTarget),
				MeasuredHistory:     history,
			}
		}
		if limitsMismatch {
			return RouteRecommendation{
				Route:               RouteBlocked,
				ReasonCode:          "LIMITS_EXCEED_PROFILE",
				Reason:              "Requested limits exceed all compatible Fabric Workers; lower limits or report mismatch.",
				PolicyAssisted:      true,
				LocalCapacityStatus: localCap,
				SuggestedNextAction: ActionReportBlocker,
			}
		}
		if localCap == LocalCapacitySufficient {
			return RouteRecommendation{
				Route:               RouteLocal,
				ReasonCode:          "FABRIC_UNAVAILABLE_LOCAL_FALLBACK",
				Reason:              "No compatible Fabric Worker is online, and equivalent local execution is available; fall back to local execution.",
				LocalCapacityStatus: localCap,
				SuggestedNextAction: ActionRunLocal,
			}
		}
		return RouteRecommendation{
			Route:               RouteBlocked,
			ReasonCode:          "NO_COMPATIBLE_WORKER",
			Reason:              "Project prefers Compute Fabric, no compatible Worker is ready, and local capacity is not confirmed equivalent.",
			LocalCapacityStatus: localCap,
			SuggestedNextAction: ActionReportBlocker,
		}
	}

	// 8. Case C: Auto mode with equivalent local execution available.
	if localCap == LocalCapacitySufficient {
		var mt *RecommendedTarget
		if readyTarget != nil {
			mt = toRecommendedTarget(*readyTarget)
		}
		if reqOS == "LINUX" && in.LocalOS != "" && in.LocalOS != "LINUX" && in.LocalLinuxContainers != nil && *in.LocalLinuxContainers {
			return RouteRecommendation{
				Route:               RouteLocal,
				ReasonCode:          "LOCAL_CONTAINERS_AVAILABLE",
				Reason:              "Local host offers Linux containers matching the required target in auto mode; local container execution covers the test without remote transfer.",
				LocalCapacityStatus: localCap,
				SuggestedNextAction: ActionRunLocal,
				MatchingTarget:      mt,
				MeasuredHistory:     history,
			}
		}
		return RouteRecommendation{
			Route:               RouteLocal,
			ReasonCode:          "LOCAL_SUFFICIENT_AUTO",
			Reason:              "Small native Go test in auto mode is covered by local Go; prefer local execution and avoid unnecessary remote upload.",
			LocalCapacityStatus: localCap,
			SuggestedNextAction: ActionRunLocal,
			MatchingTarget:      mt,
			MeasuredHistory:     history,
		}
	}

	// 9. Case D: Auto mode with UNKNOWN local capacity (distinct from known insufficiency).
	if readyTarget != nil {
		if reqOS == "LINUX" {
			return RouteRecommendation{
				Route:               RouteFabric,
				ReasonCode:          "LOCAL_CAPACITY_UNKNOWN_FABRIC_READY",
				Reason:              fmt.Sprintf("Local Linux capability is unknown and Fabric Worker %s offers ready %s (%s/%s); use Compute Fabric for verified Linux execution.", readyTarget.DeviceID, readyTarget.ProfileID, readyTarget.TargetOS, readyTarget.TargetArch),
				LocalCapacityStatus: LocalCapacityUnknown,
				SuggestedNextAction: ActionPrepareSnapshot,
				MatchingTarget:      toRecommendedTarget(*readyTarget),
				MeasuredHistory:     history,
			}
		}
		return RouteRecommendation{
			Route:               RouteLocal,
			ReasonCode:          "LOCAL_CAPACITY_UNKNOWN_CHECK_LOCAL",
			Reason:              fmt.Sprintf("Local Go capacity was not reported; in auto mode prefer local execution for small platform-independent tests if local Go is installed, or use ready Fabric Worker %s for Linux-required/isolated runs.", readyTarget.DeviceID),
			LocalCapacityStatus: LocalCapacityUnknown,
			SuggestedNextAction: ActionRunLocal,
			MatchingTarget:      toRecommendedTarget(*readyTarget),
			MeasuredHistory:     history,
		}
	}
	if busyTarget != nil {
		return RouteRecommendation{
			Route:               RouteWait,
			ReasonCode:          "WORKER_BUSY",
			Reason:              fmt.Sprintf("Fabric Worker %s is currently busy and local capacity is unknown; wait and refresh or verify local Go availability.", busyTarget.DeviceID),
			LocalCapacityStatus: LocalCapacityUnknown,
			SuggestedNextAction: ActionWaitAndRefresh,
			MatchingTarget:      toRecommendedTarget(*busyTarget),
			MeasuredHistory:     history,
		}
	}
	if limitsMismatch {
		return RouteRecommendation{
			Route:               RouteBlocked,
			ReasonCode:          "LIMITS_EXCEED_PROFILE",
			Reason:              "Requested limits exceed all compatible Fabric Workers.",
			LocalCapacityStatus: LocalCapacityUnknown,
			SuggestedNextAction: ActionReportBlocker,
		}
	}
	return RouteRecommendation{
		Route:               RouteBlocked,
		ReasonCode:          "NO_COMPATIBLE_WORKER",
		Reason:              "No fresh compatible Compute Fabric Worker is available and local capacity is unknown.",
		LocalCapacityStatus: LocalCapacityUnknown,
		SuggestedNextAction: ActionReportBlocker,
	}
}

func evaluateBatchRoute(in DiscoverProfilesInput, targets []DiscoveredProfileTarget, localCap string) RouteRecommendation {
	var readyTarget, busyTarget *DiscoveredProfileTarget
	limitsMismatch := false
	for i := range targets {
		t := targets[i]
		if !t.Fresh || t.ProfileID != "batch" {
			continue
		}
		if !targetFitsRequestedLimits(t, in) {
			limitsMismatch = true
			continue
		}
		if t.Status == "READY" && readyTarget == nil {
			cp := t
			readyTarget = &cp
		} else if t.Status == "BUSY" && busyTarget == nil {
			cp := t
			busyTarget = &cp
		}
	}
	if readyTarget != nil {
		return RouteRecommendation{
			Route:               RouteFabric,
			ReasonCode:          "BATCH_WORKER_READY",
			Reason:              fmt.Sprintf("Checkpoint-capable Fabric Worker %s is ready for cooperative batch execution.", readyTarget.DeviceID),
			LocalCapacityStatus: localCap,
			SuggestedNextAction: "submit_job",
			MatchingTarget:      toRecommendedTarget(*readyTarget),
		}
	}
	if busyTarget != nil {
		return RouteRecommendation{
			Route:               RouteWait,
			ReasonCode:          "WORKER_BUSY",
			Reason:              fmt.Sprintf("Checkpoint-capable Fabric Worker %s is currently busy or paused by owner activity; wait and refresh discovery.", busyTarget.DeviceID),
			LocalCapacityStatus: localCap,
			SuggestedNextAction: ActionWaitAndRefresh,
			MatchingTarget:      toRecommendedTarget(*busyTarget),
		}
	}
	if limitsMismatch {
		return RouteRecommendation{
			Route:               RouteBlocked,
			ReasonCode:          "LIMITS_EXCEED_PROFILE",
			Reason:              "Requested batch limits exceed available checkpoint-capable Worker limits.",
			LocalCapacityStatus: localCap,
			SuggestedNextAction: ActionReportBlocker,
		}
	}
	return RouteRecommendation{
		Route:               RouteBlocked,
		ReasonCode:          "NO_COMPATIBLE_WORKER",
		Reason:              "No fresh checkpoint-capable Compute Fabric Worker is available for batch execution.",
		LocalCapacityStatus: localCap,
		SuggestedNextAction: ActionReportBlocker,
	}
}

func evaluateGPUDemoRoute(in DiscoverProfilesInput, targets []DiscoveredProfileTarget, localCap string) RouteRecommendation {
	minVRAM := in.MinVRAMMiB
	if minVRAM == 0 {
		minVRAM = scheduler.MinGPUVRAM
	}
	var readyTarget, busyTarget *DiscoveredProfileTarget
	limitsMismatch := false
	for i := range targets {
		t := targets[i]
		if !t.Fresh || t.ProfileID != "gpu_demo" || t.GPURuntime != scheduler.GPURuntime {
			continue
		}
		if t.GPUAvailableVRAMMiB < minVRAM || !targetFitsRequestedLimits(t, in) {
			limitsMismatch = true
			continue
		}
		if t.Status == "READY" && readyTarget == nil {
			cp := t
			readyTarget = &cp
		} else if t.Status == "BUSY" && busyTarget == nil {
			cp := t
			busyTarget = &cp
		}
	}
	if readyTarget != nil {
		return RouteRecommendation{
			Route:               RouteFabric,
			ReasonCode:          "GPU_WORKER_READY",
			Reason:              fmt.Sprintf("NVIDIA GPU Worker %s (%s, %d MiB VRAM available) is ready for gpu_demo.", readyTarget.DeviceID, readyTarget.GPURuntime, readyTarget.GPUAvailableVRAMMiB),
			LocalCapacityStatus: localCap,
			SuggestedNextAction: "submit_job",
			MatchingTarget:      toRecommendedTarget(*readyTarget),
		}
	}
	if busyTarget != nil {
		return RouteRecommendation{
			Route:               RouteWait,
			ReasonCode:          "WORKER_BUSY",
			Reason:              fmt.Sprintf("NVIDIA GPU Worker %s is currently busy or paused by owner activity; wait and refresh discovery.", busyTarget.DeviceID),
			LocalCapacityStatus: localCap,
			SuggestedNextAction: ActionWaitAndRefresh,
			MatchingTarget:      toRecommendedTarget(*busyTarget),
		}
	}
	if limitsMismatch {
		return RouteRecommendation{
			Route:               RouteBlocked,
			ReasonCode:          "LIMITS_EXCEED_PROFILE",
			Reason:              "Requested VRAM or compute limits exceed available NVIDIA GPU Worker capacity.",
			LocalCapacityStatus: localCap,
			SuggestedNextAction: ActionReportBlocker,
		}
	}
	return RouteRecommendation{
		Route:               RouteBlocked,
		ReasonCode:          "NO_COMPATIBLE_WORKER",
		Reason:              "No fresh NVIDIA GPU Compute Fabric Worker satisfies the CUDA runtime and VRAM requirements.",
		LocalCapacityStatus: localCap,
		SuggestedNextAction: ActionReportBlocker,
	}
}

func shortRev(rev string) string {
	if len(rev) > 12 {
		return rev[:12]
	}
	return rev
}
