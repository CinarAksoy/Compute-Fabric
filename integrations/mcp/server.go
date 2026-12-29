package mcpserver

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"path"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/CinarAksoy/Compute-Fabric/internal/client"
	"github.com/CinarAksoy/Compute-Fabric/internal/gotest"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	"github.com/CinarAksoy/Compute-Fabric/internal/workspace"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Server wraps the official Go MCP SDK server with owner-configured bounds,
// scoped AgentClient access, private operation journaling, concurrency caps,
// and redacted stderr diagnostics.
type Server struct {
	cfg     *Config
	agent   *client.AgentClient
	journal *Journal
	logger  *slog.Logger
	sem     chan struct{}
	mcp     *mcp.Server
}

func NewServer(cfg *Config, logger *slog.Logger) (*Server, error) {
	if cfg == nil {
		return nil, errors.New("MCP config required")
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	httpClient, err := client.NewHTTP(cfg.ControllerURL, cfg.TrustedCAFile)
	if err != nil {
		return nil, err
	}
	// Allow longer streaming requests bounded by caller context deadlines.
	httpClient.Client.Timeout = time.Duration(cfg.Limits.DefaultRequestTimeoutSecond) * time.Second
	ac := client.NewAgentClient(httpClient, "")
	ac.TokenProvider = cfg.ReadToken

	journal, err := OpenJournal(cfg.StateDir)
	if err != nil {
		return nil, fmt.Errorf("open operation journal: %w", err)
	}
	if logger == nil {
		logger = slog.Default()
	}

	srv := &Server{
		cfg:     cfg,
		agent:   ac,
		journal: journal,
		logger:  logger,
		sem:     make(chan struct{}, cfg.Limits.MaxConcurrentRequests),
	}
	srv.mcp = mcp.NewServer(&mcp.Implementation{
		Name:    "compute-fabric-mcp",
		Title:   "Compute Fabric Delegated MCP Server",
		Version: "0.11.0",
	}, &mcp.ServerOptions{
		Logger:       logger,
		Instructions: srv.buildInstructions(),
	})
	srv.registerTools()
	return srv, nil
}

// buildInstructions returns concise, host-visible MCP initialization guidance
// exposing only safe project aliases and owner selection policies (never local
// paths, credentials, or excluded rules).
func (s *Server) buildInstructions() string {
	_, projects := SummarizeProjects(s.cfg)
	var b strings.Builder
	b.WriteString("Compute Fabric runs isolated offline Linux Go tests (profile go-test, network=none) on owner-approved Workers.\n")
	if len(projects) > 0 {
		b.WriteString("Configured projects (use project_alias):\n")
		for _, p := range projects {
			mode := p.Preference
			if p.Disabled {
				mode = "disabled"
			}
			fmt.Fprintf(&b, "- %s (mode=%s)\n", p.Alias, mode)
		}
	}
	b.WriteString("When to check Compute Fabric:\n")
	b.WriteString("- Call fabric_discover_profiles (read-only; creates no uploads or jobs) before running Go tests when tests require Linux (e.g. //go:build linux, /proc, or Linux syscalls) on a Windows/macOS host, when a project uses mode=prefer_fabric, or when local Go is missing/incompatible.\n")
	b.WriteString("- In mode=auto, run small platform-independent Go tests locally when local Go covers the test target.\n")
	b.WriteString("- Never upload or submit jobs for mode=local_only, disabled projects, explicit local-only requests, or documentation-only edits.\n")
	b.WriteString("- Never bypass a denied permission or approval by moving the same restricted work elsewhere.\n")
	b.WriteString("Remote test workflow: fabric_discover_profiles -> fabric_prepare_snapshot -> fabric_submit_tests -> poll fabric_get_job until terminal -> inspect failures via fabric_get_test_report (and fabric_read_artifact_slice for raw logs). After editing code locally, capture a new snapshot and submit a new job with a new operation_id to verify the fix.")
	return b.String()
}

func (s *Server) MCPServer() *mcp.Server { return s.mcp }

func (s *Server) RunStdio(ctx context.Context) error {
	return s.mcp.Run(ctx, &mcp.StdioTransport{})
}

func newCorrelationID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "mcp_" + hex.EncodeToString(b[:])
}

func deriveKey(prefix, opID string) string {
	sum := sha256.Sum256([]byte(prefix + ":" + opID))
	return prefix + "-" + hex.EncodeToString(sum[:16])
}

func (s *Server) wrap(name string, fn func(ctx context.Context, corrID string, raw json.RawMessage) (any, *ErrorDetail)) mcp.ToolHandler {
	return func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		corrID := newCorrelationID()
		select {
		case s.sem <- struct{}{}:
			defer func() { <-s.sem }()
		case <-ctx.Done():
			return s.errorResult(corrID, &ErrorDetail{
				Code:      "CANCELLED",
				Message:   "Request cancelled while waiting for concurrency slot.",
				Retryable: true,
				Guidance:  "wait",
			}), nil
		default:
			return s.errorResult(corrID, &ErrorDetail{
				Code:              "RATE_LIMITED",
				Message:           "Maximum concurrent MCP requests reached.",
				Retryable:         true,
				RetryAfterSeconds: 1,
				Guidance:          "wait",
			}), nil
		}

		timeout := time.Duration(s.cfg.Limits.DefaultRequestTimeoutSecond) * time.Second
		callCtx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()

		var rawArgs json.RawMessage
		if req != nil && req.Params != nil {
			rawArgs = req.Params.Arguments
		}
		start := time.Now()
		payload, errDetail := fn(callCtx, corrID, rawArgs)
		elapsed := time.Since(start)
		if errDetail != nil {
			tok, _ := s.cfg.ReadToken()
			errDetail.Message = RedactMessage(errDetail.Message, tok)
			s.logger.Info("mcp tool denied or failed", "tool", name, "correlation_id", corrID, "code", errDetail.Code, "elapsed_ms", elapsed.Milliseconds())
			return s.errorResult(corrID, errDetail), nil
		}
		s.logger.Info("mcp tool completed", "tool", name, "correlation_id", corrID, "elapsed_ms", elapsed.Milliseconds())
		return s.okResult(corrID, payload), nil
	}
}

func (s *Server) errorResult(corrID string, detail *ErrorDetail) *mcp.CallToolResult {
	if detail.Guidance == "" {
		detail.Guidance = "do_not_retry"
	}
	env := ErrorResponse{
		SchemaVersion: SchemaVersion,
		CorrelationID: corrID,
		Error:         *detail,
	}
	raw, _ := json.Marshal(env)
	return &mcp.CallToolResult{
		Content:           []mcp.Content{&mcp.TextContent{Text: string(raw)}},
		StructuredContent: env,
		IsError:           true,
	}
}

func (s *Server) okResult(corrID string, payload any) *mcp.CallToolResult {
	raw, err := json.Marshal(payload)
	if err != nil {
		return s.errorResult(corrID, &ErrorDetail{
			Code:     "INTERNAL_ERROR",
			Message:  "Failed to encode bounded tool response.",
			Guidance: "do_not_retry",
		})
	}
	if len(raw) > s.cfg.Limits.MaxResponseBytes {
		return s.errorResult(corrID, &ErrorDetail{
			Code:     "INVALID_ARGUMENT",
			Message:  fmt.Sprintf("Response size %d exceeds configured limit %d; narrow pagination or slice length.", len(raw), s.cfg.Limits.MaxResponseBytes),
			Guidance: "repair_inputs",
		})
	}
	return &mcp.CallToolResult{
		Content:           []mcp.Content{&mcp.TextContent{Text: string(raw)}},
		StructuredContent: payload,
	}
}

func mapClientError(err error) *ErrorDetail {
	if errors.Is(err, context.Canceled) {
		return &ErrorDetail{
			Code:      "CANCELLED",
			Message:   "MCP request was cancelled locally (remote jobs remain queryable).",
			Retryable: true,
			Guidance:  "retry_same_operation",
		}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return &ErrorDetail{
			Code:      "UNAVAILABLE",
			Message:   "MCP request timed out waiting for Controller (remote jobs remain queryable).",
			Retryable: true,
			Guidance:  "retry_same_operation",
		}
	}
	if errors.Is(err, client.ErrUnavailable) {
		return &ErrorDetail{
			Code:              "UNAVAILABLE",
			Message:           "Controller connection failed or response was lost; retry with the same operation_id.",
			Retryable:         true,
			RetryAfterSeconds: 1,
			Guidance:          "retry_same_operation",
		}
	}
	if errors.Is(err, workspace.ErrSourceChanged) {
		return &ErrorDetail{
			Code:      "RECAPTURE_REQUIRED",
			Message:   "Local working tree changed during capture or upload; recapture with a fresh operation_id.",
			Retryable: false,
			Guidance:  "recapture_snapshot",
		}
	}
	var apiErr *client.APIError
	if errors.As(err, &apiErr) {
		guidance := apiErr.Guidance
		actionableApproval := apiErr.Code == "APPROVAL_REQUIRED" &&
			apiErr.ApprovalDescriptor != nil &&
			apiErr.ApprovalDescriptor.Requestable
		// Only emit request_approval for an actionable APPROVAL_REQUIRED descriptor.
		// Older Controllers may return request_approval on generic FORBIDDEN scope errors.
		if guidance == "request_approval" && !actionableApproval {
			guidance = "do_not_retry"
		}
		if guidance == "" {
			switch apiErr.Code {
			case "UNAVAILABLE":
				guidance = "retry_same_operation"
			case "APPROVAL_REQUIRED":
				if actionableApproval {
					guidance = "request_approval"
				} else {
					guidance = "do_not_retry"
				}
			case "EXPIRED":
				guidance = "recapture_snapshot"
			case "INVALID_ARGUMENT", "QUOTA_EXCEEDED", "RANGE_NOT_SATISFIABLE":
				guidance = "repair_inputs"
			default:
				guidance = "do_not_retry"
			}
		}
		return &ErrorDetail{
			Code:                apiErr.Code,
			Message:             apiErr.Message,
			Retryable:           apiErr.Retryable,
			RetryAfterSeconds:   apiErr.RetryAfterSeconds,
			Guidance:            guidance,
			ControllerRequestID: apiErr.RequestID,
			ApprovalDescriptor:  apiErr.ApprovalDescriptor,
		}
	}
	return &ErrorDetail{
		Code:      "INTERNAL_ERROR",
		Message:   err.Error(),
		Retryable: false,
		Guidance:  "do_not_retry",
	}
}

func (s *Server) registerTools() {
	// Strictly 9 bounded tools. No shell, arbitrary file-read, profile-editing, or approval-decision tool.
	s.mcp.AddTool(&mcp.Tool{
		Name:        "fabric_discover_profiles",
		Description: "Read-only discovery and route recommendation for running isolated Linux Go tests (go-test profile) on Compute Fabric. Returns safe project aliases and selection modes, permitted Workers, profile revisions, effective limits, availability, and whether to run locally or via Fabric without uploading files or creating jobs.",
		InputSchema: schemaDiscoverProfiles,
	}, s.wrap("fabric_discover_profiles", s.handleDiscoverProfiles))

	s.mcp.AddTool(&mcp.Tool{
		Name:        "fabric_prepare_snapshot",
		Description: "Capture an owner-authorized project_alias after choosing a remote Fabric route, apply secret exclusions locally, upload missing blobs, and commit an immutable snapshot. Refuses local_only and disabled projects.",
		InputSchema: schemaPrepareSnapshot,
	}, s.wrap("fabric_prepare_snapshot", s.handlePrepareSnapshot))

	s.mcp.AddTool(&mcp.Tool{
		Name:        "fabric_submit_tests",
		Description: "Submit an offline isolated Linux go-test run for a committed snapshot_id, manifest_digest, and discovered profile_revision using a durable operation_id. Requires a fresh operation_id after editing files.",
		InputSchema: schemaSubmitTests,
	}, s.wrap("fabric_submit_tests", s.handleSubmitTests))

	s.mcp.AddTool(&mcp.Tool{
		Name:        "fabric_get_job",
		Description: "Poll a Fabric test job's state, latest attempt, scheduling guidance, suggested_poll_delay_ms, bounded summary, and artifact references until terminal.",
		InputSchema: schemaGetJob,
	}, s.wrap("fabric_get_job", s.handleGetJob))

	s.mcp.AddTool(&mcp.Tool{
		Name:        "fabric_get_test_report",
		Description: "Fetch the structured Go test failure report (classification, actionable_summary, counts, paginated failures with source lines) from a completed Fabric job, marked as untrusted workload data.",
		InputSchema: schemaGetTestReport,
	}, s.wrap("fabric_get_test_report", s.handleGetTestReport))

	s.mcp.AddTool(&mcp.Tool{
		Name:        "fabric_read_artifact_slice",
		Description: "Read a bounded byte range of a persisted job artifact (such as diagnostic.txt or test-events.jsonl) marked as untrusted workload data.",
		InputSchema: schemaReadArtifactSlice,
	}, s.wrap("fabric_read_artifact_slice", s.handleReadArtifactSlice))

	s.mcp.AddTool(&mcp.Tool{
		Name:        "fabric_cancel_job",
		Description: "Request idempotent cancellation of a caller-owned remote job without affecting MCP session state.",
		InputSchema: schemaCancelJob,
	}, s.wrap("fabric_cancel_job", s.handleCancelJob))

	s.mcp.AddTool(&mcp.Tool{
		Name:        "fabric_request_approval",
		Description: "Request out-of-band human owner approval only when fabric_submit_tests returns APPROVAL_REQUIRED with a requestable approval_descriptor.",
		InputSchema: schemaRequestApproval,
	}, s.wrap("fabric_request_approval", s.handleRequestApproval))

	s.mcp.AddTool(&mcp.Tool{
		Name:        "fabric_get_approval",
		Description: "Check the caller-scoped status of an approval request (PENDING, APPROVED, DENIED, EXPIRED, CONSUMED, or REVOKED). Never bypass a DENIED or EXPIRED decision.",
		InputSchema: schemaGetApproval,
	}, s.wrap("fabric_get_approval", s.handleGetApproval))
}

// --- Tool 1: fabric_discover_profiles ---

func (s *Server) handleDiscoverProfiles(ctx context.Context, corrID string, raw json.RawMessage) (any, *ErrorDetail) {
	var in DiscoverProfilesInput
	if err := decodeStrict(raw, &in); err != nil {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "Invalid discovery arguments: " + err.Error(), Guidance: "repair_inputs"}
	}
	if in.TargetOS != "" && in.TargetOS != "LINUX" && in.TargetOS != "WINDOWS" {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "target_os must be LINUX or WINDOWS", Guidance: "repair_inputs"}
	}
	if in.TargetArch != "" && in.TargetArch != "AMD64" && in.TargetArch != "ARM64" {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "target_arch must be AMD64 or ARM64", Guidance: "repair_inputs"}
	}
	if in.ProjectAlias != "" && !scheduler.ValidProjectAlias(in.ProjectAlias) {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "Invalid project_alias.", Guidance: "repair_inputs"}
	}
	if in.RequiredOS != "" && in.RequiredOS != "LINUX" && in.RequiredOS != "WINDOWS" && in.RequiredOS != "ANY" {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "required_os must be LINUX, WINDOWS, or ANY", Guidance: "repair_inputs"}
	}
	if in.RequiredArch != "" && in.RequiredArch != "AMD64" && in.RequiredArch != "ARM64" && in.RequiredArch != "ANY" {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "required_arch must be AMD64, ARM64, or ANY", Guidance: "repair_inputs"}
	}
	if in.LocalOS != "" && in.LocalOS != "LINUX" && in.LocalOS != "WINDOWS" && in.LocalOS != "DARWIN" && in.LocalOS != "UNKNOWN" {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "local_os must be LINUX, WINDOWS, DARWIN, or UNKNOWN", Guidance: "repair_inputs"}
	}
	if in.LocalArch != "" && in.LocalArch != "AMD64" && in.LocalArch != "ARM64" && in.LocalArch != "UNKNOWN" {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "local_arch must be AMD64, ARM64, or UNKNOWN", Guidance: "repair_inputs"}
	}
	if in.WorkloadKind != "" && in.WorkloadKind != "go-test" && in.WorkloadKind != "docs" && in.WorkloadKind != "shell" && in.WorkloadKind != "gpu" && in.WorkloadKind != "other" {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "workload_kind must be go-test, docs, shell, gpu, or other", Guidance: "repair_inputs"}
	}

	discStart := time.Now()
	devices, err := s.agent.ListDeviceInfos(ctx)
	if err != nil {
		return nil, mapClientError(err)
	}
	discMS := time.Since(discStart).Milliseconds()

	projects, projectSummaries := SummarizeProjects(s.cfg)

	targets := make([]DiscoveredProfileTarget, 0)
	eligibleCount := 0
	for _, d := range devices {
		if len(targets) >= 32 {
			break
		}
		if d.RegistrationStatus != "ACTIVE" {
			if in.IncludeInactive {
				targets = append(targets, DiscoveredProfileTarget{
					DeviceID:           d.DeviceID,
					DisplayName:        d.DisplayName,
					Status:             d.RegistrationStatus,
					RegistrationStatus: d.RegistrationStatus,
					Availability:       d.Availability,
					Fresh:              false,
					SlotReserved:       d.SlotReserved,
					Reason:             "device registration is " + strings.ToLower(d.RegistrationStatus),
				})
			}
			continue
		}
		hostOS, hostArch := "", ""
		if d.Capabilities != nil {
			hostOS = d.Capabilities.OS
			hostArch = d.Capabilities.Architecture
		}
		if d.LastHeartbeatAt == nil {
			targets = append(targets, DiscoveredProfileTarget{
				DeviceID:           d.DeviceID,
				DisplayName:        d.DisplayName,
				Status:             "OFFLINE",
				RegistrationStatus: d.RegistrationStatus,
				Availability:       d.Availability,
				Fresh:              false,
				SlotReserved:       d.SlotReserved,
				HostOS:             hostOS,
				HostArch:           hostArch,
				Reason:             "device has never reported a heartbeat",
			})
			continue
		}
		if !d.Fresh {
			targets = append(targets, DiscoveredProfileTarget{
				DeviceID:           d.DeviceID,
				DisplayName:        d.DisplayName,
				Status:             "STALE",
				RegistrationStatus: d.RegistrationStatus,
				Availability:       d.Availability,
				Fresh:              false,
				SlotReserved:       d.SlotReserved,
				HostOS:             hostOS,
				HostArch:           hostArch,
				Reason:             "device heartbeat is stale",
			})
			continue
		}
		if d.Capabilities == nil || d.Capabilities.Container == nil || len(d.Capabilities.Container.Profiles) == 0 {
			targets = append(targets, DiscoveredProfileTarget{
				DeviceID:           d.DeviceID,
				DisplayName:        d.DisplayName,
				Status:             "INCOMPATIBLE",
				RegistrationStatus: d.RegistrationStatus,
				Availability:       d.Availability,
				Fresh:              true,
				SlotReserved:       d.SlotReserved,
				HostOS:             hostOS,
				HostArch:           hostArch,
				Reason:             "device does not advertise verified container profiles",
			})
			continue
		}
		matchedAny := false
		for _, p := range d.Capabilities.Container.Profiles {
			if in.ProfileID != "" && p.ProfileID != in.ProfileID {
				continue
			}
			if in.TargetOS != "" && p.TargetOS != in.TargetOS {
				continue
			}
			if in.TargetArch != "" && p.TargetArch != in.TargetArch {
				continue
			}
			matchedAny = true
			st := "READY"
			reason := ""
			if d.Availability == "BUSY" || d.SlotReserved {
				st = "BUSY"
				reason = "worker slot is currently occupied"
			} else if d.Availability != "READY" {
				st = "BUSY"
				reason = "worker availability is " + d.Availability
			} else {
				eligibleCount++
			}
			effCPU := min(p.MaxCPUCores, s.cfg.Limits.MaxCPUCores)
			if d.Capabilities.LogicalCPUCores > 0 && d.Capabilities.LogicalCPUCores < effCPU {
				effCPU = d.Capabilities.LogicalCPUCores
			}
			effMem := min(p.MaxMemoryMiB, s.cfg.Limits.MaxMemoryMiB)
			if d.Capabilities.MemoryMiB > 0 && d.Capabilities.MemoryMiB < effMem {
				effMem = d.Capabilities.MemoryMiB
			}
			effTimeout := min(p.MaxTimeoutSeconds, s.cfg.Limits.MaxTimeoutSeconds)
			targets = append(targets, DiscoveredProfileTarget{
				DeviceID:           d.DeviceID,
				DisplayName:        d.DisplayName,
				Status:             st,
				RegistrationStatus: d.RegistrationStatus,
				Availability:       d.Availability,
				Fresh:              true,
				SlotReserved:       d.SlotReserved,
				HostOS:             hostOS,
				HostArch:           hostArch,
				ContainerRuntime:   d.Capabilities.Container.Runtime,
				ProfileID:          p.ProfileID,
				ProfileVersion:     p.Version,
				ProfileRevision:    p.Revision,
				TargetOS:           p.TargetOS,
				TargetArch:         p.TargetArch,
				ImageDigest:        p.ImageDigest,
				EffectiveMaxCPU:    effCPU,
				EffectiveMaxMemMiB: effMem,
				EffectiveMaxSec:    effTimeout,
				Reason:             reason,
			})
		}
		if !matchedAny {
			targets = append(targets, DiscoveredProfileTarget{
				DeviceID:           d.DeviceID,
				DisplayName:        d.DisplayName,
				Status:             "INCOMPATIBLE",
				RegistrationStatus: d.RegistrationStatus,
				Availability:       d.Availability,
				Fresh:              true,
				SlotReserved:       d.SlotReserved,
				HostOS:             hostOS,
				HostArch:           hostArch,
				ContainerRuntime:   d.Capabilities.Container.Runtime,
				Reason:             "no matching container profile or target platform",
			})
		}
	}

	rec := EvaluateRoute(s.cfg, in, targets, s.journal)

	return DiscoverProfilesOutput{
		SchemaVersion:     SchemaVersion,
		CorrelationID:     corrID,
		PermittedProjects: projects,
		Projects:          projectSummaries,
		EligibleCount:     eligibleCount,
		DiscoveryMS:       discMS,
		Recommendation:    &rec,
		Targets:           targets,
	}, nil
}

// --- Tool 2: fabric_prepare_snapshot ---

func validateSelectedPaths(selected []string, allowedSubpaths []string) ([]string, error) {
	if len(selected) > 64 {
		return nil, errors.New("selected_paths exceeds maximum of 64 entries")
	}
	if len(selected) == 0 {
		if len(allowedSubpaths) > 0 {
			cp := append([]string(nil), allowedSubpaths...)
			sort.Strings(cp)
			return cp, nil
		}
		return nil, nil
	}
	seen := map[string]bool{}
	out := make([]string, 0, len(selected))
	for _, raw := range selected {
		norm := strings.ReplaceAll(raw, "\\", "/")
		if err := workspace.ValidateRelativePath(norm); err != nil {
			return nil, fmt.Errorf("invalid selected path %q: %w", raw, err)
		}
		if len(allowedSubpaths) > 0 && !pathAllowedBySubpaths(norm, allowedSubpaths) {
			return nil, fmt.Errorf("path %q is outside allowed_subpaths for project", norm)
		}
		if !seen[norm] {
			seen[norm] = true
			out = append(out, norm)
		}
	}
	sort.Strings(out)
	return out, nil
}

func pathAllowedBySubpaths(rel string, allowed []string) bool {
	for _, sub := range allowed {
		cleanSub := path.Clean(strings.ReplaceAll(sub, "\\", "/"))
		if rel == cleanSub || strings.HasPrefix(rel, cleanSub+"/") {
			return true
		}
	}
	return false
}

func summarizeExcluded(excluded []workspace.ExcludedFile) (int, map[string]int, []ExcludedSummaryItem) {
	if len(excluded) == 0 {
		return 0, nil, nil
	}
	reasons := map[string]int{}
	sample := make([]ExcludedSummaryItem, 0, min(50, len(excluded)))
	for _, ex := range excluded {
		reasons[ex.Reason]++
		if len(sample) < 50 {
			sample = append(sample, ExcludedSummaryItem{Path: ex.Path, Reason: ex.Reason})
		}
	}
	return len(excluded), reasons, sample
}

func (s *Server) handlePrepareSnapshot(ctx context.Context, corrID string, raw json.RawMessage) (any, *ErrorDetail) {
	var in PrepareSnapshotInput
	if err := decodeStrict(raw, &in); err != nil {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "Invalid snapshot arguments: " + err.Error(), Guidance: "repair_inputs"}
	}
	if !scheduler.ValidProjectAlias(in.ProjectAlias) {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "Invalid project_alias.", Guidance: "repair_inputs"}
	}
	root, projCfg, authErr := s.cfg.AuthorizeRemoteProject(in.ProjectAlias)
	if authErr != nil {
		return nil, authErr
	}
	if in.OperationID != "" && !opIDPattern.MatchString(in.OperationID) {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "Invalid operation_id.", Guidance: "repair_inputs"}
	}
	selected, err := validateSelectedPaths(in.SelectedPaths, projCfg.AllowedSubpaths)
	if err != nil {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: err.Error(), Guidance: "repair_inputs"}
	}

	var extraRules []workspace.ExclusionRule
	for _, pat := range projCfg.ExtraExclusions {
		extraRules = append(extraRules, workspace.ExclusionRule{Pattern: pat, Reason: "owner project exclusion"})
	}
	policy := workspace.Policy{ExcludePatterns: extraRules}

	// If explicit operation_id exists in journal, check recovery/replay state BEFORE touching bytes.
	if in.OperationID != "" {
		existing, found, jerr := s.journal.LoadSnapshot(in.OperationID)
		if jerr != nil {
			return nil, &ErrorDetail{Code: "INTERNAL_ERROR", Message: jerr.Error(), Guidance: "do_not_retry"}
		}
		if found {
			if existing.ProjectAlias != in.ProjectAlias || !equalStringSlices(existing.SelectedPaths, selected) {
				return nil, &ErrorDetail{
					Code:     "IDEMPOTENCY_CONFLICT",
					Message:  "operation_id is already bound to a different project_alias or selected_paths.",
					Guidance: "repair_inputs",
				}
			}
			// Already committed locally: return committed snapshot directly.
			if existing.Committed && existing.SnapshotID != "" {
				return PrepareSnapshotOutput{
					SchemaVersion:   SchemaVersion,
					CorrelationID:   corrID,
					OperationID:     existing.OperationID,
					ProjectAlias:    existing.ProjectAlias,
					SnapshotID:      existing.SnapshotID,
					ManifestDigest:  existing.ManifestDigest,
					FileCount:       existing.FileCount,
					TotalBytes:      existing.TotalBytes,
					ReusedBlobs:     existing.ReusedBlobs,
					ReusedBytes:     existing.ReusedBytes,
					ExcludedCount:   existing.ExcludedCount,
					ExcludedReasons: existing.ExcludedReasons,
					ExcludedSample:  existing.ExcludedSample,
					Replayed:        true,
				}, nil
			}
			// Check if remote upload session already committed before previous disconnect!
			if existing.SessionID != "" {
				if sess, serr := s.agent.GetUploadSession(ctx, existing.SessionID); serr == nil && sess.State == "COMMITTED" && sess.SnapshotID != "" {
					existing.SnapshotID = sess.SnapshotID
					existing.Committed = true
					_ = s.journal.SaveSnapshot(existing)
					return PrepareSnapshotOutput{
						SchemaVersion:   SchemaVersion,
						CorrelationID:   corrID,
						OperationID:     existing.OperationID,
						ProjectAlias:    existing.ProjectAlias,
						SnapshotID:      existing.SnapshotID,
						ManifestDigest:  existing.ManifestDigest,
						FileCount:       existing.FileCount,
						TotalBytes:      existing.TotalBytes,
						ReusedBlobs:     existing.ReusedBlobs,
						ReusedBytes:     existing.ReusedBytes,
						ExcludedCount:   existing.ExcludedCount,
						ExcludedReasons: existing.ExcludedReasons,
						ExcludedSample:  existing.ExcludedSample,
						Replayed:        true,
					}, nil
				}
			}
			// Otherwise re-scan local tree and verify exact digest match so a later edit
			// never silently alters an outstanding operation!
			snapStart := time.Now()
			prepared, perr := s.agent.PrepareSnapshot(ctx, workspace.PrepareOptions{
				Root:          root,
				SelectedPaths: selected,
				Policy:        policy,
			})
			snapMS := time.Since(snapStart).Milliseconds()
			if perr != nil {
				return nil, mapPrepareError(perr)
			}
			if prepared.ManifestDigest != existing.ManifestDigest {
				return nil, &ErrorDetail{
					Code:     "RECAPTURE_REQUIRED",
					Message:  "Local project files changed since operation_id started; recapture with a fresh operation_id.",
					Guidance: "recapture_snapshot",
				}
			}
			return s.finishSnapshotUpload(ctx, corrID, existing, prepared, snapMS)
		}
	}

	snapStart := time.Now()
	prepared, err := s.agent.PrepareSnapshot(ctx, workspace.PrepareOptions{
		Root:          root,
		SelectedPaths: selected,
		Policy:        policy,
	})
	snapMS := time.Since(snapStart).Milliseconds()
	if err != nil {
		return nil, mapPrepareError(err)
	}
	if len(prepared.Manifest.Files) == 0 {
		return nil, &ErrorDetail{
			Code:     "INVALID_ARGUMENT",
			Message:  "No authorized files remained after applying exclusion rules.",
			Guidance: "repair_inputs",
		}
	}

	opID := in.OperationID
	if opID == "" {
		opID = "auto-" + prepared.ManifestDigest[:24]
	}
	exCount, exReasons, exSample := summarizeExcluded(prepared.Excluded)
	entry := &SnapshotJournalEntry{
		OperationID:     opID,
		ProjectAlias:    in.ProjectAlias,
		SelectedPaths:   selected,
		ManifestDigest:  prepared.ManifestDigest,
		UploadKey:       deriveKey("mcp-up", opID),
		FileCount:       len(prepared.Manifest.Files),
		TotalBytes:      prepared.TotalBytes,
		ExcludedCount:   exCount,
		ExcludedReasons: exReasons,
		ExcludedSample:  exSample,
	}
	if err := s.journal.SaveSnapshot(entry); err != nil {
		return nil, &ErrorDetail{Code: "INTERNAL_ERROR", Message: "Cannot persist local operation journal.", Guidance: "do_not_retry"}
	}
	return s.finishSnapshotUpload(ctx, corrID, entry, prepared, snapMS)
}

func mapPrepareError(err error) *ErrorDetail {
	switch {
	case errors.Is(err, workspace.ErrLinkRejected):
		return &ErrorDetail{Code: "FORBIDDEN", Message: "Symlinks and reparse points are not permitted inside captured project paths.", Guidance: "repair_inputs"}
	case errors.Is(err, workspace.ErrInvalidPath):
		return &ErrorDetail{Code: "INVALID_ARGUMENT", Message: err.Error(), Guidance: "repair_inputs"}
	case errors.Is(err, workspace.ErrLimitExceeded):
		return &ErrorDetail{Code: "INVALID_ARGUMENT", Message: err.Error(), Guidance: "repair_inputs"}
	case errors.Is(err, workspace.ErrSourceChanged):
		return &ErrorDetail{Code: "RECAPTURE_REQUIRED", Message: "Local files changed during capture; retry with a fresh operation_id.", Guidance: "recapture_snapshot"}
	default:
		return &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "Snapshot capture failed: " + err.Error(), Guidance: "repair_inputs"}
	}
}

func (s *Server) finishSnapshotUpload(ctx context.Context, corrID string, entry *SnapshotJournalEntry, prepared *workspace.PreparedSnapshot, snapMS int64) (any, *ErrorDetail) {
	xferStart := time.Now()
	sess, err := s.agent.BeginOrResumeUploadWithProject(ctx, entry.UploadKey, entry.ProjectAlias, prepared)
	if err != nil {
		return nil, mapClientError(err)
	}
	entry.SessionID = sess.SessionID
	entry.ReusedBlobs = sess.ReusedBlobCount
	entry.ReusedBytes = sess.ReusedBytes
	if sess.State == "COMMITTED" && sess.SnapshotID != "" {
		entry.SnapshotID = sess.SnapshotID
		entry.Committed = true
		_ = s.journal.SaveSnapshot(entry)
		return PrepareSnapshotOutput{
			SchemaVersion:   SchemaVersion,
			CorrelationID:   corrID,
			OperationID:     entry.OperationID,
			ProjectAlias:    entry.ProjectAlias,
			SnapshotID:      entry.SnapshotID,
			ManifestDigest:  entry.ManifestDigest,
			FileCount:       entry.FileCount,
			TotalBytes:      entry.TotalBytes,
			ReusedBlobs:     entry.ReusedBlobs,
			ReusedBytes:     entry.ReusedBytes,
			ExcludedCount:   entry.ExcludedCount,
			ExcludedReasons: entry.ExcludedReasons,
			ExcludedSample:  entry.ExcludedSample,
			Replayed:        true,
		}, nil
	}
	_ = s.journal.SaveSnapshot(entry)

	if len(sess.MissingBlobs) > 0 {
		if _, err := s.agent.UploadSnapshotBlobs(ctx, sess, prepared, client.UploadOptions{}); err != nil {
			return nil, mapClientError(err)
		}
	}
	committed, err := s.agent.CommitSnapshot(ctx, sess.SessionID, prepared.ManifestDigest)
	if err != nil {
		return nil, mapClientError(err)
	}
	entry.SnapshotID = committed.SnapshotID
	entry.Committed = true
	_ = s.journal.SaveSnapshot(entry)
	xferMS := time.Since(xferStart).Milliseconds()

	return PrepareSnapshotOutput{
		SchemaVersion:   SchemaVersion,
		CorrelationID:   corrID,
		OperationID:     entry.OperationID,
		ProjectAlias:    entry.ProjectAlias,
		SnapshotID:      committed.SnapshotID,
		ManifestDigest:  committed.ManifestDigest,
		FileCount:       committed.FileCount,
		TotalBytes:      committed.TotalBytes,
		ReusedBlobs:     entry.ReusedBlobs,
		ReusedBytes:     entry.ReusedBytes,
		ExcludedCount:   entry.ExcludedCount,
		ExcludedReasons: entry.ExcludedReasons,
		ExcludedSample:  entry.ExcludedSample,
		SnapshotMS:      snapMS,
		TransferMS:      xferMS,
		Replayed:        committed.Replayed,
	}, nil
}

// --- Tool 3: fabric_submit_tests ---

func (s *Server) handleSubmitTests(ctx context.Context, corrID string, raw json.RawMessage) (any, *ErrorDetail) {
	var in SubmitTestsInput
	if err := decodeStrict(raw, &in); err != nil {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "Invalid submit arguments: " + err.Error(), Guidance: "repair_inputs"}
	}
	if !scheduler.ValidProjectAlias(in.ProjectAlias) || !opIDPattern.MatchString(in.OperationID) {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "Invalid project_alias or operation_id.", Guidance: "repair_inputs"}
	}
	if _, _, authErr := s.cfg.AuthorizeRemoteProject(in.ProjectAlias); authErr != nil {
		return nil, authErr
	}
	if in.ApprovalID != "" {
		if rec, ok, _ := s.journal.LoadApprovalState(in.ApprovalID); ok && (rec.State == "DENIED" || rec.State == "EXPIRED" || rec.State == "REVOKED") {
			return nil, &ErrorDetail{
				Code:     "STATE_CONFLICT",
				Message:  fmt.Sprintf("Approval %s is %s and cannot be resubmitted.", in.ApprovalID, rec.State),
				Guidance: "do_not_retry",
			}
		}
	}
	if _, err := scheduler.ParseID(in.SnapshotID, 'S'); err != nil || !scheduler.ValidSHA256(in.ManifestDigest) {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "Invalid snapshot_id or manifest_digest.", Guidance: "repair_inputs"}
	}
	if in.ProfileID != scheduler.ProfileIDGoTest || in.ProfileVersion != scheduler.ProfileVersionGoTest ||
		!scheduler.ValidSHA256(in.ProfileRevision) || in.TargetOS != "LINUX" || (in.TargetArch != "AMD64" && in.TargetArch != "ARM64") {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "Unsupported execution profile parameters.", Guidance: "repair_inputs"}
	}
	if in.ApprovalID != "" {
		if _, err := scheduler.ParseID(in.ApprovalID, 'P'); err != nil {
			return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "Invalid approval_id.", Guidance: "repair_inputs"}
		}
	}

	cpus := in.CPUCores
	if cpus == 0 {
		cpus = min(uint32(2), s.cfg.Limits.MaxCPUCores)
	}
	mem := in.MemoryMiB
	if mem == 0 {
		mem = min(uint32(1024), s.cfg.Limits.MaxMemoryMiB)
	}
	timeout := in.TimeoutSeconds
	if timeout == 0 {
		timeout = min(uint32(90), s.cfg.Limits.MaxTimeoutSeconds)
	}
	if cpus < 1 || cpus > s.cfg.Limits.MaxCPUCores || mem < 256 || mem > s.cfg.Limits.MaxMemoryMiB || timeout < 1 || timeout > s.cfg.Limits.MaxTimeoutSeconds {
		return nil, &ErrorDetail{
			Code:     "FORBIDDEN",
			Message:  fmt.Sprintf("Requested limits (%d CPU, %d MiB, %ds) exceed owner-configured maximums (%d CPU, %d MiB, %ds).", cpus, mem, timeout, s.cfg.Limits.MaxCPUCores, s.cfg.Limits.MaxMemoryMiB, s.cfg.Limits.MaxTimeoutSeconds),
			Guidance: "repair_inputs",
		}
	}

	entry, found, jerr := s.journal.LoadSubmit(in.OperationID)
	if jerr != nil {
		return nil, &ErrorDetail{Code: "INTERNAL_ERROR", Message: jerr.Error(), Guidance: "do_not_retry"}
	}
	if found {
		if entry.ProjectAlias != in.ProjectAlias || entry.SnapshotID != in.SnapshotID || entry.ManifestDigest != in.ManifestDigest ||
			entry.ProfileID != in.ProfileID || entry.ProfileVersion != in.ProfileVersion || entry.ProfileRevision != in.ProfileRevision ||
			entry.TargetOS != in.TargetOS || entry.TargetArch != in.TargetArch ||
			entry.CPUCores != cpus || entry.MemoryMiB != mem || entry.TimeoutSeconds != timeout {
			return nil, &ErrorDetail{
				Code:     "IDEMPOTENCY_CONFLICT",
				Message:  "operation_id is already bound to different submission inputs; use a fresh operation_id for a new run.",
				Guidance: "repair_inputs",
			}
		}
		// Allow attaching approval_id when retrying after APPROVAL_REQUIRED before job creation.
		if entry.JobID != "" {
			return SubmitTestsOutput{
				SchemaVersion:        SchemaVersion,
				CorrelationID:        corrID,
				OperationID:          entry.OperationID,
				SubmissionKey:        entry.SubmissionKey,
				ProjectAlias:         entry.ProjectAlias,
				JobID:                entry.JobID,
				Replayed:             true,
				ApprovalID:           entry.ApprovalID,
				SuggestedPollDelayMS: 1000,
			}, nil
		}
		if in.ApprovalID != "" {
			entry.ApprovalID = in.ApprovalID
			_ = s.journal.SaveSubmit(entry)
		}
	} else {
		entry = &SubmitJournalEntry{
			OperationID:     in.OperationID,
			SubmissionKey:   deriveKey("mcp-job", in.OperationID),
			ProjectAlias:    in.ProjectAlias,
			SnapshotID:      in.SnapshotID,
			ManifestDigest:  in.ManifestDigest,
			ProfileID:       in.ProfileID,
			ProfileVersion:  in.ProfileVersion,
			ProfileRevision: in.ProfileRevision,
			TargetOS:        in.TargetOS,
			TargetArch:      in.TargetArch,
			CPUCores:        cpus,
			MemoryMiB:       mem,
			TimeoutSeconds:  timeout,
			ApprovalID:      in.ApprovalID,
		}
		if err := s.journal.SaveSubmit(entry); err != nil {
			return nil, &ErrorDetail{Code: "INTERNAL_ERROR", Message: "Cannot persist local submission journal.", Guidance: "do_not_retry"}
		}
	}

	sub, err := s.agent.SubmitGoTest(ctx, entry.SubmissionKey, client.GoTestRequest{
		SnapshotID:     entry.SnapshotID,
		ManifestDigest: entry.ManifestDigest,
		Profile: client.ExecutionProfileCapability{
			ProfileID:  entry.ProfileID,
			Version:    entry.ProfileVersion,
			Revision:   entry.ProfileRevision,
			TargetOS:   entry.TargetOS,
			TargetArch: entry.TargetArch,
		},
		CPUCores:       entry.CPUCores,
		MemoryMiB:      entry.MemoryMiB,
		TimeoutSeconds: entry.TimeoutSeconds,
		ApprovalID:     entry.ApprovalID,
	})
	if err != nil {
		return nil, mapClientError(err)
	}
	entry.JobID = sub.JobID
	_ = s.journal.SaveSubmit(entry)
	if !sub.Replayed {
		_ = s.journal.SaveJobMeta(&JobMetaRecord{
			JobID:           sub.JobID,
			ProjectAlias:    entry.ProjectAlias,
			ProfileID:       entry.ProfileID,
			ProfileRevision: entry.ProfileRevision,
			TargetOS:        entry.TargetOS,
			TargetArch:      entry.TargetArch,
			SubmittedAtMS:   time.Now().UnixMilli(),
		})
	}

	return SubmitTestsOutput{
		SchemaVersion:        SchemaVersion,
		CorrelationID:        corrID,
		OperationID:          entry.OperationID,
		SubmissionKey:        entry.SubmissionKey,
		ProjectAlias:         entry.ProjectAlias,
		JobID:                sub.JobID,
		Replayed:             sub.Replayed,
		ApprovalID:           entry.ApprovalID,
		SuggestedPollDelayMS: 1000,
	}, nil
}

// --- Tool 4: fabric_get_job ---

func suggestedPollDelay(j *client.JobDetail) (bool, int) {
	switch j.State {
	case "SUCCEEDED", "FAILED", "LOST", "CANCELLED":
		return true, 0
	case "QUEUED":
		if j.SchedulingStatus != nil && j.SchedulingStatus.Code != "ELIGIBLE" {
			return false, 3000
		}
		return false, 1000
	case "LEASED", "RUNNING", "CHECKPOINTING":
		if j.CancelPending {
			return false, 500
		}
		return false, 1000
	default:
		return false, 2000
	}
}

func (s *Server) handleGetJob(ctx context.Context, corrID string, raw json.RawMessage) (any, *ErrorDetail) {
	var in GetJobInput
	if err := decodeStrict(raw, &in); err != nil {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "Invalid get_job arguments: " + err.Error(), Guidance: "repair_inputs"}
	}
	if _, err := scheduler.ParseID(in.JobID, 'J'); err != nil {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "Invalid job_id.", Guidance: "repair_inputs"}
	}
	j, err := s.agent.GetJob(ctx, in.JobID)
	if err != nil {
		return nil, mapClientError(err)
	}
	terminal, delay := suggestedPollDelay(j)
	out := GetJobOutput{
		SchemaVersion:         SchemaVersion,
		CorrelationID:         corrID,
		JobID:                 j.JobID,
		State:                 j.State,
		Terminal:              terminal,
		ProjectAlias:          j.ProjectAlias,
		ApprovalID:            j.ApprovalID,
		ExecutionAttemptsUsed: j.ExecutionAttemptsUsed,
		CancelPending:         j.CancelPending,
		CancellationOutcome:   j.CancellationOutcome,
		FailureDetail:         j.FailureDetail,
		SchedulingStatus:      j.SchedulingStatus,
		SuggestedPollDelayMS:  delay,
		Artifacts:             []JobArtifactRef{},
		UntrustedData:         true,
		UntrustedOutputNotice: gotest.UntrustedOutputNotice,
	}
	if j.LatestAttempt != nil {
		a := j.LatestAttempt
		as := &GetJobAttemptSummary{
			AttemptID:       a.AttemptID,
			WorkerID:        a.WorkerID,
			State:           a.State,
			ProfileRevision: a.ProfileRevision,
			ImageDigest:     a.ImageDigest,
			DeclineReason:   a.DeclineReason,
		}
		if a.Result != nil {
			as.Outcome = a.Result.Outcome
			as.ExitCode = a.Result.ExitCode
			as.LocalStopReason = a.Result.LocalStopReason
			as.FailureDetail = a.Result.FailureDetail
			if len(a.Result.Stdout.Data) > 0 {
				out.CompactSummary = truncateUTF8(string(a.Result.Stdout.Data), 2048)
			}
			for _, art := range a.Result.Artifacts {
				if len(out.Artifacts) >= 16 {
					break
				}
				out.Artifacts = append(out.Artifacts, JobArtifactRef{
					ArtifactID: art.ArtifactID,
					Name:       art.Name,
					MediaType:  art.MediaType,
					Size:       art.Size,
					SHA256:     art.SHA256,
				})
			}
		}
		out.LatestAttempt = as
	}
	return out, nil
}

// --- Tool 5: fabric_get_test_report ---

func (s *Server) handleGetTestReport(ctx context.Context, corrID string, raw json.RawMessage) (any, *ErrorDetail) {
	var in GetTestReportInput
	if err := decodeStrict(raw, &in); err != nil {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "Invalid get_test_report arguments: " + err.Error(), Guidance: "repair_inputs"}
	}
	if _, err := scheduler.ParseID(in.JobID, 'J'); err != nil {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "Invalid job_id.", Guidance: "repair_inputs"}
	}
	if in.AttemptID != "" {
		if _, err := scheduler.ParseID(in.AttemptID, 'A'); err != nil {
			return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "Invalid attempt_id.", Guidance: "repair_inputs"}
		}
	}
	if in.FailureOffset < 0 || in.FailureOffset > 10000 {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "failure_offset out of range.", Guidance: "repair_inputs"}
	}
	limit := in.FailureLimit
	if limit <= 0 {
		limit = s.cfg.Limits.MaxFailuresPerPage
	}
	if limit > s.cfg.Limits.MaxFailuresPerPage {
		limit = s.cfg.Limits.MaxFailuresPerPage
	}
	maxOut := in.MaxOutputChars
	if maxOut <= 0 {
		maxOut = 1024
	}
	if maxOut > 4096 {
		maxOut = 4096
	}

	retStart := time.Now()
	report, art, err := s.agent.FetchTestReport(ctx, in.JobID, in.AttemptID)
	retMS := time.Since(retStart).Milliseconds()
	if err != nil {
		return nil, mapClientError(err)
	}
	if report != nil && report.Metadata.ProfileID != "" && report.Metadata.ProfileRevision != "" {
		if jm, ok, _ := s.journal.LoadJobMeta(in.JobID); ok && jm.ProjectAlias != "" {
			var queueMS int64
			if jm.SubmittedAtMS > 0 {
				totalWall := time.Now().UnixMilli() - jm.SubmittedAtMS - retMS
				if totalWall > report.Metadata.ElapsedMS {
					queueMS = totalWall - report.Metadata.ElapsedMS
				}
			}
			_ = s.journal.RecordPhaseTiming(PhaseTimingEntry{
				ProjectAlias:    jm.ProjectAlias,
				ProfileID:       report.Metadata.ProfileID,
				ProfileRevision: report.Metadata.ProfileRevision,
				TargetOS:        report.Metadata.TargetOS,
				TargetArch:      report.Metadata.TargetArch,
				QueueMS:         queueMS,
				RuntimeMS:       report.Metadata.ElapsedMS,
				RetrievalMS:     retMS,
			})
		}
	}

	totalFailures := len(report.Failures)
	start := in.FailureOffset
	if start > totalFailures {
		start = totalFailures
	}
	end := min(start+limit, totalFailures)
	page := make([]gotest.Failure, 0, end-start)
	responseTruncated := false
	for _, f := range report.Failures[start:end] {
		cp := f
		if len(cp.Output) > maxOut {
			cp.Output = truncateUTF8(cp.Output, maxOut)
			cp.Truncated = true
			responseTruncated = true
		}
		if len(cp.Message) > 512 {
			cp.Message = truncateUTF8(cp.Message, 512)
			cp.Truncated = true
			responseTruncated = true
		}
		page = append(page, cp)
	}

	var nextOffset *int
	if end < totalFailures {
		n := end
		nextOffset = &n
	}
	out := GetTestReportOutput{
		SchemaVersion:         SchemaVersion,
		CorrelationID:         corrID,
		JobID:                 in.JobID,
		AttemptID:             art.AttemptID,
		ArtifactID:            art.ArtifactID,
		Metadata:              report.Metadata,
		Process:               report.Process,
		Classification:        report.Classification,
		ActionableSummary:     truncateUTF8(report.ActionableSummary, 512),
		Evidence:              report.Evidence,
		Summary:               report.Summary,
		TotalFailures:         totalFailures,
		FailureOffset:         start,
		NextFailureOffset:     nextOffset,
		Failures:              page,
		ResponseTruncated:     responseTruncated,
		RetrievalMS:           retMS,
		LogSource:             "persisted_artifact",
		UntrustedData:         true,
		UntrustedOutputNotice: gotest.UntrustedOutputNotice,
	}

	// Enforce hard response byte cap by trimming failure outputs/count if needed.
	for encoded, _ := json.Marshal(out); len(encoded) > s.cfg.Limits.MaxResponseBytes && len(out.Failures) > 0; encoded, _ = json.Marshal(out) {
		out.ResponseTruncated = true
		shrunk := false
		for i := range out.Failures {
			if len(out.Failures[i].Output) > 128 {
				out.Failures[i].Output = truncateUTF8(out.Failures[i].Output, len(out.Failures[i].Output)/2)
				out.Failures[i].Truncated = true
				shrunk = true
			}
		}
		if !shrunk {
			out.Failures = out.Failures[:len(out.Failures)-1]
			n := start + len(out.Failures)
			out.NextFailureOffset = &n
		}
	}
	return out, nil
}

// --- Tool 6: fabric_read_artifact_slice ---

func (s *Server) handleReadArtifactSlice(ctx context.Context, corrID string, raw json.RawMessage) (any, *ErrorDetail) {
	var in ReadArtifactSliceInput
	if err := decodeStrict(raw, &in); err != nil {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "Invalid artifact slice arguments: " + err.Error(), Guidance: "repair_inputs"}
	}
	if _, err := scheduler.ParseID(in.JobID, 'J'); err != nil {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "Invalid job_id.", Guidance: "repair_inputs"}
	}
	if in.ArtifactID == "" && in.ArtifactName == "" {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "Either artifact_id or artifact_name is required.", Guidance: "repair_inputs"}
	}
	if in.ArtifactID != "" && in.ArtifactName != "" {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "Specify only one of artifact_id or artifact_name.", Guidance: "repair_inputs"}
	}
	if in.AttemptID != "" {
		if _, err := scheduler.ParseID(in.AttemptID, 'A'); err != nil {
			return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "Invalid attempt_id.", Guidance: "repair_inputs"}
		}
	}
	if in.Offset < 0 {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "offset must be >= 0.", Guidance: "repair_inputs"}
	}
	length := in.Length
	if length <= 0 {
		length = min(4096, s.cfg.Limits.MaxSliceBytes)
	}
	if length > s.cfg.Limits.MaxSliceBytes {
		length = s.cfg.Limits.MaxSliceBytes
	}

	var meta *client.ArtifactInfo
	if in.ArtifactID != "" {
		if _, err := scheduler.ParseID(in.ArtifactID, 'R'); err != nil {
			return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "Invalid artifact_id.", Guidance: "repair_inputs"}
		}
		m, err := s.agent.GetArtifact(ctx, in.JobID, in.ArtifactID)
		if err != nil {
			return nil, mapClientError(err)
		}
		if in.AttemptID != "" && m.AttemptID != in.AttemptID {
			return nil, &ErrorDetail{Code: "NOT_FOUND", Message: "Artifact does not belong to specified attempt_id.", Guidance: "repair_inputs"}
		}
		meta = m
	} else {
		list, err := s.agent.ListArtifacts(ctx, in.JobID, client.ListArtifactsOptions{AttemptID: in.AttemptID, Limit: 50})
		if err != nil {
			return nil, mapClientError(err)
		}
		for i := range list.Artifacts {
			if list.Artifacts[i].Name == in.ArtifactName {
				meta = &list.Artifacts[i]
				break
			}
		}
		if meta == nil {
			return nil, &ErrorDetail{Code: "NOT_FOUND", Message: "Artifact not found for job.", Guidance: "repair_inputs"}
		}
	}
	if meta.Expired {
		return nil, &ErrorDetail{Code: "EXPIRED", Message: "Artifact has expired.", Guidance: "recapture_snapshot"}
	}

	if meta.Size == 0 {
		if in.Offset > 0 {
			return nil, &ErrorDetail{Code: "RANGE_NOT_SATISFIABLE", Message: "Requested offset exceeds empty artifact.", Guidance: "repair_inputs"}
		}
		return ReadArtifactSliceOutput{
			SchemaVersion:         SchemaVersion,
			CorrelationID:         corrID,
			JobID:                 meta.JobID,
			AttemptID:             meta.AttemptID,
			ArtifactID:            meta.ArtifactID,
			Name:                  meta.Name,
			MediaType:             meta.MediaType,
			Offset:                0,
			Length:                0,
			TotalSize:             0,
			HasMore:               false,
			NextOffset:            0,
			Content:               "",
			LogSource:             "persisted_artifact",
			UntrustedData:         true,
			UntrustedOutputNotice: gotest.UntrustedOutputNotice,
		}, nil
	}
	if in.Offset >= meta.Size {
		return nil, &ErrorDetail{Code: "RANGE_NOT_SATISFIABLE", Message: "Requested offset is at or beyond artifact size.", Guidance: "repair_inputs"}
	}
	end := min(in.Offset+int64(length)-1, meta.Size-1)
	data, _, err := s.agent.ReadArtifactRange(ctx, meta.JobID, meta.ArtifactID, in.Offset, end)
	if err != nil {
		return nil, mapClientError(err)
	}
	nextOff := in.Offset + int64(len(data))
	return ReadArtifactSliceOutput{
		SchemaVersion:         SchemaVersion,
		CorrelationID:         corrID,
		JobID:                 meta.JobID,
		AttemptID:             meta.AttemptID,
		ArtifactID:            meta.ArtifactID,
		Name:                  meta.Name,
		MediaType:             meta.MediaType,
		Offset:                in.Offset,
		Length:                len(data),
		TotalSize:             meta.Size,
		HasMore:               nextOff < meta.Size,
		NextOffset:            nextOff,
		Content:               strings.ToValidUTF8(string(data), "\uFFFD"),
		LogSource:             "persisted_artifact",
		UntrustedData:         true,
		UntrustedOutputNotice: gotest.UntrustedOutputNotice,
	}, nil
}

// --- Tool 7: fabric_cancel_job ---

func (s *Server) handleCancelJob(ctx context.Context, corrID string, raw json.RawMessage) (any, *ErrorDetail) {
	var in CancelJobInput
	if err := decodeStrict(raw, &in); err != nil {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "Invalid cancel arguments: " + err.Error(), Guidance: "repair_inputs"}
	}
	if _, err := scheduler.ParseID(in.JobID, 'J'); err != nil || !opIDPattern.MatchString(in.OperationID) {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "Invalid job_id or operation_id.", Guidance: "repair_inputs"}
	}
	if in.Reason != "" && !scheduler.ValidDetail(in.Reason) {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "Invalid cancel reason (must be printable ASCII <= 128 chars).", Guidance: "repair_inputs"}
	}

	entry, found, jerr := s.journal.LoadCancel(in.OperationID)
	if jerr != nil {
		return nil, &ErrorDetail{Code: "INTERNAL_ERROR", Message: jerr.Error(), Guidance: "do_not_retry"}
	}
	if found {
		if entry.JobID != in.JobID || entry.Reason != in.Reason {
			return nil, &ErrorDetail{Code: "IDEMPOTENCY_CONFLICT", Message: "operation_id is already bound to a different cancel request.", Guidance: "repair_inputs"}
		}
	} else {
		entry = &CancelJournalEntry{
			OperationID:    in.OperationID,
			IdempotencyKey: deriveKey("mcp-cancel", in.OperationID),
			JobID:          in.JobID,
			Reason:         in.Reason,
		}
		if err := s.journal.SaveCancel(entry); err != nil {
			return nil, &ErrorDetail{Code: "INTERNAL_ERROR", Message: "Cannot persist local cancel journal.", Guidance: "do_not_retry"}
		}
	}

	resp, err := s.agent.CancelJob(ctx, entry.JobID, entry.IdempotencyKey, entry.Reason)
	if err != nil {
		return nil, mapClientError(err)
	}
	return CancelJobOutput{
		SchemaVersion:       SchemaVersion,
		CorrelationID:       corrID,
		OperationID:         entry.OperationID,
		JobID:               resp.JobID,
		State:               resp.State,
		Disposition:         resp.Disposition,
		CancelPending:       resp.CancelPending,
		CancellationOutcome: resp.CancellationOutcome,
		Replayed:            resp.Replayed,
	}, nil
}

// --- Tool 8: fabric_request_approval ---

func toProposedSummary(a *client.Approval) ProposedActionSummary {
	return ProposedActionSummary{
		Operation:       a.Operation,
		ProjectAlias:    a.ProjectAlias,
		SnapshotID:      a.SnapshotID,
		ManifestDigest:  a.ManifestDigest,
		ProfileID:       a.ProfileID,
		ProfileVersion:  a.ProfileVersion,
		ProfileRevision: a.ProfileRevision,
		TargetOS:        a.TargetOS,
		TargetArch:      a.TargetArch,
		CPUCores:        a.CPUCores,
		MemoryMiB:       a.MemoryMiB,
		TimeoutSeconds:  a.TimeoutSeconds,
		SubmissionKey:   a.SubmissionKey,
		FilesSummary:    a.Summary,
	}
}

func (s *Server) handleRequestApproval(ctx context.Context, corrID string, raw json.RawMessage) (any, *ErrorDetail) {
	var in RequestApprovalInput
	if err := decodeStrict(raw, &in); err != nil {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "Invalid approval request arguments: " + err.Error(), Guidance: "repair_inputs"}
	}
	if !opIDPattern.MatchString(in.OperationID) || !scheduler.ValidProjectAlias(in.ProjectAlias) {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "Invalid operation_id or project_alias.", Guidance: "repair_inputs"}
	}
	if _, _, authErr := s.cfg.AuthorizeRemoteProject(in.ProjectAlias); authErr != nil {
		return nil, authErr
	}
	if in.CPUCores < 1 || in.CPUCores > s.cfg.Limits.MaxCPUCores ||
		in.MemoryMiB < 256 || in.MemoryMiB > s.cfg.Limits.MaxMemoryMiB ||
		in.TimeoutSeconds < 1 || in.TimeoutSeconds > s.cfg.Limits.MaxTimeoutSeconds {
		return nil, &ErrorDetail{Code: "FORBIDDEN", Message: "Requested limits exceed owner-configured maximums.", Guidance: "repair_inputs"}
	}
	if in.Reason != "" && !scheduler.ValidBoundedASCII(in.Reason, 256) {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "Invalid reason (printable ASCII <= 256 chars).", Guidance: "repair_inputs"}
	}

	entry, found, jerr := s.journal.LoadApproval(in.OperationID)
	if jerr != nil {
		return nil, &ErrorDetail{Code: "INTERNAL_ERROR", Message: jerr.Error(), Guidance: "do_not_retry"}
	}
	if found {
		if entry.ProjectAlias != in.ProjectAlias || entry.SnapshotID != in.SnapshotID || entry.ManifestDigest != in.ManifestDigest ||
			entry.ProfileID != in.ProfileID || entry.ProfileVersion != in.ProfileVersion || entry.ProfileRevision != in.ProfileRevision ||
			entry.TargetOS != in.TargetOS || entry.TargetArch != in.TargetArch ||
			entry.CPUCores != in.CPUCores || entry.MemoryMiB != in.MemoryMiB || entry.TimeoutSeconds != in.TimeoutSeconds ||
			entry.SubmissionKey != in.SubmissionKey || entry.Reason != in.Reason {
			return nil, &ErrorDetail{Code: "IDEMPOTENCY_CONFLICT", Message: "operation_id is already bound to a different approval request.", Guidance: "repair_inputs"}
		}
	} else {
		entry = &ApprovalJournalEntry{
			OperationID:     in.OperationID,
			IdempotencyKey:  deriveKey("mcp-app", in.OperationID),
			SubmissionKey:   in.SubmissionKey,
			ProjectAlias:    in.ProjectAlias,
			SnapshotID:      in.SnapshotID,
			ManifestDigest:  in.ManifestDigest,
			ProfileID:       in.ProfileID,
			ProfileVersion:  in.ProfileVersion,
			ProfileRevision: in.ProfileRevision,
			TargetOS:        in.TargetOS,
			TargetArch:      in.TargetArch,
			CPUCores:        in.CPUCores,
			MemoryMiB:       in.MemoryMiB,
			TimeoutSeconds:  in.TimeoutSeconds,
			Reason:          in.Reason,
		}
		if err := s.journal.SaveApproval(entry); err != nil {
			return nil, &ErrorDetail{Code: "INTERNAL_ERROR", Message: "Cannot persist local approval journal.", Guidance: "do_not_retry"}
		}
	}

	app, err := s.agent.RequestApproval(ctx, entry.IdempotencyKey, client.CreateApprovalRequest{
		Operation:        "SUBMIT_GO_TEST",
		ProjectAlias:     entry.ProjectAlias,
		SnapshotID:       entry.SnapshotID,
		ManifestDigest:   entry.ManifestDigest,
		ProfileID:        entry.ProfileID,
		ProfileVersion:   entry.ProfileVersion,
		ProfileRevision:  entry.ProfileRevision,
		TargetOS:         entry.TargetOS,
		TargetArch:       entry.TargetArch,
		CPUCores:         entry.CPUCores,
		MemoryMiB:        entry.MemoryMiB,
		TimeoutSeconds:   entry.TimeoutSeconds,
		SubmissionKey:    entry.SubmissionKey,
		Reason:           entry.Reason,
		ExpiresInSeconds: in.ExpiresInSeconds,
	})
	if err != nil {
		return nil, mapClientError(err)
	}
	entry.ApprovalID = app.ApprovalID
	_ = s.journal.SaveApproval(entry)

	return RequestApprovalOutput{
		SchemaVersion:  SchemaVersion,
		CorrelationID:  corrID,
		OperationID:    entry.OperationID,
		ApprovalID:     app.ApprovalID,
		State:          app.State,
		ProposedAction: toProposedSummary(app),
		ExpiresAt:      app.ExpiresAt.UTC().Format(time.RFC3339),
		Replayed:       app.Replayed,
	}, nil
}

// --- Tool 9: fabric_get_approval ---

func (s *Server) handleGetApproval(ctx context.Context, corrID string, raw json.RawMessage) (any, *ErrorDetail) {
	var in GetApprovalInput
	if err := decodeStrict(raw, &in); err != nil {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "Invalid get_approval arguments: " + err.Error(), Guidance: "repair_inputs"}
	}
	if _, err := scheduler.ParseID(in.ApprovalID, 'P'); err != nil {
		return nil, &ErrorDetail{Code: "INVALID_ARGUMENT", Message: "Invalid approval_id.", Guidance: "repair_inputs"}
	}
	app, err := s.agent.GetApproval(ctx, in.ApprovalID)
	if err != nil {
		return nil, mapClientError(err)
	}
	if app.State == "DENIED" || app.State == "EXPIRED" || app.State == "REVOKED" {
		_ = s.journal.SaveApprovalState(&ApprovalStateRecord{
			ApprovalID:   app.ApprovalID,
			State:        app.State,
			DecisionNote: app.DecisionNote,
		})
	}
	out := GetApprovalOutput{
		SchemaVersion:  SchemaVersion,
		CorrelationID:  corrID,
		ApprovalID:     app.ApprovalID,
		State:          app.State,
		ProposedAction: toProposedSummary(app),
		ExpiresAt:      app.ExpiresAt.UTC().Format(time.RFC3339),
		DecisionNote:   app.DecisionNote,
		ConsumedJobID:  app.ConsumedJobID,
	}
	if app.DecidedAt != nil {
		out.DecidedAt = app.DecidedAt.UTC().Format(time.RFC3339)
	}
	return out, nil
}

// --- Helpers ---

func equalStringSlices(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func truncateUTF8(s string, maxBytes int) string {
	s = strings.ToValidUTF8(s, "\uFFFD")
	if len(s) <= maxBytes {
		return s
	}
	if maxBytes <= 16 {
		return s[:maxBytes]
	}
	cut := maxBytes - 15
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + "...[truncated]"
}
