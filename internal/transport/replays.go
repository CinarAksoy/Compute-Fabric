package transport

import (
	"net/http"
	"strconv"

	"github.com/CinarAksoy/Compute-Fabric/internal/eval"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	"github.com/CinarAksoy/Compute-Fabric/internal/store"
)

func (h HTTP) createReplay(w http.ResponseWriter, r *http.Request) {
	c, ok := h.authenticate(r)
	if !ok {
		handleError(w, scheduler.Unauthenticated())
		return
	}
	if !c.CanReadMonitoring() && !c.Has("jobs:read") && !c.Has("sessions:read") {
		if h.Store != nil {
			h.Store.RecordAudit(r.Context(), store.AuditInput{
				ActorType: "caller", Owner: c.Owner, Subject: c.Subject,
				Action: "auth.scope_denied", ResourceID: r.URL.Path, Outcome: "FORBIDDEN",
				Detail: "missing jobs:read, sessions:read, monitoring:read, or audit:read", RequestID: requestID(w), TraceID: traceID(w),
			})
		}
		handleError(w, scheduler.Denied())
		return
	}

	keys := r.Header.Values("Idempotency-Key")
	if len(keys) != 1 || !keyPattern.MatchString(keys[0]) {
		invalid(w)
		return
	}

	m, ok := body(w, r)
	if !ok {
		return
	}
	if !fields(m, []string{"source_type", "source_id", "side_effects"}, []string{"policy"}) {
		invalid(w)
		return
	}
	sourceType, ok1 := m["source_type"].(string)
	sourceID, ok2 := m["source_id"].(string)
	sideEffects, ok3 := m["side_effects"].(string)
	if !ok1 || !ok2 || !ok3 || len(sourceID) < 2 || len(sourceID) > 64 {
		invalid(w)
		return
	}
	if sideEffects != eval.SideEffectsDisabled {
		invalid(w)
		return
	}

	var policy eval.ReplayPolicy
	if rawPol, hasPol := m["policy"]; hasPol {
		pm, ok := rawPol.(map[string]any)
		if !ok {
			invalid(w)
			return
		}
		parsed, err := parseReplayPolicyMap(pm)
		if err != nil {
			invalid(w)
			return
		}
		policy = parsed
	}

	report, replayed, err := h.Store.CreateReplay(r.Context(), c, keys[0], store.CreateReplayInput{
		SourceType:  sourceType,
		SourceID:    sourceID,
		SideEffects: sideEffects,
		Policy:      policy,
		RequestID:   requestID(w),
		TraceID:     traceID(w),
	})
	if err != nil {
		handleError(w, err)
		return
	}
	code := http.StatusCreated
	if replayed {
		code = http.StatusOK
	}
	w.Header().Set("Location", "/v1/replays/"+report.EvalID)
	writeJSON(w, code, report)
}

func (h HTTP) listReplays(w http.ResponseWriter, r *http.Request) {
	c, ok := h.authenticate(r)
	if !ok {
		handleError(w, scheduler.Unauthenticated())
		return
	}
	if !c.CanReadMonitoring() && !c.Has("jobs:read") && !c.Has("sessions:read") {
		if h.Store != nil {
			h.Store.RecordAudit(r.Context(), store.AuditInput{
				ActorType: "caller", Owner: c.Owner, Subject: c.Subject,
				Action: "auth.scope_denied", ResourceID: r.URL.Path, Outcome: "FORBIDDEN",
				Detail: "missing jobs:read, sessions:read, monitoring:read, or audit:read", RequestID: requestID(w), TraceID: traceID(w),
			})
		}
		handleError(w, scheduler.Denied())
		return
	}

	q := r.URL.Query()
	filter := store.ListReplaysFilter{
		SourceType: q.Get("source_type"),
		SourceID:   q.Get("source_id"),
		Subject:    q.Get("subject"),
		Limit:      25,
	}
	if filter.SourceType != "" && filter.SourceType != "job" && filter.SourceType != "session" && filter.SourceType != "trace" {
		invalid(w)
		return
	}
	if len(filter.SourceID) > 64 || len(filter.Subject) > 64 {
		invalid(w)
		return
	}
	if rawLim := q.Get("limit"); rawLim != "" {
		n, err := strconv.Atoi(rawLim)
		if err != nil || n < 1 || n > 100 {
			invalid(w)
			return
		}
		filter.Limit = n
	}

	items, err := h.Store.ListReplays(r.Context(), c, filter)
	if err != nil {
		handleError(w, err)
		return
	}
	if items == nil {
		items = []eval.EvalReportSummary{}
	}
	writeJSON(w, http.StatusOK, eval.ReplayList{Replays: items})
}

func (h HTTP) getReplay(w http.ResponseWriter, r *http.Request) {
	c, ok := h.authenticate(r)
	if !ok {
		handleError(w, scheduler.Unauthenticated())
		return
	}
	if !c.CanReadMonitoring() && !c.Has("jobs:read") && !c.Has("sessions:read") {
		if h.Store != nil {
			h.Store.RecordAudit(r.Context(), store.AuditInput{
				ActorType: "caller", Owner: c.Owner, Subject: c.Subject,
				Action: "auth.scope_denied", ResourceID: r.URL.Path, Outcome: "FORBIDDEN",
				Detail: "missing jobs:read, sessions:read, monitoring:read, or audit:read", RequestID: requestID(w), TraceID: traceID(w),
			})
		}
		handleError(w, scheduler.Denied())
		return
	}

	id, err := scheduler.ParseReplayID(r.PathValue("id"))
	if err != nil {
		invalid(w)
		return
	}
	report, err := h.Store.GetReplay(r.Context(), c, id)
	if err != nil {
		handleError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, report)
}

func parseReplayPolicyMap(pm map[string]any) (eval.ReplayPolicy, error) {
	var p eval.ReplayPolicy
	allowed := []string{
		"allowed_projects",
		"preapproved_profiles",
		"requestable_profiles",
		"prohibited_profiles",
		"max_cpu_cores",
		"max_memory_mib",
		"max_timeout_seconds",
		"require_migratable_checkpoints",
		"prefer_target_os",
		"prefer_target_arch",
		"expect_terminal_state",
	}
	if !fields(pm, nil, allowed) {
		return p, scheduler.Invalid()
	}

	parseStrSlice := func(key string, maxItems int) ([]string, error) {
		raw, exists := pm[key]
		if !exists {
			return nil, nil
		}
		arr, ok := raw.([]any)
		if !ok || len(arr) > maxItems {
			return nil, scheduler.Invalid()
		}
		out := make([]string, 0, len(arr))
		for _, elem := range arr {
			s, ok := elem.(string)
			if !ok {
				return nil, scheduler.Invalid()
			}
			out = append(out, s)
		}
		return out, nil
	}

	var err error
	if p.AllowedProjects, err = parseStrSlice("allowed_projects", 64); err != nil {
		return p, err
	}
	if p.PreapprovedProfiles, err = parseStrSlice("preapproved_profiles", 16); err != nil {
		return p, err
	}
	if p.RequestableProfiles, err = parseStrSlice("requestable_profiles", 16); err != nil {
		return p, err
	}
	if p.ProhibitedProfiles, err = parseStrSlice("prohibited_profiles", 16); err != nil {
		return p, err
	}
	if raw, exists := pm["max_cpu_cores"]; exists {
		v, ok := integer(raw, 1, 64)
		if !ok {
			return p, scheduler.Invalid()
		}
		p.MaxCPUCores = v
	}
	if raw, exists := pm["max_memory_mib"]; exists {
		v, ok := integer(raw, 1, scheduler.MaxMemoryMiB)
		if !ok {
			return p, scheduler.Invalid()
		}
		p.MaxMemoryMiB = v
	}
	if raw, exists := pm["max_timeout_seconds"]; exists {
		v, ok := integer(raw, 1, 300)
		if !ok {
			return p, scheduler.Invalid()
		}
		p.MaxTimeoutSeconds = v
	}
	if raw, exists := pm["require_migratable_checkpoints"]; exists {
		b, ok := raw.(bool)
		if !ok {
			return p, scheduler.Invalid()
		}
		p.RequireMigratableCheckpoints = b
	}
	if raw, exists := pm["prefer_target_os"]; exists {
		s, ok := raw.(string)
		if !ok {
			return p, scheduler.Invalid()
		}
		p.PreferTargetOS = s
	}
	if raw, exists := pm["prefer_target_arch"]; exists {
		s, ok := raw.(string)
		if !ok {
			return p, scheduler.Invalid()
		}
		p.PreferTargetArch = s
	}
	if raw, exists := pm["expect_terminal_state"]; exists {
		s, ok := raw.(string)
		if !ok {
			return p, scheduler.Invalid()
		}
		p.ExpectTerminalState = s
	}
	if err := eval.ValidatePolicy(p); err != nil {
		return p, scheduler.Invalid()
	}
	return p.Canonical(), nil
}
