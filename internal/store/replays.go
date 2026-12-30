package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/eval"
	"github.com/CinarAksoy/Compute-Fabric/internal/identity"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"
)

type CreateReplayInput struct {
	SourceType  string
	SourceID    string
	SideEffects string
	Policy      eval.ReplayPolicy
	RequestID   string
	TraceID     string
}

type ListReplaysFilter struct {
	SourceType string
	SourceID   string
	Subject    string
	Limit      int
}

func (s *Store) CreateReplay(ctx context.Context, caller identity.Caller, idempotencyKey string, in CreateReplayInput) (out eval.EvalReport, replayed bool, err error) {
	if idempotencyKey == "" {
		return out, false, scheduler.Invalid()
	}
	if in.SideEffects != eval.SideEffectsDisabled {
		return out, false, scheduler.Invalid()
	}
	if err := eval.ValidatePolicy(in.Policy); err != nil {
		return out, false, scheduler.Invalid()
	}
	if in.TraceID != "" && !scheduler.ValidTraceID(in.TraceID) {
		return out, false, scheduler.Invalid()
	}

	ownerWide := caller.CanReadMonitoring()
	var targetJobID, targetSessionID int64
	switch in.SourceType {
	case "job":
		if !ownerWide && !caller.Has("jobs:read") {
			return out, false, scheduler.Denied()
		}
		targetJobID, err = scheduler.ParseID(in.SourceID, 'J')
		if err != nil {
			return out, false, scheduler.Invalid()
		}
	case "session":
		if !ownerWide && !caller.Has("sessions:read") {
			return out, false, scheduler.Denied()
		}
		targetSessionID, err = scheduler.ParseSessionID(in.SourceID)
		if err != nil {
			return out, false, scheduler.Invalid()
		}
	case "trace":
		if !ownerWide && !caller.Has("jobs:read") {
			return out, false, scheduler.Denied()
		}
		if !scheduler.ValidTraceID(in.SourceID) {
			return out, false, scheduler.Invalid()
		}
	default:
		return out, false, scheduler.Invalid()
	}

	canonPolicy := in.Policy.Canonical()
	reqPayload := struct {
		SourceType  string            `json:"source_type"`
		SourceID    string            `json:"source_id"`
		SideEffects string            `json:"side_effects"`
		Policy      eval.ReplayPolicy `json:"policy"`
	}{
		SourceType:  in.SourceType,
		SourceID:    in.SourceID,
		SideEffects: in.SideEffects,
		Policy:      canonPolicy,
	}
	reqBody, err := json.Marshal(reqPayload)
	if err != nil {
		return out, false, err
	}
	reqFP := Digest(string(reqBody))
	policyBytes, err := json.Marshal(canonPolicy)
	if err != nil {
		return out, false, err
	}

	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		// 1. Idempotency check on (owner, subject, idempotency_key).
		var existingFP, existingReport []byte
		qerr := tx.QueryRow(ctx,
			`SELECT request_fp, report_json FROM replay_evaluations WHERE owner=$1 AND subject=$2 AND idempotency_key=$3`,
			caller.Owner, caller.Subject, idempotencyKey).Scan(&existingFP, &existingReport)
		if qerr == nil {
			if !bytes.Equal(existingFP, reqFP) {
				return scheduler.Conflict()
			}
			if uerr := json.Unmarshal(existingReport, &out); uerr != nil {
				return uerr
			}
			t := true
			out.Replayed = &t
			replayed = true
			return nil
		}
		if !errors.Is(qerr, pgx.ErrNoRows) {
			return qerr
		}

		// 2. Load read-only metadata-only TraceBundle scoped strictly to caller.
		var bundle eval.TraceBundle
		var auditSessionID *int64
		switch in.SourceType {
		case "job":
			bundle, err = loadJobTraceBundle(ctx, tx, caller, ownerWide, targetJobID)
		case "session":
			sid := targetSessionID
			auditSessionID = &sid
			bundle, err = loadSessionTraceBundle(ctx, tx, caller, ownerWide, targetSessionID)
		case "trace":
			bundle, err = loadTraceIDBundle(ctx, tx, caller, ownerWide, in.SourceID)
		}
		if err != nil {
			return err
		}

		// 3. Allocate EV<n> ID, evaluate deterministically, redact & cap <= 128 KiB.
		var evalSeq int64
		if err := tx.QueryRow(ctx, "SELECT nextval('replay_evaluation_ids')").Scan(&evalSeq); err != nil {
			return err
		}
		evalID := ID("EV", evalSeq)

		traceIDVal := bundle.TraceID
		if traceIDVal == "" && in.TraceID != "" {
			traceIDVal = in.TraceID
		}
		bundle.EvalID = evalID
		bundle.Owner = caller.Owner
		bundle.Subject = caller.Subject
		bundle.SourceType = in.SourceType
		bundle.SourceID = in.SourceID
		bundle.TraceID = traceIDVal
		bundle.CreatedAt = now.UTC()

		report, err := eval.Evaluate(bundle, in.SideEffects, canonPolicy)
		if err != nil {
			return scheduler.Invalid()
		}
		report.EvalID = evalID
		report.CreatedAt = now.UTC()
		report.Replayed = nil

		report, reportBytes, err := eval.SanitizeReport(report)
		if err != nil {
			return err
		}

		var tracePtr *string
		if traceIDVal != "" && scheduler.ValidTraceID(traceIDVal) {
			t := traceIDVal
			tracePtr = &t
		}

		if _, err := tx.Exec(ctx, `INSERT INTO replay_evaluations(
			id, owner, subject, idempotency_key, source_type, source_id, trace_id,
			side_effects, request_body, request_fp, policy_json,
			total_checks, passed, failed, report_json, created_at
		) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11::jsonb,$12,$13,$14,$15,$16)`,
			evalSeq, caller.Owner, caller.Subject, idempotencyKey, in.SourceType, in.SourceID, tracePtr,
			eval.SideEffectsDisabled, reqBody, reqFP, string(policyBytes),
			report.TotalChecks, report.Passed, report.Failed, reportBytes, now.UTC()); err != nil {
			return err
		}

		outcome := "PASSED"
		if report.Failed > 0 {
			outcome = "DIFFS_FOUND"
		}
		recordAuditEvent(ctx, tx, now, AuditInput{
			ActorType:   "caller",
			Owner:       caller.Owner,
			Subject:     caller.Subject,
			Action:      "replay.run",
			ResourceID:  evalID,
			Outcome:     outcome,
			Detail:      fmt.Sprintf("%s %s (%d/%d checks passed)", in.SourceType, in.SourceID, report.Passed, report.TotalChecks),
			OperationID: idempotencyKey,
			RequestID:   in.RequestID,
			SessionID:   auditSessionID,
			TraceID:     traceIDVal,
			Metadata: map[string]any{
				"source_type":  in.SourceType,
				"source_id":    in.SourceID,
				"side_effects": eval.SideEffectsDisabled,
				"total_checks": report.TotalChecks,
				"passed":       report.Passed,
				"failed":       report.Failed,
			},
		})

		f := false
		report.Replayed = &f
		out = report
		replayed = false
		return nil
	})
	return out, replayed, err
}

func (s *Store) ListReplays(ctx context.Context, caller identity.Caller, filter ListReplaysFilter) ([]eval.EvalReportSummary, error) {
	ownerWide := caller.CanReadMonitoring()
	if !ownerWide && !caller.Has("jobs:read") && !caller.Has("sessions:read") {
		return nil, scheduler.Denied()
	}
	limit := filter.Limit
	if limit <= 0 {
		limit = 25
	}
	if limit > 100 {
		limit = 100
	}
	if filter.SourceType != "" {
		switch filter.SourceType {
		case "job", "session", "trace":
		default:
			return nil, scheduler.Invalid()
		}
	}
	if !ownerWide && filter.Subject != "" && filter.Subject != "all" && filter.Subject != caller.Subject {
		return nil, scheduler.Denied()
	}

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(context.Background())

	query := `SELECT id, owner, subject, source_type, source_id, trace_id, side_effects,
		total_checks, passed, failed, created_at
		FROM replay_evaluations WHERE owner=$1`
	args := []any{caller.Owner}
	idx := 2

	if ownerWide {
		if filter.Subject != "" && filter.Subject != "all" {
			query += fmt.Sprintf(" AND subject=$%d", idx)
			args = append(args, filter.Subject)
			idx++
		}
	} else {
		query += fmt.Sprintf(" AND subject=$%d", idx)
		args = append(args, caller.Subject)
		idx++
	}
	if filter.SourceType != "" {
		query += fmt.Sprintf(" AND source_type=$%d", idx)
		args = append(args, filter.SourceType)
		idx++
	}
	if filter.SourceID != "" {
		query += fmt.Sprintf(" AND source_id=$%d", idx)
		args = append(args, filter.SourceID)
		idx++
	}
	query += fmt.Sprintf(" ORDER BY created_at DESC, id DESC LIMIT $%d", idx)
	args = append(args, limit)

	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []eval.EvalReportSummary{}
	for rows.Next() {
		var (
			id          int64
			owner       string
			subject     string
			sourceType  string
			sourceID    string
			traceID     *string
			sideEffects string
			total       int
			passed      int
			failed      int
			createdAt   time.Time
		)
		if err := rows.Scan(&id, &owner, &subject, &sourceType, &sourceID, &traceID, &sideEffects, &total, &passed, &failed, &createdAt); err != nil {
			return nil, err
		}
		passRate := 1.0
		if total > 0 {
			passRate = math.Round(float64(passed)/float64(total)*10000) / 10000
		}
		item := eval.EvalReportSummary{
			EvalID:      ID("EV", id),
			Owner:       owner,
			Subject:     subject,
			SourceType:  sourceType,
			SourceID:    sourceID,
			SideEffects: sideEffects,
			Redacted:    true,
			TotalChecks: total,
			Passed:      passed,
			Failed:      failed,
			PassRate:    passRate,
			CreatedAt:   createdAt.UTC(),
		}
		if traceID != nil {
			item.TraceID = *traceID
		}
		out = append(out, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Store) GetReplay(ctx context.Context, caller identity.Caller, replayID int64) (eval.EvalReport, error) {
	var out eval.EvalReport
	ownerWide := caller.CanReadMonitoring()
	if !ownerWide && !caller.Has("jobs:read") && !caller.Has("sessions:read") {
		return out, scheduler.Denied()
	}

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return out, err
	}
	defer tx.Rollback(context.Background())

	var reportJSON []byte
	if ownerWide {
		err = tx.QueryRow(ctx, "SELECT report_json FROM replay_evaluations WHERE id=$1 AND owner=$2", replayID, caller.Owner).Scan(&reportJSON)
	} else {
		err = tx.QueryRow(ctx, "SELECT report_json FROM replay_evaluations WHERE id=$1 AND owner=$2 AND subject=$3", replayID, caller.Owner, caller.Subject).Scan(&reportJSON)
	}
	if err != nil {
		return out, rowError(err)
	}
	if err := json.Unmarshal(reportJSON, &out); err != nil {
		return out, err
	}
	out.Replayed = nil
	out.Redacted = true
	return out, nil
}

// --- Read-only metadata trace loaders (direct SQL; zero dependency on raw outputs/blobs) ---

type rawReplayJob struct {
	id            int64
	owner         string
	subject       string
	spec          []byte
	state         string
	used          int
	projectAlias  *string
	approvalID    *int64
	sessionID     *int64
	traceID       *string
	failureDetail *string
}

const replayJobSelect = `SELECT id, owner, subject, spec, state, used, project_alias, approval_id, session_id, trace_id, failure_detail FROM jobs`

func scanRawReplayJob(r pgx.Row) (rawReplayJob, error) {
	var j rawReplayJob
	err := r.Scan(&j.id, &j.owner, &j.subject, &j.spec, &j.state, &j.used, &j.projectAlias, &j.approvalID, &j.sessionID, &j.traceID, &j.failureDetail)
	return j, err
}

func loadJobTraceBundle(ctx context.Context, tx pgx.Tx, caller identity.Caller, ownerWide bool, jobID int64) (eval.TraceBundle, error) {
	var raw rawReplayJob
	var err error
	if ownerWide {
		raw, err = scanRawReplayJob(tx.QueryRow(ctx, replayJobSelect+" WHERE id=$1 AND owner=$2", jobID, caller.Owner))
	} else {
		raw, err = scanRawReplayJob(tx.QueryRow(ctx, replayJobSelect+" WHERE id=$1 AND owner=$2 AND subject=$3", jobID, caller.Owner, caller.Subject))
	}
	if err != nil {
		return eval.TraceBundle{}, rowError(err)
	}

	tj, resources, err := hydrateTraceJob(ctx, tx, raw)
	if err != nil {
		return eval.TraceBundle{}, err
	}

	var approvals []eval.TraceApproval
	if raw.approvalID != nil {
		if a, aerr := loadTraceApprovalByID(ctx, tx, *raw.approvalID); aerr == nil {
			approvals = append(approvals, a)
		}
	}

	auditEvents, err := loadTraceAuditEventsForResources(ctx, tx, caller.Owner, resources)
	if err != nil {
		return eval.TraceBundle{}, err
	}

	bundle := eval.TraceBundle{
		Jobs:        []eval.TraceJob{tj},
		Approvals:   approvals,
		AuditEvents: auditEvents,
	}
	if raw.traceID != nil {
		bundle.TraceID = *raw.traceID
	}
	return bundle, nil
}

func loadSessionTraceBundle(ctx context.Context, tx pgx.Tx, caller identity.Caller, ownerWide bool, sessionID int64) (eval.TraceBundle, error) {
	var sessTraceID *string
	var err error
	if ownerWide {
		err = tx.QueryRow(ctx, "SELECT trace_id FROM agent_sessions WHERE id=$1 AND owner=$2", sessionID, caller.Owner).Scan(&sessTraceID)
	} else {
		err = tx.QueryRow(ctx, "SELECT trace_id FROM agent_sessions WHERE id=$1 AND owner=$2 AND subject=$3", sessionID, caller.Owner, caller.Subject).Scan(&sessTraceID)
	}
	if err != nil {
		return eval.TraceBundle{}, rowError(err)
	}

	jQuery := replayJobSelect + " WHERE session_id=$1 AND owner=$2"
	jArgs := []any{sessionID, caller.Owner}
	if !ownerWide {
		jQuery += " AND subject=$3"
		jArgs = append(jArgs, caller.Subject)
	}
	jQuery += " ORDER BY id ASC LIMIT 50"

	jRows, err := tx.Query(ctx, jQuery, jArgs...)
	if err != nil {
		return eval.TraceBundle{}, err
	}
	var rawJobs []rawReplayJob
	for jRows.Next() {
		rj, serr := scanRawReplayJob(jRows)
		if serr != nil {
			jRows.Close()
			return eval.TraceBundle{}, serr
		}
		rawJobs = append(rawJobs, rj)
	}
	jRows.Close()
	if err := jRows.Err(); err != nil {
		return eval.TraceBundle{}, err
	}

	bundle := eval.TraceBundle{}
	if sessTraceID != nil {
		bundle.TraceID = *sessTraceID
	}
	resources := []string{ID("AS", sessionID)}
	for _, rj := range rawJobs {
		tj, res, herr := hydrateTraceJob(ctx, tx, rj)
		if herr != nil {
			return eval.TraceBundle{}, herr
		}
		bundle.Jobs = append(bundle.Jobs, tj)
		resources = append(resources, res...)
		if bundle.TraceID == "" && rj.traceID != nil {
			bundle.TraceID = *rj.traceID
		}
	}

	// Approvals linked to session.
	aQuery := `SELECT id, requester_subject, project_alias, profile_id, state, cpu_cores, memory_mib, timeout_seconds, consumed_job_id, reason, decision_note
		FROM approvals WHERE session_id=$1 AND owner=$2`
	aArgs := []any{sessionID, caller.Owner}
	if !ownerWide {
		aQuery += " AND requester_subject=$3"
		aArgs = append(aArgs, caller.Subject)
	}
	aQuery += " ORDER BY id ASC LIMIT 50"
	aRows, err := tx.Query(ctx, aQuery, aArgs...)
	if err != nil {
		return eval.TraceBundle{}, err
	}
	for aRows.Next() {
		ta, serr := scanTraceApproval(aRows)
		if serr != nil {
			aRows.Close()
			return eval.TraceBundle{}, serr
		}
		bundle.Approvals = append(bundle.Approvals, ta)
	}
	aRows.Close()
	if err := aRows.Err(); err != nil {
		return eval.TraceBundle{}, err
	}

	// Audit events linked to session or its resources.
	evQuery := `SELECT id, actor_type, subject, action, resource_id, outcome, detail, project_alias, trace_id
		FROM audit_events WHERE owner=$1 AND (session_id=$2 OR resource_id = ANY($3))`
	evArgs := []any{caller.Owner, sessionID, resources}
	if !ownerWide {
		evQuery += " AND subject=$4"
		evArgs = append(evArgs, caller.Subject)
	}
	evQuery += " ORDER BY id ASC LIMIT 200"
	evs, err := queryTraceAuditEvents(ctx, tx, evQuery, evArgs...)
	if err != nil {
		return eval.TraceBundle{}, err
	}
	bundle.AuditEvents = evs
	return bundle, nil
}

func loadTraceIDBundle(ctx context.Context, tx pgx.Tx, caller identity.Caller, ownerWide bool, traceID string) (eval.TraceBundle, error) {
	jQuery := replayJobSelect + " WHERE trace_id=$1 AND owner=$2"
	jArgs := []any{traceID, caller.Owner}
	if !ownerWide {
		jQuery += " AND subject=$3"
		jArgs = append(jArgs, caller.Subject)
	}
	jQuery += " ORDER BY id ASC LIMIT 50"

	jRows, err := tx.Query(ctx, jQuery, jArgs...)
	if err != nil {
		return eval.TraceBundle{}, err
	}
	var rawJobs []rawReplayJob
	for jRows.Next() {
		rj, serr := scanRawReplayJob(jRows)
		if serr != nil {
			jRows.Close()
			return eval.TraceBundle{}, serr
		}
		rawJobs = append(rawJobs, rj)
	}
	jRows.Close()
	if err := jRows.Err(); err != nil {
		return eval.TraceBundle{}, err
	}

	bundle := eval.TraceBundle{TraceID: traceID}
	for _, rj := range rawJobs {
		tj, _, herr := hydrateTraceJob(ctx, tx, rj)
		if herr != nil {
			return eval.TraceBundle{}, herr
		}
		bundle.Jobs = append(bundle.Jobs, tj)
	}

	// Approvals matching trace.
	aQuery := `SELECT id, requester_subject, project_alias, profile_id, state, cpu_cores, memory_mib, timeout_seconds, consumed_job_id, reason, decision_note
		FROM approvals WHERE trace_id=$1 AND owner=$2`
	aArgs := []any{traceID, caller.Owner}
	if !ownerWide {
		aQuery += " AND requester_subject=$3"
		aArgs = append(aArgs, caller.Subject)
	}
	aQuery += " ORDER BY id ASC LIMIT 50"
	aRows, err := tx.Query(ctx, aQuery, aArgs...)
	if err != nil {
		return eval.TraceBundle{}, err
	}
	for aRows.Next() {
		ta, serr := scanTraceApproval(aRows)
		if serr != nil {
			aRows.Close()
			return eval.TraceBundle{}, serr
		}
		bundle.Approvals = append(bundle.Approvals, ta)
	}
	aRows.Close()
	if err := aRows.Err(); err != nil {
		return eval.TraceBundle{}, err
	}

	// Audit events matching trace.
	evQuery := `SELECT id, actor_type, subject, action, resource_id, outcome, detail, project_alias, trace_id
		FROM audit_events WHERE owner=$1 AND trace_id=$2`
	evArgs := []any{caller.Owner, traceID}
	if !ownerWide {
		evQuery += " AND subject=$3"
		evArgs = append(evArgs, caller.Subject)
	}
	evQuery += " ORDER BY id ASC LIMIT 200"
	evs, err := queryTraceAuditEvents(ctx, tx, evQuery, evArgs...)
	if err != nil {
		return eval.TraceBundle{}, err
	}
	bundle.AuditEvents = evs

	if len(bundle.Jobs) == 0 && len(bundle.AuditEvents) == 0 && len(bundle.Approvals) == 0 {
		var hasSession bool
		sQuery := "SELECT EXISTS(SELECT 1 FROM agent_sessions WHERE trace_id=$1 AND owner=$2"
		sArgs := []any{traceID, caller.Owner}
		if !ownerWide {
			sQuery += " AND subject=$3"
			sArgs = append(sArgs, caller.Subject)
		}
		sQuery += ")"
		if err := tx.QueryRow(ctx, sQuery, sArgs...).Scan(&hasSession); err != nil {
			return eval.TraceBundle{}, err
		}
		if !hasSession {
			return eval.TraceBundle{}, missing()
		}
	}
	return bundle, nil
}

func hydrateTraceJob(ctx context.Context, tx pgx.Tx, raw rawReplayJob) (eval.TraceJob, []string, error) {
	spec, _ := scheduler.ParseSpec(raw.spec)
	tj := eval.TraceJob{
		JobID:          ID("J", raw.id),
		Owner:          raw.owner,
		Subject:        raw.subject,
		CommandID:      spec.Command,
		State:          raw.state,
		CPUCores:       spec.Requirements.CPU,
		MemoryMiB:      spec.Requirements.Memory,
		TimeoutSeconds: spec.Timeout,
		RequiredOS:     spec.Requirements.OS,
		RequiredArch:   spec.Requirements.Arch,
		RequiresGPU:    spec.Requirements.GPU != nil,
		MaxAttempts:    spec.Retry.Max,
		AttemptsUsed:   raw.used,
	}
	if spec.Checkpoint != nil && spec.Checkpoint.Migratable {
		tj.MigratableRequested = true
	}
	if spec.ExecutionProfile != nil {
		tj.ProfileID = spec.ExecutionProfile.ProfileID
		tj.ProfileTargetOS = spec.ExecutionProfile.TargetOS
		tj.ProfileTargetArch = spec.ExecutionProfile.TargetArch
	}
	if raw.projectAlias != nil {
		tj.ProjectAlias = *raw.projectAlias
	}
	if raw.approvalID != nil {
		tj.ApprovalID = ID("P", *raw.approvalID)
	}
	if raw.sessionID != nil {
		tj.SessionID = ID("AS", *raw.sessionID)
	}
	if raw.traceID != nil {
		tj.TraceID = *raw.traceID
	}
	if raw.failureDetail != nil {
		tj.FailureDetail = *raw.failureDetail
	}

	resources := []string{ID("J", raw.id)}
	if raw.approvalID != nil {
		resources = append(resources, ID("P", *raw.approvalID))
	}

	// Telemetry row (optional).
	_ = tx.QueryRow(ctx, `SELECT runtime_ms, checkpoint_ms, processed_records, total_records
		FROM job_telemetry WHERE job_id=$1`, raw.id).
		Scan(&tj.RuntimeMS, &tj.CheckpointMS, &tj.ProcessedRecords, &tj.TotalRecords)

	// Attempts with worker OS/Arch from devices.capabilities (never reading attempts.result!).
	aRows, err := tx.Query(ctx, `SELECT a.id, a.device, d.capabilities, a.state, a.pause_reason, a.decline,
		a.resume_checkpoint, a.committed_checkpoint, a.migrated_from_device,
		a.staging_ms, a.runtime_ms, a.checkpoint_ms
		FROM attempts a
		LEFT JOIN devices d ON d.id = a.device
		WHERE a.job=$1 ORDER BY a.id ASC`, raw.id)
	if err != nil {
		return tj, nil, err
	}
	for aRows.Next() {
		var (
			attID, devID               int64
			capsRaw                    []byte
			attState                   string
			pauseReason                *string
			decline                    *int32
			resumeCP, commitCP, migDev *int64
			stageMS, runMS, cpMS       int64
		)
		if err := aRows.Scan(&attID, &devID, &capsRaw, &attState, &pauseReason, &decline, &resumeCP, &commitCP, &migDev, &stageMS, &runMS, &cpMS); err != nil {
			aRows.Close()
			return tj, nil, err
		}
		ta := eval.TraceAttempt{
			AttemptID:    ID("A", attID),
			WorkerID:     ID("W", devID),
			State:        attState,
			StagingMS:    stageMS,
			RuntimeMS:    runMS,
			CheckpointMS: cpMS,
		}
		if len(capsRaw) > 0 {
			var caps pb.Capabilities
			if proto.Unmarshal(capsRaw, &caps) == nil {
				ta.WorkerOS = scheduler.OS(caps.Os)
				ta.WorkerArch = scheduler.Arch(caps.Architecture)
			}
		}
		if pauseReason != nil {
			ta.PauseReason = *pauseReason
		}
		if decline != nil {
			ta.DeclineReason = strings.TrimPrefix(pb.DeclineReason(*decline).String(), "DECLINE_REASON_")
		}
		if resumeCP != nil {
			ta.ResumeCheckpointID = ID("C", *resumeCP)
		}
		if commitCP != nil {
			ta.CommittedCheckpointID = ID("C", *commitCP)
		}
		if migDev != nil {
			ta.MigratedFromDeviceID = ID("W", *migDev)
		}
		tj.Attempts = append(tj.Attempts, ta)
		resources = append(resources, ID("A", attID))
	}
	aRows.Close()
	if err := aRows.Err(); err != nil {
		return tj, nil, err
	}

	// Checkpoints with Step 19 portability columns and durable blob summary.
	cRows, err := tx.Query(ctx, `SELECT c.id, c.attempt, c.device, c.generation,
		c.processed_records, c.total_records, c.pause_reason,
		c.storage_mode, c.portable, c.source_os, c.source_arch,
		COALESCE(cb.blob_count, 0), COALESCE(cb.total_size, 0)
		FROM checkpoints c
		LEFT JOIN (
			SELECT checkpoint_id, COUNT(*) AS blob_count, COALESCE(SUM(size), 0) AS total_size
			FROM checkpoint_blobs GROUP BY checkpoint_id
		) cb ON cb.checkpoint_id = c.id
		WHERE c.job=$1 ORDER BY c.generation ASC, c.id ASC`, raw.id)
	if err != nil {
		return tj, nil, err
	}
	for cRows.Next() {
		var (
			cpID, attID, devID int64
			gen                uint32
			processed, total   uint64
			pauseReason        string
			storageMode        string
			portable           bool
			sourceOS, srcArch  *string
			blobCount          int
			durableBytes       int64
		)
		if err := cRows.Scan(&cpID, &attID, &devID, &gen, &processed, &total, &pauseReason,
			&storageMode, &portable, &sourceOS, &srcArch, &blobCount, &durableBytes); err != nil {
			cRows.Close()
			return tj, nil, err
		}
		tc := eval.TraceCheckpoint{
			CheckpointID:     ID("C", cpID),
			JobID:            ID("J", raw.id),
			SourceAttemptID:  ID("A", attID),
			DeviceID:         ID("W", devID),
			Generation:       gen,
			ProcessedRecords: processed,
			TotalRecords:     total,
			StorageMode:      storageMode,
			Portable:         portable,
			DurableBlobCount: blobCount,
			DurableBytes:     durableBytes,
			PauseReason:      pauseReason,
		}
		if sourceOS != nil {
			tc.SourceOS = *sourceOS
		}
		if srcArch != nil {
			tc.SourceArch = *srcArch
		}
		tj.Checkpoints = append(tj.Checkpoints, tc)
		resources = append(resources, ID("C", cpID))
	}
	cRows.Close()
	if err := cRows.Err(); err != nil {
		return tj, nil, err
	}
	return tj, resources, nil
}

func loadTraceApprovalByID(ctx context.Context, tx pgx.Tx, approvalID int64) (eval.TraceApproval, error) {
	return scanTraceApproval(tx.QueryRow(ctx, `SELECT id, requester_subject, project_alias, profile_id, state,
		cpu_cores, memory_mib, timeout_seconds, consumed_job_id, reason, decision_note
		FROM approvals WHERE id=$1`, approvalID))
}

func scanTraceApproval(row pgx.Row) (eval.TraceApproval, error) {
	var (
		id            int64
		ta            eval.TraceApproval
		consumedJobID *int64
		reason, dNote *string
	)
	if err := row.Scan(&id, &ta.RequesterSubject, &ta.ProjectAlias, &ta.ProfileID, &ta.State,
		&ta.CPUCores, &ta.MemoryMiB, &ta.TimeoutSeconds, &consumedJobID, &reason, &dNote); err != nil {
		return ta, err
	}
	ta.ApprovalID = ID("P", id)
	if consumedJobID != nil {
		ta.ConsumedJobID = ID("J", *consumedJobID)
	}
	if reason != nil {
		ta.Reason = *reason
	}
	if dNote != nil {
		ta.DecisionNote = *dNote
	}
	return ta, nil
}

func loadTraceAuditEventsForResources(ctx context.Context, tx pgx.Tx, owner string, resources []string) ([]eval.TraceAuditEvent, error) {
	if len(resources) == 0 {
		return nil, nil
	}
	return queryTraceAuditEvents(ctx, tx, `SELECT id, actor_type, subject, action, resource_id, outcome, detail, project_alias, trace_id
		FROM audit_events WHERE owner=$1 AND resource_id = ANY($2) ORDER BY id ASC LIMIT 200`, owner, resources)
}

func queryTraceAuditEvents(ctx context.Context, tx pgx.Tx, query string, args ...any) ([]eval.TraceAuditEvent, error) {
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []eval.TraceAuditEvent
	for rows.Next() {
		var (
			ev      eval.TraceAuditEvent
			detail  *string
			proj    *string
			traceID *string
		)
		if err := rows.Scan(&ev.ID, &ev.ActorType, &ev.Subject, &ev.Action, &ev.ResourceID, &ev.Outcome, &detail, &proj, &traceID); err != nil {
			return nil, err
		}
		if detail != nil {
			ev.Detail = *detail
		}
		if proj != nil {
			ev.ProjectAlias = *proj
		}
		if traceID != nil {
			ev.TraceID = *traceID
		}
		out = append(out, ev)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}
