package store

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/demo"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"github.com/jackc/pgx/v5"
)

type MonitoringDevicesSummary struct {
	Total  int `json:"total"`
	Active int `json:"active"`
	Fresh  int `json:"fresh"`
	Ready  int `json:"ready"`
	Busy   int `json:"busy"`
}

type MonitoringQueueSummary struct {
	Queued        int `json:"queued"`
	Leased        int `json:"leased"`
	Running       int `json:"running"`
	Checkpointing int `json:"checkpointing"`
	Paused        int `json:"paused"`
}

type MonitoringJobsSummary struct {
	Total     int `json:"total"`
	Succeeded int `json:"succeeded"`
	Failed    int `json:"failed"`
	Lost      int `json:"lost"`
	Cancelled int `json:"cancelled"`
	Active    int `json:"active"`
}

type MonitoringInterruptionsSummary struct {
	OwnerActivity              int   `json:"owner_activity"`
	ManualPause                int   `json:"manual_pause"`
	CheckpointsCommitted       int   `json:"checkpoints_committed"`
	CheckpointRecordsPreserved int64 `json:"checkpoint_records_preserved"`
}

type MonitoringLatenciesSummary struct {
	QueueP50      int64 `json:"queue_p50"`
	QueueP95      int64 `json:"queue_p95"`
	StagingP50    int64 `json:"staging_p50"`
	StagingP95    int64 `json:"staging_p95"`
	RuntimeP50    int64 `json:"runtime_p50"`
	RuntimeP95    int64 `json:"runtime_p95"`
	CheckpointP50 int64 `json:"checkpoint_p50"`
	CheckpointP95 int64 `json:"checkpoint_p95"`
}

type MonitoringComputeSummary struct {
	TotalRuntimeMS int64 `json:"total_runtime_ms"`
	CPURuntimeMS   int64 `json:"cpu_runtime_ms"`
	GPURuntimeMS   int64 `json:"gpu_runtime_ms"`
	WindowMS       int64 `json:"window_ms"`
}

type MonitoringSummary struct {
	Window        string                         `json:"window"`
	Subject       string                         `json:"subject,omitempty"`
	GeneratedAt   time.Time                      `json:"generated_at"`
	Devices       MonitoringDevicesSummary       `json:"devices"`
	Queue         MonitoringQueueSummary         `json:"queue"`
	Jobs          MonitoringJobsSummary          `json:"jobs"`
	Interruptions MonitoringInterruptionsSummary `json:"interruptions"`
	LatenciesMS   MonitoringLatenciesSummary     `json:"latencies_ms"`
	ComputeMS     *MonitoringComputeSummary      `json:"compute_ms,omitempty"`
	Usage         UsageSummary                   `json:"usage"`
}

type JobTelemetrySummary struct {
	WorkerID                   string `json:"worker_id,omitempty"`
	QueueMS                    int64  `json:"queue_ms"`
	StagingMS                  int64  `json:"staging_ms"`
	RuntimeMS                  int64  `json:"runtime_ms"`
	CheckpointMS               int64  `json:"checkpoint_ms"`
	OwnerActivityInterruptions int    `json:"owner_activity_interruptions"`
	ManualPauseInterruptions   int    `json:"manual_pause_interruptions"`
	CheckpointsCommitted       int    `json:"checkpoints_committed"`
	Retries                    int    `json:"retries"`
	ProcessedRecords           int64  `json:"processed_records"`
	TotalRecords               int64  `json:"total_records"`
	TerminalState              string `json:"terminal_state,omitempty"`
	ErrorCode                  string `json:"error_code,omitempty"`
}

type AttemptTimelineEntry struct {
	AttemptID            string     `json:"attempt_id"`
	WorkerID             string     `json:"worker_id"`
	MigratedFromDeviceID string     `json:"migrated_from_device_id,omitempty"`
	State                string     `json:"state"`
	PauseReason          string     `json:"pause_reason,omitempty"`
	DeclineReason        string     `json:"decline_reason,omitempty"`
	StagingMS            int64      `json:"staging_ms"`
	RuntimeMS            int64      `json:"runtime_ms"`
	CheckpointMS         int64      `json:"checkpoint_ms"`
	CreatedAt            time.Time  `json:"created_at"`
	StartedAt            *time.Time `json:"started_at,omitempty"`
	CompletedAt          *time.Time `json:"completed_at,omitempty"`
}

type JobTimeline struct {
	JobID       string                 `json:"job_id"`
	Owner       string                 `json:"owner"`
	Subject     string                 `json:"subject"`
	CommandID   string                 `json:"command_id"`
	State       string                 `json:"state"`
	SessionID   string                 `json:"session_id,omitempty"`
	TraceID     string                 `json:"trace_id,omitempty"`
	CreatedAt   time.Time              `json:"created_at"`
	UpdatedAt   time.Time              `json:"updated_at"`
	CompletedAt *time.Time             `json:"completed_at,omitempty"`
	Telemetry   JobTelemetrySummary    `json:"telemetry"`
	Attempts    []AttemptTimelineEntry `json:"attempts"`
	Checkpoints []map[string]any       `json:"checkpoints"`
	Usage       []UsageRecord          `json:"usage"`
	AuditEvents []AuditEvent           `json:"audit_events"`
}

// ParseMonitoringWindow parses bounded durations like 15m, 24h, 7d (1m..30d).
func ParseMonitoringWindow(raw string) (string, time.Duration, error) {
	if raw == "" {
		return "24h", 24 * time.Hour, nil
	}
	if len(raw) < 2 || len(raw) > 5 {
		return "", 0, scheduler.Invalid()
	}
	unit := raw[len(raw)-1]
	n, err := strconv.Atoi(raw[:len(raw)-1])
	if err != nil || n < 1 {
		return "", 0, scheduler.Invalid()
	}
	var d time.Duration
	switch unit {
	case 'm':
		d = time.Duration(n) * time.Minute
	case 'h':
		d = time.Duration(n) * time.Hour
	case 'd':
		d = time.Duration(n) * 24 * time.Hour
	default:
		return "", 0, scheduler.Invalid()
	}
	if d < time.Minute || d > 30*24*time.Hour {
		return "", 0, scheduler.Invalid()
	}
	return raw, d, nil
}

// MaxReportedTimingMS bounds a single Worker-reported phase timing. It sits far
// above any v1 job timeout, so only bogus values are clamped, and sums of
// clamped values cannot overflow bigint or violate the non-negative CHECKs.
const MaxReportedTimingMS = int64(24 * time.Hour / time.Millisecond)

func clampTimingMS(v uint64) int64 {
	if v > uint64(MaxReportedTimingMS) {
		return MaxReportedTimingMS
	}
	return int64(v)
}

func attemptTimings(t *pb.AttemptTimings) (stagingMS, runtimeMS, checkpointMS int64) {
	if t == nil {
		return 0, 0, 0
	}
	return clampTimingMS(t.StagingMs), clampTimingMS(t.RuntimeMs), clampTimingMS(t.CheckpointMs)
}

func isTerminalJobState(state string) bool {
	switch state {
	case "SUCCEEDED", "FAILED", "LOST", "CANCELLED":
		return true
	}
	return false
}

// jobTransition carries the telemetry side effects of a job state change.
type jobTransition struct {
	// ErrorCode classifies terminal non-success states; it defaults to the state.
	ErrorCode string
	// Interruption is OWNER_ACTIVITY or MANUAL for interruptions that do not
	// pass through CommitCheckpoint, which counts its own.
	Interruption string
}

// touchJobTransition runs after the UPDATE that changes jobs.state. It stamps
// updated_at, stamps completed_at once on terminal states, and keeps the
// job_telemetry terminal classification and interruption counters in step.
func touchJobTransition(ctx context.Context, tx pgx.Tx, now time.Time, j Job, nextState string, tr jobTransition) error {
	terminal := isTerminalJobState(nextState)
	if _, err := tx.Exec(ctx, "UPDATE jobs SET updated_at=$1, completed_at=CASE WHEN $2::boolean THEN COALESCE(completed_at, $1) ELSE completed_at END WHERE id=$3", now, terminal, j.ID); err != nil {
		return err
	}
	if err := ensureTelemetryRow(ctx, tx, now, j); err != nil {
		return err
	}
	var termPtr, errCodePtr *string
	if terminal {
		ts := nextState
		termPtr = &ts
		if nextState != "SUCCEEDED" {
			ec := tr.ErrorCode
			if ec == "" {
				ec = nextState
			}
			errCodePtr = &ec
		}
	}
	ownerInc, manualInc := 0, 0
	switch tr.Interruption {
	case "OWNER_ACTIVITY":
		ownerInc = 1
	case "MANUAL":
		manualInc = 1
	}
	_, err := tx.Exec(ctx, `UPDATE job_telemetry
		SET terminal_state=COALESCE($1, terminal_state), error_code=COALESCE($2, error_code),
		    owner_activity_interruptions=owner_activity_interruptions+$3,
		    manual_pause_interruptions=manual_pause_interruptions+$4, updated_at=$5
		WHERE job_id=$6`, termPtr, errCodePtr, ownerInc, manualInc, now, j.ID)
	return err
}

func initJobTelemetry(ctx context.Context, tx pgx.Tx, now time.Time, jobID int64, owner, subject string, sessionID *int64, traceID *string, spec scheduler.Spec) error {
	var totalRecords int64
	if spec.Command == "batch" {
		if total, err := demo.BatchArguments(spec.Arguments); err == nil {
			totalRecords = int64(total)
		}
	}
	_, err := tx.Exec(ctx, `INSERT INTO job_telemetry(
		job_id,owner,subject,session_id,trace_id,command_id,total_records,updated_at
	) VALUES($1,$2,$3,$4,$5,$6,$7,$8)
	ON CONFLICT (job_id) DO NOTHING`,
		jobID, owner, subject, sessionID, traceID, spec.Command, totalRecords, now)
	return err
}

func ensureTelemetryRow(ctx context.Context, tx pgx.Tx, now time.Time, j Job) error {
	spec, _ := scheduler.ParseSpec(j.Spec)
	return initJobTelemetry(ctx, tx, now, j.ID, j.Owner, j.Subject, j.SessionID, j.TraceID, spec)
}

func updateTelemetryOnAccept(ctx context.Context, tx pgx.Tx, now time.Time, j Job, deviceID int64) error {
	if err := ensureTelemetryRow(ctx, tx, now, j); err != nil {
		return err
	}
	queueMS := max(now.Sub(j.CreatedAt).Milliseconds(), 0)
	_, err := tx.Exec(ctx, `UPDATE job_telemetry
		SET worker_id=$1, queue_ms=CASE WHEN queue_ms=0 THEN $2 ELSE queue_ms END, updated_at=$3
		WHERE job_id=$4`, deviceID, queueMS, now, j.ID)
	return err
}

func updateTelemetryOnCheckpoint(ctx context.Context, tx pgx.Tx, now time.Time, j Job, deviceID int64, reason string, processed, total uint64, timings *pb.AttemptTimings) error {
	if err := ensureTelemetryRow(ctx, tx, now, j); err != nil {
		return err
	}
	ownerInc, manualInc := 0, 0
	if reason == "OWNER_ACTIVITY" {
		ownerInc = 1
	} else if reason == "MANUAL" {
		manualInc = 1
	}
	stageMS, runMS, cpMS := attemptTimings(timings)
	_, err := tx.Exec(ctx, `UPDATE job_telemetry
		SET worker_id=$1,
		    staging_ms=staging_ms+$2,
		    runtime_ms=runtime_ms+$3,
		    checkpoint_ms=checkpoint_ms+$4,
		    owner_activity_interruptions=owner_activity_interruptions+$5,
		    manual_pause_interruptions=manual_pause_interruptions+$6,
		    checkpoints_committed=checkpoints_committed+1,
		    processed_records=GREATEST(processed_records, $7),
		    total_records=GREATEST(total_records, $8),
		    updated_at=$9
		WHERE job_id=$10`,
		deviceID, stageMS, runMS, cpMS, ownerInc, manualInc, int64(processed), int64(total), now, j.ID)
	return err
}

func updateTelemetryOnReport(ctx context.Context, tx pgx.Tx, now time.Time, j Job, a Attempt, jobState string, outcome pb.ResultOutcome, ownerActivityStop bool, timings *pb.AttemptTimings) error {
	if err := ensureTelemetryRow(ctx, tx, now, j); err != nil {
		return err
	}
	stageMS, runMS, cpMS := attemptTimings(timings)
	if timings == nil && a.StartedAt != nil {
		runMS = max(now.Sub(*a.StartedAt).Milliseconds(), 0)
	}
	var termPtr, errCodePtr *string
	if jobState == "SUCCEEDED" || jobState == "FAILED" || jobState == "LOST" || jobState == "CANCELLED" {
		ts := jobState
		termPtr = &ts
		if jobState != "SUCCEEDED" {
			ec := strings.TrimPrefix(outcome.String(), "RESULT_OUTCOME_")
			if ec == "" || ec == "UNSPECIFIED" {
				ec = jobState
			}
			errCodePtr = &ec
		}
	}
	ownerInc := 0
	if ownerActivityStop {
		ownerInc = 1
	}
	retries := max(j.Used-1, 0)
	var processedUpdate int64
	if jobState == "SUCCEEDED" {
		if spec, serr := scheduler.ParseSpec(j.Spec); serr == nil && spec.Command == "batch" {
			if total, berr := demo.BatchArguments(spec.Arguments); berr == nil {
				processedUpdate = int64(total)
			}
		}
	}
	_, err := tx.Exec(ctx, `UPDATE job_telemetry
		SET worker_id=$1,
		    staging_ms=staging_ms+$2,
		    runtime_ms=runtime_ms+$3,
		    checkpoint_ms=checkpoint_ms+$4,
		    owner_activity_interruptions=owner_activity_interruptions+$5,
		    retries=$6,
		    processed_records=GREATEST(processed_records, $7),
		    terminal_state=COALESCE($8, terminal_state),
		    error_code=COALESCE($9, error_code),
		    updated_at=$10
		WHERE job_id=$11`,
		a.Device, stageMS, runMS, cpMS, ownerInc, retries, processedUpdate, termPtr, errCodePtr, now, j.ID)
	return err
}

func updateTelemetryOnLost(ctx context.Context, tx pgx.Tx, now time.Time, j Job, jobState string) error {
	if err := ensureTelemetryRow(ctx, tx, now, j); err != nil {
		return err
	}
	var termPtr, errCodePtr *string
	if jobState == "LOST" || jobState == "CANCELLED" {
		ts := jobState
		termPtr = &ts
		ec := "LEASE_EXPIRED"
		if jobState == "CANCELLED" {
			ec = "WORKER_UNREACHABLE"
		}
		errCodePtr = &ec
	}
	retries := max(j.Used-1, 0)
	_, err := tx.Exec(ctx, `UPDATE job_telemetry
		SET retries=$1, terminal_state=COALESCE($2, terminal_state), error_code=COALESCE($3, error_code), updated_at=$4
		WHERE job_id=$5`, retries, termPtr, errCodePtr, now, j.ID)
	return err
}

func (s *Store) GetMonitoringSummary(ctx context.Context, owner, windowStr, subjectFilter string) (out MonitoringSummary, err error) {
	normWin, dur, err := ParseMonitoringWindow(windowStr)
	if err != nil {
		return out, err
	}
	if subjectFilter == "all" {
		subjectFilter = ""
	}
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		since := now.Add(-dur)
		out = MonitoringSummary{
			Window:      normWin,
			Subject:     subjectFilter,
			GeneratedAt: now,
			Usage:       UsageSummary{CallerReported: true},
		}

		// 1. Device health snapshot.
		dRows, err := tx.Query(ctx, "SELECT "+deviceFields+" FROM devices WHERE owner=$1", owner)
		if err != nil {
			return err
		}
		devices, err := pgx.CollectRows(dRows, func(r pgx.CollectableRow) (device, error) { return scanDevice(r) })
		if err != nil {
			return err
		}
		for _, d := range devices {
			out.Devices.Total++
			if !d.Revoked && now.Before(d.Expires) {
				out.Devices.Active++
				if d.fresh(now) {
					out.Devices.Fresh++
					if d.Availability == "READY" {
						out.Devices.Ready++
					} else if d.Availability == "BUSY" {
						out.Devices.Busy++
					}
				}
			}
		}

		// 2. Current queue depth (all non-terminal jobs for owner/subject).
		qSQL := "SELECT state, COUNT(*) FROM jobs WHERE owner=$1 AND state IN ('QUEUED','LEASED','RUNNING','CHECKPOINTING','PAUSED')"
		qArgs := []any{owner}
		if subjectFilter != "" {
			qSQL += " AND subject=$2"
			qArgs = append(qArgs, subjectFilter)
		}
		qSQL += " GROUP BY state"
		qRows, err := tx.Query(ctx, qSQL, qArgs...)
		if err != nil {
			return err
		}
		for qRows.Next() {
			var st string
			var cnt int
			if err := qRows.Scan(&st, &cnt); err != nil {
				qRows.Close()
				return err
			}
			switch st {
			case "QUEUED":
				out.Queue.Queued = cnt
			case "LEASED":
				out.Queue.Leased = cnt
			case "RUNNING":
				out.Queue.Running = cnt
			case "CHECKPOINTING":
				out.Queue.Checkpointing = cnt
			case "PAUSED":
				out.Queue.Paused = cnt
			}
		}
		qRows.Close()
		if err := qRows.Err(); err != nil {
			return err
		}

		// 3. Jobs created/updated within window.
		jSQL := "SELECT state, COUNT(*) FROM jobs WHERE owner=$1 AND updated_at >= $2"
		jArgs := []any{owner, since}
		if subjectFilter != "" {
			jSQL += " AND subject=$3"
			jArgs = append(jArgs, subjectFilter)
		}
		jSQL += " GROUP BY state"
		jRows, err := tx.Query(ctx, jSQL, jArgs...)
		if err != nil {
			return err
		}
		for jRows.Next() {
			var st string
			var cnt int
			if err := jRows.Scan(&st, &cnt); err != nil {
				jRows.Close()
				return err
			}
			out.Jobs.Total += cnt
			switch st {
			case "SUCCEEDED":
				out.Jobs.Succeeded += cnt
			case "FAILED":
				out.Jobs.Failed += cnt
			case "LOST":
				out.Jobs.Lost += cnt
			case "CANCELLED":
				out.Jobs.Cancelled += cnt
			default:
				out.Jobs.Active += cnt
			}
		}
		jRows.Close()
		if err := jRows.Err(); err != nil {
			return err
		}

		// 4. Lifecycle telemetry within window. A job contributes a phase sample
		// when the phase happened, so genuine 0 ms samples are kept while jobs
		// cancelled before launch do not drag the percentiles down.
		tSQL := `SELECT
			COALESCE(SUM(t.owner_activity_interruptions), 0),
			COALESCE(SUM(t.manual_pause_interruptions), 0),
			COALESCE(SUM(t.checkpoints_committed), 0),
			COALESCE(percentile_disc(0.5) WITHIN GROUP (ORDER BY t.queue_ms) FILTER (WHERE t.worker_id IS NOT NULL), 0),
			COALESCE(percentile_disc(0.95) WITHIN GROUP (ORDER BY t.queue_ms) FILTER (WHERE t.worker_id IS NOT NULL), 0),
			COALESCE(percentile_disc(0.5) WITHIN GROUP (ORDER BY t.staging_ms) FILTER (WHERE t.worker_id IS NOT NULL AND convert_from(j.spec, 'UTF8')::jsonb ? 'snapshot'), 0),
			COALESCE(percentile_disc(0.95) WITHIN GROUP (ORDER BY t.staging_ms) FILTER (WHERE t.worker_id IS NOT NULL AND convert_from(j.spec, 'UTF8')::jsonb ? 'snapshot'), 0),
			COALESCE(percentile_disc(0.5) WITHIN GROUP (ORDER BY t.runtime_ms) FILTER (WHERE t.worker_id IS NOT NULL), 0),
			COALESCE(percentile_disc(0.95) WITHIN GROUP (ORDER BY t.runtime_ms) FILTER (WHERE t.worker_id IS NOT NULL), 0),
			COALESCE(percentile_disc(0.5) WITHIN GROUP (ORDER BY t.checkpoint_ms) FILTER (WHERE t.checkpoints_committed > 0), 0),
			COALESCE(percentile_disc(0.95) WITHIN GROUP (ORDER BY t.checkpoint_ms) FILTER (WHERE t.checkpoints_committed > 0), 0),
			COALESCE(SUM(t.runtime_ms), 0),
			COALESCE(SUM(t.runtime_ms) FILTER (WHERE NOT ((convert_from(j.spec, 'UTF8')::jsonb #> '{requirements,gpu}' IS NOT NULL) OR EXISTS (SELECT 1 FROM attempts a WHERE a.job = t.job_id AND a.selected_gpu_id IS NOT NULL))), 0),
			COALESCE(SUM(t.runtime_ms) FILTER (WHERE (convert_from(j.spec, 'UTF8')::jsonb #> '{requirements,gpu}' IS NOT NULL) OR EXISTS (SELECT 1 FROM attempts a WHERE a.job = t.job_id AND a.selected_gpu_id IS NOT NULL)), 0)
			FROM job_telemetry t JOIN jobs j ON j.id = t.job_id
			WHERE t.owner=$1 AND t.updated_at >= $2`
		tArgs := []any{owner, since}
		if subjectFilter != "" {
			tSQL += " AND t.subject=$3"
			tArgs = append(tArgs, subjectFilter)
		}
		compute := &MonitoringComputeSummary{WindowMS: dur.Milliseconds()}
		if err := tx.QueryRow(ctx, tSQL, tArgs...).Scan(
			&out.Interruptions.OwnerActivity, &out.Interruptions.ManualPause, &out.Interruptions.CheckpointsCommitted,
			&out.LatenciesMS.QueueP50, &out.LatenciesMS.QueueP95,
			&out.LatenciesMS.StagingP50, &out.LatenciesMS.StagingP95,
			&out.LatenciesMS.RuntimeP50, &out.LatenciesMS.RuntimeP95,
			&out.LatenciesMS.CheckpointP50, &out.LatenciesMS.CheckpointP95,
			&compute.TotalRuntimeMS, &compute.CPURuntimeMS, &compute.GPURuntimeMS,
		); err != nil {
			return err
		}
		out.ComputeMS = compute

		// Checkpoint progress preserved: per job, the processed_records of its
		// highest committed checkpoint (progress is monotonic across generations),
		// summed over jobs with telemetry in the window.
		cSQL := `SELECT COALESCE(SUM(m.preserved), 0) FROM (
			SELECT MAX(c.processed_records) AS preserved
			FROM checkpoints c JOIN job_telemetry t ON t.job_id = c.job
			WHERE t.owner=$1 AND t.updated_at >= $2`
		cArgs := []any{owner, since}
		if subjectFilter != "" {
			cSQL += " AND t.subject=$3"
			cArgs = append(cArgs, subjectFilter)
		}
		cSQL += " GROUP BY c.job) m"
		if err := tx.QueryRow(ctx, cSQL, cArgs...).Scan(&out.Interruptions.CheckpointRecordsPreserved); err != nil {
			return err
		}

		// 5. Caller-reported usage within window.
		uSQL := `SELECT COUNT(*), COALESCE(SUM(input_tokens),0), COALESCE(SUM(output_tokens),0), COALESCE(SUM(estimated_cost_usd),0)
			FROM agent_session_usage WHERE owner=$1 AND recorded_at >= $2`
		uArgs := []any{owner, since}
		if subjectFilter != "" {
			uSQL += " AND subject=$3"
			uArgs = append(uArgs, subjectFilter)
		}
		return tx.QueryRow(ctx, uSQL, uArgs...).
			Scan(&out.Usage.RecordsCount, &out.Usage.InputTokens, &out.Usage.OutputTokens, &out.Usage.EstimatedCostUSD)
	})
	return out, err
}

func (s *Store) GetJobTimeline(ctx context.Context, owner string, jobID int64) (out JobTimeline, err error) {
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		j, err := scanJob(tx.QueryRow(ctx, "SELECT "+jobFields+" FROM jobs WHERE id=$1 AND owner=$2", jobID, owner))
		if err != nil {
			return rowError(err)
		}
		spec, _ := scheduler.ParseSpec(j.Spec)
		out = JobTimeline{
			JobID:       ID("J", j.ID),
			Owner:       j.Owner,
			Subject:     j.Subject,
			CommandID:   spec.Command,
			State:       j.State,
			CreatedAt:   j.CreatedAt.UTC(),
			UpdatedAt:   j.UpdatedAt.UTC(),
			Attempts:    []AttemptTimelineEntry{},
			Checkpoints: []map[string]any{},
			Usage:       []UsageRecord{},
			AuditEvents: []AuditEvent{},
		}
		if j.SessionID != nil {
			out.SessionID = ID("AS", *j.SessionID)
		}
		if j.TraceID != nil {
			out.TraceID = *j.TraceID
		}
		if j.CompletedAt != nil {
			t := j.CompletedAt.UTC()
			out.CompletedAt = &t
		}

		// Telemetry row (may be absent for pre-Step-12 historical jobs).
		var workerID *int64
		var termState, errCode *string
		terr := tx.QueryRow(ctx, `SELECT worker_id, queue_ms, staging_ms, runtime_ms, checkpoint_ms,
			owner_activity_interruptions, manual_pause_interruptions, checkpoints_committed, retries,
			processed_records, total_records, terminal_state, error_code
			FROM job_telemetry WHERE job_id=$1`, j.ID).
			Scan(&workerID, &out.Telemetry.QueueMS, &out.Telemetry.StagingMS, &out.Telemetry.RuntimeMS, &out.Telemetry.CheckpointMS,
				&out.Telemetry.OwnerActivityInterruptions, &out.Telemetry.ManualPauseInterruptions, &out.Telemetry.CheckpointsCommitted,
				&out.Telemetry.Retries, &out.Telemetry.ProcessedRecords, &out.Telemetry.TotalRecords, &termState, &errCode)
		if terr == nil {
			if workerID != nil {
				out.Telemetry.WorkerID = ID("W", *workerID)
			}
			if termState != nil {
				out.Telemetry.TerminalState = *termState
			}
			if errCode != nil {
				out.Telemetry.ErrorCode = *errCode
			}
		}

		// Audit resources that belong to this job: the job, its attempts
		// (artifact commits), and its approval and snapshot.
		resources := []string{ID("J", j.ID)}
		if j.ApprovalID != nil {
			resources = append(resources, ID("P", *j.ApprovalID))
		}
		if j.SnapshotID != nil {
			resources = append(resources, ID("S", *j.SnapshotID))
		}

		// Attempts ordered chronologically.
		aRows, err := tx.Query(ctx, "SELECT "+attemptFields+" FROM attempts WHERE job=$1 ORDER BY id ASC", j.ID)
		if err != nil {
			return err
		}
		for aRows.Next() {
			a, err := scanAttempt(aRows)
			if err != nil {
				aRows.Close()
				return err
			}
			entry := AttemptTimelineEntry{
				AttemptID:    ID("A", a.ID),
				WorkerID:     ID("W", a.Device),
				State:        a.State,
				StagingMS:    a.StagingMS,
				RuntimeMS:    a.RuntimeMS,
				CheckpointMS: a.CheckpointMS,
				CreatedAt:    a.CreatedAt.UTC(),
			}
			if a.MigratedFromDevice != nil {
				entry.MigratedFromDeviceID = ID("W", *a.MigratedFromDevice)
			}
			if a.PauseReason != nil {
				entry.PauseReason = *a.PauseReason
			}
			if a.Decline != nil {
				entry.DeclineReason = strings.TrimPrefix(pb.DeclineReason(*a.Decline).String(), "DECLINE_REASON_")
			}
			if a.StartedAt != nil {
				t := a.StartedAt.UTC()
				entry.StartedAt = &t
			}
			if a.CompletedAt != nil {
				t := a.CompletedAt.UTC()
				entry.CompletedAt = &t
			}
			out.Attempts = append(out.Attempts, entry)
			resources = append(resources, ID("A", a.ID))
		}
		aRows.Close()
		if err := aRows.Err(); err != nil {
			return err
		}

		// Checkpoints ordered chronologically.
		cRows, err := tx.Query(ctx, "SELECT "+checkpointFields+" FROM checkpoints WHERE job=$1 ORDER BY generation ASC, id ASC", j.ID)
		if err != nil {
			return err
		}
		for cRows.Next() {
			cp, err := scanCheckpoint(cRows)
			if err != nil {
				cRows.Close()
				return err
			}
			out.Checkpoints = append(out.Checkpoints, cp.JSON())
		}
		cRows.Close()
		if err := cRows.Err(); err != nil {
			return err
		}

		// Usage records linked to this job.
		uRows, err := tx.Query(ctx, `SELECT id, session_id, job_id, trace_id, model, input_tokens, output_tokens, estimated_cost_usd, caller_reported, recorded_at
			FROM agent_session_usage WHERE job_id=$1 ORDER BY id ASC`, j.ID)
		if err != nil {
			return err
		}
		for uRows.Next() {
			var u UsageRecord
			var sid int64
			var jid *int64
			var tid *string
			if err := uRows.Scan(&u.ID, &sid, &jid, &tid, &u.Model, &u.InputTokens, &u.OutputTokens, &u.EstimatedCostUSD, &u.CallerReported, &u.RecordedAt); err != nil {
				uRows.Close()
				return err
			}
			u.SessionID = ID("AS", sid)
			if jid != nil {
				u.JobID = ID("J", *jid)
			}
			if tid != nil {
				u.TraceID = *tid
			}
			u.RecordedAt = u.RecordedAt.UTC()
			out.Usage = append(out.Usage, u)
		}
		uRows.Close()
		if err := uRows.Err(); err != nil {
			return err
		}

		// Audit events linked to this job's resources. A shared trace_id only
		// adds events by the same subject that carry no resource, so other jobs
		// submitted under the same trace never leak in. Take the newest 100 and
		// return them chronologically so terminal events are never truncated.
		evSQL := `SELECT id, occurred_at, actor_type, owner, subject, action, resource_id, outcome, detail, project_alias, operation_id, request_id, session_id, trace_id
			FROM audit_events WHERE owner=$1 AND (resource_id = ANY($2)`
		evArgs := []any{owner, resources}
		if j.TraceID != nil && *j.TraceID != "" {
			evSQL += " OR (trace_id=$3 AND subject=$4 AND resource_id='')"
			evArgs = append(evArgs, *j.TraceID, j.Subject)
		}
		evSQL += ") ORDER BY occurred_at DESC, id DESC LIMIT 100"
		evRows, err := tx.Query(ctx, evSQL, evArgs...)
		if err != nil {
			return err
		}
		for evRows.Next() {
			ev, err := scanAuditEvent(evRows)
			if err != nil {
				evRows.Close()
				return err
			}
			out.AuditEvents = append(out.AuditEvents, ev)
		}
		evRows.Close()
		if err := evRows.Err(); err != nil {
			return err
		}
		slices.Reverse(out.AuditEvents)
		return nil
	})
	return out, err
}
