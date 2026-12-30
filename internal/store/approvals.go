package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/identity"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	"github.com/CinarAksoy/Compute-Fabric/internal/workspace"
	"github.com/jackc/pgx/v5"
)

const (
	DefaultApprovalTTL = 10 * time.Minute
	MinApprovalTTL     = 60 * time.Second
	MaxApprovalTTL     = time.Hour
)

// ApprovalDescriptor describes an exact requestable execution profile operation
// returned alongside 403 APPROVAL_REQUIRED responses.
type ApprovalDescriptor struct {
	Requestable     bool   `json:"requestable"`
	Operation       string `json:"operation"`
	ProjectAlias    string `json:"project_alias"`
	SnapshotID      string `json:"snapshot_id"`
	ManifestDigest  string `json:"manifest_digest"`
	ProfileID       string `json:"profile_id"`
	ProfileVersion  uint32 `json:"profile_version"`
	ProfileRevision string `json:"profile_revision"`
	TargetOS        string `json:"target_os"`
	TargetArch      string `json:"target_arch"`
	CPUCores        uint32 `json:"cpu_cores"`
	MemoryMiB       uint32 `json:"memory_mib"`
	TimeoutSeconds  uint32 `json:"timeout_seconds"`
	SubmissionKey   string `json:"submission_key"`
}

// ApprovalRequiredError signals that an operation is outside preapproved grants
// and carries the exact descriptor when the caller may request human approval.
type ApprovalRequiredError struct {
	Message    string
	Descriptor *ApprovalDescriptor
}

func (e *ApprovalRequiredError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return "Additional owner approval is required."
}

type ApprovalSummary struct {
	FileCount   int      `json:"file_count"`
	TotalBytes  int64    `json:"total_bytes"`
	SampleFiles []string `json:"sample_files"`
}

type ApprovalView struct {
	ApprovalID       string          `json:"approval_id"`
	Owner            string          `json:"owner"`
	RequesterSubject string          `json:"requester_subject"`
	Operation        string          `json:"operation"`
	State            string          `json:"state"`
	ProjectAlias     string          `json:"project_alias"`
	SnapshotID       string          `json:"snapshot_id"`
	ManifestDigest   string          `json:"manifest_digest"`
	ProfileID        string          `json:"profile_id"`
	ProfileVersion   uint32          `json:"profile_version"`
	ProfileRevision  string          `json:"profile_revision"`
	TargetOS         string          `json:"target_os"`
	TargetArch       string          `json:"target_arch"`
	CPUCores         uint32          `json:"cpu_cores"`
	MemoryMiB        uint32          `json:"memory_mib"`
	TimeoutSeconds   uint32          `json:"timeout_seconds"`
	SubmissionKey    string          `json:"submission_key"`
	Reason           string          `json:"reason,omitempty"`
	Summary          ApprovalSummary `json:"summary"`
	CreatedAt        time.Time       `json:"created_at"`
	ExpiresAt        time.Time       `json:"expires_at"`
	DecidedAt        *time.Time      `json:"decided_at,omitempty"`
	DecidedBy        string          `json:"decided_by,omitempty"`
	DecisionNote     string          `json:"decision_note,omitempty"`
	ConsumedJobID    string          `json:"consumed_job_id,omitempty"`
	ConsumedAt       *time.Time      `json:"consumed_at,omitempty"`
	Replayed         *bool           `json:"replayed,omitempty"`
}

type CreateApprovalInput struct {
	Operation        string
	ProjectAlias     string
	SnapshotID       string
	ManifestDigest   string
	ProfileID        string
	ProfileVersion   uint32
	ProfileRevision  string
	TargetOS         string
	TargetArch       string
	CPUCores         uint32
	MemoryMiB        uint32
	TimeoutSeconds   uint32
	SubmissionKey    string
	Reason           string
	ExpiresInSeconds uint32
	RequestID        string
	SessionID        *int64
	TraceID          string
}

type AuditInput struct {
	ActorType    string
	Owner        string
	Subject      string
	Action       string
	ResourceID   string
	Outcome      string
	Detail       string
	ProjectAlias string
	OperationID  string
	RequestID    string
	SessionID    *int64
	TraceID      string
	Metadata     map[string]any
}

type AuditEvent struct {
	ID           int64     `json:"id"`
	OccurredAt   time.Time `json:"occurred_at"`
	ActorType    string    `json:"actor_type"`
	Owner        string    `json:"owner"`
	Subject      string    `json:"subject"`
	Action       string    `json:"action"`
	ResourceID   string    `json:"resource_id"`
	Outcome      string    `json:"outcome"`
	Detail       string    `json:"detail,omitempty"`
	ProjectAlias string    `json:"project_alias,omitempty"`
	OperationID  string    `json:"operation_id,omitempty"`
	RequestID    string    `json:"request_id,omitempty"`
	SessionID    string    `json:"session_id,omitempty"`
	TraceID      string    `json:"trace_id,omitempty"`
}

func scanAuditEvent(row pgx.Row) (AuditEvent, error) {
	var ev AuditEvent
	var detail, pa, opID, reqID, traceID *string
	var sessionID *int64
	if err := row.Scan(&ev.ID, &ev.OccurredAt, &ev.ActorType, &ev.Owner, &ev.Subject, &ev.Action, &ev.ResourceID, &ev.Outcome, &detail, &pa, &opID, &reqID, &sessionID, &traceID); err != nil {
		return ev, err
	}
	ev.OccurredAt = ev.OccurredAt.UTC()
	if detail != nil {
		ev.Detail = *detail
	}
	if pa != nil {
		ev.ProjectAlias = *pa
	}
	if opID != nil {
		ev.OperationID = *opID
	}
	if reqID != nil {
		ev.RequestID = *reqID
	}
	if sessionID != nil {
		ev.SessionID = ID("AS", *sessionID)
	}
	if traceID != nil {
		ev.TraceID = *traceID
	}
	return ev, nil
}

func recordAuditEvent(ctx context.Context, tx pgx.Tx, now time.Time, in AuditInput) {
	var d, pa, opID, reqID, traceID *string
	if in.Detail != "" {
		s := in.Detail
		if len(s) > 256 {
			s = s[:256]
		}
		d = &s
	}
	if in.ProjectAlias != "" {
		s := in.ProjectAlias
		pa = &s
	}
	if in.OperationID != "" {
		s := in.OperationID
		if len(s) > 128 {
			s = s[:128]
		}
		opID = &s
	}
	if in.RequestID != "" {
		s := in.RequestID
		if len(s) > 64 {
			s = s[:64]
		}
		reqID = &s
	}
	if in.TraceID != "" && scheduler.ValidTraceID(in.TraceID) {
		t := in.TraceID
		traceID = &t
	}
	var meta []byte
	if len(in.Metadata) > 0 {
		if raw, err := json.Marshal(in.Metadata); err == nil && len(raw) <= 2048 {
			meta = raw
		}
	}
	_, _ = tx.Exec(ctx, `INSERT INTO audit_events(
		occurred_at,actor_type,owner,subject,action,resource_id,outcome,detail,project_alias,operation_id,request_id,metadata_json,session_id,trace_id
	) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)`,
		now, in.ActorType, in.Owner, in.Subject, in.Action, in.ResourceID, in.Outcome, d, pa, opID, reqID, meta, in.SessionID, traceID)
}

// RecordAudit writes a standalone durable audit record (for denied HTTP requests
// that otherwise leave durable state unchanged).
func (s *Store) RecordAudit(ctx context.Context, in AuditInput) {
	_ = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		recordAuditEvent(ctx, tx, now, in)
		return nil
	})
}

func (s *Store) ListAuditEvents(ctx context.Context, owner, action, subject string, limit int) (out []AuditEvent, err error) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 100 {
		limit = 100
	}
	out = []AuditEvent{}
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		query := `SELECT id, occurred_at, actor_type, owner, subject, action, resource_id, outcome, detail, project_alias, operation_id, request_id, session_id, trace_id
			FROM audit_events WHERE owner=$1`
		args := []any{owner}
		idx := 2
		if action != "" {
			query += fmt.Sprintf(" AND action=$%d", idx)
			args = append(args, action)
			idx++
		}
		if subject != "" {
			query += fmt.Sprintf(" AND subject=$%d", idx)
			args = append(args, subject)
			idx++
		}
		query += fmt.Sprintf(" ORDER BY occurred_at DESC, id DESC LIMIT $%d", idx)
		args = append(args, limit)
		rows, err := tx.Query(ctx, query, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			ev, err := scanAuditEvent(rows)
			if err != nil {
				return err
			}
			out = append(out, ev)
		}
		return rows.Err()
	})
	return out, err
}

type approvalRow struct {
	ID               int64
	Owner            string
	RequesterSubject string
	IdempotencyKey   string
	Operation        string
	ProjectAlias     string
	SnapshotID       int64
	ManifestDigest   string
	ProfileID        string
	ProfileVersion   uint32
	ProfileRevision  string
	TargetOS         string
	TargetArch       string
	CPUCores         uint32
	MemoryMiB        uint32
	TimeoutSeconds   uint32
	SubmissionKey    string
	SpecFingerprint  []byte
	SummaryJSON      []byte
	State            string
	Reason           *string
	CreatedAt        time.Time
	ExpiresAt        time.Time
	DecidedAt        *time.Time
	DecidedBy        *string
	DecisionNote     *string
	DecisionKey      *string
	RevokeKey        *string
	ConsumedJobID    *int64
	ConsumedAt       *time.Time
}

const approvalFields = `id,owner,requester_subject,idempotency_key,operation,project_alias,snapshot_id,manifest_digest,
	profile_id,profile_version,profile_revision,target_os,target_arch,cpu_cores,memory_mib,timeout_seconds,
	submission_key,spec_fingerprint,summary_json,state,reason,created_at,expires_at,decided_at,decided_by,
	decision_note,decision_key,revoke_key,consumed_job_id,consumed_at`

func scanApproval(row pgx.Row) (approvalRow, error) {
	var a approvalRow
	err := row.Scan(
		&a.ID, &a.Owner, &a.RequesterSubject, &a.IdempotencyKey, &a.Operation, &a.ProjectAlias, &a.SnapshotID, &a.ManifestDigest,
		&a.ProfileID, &a.ProfileVersion, &a.ProfileRevision, &a.TargetOS, &a.TargetArch, &a.CPUCores, &a.MemoryMiB, &a.TimeoutSeconds,
		&a.SubmissionKey, &a.SpecFingerprint, &a.SummaryJSON, &a.State, &a.Reason, &a.CreatedAt, &a.ExpiresAt, &a.DecidedAt, &a.DecidedBy,
		&a.DecisionNote, &a.DecisionKey, &a.RevokeKey, &a.ConsumedJobID, &a.ConsumedAt,
	)
	return a, err
}

func (a approvalRow) view(replayed *bool) ApprovalView {
	var sum ApprovalSummary
	_ = json.Unmarshal(a.SummaryJSON, &sum)
	if sum.SampleFiles == nil {
		sum.SampleFiles = []string{}
	}
	v := ApprovalView{
		ApprovalID:       ID("P", a.ID),
		Owner:            a.Owner,
		RequesterSubject: a.RequesterSubject,
		Operation:        a.Operation,
		State:            a.State,
		ProjectAlias:     a.ProjectAlias,
		SnapshotID:       ID("S", a.SnapshotID),
		ManifestDigest:   a.ManifestDigest,
		ProfileID:        a.ProfileID,
		ProfileVersion:   a.ProfileVersion,
		ProfileRevision:  a.ProfileRevision,
		TargetOS:         a.TargetOS,
		TargetArch:       a.TargetArch,
		CPUCores:         a.CPUCores,
		MemoryMiB:        a.MemoryMiB,
		TimeoutSeconds:   a.TimeoutSeconds,
		SubmissionKey:    a.SubmissionKey,
		Summary:          sum,
		CreatedAt:        a.CreatedAt.UTC(),
		ExpiresAt:        a.ExpiresAt.UTC(),
		Replayed:         replayed,
	}
	if a.Reason != nil {
		v.Reason = *a.Reason
	}
	if a.DecidedAt != nil {
		t := a.DecidedAt.UTC()
		v.DecidedAt = &t
	}
	if a.DecidedBy != nil {
		v.DecidedBy = *a.DecidedBy
	}
	if a.DecisionNote != nil {
		v.DecisionNote = *a.DecisionNote
	}
	if a.ConsumedJobID != nil {
		v.ConsumedJobID = ID("J", *a.ConsumedJobID)
	}
	if a.ConsumedAt != nil {
		t := a.ConsumedAt.UTC()
		v.ConsumedAt = &t
	}
	return v
}

func canonicalGoTestSpecForApproval(in CreateApprovalInput) ([]byte, error) {
	spec := scheduler.Spec{
		Command:   in.ProfileID,
		Arguments: []string{},
		Workspace: "demo",
		Requirements: scheduler.Requirements{
			CPU:    in.CPUCores,
			Memory: in.MemoryMiB,
			OS:     "ANY",
			Arch:   "ANY",
		},
		Timeout: in.TimeoutSeconds,
		Retry:   scheduler.Retry{Max: 1},
		Snapshot: &scheduler.SnapshotRef{
			SnapshotID:     in.SnapshotID,
			ManifestDigest: in.ManifestDigest,
		},
		ExecutionProfile: &scheduler.ExecutionProfileRef{
			ProfileID:  in.ProfileID,
			Version:    in.ProfileVersion,
			Revision:   in.ProfileRevision,
			TargetOS:   in.TargetOS,
			TargetArch: in.TargetArch,
		},
	}
	return json.Marshal(spec)
}

func (s *Store) CreateApproval(ctx context.Context, caller identity.Caller, idempotencyKey string, in CreateApprovalInput) (out ApprovalView, err error) {
	if in.Operation != "SUBMIT_GO_TEST" || !scheduler.ValidProjectAlias(in.ProjectAlias) ||
		in.ProfileID != scheduler.ProfileIDGoTest || in.ProfileVersion != scheduler.ProfileVersionGoTest ||
		!scheduler.ValidSHA256(in.ProfileRevision) || !scheduler.ValidSHA256(in.ManifestDigest) ||
		in.TargetOS != "LINUX" || (in.TargetArch != "AMD64" && in.TargetArch != "ARM64") ||
		in.CPUCores < 1 || in.CPUCores > 64 || in.MemoryMiB < 256 || in.MemoryMiB > scheduler.MaxMemoryMiB ||
		in.TimeoutSeconds < 1 || in.TimeoutSeconds > 300 || in.SubmissionKey == "" {
		return out, scheduler.Invalid()
	}
	if in.Reason != "" && !scheduler.ValidBoundedASCII(in.Reason, 256) {
		return out, scheduler.Invalid()
	}
	snapID, err := scheduler.ParseID(in.SnapshotID, 'S')
	if err != nil {
		return out, scheduler.Invalid()
	}
	ttl := DefaultApprovalTTL
	if in.ExpiresInSeconds > 0 {
		ttl = time.Duration(in.ExpiresInSeconds) * time.Second
		if ttl < MinApprovalTTL || ttl > MaxApprovalTTL {
			return out, scheduler.Invalid()
		}
	}
	canonical, err := canonicalGoTestSpecForApproval(in)
	if err != nil {
		return out, err
	}
	fingerprint := Digest(string(canonical))

	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		// Check idempotency replay first.
		existing, qerr := scanApproval(tx.QueryRow(ctx, "SELECT "+approvalFields+" FROM approvals WHERE owner=$1 AND requester_subject=$2 AND idempotency_key=$3", caller.Owner, caller.Subject, idempotencyKey))
		if qerr == nil {
			sameReason := (existing.Reason == nil && in.Reason == "") || (existing.Reason != nil && *existing.Reason == in.Reason)
			if existing.Operation != in.Operation || existing.ProjectAlias != in.ProjectAlias ||
				existing.SnapshotID != snapID || existing.ManifestDigest != in.ManifestDigest ||
				existing.ProfileID != in.ProfileID || existing.ProfileVersion != in.ProfileVersion ||
				existing.ProfileRevision != in.ProfileRevision || existing.TargetOS != in.TargetOS ||
				existing.TargetArch != in.TargetArch || existing.CPUCores != in.CPUCores ||
				existing.MemoryMiB != in.MemoryMiB || existing.TimeoutSeconds != in.TimeoutSeconds ||
				existing.SubmissionKey != in.SubmissionKey || !bytes.Equal(existing.SpecFingerprint, fingerprint) || !sameReason {
				return scheduler.Conflict()
			}
			replayed := true
			out = existing.view(&replayed)
			return nil
		}
		if !errors.Is(qerr, pgx.ErrNoRows) {
			return qerr
		}

		// Enforce delegation ceiling, project allowlist, and non-prohibited profile.
		if !caller.AllowsProject(in.ProjectAlias) {
			recordAuditEvent(ctx, tx, now, AuditInput{
				ActorType: "caller", Owner: caller.Owner, Subject: caller.Subject,
				Action: "approval.request", ResourceID: in.SnapshotID, Outcome: "denied_project",
				Detail: "project alias outside delegation grant", ProjectAlias: in.ProjectAlias,
				OperationID: in.SubmissionKey, RequestID: in.RequestID,
			})
			return scheduler.Denied()
		}
		if !caller.WithinDelegationLimits(in.CPUCores, in.MemoryMiB, in.TimeoutSeconds) {
			recordAuditEvent(ctx, tx, now, AuditInput{
				ActorType: "caller", Owner: caller.Owner, Subject: caller.Subject,
				Action: "approval.request", ResourceID: in.SnapshotID, Outcome: "denied_ceiling",
				Detail: "requested limits exceed owner delegation ceiling", ProjectAlias: in.ProjectAlias,
				OperationID: in.SubmissionKey, RequestID: in.RequestID,
			})
			return scheduler.Denied()
		}
		if caller.ProfilePolicy(in.ProfileID) == identity.ProfileProhibited {
			recordAuditEvent(ctx, tx, now, AuditInput{
				ActorType: "caller", Owner: caller.Owner, Subject: caller.Subject,
				Action: "approval.request", ResourceID: in.SnapshotID, Outcome: "denied_prohibited_profile",
				Detail: "profile is prohibited for this caller", ProjectAlias: in.ProjectAlias,
				OperationID: in.SubmissionKey, RequestID: in.RequestID,
			})
			return scheduler.Denied()
		}

		// Verify snapshot exists for (owner, subject), is unexpired, and matches digest & project_alias.
		var digest string
		var manifestJSON []byte
		var fileCount int
		var totalBytes int64
		var snapExpires time.Time
		var snapProject *string
		if err := tx.QueryRow(ctx, `SELECT manifest_digest, manifest_json, file_count, total_bytes, expires_at, project_alias
			FROM snapshots WHERE id=$1 AND owner=$2 AND subject=$3`, snapID, caller.Owner, caller.Subject).
			Scan(&digest, &manifestJSON, &fileCount, &totalBytes, &snapExpires, &snapProject); err != nil {
			return rowError(err)
		}
		if !now.Before(snapExpires) {
			return ErrExpired
		}
		if digest != in.ManifestDigest {
			return scheduler.Invalid()
		}
		if snapProject != nil && *snapProject != in.ProjectAlias {
			recordAuditEvent(ctx, tx, now, AuditInput{
				ActorType: "caller", Owner: caller.Owner, Subject: caller.Subject,
				Action: "approval.request", ResourceID: in.SnapshotID, Outcome: "denied_project_mismatch",
				Detail: "snapshot project alias mismatch", ProjectAlias: in.ProjectAlias,
				OperationID: in.SubmissionKey, RequestID: in.RequestID,
			})
			return scheduler.Denied()
		}
		if caller.IsDelegated() && snapProject == nil {
			recordAuditEvent(ctx, tx, now, AuditInput{
				ActorType: "caller", Owner: caller.Owner, Subject: caller.Subject,
				Action: "approval.request", ResourceID: in.SnapshotID, Outcome: "denied_unscoped_snapshot",
				Detail: "delegated snapshot requires project alias", ProjectAlias: in.ProjectAlias,
				OperationID: in.SubmissionKey, RequestID: in.RequestID,
			})
			return scheduler.Denied()
		}

		var manifest workspace.Manifest
		_ = json.Unmarshal(manifestJSON, &manifest)
		sample := make([]string, 0, min(20, len(manifest.Files)))
		for i := 0; i < len(manifest.Files) && i < 20; i++ {
			sample = append(sample, manifest.Files[i].Path)
		}
		sort.Strings(sample)
		summaryBytes, err := json.Marshal(ApprovalSummary{
			FileCount:   fileCount,
			TotalBytes:  totalBytes,
			SampleFiles: sample,
		})
		if err != nil {
			return err
		}

		var reasonPtr, tracePtr *string
		if in.Reason != "" {
			r := in.Reason
			reasonPtr = &r
		}
		if in.SessionID != nil {
			if _, serr := validateActiveSession(ctx, tx, now, caller.Owner, caller.Subject, *in.SessionID); serr != nil {
				return serr
			}
		}
		if in.TraceID != "" && scheduler.ValidTraceID(in.TraceID) {
			t := in.TraceID
			tracePtr = &t
		}
		expiresAt := now.Add(ttl)
		var row approvalRow
		row, err = scanApproval(tx.QueryRow(ctx, `INSERT INTO approvals(
			owner,requester_subject,idempotency_key,operation,project_alias,snapshot_id,manifest_digest,
			profile_id,profile_version,profile_revision,target_os,target_arch,cpu_cores,memory_mib,timeout_seconds,
			submission_key,spec_fingerprint,summary_json,state,reason,created_at,expires_at,session_id,trace_id
		) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,'PENDING',$19,$20,$21,$22,$23)
		RETURNING `+approvalFields,
			caller.Owner, caller.Subject, idempotencyKey, in.Operation, in.ProjectAlias, snapID, in.ManifestDigest,
			in.ProfileID, in.ProfileVersion, in.ProfileRevision, in.TargetOS, in.TargetArch, in.CPUCores, in.MemoryMiB, in.TimeoutSeconds,
			in.SubmissionKey, fingerprint, summaryBytes, reasonPtr, now, expiresAt, in.SessionID, tracePtr,
		))
		if err != nil {
			return err
		}
		recordAuditEvent(ctx, tx, now, AuditInput{
			ActorType: "caller", Owner: caller.Owner, Subject: caller.Subject,
			Action: "approval.request", ResourceID: ID("P", row.ID), Outcome: "PENDING",
			Detail: in.ProfileID, ProjectAlias: in.ProjectAlias, OperationID: in.SubmissionKey, RequestID: in.RequestID,
			SessionID: in.SessionID, TraceID: in.TraceID,
			Metadata: map[string]any{
				"snapshot_id":      in.SnapshotID,
				"profile_revision": in.ProfileRevision,
				"cpu_cores":        in.CPUCores,
				"memory_mib":       in.MemoryMiB,
				"timeout_seconds":  in.TimeoutSeconds,
			},
		})
		replayed := false
		out = row.view(&replayed)
		return nil
	})
	return out, err
}

func (s *Store) GetApproval(ctx context.Context, caller identity.Caller, approvalID int64) (out ApprovalView, err error) {
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		var row approvalRow
		var qerr error
		if caller.CanDecideApprovals() {
			row, qerr = scanApproval(tx.QueryRow(ctx, "SELECT "+approvalFields+" FROM approvals WHERE id=$1 AND owner=$2", approvalID, caller.Owner))
		} else {
			row, qerr = scanApproval(tx.QueryRow(ctx, "SELECT "+approvalFields+" FROM approvals WHERE id=$1 AND owner=$2 AND requester_subject=$3", approvalID, caller.Owner, caller.Subject))
		}
		if qerr != nil {
			return rowError(qerr)
		}
		out = row.view(nil)
		return nil
	})
	return out, err
}

func (s *Store) ListApprovals(ctx context.Context, owner, stateFilter string, limit int) (out []ApprovalView, err error) {
	if limit <= 0 {
		limit = 25
	}
	if limit > 50 {
		limit = 50
	}
	out = []ApprovalView{}
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		var rows pgx.Rows
		var qerr error
		if stateFilter != "" {
			rows, qerr = tx.Query(ctx, "SELECT "+approvalFields+" FROM approvals WHERE owner=$1 AND state=$2 ORDER BY created_at DESC, id DESC LIMIT $3", owner, stateFilter, limit)
		} else {
			rows, qerr = tx.Query(ctx, "SELECT "+approvalFields+" FROM approvals WHERE owner=$1 ORDER BY created_at DESC, id DESC LIMIT $2", owner, limit)
		}
		if qerr != nil {
			return qerr
		}
		defer rows.Close()
		for rows.Next() {
			r, err := scanApproval(rows)
			if err != nil {
				return err
			}
			out = append(out, r.view(nil))
		}
		return rows.Err()
	})
	return out, err
}

func (s *Store) DecideApproval(ctx context.Context, caller identity.Caller, approvalID int64, idempotencyKey, decision, note, requestID string) (out ApprovalView, err error) {
	if !caller.CanDecideApprovals() {
		return out, scheduler.Denied()
	}
	if decision != "APPROVE" && decision != "DENY" {
		return out, scheduler.Invalid()
	}
	if note != "" && !scheduler.ValidBoundedASCII(note, 256) {
		return out, scheduler.Invalid()
	}
	targetState := "APPROVED"
	if decision == "DENY" {
		targetState = "DENIED"
	}

	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		row, qerr := scanApproval(tx.QueryRow(ctx, "SELECT "+approvalFields+" FROM approvals WHERE id=$1 AND owner=$2 FOR UPDATE", approvalID, caller.Owner))
		if qerr != nil {
			return rowError(qerr)
		}
		// Defense in depth: requester can never approve or decide its own request.
		if row.RequesterSubject == caller.Subject {
			recordAuditEvent(ctx, tx, now, AuditInput{
				ActorType: "caller", Owner: caller.Owner, Subject: caller.Subject,
				Action: "approval.decision", ResourceID: ID("P", row.ID), Outcome: "denied_self_approval",
				Detail: "requester cannot decide own approval request", ProjectAlias: row.ProjectAlias,
				OperationID: row.SubmissionKey, RequestID: requestID,
			})
			return scheduler.Denied()
		}
		// Idempotent replay check.
		if row.DecisionKey != nil && *row.DecisionKey == idempotencyKey {
			sameNote := (row.DecisionNote == nil && note == "") || (row.DecisionNote != nil && *row.DecisionNote == note)
			if row.State == targetState || (row.State == "CONSUMED" && targetState == "APPROVED") {
				if !sameNote {
					return scheduler.Conflict()
				}
				replayed := true
				out = row.view(&replayed)
				return nil
			}
			return scheduler.Conflict()
		}
		if row.State == "EXPIRED" || (row.State == "PENDING" && !now.Before(row.ExpiresAt)) {
			if row.State == "PENDING" {
				_, _ = tx.Exec(ctx, "UPDATE approvals SET state='EXPIRED' WHERE id=$1", row.ID)
			}
			recordAuditEvent(ctx, tx, now, AuditInput{
				ActorType: "caller", Owner: caller.Owner, Subject: caller.Subject,
				Action: "approval.decision", ResourceID: ID("P", row.ID), Outcome: "expired",
				ProjectAlias: row.ProjectAlias, OperationID: row.SubmissionKey, RequestID: requestID,
			})
			return ErrExpired
		}
		if row.State != "PENDING" {
			return scheduler.Precondition()
		}
		if targetState == "APPROVED" {
			var snapExpires time.Time
			if err := tx.QueryRow(ctx, "SELECT expires_at FROM snapshots WHERE id=$1", row.SnapshotID).Scan(&snapExpires); err != nil {
				return ErrExpired
			}
			if !now.Before(snapExpires) {
				return ErrExpired
			}
		}
		var notePtr *string
		if note != "" {
			n := note
			notePtr = &n
		}
		updated, err := scanApproval(tx.QueryRow(ctx, `UPDATE approvals
			SET state=$1, decided_at=$2, decided_by=$3, decision_note=$4, decision_key=$5
			WHERE id=$6 RETURNING `+approvalFields,
			targetState, now, caller.Subject, notePtr, idempotencyKey, row.ID))
		if err != nil {
			return err
		}
		action := "approval.approve"
		if targetState == "DENIED" {
			action = "approval.deny"
		}
		recordAuditEvent(ctx, tx, now, AuditInput{
			ActorType: "caller", Owner: caller.Owner, Subject: caller.Subject,
			Action: action, ResourceID: ID("P", row.ID), Outcome: targetState,
			Detail: note, ProjectAlias: row.ProjectAlias, OperationID: row.SubmissionKey, RequestID: requestID,
			Metadata: map[string]any{
				"requester_subject": row.RequesterSubject,
				"snapshot_id":       ID("S", row.SnapshotID),
				"profile_revision":  row.ProfileRevision,
			},
		})
		replayed := false
		out = updated.view(&replayed)
		return nil
	})
	return out, err
}

func (s *Store) RevokeApproval(ctx context.Context, caller identity.Caller, approvalID int64, idempotencyKey, note, requestID string) (out ApprovalView, err error) {
	if !caller.CanDecideApprovals() {
		return out, scheduler.Denied()
	}
	if note != "" && !scheduler.ValidBoundedASCII(note, 256) {
		return out, scheduler.Invalid()
	}
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		row, qerr := scanApproval(tx.QueryRow(ctx, "SELECT "+approvalFields+" FROM approvals WHERE id=$1 AND owner=$2 FOR UPDATE", approvalID, caller.Owner))
		if qerr != nil {
			return rowError(qerr)
		}
		if row.RequesterSubject == caller.Subject {
			return scheduler.Denied()
		}
		if row.RevokeKey != nil && *row.RevokeKey == idempotencyKey {
			sameNote := (row.DecisionNote == nil && note == "") || (row.DecisionNote != nil && *row.DecisionNote == note)
			if row.State != "REVOKED" || !sameNote {
				return scheduler.Conflict()
			}
			replayed := true
			out = row.view(&replayed)
			return nil
		}
		if row.State != "PENDING" && row.State != "APPROVED" {
			return scheduler.Precondition()
		}
		var notePtr *string
		if note != "" {
			n := note
			notePtr = &n
		}
		updated, err := scanApproval(tx.QueryRow(ctx, `UPDATE approvals
			SET state='REVOKED', decided_at=$1, decided_by=$2, decision_note=COALESCE($3, decision_note), revoke_key=$4
			WHERE id=$5 RETURNING `+approvalFields,
			now, caller.Subject, notePtr, idempotencyKey, row.ID))
		if err != nil {
			return err
		}
		recordAuditEvent(ctx, tx, now, AuditInput{
			ActorType: "caller", Owner: caller.Owner, Subject: caller.Subject,
			Action: "approval.revoke", ResourceID: ID("P", row.ID), Outcome: "REVOKED",
			Detail: note, ProjectAlias: row.ProjectAlias, OperationID: row.SubmissionKey, RequestID: requestID,
			Metadata: map[string]any{"requester_subject": row.RequesterSubject},
		})
		replayed := false
		out = updated.view(&replayed)
		return nil
	})
	return out, err
}

func reconcileApprovals(ctx context.Context, tx pgx.Tx, now time.Time) error {
	_, err := tx.Exec(ctx, "UPDATE approvals SET state='EXPIRED' WHERE state IN ('PENDING','APPROVED') AND expires_at <= $1", now)
	return err
}
