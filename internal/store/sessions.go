package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strings"
	"time"
	"unicode"

	"github.com/CinarAksoy/Compute-Fabric/internal/identity"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	MaxSessionStateBytes        = 16384
	DefaultSessionTTL           = 24 * time.Hour
	MinSessionTTL               = 60 * time.Second
	MaxSessionTTL               = 7 * 24 * time.Hour
	MaxActiveSessionsPerSubject = 20
)

var (
	// ErrSessionLimit rejects a new session while the subject already holds
	// MaxActiveSessionsPerSubject ACTIVE or IDLE sessions.
	ErrSessionLimit = status.Error(codes.FailedPrecondition, "Active agent session limit reached")
	// ErrSessionInactive rejects attaching work to a CLOSED or EXPIRED session.
	ErrSessionInactive = status.Error(codes.FailedPrecondition, "Agent session is closed or expired")
)

type AgentSessionView struct {
	SessionID    string          `json:"session_id"`
	Owner        string          `json:"owner"`
	Subject      string          `json:"subject"`
	ProjectAlias string          `json:"project_alias,omitempty"`
	State        string          `json:"state"`
	StateJSON    json.RawMessage `json:"state_json"`
	Version      int             `json:"version"`
	CloseReason  string          `json:"close_reason,omitempty"`
	TraceID      string          `json:"trace_id,omitempty"`
	CreatedAt    time.Time       `json:"created_at"`
	UpdatedAt    time.Time       `json:"updated_at"`
	ExpiresAt    time.Time       `json:"expires_at"`
	ClosedAt     *time.Time      `json:"closed_at,omitempty"`
	Replayed     *bool           `json:"replayed,omitempty"`
}

type SessionJobSummary struct {
	JobID                 string         `json:"job_id"`
	CommandID             string         `json:"command_id"`
	State                 string         `json:"state"`
	PauseReason           string         `json:"pause_reason,omitempty"`
	TraceID               string         `json:"trace_id,omitempty"`
	ExecutionAttemptsUsed int            `json:"execution_attempts_used"`
	CurrentCheckpoint     map[string]any `json:"current_checkpoint,omitempty"`
	CreatedAt             time.Time      `json:"created_at"`
	UpdatedAt             time.Time      `json:"updated_at"`
}

type UsageSummary struct {
	CallerReported   bool    `json:"caller_reported"`
	RecordsCount     int     `json:"records_count"`
	InputTokens      int64   `json:"input_tokens"`
	OutputTokens     int64   `json:"output_tokens"`
	EstimatedCostUSD float64 `json:"estimated_cost_usd"`
}

type UsageRecord struct {
	ID               int64     `json:"id"`
	SessionID        string    `json:"session_id"`
	JobID            string    `json:"job_id,omitempty"`
	TraceID          string    `json:"trace_id,omitempty"`
	Model            string    `json:"model"`
	InputTokens      int64     `json:"input_tokens"`
	OutputTokens     int64     `json:"output_tokens"`
	EstimatedCostUSD float64   `json:"estimated_cost_usd"`
	CallerReported   bool      `json:"caller_reported"`
	RecordedAt       time.Time `json:"recorded_at"`
}

type SessionArtifactView struct {
	ArtifactID string    `json:"artifact_id"`
	JobID      string    `json:"job_id"`
	AttemptID  string    `json:"attempt_id"`
	Name       string    `json:"name"`
	MediaType  string    `json:"media_type"`
	Size       int64     `json:"size"`
	SHA256     string    `json:"sha256"`
	CreatedAt  time.Time `json:"created_at"`
	ExpiresAt  time.Time `json:"expires_at"`
	Expired    bool      `json:"expired"`
}

type AgentSessionDetail struct {
	SessionID    string                `json:"session_id"`
	Owner        string                `json:"owner"`
	Subject      string                `json:"subject"`
	ProjectAlias string                `json:"project_alias,omitempty"`
	State        string                `json:"state"`
	StateJSON    json.RawMessage       `json:"state_json"`
	Version      int                   `json:"version"`
	CloseReason  string                `json:"close_reason,omitempty"`
	TraceID      string                `json:"trace_id,omitempty"`
	CreatedAt    time.Time             `json:"created_at"`
	UpdatedAt    time.Time             `json:"updated_at"`
	ExpiresAt    time.Time             `json:"expires_at"`
	ClosedAt     *time.Time            `json:"closed_at,omitempty"`
	Jobs         []SessionJobSummary   `json:"jobs"`
	Approvals    []ApprovalView        `json:"approvals"`
	Artifacts    []SessionArtifactView `json:"artifacts"`
	UsageSummary UsageSummary          `json:"usage_summary"`
}

type CreateSessionInput struct {
	ProjectAlias     string
	StateJSON        map[string]any
	ExpiresInSeconds uint32
	RequestID        string
	TraceID          string
}

type UpdateSessionInput struct {
	ExpectedVersion  int
	State            string
	StateJSON        map[string]any
	HasStateJSON     bool
	ExtendTTLSeconds uint32
	RequestID        string
	TraceID          string
}

type RecordUsageInput struct {
	JobID            string
	Model            string
	InputTokens      int64
	OutputTokens     int64
	EstimatedCostUSD float64
	RequestID        string
	TraceID          string
}

type sessionRow struct {
	ID             int64
	Owner          string
	Subject        string
	IdempotencyKey string
	ProjectAlias   *string
	State          string
	StateJSON      []byte
	Version        int
	CloseReason    *string
	TraceID        *string
	CreatedAt      time.Time
	UpdatedAt      time.Time
	ExpiresAt      time.Time
	ClosedAt       *time.Time
}

const sessionFields = "id,owner,subject,idempotency_key,project_alias,state,state_json,version,close_reason,trace_id,created_at,updated_at,expires_at,closed_at"

func scanSession(row pgx.Row) (sessionRow, error) {
	var s sessionRow
	err := row.Scan(
		&s.ID, &s.Owner, &s.Subject, &s.IdempotencyKey, &s.ProjectAlias,
		&s.State, &s.StateJSON, &s.Version, &s.CloseReason, &s.TraceID,
		&s.CreatedAt, &s.UpdatedAt, &s.ExpiresAt, &s.ClosedAt,
	)
	return s, err
}

func (s sessionRow) view(replayed *bool) AgentSessionView {
	stateRaw := s.StateJSON
	if len(stateRaw) == 0 {
		stateRaw = []byte("{}")
	}
	v := AgentSessionView{
		SessionID: ID("AS", s.ID),
		Owner:     s.Owner,
		Subject:   s.Subject,
		State:     s.State,
		StateJSON: json.RawMessage(stateRaw),
		Version:   s.Version,
		CreatedAt: s.CreatedAt.UTC(),
		UpdatedAt: s.UpdatedAt.UTC(),
		ExpiresAt: s.ExpiresAt.UTC(),
		Replayed:  replayed,
	}
	if s.ProjectAlias != nil {
		v.ProjectAlias = *s.ProjectAlias
	}
	if s.CloseReason != nil {
		v.CloseReason = *s.CloseReason
	}
	if s.TraceID != nil {
		v.TraceID = *s.TraceID
	}
	if s.ClosedAt != nil {
		t := s.ClosedAt.UTC()
		v.ClosedAt = &t
	}
	return v
}

// Key segments that mark a field as credential-bearing. Whole-segment matching
// keeps harmless usage keys such as input_tokens or max_tokens.
var secretKeySegments = map[string]bool{
	"token": true, "secret": true, "secrets": true, "password": true, "passwd": true, "passphrase": true,
	"apikey": true, "privatekey": true, "authorization": true, "cookie": true, "cookies": true,
	"credential": true, "credentials": true, "bearer": true,
}

var secretKeyPairs = [][2]string{{"api", "key"}, {"private", "key"}, {"access", "key"}, {"secret", "key"}, {"client", "secret"}}

// A "token" segment followed by one of these is a quantity, not a credential.
var tokenQuantitySegments = map[string]bool{"count": true, "counts": true, "usage": true, "limit": true, "budget": true, "total": true}

// Well-known credential shapes. Patterns are anchored on word boundaries and
// minimum lengths so ordinary text such as "task-1" or "disk-usage" passes.
var secretValuePattern = regexp.MustCompile(`-----BEGIN |(?i:\bbearer\s+[A-Za-z0-9._~+/=-]{8,})|\bgh[pousr]_[A-Za-z0-9]{20,}|\bgithub_pat_[A-Za-z0-9_]{20,}|\bsk-[A-Za-z0-9_-]{16,}|\b(?:AKIA|ASIA)[0-9A-Z]{16}\b|\bxox[abprs]-[A-Za-z0-9-]{10,}`)

func keySegments(k string) []string {
	var segs []string
	var cur []rune
	var prev rune
	flush := func() {
		if len(cur) > 0 {
			segs = append(segs, strings.ToLower(string(cur)))
			cur = cur[:0]
		}
	}
	for _, r := range k {
		switch {
		case unicode.IsLetter(r) || unicode.IsDigit(r):
			if unicode.IsUpper(r) && unicode.IsLower(prev) {
				flush()
			}
			cur = append(cur, r)
		default:
			flush()
		}
		prev = r
	}
	flush()
	return segs
}

func secretKey(k string) bool {
	segs := keySegments(k)
	for i, seg := range segs {
		if seg == "token" && i+1 < len(segs) && tokenQuantitySegments[segs[i+1]] {
			continue
		}
		if secretKeySegments[seg] {
			return true
		}
		if i+1 < len(segs) {
			for _, p := range secretKeyPairs {
				if seg == p[0] && segs[i+1] == p[1] {
					return true
				}
			}
		}
	}
	return false
}

// ContainsSecretLikeValue reports whether s contains a recognizable credential.
func ContainsSecretLikeValue(s string) bool { return secretValuePattern.MatchString(s) }

func hasSecretBearingContent(v any, depth int) bool {
	if depth > 12 {
		return true
	}
	switch x := v.(type) {
	case map[string]any:
		for k, val := range x {
			if secretKey(k) || ContainsSecretLikeValue(k) {
				return true
			}
			if hasSecretBearingContent(val, depth+1) {
				return true
			}
		}
	case []any:
		for _, elem := range x {
			if hasSecretBearingContent(elem, depth+1) {
				return true
			}
		}
	case string:
		return ContainsSecretLikeValue(x)
	}
	return false
}

// ValidateSessionStateJSON serializes and validates a bounded, non-secret JSON object.
func ValidateSessionStateJSON(state map[string]any) ([]byte, error) {
	if state == nil {
		return []byte("{}"), nil
	}
	if hasSecretBearingContent(state, 0) {
		return nil, scheduler.Invalid()
	}
	raw, err := json.Marshal(state)
	if err != nil || len(raw) > MaxSessionStateBytes {
		return nil, scheduler.Invalid()
	}
	return raw, nil
}

func canonicalizeJSONBytes(b []byte) ([]byte, error) {
	if len(b) == 0 {
		return []byte("{}"), nil
	}
	var v any
	if err := json.Unmarshal(b, &v); err != nil {
		return nil, err
	}
	return json.Marshal(v)
}

func (s *Store) CreateAgentSession(ctx context.Context, caller identity.Caller, idempotencyKey string, in CreateSessionInput) (out AgentSessionView, err error) {
	if idempotencyKey == "" {
		return out, scheduler.Invalid()
	}
	if in.ProjectAlias != "" {
		if !scheduler.ValidProjectAlias(in.ProjectAlias) {
			return out, scheduler.Invalid()
		}
		if !caller.AllowsProject(in.ProjectAlias) {
			s.RecordAudit(ctx, AuditInput{
				ActorType: "caller", Owner: caller.Owner, Subject: caller.Subject,
				Action: "session.create", ResourceID: idempotencyKey, Outcome: "denied_project",
				Detail: "project alias outside delegation grant", ProjectAlias: in.ProjectAlias,
				OperationID: idempotencyKey, RequestID: in.RequestID, TraceID: in.TraceID,
			})
			return out, scheduler.Denied()
		}
	}
	if in.TraceID != "" && !scheduler.ValidTraceID(in.TraceID) {
		return out, scheduler.Invalid()
	}
	stateRaw, err := ValidateSessionStateJSON(in.StateJSON)
	if err != nil {
		return out, err
	}
	ttl := DefaultSessionTTL
	if in.ExpiresInSeconds > 0 {
		ttl = time.Duration(in.ExpiresInSeconds) * time.Second
		if ttl < MinSessionTTL || ttl > MaxSessionTTL {
			return out, scheduler.Invalid()
		}
	}

	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		existing, qerr := scanSession(tx.QueryRow(ctx, "SELECT "+sessionFields+" FROM agent_sessions WHERE owner=$1 AND subject=$2 AND idempotency_key=$3", caller.Owner, caller.Subject, idempotencyKey))
		if qerr == nil {
			existingPA := ""
			if existing.ProjectAlias != nil {
				existingPA = *existing.ProjectAlias
			}
			c1, _ := canonicalizeJSONBytes(existing.StateJSON)
			c2, _ := canonicalizeJSONBytes(stateRaw)
			if existingPA != in.ProjectAlias || (existing.Version == 1 && !bytes.Equal(c1, c2)) {
				return scheduler.Conflict()
			}
			replayed := true
			out = existing.view(&replayed)
			return nil
		}
		if !errors.Is(qerr, pgx.ErrNoRows) {
			return qerr
		}
		var active int
		if err := tx.QueryRow(ctx, "SELECT COUNT(*) FROM agent_sessions WHERE owner=$1 AND subject=$2 AND state IN ('ACTIVE','IDLE')", caller.Owner, caller.Subject).Scan(&active); err != nil {
			return err
		}
		if active >= MaxActiveSessionsPerSubject {
			recordAuditEvent(ctx, tx, now, AuditInput{
				ActorType: "caller", Owner: caller.Owner, Subject: caller.Subject,
				Action: "session.create", ResourceID: idempotencyKey, Outcome: "denied_session_limit",
				Detail: "active session limit reached", ProjectAlias: in.ProjectAlias,
				OperationID: idempotencyKey, RequestID: in.RequestID, TraceID: in.TraceID,
			})
			return ErrSessionLimit
		}

		var paPtr, tracePtr *string
		if in.ProjectAlias != "" {
			p := in.ProjectAlias
			paPtr = &p
		}
		if in.TraceID != "" {
			t := in.TraceID
			tracePtr = &t
		}
		expiresAt := now.Add(ttl)
		row, err := scanSession(tx.QueryRow(ctx, `INSERT INTO agent_sessions(
			owner,subject,idempotency_key,project_alias,state,state_json,version,trace_id,created_at,updated_at,expires_at
		) VALUES($1,$2,$3,$4,'ACTIVE',$5::jsonb,1,$6,$7,$7,$8) RETURNING `+sessionFields,
			caller.Owner, caller.Subject, idempotencyKey, paPtr, string(stateRaw), tracePtr, now, expiresAt))
		if err != nil {
			return err
		}
		sid := row.ID
		recordAuditEvent(ctx, tx, now, AuditInput{
			ActorType: "caller", Owner: caller.Owner, Subject: caller.Subject,
			Action: "session.create", ResourceID: ID("AS", row.ID), Outcome: "ACTIVE",
			ProjectAlias: in.ProjectAlias, OperationID: idempotencyKey, RequestID: in.RequestID,
			SessionID: &sid, TraceID: in.TraceID,
		})
		replayed := false
		out = row.view(&replayed)
		return nil
	})
	return out, err
}

// ListAgentSessions lists the caller's own sessions by default. Callers that
// may inspect any session pass subjectFilter "all" for the whole owner
// namespace or a specific subject.
func (s *Store) ListAgentSessions(ctx context.Context, caller identity.Caller, subjectFilter, stateFilter string, limit int) (out []AgentSessionView, err error) {
	if limit <= 0 {
		limit = 25
	}
	if limit > 100 {
		limit = 100
	}
	if stateFilter != "" {
		switch stateFilter {
		case "ACTIVE", "IDLE", "CLOSED", "EXPIRED":
		default:
			return nil, scheduler.Invalid()
		}
	}
	out = []AgentSessionView{}
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		query := "SELECT " + sessionFields + " FROM agent_sessions WHERE owner=$1"
		args := []any{caller.Owner}
		idx := 2
		if caller.CanInspectAnySession() && subjectFilter != "" {
			if subjectFilter != "all" {
				query += fmt.Sprintf(" AND subject=$%d", idx)
				args = append(args, subjectFilter)
				idx++
			}
		} else {
			if subjectFilter != "" && subjectFilter != "all" && subjectFilter != caller.Subject {
				// Non-admin callers cannot list foreign subjects.
				return nil
			}
			query += fmt.Sprintf(" AND subject=$%d", idx)
			args = append(args, caller.Subject)
			idx++
		}
		if stateFilter != "" {
			query += fmt.Sprintf(" AND state=$%d", idx)
			args = append(args, stateFilter)
			idx++
		}
		query += fmt.Sprintf(" ORDER BY updated_at DESC, id DESC LIMIT $%d", idx)
		args = append(args, limit)
		rows, err := tx.Query(ctx, query, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			r, err := scanSession(rows)
			if err != nil {
				return err
			}
			out = append(out, r.view(nil))
		}
		return rows.Err()
	})
	return out, err
}

func (s *Store) GetAgentSession(ctx context.Context, caller identity.Caller, sessionID int64) (out AgentSessionDetail, err error) {
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		var row sessionRow
		var qerr error
		if caller.CanInspectAnySession() {
			row, qerr = scanSession(tx.QueryRow(ctx, "SELECT "+sessionFields+" FROM agent_sessions WHERE id=$1 AND owner=$2", sessionID, caller.Owner))
		} else {
			row, qerr = scanSession(tx.QueryRow(ctx, "SELECT "+sessionFields+" FROM agent_sessions WHERE id=$1 AND owner=$2 AND subject=$3", sessionID, caller.Owner, caller.Subject))
		}
		if qerr != nil {
			return rowError(qerr)
		}
		base := row.view(nil)
		out = AgentSessionDetail{
			SessionID:    base.SessionID,
			Owner:        base.Owner,
			Subject:      base.Subject,
			ProjectAlias: base.ProjectAlias,
			State:        base.State,
			StateJSON:    base.StateJSON,
			Version:      base.Version,
			CloseReason:  base.CloseReason,
			TraceID:      base.TraceID,
			CreatedAt:    base.CreatedAt,
			UpdatedAt:    base.UpdatedAt,
			ExpiresAt:    base.ExpiresAt,
			ClosedAt:     base.ClosedAt,
			Jobs:         []SessionJobSummary{},
			Approvals:    []ApprovalView{},
			Artifacts:    []SessionArtifactView{},
			UsageSummary: UsageSummary{CallerReported: true},
		}

		// Linked jobs.
		jRows, err := tx.Query(ctx, `SELECT id, spec, state, pause_reason, trace_id, used, current_checkpoint, created_at, updated_at
			FROM jobs WHERE session_id=$1 ORDER BY id DESC LIMIT 50`, row.ID)
		if err != nil {
			return err
		}
		type jobRec struct {
			id      int64
			spec    []byte
			state   string
			pauseR  *string
			traceID *string
			used    int
			cpID    *int64
			created time.Time
			updated time.Time
		}
		var jList []jobRec
		for jRows.Next() {
			var jr jobRec
			if err := jRows.Scan(&jr.id, &jr.spec, &jr.state, &jr.pauseR, &jr.traceID, &jr.used, &jr.cpID, &jr.created, &jr.updated); err != nil {
				jRows.Close()
				return err
			}
			jList = append(jList, jr)
		}
		jRows.Close()
		if err := jRows.Err(); err != nil {
			return err
		}
		for _, jr := range jList {
			spec, _ := scheduler.ParseSpec(jr.spec)
			item := SessionJobSummary{
				JobID:                 ID("J", jr.id),
				CommandID:             spec.Command,
				State:                 jr.state,
				ExecutionAttemptsUsed: jr.used,
				CreatedAt:             jr.created.UTC(),
				UpdatedAt:             jr.updated.UTC(),
			}
			if jr.pauseR != nil {
				item.PauseReason = *jr.pauseR
			}
			if jr.traceID != nil {
				item.TraceID = *jr.traceID
			}
			if jr.cpID != nil {
				if cp, cerr := loadCheckpoint(ctx, tx, *jr.cpID); cerr == nil {
					item.CurrentCheckpoint = cp.JSON()
				}
			}
			out.Jobs = append(out.Jobs, item)
		}

		// Linked approvals.
		aRows, err := tx.Query(ctx, "SELECT "+approvalFields+" FROM approvals WHERE session_id=$1 ORDER BY id DESC LIMIT 50", row.ID)
		if err != nil {
			return err
		}
		for aRows.Next() {
			ar, err := scanApproval(aRows)
			if err != nil {
				aRows.Close()
				return err
			}
			out.Approvals = append(out.Approvals, ar.view(nil))
		}
		aRows.Close()
		if err := aRows.Err(); err != nil {
			return err
		}

		// Linked committed artifacts from jobs in this session.
		artRows, err := tx.Query(ctx, `SELECT a.id, a.job, a.attempt, a.name, a.media_type, a.size, a.sha256, a.created_at, a.expires_at
			FROM artifacts a JOIN jobs j ON j.id = a.job
			WHERE j.session_id=$1 AND a.committed=true ORDER BY a.id DESC LIMIT 50`, row.ID)
		if err != nil {
			return err
		}
		for artRows.Next() {
			var aid, jid, attID, size int64
			var name, mediaType, sha string
			var createdAt time.Time
			var expiresAt *time.Time
			if err := artRows.Scan(&aid, &jid, &attID, &name, &mediaType, &size, &sha, &createdAt, &expiresAt); err != nil {
				artRows.Close()
				return err
			}
			exp := createdAt.Add(s.storage.ArtifactTTL)
			if expiresAt != nil {
				exp = *expiresAt
			}
			out.Artifacts = append(out.Artifacts, SessionArtifactView{
				ArtifactID: ID("R", aid),
				JobID:      ID("J", jid),
				AttemptID:  ID("A", attID),
				Name:       name,
				MediaType:  mediaType,
				Size:       size,
				SHA256:     sha,
				CreatedAt:  createdAt.UTC(),
				ExpiresAt:  exp.UTC(),
				Expired:    !now.Before(exp),
			})
		}
		artRows.Close()
		if err := artRows.Err(); err != nil {
			return err
		}

		// Usage summary.
		err = tx.QueryRow(ctx, `SELECT COUNT(*), COALESCE(SUM(input_tokens),0), COALESCE(SUM(output_tokens),0), COALESCE(SUM(estimated_cost_usd),0)
			FROM agent_session_usage WHERE session_id=$1`, row.ID).
			Scan(&out.UsageSummary.RecordsCount, &out.UsageSummary.InputTokens, &out.UsageSummary.OutputTokens, &out.UsageSummary.EstimatedCostUSD)
		return err
	})
	return out, err
}

func (s *Store) UpdateAgentSession(ctx context.Context, caller identity.Caller, sessionID int64, in UpdateSessionInput) (out AgentSessionView, err error) {
	if in.ExpectedVersion < 1 {
		return out, scheduler.Invalid()
	}
	if in.State != "" && in.State != "ACTIVE" && in.State != "IDLE" {
		return out, scheduler.Invalid()
	}
	if in.TraceID != "" && !scheduler.ValidTraceID(in.TraceID) {
		return out, scheduler.Invalid()
	}
	var stateRaw []byte
	if in.HasStateJSON {
		stateRaw, err = ValidateSessionStateJSON(in.StateJSON)
		if err != nil {
			return out, err
		}
	}
	var extendTTL time.Duration
	if in.ExtendTTLSeconds > 0 {
		extendTTL = time.Duration(in.ExtendTTLSeconds) * time.Second
		if extendTTL < MinSessionTTL || extendTTL > MaxSessionTTL {
			return out, scheduler.Invalid()
		}
	}

	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		row, qerr := scanSession(tx.QueryRow(ctx, "SELECT "+sessionFields+" FROM agent_sessions WHERE id=$1 AND owner=$2 AND subject=$3 FOR UPDATE", sessionID, caller.Owner, caller.Subject))
		if qerr != nil {
			return rowError(qerr)
		}
		if row.State == "CLOSED" || row.State == "EXPIRED" || !now.Before(row.ExpiresAt) {
			if row.State != "CLOSED" && row.State != "EXPIRED" {
				if _, err := tx.Exec(ctx, "UPDATE agent_sessions SET state='EXPIRED', updated_at=$1 WHERE id=$2", now, row.ID); err != nil {
					return err
				}
			}
			return scheduler.Precondition()
		}
		if row.Version != in.ExpectedVersion {
			return scheduler.Precondition()
		}
		nextState := row.State
		if in.State != "" {
			nextState = in.State
		}
		nextJSON := row.StateJSON
		if in.HasStateJSON {
			nextJSON = stateRaw
		}
		nextExpires := row.ExpiresAt
		if extendTTL > 0 {
			nextExpires = now.Add(extendTTL)
		}
		updated, err := scanSession(tx.QueryRow(ctx, `UPDATE agent_sessions
			SET state=$1, state_json=$2::jsonb, version=version+1, updated_at=$3, expires_at=$4
			WHERE id=$5 RETURNING `+sessionFields,
			nextState, string(nextJSON), now, nextExpires, row.ID))
		if err != nil {
			return err
		}
		pa := ""
		if updated.ProjectAlias != nil {
			pa = *updated.ProjectAlias
		}
		sid := updated.ID
		recordAuditEvent(ctx, tx, now, AuditInput{
			ActorType: "caller", Owner: caller.Owner, Subject: caller.Subject,
			Action: "session.update", ResourceID: ID("AS", updated.ID), Outcome: updated.State,
			ProjectAlias: pa, RequestID: in.RequestID, SessionID: &sid, TraceID: in.TraceID,
			Metadata: map[string]any{"version": updated.Version},
		})
		out = updated.view(nil)
		return nil
	})
	return out, err
}

func (s *Store) CloseAgentSession(ctx context.Context, caller identity.Caller, sessionID int64, reason, requestID, traceID string) (out AgentSessionView, err error) {
	if reason != "" && (!scheduler.ValidBoundedASCII(reason, 256) || ContainsSecretLikeValue(reason)) {
		return out, scheduler.Invalid()
	}
	if traceID != "" && !scheduler.ValidTraceID(traceID) {
		return out, scheduler.Invalid()
	}
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		var row sessionRow
		var qerr error
		if caller.CanAdminSessions() {
			row, qerr = scanSession(tx.QueryRow(ctx, "SELECT "+sessionFields+" FROM agent_sessions WHERE id=$1 AND owner=$2 FOR UPDATE", sessionID, caller.Owner))
		} else {
			row, qerr = scanSession(tx.QueryRow(ctx, "SELECT "+sessionFields+" FROM agent_sessions WHERE id=$1 AND owner=$2 AND subject=$3 FOR UPDATE", sessionID, caller.Owner, caller.Subject))
		}
		if qerr != nil {
			return rowError(qerr)
		}
		if row.State == "CLOSED" {
			out = row.view(nil)
			return nil
		}
		var reasonPtr *string
		if reason != "" {
			r := reason
			reasonPtr = &r
		}
		updated, err := scanSession(tx.QueryRow(ctx, `UPDATE agent_sessions
			SET state='CLOSED', close_reason=COALESCE($1, close_reason), version=version+1, updated_at=$2, closed_at=$2
			WHERE id=$3 RETURNING `+sessionFields, reasonPtr, now, row.ID))
		if err != nil {
			return err
		}
		pa := ""
		if updated.ProjectAlias != nil {
			pa = *updated.ProjectAlias
		}
		sid := updated.ID
		recordAuditEvent(ctx, tx, now, AuditInput{
			ActorType: "caller", Owner: caller.Owner, Subject: caller.Subject,
			Action: "session.close", ResourceID: ID("AS", updated.ID), Outcome: "CLOSED",
			Detail: reason, ProjectAlias: pa, RequestID: requestID, SessionID: &sid, TraceID: traceID,
			Metadata: map[string]any{"session_subject": updated.Subject},
		})
		out = updated.view(nil)
		return nil
	})
	return out, err
}

func (s *Store) RecordSessionUsage(ctx context.Context, caller identity.Caller, sessionID int64, in RecordUsageInput) (out UsageRecord, err error) {
	if !scheduler.ValidBoundedASCII(in.Model, 64) || ContainsSecretLikeValue(in.Model) ||
		in.InputTokens < 0 || in.InputTokens > 100000000 ||
		in.OutputTokens < 0 || in.OutputTokens > 100000000 ||
		math.IsNaN(in.EstimatedCostUSD) || math.IsInf(in.EstimatedCostUSD, 0) ||
		in.EstimatedCostUSD < 0 || in.EstimatedCostUSD > 10000 {
		return out, scheduler.Invalid()
	}
	if in.TraceID != "" && !scheduler.ValidTraceID(in.TraceID) {
		return out, scheduler.Invalid()
	}
	var jobIDPtr *int64
	if in.JobID != "" {
		jid, jerr := scheduler.ParseID(in.JobID, 'J')
		if jerr != nil {
			return out, scheduler.Invalid()
		}
		jobIDPtr = &jid
	}

	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		row, qerr := scanSession(tx.QueryRow(ctx, "SELECT "+sessionFields+" FROM agent_sessions WHERE id=$1 AND owner=$2 AND subject=$3 FOR UPDATE", sessionID, caller.Owner, caller.Subject))
		if qerr != nil {
			return rowError(qerr)
		}
		if row.State != "ACTIVE" && row.State != "IDLE" {
			return scheduler.Precondition()
		}
		if jobIDPtr != nil {
			var exists bool
			if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM jobs WHERE id=$1 AND owner=$2 AND subject=$3)", *jobIDPtr, caller.Owner, caller.Subject).Scan(&exists); err != nil {
				return err
			}
			if !exists {
				return missing()
			}
		}
		var tracePtr *string
		if in.TraceID != "" {
			t := in.TraceID
			tracePtr = &t
		} else if row.TraceID != nil {
			t := *row.TraceID
			tracePtr = &t
		}
		var recID int64
		if err := tx.QueryRow(ctx, `INSERT INTO agent_session_usage(
			session_id,job_id,owner,subject,trace_id,model,input_tokens,output_tokens,estimated_cost_usd,caller_reported,recorded_at
		) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,true,$10) RETURNING id`,
			row.ID, jobIDPtr, caller.Owner, caller.Subject, tracePtr, in.Model, in.InputTokens, in.OutputTokens, in.EstimatedCostUSD, now).Scan(&recID); err != nil {
			return err
		}
		if jobIDPtr != nil {
			// Accumulate every caller-reported record for the job; model keeps the latest value.
			if _, err := tx.Exec(ctx, `UPDATE job_telemetry SET usage_json=jsonb_build_object(
				'caller_reported', true,
				'records_count', COALESCE((usage_json->>'records_count')::bigint, 0) + 1,
				'model', $1::text,
				'input_tokens', COALESCE((usage_json->>'input_tokens')::bigint, 0) + $2::bigint,
				'output_tokens', COALESCE((usage_json->>'output_tokens')::bigint, 0) + $3::bigint,
				'estimated_cost_usd', COALESCE((usage_json->>'estimated_cost_usd')::double precision, 0) + $4::double precision
			), updated_at=$5 WHERE job_id=$6`,
				in.Model, in.InputTokens, in.OutputTokens, in.EstimatedCostUSD, now, *jobIDPtr); err != nil {
				return err
			}
		}
		sid := row.ID
		traceStr := ""
		if tracePtr != nil {
			traceStr = *tracePtr
		}
		recordAuditEvent(ctx, tx, now, AuditInput{
			ActorType: "caller", Owner: caller.Owner, Subject: caller.Subject,
			Action: "session.usage", ResourceID: ID("AS", row.ID), Outcome: "RECORDED",
			Detail: in.Model, RequestID: in.RequestID, SessionID: &sid, TraceID: traceStr,
			Metadata: map[string]any{
				"caller_reported":    true,
				"input_tokens":       in.InputTokens,
				"output_tokens":      in.OutputTokens,
				"estimated_cost_usd": in.EstimatedCostUSD,
			},
		})
		out = UsageRecord{
			ID:               recID,
			SessionID:        ID("AS", row.ID),
			JobID:            in.JobID,
			TraceID:          traceStr,
			Model:            in.Model,
			InputTokens:      in.InputTokens,
			OutputTokens:     in.OutputTokens,
			EstimatedCostUSD: in.EstimatedCostUSD,
			CallerReported:   true,
			RecordedAt:       now,
		}
		return nil
	})
	return out, err
}

func validateActiveSession(ctx context.Context, tx pgx.Tx, now time.Time, owner, subject string, sessionID int64) (sessionRow, error) {
	row, err := scanSession(tx.QueryRow(ctx, "SELECT "+sessionFields+" FROM agent_sessions WHERE id=$1 AND owner=$2 AND subject=$3 FOR UPDATE", sessionID, owner, subject))
	if err != nil {
		return sessionRow{}, rowError(err)
	}
	if row.State != "ACTIVE" && row.State != "IDLE" {
		return sessionRow{}, ErrSessionInactive
	}
	if !now.Before(row.ExpiresAt) {
		if _, err := tx.Exec(ctx, "UPDATE agent_sessions SET state='EXPIRED', updated_at=$1 WHERE id=$2", now, row.ID); err != nil {
			return sessionRow{}, err
		}
		return sessionRow{}, ErrSessionInactive
	}
	return row, nil
}

func reconcileAgentSessions(ctx context.Context, tx pgx.Tx, now time.Time) error {
	_, err := tx.Exec(ctx, "UPDATE agent_sessions SET state='EXPIRED', updated_at=$1 WHERE state IN ('ACTIVE','IDLE') AND expires_at <= $1", now)
	return err
}

// Old CLOSED/EXPIRED sessions with nothing durable still pointing at them.
const purgeableSessionPredicate = `s.state IN ('CLOSED','EXPIRED') AND s.updated_at < $1
	AND NOT EXISTS (SELECT 1 FROM jobs j WHERE j.session_id = s.id)
	AND NOT EXISTS (SELECT 1 FROM approvals a WHERE a.session_id = s.id)
	AND NOT EXISTS (SELECT 1 FROM job_telemetry t WHERE t.session_id = s.id)
	AND NOT EXISTS (SELECT 1 FROM audit_events e WHERE e.session_id = s.id)
	AND NOT EXISTS (SELECT 1 FROM agent_session_usage u WHERE u.session_id = s.id AND (u.recorded_at >= $1 OR u.job_id IS NOT NULL))`

// cleanupAgentSessions bounds retained session data past the retention cutoff.
// Every old CLOSED/EXPIRED session loses its state_json. Sessions that jobs,
// approvals, telemetry, audit events, or recent/job-linked usage still
// reference are kept; the rest are deleted together with their old usage rows.
// Run it after the audit purge so expired audit references are already gone.
func cleanupAgentSessions(ctx context.Context, tx pgx.Tx, cutoff time.Time) (cleared, purged int, err error) {
	tag, err := tx.Exec(ctx, `UPDATE agent_sessions SET state_json='{}'::jsonb
		WHERE state IN ('CLOSED','EXPIRED') AND updated_at < $1 AND state_json <> '{}'::jsonb`, cutoff)
	if err != nil {
		return 0, 0, err
	}
	cleared = int(tag.RowsAffected())
	if _, err = tx.Exec(ctx, `DELETE FROM agent_session_usage u
		WHERE u.session_id IN (SELECT s.id FROM agent_sessions s WHERE `+purgeableSessionPredicate+`)`, cutoff); err != nil {
		return cleared, 0, err
	}
	tag, err = tx.Exec(ctx, `DELETE FROM agent_sessions s WHERE `+purgeableSessionPredicate, cutoff)
	if err != nil {
		return cleared, 0, err
	}
	return cleared, int(tag.RowsAffected()), nil
}
