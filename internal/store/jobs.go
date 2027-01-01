package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/identity"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"
)

type Job struct {
	ID                  int64
	Owner               string
	Subject             string
	State               string
	Spec                []byte
	Used                int
	Latest              *int64
	Fence               int64
	CurrentCheckpoint   *int64
	PauseReason         *string
	PauseRequested      bool
	PauseRequestedAtt   *int64
	PauseCount          int
	ZeroProgressPauses  int
	UnavailableReason   *string
	SnapshotID          *int64
	StagingFailures     int
	FailureDetail       *string
	CancelRequested     bool
	CancelRequestedAt   *time.Time
	CancelReason        *string
	CancellationOutcome *string
	ProjectAlias        *string
	ApprovalID          *int64
	SessionID           *int64
	TraceID             *string
	CreatedAt           time.Time
	UpdatedAt           time.Time
	CompletedAt         *time.Time
}

type Attempt struct {
	ID, Job, Device, Fence int64
	State                  string
	Expires                time.Time
	Renewal                uint32
	Decline                *int32
	Result                 []byte
	AckJob                 *string
	GPU                    *string
	ResumeCheckpoint       *int64
	CommittedCheckpoint    *int64
	PauseReason            *string
	CheckpointPayload      []byte
	DeclineDetail          *string
	ProfileRevision        *string
	ImageDigest            *string
	CreatedAt              time.Time
	StartedAt              *time.Time
	CompletedAt            *time.Time
	StagingMS              int64
	RuntimeMS              int64
	CheckpointMS           int64
	MigratedFromDevice     *int64
}

type Checkpoint struct {
	ID, Job, Attempt, Device int64
	Generation               uint32
	FormatVersion            uint32
	RuntimeVersion           uint32
	ProcessedRecords         uint64
	TotalRecords             uint64
	InputDigest              string
	ManifestDigest           string
	SegmentCount             uint32
	TotalBytes               uint64
	PauseReason              string
	CreatedAt                time.Time
	StorageMode              string
	Portable                 bool
	SourceOS                 string
	SourceArch               string
	ManifestJSON             []byte
	ExpiresAt                *time.Time
	DurableBlobCount         int32
	DurableBytes             int64
}

func (c Checkpoint) IsDurablePortable() bool {
	return c.StorageMode == "DURABLE_CONTROLLER" && c.Portable && c.DurableBlobCount > 0
}

func (c Checkpoint) Proto() *pb.CheckpointRef {
	ref := &pb.CheckpointRef{
		CheckpointId:     ID("C", c.ID),
		JobId:            ID("J", c.Job),
		SourceAttemptId:  ID("A", c.Attempt),
		DeviceId:         ID("W", c.Device),
		FormatVersion:    c.FormatVersion,
		RuntimeVersion:   c.RuntimeVersion,
		ProcessedRecords: c.ProcessedRecords,
		TotalRecords:     c.TotalRecords,
		InputDigest:      c.InputDigest,
		ManifestDigest:   c.ManifestDigest,
		Generation:       c.Generation,
	}
	if mode := scheduler.ParseCheckpointStorageMode(c.StorageMode); mode != pb.CheckpointStorageMode_CHECKPOINT_STORAGE_MODE_UNSPECIFIED {
		ref.StorageMode = &mode
	}
	if c.StorageMode == "DURABLE_CONTROLLER" {
		p := c.Portable
		ref.Portable = &p
		cnt := uint32(max(c.DurableBlobCount, 0))
		bytes := uint64(max(c.DurableBytes, 0))
		ref.DurableBlobCount = &cnt
		ref.DurableBytes = &bytes
	} else if c.Portable {
		p := c.Portable
		ref.Portable = &p
	}
	if c.SourceOS != "" {
		if v, ok := pb.OperatingSystem_value["OPERATING_SYSTEM_"+c.SourceOS]; ok && v != 0 {
			osVal := pb.OperatingSystem(v)
			ref.SourceOs = &osVal
		}
	}
	if c.SourceArch != "" {
		if v, ok := pb.Architecture_value["ARCHITECTURE_"+c.SourceArch]; ok && v != 0 {
			archVal := pb.Architecture(v)
			ref.SourceArch = &archVal
		}
	}
	return ref
}

func (c Checkpoint) JSON() map[string]any {
	out := map[string]any{
		"checkpoint_id":     ID("C", c.ID),
		"job_id":            ID("J", c.Job),
		"source_attempt_id": ID("A", c.Attempt),
		"device_id":         ID("W", c.Device),
		"format_version":    c.FormatVersion,
		"runtime_version":   c.RuntimeVersion,
		"processed_records": c.ProcessedRecords,
		"total_records":     c.TotalRecords,
		"input_digest":      c.InputDigest,
		"manifest_digest":   c.ManifestDigest,
		"generation":        c.Generation,
	}
	if c.StorageMode != "" {
		out["storage_mode"] = c.StorageMode
	}
	if c.StorageMode == "DURABLE_CONTROLLER" {
		out["portable"] = c.Portable
		out["durable_blob_count"] = c.DurableBlobCount
		out["durable_bytes"] = c.DurableBytes
	} else if c.Portable {
		out["portable"] = c.Portable
	}
	if c.SourceOS != "" {
		out["source_os"] = c.SourceOS
	}
	if c.SourceArch != "" {
		out["source_arch"] = c.SourceArch
	}
	return out
}

const jobFields = "id,owner,subject,state,spec,used,latest,fence,current_checkpoint,pause_reason,pause_requested,pause_requested_attempt,pause_count,zero_progress_pauses,unavailable_reason,snapshot_id,staging_failures,failure_detail,cancel_requested,cancel_requested_at,cancel_reason,cancellation_outcome,project_alias,approval_id,session_id,trace_id,created_at,updated_at,completed_at"
const attemptFields = "id,job,device,fence,state,expires,renewal,decline,result,ack_job,selected_gpu_id,resume_checkpoint,committed_checkpoint,pause_reason,checkpoint_payload,decline_detail,profile_revision,image_digest,created_at,started_at,completed_at,staging_ms,runtime_ms,checkpoint_ms,migrated_from_device"
const checkpointFields = "id,job,attempt,device,generation,format_version,runtime_version,processed_records,total_records,input_digest,manifest_digest,segment_count,total_bytes,pause_reason,created_at,storage_mode,portable,COALESCE(source_os,''),COALESCE(source_arch,''),manifest_json,expires_at,(SELECT COUNT(*)::integer FROM checkpoint_blobs cb WHERE cb.checkpoint_id = checkpoints.id),COALESCE((SELECT SUM(cb.size)::bigint FROM checkpoint_blobs cb WHERE cb.checkpoint_id = checkpoints.id), 0)"

func scanJob(row pgx.Row) (Job, error) {
	var j Job
	err := row.Scan(&j.ID, &j.Owner, &j.Subject, &j.State, &j.Spec, &j.Used, &j.Latest, &j.Fence, &j.CurrentCheckpoint, &j.PauseReason, &j.PauseRequested, &j.PauseRequestedAtt, &j.PauseCount, &j.ZeroProgressPauses, &j.UnavailableReason, &j.SnapshotID, &j.StagingFailures, &j.FailureDetail, &j.CancelRequested, &j.CancelRequestedAt, &j.CancelReason, &j.CancellationOutcome, &j.ProjectAlias, &j.ApprovalID, &j.SessionID, &j.TraceID, &j.CreatedAt, &j.UpdatedAt, &j.CompletedAt)
	return j, err
}

func scanAttempt(row pgx.Row) (Attempt, error) {
	var a Attempt
	err := row.Scan(&a.ID, &a.Job, &a.Device, &a.Fence, &a.State, &a.Expires, &a.Renewal, &a.Decline, &a.Result, &a.AckJob, &a.GPU, &a.ResumeCheckpoint, &a.CommittedCheckpoint, &a.PauseReason, &a.CheckpointPayload, &a.DeclineDetail, &a.ProfileRevision, &a.ImageDigest, &a.CreatedAt, &a.StartedAt, &a.CompletedAt, &a.StagingMS, &a.RuntimeMS, &a.CheckpointMS, &a.MigratedFromDevice)
	return a, err
}

func scanCheckpoint(row pgx.Row) (Checkpoint, error) {
	var c Checkpoint
	err := row.Scan(&c.ID, &c.Job, &c.Attempt, &c.Device, &c.Generation, &c.FormatVersion, &c.RuntimeVersion, &c.ProcessedRecords, &c.TotalRecords, &c.InputDigest, &c.ManifestDigest, &c.SegmentCount, &c.TotalBytes, &c.PauseReason, &c.CreatedAt, &c.StorageMode, &c.Portable, &c.SourceOS, &c.SourceArch, &c.ManifestJSON, &c.ExpiresAt, &c.DurableBlobCount, &c.DurableBytes)
	return c, err
}

func loadCheckpoint(ctx context.Context, tx pgx.Tx, id int64) (Checkpoint, error) {
	return scanCheckpoint(tx.QueryRow(ctx, "SELECT "+checkpointFields+" FROM checkpoints WHERE id=$1", id))
}

type SubmitOptions struct {
	ApprovalID *int64
	SessionID  *int64
	RequestID  string
	TraceID    string
}

func (s *Store) Submit(ctx context.Context, owner, subject, key string, canonical []byte) (id string, replay bool, err error) {
	caller := identity.Caller{
		Owner:   owner,
		Subject: subject,
		Type:    identity.CallerTypeStatic,
		Scopes:  []string{"jobs:submit", "jobs:exec", "profiles:run"},
	}
	return s.SubmitWithOptions(ctx, caller, key, canonical, SubmitOptions{})
}

func (s *Store) SubmitWithOptions(ctx context.Context, caller identity.Caller, key string, canonical []byte, opts SubmitOptions) (id string, replay bool, err error) {
	owner, subject := caller.Owner, caller.Subject
	fp := Digest(string(canonical))
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		var n int64
		var stored, fingerprint []byte
		err := tx.QueryRow(ctx, "SELECT id,spec,fingerprint FROM jobs WHERE owner=$1 AND subject=$2 AND submission_key=$3", owner, subject, key).Scan(&n, &stored, &fingerprint)
		if err == nil {
			if !bytes.Equal(stored, canonical) || !bytes.Equal(fingerprint, fp) {
				return scheduler.Conflict()
			}
			id, replay = ID("J", n), true
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		spec, err := scheduler.ParseSpec(canonical)
		if err != nil {
			return err
		}
		var snapID *int64
		var projectAlias *string
		if spec.Snapshot != nil {
			sid, err := scheduler.ParseID(spec.Snapshot.SnapshotID, 'S')
			if err != nil {
				return scheduler.Invalid()
			}
			var digest string
			var expiresAt time.Time
			err = tx.QueryRow(ctx, "SELECT manifest_digest, expires_at, project_alias FROM snapshots WHERE id=$1 AND owner=$2 AND subject=$3", sid, owner, subject).Scan(&digest, &expiresAt, &projectAlias)
			if errors.Is(err, pgx.ErrNoRows) {
				// Foreign or nonexistent snapshot returns 404 so other subjects cannot enumerate snapshots.
				return missing()
			}
			if err != nil {
				return err
			}
			if !now.Before(expiresAt) {
				return ErrExpired
			}
			if digest != spec.Snapshot.ManifestDigest {
				return scheduler.Invalid()
			}
			snapID = &sid
		}

		// Validate optional durable agent session binding (rejects foreign 404 or closed/expired 409).
		var sessionID *int64
		if opts.SessionID != nil {
			sessRow, serr := validateActiveSession(ctx, tx, now, owner, subject, *opts.SessionID)
			if serr != nil {
				return serr
			}
			sid := sessRow.ID
			sessionID = &sid
			if projectAlias == nil && sessRow.ProjectAlias != nil {
				paCopy := *sessRow.ProjectAlias
				projectAlias = &paCopy
			}
		}

		var tracePtr *string
		if opts.TraceID != "" && scheduler.ValidTraceID(opts.TraceID) {
			t := opts.TraceID
			tracePtr = &t
		}

		// Owner-only exec enforcement: delegated coding agents and static callers
		// without jobs:exec are unconditionally rejected before any other check.
		if spec.Command == scheduler.CommandExec && !caller.CanExecCommands() {
			pa := ""
			if projectAlias != nil {
				pa = *projectAlias
			}
			recordAuditEvent(ctx, tx, now, AuditInput{
				ActorType: "caller", Owner: owner, Subject: subject,
				Action: "job.submit", ResourceID: key, Outcome: "denied_owner_exec_only",
				Detail: "command exec requires non-delegated owner scope jobs:exec", ProjectAlias: pa,
				OperationID: key, RequestID: opts.RequestID, SessionID: sessionID, TraceID: opts.TraceID,
			})
			return scheduler.Denied()
		}

		// Delegated callers must stay within delegation ceilings and authorized workloads/projects.
		if caller.IsDelegated() {
			pa := ""
			if projectAlias != nil {
				pa = *projectAlias
			}
			if !caller.WithinDelegationLimits(spec.Requirements.CPU, spec.Requirements.Memory, spec.Timeout) {
				recordAuditEvent(ctx, tx, now, AuditInput{
					ActorType: "caller", Owner: owner, Subject: subject,
					Action: "job.submit", ResourceID: key, Outcome: "denied_ceiling",
					Detail: "requested limits exceed owner delegation ceiling", ProjectAlias: pa,
					OperationID: key, RequestID: opts.RequestID, SessionID: sessionID, TraceID: opts.TraceID,
				})
				return scheduler.Denied()
			}
			switch spec.Command {
			case scheduler.ProfileIDGoTest:
				if spec.ExecutionProfile == nil || spec.Snapshot == nil || projectAlias == nil || !caller.AllowsProject(*projectAlias) {
					recordAuditEvent(ctx, tx, now, AuditInput{
						ActorType: "caller", Owner: owner, Subject: subject,
						Action: "job.submit", ResourceID: key, Outcome: "denied_project",
						Detail: "delegated caller requires authorized project snapshot", ProjectAlias: pa,
						OperationID: key, RequestID: opts.RequestID, SessionID: sessionID, TraceID: opts.TraceID,
					})
					return scheduler.Denied()
				}
			case "batch", "gpu_demo":
				decision := caller.ProfilePolicy(spec.Command)
				if decision == identity.ProfileProhibited {
					recordAuditEvent(ctx, tx, now, AuditInput{
						ActorType: "caller", Owner: owner, Subject: subject,
						Action: "job.submit", ResourceID: key, Outcome: "denied_prohibited_profile",
						Detail: spec.Command, ProjectAlias: pa,
						OperationID: key, RequestID: opts.RequestID, SessionID: sessionID, TraceID: opts.TraceID,
					})
					return scheduler.Denied()
				}
				if decision == identity.ProfileRequestable {
					recordAuditEvent(ctx, tx, now, AuditInput{
						ActorType: "caller", Owner: owner, Subject: subject,
						Action: "job.submit", ResourceID: key, Outcome: "approval_required",
						Detail: spec.Command, ProjectAlias: pa,
						OperationID: key, RequestID: opts.RequestID, SessionID: sessionID, TraceID: opts.TraceID,
					})
					return &ApprovalRequiredError{
						Message: "Additional owner approval is required for workload " + spec.Command + ".",
					}
				}
			default:
				recordAuditEvent(ctx, tx, now, AuditInput{
					ActorType: "caller", Owner: owner, Subject: subject,
					Action: "job.submit", ResourceID: key, Outcome: "denied_command",
					Detail: "delegated caller cannot submit " + spec.Command, ProjectAlias: pa,
					OperationID: key, RequestID: opts.RequestID, SessionID: sessionID, TraceID: opts.TraceID,
				})
				return scheduler.Denied()
			}
		}

		var consumeApprovalID *int64
		if spec.ExecutionProfile != nil {
			policyDecision := caller.ProfilePolicy(spec.ExecutionProfile.ProfileID)
			pa := ""
			if projectAlias != nil {
				pa = *projectAlias
			}
			if opts.ApprovalID != nil {
				if policyDecision == identity.ProfileProhibited {
					recordAuditEvent(ctx, tx, now, AuditInput{
						ActorType: "caller", Owner: owner, Subject: subject,
						Action: "approval.consume", ResourceID: ID("P", *opts.ApprovalID), Outcome: "denied_prohibited_profile",
						Detail: "profile prohibited for caller", ProjectAlias: pa, OperationID: key, RequestID: opts.RequestID,
					})
					return scheduler.Denied()
				}
				app, qerr := scanApproval(tx.QueryRow(ctx, "SELECT "+approvalFields+" FROM approvals WHERE id=$1 AND owner=$2 AND requester_subject=$3 FOR UPDATE", *opts.ApprovalID, owner, subject))
				if qerr != nil {
					return rowError(qerr)
				}
				if app.State == "EXPIRED" || ((app.State == "PENDING" || app.State == "APPROVED") && !now.Before(app.ExpiresAt)) {
					if app.State == "PENDING" || app.State == "APPROVED" {
						if _, err := tx.Exec(ctx, "UPDATE approvals SET state='EXPIRED' WHERE id=$1", app.ID); err != nil {
							return err
						}
					}
					recordAuditEvent(ctx, tx, now, AuditInput{
						ActorType: "caller", Owner: owner, Subject: subject,
						Action: "approval.consume", ResourceID: ID("P", app.ID), Outcome: "expired",
						ProjectAlias: app.ProjectAlias, OperationID: key, RequestID: opts.RequestID,
					})
					return ErrExpired
				}
				if app.State == "CONSUMED" {
					recordAuditEvent(ctx, tx, now, AuditInput{
						ActorType: "caller", Owner: owner, Subject: subject,
						Action: "approval.consume", ResourceID: ID("P", app.ID), Outcome: "denied_already_consumed",
						ProjectAlias: app.ProjectAlias, OperationID: key, RequestID: opts.RequestID,
					})
					return scheduler.Precondition()
				}
				if app.State != "APPROVED" {
					recordAuditEvent(ctx, tx, now, AuditInput{
						ActorType: "caller", Owner: owner, Subject: subject,
						Action: "approval.consume", ResourceID: ID("P", app.ID), Outcome: "denied_state_" + app.State,
						ProjectAlias: app.ProjectAlias, OperationID: key, RequestID: opts.RequestID,
					})
					return scheduler.Denied()
				}
				// Verify exact cryptographic and semantic binding at use time.
				ep := spec.ExecutionProfile
				if app.Operation != "SUBMIT_GO_TEST" ||
					(projectAlias != nil && app.ProjectAlias != *projectAlias) ||
					(snapID == nil || app.SnapshotID != *snapID) ||
					app.ManifestDigest != spec.Snapshot.ManifestDigest ||
					app.ProfileID != ep.ProfileID || app.ProfileVersion != ep.Version ||
					app.ProfileRevision != ep.Revision || app.TargetOS != ep.TargetOS ||
					app.TargetArch != ep.TargetArch || app.CPUCores != spec.Requirements.CPU ||
					app.MemoryMiB != spec.Requirements.Memory || app.TimeoutSeconds != spec.Timeout ||
					app.SubmissionKey != key || !bytes.Equal(app.SpecFingerprint, fp) {
					recordAuditEvent(ctx, tx, now, AuditInput{
						ActorType: "caller", Owner: owner, Subject: subject,
						Action: "approval.consume", ResourceID: ID("P", app.ID), Outcome: "denied_binding_mismatch",
						Detail: "submission inputs do not match approved operation", ProjectAlias: app.ProjectAlias,
						OperationID: key, RequestID: opts.RequestID,
					})
					return scheduler.Denied()
				}
				if projectAlias == nil {
					p := app.ProjectAlias
					projectAlias = &p
				}
				aid := app.ID
				consumeApprovalID = &aid
			} else if policyDecision != identity.ProfilePreapproved {
				if caller.IsDelegated() && policyDecision == identity.ProfileProhibited {
					recordAuditEvent(ctx, tx, now, AuditInput{
						ActorType: "caller", Owner: owner, Subject: subject,
						Action: "job.submit", ResourceID: key, Outcome: "denied_prohibited_profile",
						Detail: spec.ExecutionProfile.ProfileID, ProjectAlias: pa,
						OperationID: key, RequestID: opts.RequestID,
					})
					return scheduler.Denied()
				}
				var desc *ApprovalDescriptor
				if policyDecision == identity.ProfileRequestable && pa != "" && spec.Snapshot != nil {
					ep := spec.ExecutionProfile
					desc = &ApprovalDescriptor{
						Requestable:     true,
						Operation:       "SUBMIT_GO_TEST",
						ProjectAlias:    pa,
						SnapshotID:      spec.Snapshot.SnapshotID,
						ManifestDigest:  spec.Snapshot.ManifestDigest,
						ProfileID:       ep.ProfileID,
						ProfileVersion:  ep.Version,
						ProfileRevision: ep.Revision,
						TargetOS:        ep.TargetOS,
						TargetArch:      ep.TargetArch,
						CPUCores:        spec.Requirements.CPU,
						MemoryMiB:       spec.Requirements.Memory,
						TimeoutSeconds:  spec.Timeout,
						SubmissionKey:   key,
					}
				}
				recordAuditEvent(ctx, tx, now, AuditInput{
					ActorType: "caller", Owner: owner, Subject: subject,
					Action: "job.submit", ResourceID: key, Outcome: "approval_required",
					Detail: spec.ExecutionProfile.ProfileID, ProjectAlias: pa,
					OperationID: key, RequestID: opts.RequestID,
				})
				return &ApprovalRequiredError{
					Message:    "Additional owner approval is required for execution profile " + spec.ExecutionProfile.ProfileID + ".",
					Descriptor: desc,
				}
			}
		} else if opts.ApprovalID != nil {
			return scheduler.Invalid()
		}

		err = tx.QueryRow(ctx, `INSERT INTO jobs(owner,subject,submission_key,spec,fingerprint,snapshot_id,project_alias,approval_id,session_id,trace_id,created_at,updated_at)
			VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$11) RETURNING id`,
			owner, subject, key, canonical, fp, snapID, projectAlias, consumeApprovalID, sessionID, tracePtr, now).Scan(&n)
		if err != nil {
			return err
		}
		id = ID("J", n)
		if err = initJobTelemetry(ctx, tx, now, n, owner, subject, sessionID, tracePtr, spec); err != nil {
			return err
		}
		if sessionID != nil {
			if _, err = tx.Exec(ctx, "UPDATE agent_sessions SET updated_at=$1 WHERE id=$2", now, *sessionID); err != nil {
				return err
			}
		}
		pa := ""
		if projectAlias != nil {
			pa = *projectAlias
		}
		if consumeApprovalID != nil {
			tag, err := tx.Exec(ctx, "UPDATE approvals SET state='CONSUMED', consumed_job_id=$1, consumed_at=$2 WHERE id=$3 AND state='APPROVED'", n, now, *consumeApprovalID)
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				return scheduler.Precondition()
			}
			recordAuditEvent(ctx, tx, now, AuditInput{
				ActorType: "caller", Owner: owner, Subject: subject,
				Action: "approval.consume", ResourceID: ID("P", *consumeApprovalID), Outcome: "CONSUMED",
				Detail: id, ProjectAlias: pa, OperationID: key, RequestID: opts.RequestID,
				SessionID: sessionID, TraceID: opts.TraceID,
				Metadata: map[string]any{"job_id": id},
			})
		}
		if snapID != nil {
			meta := map[string]any{"snapshot_id": spec.Snapshot.SnapshotID}
			if spec.ExecutionProfile != nil {
				meta["profile_id"] = spec.ExecutionProfile.ProfileID
				meta["profile_revision"] = spec.ExecutionProfile.Revision
			}
			if consumeApprovalID != nil {
				meta["approval_id"] = ID("P", *consumeApprovalID)
			}
			recordAuditEvent(ctx, tx, now, AuditInput{
				ActorType: "caller", Owner: owner, Subject: subject,
				Action: "job.submit_snapshot", ResourceID: id, Outcome: "ok",
				Detail: spec.Snapshot.SnapshotID, ProjectAlias: pa, OperationID: key, RequestID: opts.RequestID,
				SessionID: sessionID, TraceID: opts.TraceID,
				Metadata: meta,
			})
		} else {
			recordAuditEvent(ctx, tx, now, AuditInput{
				ActorType: "caller", Owner: owner, Subject: subject,
				Action: "job.submit", ResourceID: id, Outcome: "ok",
				Detail: spec.Command, ProjectAlias: pa, OperationID: key, RequestID: opts.RequestID,
				SessionID: sessionID, TraceID: opts.TraceID,
				Metadata: map[string]any{"command_id": spec.Command},
			})
		}
		return nil
	})
	return
}

func (s *Store) GetJob(ctx context.Context, owner, subject string, id int64) (out map[string]any, err error) {
	return s.GetJobForCaller(ctx, identity.Caller{
		Owner:   owner,
		Subject: subject,
		Type:    identity.CallerTypeStatic,
		Scopes:  []string{"jobs:read"},
	}, id)
}

type JobLatestAttemptSummary struct {
	AttemptID            string `json:"attempt_id"`
	WorkerID             string `json:"worker_id"`
	State                string `json:"state"`
	MigratedFromDeviceID string `json:"migrated_from_device_id,omitempty"`
}

type JobSummary struct {
	JobID                 string                   `json:"job_id"`
	Subject               string                   `json:"subject"`
	CommandID             string                   `json:"command_id"`
	State                 string                   `json:"state"`
	ProjectAlias          string                   `json:"project_alias,omitempty"`
	SessionID             string                   `json:"session_id,omitempty"`
	TraceID               string                   `json:"trace_id,omitempty"`
	PauseReason           string                   `json:"pause_reason,omitempty"`
	PausePending          bool                     `json:"pause_pending,omitempty"`
	CancelPending         bool                     `json:"cancel_pending,omitempty"`
	ExecutionAttemptsUsed int                      `json:"execution_attempts_used"`
	CurrentCheckpoint     map[string]any           `json:"current_checkpoint,omitempty"`
	LatestAttempt         *JobLatestAttemptSummary `json:"latest_attempt"`
	CreatedAt             time.Time                `json:"created_at"`
	UpdatedAt             time.Time                `json:"updated_at"`
	CompletedAt           *time.Time               `json:"completed_at,omitempty"`
}

type JobList struct {
	Jobs       []JobSummary `json:"jobs"`
	NextCursor string       `json:"next_cursor,omitempty"`
}

type ListJobsFilter struct {
	State     string
	CommandID string
	Subject   string
	Limit     int
	Cursor    int64
}

// ListJobs returns bounded job summaries ordered newest-first by numeric job
// ID without raw stdout/stderr blobs. Regular and delegated callers see only
// their own (owner, subject) jobs and receive 403 when asking for a foreign
// subject or subject=all.
func (s *Store) ListJobs(ctx context.Context, caller identity.Caller, filter ListJobsFilter) (out JobList, err error) {
	limit := filter.Limit
	if limit <= 0 {
		limit = 25
	}
	if limit > 100 {
		limit = 100
	}
	if filter.State != "" {
		switch filter.State {
		case "QUEUED", "LEASED", "RUNNING", "CHECKPOINTING", "PAUSED", "SUCCEEDED", "FAILED", "LOST", "CANCELLED":
		default:
			return out, scheduler.Invalid()
		}
	}
	if filter.CommandID != "" {
		switch filter.CommandID {
		case "sum", "gpu_demo", "batch", "inventory", scheduler.ProfileIDGoTest, scheduler.CommandExec:
		default:
			return out, scheduler.Invalid()
		}
	}
	if len(filter.Subject) > 64 {
		return out, scheduler.Invalid()
	}
	if filter.Cursor < 0 || filter.Cursor > scheduler.MaxID {
		return out, scheduler.Invalid()
	}
	if !caller.CanInspectAnyJob() && filter.Subject != "" && filter.Subject != caller.Subject {
		return out, scheduler.Denied()
	}

	out = JobList{Jobs: []JobSummary{}}
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		query := "SELECT " + jobFields + " FROM jobs WHERE owner=$1"
		args := []any{caller.Owner}
		idx := 2
		if caller.CanInspectAnyJob() {
			if filter.Subject == "" {
				query += " AND subject=$" + strconv.Itoa(idx)
				args = append(args, caller.Subject)
				idx++
			} else if filter.Subject != "all" {
				query += " AND subject=$" + strconv.Itoa(idx)
				args = append(args, filter.Subject)
				idx++
			}
		} else {
			query += " AND subject=$" + strconv.Itoa(idx)
			args = append(args, caller.Subject)
			idx++
		}
		if filter.State != "" {
			query += " AND state=$" + strconv.Itoa(idx)
			args = append(args, filter.State)
			idx++
		}
		if filter.CommandID != "" {
			query += " AND convert_from(spec, 'UTF8')::jsonb ->> 'command_id' = $" + strconv.Itoa(idx)
			args = append(args, filter.CommandID)
			idx++
		}
		if filter.Cursor > 0 {
			query += " AND id < $" + strconv.Itoa(idx)
			args = append(args, filter.Cursor)
			idx++
		}
		query += " ORDER BY id DESC LIMIT $" + strconv.Itoa(idx)
		args = append(args, limit+1)

		rows, err := tx.Query(ctx, query, args...)
		if err != nil {
			return err
		}
		var jobs []Job
		for rows.Next() {
			j, err := scanJob(rows)
			if err != nil {
				rows.Close()
				return err
			}
			jobs = append(jobs, j)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}

		hasMore := len(jobs) > limit
		if hasMore {
			jobs = jobs[:limit]
		}
		for _, j := range jobs {
			spec, _ := scheduler.ParseSpec(j.Spec)
			sum := JobSummary{
				JobID:                 ID("J", j.ID),
				Subject:               j.Subject,
				CommandID:             spec.Command,
				State:                 j.State,
				PausePending:          j.PauseRequested,
				CancelPending:         j.CancelRequested && (j.State == "RUNNING" || j.State == "CHECKPOINTING"),
				ExecutionAttemptsUsed: j.Used,
				CreatedAt:             j.CreatedAt.UTC(),
				UpdatedAt:             j.UpdatedAt.UTC(),
			}
			if j.ProjectAlias != nil {
				sum.ProjectAlias = *j.ProjectAlias
			}
			if j.SessionID != nil {
				sum.SessionID = ID("AS", *j.SessionID)
			}
			if j.TraceID != nil {
				sum.TraceID = *j.TraceID
			}
			if j.PauseReason != nil {
				sum.PauseReason = *j.PauseReason
			}
			if j.CompletedAt != nil {
				t := j.CompletedAt.UTC()
				sum.CompletedAt = &t
			}
			if j.CurrentCheckpoint != nil {
				if cp, cerr := loadCheckpoint(ctx, tx, *j.CurrentCheckpoint); cerr == nil {
					sum.CurrentCheckpoint = cp.JSON()
				}
			}
			if j.Latest != nil {
				var attID, devID int64
				var attState string
				var migratedFrom *int64
				if qerr := tx.QueryRow(ctx, "SELECT id, device, state, migrated_from_device FROM attempts WHERE id=$1", *j.Latest).Scan(&attID, &devID, &attState, &migratedFrom); qerr == nil {
					lat := &JobLatestAttemptSummary{
						AttemptID: ID("A", attID),
						WorkerID:  ID("W", devID),
						State:     attState,
					}
					if migratedFrom != nil {
						lat.MigratedFromDeviceID = ID("W", *migratedFrom)
					}
					sum.LatestAttempt = lat
				}
			}
			out.Jobs = append(out.Jobs, sum)
		}
		if hasMore && len(jobs) > 0 {
			out.NextCursor = strconv.FormatInt(jobs[len(jobs)-1].ID, 10)
		}
		return nil
	})
	return out, err
}

func (s *Store) GetJobForCaller(ctx context.Context, caller identity.Caller, id int64) (out map[string]any, err error) {
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		var j Job
		var qerr error
		if caller.CanInspectAnyJob() {
			j, qerr = scanJob(tx.QueryRow(ctx, "SELECT "+jobFields+" FROM jobs WHERE id=$1 AND owner=$2", id, caller.Owner))
		} else {
			j, qerr = scanJob(tx.QueryRow(ctx, "SELECT "+jobFields+" FROM jobs WHERE id=$1 AND owner=$2 AND subject=$3", id, caller.Owner, caller.Subject))
		}
		if qerr != nil {
			return rowError(qerr)
		}
		out = map[string]any{"job_id": ID("J", j.ID), "state": j.State, "spec": json.RawMessage(j.Spec), "execution_attempts_used": j.Used, "latest_attempt": nil}
		if j.PauseReason != nil {
			out["pause_reason"] = *j.PauseReason
		}
		if j.PauseRequested {
			out["pause_pending"] = true
		}
		if j.FailureDetail != nil {
			out["failure_detail"] = *j.FailureDetail
		}
		if j.ProjectAlias != nil {
			out["project_alias"] = *j.ProjectAlias
		}
		if j.ApprovalID != nil {
			out["approval_id"] = ID("P", *j.ApprovalID)
		}
		if j.SessionID != nil {
			out["session_id"] = ID("AS", *j.SessionID)
		}
		if j.TraceID != nil {
			out["trace_id"] = *j.TraceID
		}
		if j.CancelRequested && (j.State == "RUNNING" || j.State == "CHECKPOINTING") {
			out["cancel_pending"] = true
		} else if j.State == "CANCELLED" {
			out["cancel_pending"] = false
		}
		if j.CancellationOutcome != nil {
			out["cancellation_outcome"] = *j.CancellationOutcome
		}
		if j.State == "QUEUED" {
			if spec, serr := scheduler.ParseSpec(j.Spec); serr == nil {
				if spec.ExecutionProfile != nil {
					if sched, serr2 := diagnoseProfileScheduling(ctx, tx, now, j.Owner, spec); serr2 == nil && sched != nil {
						out["scheduling_status"] = sched
					}
				} else if spec.Command == "gpu_demo" || spec.Command == "batch" || spec.Command == scheduler.CommandExec {
					if sched, serr2 := diagnoseWorkloadScheduling(ctx, tx, now, j.Owner, spec); serr2 == nil && sched != nil {
						out["scheduling_status"] = sched
					}
				}
			}
		}
		var cp *Checkpoint
		if j.CurrentCheckpoint != nil {
			loaded, err := loadCheckpoint(ctx, tx, *j.CurrentCheckpoint)
			if err != nil {
				return err
			}
			cp = &loaded
			out["current_checkpoint"] = loaded.JSON()
		}
		if j.State == "PAUSED" {
			eligible := j.UnavailableReason == nil
			if j.UnavailableReason != nil {
				out["unavailable_reason"] = *j.UnavailableReason
			} else if cp != nil && !cp.IsDurablePortable() {
				d, err := scanDevice(tx.QueryRow(ctx, "SELECT "+deviceFields+" FROM devices WHERE id=$1", cp.Device))
				if err != nil {
					return err
				}
				if d.Revoked || !now.Before(d.Expires) {
					eligible = false
					out["unavailable_reason"] = "DEVICE_UNAVAILABLE"
				}
			}
			out["resume_eligible"] = eligible
		} else if j.UnavailableReason != nil {
			out["unavailable_reason"] = *j.UnavailableReason
		}
		if j.Latest == nil {
			return nil
		}
		a, err := scanAttempt(tx.QueryRow(ctx, "SELECT "+attemptFields+" FROM attempts WHERE id=$1", *j.Latest))
		if err != nil {
			return err
		}
		attempt := map[string]any{"attempt_id": ID("A", a.ID), "worker_id": ID("W", a.Device), "fencing_token": strconv.FormatInt(a.Fence, 10), "state": a.State, "lease_expires_at": a.Expires.UTC()}
		if a.MigratedFromDevice != nil {
			attempt["migrated_from_device_id"] = ID("W", *a.MigratedFromDevice)
		}
		if a.GPU != nil {
			attempt["selected_gpu_id"] = *a.GPU
		}
		if a.ResumeCheckpoint != nil {
			attempt["resume_checkpoint_id"] = ID("C", *a.ResumeCheckpoint)
		}
		if a.CommittedCheckpoint != nil {
			attempt["committed_checkpoint_id"] = ID("C", *a.CommittedCheckpoint)
		}
		if a.Decline != nil {
			attempt["decline_reason"] = pb.DeclineReason(*a.Decline).String()[len("DECLINE_REASON_"):]
		}
		if a.DeclineDetail != nil {
			attempt["decline_detail"] = *a.DeclineDetail
		}
		if a.ProfileRevision != nil {
			attempt["profile_revision"] = *a.ProfileRevision
		}
		if a.ImageDigest != nil {
			attempt["image_digest"] = *a.ImageDigest
		}
		if a.Result != nil {
			var r pb.Result
			if err = proto.Unmarshal(a.Result, &r); err != nil {
				return err
			}
			stream := func(o *pb.CapturedOutput) map[string]any {
				data := o.Data
				if data == nil {
					data = []byte{}
				}
				return map[string]any{"data": data, "truncated": o.GetTruncated()}
			}
			result := map[string]any{"outcome": r.Outcome.String()[len("RESULT_OUTCOME_"):]}
			// Workload output is readable by jobs:admin or by the job's own
			// subject with jobs:read. Read-only owner inspectors (audit:read,
			// monitoring:read) see another subject's lifecycle, never its output.
			if caller.CanAdminJobs() || (j.Subject == caller.Subject && caller.Has("jobs:read")) {
				result["stdout"] = stream(r.Stdout)
				result["stderr"] = stream(r.Stderr)
			} else {
				result["output_withheld"] = true
			}
			if r.ExitCode != nil {
				result["exit_code"] = *r.ExitCode
			}
			if r.LocalStopReason != nil {
				result["local_stop_reason"] = *r.LocalStopReason
			}
			if r.FailureDetail != nil {
				result["failure_detail"] = *r.FailureDetail
			}
			if len(r.Artifacts) > 0 {
				arts := make([]map[string]any, 0, len(r.Artifacts))
				for _, art := range r.Artifacts {
					arts = append(arts, map[string]any{
						"artifact_id": art.ArtifactId,
						"name":        art.Name,
						"media_type":  art.MediaType,
						"size":        art.Size,
						"sha256":      art.Sha256,
					})
				}
				result["artifacts"] = arts
			}
			attempt["result"] = result
		}
		out["latest_attempt"] = attempt
		return nil
	})
	return
}

func (s *Store) PauseJob(ctx context.Context, owner, subject string, id int64, key string, canonicalReq []byte) (out map[string]any, err error) {
	return s.PauseJobForCaller(ctx, identity.Caller{
		Owner:   owner,
		Subject: subject,
		Type:    identity.CallerTypeStatic,
		Scopes:  []string{"jobs:control"},
	}, id, key, canonicalReq, "", "")
}

func lookupJobForMutation(ctx context.Context, tx pgx.Tx, caller identity.Caller, id int64) (Job, error) {
	if caller.CanAdminJobs() {
		j, err := scanJob(tx.QueryRow(ctx, "SELECT "+jobFields+" FROM jobs WHERE id=$1 AND owner=$2", id, caller.Owner))
		return j, rowError(err)
	}
	j, err := scanJob(tx.QueryRow(ctx, "SELECT "+jobFields+" FROM jobs WHERE id=$1 AND owner=$2 AND subject=$3", id, caller.Owner, caller.Subject))
	if errors.Is(err, pgx.ErrNoRows) && caller.CanInspectAnyJob() {
		var exists bool
		if eerr := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM jobs WHERE id=$1 AND owner=$2)", id, caller.Owner).Scan(&exists); eerr == nil && exists {
			return Job{}, scheduler.Denied()
		}
	}
	return j, rowError(err)
}

func (s *Store) PauseJobForCaller(ctx context.Context, caller identity.Caller, id int64, key string, canonicalReq []byte, requestID, traceID string) (out map[string]any, err error) {
	owner, subject := caller.Owner, caller.Subject
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		j, err := lookupJobForMutation(ctx, tx, caller, id)
		if err != nil {
			return err
		}
		var savedReq, savedResp []byte
		err = tx.QueryRow(ctx, "SELECT request_body,response_body FROM job_controls WHERE owner=$1 AND subject=$2 AND job=$3 AND operation='PAUSE' AND idempotency_key=$4", owner, subject, id, key).Scan(&savedReq, &savedResp)
		if err == nil {
			if !bytes.Equal(savedReq, canonicalReq) {
				return scheduler.Conflict()
			}
			if err := json.Unmarshal(savedResp, &out); err != nil {
				return err
			}
			out["replayed"] = true
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		spec, err := scheduler.ParseSpec(j.Spec)
		if err != nil {
			return err
		}
		if spec.Checkpoint == nil {
			return scheduler.Invalid()
		}
		var pending bool
		nextState := j.State
		var transition jobTransition
		switch j.State {
		case "QUEUED":
			nextState = "PAUSED"
			pending = false
			// No checkpoint commit follows, so count the manual interruption here.
			transition.Interruption = "MANUAL"
			if _, err = tx.Exec(ctx, "UPDATE jobs SET state='PAUSED', pause_reason='MANUAL', pause_requested=false, pause_requested_attempt=NULL WHERE id=$1", j.ID); err != nil {
				return err
			}
		case "PAUSED":
			nextState = "PAUSED"
			pending = false
			if _, err = tx.Exec(ctx, "UPDATE jobs SET pause_reason='MANUAL', pause_requested=false, pause_requested_attempt=NULL WHERE id=$1", j.ID); err != nil {
				return err
			}
		case "LEASED", "RUNNING", "CHECKPOINTING":
			pending = true
			if _, err = tx.Exec(ctx, "UPDATE jobs SET pause_requested=true, pause_requested_attempt=$1 WHERE id=$2", j.Latest, j.ID); err != nil {
				return err
			}
			if j.State == "CHECKPOINTING" && j.Latest != nil {
				if _, err = tx.Exec(ctx, "UPDATE jobs SET pause_reason='MANUAL' WHERE id=$1", j.ID); err != nil {
					return err
				}
				if _, err = tx.Exec(ctx, "UPDATE attempts SET pause_reason='MANUAL' WHERE id=$1", *j.Latest); err != nil {
					return err
				}
			}
		default:
			return scheduler.Precondition()
		}
		if err = touchJobTransition(ctx, tx, now, j, nextState, transition); err != nil {
			return err
		}
		out = map[string]any{"job_id": ID("J", j.ID), "state": nextState, "pause_pending": pending, "replayed": false}
		respBytes, err := json.Marshal(out)
		if err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, "INSERT INTO job_controls(owner,subject,job,operation,idempotency_key,request_body,response_body) VALUES($1,$2,$3,'PAUSE',$4,$5,$6)", owner, subject, id, key, canonicalReq, respBytes); err != nil {
			return err
		}
		pa := ""
		if j.ProjectAlias != nil {
			pa = *j.ProjectAlias
		}
		recordAuditEvent(ctx, tx, now, AuditInput{
			ActorType: "caller", Owner: owner, Subject: subject,
			Action: "job.pause", ResourceID: ID("J", j.ID), Outcome: nextState,
			ProjectAlias: pa, OperationID: key, RequestID: requestID, SessionID: j.SessionID, TraceID: traceID,
			Metadata: map[string]any{"job_subject": j.Subject, "pause_pending": pending, "owner_admin": caller.CanAdminJobs() && j.Subject != subject},
		})
		return nil
	})
	return
}

func (s *Store) ResumeJob(ctx context.Context, owner, subject string, id int64, key string, canonicalReq []byte) (out map[string]any, err error) {
	return s.ResumeJobForCaller(ctx, identity.Caller{
		Owner:   owner,
		Subject: subject,
		Type:    identity.CallerTypeStatic,
		Scopes:  []string{"jobs:control"},
	}, id, key, canonicalReq, "", "")
}

func (s *Store) ResumeJobForCaller(ctx context.Context, caller identity.Caller, id int64, key string, canonicalReq []byte, requestID, traceID string) (out map[string]any, err error) {
	owner, subject := caller.Owner, caller.Subject
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		j, err := lookupJobForMutation(ctx, tx, caller, id)
		if err != nil {
			return err
		}
		var savedReq, savedResp []byte
		err = tx.QueryRow(ctx, "SELECT request_body,response_body FROM job_controls WHERE owner=$1 AND subject=$2 AND job=$3 AND operation='RESUME' AND idempotency_key=$4", owner, subject, id, key).Scan(&savedReq, &savedResp)
		if err == nil {
			if !bytes.Equal(savedReq, canonicalReq) {
				return scheduler.Conflict()
			}
			if err := json.Unmarshal(savedResp, &out); err != nil {
				return err
			}
			out["replayed"] = true
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		spec, err := scheduler.ParseSpec(j.Spec)
		if err != nil {
			return err
		}
		if spec.Checkpoint == nil {
			return scheduler.Invalid()
		}
		if j.State != "PAUSED" || j.UnavailableReason != nil {
			return scheduler.Precondition()
		}
		pa := ""
		if j.ProjectAlias != nil {
			pa = *j.ProjectAlias
		}
		if !caller.CanAdminJobs() {
			held, err := ownerAdminPauseHeld(ctx, tx, j)
			if err != nil {
				return err
			}
			if held {
				recordAuditEvent(ctx, tx, now, AuditInput{
					ActorType: "caller", Owner: owner, Subject: subject,
					Action: "job.resume", ResourceID: ID("J", j.ID), Outcome: "FORBIDDEN",
					Detail:       "owner admin pause requires jobs:admin to resume",
					ProjectAlias: pa, OperationID: key, RequestID: requestID, SessionID: j.SessionID, TraceID: traceID,
					Metadata: map[string]any{"job_subject": j.Subject, "owner_admin_pause": true},
				})
				return scheduler.Denied()
			}
		}
		if j.CurrentCheckpoint != nil {
			cp, err := loadCheckpoint(ctx, tx, *j.CurrentCheckpoint)
			if err != nil {
				return err
			}
			if !cp.IsDurablePortable() {
				d, err := scanDevice(tx.QueryRow(ctx, "SELECT "+deviceFields+" FROM devices WHERE id=$1", cp.Device))
				if err != nil {
					return err
				}
				if d.Revoked || !now.Before(d.Expires) {
					return scheduler.Precondition()
				}
			}
		}
		if _, err = tx.Exec(ctx, "UPDATE jobs SET state='QUEUED', pause_reason=NULL, pause_requested=false, pause_requested_attempt=NULL WHERE id=$1", j.ID); err != nil {
			return err
		}
		if err = touchJobTransition(ctx, tx, now, j, "QUEUED", jobTransition{}); err != nil {
			return err
		}
		out = map[string]any{"job_id": ID("J", j.ID), "state": "QUEUED", "replayed": false}
		respBytes, err := json.Marshal(out)
		if err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, "INSERT INTO job_controls(owner,subject,job,operation,idempotency_key,request_body,response_body) VALUES($1,$2,$3,'RESUME',$4,$5,$6)", owner, subject, id, key, canonicalReq, respBytes); err != nil {
			return err
		}
		recordAuditEvent(ctx, tx, now, AuditInput{
			ActorType: "caller", Owner: owner, Subject: subject,
			Action: "job.resume", ResourceID: ID("J", j.ID), Outcome: "QUEUED",
			ProjectAlias: pa, OperationID: key, RequestID: requestID, SessionID: j.SessionID, TraceID: traceID,
			Metadata: map[string]any{"job_subject": j.Subject, "owner_admin": caller.CanAdminJobs() && j.Subject != subject},
		})
		return nil
	})
	return
}

// ownerAdminPauseHeld reports whether a pause requested by another subject
// (a jobs:admin owner intervention) is still in force. Only jobs:admin may
// lift it, so a delegated agent holding jobs:control cannot undo the owner's
// pause, including by re-pausing first. Schema 8 job_controls rows carry no
// order, so the job.pause and job.resume audit rows, written in the same
// transaction as each control and serialized by the store lock, supply it.
// If retention has purged that history, a foreign PAUSE control keeps the
// job held until jobs:admin resumes it.
func ownerAdminPauseHeld(ctx context.Context, tx pgx.Tx, j Job) (bool, error) {
	var foreign bool
	if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM job_controls WHERE owner=$1 AND job=$2 AND operation='PAUSE' AND subject<>$3)", j.Owner, j.ID, j.Subject).Scan(&foreign); err != nil || !foreign {
		return false, err
	}
	resource := ID("J", j.ID)
	var lastResume *int64
	if err := tx.QueryRow(ctx, "SELECT max(id) FROM audit_events WHERE owner=$1 AND resource_id=$2 AND action='job.resume' AND outcome='QUEUED'", j.Owner, resource).Scan(&lastResume); err != nil {
		return false, err
	}
	if lastResume == nil {
		return true, nil
	}
	var held bool
	err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM audit_events WHERE owner=$1 AND resource_id=$2 AND action='job.pause' AND subject<>$3 AND id>$4)", j.Owner, resource, j.Subject, *lastResume).Scan(&held)
	return held, err
}

func (s *Store) CancelJob(ctx context.Context, owner, subject string, id int64, key string, reason string, canonicalReq []byte, requestID string) (out map[string]any, err error) {
	return s.CancelJobForCaller(ctx, identity.Caller{
		Owner:   owner,
		Subject: subject,
		Type:    identity.CallerTypeStatic,
		Scopes:  []string{"jobs:control"},
	}, id, key, reason, canonicalReq, requestID, "")
}

func (s *Store) CancelJobForCaller(ctx context.Context, caller identity.Caller, id int64, key string, reason string, canonicalReq []byte, requestID, traceID string) (out map[string]any, err error) {
	owner, subject := caller.Owner, caller.Subject
	if reason != "" && !scheduler.ValidDetail(reason) {
		return nil, scheduler.Invalid()
	}
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		j, err := lookupJobForMutation(ctx, tx, caller, id)
		if err != nil {
			return err
		}
		var savedReq, savedResp []byte
		err = tx.QueryRow(ctx, "SELECT request_body,response_body FROM job_controls WHERE owner=$1 AND subject=$2 AND job=$3 AND operation='CANCEL' AND idempotency_key=$4", owner, subject, id, key).Scan(&savedReq, &savedResp)
		if err == nil {
			if !bytes.Equal(savedReq, canonicalReq) {
				return scheduler.Conflict()
			}
			if err := json.Unmarshal(savedResp, &out); err != nil {
				return err
			}
			out["replayed"] = true
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}

		var reasonPtr *string
		if reason != "" {
			r := reason
			reasonPtr = &r
		}
		pa := ""
		if j.ProjectAlias != nil {
			pa = *j.ProjectAlias
		}

		nextState := j.State
		disposition := ""
		cancelPending := false
		var outcome string

		switch j.State {
		case "QUEUED", "PAUSED":
			nextState = "CANCELLED"
			disposition = "CANCELLED"
			outcome = "CANCELLED_BEFORE_LAUNCH"
			if _, err = tx.Exec(ctx, `UPDATE jobs SET state='CANCELLED', cancel_requested=true,
				cancel_requested_at=COALESCE(cancel_requested_at, $1), cancel_reason=COALESCE($2, cancel_reason),
				cancellation_outcome='CANCELLED_BEFORE_LAUNCH', pause_requested=false, pause_requested_attempt=NULL, pause_reason=NULL
				WHERE id=$3`, now, reasonPtr, j.ID); err != nil {
				return err
			}
		case "LEASED":
			// Attempt is OFFERED (never launched). Cancel atomically and prevent any AcceptAttempt grant.
			nextState = "CANCELLED"
			disposition = "CANCELLED"
			outcome = "CANCELLED_BEFORE_LAUNCH"
			if j.Latest != nil {
				if _, err = tx.Exec(ctx, "UPDATE attempts SET state='CANCELLED', ack_job='CANCELLED', completed_at=$1 WHERE id=$2 AND state='OFFERED'", now, *j.Latest); err != nil {
					return err
				}
			}
			if _, err = tx.Exec(ctx, `UPDATE jobs SET state='CANCELLED', cancel_requested=true,
				cancel_requested_at=COALESCE(cancel_requested_at, $1), cancel_reason=COALESCE($2, cancel_reason),
				cancellation_outcome='CANCELLED_BEFORE_LAUNCH', pause_requested=false, pause_requested_attempt=NULL, pause_reason=NULL
				WHERE id=$3`, now, reasonPtr, j.ID); err != nil {
				return err
			}
		case "RUNNING", "CHECKPOINTING":
			// Preserve live attempt and slot reservation until Worker confirms cleanup or lease expires.
			nextState = j.State
			disposition = "CANCEL_REQUESTED"
			cancelPending = true
			if _, err = tx.Exec(ctx, `UPDATE jobs SET cancel_requested=true,
				cancel_requested_at=COALESCE(cancel_requested_at, $1), cancel_reason=COALESCE($2, cancel_reason)
				WHERE id=$3`, now, reasonPtr, j.ID); err != nil {
				return err
			}
		case "CANCELLED":
			disposition = "ALREADY_CANCELLED"
			if j.CancellationOutcome != nil {
				outcome = *j.CancellationOutcome
			}
		case "SUCCEEDED", "FAILED", "LOST":
			disposition = "ALREADY_TERMINAL"
			if j.CancellationOutcome != nil {
				outcome = *j.CancellationOutcome
			}
		default:
			return scheduler.Precondition()
		}
		if disposition == "CANCELLED" || disposition == "CANCEL_REQUESTED" {
			if err = touchJobTransition(ctx, tx, now, j, nextState, jobTransition{ErrorCode: outcome}); err != nil {
				return err
			}
		}

		out = map[string]any{
			"job_id":         ID("J", j.ID),
			"state":          nextState,
			"disposition":    disposition,
			"cancel_pending": cancelPending,
			"replayed":       false,
		}
		if outcome != "" {
			out["cancellation_outcome"] = outcome
		}
		respBytes, err := json.Marshal(out)
		if err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, "INSERT INTO job_controls(owner,subject,job,operation,idempotency_key,request_body,response_body) VALUES($1,$2,$3,'CANCEL',$4,$5,$6)", owner, subject, id, key, canonicalReq, respBytes); err != nil {
			return err
		}
		recordAuditEvent(ctx, tx, now, AuditInput{
			ActorType: "caller", Owner: owner, Subject: subject,
			Action: "job.cancel", ResourceID: ID("J", j.ID), Outcome: disposition,
			Detail: reason, ProjectAlias: pa, OperationID: key, RequestID: requestID,
			SessionID: j.SessionID, TraceID: traceID,
			Metadata: map[string]any{"state": nextState, "cancellation_outcome": outcome, "job_subject": j.Subject, "owner_admin": caller.CanAdminJobs() && j.Subject != subject},
		})
		return nil
	})
	return
}

func reconcile(ctx context.Context, tx pgx.Tx, now time.Time) error {
	if err := reconcileApprovals(ctx, tx, now); err != nil {
		return err
	}
	if err := reconcileAgentSessions(ctx, tx, now); err != nil {
		return err
	}
	if err := reconcileServices(ctx, tx, now); err != nil {
		return err
	}
	rows, err := tx.Query(ctx, "SELECT "+attemptFields+" FROM attempts WHERE state IN ('OFFERED','RUNNING','CHECKPOINTING') AND expires <= $1 ORDER BY id", now)
	if err != nil {
		return err
	}
	expired, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Attempt, error) { return scanAttempt(row) })
	if err != nil {
		return err
	}
	for _, a := range expired {
		job, err := scanJob(tx.QueryRow(ctx, "SELECT "+jobFields+" FROM jobs WHERE id=$1", a.Job))
		if err != nil {
			return err
		}
		if a.State == "OFFERED" {
			if _, err = tx.Exec(ctx, "UPDATE attempts SET state='EXPIRED', completed_at=$1 WHERE id=$2", now, a.ID); err != nil {
				return err
			}
			nextState := "QUEUED"
			var transition jobTransition
			if job.CancelRequested {
				nextState = "CANCELLED"
				transition.ErrorCode = "CANCELLED_BEFORE_LAUNCH"
				if _, err = tx.Exec(ctx, "UPDATE jobs SET state='CANCELLED', cancellation_outcome='CANCELLED_BEFORE_LAUNCH', pause_requested=false, pause_requested_attempt=NULL, pause_reason=NULL WHERE id=$1", a.Job); err != nil {
					return err
				}
			} else if job.PauseRequested {
				nextState = "PAUSED"
				// The offer never launched, so no checkpoint commit counts this pause.
				transition.Interruption = "MANUAL"
				if _, err = tx.Exec(ctx, "UPDATE jobs SET state='PAUSED', pause_reason='MANUAL', pause_requested=false, pause_requested_attempt=NULL WHERE id=$1", a.Job); err != nil {
					return err
				}
			} else {
				if _, err = tx.Exec(ctx, "UPDATE jobs SET state='QUEUED' WHERE id=$1", a.Job); err != nil {
					return err
				}
			}
			if err = touchJobTransition(ctx, tx, now, job, nextState, transition); err != nil {
				return err
			}
			continue
		}
		if job.CancelRequested {
			// Never claim observed process exit from lease expiry alone: mark attempt LOST
			// and job CANCELLED with WORKER_UNREACHABLE, preventing automatic retries.
			if _, err = tx.Exec(ctx, "UPDATE attempts SET state='LOST', completed_at=$1 WHERE id=$2", now, a.ID); err != nil {
				return err
			}
			detail := "worker unreachable during cancellation; process exit unconfirmed"
			if _, err = tx.Exec(ctx, "UPDATE jobs SET state='CANCELLED', cancellation_outcome='WORKER_UNREACHABLE', failure_detail=$1, pause_requested=false, pause_requested_attempt=NULL, pause_reason=NULL, updated_at=$2, completed_at=$2 WHERE id=$3", detail, now, a.Job); err != nil {
				return err
			}
			if err = updateTelemetryOnLost(ctx, tx, now, job, "CANCELLED"); err != nil {
				return err
			}
			pa := ""
			if job.ProjectAlias != nil {
				pa = *job.ProjectAlias
			}
			traceStr := ""
			if job.TraceID != nil {
				traceStr = *job.TraceID
			}
			recordAuditEvent(ctx, tx, now, AuditInput{
				ActorType: "system", Owner: job.Owner, Subject: job.Subject,
				Action: "job.cancel_timeout", ResourceID: ID("J", job.ID), Outcome: "WORKER_UNREACHABLE",
				Detail: ID("A", a.ID), ProjectAlias: pa, SessionID: job.SessionID, TraceID: traceStr,
			})
			continue
		}
		spec, err := scheduler.ParseSpec(job.Spec)
		if err != nil {
			return err
		}
		jobState := scheduler.AfterFailure(spec, job.Used, true)
		if _, err = tx.Exec(ctx, "UPDATE attempts SET state='LOST', completed_at=$1 WHERE id=$2", now, a.ID); err != nil {
			return err
		}
		// Keep current_checkpoint intact for permitted retries; never promote orphan files.
		var completedAt *time.Time
		if jobState == "LOST" {
			completedAt = &now
		}
		if _, err = tx.Exec(ctx, "UPDATE jobs SET state=$1, pause_requested=false, pause_requested_attempt=NULL, pause_reason=NULL, updated_at=$2, completed_at=COALESCE($3, completed_at) WHERE id=$4", jobState, now, completedAt, a.Job); err != nil {
			return err
		}
		if err = updateTelemetryOnLost(ctx, tx, now, job, jobState); err != nil {
			return err
		}
	}
	return nil
}

func diagnoseWorkloadScheduling(ctx context.Context, tx pgx.Tx, now time.Time, owner string, spec scheduler.Spec) (map[string]any, error) {
	rows, err := tx.Query(ctx, "SELECT "+deviceFields+" FROM devices WHERE owner=$1 ORDER BY id", owner)
	if err != nil {
		return nil, err
	}
	devices, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (device, error) { return scanDevice(row) })
	if err != nil {
		return nil, err
	}
	protoSpec := spec.Proto()
	matchedBusy := false
	matchedWithoutReserve := false
	for _, d := range devices {
		if !d.fresh(now) {
			continue
		}
		var caps pb.Capabilities
		if proto.Unmarshal(d.Capabilities, &caps) != nil {
			continue
		}
		resCPU, resMem, rerr := activeServiceReservations(ctx, tx, d.ID)
		if rerr != nil {
			return nil, rerr
		}
		effCaps := scheduler.SubtractServiceCapacity(&caps, resCPU, resMem)
		if _, _, ok := scheduler.SelectAssignment(protoSpec, effCaps, caps.GetGpu().GetVersion(), caps.GetCheckpoint().GetVersion(), caps.GetWorkspace().GetVersion(), caps.GetContainer().GetVersion(), now.Sub(*d.Heartbeat), ""); ok {
			if d.Availability == "READY" {
				return map[string]any{"code": "ELIGIBLE", "action": "wait", "message": "An eligible Worker is available for " + spec.Command + "."}, nil
			}
			matchedBusy = true
		} else if _, _, rawOK := scheduler.SelectAssignment(protoSpec, &caps, caps.GetGpu().GetVersion(), caps.GetCheckpoint().GetVersion(), caps.GetWorkspace().GetVersion(), caps.GetContainer().GetVersion(), now.Sub(*d.Heartbeat), ""); rawOK {
			matchedWithoutReserve = true
		}
	}
	if matchedBusy {
		return map[string]any{"code": "ELIGIBLE", "action": "wait", "message": "Matching Worker is currently busy or paused by owner policy."}, nil
	}
	if matchedWithoutReserve {
		return map[string]any{"code": "INSUFFICIENT_CAPACITY", "action": "wait", "message": "Matching Worker's remaining capacity after active service reservations is insufficient."}, nil
	}
	if spec.Command == "gpu_demo" {
		return map[string]any{"code": "NO_COMPATIBLE_WORKER", "action": "wait", "message": "No online NVIDIA GPU Worker satisfies the requested CUDA runtime and VRAM."}, nil
	}
	if spec.Command == scheduler.CommandExec {
		return map[string]any{"code": "NO_COMPATIBLE_WORKER", "action": "wait", "message": "No online Worker with owner command execution enabled satisfies the requested requirements."}, nil
	}
	return map[string]any{"code": "NO_COMPATIBLE_WORKER", "action": "wait", "message": "No online checkpoint-capable Worker satisfies the requested batch workload."}, nil
}

func diagnoseProfileScheduling(ctx context.Context, tx pgx.Tx, now time.Time, owner string, spec scheduler.Spec) (map[string]any, error) {
	rows, err := tx.Query(ctx, "SELECT "+deviceFields+" FROM devices WHERE owner=$1 ORDER BY id", owner)
	if err != nil {
		return nil, err
	}
	devices, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (device, error) { return scanDevice(row) })
	if err != nil {
		return nil, err
	}
	ep := spec.ExecutionProfile
	protoSpec := spec.Proto()
	freshCount := 0
	runtimeCount := 0
	targetMatch := false
	revMatch := false
	capMatch := false
	for _, d := range devices {
		if !d.fresh(now) {
			continue
		}
		freshCount++
		var caps pb.Capabilities
		if proto.Unmarshal(d.Capabilities, &caps) != nil {
			continue
		}
		resCPU, resMem, rerr := activeServiceReservations(ctx, tx, d.ID)
		if rerr != nil {
			return nil, rerr
		}
		effCaps := scheduler.SubtractServiceCapacity(&caps, resCPU, resMem)
		if _, _, ok := scheduler.SelectAssignment(protoSpec, effCaps, caps.GetGpu().GetVersion(), caps.GetCheckpoint().GetVersion(), caps.GetWorkspace().GetVersion(), caps.GetContainer().GetVersion(), now.Sub(*d.Heartbeat), ""); ok {
			if d.Availability == "READY" {
				return map[string]any{"code": "ELIGIBLE", "action": "wait", "message": "An eligible container-capable Worker is available."}, nil
			}
			capMatch = true
		}
		cc := caps.GetContainer()
		if cc == nil || cc.Version != scheduler.ContainerVersion || len(cc.Profiles) == 0 {
			continue
		}
		runtimeCount++
		for _, prof := range cc.Profiles {
			if prof.ProfileId != ep.ProfileID || prof.Version != ep.Version {
				continue
			}
			if scheduler.OS(prof.TargetOs) == ep.TargetOS && scheduler.Arch(prof.TargetArch) == ep.TargetArch {
				targetMatch = true
				if prof.Revision == ep.Revision {
					revMatch = true
					if spec.Requirements.CPU <= prof.MaxCpuCores && spec.Requirements.Memory <= prof.MaxMemoryMib && spec.Timeout <= prof.MaxTimeoutSeconds &&
						spec.Requirements.CPU <= effCaps.LogicalCpuCores && spec.Requirements.Memory <= effCaps.MemoryMib {
						capMatch = true
					}
				}
			}
		}
	}
	switch {
	case capMatch:
		return map[string]any{"code": "ELIGIBLE", "action": "wait", "message": "Matching container-capable Worker is currently busy or paused by owner policy."}, nil
	case freshCount == 0:
		return map[string]any{"code": "RUNTIME_UNAVAILABLE", "action": "wait", "message": "No fresh active Workers are currently online."}, nil
	case runtimeCount == 0:
		return map[string]any{"code": "RUNTIME_UNAVAILABLE", "action": "refresh_discovery", "message": "No online Worker advertises a verified container runtime for this profile."}, nil
	case !targetMatch:
		return map[string]any{"code": "INCOMPATIBLE_TARGET", "action": "repair_inputs", "message": "No online Worker offers the requested container target OS and architecture."}, nil
	case !revMatch:
		return map[string]any{"code": "PROFILE_REVISION_MISMATCH", "action": "refresh_discovery", "message": "Requested profile revision does not match any online Worker's installed profile."}, nil
	default:
		return map[string]any{"code": "INSUFFICIENT_CAPACITY", "action": "repair_inputs", "message": "Requested CPU, memory, or timeout exceeds online Worker capacity or profile limits."}, nil
	}
}
