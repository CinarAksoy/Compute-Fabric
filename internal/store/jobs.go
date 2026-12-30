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
}

func (c Checkpoint) Proto() *pb.CheckpointRef {
	return &pb.CheckpointRef{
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
}

func (c Checkpoint) JSON() map[string]any {
	return map[string]any{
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
}

const jobFields = "id,owner,subject,state,spec,used,latest,fence,current_checkpoint,pause_reason,pause_requested,pause_requested_attempt,pause_count,zero_progress_pauses,unavailable_reason,snapshot_id,staging_failures,failure_detail,cancel_requested,cancel_requested_at,cancel_reason,cancellation_outcome,project_alias,approval_id,session_id,trace_id,created_at,updated_at,completed_at"
const attemptFields = "id,job,device,fence,state,expires,renewal,decline,result,ack_job,selected_gpu_id,resume_checkpoint,committed_checkpoint,pause_reason,checkpoint_payload,decline_detail,profile_revision,image_digest,created_at,started_at,completed_at,staging_ms,runtime_ms,checkpoint_ms"
const checkpointFields = "id,job,attempt,device,generation,format_version,runtime_version,processed_records,total_records,input_digest,manifest_digest,segment_count,total_bytes,pause_reason,created_at"

func scanJob(row pgx.Row) (Job, error) {
	var j Job
	err := row.Scan(&j.ID, &j.Owner, &j.Subject, &j.State, &j.Spec, &j.Used, &j.Latest, &j.Fence, &j.CurrentCheckpoint, &j.PauseReason, &j.PauseRequested, &j.PauseRequestedAtt, &j.PauseCount, &j.ZeroProgressPauses, &j.UnavailableReason, &j.SnapshotID, &j.StagingFailures, &j.FailureDetail, &j.CancelRequested, &j.CancelRequestedAt, &j.CancelReason, &j.CancellationOutcome, &j.ProjectAlias, &j.ApprovalID, &j.SessionID, &j.TraceID, &j.CreatedAt, &j.UpdatedAt, &j.CompletedAt)
	return j, err
}

func scanAttempt(row pgx.Row) (Attempt, error) {
	var a Attempt
	err := row.Scan(&a.ID, &a.Job, &a.Device, &a.Fence, &a.State, &a.Expires, &a.Renewal, &a.Decline, &a.Result, &a.AckJob, &a.GPU, &a.ResumeCheckpoint, &a.CommittedCheckpoint, &a.PauseReason, &a.CheckpointPayload, &a.DeclineDetail, &a.ProfileRevision, &a.ImageDigest, &a.CreatedAt, &a.StartedAt, &a.CompletedAt, &a.StagingMS, &a.RuntimeMS, &a.CheckpointMS)
	return a, err
}

func scanCheckpoint(row pgx.Row) (Checkpoint, error) {
	var c Checkpoint
	err := row.Scan(&c.ID, &c.Job, &c.Attempt, &c.Device, &c.Generation, &c.FormatVersion, &c.RuntimeVersion, &c.ProcessedRecords, &c.TotalRecords, &c.InputDigest, &c.ManifestDigest, &c.SegmentCount, &c.TotalBytes, &c.PauseReason, &c.CreatedAt)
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
		Scopes:  []string{"jobs:submit", "profiles:run"},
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
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		j, err := scanJob(tx.QueryRow(ctx, "SELECT "+jobFields+" FROM jobs WHERE id=$1 AND owner=$2 AND subject=$3", id, owner, subject))
		if err != nil {
			return rowError(err)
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
				} else if spec.Command == "gpu_demo" || spec.Command == "batch" {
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
			} else if cp != nil {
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
			result := map[string]any{"outcome": r.Outcome.String()[len("RESULT_OUTCOME_"):], "stdout": stream(r.Stdout), "stderr": stream(r.Stderr)}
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
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		j, err := scanJob(tx.QueryRow(ctx, "SELECT "+jobFields+" FROM jobs WHERE id=$1 AND owner=$2 AND subject=$3", id, owner, subject))
		if err != nil {
			return rowError(err)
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
		_, err = tx.Exec(ctx, "INSERT INTO job_controls(owner,subject,job,operation,idempotency_key,request_body,response_body) VALUES($1,$2,$3,'PAUSE',$4,$5,$6)", owner, subject, id, key, canonicalReq, respBytes)
		return err
	})
	return
}

func (s *Store) ResumeJob(ctx context.Context, owner, subject string, id int64, key string, canonicalReq []byte) (out map[string]any, err error) {
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		j, err := scanJob(tx.QueryRow(ctx, "SELECT "+jobFields+" FROM jobs WHERE id=$1 AND owner=$2 AND subject=$3", id, owner, subject))
		if err != nil {
			return rowError(err)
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
		if j.CurrentCheckpoint != nil {
			cp, err := loadCheckpoint(ctx, tx, *j.CurrentCheckpoint)
			if err != nil {
				return err
			}
			d, err := scanDevice(tx.QueryRow(ctx, "SELECT "+deviceFields+" FROM devices WHERE id=$1", cp.Device))
			if err != nil {
				return err
			}
			if d.Revoked || !now.Before(d.Expires) {
				return scheduler.Precondition()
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
		_, err = tx.Exec(ctx, "INSERT INTO job_controls(owner,subject,job,operation,idempotency_key,request_body,response_body) VALUES($1,$2,$3,'RESUME',$4,$5,$6)", owner, subject, id, key, canonicalReq, respBytes)
		return err
	})
	return
}

func (s *Store) CancelJob(ctx context.Context, owner, subject string, id int64, key string, reason string, canonicalReq []byte, requestID string) (out map[string]any, err error) {
	if reason != "" && !scheduler.ValidDetail(reason) {
		return nil, scheduler.Invalid()
	}
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		j, err := scanJob(tx.QueryRow(ctx, "SELECT "+jobFields+" FROM jobs WHERE id=$1 AND owner=$2 AND subject=$3", id, owner, subject))
		if err != nil {
			return rowError(err)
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
			Metadata: map[string]any{"state": nextState, "cancellation_outcome": outcome},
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
