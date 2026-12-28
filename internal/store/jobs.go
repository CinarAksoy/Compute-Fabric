package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"
)

type Job struct {
	ID                 int64
	Owner              string
	Subject            string
	State              string
	Spec               []byte
	Used               int
	Latest             *int64
	Fence              int64
	CurrentCheckpoint  *int64
	PauseReason        *string
	PauseRequested     bool
	PauseRequestedAtt  *int64
	PauseCount         int
	ZeroProgressPauses int
	UnavailableReason  *string
	SnapshotID         *int64
	StagingFailures    int
	FailureDetail      *string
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

const jobFields = "id,owner,subject,state,spec,used,latest,fence,current_checkpoint,pause_reason,pause_requested,pause_requested_attempt,pause_count,zero_progress_pauses,unavailable_reason,snapshot_id,staging_failures,failure_detail"
const attemptFields = "id,job,device,fence,state,expires,renewal,decline,result,ack_job,selected_gpu_id,resume_checkpoint,committed_checkpoint,pause_reason,checkpoint_payload,decline_detail,profile_revision,image_digest"
const checkpointFields = "id,job,attempt,device,generation,format_version,runtime_version,processed_records,total_records,input_digest,manifest_digest,segment_count,total_bytes,pause_reason,created_at"

func scanJob(row pgx.Row) (Job, error) {
	var j Job
	err := row.Scan(&j.ID, &j.Owner, &j.Subject, &j.State, &j.Spec, &j.Used, &j.Latest, &j.Fence, &j.CurrentCheckpoint, &j.PauseReason, &j.PauseRequested, &j.PauseRequestedAtt, &j.PauseCount, &j.ZeroProgressPauses, &j.UnavailableReason, &j.SnapshotID, &j.StagingFailures, &j.FailureDetail)
	return j, err
}

func scanAttempt(row pgx.Row) (Attempt, error) {
	var a Attempt
	err := row.Scan(&a.ID, &a.Job, &a.Device, &a.Fence, &a.State, &a.Expires, &a.Renewal, &a.Decline, &a.Result, &a.AckJob, &a.GPU, &a.ResumeCheckpoint, &a.CommittedCheckpoint, &a.PauseReason, &a.CheckpointPayload, &a.DeclineDetail, &a.ProfileRevision, &a.ImageDigest)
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

func (s *Store) Submit(ctx context.Context, owner, subject, key string, canonical []byte) (id string, replay bool, err error) {
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		var n int64
		var stored, fingerprint []byte
		err := tx.QueryRow(ctx, "SELECT id,spec,fingerprint FROM jobs WHERE owner=$1 AND subject=$2 AND submission_key=$3", owner, subject, key).Scan(&n, &stored, &fingerprint)
		if err == nil {
			if !bytes.Equal(stored, canonical) || !bytes.Equal(fingerprint, Digest(string(canonical))) {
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
		if spec.Snapshot != nil {
			sid, err := scheduler.ParseID(spec.Snapshot.SnapshotID, 'S')
			if err != nil {
				return scheduler.Invalid()
			}
			var digest string
			var expiresAt time.Time
			err = tx.QueryRow(ctx, "SELECT manifest_digest, expires_at FROM snapshots WHERE id=$1 AND owner=$2 AND subject=$3", sid, owner, subject).Scan(&digest, &expiresAt)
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
		err = tx.QueryRow(ctx, "INSERT INTO jobs(owner,subject,submission_key,spec,fingerprint,snapshot_id) VALUES($1,$2,$3,$4,$5,$6) RETURNING id", owner, subject, key, canonical, Digest(string(canonical)), snapID).Scan(&n)
		id = ID("J", n)
		if err == nil && snapID != nil {
			recordAudit(ctx, tx, now, "caller", owner, subject, "job.submit_snapshot", id, "ok", spec.Snapshot.SnapshotID)
		}
		return err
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
		if j.State == "QUEUED" {
			if spec, serr := scheduler.ParseSpec(j.Spec); serr == nil && spec.ExecutionProfile != nil {
				if sched, serr2 := diagnoseProfileScheduling(ctx, tx, now, j.Owner, spec); serr2 == nil && sched != nil {
					out["scheduling_status"] = sched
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
		switch j.State {
		case "QUEUED":
			nextState = "PAUSED"
			pending = false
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

func reconcile(ctx context.Context, tx pgx.Tx, now time.Time) error {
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
			if _, err = tx.Exec(ctx, "UPDATE attempts SET state='EXPIRED' WHERE id=$1", a.ID); err != nil {
				return err
			}
			if job.PauseRequested {
				if _, err = tx.Exec(ctx, "UPDATE jobs SET state='PAUSED', pause_reason='MANUAL', pause_requested=false, pause_requested_attempt=NULL WHERE id=$1", a.Job); err != nil {
					return err
				}
			} else {
				if _, err = tx.Exec(ctx, "UPDATE jobs SET state='QUEUED' WHERE id=$1", a.Job); err != nil {
					return err
				}
			}
			continue
		}
		spec, err := scheduler.ParseSpec(job.Spec)
		if err != nil {
			return err
		}
		jobState := scheduler.AfterFailure(spec, job.Used, true)
		if _, err = tx.Exec(ctx, "UPDATE attempts SET state='LOST' WHERE id=$1", a.ID); err != nil {
			return err
		}
		// Keep current_checkpoint intact for permitted retries; never promote orphan files.
		if _, err = tx.Exec(ctx, "UPDATE jobs SET state=$1, pause_requested=false, pause_requested_attempt=NULL, pause_reason=NULL WHERE id=$2", jobState, a.Job); err != nil {
			return err
		}
	}
	return nil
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
		if _, _, ok := scheduler.SelectAssignment(protoSpec, &caps, caps.GetGpu().GetVersion(), caps.GetCheckpoint().GetVersion(), caps.GetWorkspace().GetVersion(), caps.GetContainer().GetVersion(), now.Sub(*d.Heartbeat), ""); ok {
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
						spec.Requirements.CPU <= caps.LogicalCpuCores && spec.Requirements.Memory <= caps.MemoryMib {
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
