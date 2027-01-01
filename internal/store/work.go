package store

import (
	"context"
	"errors"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/identity"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"
)

func noWork(reason pb.NoWorkReason) *pb.ClaimWorkResponse {
	return &pb.ClaimWorkResponse{Assignment: &pb.ClaimWorkResponse_NoWork{NoWork: &pb.NoWork{Reason: reason, RetryAfterMs: 2000}}}
}

func offer(ctx context.Context, tx pgx.Tx, j Job, a Attempt, now time.Time) (*pb.ClaimWorkResponse, error) {
	spec, err := scheduler.ParseSpec(j.Spec)
	if err != nil {
		return nil, err
	}
	var resume *pb.CheckpointRef
	if a.ResumeCheckpoint != nil {
		cp, err := loadCheckpoint(ctx, tx, *a.ResumeCheckpoint)
		if err != nil {
			return nil, err
		}
		resume = cp.Proto()
	}
	return &pb.ClaimWorkResponse{Assignment: &pb.ClaimWorkResponse_Offer{Offer: &pb.WorkOffer{
		Attempt:             &pb.AttemptRef{JobId: ID("J", j.ID), AttemptId: ID("A", a.ID), FencingToken: uint64(a.Fence)},
		Job:                 spec.Proto(),
		Offer:               scheduler.Grant(a.Expires, now, scheduler.OfferDuration),
		SelectedGpuId:       a.GPU,
		ResumeCheckpoint:    resume,
		SelectedImageDigest: a.ImageDigest,
		TraceId:             j.TraceID,
	}}}, nil
}

func originDeviceReadyForLocalResume(ctx context.Context, tx pgx.Tx, now time.Time, deviceID int64, spec *pb.JobSpec, cp Checkpoint) (bool, error) {
	orig, err := scanDevice(tx.QueryRow(ctx, "SELECT "+deviceFields+" FROM devices WHERE id=$1", deviceID))
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !orig.fresh(now) || orig.Availability != "READY" {
		return false, nil
	}
	var busy bool
	if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM attempts WHERE device=$1 AND state IN ('OFFERED','RUNNING','CHECKPOINTING'))", deviceID).Scan(&busy); err != nil {
		return false, err
	}
	if busy {
		return false, nil
	}
	var origCaps pb.Capabilities
	if err := proto.Unmarshal(orig.Capabilities, &origCaps); err != nil {
		return false, nil
	}
	resCPU, resMem, err := activeServiceReservations(ctx, tx, deviceID)
	if err != nil {
		return false, err
	}
	effCaps := scheduler.SubtractServiceCapacity(&origCaps, resCPU, resMem)
	cc := origCaps.GetCheckpoint()
	if cc == nil || cc.FormatVersion != cp.FormatVersion || cc.RuntimeVersion != cp.RuntimeVersion {
		return false, nil
	}
	_, _, eligible := scheduler.SelectAssignment(spec, effCaps, origCaps.GetGpu().GetVersion(), cc.GetVersion(), origCaps.GetWorkspace().GetVersion(), origCaps.GetContainer().GetVersion(), now.Sub(*orig.Heartbeat), "")
	return eligible, nil
}

func (s *Store) Claim(ctx context.Context, w identity.Worker, r *pb.ClaimWorkRequest) (out *pb.ClaimWorkResponse, err error) {
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		d, err := authorize(ctx, tx, now, w)
		if err != nil {
			return err
		}
		if r.GetGpuVersion() > scheduler.GPUVersion || r.GetCheckpointVersion() > scheduler.CheckpointMigrationVersion || r.GetWorkspaceVersion() > scheduler.WorkspaceVersion || r.GetContainerVersion() > scheduler.ContainerVersion || r.GetCancelVersion() > scheduler.CancelVersion {
			return scheduler.Invalid()
		}
		if !d.fresh(now) {
			out = noWork(pb.NoWorkReason_NO_WORK_REASON_HEARTBEAT_STALE)
			return nil
		}
		if d.Availability != "READY" {
			out = noWork(pb.NoWorkReason_NO_WORK_REASON_NOT_READY)
			return nil
		}
		a, err := scanAttempt(tx.QueryRow(ctx, "SELECT "+attemptFields+" FROM attempts WHERE device=$1 AND state IN ('OFFERED','RUNNING','CHECKPOINTING')", w.ID))
		if err == nil {
			if a.State == "RUNNING" || a.State == "CHECKPOINTING" || (a.GPU != nil && r.GetGpuVersion() != scheduler.GPUVersion) {
				out = noWork(pb.NoWorkReason_NO_WORK_REASON_SLOT_BUSY)
				return nil
			}
			j, err := scanJob(tx.QueryRow(ctx, "SELECT "+jobFields+" FROM jobs WHERE id=$1", a.Job))
			if err != nil {
				return err
			}
			spec, err := scheduler.ParseSpec(j.Spec)
			if err != nil {
				return err
			}
			if spec.Checkpoint != nil {
				minCPVer := scheduler.CheckpointVersion
				if spec.Checkpoint.Migratable || a.MigratedFromDevice != nil {
					minCPVer = scheduler.CheckpointMigrationVersion
				}
				if r.GetCheckpointVersion() < minCPVer {
					out = noWork(pb.NoWorkReason_NO_WORK_REASON_SLOT_BUSY)
					return nil
				}
			}
			if spec.Snapshot != nil && r.GetWorkspaceVersion() != scheduler.WorkspaceVersion {
				out = noWork(pb.NoWorkReason_NO_WORK_REASON_SLOT_BUSY)
				return nil
			}
			if spec.ExecutionProfile != nil && r.GetContainerVersion() != scheduler.ContainerVersion {
				out = noWork(pb.NoWorkReason_NO_WORK_REASON_SLOT_BUSY)
				return nil
			}
			if j.ProjectAlias != nil && r.GetCancelVersion() != scheduler.CancelVersion {
				out = noWork(pb.NoWorkReason_NO_WORK_REASON_SLOT_BUSY)
				return nil
			}
			out, err = offer(ctx, tx, j, a, now)
			return err
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		var caps pb.Capabilities
		if err = proto.Unmarshal(d.Capabilities, &caps); err != nil {
			return err
		}
		resCPU, resMem, err := activeServiceReservations(ctx, tx, w.ID)
		if err != nil {
			return err
		}
		effectiveCaps := scheduler.SubtractServiceCapacity(&caps, resCPU, resMem)
		rows, err := tx.Query(ctx, "SELECT "+jobFields+" FROM jobs WHERE owner=$1 AND (state='QUEUED' OR (state='PAUSED' AND pause_reason='OWNER_ACTIVITY' AND unavailable_reason IS NULL)) ORDER BY id", d.Owner)
		if err != nil {
			return err
		}
		candidates, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Job, error) { return scanJob(row) })
		if err != nil {
			return err
		}
		type pickedCandidate struct {
			job          Job
			gpu          *string
			profileRev   *string
			imageDigest  *string
			migratedFrom *int64
		}
		var localPick *pickedCandidate
		var remotePick *pickedCandidate
		for _, j := range candidates {
			if j.State == "PAUSED" && j.CurrentCheckpoint == nil {
				continue
			}
			if j.CancelRequested {
				continue
			}
			if j.ProjectAlias != nil && r.GetCancelVersion() != scheduler.CancelVersion {
				continue
			}
			spec, err := scheduler.ParseSpec(j.Spec)
			if err != nil {
				return err
			}
			protoSpec := spec.Proto()
			gpu, imgDigest, eligible := scheduler.SelectAssignment(protoSpec, effectiveCaps, r.GetGpuVersion(), r.GetCheckpointVersion(), r.GetWorkspaceVersion(), r.GetContainerVersion(), now.Sub(*d.Heartbeat), "")
			if !eligible {
				continue
			}
			if j.SnapshotID != nil {
				var totalBytes int64
				var expiresAt time.Time
				err = tx.QueryRow(ctx, "SELECT total_bytes, expires_at FROM snapshots WHERE id=$1", *j.SnapshotID).Scan(&totalBytes, &expiresAt)
				if err != nil {
					continue
				}
				if uint64(totalBytes) > caps.GetWorkspace().GetMaxSnapshotBytes() {
					continue
				}
			}
			var migratedFrom *int64
			if j.CurrentCheckpoint != nil {
				cp, err := loadCheckpoint(ctx, tx, *j.CurrentCheckpoint)
				if err != nil {
					return err
				}
				cc := caps.GetCheckpoint()
				if cc == nil || cc.FormatVersion != cp.FormatVersion || cc.RuntimeVersion != cp.RuntimeVersion {
					continue
				}
				if cp.Device != w.ID {
					if !cp.IsDurablePortable() || r.GetCheckpointVersion() < scheduler.CheckpointMigrationVersion || cc.Version < scheduler.CheckpointMigrationVersion {
						continue
					}
					// Locality-first: if the originating device is READY, idle, and compatible,
					// allow it to resume locally instead of migrating away.
					origReady, err := originDeviceReadyForLocalResume(ctx, tx, now, cp.Device, protoSpec, cp)
					if err != nil {
						return err
					}
					if origReady {
						continue
					}
					srcDev := cp.Device
					migratedFrom = &srcDev
				}
			}
			pick := &pickedCandidate{job: j, migratedFrom: migratedFrom}
			if gpu != "" {
				g := gpu
				pick.gpu = &g
			}
			if spec.ExecutionProfile != nil {
				rev := spec.ExecutionProfile.Revision
				pick.profileRev = &rev
			}
			if imgDigest != "" {
				img := imgDigest
				pick.imageDigest = &img
			}
			if migratedFrom == nil {
				localPick = pick
				break
			}
			if remotePick == nil {
				remotePick = pick
			}
		}
		chosen := localPick
		if chosen == nil {
			chosen = remotePick
		}
		if chosen == nil {
			out = noWork(pb.NoWorkReason_NO_WORK_REASON_NO_ELIGIBLE_JOB)
			return nil
		}
		j := chosen.job
		if j.Fence >= scheduler.MaxID {
			return scheduler.Precondition()
		}
		a = Attempt{Job: j.ID, Device: w.ID, Fence: j.Fence + 1, State: "OFFERED", Expires: now.Add(scheduler.OfferDuration), GPU: chosen.gpu, ResumeCheckpoint: j.CurrentCheckpoint, ProfileRevision: chosen.profileRev, ImageDigest: chosen.imageDigest, MigratedFromDevice: chosen.migratedFrom}
		if err = tx.QueryRow(ctx, "INSERT INTO attempts(job,device,fence,state,expires,selected_gpu_id,resume_checkpoint,profile_revision,image_digest,created_at,migrated_from_device) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) RETURNING id", a.Job, a.Device, a.Fence, a.State, a.Expires, a.GPU, a.ResumeCheckpoint, a.ProfileRevision, a.ImageDigest, now, a.MigratedFromDevice).Scan(&a.ID); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, "UPDATE jobs SET latest=$1,fence=$2,state='LEASED',pause_reason=NULL,unavailable_reason=NULL,updated_at=$3 WHERE id=$4", a.ID, a.Fence, now, j.ID); err != nil {
			return err
		}
		if a.MigratedFromDevice != nil && a.ResumeCheckpoint != nil {
			traceStr := ""
			if j.TraceID != nil {
				traceStr = *j.TraceID
			}
			pa := ""
			if j.ProjectAlias != nil {
				pa = *j.ProjectAlias
			}
			recordAuditEvent(ctx, tx, now, AuditInput{
				ActorType: "system", Owner: j.Owner, Subject: j.Subject,
				Action: "checkpoint.migrate", ResourceID: ID("J", j.ID), Outcome: "OFFERED",
				Detail:       ID("C", *a.ResumeCheckpoint) + " " + ID("W", *a.MigratedFromDevice) + " -> " + ID("W", w.ID),
				ProjectAlias: pa, SessionID: j.SessionID, TraceID: traceStr,
				Metadata: map[string]any{
					"source_device_id": ID("W", *a.MigratedFromDevice),
					"target_device_id": ID("W", w.ID),
					"checkpoint_id":    ID("C", *a.ResumeCheckpoint),
					"attempt_id":       ID("A", a.ID),
				},
			})
		}
		out, err = offer(ctx, tx, j, a, now)
		return err
	})
	return
}

// Reference validation precedes any requested state mutation. Expiry was
// reconciled at transaction entry, so closed latest attempts can be replayed.
func reference(ctx context.Context, tx pgx.Tx, now time.Time, w identity.Worker, r *pb.AttemptRef) (Job, Attempt, error) {
	var j Job
	var a Attempt
	if _, err := authorize(ctx, tx, now, w); err != nil {
		return j, a, err
	}
	if r == nil || r.FencingToken == 0 || r.FencingToken > scheduler.MaxID {
		return j, a, scheduler.Invalid()
	}
	jid, err := scheduler.ParseID(r.JobId, 'J')
	if err != nil {
		return j, a, err
	}
	aid, err := scheduler.ParseID(r.AttemptId, 'A')
	if err != nil {
		return j, a, err
	}
	a, err = scanAttempt(tx.QueryRow(ctx, "SELECT "+attemptFields+" FROM attempts WHERE id=$1 AND job=$2", aid, jid))
	if err != nil {
		return j, a, rowError(err)
	}
	if a.Device != w.ID {
		return j, a, scheduler.Denied()
	}
	j, err = scanJob(tx.QueryRow(ctx, "SELECT "+jobFields+" FROM jobs WHERE id=$1", jid))
	if err != nil {
		return j, a, err
	}
	if j.Latest == nil || *j.Latest != a.ID || uint64(a.Fence) != r.FencingToken {
		return j, a, scheduler.Precondition()
	}
	return j, a, nil
}

func (s *Store) Accept(ctx context.Context, w identity.Worker, r *pb.AcceptAttemptRequest) (out *pb.AcceptAttemptResponse, err error) {
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		j, a, err := reference(ctx, tx, now, w, r.GetAttempt())
		if err != nil {
			return err
		}
		if (a.GPU == nil && r.SelectedGpuId != nil) || (a.GPU != nil && r.GetSelectedGpuId() != *a.GPU) {
			return scheduler.Precondition()
		}
		if (a.ResumeCheckpoint == nil && r.ResumeCheckpointId != nil) || (a.ResumeCheckpoint != nil && r.GetResumeCheckpointId() != ID("C", *a.ResumeCheckpoint)) {
			return scheduler.Precondition()
		}
		if (j.SnapshotID == nil && r.SnapshotId != nil) || (j.SnapshotID != nil && r.GetSnapshotId() != ID("S", *j.SnapshotID)) {
			return scheduler.Precondition()
		}
		if (a.ProfileRevision == nil && r.ProfileRevision != nil) || (a.ProfileRevision != nil && r.GetProfileRevision() != *a.ProfileRevision) {
			return scheduler.Precondition()
		}
		if (a.ImageDigest == nil && r.ImageDigest != nil) || (a.ImageDigest != nil && r.GetImageDigest() != *a.ImageDigest) {
			return scheduler.Precondition()
		}
		if a.State == "RUNNING" {
			out = &pb.AcceptAttemptResponse{Grant: scheduler.Grant(a.Expires, now, scheduler.LeaseDuration), Replayed: true, PauseRequested: j.PauseRequested}
			return nil
		}
		if a.State != "OFFERED" {
			return scheduler.Precondition()
		}
		if j.CancelRequested {
			return scheduler.Precondition()
		}
		spec, err := scheduler.ParseSpec(j.Spec)
		if err != nil {
			return err
		}
		if j.Used >= int(spec.Retry.Max) {
			return scheduler.Precondition()
		}
		a.Expires = now.Add(scheduler.LeaseDuration)
		if _, err = tx.Exec(ctx, "UPDATE attempts SET state='RUNNING',expires=$1,started_at=$2 WHERE id=$3", a.Expires, now, a.ID); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, "UPDATE jobs SET state='RUNNING',used=used+1,updated_at=$1 WHERE id=$2", now, j.ID); err != nil {
			return err
		}
		if err = updateTelemetryOnAccept(ctx, tx, now, j, w.ID); err != nil {
			return err
		}
		traceStr := ""
		if j.TraceID != nil {
			traceStr = *j.TraceID
		}
		recordAuditEvent(ctx, tx, now, AuditInput{
			ActorType: "worker", Owner: j.Owner, Subject: j.Subject,
			Action: "attempt.accept", ResourceID: ID("J", j.ID), Outcome: "RUNNING",
			Detail: ID("A", a.ID) + " on " + ID("W", w.ID), SessionID: j.SessionID, TraceID: traceStr,
		})
		out = &pb.AcceptAttemptResponse{Grant: scheduler.Grant(a.Expires, now, scheduler.LeaseDuration), PauseRequested: j.PauseRequested}
		return nil
	})
	return
}

func (s *Store) Reject(ctx context.Context, w identity.Worker, r *pb.RejectAttemptRequest) (out *pb.RejectAttemptResponse, err error) {
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		j, a, err := reference(ctx, tx, now, w, r.GetAttempt())
		if err != nil {
			return err
		}
		if !r.GetConfirmedNeverLaunched() || r.Reason < 1 || r.Reason > 10 {
			return scheduler.Invalid()
		}
		if r.Detail != nil && !scheduler.ValidDetail(*r.Detail) {
			return scheduler.Invalid()
		}
		if r.Reason == pb.DeclineReason_DECLINE_REASON_CHECKPOINT_UNAVAILABLE && a.ResumeCheckpoint == nil {
			return scheduler.Invalid()
		}
		if r.Reason == pb.DeclineReason_DECLINE_REASON_STAGING_FAILED && j.SnapshotID == nil {
			return scheduler.Invalid()
		}
		if (r.Reason == pb.DeclineReason_DECLINE_REASON_RUNTIME_UNAVAILABLE || r.Reason == pb.DeclineReason_DECLINE_REASON_PROFILE_UNAVAILABLE) && a.ProfileRevision == nil {
			return scheduler.Invalid()
		}
		if a.State == "DECLINED" {
			sameDetail := (a.DeclineDetail == nil && r.Detail == nil) || (a.DeclineDetail != nil && r.Detail != nil && *a.DeclineDetail == *r.Detail)
			if a.Decline == nil || *a.Decline != int32(r.Reason) || !sameDetail {
				return scheduler.Conflict()
			}
			ackJob := "QUEUED"
			if a.AckJob != nil {
				ackJob = *a.AckJob
			}
			out = &pb.RejectAttemptResponse{Replayed: true, JobState: scheduler.JobState(ackJob), AttemptState: scheduler.AttemptState("DECLINED")}
			return nil
		}
		if a.State != "OFFERED" && a.State != "RUNNING" {
			return scheduler.Precondition()
		}
		if a.State == "RUNNING" {
			j.Used--
		}
		nextJobState := "QUEUED"
		var pauseReason *string
		var unavailable *string
		stagingFailures := j.StagingFailures
		var failureDetail *string
		var transition jobTransition
		if r.Reason == pb.DeclineReason_DECLINE_REASON_JOB_CANCELLED || j.CancelRequested {
			nextJobState = "CANCELLED"
			transition.ErrorCode = "CANCELLED_BEFORE_LAUNCH"
		} else if r.Reason == pb.DeclineReason_DECLINE_REASON_CHECKPOINT_UNAVAILABLE {
			nextJobState = "PAUSED"
			reason := "MANUAL"
			pauseReason = &reason
			if a.MigratedFromDevice == nil {
				detail := "CHECKPOINT_UNAVAILABLE"
				if r.Detail != nil {
					detail = *r.Detail
				}
				unavailable = &detail
			}
		} else if r.Reason == pb.DeclineReason_DECLINE_REASON_STAGING_FAILED || r.Reason == pb.DeclineReason_DECLINE_REASON_RUNTIME_UNAVAILABLE || r.Reason == pb.DeclineReason_DECLINE_REASON_PROFILE_UNAVAILABLE {
			stagingFailures++
			detail := r.Reason.String()[len("DECLINE_REASON_"):]
			if r.Detail != nil {
				detail = *r.Detail
			}
			if stagingFailures >= scheduler.MaxStagingFailures {
				nextJobState = "FAILED"
				failureDetail = &detail
				transition.ErrorCode = r.Reason.String()[len("DECLINE_REASON_"):]
			}
		} else if j.PauseRequested {
			nextJobState = "PAUSED"
			reason := "MANUAL"
			pauseReason = &reason
			// The attempt never launched, so no checkpoint commit counts this pause.
			transition.Interruption = "MANUAL"
		} else if r.Reason == pb.DeclineReason_DECLINE_REASON_LOCAL_POLICY {
			// LOCAL_POLICY is the Worker's owner-priority decline (owner activity,
			// emergency stop, or another local policy), so this approximates
			// owner-activity interruptions.
			transition.Interruption = "OWNER_ACTIVITY"
		}
		if _, err = tx.Exec(ctx, "UPDATE attempts SET state='DECLINED',decline=$1,decline_detail=$2,ack_job=$3,completed_at=$4 WHERE id=$5", int32(r.Reason), r.Detail, nextJobState, now, a.ID); err != nil {
			return err
		}
		if nextJobState == "CANCELLED" {
			_, err = tx.Exec(ctx, "UPDATE jobs SET state='CANCELLED',used=$1,cancellation_outcome='CANCELLED_BEFORE_LAUNCH',pause_requested=false,pause_requested_attempt=NULL,pause_reason=NULL WHERE id=$2", j.Used, j.ID)
		} else if nextJobState == "PAUSED" {
			_, err = tx.Exec(ctx, "UPDATE jobs SET state='PAUSED',used=$1,pause_reason=$2,unavailable_reason=$3,pause_requested=false,pause_requested_attempt=NULL WHERE id=$4", j.Used, pauseReason, unavailable, j.ID)
		} else if nextJobState == "FAILED" {
			_, err = tx.Exec(ctx, "UPDATE jobs SET state='FAILED',used=$1,staging_failures=$2,failure_detail=$3,pause_requested=false,pause_requested_attempt=NULL WHERE id=$4", j.Used, stagingFailures, failureDetail, j.ID)
		} else {
			_, err = tx.Exec(ctx, "UPDATE jobs SET state='QUEUED',used=$1,staging_failures=$2 WHERE id=$3", j.Used, stagingFailures, j.ID)
		}
		if err != nil {
			return err
		}
		if err = touchJobTransition(ctx, tx, now, j, nextJobState, transition); err != nil {
			return err
		}
		out = &pb.RejectAttemptResponse{JobState: scheduler.JobState(nextJobState), AttemptState: scheduler.AttemptState("DECLINED")}
		return nil
	})
	return
}

func (s *Store) Renew(ctx context.Context, w identity.Worker, r *pb.RenewLeaseRequest) (out *pb.RenewLeaseResponse, err error) {
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		j, a, err := reference(ctx, tx, now, w, r.GetAttempt())
		if err != nil {
			return err
		}
		sequence := r.RenewalSequence
		if (a.State != "RUNNING" && a.State != "CHECKPOINTING") || sequence == 0 {
			return scheduler.Precondition()
		}
		if sequence == a.Renewal {
			out = &pb.RenewLeaseResponse{Grant: scheduler.Grant(a.Expires, now, scheduler.LeaseDuration), RenewalSequence: sequence, Replayed: true, PauseRequested: j.PauseRequested, CancelRequested: j.CancelRequested}
			return nil
		}
		if uint64(sequence) != uint64(a.Renewal)+1 {
			return scheduler.Precondition()
		}
		a.Expires = now.Add(scheduler.LeaseDuration)
		if _, err = tx.Exec(ctx, "UPDATE attempts SET expires=$1,renewal=$2 WHERE id=$3", a.Expires, sequence, a.ID); err != nil {
			return err
		}
		out = &pb.RenewLeaseResponse{Grant: scheduler.Grant(a.Expires, now, scheduler.LeaseDuration), RenewalSequence: sequence, PauseRequested: j.PauseRequested, CancelRequested: j.CancelRequested}
		return nil
	})
	return
}

func (s *Store) BeginCheckpoint(ctx context.Context, w identity.Worker, r *pb.BeginCheckpointRequest) (out *pb.BeginCheckpointResponse, err error) {
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		j, a, err := reference(ctx, tx, now, w, r.GetAttempt())
		if err != nil {
			return err
		}
		if !scheduler.ValidPauseReason(r.Reason) {
			return scheduler.Invalid()
		}
		spec, err := scheduler.ParseSpec(j.Spec)
		if err != nil {
			return err
		}
		if spec.Checkpoint == nil {
			return scheduler.Precondition()
		}
		reason := scheduler.PauseReason(r.Reason)
		if j.PauseRequested {
			reason = "MANUAL"
		}
		if a.State == "CHECKPOINTING" {
			if reason == "MANUAL" && (a.PauseReason == nil || *a.PauseReason != "MANUAL") {
				if _, err = tx.Exec(ctx, "UPDATE attempts SET pause_reason='MANUAL' WHERE id=$1", a.ID); err != nil {
					return err
				}
				if _, err = tx.Exec(ctx, "UPDATE jobs SET pause_reason='MANUAL', updated_at=$1 WHERE id=$2", now, j.ID); err != nil {
					return err
				}
			}
			out = &pb.BeginCheckpointResponse{
				Grant:        scheduler.Grant(a.Expires, now, scheduler.LeaseDuration),
				JobState:     pb.JobState_JOB_STATE_CHECKPOINTING,
				AttemptState: pb.AttemptState_ATTEMPT_STATE_CHECKPOINTING,
				Replayed:     true,
			}
			return nil
		}
		if a.State != "RUNNING" || j.PauseCount >= scheduler.MaxPauseCycles {
			return scheduler.Precondition()
		}
		if _, err = tx.Exec(ctx, "UPDATE attempts SET state='CHECKPOINTING', pause_reason=$1 WHERE id=$2", reason, a.ID); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, "UPDATE jobs SET state='CHECKPOINTING', pause_reason=$1 WHERE id=$2", reason, j.ID); err != nil {
			return err
		}
		if err = touchJobTransition(ctx, tx, now, j, "CHECKPOINTING", jobTransition{}); err != nil {
			return err
		}
		out = &pb.BeginCheckpointResponse{
			Grant:        scheduler.Grant(a.Expires, now, scheduler.LeaseDuration),
			JobState:     pb.JobState_JOB_STATE_CHECKPOINTING,
			AttemptState: pb.AttemptState_ATTEMPT_STATE_CHECKPOINTING,
			Replayed:     false,
		}
		return nil
	})
	return
}

func (s *Store) CommitCheckpoint(ctx context.Context, w identity.Worker, r *pb.CommitCheckpointRequest) (out *pb.CommitCheckpointResponse, err error) {
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		j, a, err := reference(ctx, tx, now, w, r.GetAttempt())
		if err != nil {
			return err
		}
		if !r.GetConfirmedProcessExited() || !r.GetConfirmedFilesVerified() || !scheduler.ValidPauseReason(r.Reason) {
			return scheduler.Invalid()
		}
		if r.GetCheckpointUploadId() == "" && r.GetPortable() {
			return scheduler.Invalid()
		}
		spec, err := scheduler.ParseSpec(j.Spec)
		if err != nil {
			return err
		}
		if spec.Checkpoint == nil {
			return scheduler.Precondition()
		}
		if err = scheduler.ValidateCheckpointManifestForJob(spec, r.Manifest); err != nil {
			return err
		}
		canonical := proto.CloneOf(r)
		canonical.ProtoReflect().SetUnknown(nil)
		canonical.Attempt.ProtoReflect().SetUnknown(nil)
		canonical.Manifest.ProtoReflect().SetUnknown(nil)
		canonical.Timings = nil
		if a.State == "CHECKPOINTED" {
			var saved pb.CommitCheckpointRequest
			if err = proto.Unmarshal(a.CheckpointPayload, &saved); err != nil {
				return err
			}
			if !proto.Equal(&saved, canonical) {
				return scheduler.Conflict()
			}
			cp, err := loadCheckpoint(ctx, tx, *a.CommittedCheckpoint)
			if err != nil {
				return err
			}
			out = &pb.CommitCheckpointResponse{
				Replayed:     true,
				JobState:     pb.JobState_JOB_STATE_PAUSED,
				AttemptState: pb.AttemptState_ATTEMPT_STATE_CHECKPOINTED,
				Checkpoint:   cp.Proto(),
			}
			return nil
		}
		if a.State != "RUNNING" && a.State != "CHECKPOINTING" {
			return scheduler.Precondition()
		}
		if j.PauseCount >= scheduler.MaxPauseCycles || j.Used < 1 {
			return scheduler.Precondition()
		}
		nextGen := uint32(1)
		var prevProcessed uint64
		if j.CurrentCheckpoint != nil {
			prev, err := loadCheckpoint(ctx, tx, *j.CurrentCheckpoint)
			if err != nil {
				return err
			}
			if (prev.Device != w.ID && !(prev.StorageMode == "DURABLE_CONTROLLER" && prev.Portable)) || r.Manifest.ProcessedRecords < prev.ProcessedRecords {
				return scheduler.Precondition()
			}
			nextGen = prev.Generation + 1
			prevProcessed = prev.ProcessedRecords
		}
		if nextGen > scheduler.MaxPauseCycles {
			return scheduler.Precondition()
		}
		zeroProgress := 0
		if r.Manifest.ProcessedRecords == prevProcessed {
			zeroProgress = j.ZeroProgressPauses + 1
		}
		if zeroProgress > scheduler.MaxZeroProgressPauses {
			return scheduler.Precondition()
		}
		effectiveReason := scheduler.PauseReason(r.Reason)
		if j.PauseRequested || (a.PauseReason != nil && *a.PauseReason == "MANUAL") {
			effectiveReason = "MANUAL"
		}
		var devCapsRaw []byte
		if err := tx.QueryRow(ctx, "SELECT capabilities FROM devices WHERE id=$1", w.ID).Scan(&devCapsRaw); err != nil {
			return err
		}
		var sourceOSPtr, sourceArchPtr *string
		var sourceOSStr, sourceArchStr string
		if len(devCapsRaw) > 0 {
			var devCaps pb.Capabilities
			if proto.Unmarshal(devCapsRaw, &devCaps) == nil {
				if v := scheduler.OS(devCaps.Os); v == "WINDOWS" || v == "LINUX" {
					sourceOSStr = v
					sourceOSPtr = &sourceOSStr
				}
				if v := scheduler.Arch(devCaps.Architecture); v == "AMD64" || v == "ARM64" {
					sourceArchStr = v
					sourceArchPtr = &sourceArchStr
				}
			}
		}
		var durable *preparedDurableCheckpoint
		storageMode := "LOCAL_ONLY"
		portable := false
		var manifestJSON []byte
		var cpExpires *time.Time
		if r.GetCheckpointUploadId() != "" {
			durable, err = s.prepareDurableCheckpointOnCommit(ctx, tx, now, j, a, w.ID, nextGen, r)
			if err != nil {
				return err
			}
			storageMode = "DURABLE_CONTROLLER"
			portable = durable.portable
			manifestJSON = durable.manifestJSON
			exp := durable.expiresAt
			cpExpires = &exp
		}
		payload, err := proto.Marshal(canonical)
		if err != nil {
			return err
		}
		cp := Checkpoint{
			Job:              j.ID,
			Attempt:          a.ID,
			Device:           w.ID,
			Generation:       nextGen,
			FormatVersion:    r.Manifest.FormatVersion,
			RuntimeVersion:   r.Manifest.RuntimeVersion,
			ProcessedRecords: r.Manifest.ProcessedRecords,
			TotalRecords:     r.Manifest.TotalRecords,
			InputDigest:      r.Manifest.InputDigest,
			ManifestDigest:   r.Manifest.ManifestDigest,
			SegmentCount:     r.Manifest.SegmentCount,
			TotalBytes:       r.Manifest.TotalBytes,
			PauseReason:      effectiveReason,
			CreatedAt:        now,
			StorageMode:      storageMode,
			Portable:         portable,
			SourceOS:         sourceOSStr,
			SourceArch:       sourceArchStr,
			ManifestJSON:     manifestJSON,
			ExpiresAt:        cpExpires,
		}
		err = tx.QueryRow(ctx, `INSERT INTO checkpoints(
			job,attempt,device,generation,format_version,runtime_version,
			processed_records,total_records,input_digest,manifest_digest,
			segment_count,total_bytes,pause_reason,created_at,
			storage_mode,portable,source_os,source_arch,manifest_json,expires_at
		) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20) RETURNING id`,
			cp.Job, cp.Attempt, cp.Device, cp.Generation, cp.FormatVersion, cp.RuntimeVersion,
			cp.ProcessedRecords, cp.TotalRecords, cp.InputDigest, cp.ManifestDigest,
			cp.SegmentCount, cp.TotalBytes, cp.PauseReason, cp.CreatedAt,
			cp.StorageMode, cp.Portable, sourceOSPtr, sourceArchPtr, cp.ManifestJSON, cp.ExpiresAt,
		).Scan(&cp.ID)
		if err != nil {
			return err
		}
		if durable != nil {
			if err := attachDurableCheckpointOnCommit(ctx, tx, cp.ID, j.Owner, j.Subject, durable); err != nil {
				return err
			}
			cp.DurableBlobCount = durable.blobCount
			cp.DurableBytes = durable.durableBytes
		}
		stageMS, runMS, cpMS := attemptTimings(r.Timings)
		if _, err = tx.Exec(ctx, "UPDATE attempts SET state='CHECKPOINTED', committed_checkpoint=$1, pause_reason=$2, checkpoint_payload=$3, ack_job='PAUSED', completed_at=$4, staging_ms=$5, runtime_ms=$6, checkpoint_ms=$7 WHERE id=$8",
			cp.ID, effectiveReason, payload, now, stageMS, runMS, cpMS, a.ID); err != nil {
			return err
		}
		// Atomically update checkpoint pointer, refund current execution charge once,
		// clear pending pause flag, and release live slot indexes.
		if _, err = tx.Exec(ctx, `UPDATE jobs SET state='PAUSED', used=used-1, current_checkpoint=$1,
			pause_reason=$2, pause_requested=false, pause_requested_attempt=NULL,
			pause_count=pause_count+1, zero_progress_pauses=$3, unavailable_reason=NULL, updated_at=$4
			WHERE id=$5`,
			cp.ID, effectiveReason, zeroProgress, now, j.ID); err != nil {
			return err
		}
		if err = updateTelemetryOnCheckpoint(ctx, tx, now, j, w.ID, effectiveReason, cp.ProcessedRecords, cp.TotalRecords, r.Timings); err != nil {
			return err
		}
		traceStr := ""
		if j.TraceID != nil {
			traceStr = *j.TraceID
		}
		recordAuditEvent(ctx, tx, now, AuditInput{
			ActorType: "worker", Owner: j.Owner, Subject: j.Subject,
			Action: "checkpoint.commit", ResourceID: ID("J", j.ID), Outcome: effectiveReason,
			Detail: ID("C", cp.ID), SessionID: j.SessionID, TraceID: traceStr,
			Metadata: map[string]any{
				"processed_records": cp.ProcessedRecords,
				"total_records":     cp.TotalRecords,
				"generation":        cp.Generation,
				"storage_mode":      cp.StorageMode,
				"portable":          cp.Portable,
			},
		})
		out = &pb.CommitCheckpointResponse{
			Replayed:     false,
			JobState:     pb.JobState_JOB_STATE_PAUSED,
			AttemptState: pb.AttemptState_ATTEMPT_STATE_CHECKPOINTED,
			Checkpoint:   cp.Proto(),
		}
		return nil
	})
	return
}

func (s *Store) Report(ctx context.Context, w identity.Worker, r *pb.ReportResultRequest) (out *pb.ReportResultResponse, err error) {
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		j, a, err := reference(ctx, tx, now, w, r.GetAttempt())
		if err != nil {
			return err
		}
		if err = scheduler.ValidateResult(r.Result); err != nil {
			return err
		}
		// The v1 replay identity consists of the documented fields. Ignore
		// unknown wire fields, which have no v1 execution semantics.
		result := proto.CloneOf(r.Result)
		result.ProtoReflect().SetUnknown(nil)
		result.Stdout.ProtoReflect().SetUnknown(nil)
		result.Stderr.ProtoReflect().SetUnknown(nil)
		for _, art := range result.Artifacts {
			art.ProtoReflect().SetUnknown(nil)
		}
		if a.Result != nil {
			var saved pb.Result
			if err = proto.Unmarshal(a.Result, &saved); err != nil {
				return err
			}
			if !proto.Equal(&saved, result) {
				return scheduler.Conflict()
			}
			out = &pb.ReportResultResponse{Replayed: true, JobState: scheduler.JobState(*a.AckJob), AttemptState: scheduler.AttemptState(a.State)}
			return nil
		}
		if a.State != "RUNNING" && a.State != "CHECKPOINTING" {
			return scheduler.Precondition()
		}
		spec, err := scheduler.ParseSpec(j.Spec)
		if err != nil {
			return err
		}
		// Verify every referenced artifact belongs to this (job, attempt) and
		// matches its staged immutable record. Enforce required outputs for
		// successful inventory runs so a failed upload cannot mark the job SUCCEEDED.
		var committedArtifactIDs []int64
		hasInventoryJSON := false
		hasTestReportJSON := false
		for _, art := range result.Artifacts {
			artID, err := scheduler.ParseID(art.ArtifactId, 'R')
			if err != nil {
				return scheduler.Invalid()
			}
			var dbName, dbMedia, dbSHA string
			var dbSize int64
			err = tx.QueryRow(ctx, "SELECT name, media_type, size, sha256 FROM artifacts WHERE id=$1 AND job=$2 AND attempt=$3", artID, j.ID, a.ID).Scan(&dbName, &dbMedia, &dbSize, &dbSHA)
			if err != nil {
				return scheduler.Precondition()
			}
			if dbName != art.Name || dbMedia != art.MediaType || uint64(dbSize) != art.Size || dbSHA != art.Sha256 {
				return scheduler.Precondition()
			}
			if dbName == "inventory.json" {
				hasInventoryJSON = true
			}
			if dbName == "test-report.json" {
				hasTestReportJSON = true
			}
			committedArtifactIDs = append(committedArtifactIDs, artID)
		}
		jobState, attemptState := "SUCCEEDED", "SUCCEEDED"
		var cancelOutcome *string
		ownerActivityStop := false
		if r.Result.Outcome == pb.ResultOutcome_RESULT_OUTCOME_CANCELLED {
			jobState, attemptState = "CANCELLED", "CANCELLED"
			co := "TERMINATION_CONFIRMED"
			cancelOutcome = &co
		} else if r.Result.Outcome != pb.ResultOutcome_RESULT_OUTCOME_EXITED || r.Result.GetExitCode() != 0 {
			attemptState = "FAILED"
			if j.CancelRequested {
				// Never retry a cancelled job even if the attempt reported non-zero/stop/timeout.
				jobState = "CANCELLED"
				co := "TERMINATION_CONFIRMED"
				cancelOutcome = &co
			} else if r.Result.Outcome == pb.ResultOutcome_RESULT_OUTCOME_LOCAL_STOP && r.Result.GetLocalStopReason() == "OWNER_ACTIVITY" {
				// Owner-activity preemption (mouse/keyboard touch) protects the local
				// owner without penalizing the user's job: requeue automatically and
				// refund the execution attempt budget regardless of retry_policy.
				ownerActivityStop = true
				jobState = "QUEUED"
			} else {
				jobState = scheduler.AfterFailure(spec, j.Used, false)
			}
		} else {
			if spec.Command == "inventory" && !hasInventoryJSON {
				return scheduler.Invalid()
			}
			if spec.Command == scheduler.ProfileIDGoTest && !hasTestReportJSON {
				return scheduler.Invalid()
			}
			if j.CancelRequested {
				co := "COMPLETED_BEFORE_CANCEL"
				cancelOutcome = &co
			}
		}
		if len(committedArtifactIDs) > 0 {
			exp := now.Add(s.storage.ArtifactTTL)
			for _, artID := range committedArtifactIDs {
				if _, err = tx.Exec(ctx, "UPDATE artifacts SET committed=true, expires_at=$1 WHERE id=$2", exp, artID); err != nil {
					return err
				}
				if _, err = tx.Exec(ctx, "UPDATE artifact_uploads SET state='COMMITTED' WHERE artifact_id=$1", artID); err != nil {
					return err
				}
			}
		}
		payload, err := proto.Marshal(result)
		if err != nil {
			return err
		}
		stageMS, runMS, cpMS := attemptTimings(r.Timings)
		if r.Timings == nil && a.StartedAt != nil {
			runMS = max(now.Sub(*a.StartedAt).Milliseconds(), 0)
		}
		if _, err = tx.Exec(ctx, "UPDATE attempts SET state=$1,result=$2,ack_job=$3,completed_at=$4,staging_ms=$5,runtime_ms=$6,checkpoint_ms=$7 WHERE id=$8", attemptState, payload, jobState, now, stageMS, runMS, cpMS, a.ID); err != nil {
			return err
		}
		var completedAt *time.Time
		if jobState == "SUCCEEDED" || jobState == "FAILED" || jobState == "LOST" || jobState == "CANCELLED" {
			completedAt = &now
		}
		if ownerActivityStop {
			j.Used = max(j.Used-1, 0)
			if _, err = tx.Exec(ctx, "UPDATE jobs SET state=$1,used=GREATEST(0, used-1),pause_requested=false,pause_requested_attempt=NULL,pause_reason=NULL,failure_detail=$2,cancellation_outcome=COALESCE($3, cancellation_outcome),updated_at=$4,completed_at=COALESCE($5, completed_at) WHERE id=$6", jobState, result.FailureDetail, cancelOutcome, now, completedAt, j.ID); err != nil {
				return err
			}
		} else {
			if _, err = tx.Exec(ctx, "UPDATE jobs SET state=$1,pause_requested=false,pause_requested_attempt=NULL,pause_reason=NULL,failure_detail=$2,cancellation_outcome=COALESCE($3, cancellation_outcome),updated_at=$4,completed_at=COALESCE($5, completed_at) WHERE id=$6", jobState, result.FailureDetail, cancelOutcome, now, completedAt, j.ID); err != nil {
				return err
			}
		}
		if err = updateTelemetryOnReport(ctx, tx, now, j, a, jobState, r.Result.Outcome, ownerActivityStop, r.Timings); err != nil {
			return err
		}
		traceStr := ""
		if j.TraceID != nil {
			traceStr = *j.TraceID
		}
		pa := ""
		if j.ProjectAlias != nil {
			pa = *j.ProjectAlias
		}
		recordAuditEvent(ctx, tx, now, AuditInput{
			ActorType: "worker", Owner: j.Owner, Subject: j.Subject,
			Action: "attempt.report", ResourceID: ID("J", j.ID), Outcome: jobState,
			Detail: ID("A", a.ID) + " " + attemptState, ProjectAlias: pa, SessionID: j.SessionID, TraceID: traceStr,
		})
		if cancelOutcome != nil {
			recordAuditEvent(ctx, tx, now, AuditInput{
				ActorType: "worker", Owner: j.Owner, Subject: j.Subject,
				Action: "job.cancel_resolved", ResourceID: ID("J", j.ID), Outcome: *cancelOutcome,
				Detail: ID("A", a.ID), ProjectAlias: pa, SessionID: j.SessionID, TraceID: traceStr,
			})
		}
		if len(committedArtifactIDs) > 0 {
			recordAuditEvent(ctx, tx, now, AuditInput{
				ActorType: "worker", Owner: j.Owner, Subject: j.Subject,
				Action: "artifacts.commit_with_result", ResourceID: ID("A", a.ID), Outcome: attemptState,
				ProjectAlias: pa, SessionID: j.SessionID, TraceID: traceStr,
			})
		}
		out = &pb.ReportResultResponse{JobState: scheduler.JobState(jobState), AttemptState: scheduler.AttemptState(attemptState)}
		return nil
	})
	return
}
