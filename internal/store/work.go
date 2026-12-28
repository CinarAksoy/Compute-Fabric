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
func offer(j Job, a Attempt, now time.Time) (*pb.ClaimWorkResponse, error) {
	spec, err := scheduler.ParseSpec(j.Spec)
	if err != nil {
		return nil, err
	}
	return &pb.ClaimWorkResponse{Assignment: &pb.ClaimWorkResponse_Offer{Offer: &pb.WorkOffer{
		Attempt: &pb.AttemptRef{JobId: ID("J", j.ID), AttemptId: ID("A", a.ID), FencingToken: uint64(a.Fence)},
		Job:     spec.Proto(), Offer: scheduler.Grant(a.Expires, now, scheduler.OfferDuration), SelectedGpuId: a.GPU}}}, nil
}
func (s *Store) Claim(ctx context.Context, w identity.Worker, r *pb.ClaimWorkRequest) (out *pb.ClaimWorkResponse, err error) {
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		d, err := authorize(ctx, tx, now, w)
		if err != nil {
			return err
		}
		if r.GetGpuVersion() > scheduler.GPUVersion {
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
		a, err := scanAttempt(tx.QueryRow(ctx, "SELECT "+attemptFields+" FROM attempts WHERE device=$1 AND state IN ('OFFERED','RUNNING')", w.ID))
		if err == nil {
			if a.State == "RUNNING" || (a.GPU != nil && r.GetGpuVersion() != scheduler.GPUVersion) {
				out = noWork(pb.NoWorkReason_NO_WORK_REASON_SLOT_BUSY)
				return nil
			}
			j, err := scanJob(tx.QueryRow(ctx, "SELECT "+jobFields+" FROM jobs WHERE id=$1", a.Job))
			if err != nil {
				return err
			}
			out, err = offer(j, a, now)
			return err
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		var caps pb.Capabilities
		if err = proto.Unmarshal(d.Capabilities, &caps); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, "SELECT "+jobFields+" FROM jobs WHERE owner=$1 AND state='QUEUED' ORDER BY id", d.Owner)
		if err != nil {
			return err
		}
		var chosen *Job
		var selected *string
		for rows.Next() {
			j, err := scanJob(rows)
			if err != nil {
				rows.Close()
				return err
			}
			spec, err := scheduler.ParseSpec(j.Spec)
			if err != nil {
				rows.Close()
				return err
			}
			if gpu, eligible := scheduler.SelectDevice(spec.Proto(), &caps, r.GetGpuVersion(), now.Sub(*d.Heartbeat), ""); eligible {
				chosen = &j
				if gpu != "" {
					selected = &gpu
				}
				break
			}
		}
		rows.Close()
		if err = rows.Err(); err != nil {
			return err
		}
		if chosen == nil {
			out = noWork(pb.NoWorkReason_NO_WORK_REASON_NO_ELIGIBLE_JOB)
			return nil
		}
		j := *chosen
		if j.Fence >= scheduler.MaxID {
			return scheduler.Precondition()
		}
		a = Attempt{Job: j.ID, Device: w.ID, Fence: j.Fence + 1, State: "OFFERED", Expires: now.Add(scheduler.OfferDuration), GPU: selected}
		if err = tx.QueryRow(ctx, "INSERT INTO attempts(job,device,fence,state,expires,selected_gpu_id) VALUES($1,$2,$3,$4,$5,$6) RETURNING id", a.Job, a.Device, a.Fence, a.State, a.Expires, a.GPU).Scan(&a.ID); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, "UPDATE jobs SET latest=$1,fence=$2,state='LEASED' WHERE id=$3", a.ID, a.Fence, j.ID); err != nil {
			return err
		}
		out, err = offer(j, a, now)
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
		if a.State == "RUNNING" {
			out = &pb.AcceptAttemptResponse{Grant: scheduler.Grant(a.Expires, now, scheduler.LeaseDuration), Replayed: true}
			return nil
		}
		if a.State != "OFFERED" {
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
		if _, err = tx.Exec(ctx, "UPDATE attempts SET state='RUNNING',expires=$1 WHERE id=$2", a.Expires, a.ID); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, "UPDATE jobs SET state='RUNNING',used=used+1 WHERE id=$1", j.ID); err != nil {
			return err
		}
		out = &pb.AcceptAttemptResponse{Grant: scheduler.Grant(a.Expires, now, scheduler.LeaseDuration)}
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
		if !r.GetConfirmedNeverLaunched() || r.Reason < 1 || r.Reason > 5 {
			return scheduler.Invalid()
		}
		out = &pb.RejectAttemptResponse{JobState: scheduler.JobState("QUEUED"), AttemptState: scheduler.AttemptState("DECLINED")}
		if a.State == "DECLINED" {
			if a.Decline == nil || *a.Decline != int32(r.Reason) {
				return scheduler.Conflict()
			}
			out.Replayed = true
			return nil
		}
		if a.State != "OFFERED" && a.State != "RUNNING" {
			return scheduler.Precondition()
		}
		if a.State == "RUNNING" {
			j.Used--
		}
		if _, err = tx.Exec(ctx, "UPDATE attempts SET state='DECLINED',decline=$1,ack_job='QUEUED' WHERE id=$2", int32(r.Reason), a.ID); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, "UPDATE jobs SET state='QUEUED',used=$1 WHERE id=$2", j.Used, j.ID)
		return err
	})
	return
}
func (s *Store) Renew(ctx context.Context, w identity.Worker, r *pb.RenewLeaseRequest) (out *pb.RenewLeaseResponse, err error) {
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		_, a, err := reference(ctx, tx, now, w, r.GetAttempt())
		if err != nil {
			return err
		}
		sequence := r.RenewalSequence
		if a.State != "RUNNING" || sequence == 0 {
			return scheduler.Precondition()
		}
		if sequence == a.Renewal {
			out = &pb.RenewLeaseResponse{Grant: scheduler.Grant(a.Expires, now, scheduler.LeaseDuration), RenewalSequence: sequence, Replayed: true}
			return nil
		}
		if uint64(sequence) != uint64(a.Renewal)+1 {
			return scheduler.Precondition()
		}
		a.Expires = now.Add(scheduler.LeaseDuration)
		if _, err = tx.Exec(ctx, "UPDATE attempts SET expires=$1,renewal=$2 WHERE id=$3", a.Expires, sequence, a.ID); err != nil {
			return err
		}
		out = &pb.RenewLeaseResponse{Grant: scheduler.Grant(a.Expires, now, scheduler.LeaseDuration), RenewalSequence: sequence}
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
		if a.State != "RUNNING" {
			return scheduler.Precondition()
		}
		jobState, attemptState := "SUCCEEDED", "SUCCEEDED"
		if r.Result.Outcome != pb.ResultOutcome_RESULT_OUTCOME_EXITED || r.Result.GetExitCode() != 0 {
			spec, err := scheduler.ParseSpec(j.Spec)
			if err != nil {
				return err
			}
			jobState, attemptState = scheduler.AfterFailure(spec, j.Used, false), "FAILED"
		}
		payload, err := proto.Marshal(result)
		if err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, "UPDATE attempts SET state=$1,result=$2,ack_job=$3 WHERE id=$4", attemptState, payload, jobState, a.ID); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, "UPDATE jobs SET state=$1 WHERE id=$2", jobState, j.ID); err != nil {
			return err
		}
		out = &pb.ReportResultResponse{JobState: scheduler.JobState(jobState), AttemptState: scheduler.AttemptState(attemptState)}
		return nil
	})
	return
}
