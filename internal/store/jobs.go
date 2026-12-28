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
	ID     int64
	State  string
	Spec   []byte
	Used   int
	Latest *int64
	Fence  int64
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
}

const jobFields = "id,state,spec,used,latest,fence"
const attemptFields = "id,job,device,fence,state,expires,renewal,decline,result,ack_job,selected_gpu_id"

func scanJob(row pgx.Row) (Job, error) {
	var j Job
	err := row.Scan(&j.ID, &j.State, &j.Spec, &j.Used, &j.Latest, &j.Fence)
	return j, err
}
func scanAttempt(row pgx.Row) (Attempt, error) {
	var a Attempt
	err := row.Scan(&a.ID, &a.Job, &a.Device, &a.Fence, &a.State, &a.Expires, &a.Renewal, &a.Decline, &a.Result, &a.AckJob, &a.GPU)
	return a, err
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
		err = tx.QueryRow(ctx, "INSERT INTO jobs(owner,subject,submission_key,spec,fingerprint) VALUES($1,$2,$3,$4,$5) RETURNING id", owner, subject, key, canonical, Digest(string(canonical))).Scan(&n)
		id = ID("J", n)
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
		if a.Decline != nil {
			attempt["decline_reason"] = pb.DeclineReason(*a.Decline).String()[len("DECLINE_REASON_"):]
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
			attempt["result"] = result
		}
		out["latest_attempt"] = attempt
		return nil
	})
	return
}

func reconcile(ctx context.Context, tx pgx.Tx, now time.Time) error {
	rows, err := tx.Query(ctx, "SELECT "+attemptFields+" FROM attempts WHERE state IN ('OFFERED','RUNNING') AND expires <= $1 ORDER BY id", now)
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
		jobState, attemptState := "QUEUED", "EXPIRED"
		if a.State == "RUNNING" {
			spec, err := scheduler.ParseSpec(job.Spec)
			if err != nil {
				return err
			}
			jobState, attemptState = scheduler.AfterFailure(spec, job.Used, true), "LOST"
		}
		if _, err = tx.Exec(ctx, "UPDATE attempts SET state=$1 WHERE id=$2", attemptState, a.ID); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, "UPDATE jobs SET state=$1 WHERE id=$2", jobState, a.Job); err != nil {
			return err
		}
	}
	return nil
}
