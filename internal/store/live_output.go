package store

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/identity"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	maxLiveOutputChunkBytes = 32768
	maxLiveOutputJobBytes   = 2 << 20 // 2 MiB rolling buffer per job
	maxLiveOutputJobs       = 128
	maxLiveOutputWait       = 10 * time.Second
	attemptAuthCacheTTL     = 10 * time.Second
)

type LiveOutputChunk struct {
	Seq       uint64 `json:"seq"`
	AttemptID string `json:"attempt_id"`
	Stream    string `json:"stream"`
	Data      []byte `json:"data"`
}

type LiveOutputPage struct {
	JobID          string            `json:"job_id"`
	Chunks         []LiveOutputChunk `json:"chunks"`
	NextSeq        uint64            `json:"next_seq"`
	Dropped        bool              `json:"dropped,omitempty"`
	OutputWithheld bool              `json:"output_withheld,omitempty"`
}

type attemptAuthKey struct {
	workerID     int64
	jobID        int64
	attemptID    int64
	fencingToken int64
}

type jobOutputBuffer struct {
	chunks     []LiveOutputChunk
	totalBytes int
	nextSeq    uint64
	minSeq     uint64
	notify     chan struct{}
	updatedAt  time.Time
}

type liveOutputHub struct {
	mu       sync.Mutex
	jobs     map[string]*jobOutputBuffer
	authOKAt map[attemptAuthKey]time.Time
}

func newLiveOutputHub() *liveOutputHub {
	return &liveOutputHub{
		jobs:     make(map[string]*jobOutputBuffer),
		authOKAt: make(map[attemptAuthKey]time.Time),
	}
}

func (s *Store) liveHub() *liveOutputHub {
	s.liveMu.Lock()
	defer s.liveMu.Unlock()
	if s.liveOutput == nil {
		s.liveOutput = newLiveOutputHub()
	}
	return s.liveOutput
}

func (h *liveOutputHub) append(jobID, attemptID, stream string, data []byte) {
	if len(data) == 0 {
		return
	}
	cp := make([]byte, len(data))
	copy(cp, data)

	h.mu.Lock()
	defer h.mu.Unlock()

	buf, ok := h.jobs[jobID]
	if !ok {
		if len(h.jobs) >= maxLiveOutputJobs {
			var oldestKey string
			var oldestTime time.Time
			for k, b := range h.jobs {
				if oldestKey == "" || b.updatedAt.Before(oldestTime) {
					oldestKey = k
					oldestTime = b.updatedAt
				}
			}
			if oldestKey != "" {
				delete(h.jobs, oldestKey)
			}
		}
		buf = &jobOutputBuffer{
			nextSeq: 1,
			minSeq:  1,
			notify:  make(chan struct{}),
		}
		h.jobs[jobID] = buf
	}

	seq := buf.nextSeq
	buf.nextSeq++
	buf.chunks = append(buf.chunks, LiveOutputChunk{
		Seq:       seq,
		AttemptID: attemptID,
		Stream:    stream,
		Data:      cp,
	})
	buf.totalBytes += len(cp)
	buf.updatedAt = time.Now()

	for buf.totalBytes > maxLiveOutputJobBytes && len(buf.chunks) > 1 {
		buf.totalBytes -= len(buf.chunks[0].Data)
		buf.chunks = buf.chunks[1:]
		buf.minSeq = buf.chunks[0].Seq
	}

	close(buf.notify)
	buf.notify = make(chan struct{})
}

func (h *liveOutputHub) read(ctx context.Context, jobID string, after uint64, wait time.Duration) LiveOutputPage {
	if wait > maxLiveOutputWait {
		wait = maxLiveOutputWait
	}
	deadline := time.Now().Add(wait)
	for {
		h.mu.Lock()
		buf, ok := h.jobs[jobID]
		if !ok {
			// Ensure a buffer exists so we can wait for the first chunk.
			buf = &jobOutputBuffer{
				nextSeq:   1,
				minSeq:    1,
				notify:    make(chan struct{}),
				updatedAt: time.Now(),
			}
			if len(h.jobs) < maxLiveOutputJobs {
				h.jobs[jobID] = buf
			}
		}
		var out []LiveOutputChunk
		for _, ch := range buf.chunks {
			if ch.Seq > after {
				out = append(out, ch)
			}
		}
		dropped := after > 0 && buf.minSeq > after+1 && len(buf.chunks) > 0
		nextSeq := after
		if len(out) > 0 {
			nextSeq = out[len(out)-1].Seq
		} else if buf.nextSeq > 1 && after < buf.nextSeq-1 {
			nextSeq = buf.nextSeq - 1
		}
		notifyCh := buf.notify
		h.mu.Unlock()

		if len(out) > 0 || wait <= 0 {
			if out == nil {
				out = []LiveOutputChunk{}
			}
			return LiveOutputPage{
				JobID:   jobID,
				Chunks:  out,
				NextSeq: nextSeq,
				Dropped: dropped,
			}
		}

		remaining := time.Until(deadline)
		if remaining <= 0 {
			return LiveOutputPage{
				JobID:   jobID,
				Chunks:  []LiveOutputChunk{},
				NextSeq: nextSeq,
				Dropped: dropped,
			}
		}
		timer := time.NewTimer(remaining)
		select {
		case <-notifyCh:
			timer.Stop()
		case <-timer.C:
			return LiveOutputPage{
				JobID:   jobID,
				Chunks:  []LiveOutputChunk{},
				NextSeq: nextSeq,
				Dropped: dropped,
			}
		case <-ctx.Done():
			timer.Stop()
			return LiveOutputPage{
				JobID:   jobID,
				Chunks:  []LiveOutputChunk{},
				NextSeq: nextSeq,
				Dropped: dropped,
			}
		}
	}
}

func (s *Store) AppendLiveOutput(ctx context.Context, w identity.Worker, jobIDStr, attemptIDStr string, fencingToken uint64, stream string, data []byte) error {
	if stream != "stdout" && stream != "stderr" {
		return scheduler.Invalid()
	}
	if len(data) == 0 {
		return nil
	}
	if len(data) > maxLiveOutputChunkBytes {
		return scheduler.Invalid()
	}
	jobID, err := scheduler.ParseID(jobIDStr, 'J')
	if err != nil {
		return scheduler.Invalid()
	}
	attemptID, err := scheduler.ParseID(attemptIDStr, 'A')
	if err != nil {
		return scheduler.Invalid()
	}
	if fencingToken < 1 || fencingToken > scheduler.MaxID {
		return scheduler.Invalid()
	}

	hub := s.liveHub()
	key := attemptAuthKey{
		workerID:     w.ID,
		jobID:        jobID,
		attemptID:    attemptID,
		fencingToken: int64(fencingToken),
	}

	hub.mu.Lock()
	cachedAt, cached := hub.authOKAt[key]
	hub.mu.Unlock()

	if !cached || time.Since(cachedAt) > attemptAuthCacheTTL {
		ref := &pb.AttemptRef{
			JobId:        jobIDStr,
			AttemptId:    attemptIDStr,
			FencingToken: fencingToken,
		}
		err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
			_, a, rerr := reference(ctx, tx, now, w, ref)
			if rerr != nil {
				return rerr
			}
			if (a.State != "RUNNING" && a.State != "CHECKPOINTING") || !now.Before(a.Expires) {
				return status.Error(codes.FailedPrecondition, "attempt is not active")
			}
			return nil
		})
		if err != nil {
			return err
		}
		hub.mu.Lock()
		if len(hub.authOKAt) > 256 {
			hub.authOKAt = make(map[attemptAuthKey]time.Time)
		}
		hub.authOKAt[key] = time.Now()
		hub.mu.Unlock()
	}

	hub.append(jobIDStr, attemptIDStr, stream, data)
	return nil
}

func (s *Store) ReadLiveOutput(ctx context.Context, caller identity.Caller, jobID int64, after uint64, wait time.Duration) (LiveOutputPage, error) {
	var jobSubject string
	err := s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		var qerr error
		if caller.CanInspectAnyJob() {
			qerr = tx.QueryRow(ctx, "SELECT subject FROM jobs WHERE id=$1 AND owner=$2", jobID, caller.Owner).Scan(&jobSubject)
		} else {
			qerr = tx.QueryRow(ctx, "SELECT subject FROM jobs WHERE id=$1 AND owner=$2 AND subject=$3", jobID, caller.Owner, caller.Subject).Scan(&jobSubject)
		}
		if errors.Is(qerr, pgx.ErrNoRows) {
			return missing()
		}
		return qerr
	})
	if err != nil {
		return LiveOutputPage{}, err
	}
	jobIDStr := ID("J", jobID)
	canReadOutput := caller.CanAdminJobs() || (jobSubject == caller.Subject && caller.Has("jobs:read"))
	if !canReadOutput {
		return LiveOutputPage{
			JobID:          jobIDStr,
			Chunks:         []LiveOutputChunk{},
			NextSeq:        after,
			OutputWithheld: true,
		}, nil
	}
	return s.liveHub().read(ctx, jobIDStr, after, wait), nil
}
