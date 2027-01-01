package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/client"
)

func TestFormatLiveJobBannerOwnerActivityRequeue(t *testing.T) {
	running := &client.JobDetail{
		JobID: "J1",
		State: "RUNNING",
		LatestAttempt: &client.AttemptDetail{
			AttemptID: "A1",
			WorkerID:  "W1",
			State:     "RUNNING",
		},
	}
	if got := formatLiveJobBanner(running); got != "[J1] RUNNING (attempt A1 on W1)" {
		t.Fatalf("running banner = %q", got)
	}

	requeued := &client.JobDetail{
		JobID: "J1",
		State: "QUEUED",
		LatestAttempt: &client.AttemptDetail{
			AttemptID: "A1",
			WorkerID:  "W1",
			State:     "FAILED",
			Result: &client.JobResult{
				Outcome:         "LOCAL_STOP",
				LocalStopReason: "OWNER_ACTIVITY",
			},
		},
		SchedulingStatus: &client.SchedulingStatus{
			Code:    "NO_READY_WORKER",
			Message: "worker busy with owner activity",
		},
	}
	got := formatLiveJobBanner(requeued)
	if !strings.Contains(got, "[J1] QUEUED") || !strings.Contains(got, "OWNER_ACTIVITY") || !strings.Contains(got, "NO_READY_WORKER") {
		t.Fatalf("requeued banner missing expected context: %q", got)
	}
}

func TestWaitAndStreamJobWaitsThroughOwnerActivityRequeue(t *testing.T) {
	dir := t.TempDir()
	caPath, caCert, caKey := writeTestCA(t, dir)

	exitZero := int32(0)
	states := []*client.JobDetail{
		{
			JobID: "J1",
			State: "RUNNING",
			LatestAttempt: &client.AttemptDetail{
				AttemptID: "A1",
				WorkerID:  "W1",
				State:     "RUNNING",
			},
		},
		{
			JobID: "J1",
			State: "QUEUED",
			LatestAttempt: &client.AttemptDetail{
				AttemptID: "A1",
				WorkerID:  "W1",
				State:     "FAILED",
				Result: &client.JobResult{
					Outcome:         "LOCAL_STOP",
					LocalStopReason: "OWNER_ACTIVITY",
				},
			},
		},
		{
			JobID: "J1",
			State: "RUNNING",
			LatestAttempt: &client.AttemptDetail{
				AttemptID: "A2",
				WorkerID:  "W1",
				State:     "RUNNING",
			},
		},
		{
			JobID: "J1",
			State: "SUCCEEDED",
			LatestAttempt: &client.AttemptDetail{
				AttemptID: "A2",
				WorkerID:  "W1",
				State:     "SUCCEEDED",
				Result: &client.JobResult{
					Outcome:  "EXITED",
					ExitCode: &exitZero,
					Stdout:   &client.CapturedOutput{Data: []byte("done\n")},
					Stderr:   &client.CapturedOutput{},
				},
			},
		},
	}
	var calls atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/jobs/J1" {
			http.NotFound(w, r)
			return
		}
		idx := int(calls.Add(1)) - 1
		if idx >= len(states) {
			idx = len(states) - 1
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(states[idx])
	}))
	srv.TLS = &tls.Config{
		MinVersion: tls.VersionTLS13,
		Certificates: []tls.Certificate{{
			Certificate: [][]byte{caCert.Raw},
			PrivateKey:  caKey,
		}},
	}
	srv.StartTLS()
	defer srv.Close()

	h, err := client.NewHTTP(srv.URL, caPath)
	if err != nil {
		t.Fatalf("NewHTTP: %v", err)
	}
	ac := client.NewAgentClient(h, "test-token")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := waitAndStreamJob(ctx, ac, "J1", ""); err != nil {
		t.Fatalf("waitAndStreamJob failed: %v", err)
	}
	if calls.Load() < 4 {
		t.Fatalf("expected at least 4 polls across RUNNING->QUEUED->RUNNING->SUCCEEDED, got %d", calls.Load())
	}
}

func TestWaitAndStreamJobStreamsLiveOutputBeforeCompletion(t *testing.T) {
	dir := t.TempDir()
	caPath, caCert, caKey := writeTestCA(t, dir)

	exitZero := int32(0)
	var jobCalls atomic.Int32
	var streamedBeforeEnd atomic.Bool

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/jobs/J2":
			n := jobCalls.Add(1)
			if n < 3 {
				_ = json.NewEncoder(w).Encode(&client.JobDetail{
					JobID: "J2",
					State: "RUNNING",
					LatestAttempt: &client.AttemptDetail{
						AttemptID: "A1",
						WorkerID:  "W1",
						State:     "RUNNING",
					},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(&client.JobDetail{
				JobID: "J2",
				State: "SUCCEEDED",
				LatestAttempt: &client.AttemptDetail{
					AttemptID: "A1",
					WorkerID:  "W1",
					State:     "SUCCEEDED",
					Result: &client.JobResult{
						Outcome:  "EXITED",
						ExitCode: &exitZero,
						Stdout:   &client.CapturedOutput{Data: []byte("epoch 1\nepoch 2\n")},
						Stderr:   &client.CapturedOutput{},
					},
				},
			})
		case "/v1/jobs/J2/output":
			after := r.URL.Query().Get("after")
			if after == "" || after == "0" {
				if jobCalls.Load() < 3 {
					streamedBeforeEnd.Store(true)
				}
				_ = json.NewEncoder(w).Encode(&client.LiveOutputPage{
					JobID:   "J2",
					NextSeq: 1,
					Chunks: []client.LiveOutputChunk{
						{Seq: 1, AttemptID: "A1", Stream: "stdout", Data: []byte("epoch 1\n")},
					},
				})
				return
			}
			if after == "1" {
				_ = json.NewEncoder(w).Encode(&client.LiveOutputPage{
					JobID:   "J2",
					NextSeq: 2,
					Chunks: []client.LiveOutputChunk{
						{Seq: 2, AttemptID: "A1", Stream: "stdout", Data: []byte("epoch 2\n")},
					},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(&client.LiveOutputPage{
				JobID:   "J2",
				NextSeq: 2,
				Chunks:  []client.LiveOutputChunk{},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	srv.TLS = &tls.Config{
		MinVersion: tls.VersionTLS13,
		Certificates: []tls.Certificate{{
			Certificate: [][]byte{caCert.Raw},
			PrivateKey:  caKey,
		}},
	}
	srv.StartTLS()
	defer srv.Close()

	h, err := client.NewHTTP(srv.URL, caPath)
	if err != nil {
		t.Fatalf("NewHTTP: %v", err)
	}
	ac := client.NewAgentClient(h, "test-token")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := waitAndStreamJob(ctx, ac, "J2", ""); err != nil {
		t.Fatalf("waitAndStreamJob failed: %v", err)
	}
	if !streamedBeforeEnd.Load() {
		t.Fatal("expected live output to be fetched before job reached SUCCEEDED")
	}
}
