package store

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/identity"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestResultAtExactExpiry(t *testing.T) {
	dsn := os.Getenv("FABRIC_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("FABRIC_TEST_DATABASE_URL is required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	admin, err := pgx.Connect(ctx, dsn)
	check(err)
	defer admin.Close(context.Background())
	schema := fmt.Sprintf("fabric_exact_%d", time.Now().UnixNano())
	_, err = admin.Exec(ctx, "CREATE SCHEMA "+schema)
	check(err)
	defer func() { _, err := admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE"); check(err) }()
	u, err := url.Parse(dsn)
	check(err)
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	s, err := Open(ctx, u.String())
	check(err)
	defer s.Close()
	// Use a precise database-representable instant; production clock behavior
	// is separately verified by TestClockAfterLock through the real listener.
	at := time.Now().UTC().Truncate(time.Microsecond)
	s.evaluationTime = func(context.Context, pgx.Tx) (time.Time, error) { return at, nil }
	spec := scheduler.Spec{Command: "sum", Arguments: []string{"1", "100"}, Workspace: "demo", Requirements: scheduler.Requirements{CPU: 1, Memory: 64, OS: "ANY", Arch: "ANY"}, Timeout: 60, Retry: scheduler.Retry{Max: 1}}
	data, err := json.Marshal(spec)
	check(err)
	_, _, err = s.Submit(ctx, "owner", "subject", "key", data)
	check(err)
	fingerprint := Digest("test-certificate")
	_, err = s.pool.Exec(ctx, "INSERT INTO devices(owner,name,fingerprint,expires) VALUES('owner','device',$1,$2)", fingerprint, at.Add(time.Hour))
	check(err)
	w := identity.Worker{ID: 1, Fingerprint: fingerprint, NotBefore: at.Add(-time.Hour), NotAfter: at.Add(time.Hour)}
	_, err = s.Heartbeat(ctx, w, &pb.HeartbeatRequest{Capabilities: &pb.Capabilities{Os: 1, Architecture: 1, LogicalCpuCores: 1, MemoryMib: 64, SupportedCommands: []*pb.CommandWorkspace{{CommandId: "sum", WorkspaceId: "demo"}}}, Availability: 1})
	check(err)
	offer, err := s.Claim(ctx, w, &pb.ClaimWorkRequest{})
	check(err)
	if offer.GetOffer() == nil {
		t.Fatal("expected offer")
	}
	ref := offer.GetOffer().Attempt
	accept, err := s.Accept(ctx, w, &pb.AcceptAttemptRequest{Attempt: ref})
	check(err)
	at = accept.Grant.ExpiresAt.AsTime()
	_, err = s.Report(ctx, w, &pb.ReportResultRequest{Attempt: ref, Result: &pb.Result{Outcome: 1, ExitCode: proto.Int32(0), Stdout: &pb.CapturedOutput{Data: []byte("5050"), Truncated: proto.Bool(false)}, Stderr: &pb.CapturedOutput{Truncated: proto.Bool(false)}}})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("result at exact expiry: %v", err)
	}
	job, err := s.GetJob(ctx, "owner", "subject", 1)
	check(err)
	a := job["latest_attempt"].(map[string]any)
	if job["state"] != "LOST" || a["state"] != "LOST" || a["result"] != nil {
		t.Fatalf("unexpected state: %v", job)
	}
}

func TestCheckpointCommitAtExactExpiry(t *testing.T) {
	dsn := os.Getenv("FABRIC_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("FABRIC_TEST_DATABASE_URL is required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	admin, err := pgx.Connect(ctx, dsn)
	check(err)
	defer admin.Close(context.Background())
	schema := fmt.Sprintf("fabric_cp_exact_%d", time.Now().UnixNano())
	_, err = admin.Exec(ctx, "CREATE SCHEMA "+schema)
	check(err)
	defer func() { _, err := admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE"); check(err) }()
	u, err := url.Parse(dsn)
	check(err)
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	s, err := Open(ctx, u.String())
	check(err)
	defer s.Close()
	at := time.Now().UTC().Truncate(time.Microsecond)
	s.evaluationTime = func(context.Context, pgx.Tx) (time.Time, error) { return at, nil }
	spec := scheduler.Spec{
		Command: "batch", Arguments: []string{"10000"}, Workspace: "demo",
		Requirements: scheduler.Requirements{CPU: 1, Memory: 64, OS: "ANY", Arch: "ANY"},
		Timeout:      300,
		Retry:        scheduler.Retry{Max: 2, Loss: true},
		Checkpoint:   &scheduler.CheckpointPolicy{Version: 1, FormatVersion: 1, RuntimeVersion: 1},
	}
	data, err := json.Marshal(spec)
	check(err)
	_, _, err = s.Submit(ctx, "owner", "subject", "batch-key", data)
	check(err)
	fingerprint := Digest("test-cp-cert")
	_, err = s.pool.Exec(ctx, "INSERT INTO devices(owner,name,fingerprint,expires) VALUES('owner','device',$1,$2)", fingerprint, at.Add(time.Hour))
	check(err)
	w := identity.Worker{ID: 1, Fingerprint: fingerprint, NotBefore: at.Add(-time.Hour), NotAfter: at.Add(time.Hour)}
	_, err = s.Heartbeat(ctx, w, &pb.HeartbeatRequest{
		Capabilities: &pb.Capabilities{
			Os: 1, Architecture: 1, LogicalCpuCores: 2, MemoryMib: 512,
			SupportedCommands: []*pb.CommandWorkspace{{CommandId: "batch", WorkspaceId: "demo"}},
			Checkpoint:        &pb.CheckpointCapabilities{Version: 1, FormatVersion: 1, RuntimeVersion: 1},
		},
		Availability: 1,
	})
	check(err)
	offer, err := s.Claim(ctx, w, &pb.ClaimWorkRequest{CheckpointVersion: 1})
	check(err)
	ref := offer.GetOffer().Attempt
	accept, err := s.Accept(ctx, w, &pb.AcceptAttemptRequest{Attempt: ref})
	check(err)
	_, err = s.BeginCheckpoint(ctx, w, &pb.BeginCheckpointRequest{Attempt: ref, Reason: pb.PauseReason_PAUSE_REASON_OWNER_ACTIVITY})
	check(err)
	// Exact expiry: CommitCheckpoint must fail and never promote an orphan checkpoint.
	at = accept.Grant.ExpiresAt.AsTime()
	exited, verified := true, true
	_, err = s.CommitCheckpoint(ctx, w, &pb.CommitCheckpointRequest{
		Attempt:                ref,
		Reason:                 pb.PauseReason_PAUSE_REASON_OWNER_ACTIVITY,
		ConfirmedProcessExited: &exited,
		ConfirmedFilesVerified: &verified,
		Manifest: &pb.CheckpointManifest{
			FormatVersion: 1, RuntimeVersion: 1, ProcessedRecords: 4500, TotalRecords: 10000,
			InputDigest:    "3ac8d6f9ee8b4c9896592f8bc40eb0574cd9d70d1ee652822ca99d3d3ab08c8f",
			ManifestDigest: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			SegmentCount:   1, TotalBytes: 100000,
		},
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("commit at exact expiry: got %v, want FailedPrecondition", err)
	}
	job, err := s.GetJob(ctx, "owner", "subject", 1)
	check(err)
	a := job["latest_attempt"].(map[string]any)
	if job["state"] != "QUEUED" || a["state"] != "LOST" || job["current_checkpoint"] != nil {
		t.Fatalf("unexpected state after exact expiry: %v", job)
	}
}
