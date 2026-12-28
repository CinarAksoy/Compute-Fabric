package worker

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/execution"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type fakeRPC struct {
	pb.WorkerServiceClient
	accepts  []*pb.AcceptAttemptRequest
	declines []*pb.RejectAttemptRequest
	reports  []*pb.ReportResultRequest
	renewals []uint32
	accept   func(int) (*pb.AcceptAttemptResponse, error)
	report   func(int) (*pb.ReportResultResponse, error)
	renew    func(int, *pb.RenewLeaseRequest) (*pb.RenewLeaseResponse, error)
}

func (f *fakeRPC) AcceptAttempt(_ context.Context, r *pb.AcceptAttemptRequest, _ ...grpc.CallOption) (*pb.AcceptAttemptResponse, error) {
	f.accepts = append(f.accepts, proto.CloneOf(r))
	return f.accept(len(f.accepts))
}
func (f *fakeRPC) RejectAttempt(_ context.Context, r *pb.RejectAttemptRequest, _ ...grpc.CallOption) (*pb.RejectAttemptResponse, error) {
	f.declines = append(f.declines, proto.CloneOf(r))
	return &pb.RejectAttemptResponse{}, nil
}
func (f *fakeRPC) ReportResult(_ context.Context, r *pb.ReportResultRequest, _ ...grpc.CallOption) (*pb.ReportResultResponse, error) {
	f.reports = append(f.reports, proto.CloneOf(r))
	if f.report != nil {
		return f.report(len(f.reports))
	}
	return &pb.ReportResultResponse{}, nil
}
func (f *fakeRPC) RenewLease(_ context.Context, r *pb.RenewLeaseRequest, _ ...grpc.CallOption) (*pb.RenewLeaseResponse, error) {
	f.renewals = append(f.renewals, r.RenewalSequence)
	if f.renew != nil {
		return f.renew(len(f.renewals), r)
	}
	return nil, status.Error(codes.Unavailable, "test disconnect")
}
func grant(ms uint32) *pb.LeaseGrant {
	return &pb.LeaseGrant{RemainingMs: ms, ExpiresAt: timestamppb.Now()}
}
func offer(id string, args []string) *pb.WorkOffer {
	return &pb.WorkOffer{Attempt: &pb.AttemptRef{JobId: "J1", AttemptId: id, FencingToken: 1}, Offer: grant(10000), Job: &pb.JobSpec{CommandId: "sum", WorkspaceId: "demo", Arguments: args, TimeoutSeconds: 60, Requirements: &pb.CpuRequirements{LogicalCpuCores: 1, MemoryMib: 64, Os: pb.OperatingSystem_OPERATING_SYSTEM_ANY, Architecture: pb.Architecture_ARCHITECTURE_ANY}}}
}
func testWorker(t *testing.T, rpc *fakeRPC) *Worker {
	t.Helper()
	dir := t.TempDir()
	exe := filepath.Join(dir, "helper.exe")
	cmd := exec.Command("go", "build", "-o", exe, "./tests/helpers/process")
	cmd.Dir = "../.."
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("helper: %v %s", err, output)
	}
	w := &Worker{Client: rpc, Runner: execution.Runner{State: dir, Workspace: dir, Executable: exe}, Device: "W1", Expires: time.Now().Add(time.Hour), kick: make(chan struct{}, 1)}
	w.connected.Store(true)
	w.lastHeartbeat.Store(int64(execution.Clock()))
	return w
}
func TestAssignmentReplayAndDecline(t *testing.T) {
	t.Setenv("FABRIC_CALLER_TOKEN", "fixture-secret")
	t.Setenv("FABRIC_CA_KEY", "fixture-secret")
	rpc := &fakeRPC{accept: func(n int) (*pb.AcceptAttemptResponse, error) {
		if n == 1 {
			return nil, status.Error(codes.Unavailable, "lost committed acceptance")
		}
		return &pb.AcceptAttemptResponse{Grant: grant(28000), Replayed: true}, nil
	}, report: func(n int) (*pb.ReportResultResponse, error) {
		if n == 1 {
			return nil, status.Error(codes.Unavailable, "lost committed result")
		}
		return &pb.ReportResultResponse{Replayed: true}, nil
	}}
	w := testWorker(t, rpc)
	assignment := offer("A1", []string{"3", "100"})
	w.handle(context.Background(), assignment, execution.Clock())
	w.handle(context.Background(), assignment, execution.Clock())
	if len(rpc.accepts) != 2 || !proto.Equal(rpc.accepts[0], rpc.accepts[1]) || len(rpc.reports) != 2 || !proto.Equal(rpc.reports[0], rpc.reports[1]) || rpc.reports[0].GetResult().GetOutcome() != pb.ResultOutcome_RESULT_OUTCOME_EXITED {
		t.Fatal("acceptance/report replay changed operation or outcome")
	}
	data, err := os.ReadFile(filepath.Join(w.Runner.Workspace, "launches"))
	if err != nil || string(data) != "launch\n" {
		t.Fatalf("launch count: %q, %v", data, err)
	}
	if err = os.WriteFile(filepath.Join(w.Runner.State, "stop"), []byte("stop"), 0600); err != nil {
		t.Fatal(err)
	}
	w.handle(context.Background(), offer("A2", []string{"3", "100"}), execution.Clock())
	if len(rpc.declines) != 1 || !rpc.declines[0].GetConfirmedNeverLaunched() {
		t.Fatal("expected confirmed prelaunch decline")
	}
	data, err = os.ReadFile(filepath.Join(w.Runner.Workspace, "launches"))
	if err != nil || string(data) != "launch\n" {
		t.Fatal("declined attempt launched")
	}
}
func TestRenewReplayAndStaleGrant(t *testing.T) {
	rpc := &fakeRPC{
		accept: func(int) (*pb.AcceptAttemptResponse, error) {
			return &pb.AcceptAttemptResponse{Grant: grant(20000)}, nil
		},
		renew: func(n int, r *pb.RenewLeaseRequest) (*pb.RenewLeaseResponse, error) {
			if n == 1 {
				return nil, status.Error(codes.Unavailable, "lost renewal")
			}
			// The fake transport intentionally ignores cancellation. The runner must stop
			// while this reply remains outstanding, and must never resume on its arrival.
			time.Sleep(5 * time.Second)
			return &pb.RenewLeaseResponse{Grant: grant(29000), RenewalSequence: r.RenewalSequence, Replayed: true}, nil
		},
	}
	w := testWorker(t, rpc)
	start := execution.Clock()
	finished := make(chan struct{})
	go func() { w.handle(context.Background(), offer("A1", []string{"1", "100"}), start); close(finished) }()
	// Observing removal of the process journal proves the runner confirmed cleanup
	// before the delayed renewal returned.
	deadline := time.Now().Add(20 * time.Second)
	sawJournal := false
	for time.Now().Before(deadline) {
		_, err := os.Stat(filepath.Join(w.Runner.State, "active-job"))
		if err == nil {
			sawJournal = true
		}
		if sawJournal && os.IsNotExist(err) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	elapsed := execution.Clock() - start
	if !sawJournal || elapsed > 15*time.Second {
		t.Fatalf("process tree not cleaned by old grant deadline: %v", elapsed)
	}
	select {
	case <-finished:
	case <-time.After(10 * time.Second):
		t.Fatal("assignment did not finish")
	}
	if len(rpc.renewals) != 2 || rpc.renewals[0] != 1 || rpc.renewals[1] != 1 {
		t.Fatalf("wrong retry sequences %v", rpc.renewals)
	}
	if len(rpc.reports) != 1 || rpc.reports[0].Result.Outcome != pb.ResultOutcome_RESULT_OUTCOME_LOCAL_STOP {
		t.Fatal("expected stopped result")
	}
	t.Logf("old local deadline 15s, confirmed cleanup after %v while delayed reply outstanding", elapsed)
}
func TestGrantArithmetic(t *testing.T) {
	start := 2 * time.Second
	deadline := grantDeadline(start, grant(30000), 30*time.Second) - stopMargin
	if deadline != 27*time.Second || deadline-(start+2*time.Second) != 23*time.Second {
		t.Fatalf("unexpected remaining grant %v", deadline)
	}
	if grantDeadline(start, grant(30001), 30*time.Second) != 0 || grantDeadline(start, grant(0), 30*time.Second) != 0 {
		t.Fatal("invalid grant accepted")
	}
}

func TestStaleAndConflictingResultDiscard(t *testing.T) {
	for _, code := range []codes.Code{codes.FailedPrecondition, codes.AlreadyExists} {
		t.Run(code.String(), func(t *testing.T) {
			rpc := &fakeRPC{report: func(int) (*pb.ReportResultResponse, error) {
				return nil, status.Error(code, "test stale or conflicting result")
			}}
			w := testWorker(t, rpc)
			request := &pb.ReportResultRequest{Attempt: offer("A1", []string{"1", "100"}).Attempt, Result: &pb.Result{Outcome: pb.ResultOutcome_RESULT_OUTCOME_LOCAL_STOP}}
			data, err := proto.Marshal(request)
			if err != nil {
				t.Fatal(err)
			}
			if err = os.WriteFile(w.pendingPath(), data, 0600); err != nil {
				t.Fatal(err)
			}
			if !w.sendResult(request, context.Background()) || len(rpc.reports) != 1 {
				t.Fatal("stale or conflicting result was retried")
			}
			if _, err = os.Stat(w.pendingPath()); !os.IsNotExist(err) {
				t.Fatal("terminally rejected result retained")
			}
		})
	}
}
