package e2e

import (
	"bytes"
	"context"
	"crypto/tls"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/client"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// The loopback relay forwards to PostgreSQL-backed Controller RPCs with the
// disposable test identity. It drops successful replies after commit.
type replyRelay struct {
	pb.UnimplementedWorkerServiceServer
	upstream      pb.WorkerServiceClient
	mu            sync.Mutex
	claims        []*pb.WorkOffer
	accepts       []*pb.AcceptAttemptResponse
	acceptRefs    []*pb.AttemptRef
	reports       []*pb.ReportResultRequest
	decline       *pb.RejectAttemptRequest
	blockedAccept chan struct{}
	releaseAccept chan struct{}
}

func (r *replyRelay) Heartbeat(ctx context.Context, req *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
	return r.upstream.Heartbeat(ctx, req)
}
func (r *replyRelay) ClaimWork(ctx context.Context, req *pb.ClaimWorkRequest) (*pb.ClaimWorkResponse, error) {
	resp, err := r.upstream.ClaimWork(ctx, req)
	if err != nil || resp.GetOffer() == nil {
		return resp, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.claims = append(r.claims, proto.CloneOf(resp.GetOffer()))
	if len(r.claims) == 1 {
		return nil, status.Error(codes.Unavailable, "injected committed claim reply loss")
	}
	return resp, nil
}
func (r *replyRelay) AcceptAttempt(ctx context.Context, req *pb.AcceptAttemptRequest) (*pb.AcceptAttemptResponse, error) {
	resp, err := r.upstream.AcceptAttempt(ctx, req)
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	r.accepts = append(r.accepts, proto.CloneOf(resp))
	r.acceptRefs = append(r.acceptRefs, proto.CloneOf(req.Attempt))
	n := len(r.accepts)
	r.mu.Unlock()
	if n == 1 {
		return nil, status.Error(codes.Unavailable, "injected committed acceptance reply loss")
	}
	if n == 3 {
		close(r.blockedAccept)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-r.releaseAccept:
		}
	}
	return resp, nil
}
func (r *replyRelay) RejectAttempt(ctx context.Context, req *pb.RejectAttemptRequest) (*pb.RejectAttemptResponse, error) {
	resp, err := r.upstream.RejectAttempt(ctx, req)
	if err == nil {
		r.mu.Lock()
		r.decline = proto.CloneOf(req)
		r.mu.Unlock()
	}
	return resp, err
}
func (r *replyRelay) RenewLease(ctx context.Context, req *pb.RenewLeaseRequest) (*pb.RenewLeaseResponse, error) {
	return r.upstream.RenewLease(ctx, req)
}
func (r *replyRelay) ReportResult(ctx context.Context, req *pb.ReportResultRequest) (*pb.ReportResultResponse, error) {
	resp, err := r.upstream.ReportResult(ctx, req)
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reports = append(r.reports, proto.CloneOf(req))
	if len(r.reports) == 1 {
		return nil, status.Error(codes.Unavailable, "injected committed result reply loss")
	}
	return resp, nil
}
func (h *harness) relay() *replyRelay {
	h.t.Helper()
	_, pair, err := client.LoadIdentity(h.state, h.roots)
	must(h.t, err)
	upstream, err := grpc.NewClient(h.grpcAddr, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{RootCAs: h.roots, Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS13})))
	must(h.t, err)
	h.t.Cleanup(func() { upstream.Close() })
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	must(h.t, err)
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{h.pair}, ClientCAs: h.roots, ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS13})))
	r := &replyRelay{upstream: pb.NewWorkerServiceClient(upstream), blockedAccept: make(chan struct{}), releaseAccept: make(chan struct{})}
	pb.RegisterWorkerServiceServer(server, r)
	go server.Serve(listener)
	h.t.Cleanup(server.Stop)
	h.workerEnv = append(h.workerEnv, "FABRIC_GRPC_ADDRESS="+listener.Addr().String())
	return r
}
func TestCommittedRPCReplyLossAndDecline(t *testing.T) {
	h := newHarness(t)
	id := h.enroll(false)
	r := h.relay()
	h.startWorker()
	h.ready(id)
	job := h.submit()
	h.waitJob(job, "SUCCEEDED")
	poll(t, 8*time.Second, "identical result acknowledgment replay", func() bool { r.mu.Lock(); defer r.mu.Unlock(); return len(r.reports) >= 2 })
	r.mu.Lock()
	require(t, len(r.claims) >= 2 && proto.Equal(r.claims[0].Attempt, r.claims[1].Attempt) && r.claims[0].Offer.ExpiresAt.AsTime().Equal(r.claims[1].Offer.ExpiresAt.AsTime()), "claim replay changed reference or deadline")
	require(t, len(r.accepts) == 2 && r.accepts[1].Replayed && proto.Equal(r.acceptRefs[0], r.acceptRefs[1]) && r.accepts[0].Grant.ExpiresAt.AsTime().Equal(r.accepts[1].Grant.ExpiresAt.AsTime()), "acceptance replay changed reference or deadline")
	require(t, proto.Equal(r.reports[0], r.reports[1]), "result replay changed bytes")
	r.mu.Unlock()
	h.ready(id)
	second := h.submit()
	select {
	case <-r.blockedAccept:
	case <-time.After(12 * time.Second):
		t.Fatal("no committed acceptance to interrupt")
	}
	out, err := h.command(h.worker, h.workerEnv, "", "stop")
	if err != nil {
		t.Fatalf("stop: %v %s", err, out)
	}
	close(r.releaseAccept)
	done := make(chan error, 1)
	go func() { done <- h.work.Wait() }()
	select {
	case err := <-done:
		must(t, err)
		h.work = nil
	case <-time.After(12 * time.Second):
		t.Fatal("Worker shutdown timed out")
	}
	state := h.get("/v1/jobs/" + second)
	require(t, state["state"] == "QUEUED" && state["execution_attempts_used"] == float64(0) && state["latest_attempt"].(map[string]any)["state"] == "DECLINED", "pre-launch decline did not refund charge and preserve closed attempt")
	r.mu.Lock()
	require(t, r.decline != nil && r.decline.GetConfirmedNeverLaunched(), "decline did not confirm non-launch")
	r.mu.Unlock()
	log, _ := os.ReadFile(h.workerLog)
	require(t, bytes.Count(log, []byte("process launched")) == 1, "unexpected launch during replay or decline")
	t.Log("real committed claim, acceptance, and result replies lost; one process launch; pre-launch decline refunded execution charge")
	h.startWorker()
	h.ready(id)
	h.waitJob(second, "SUCCEEDED")
	h.stopWorker()
}
