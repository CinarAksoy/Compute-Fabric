package transport

import (
	"context"
	"github.com/CinarAksoy/Compute-Fabric/internal/identity"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	"github.com/CinarAksoy/Compute-Fabric/internal/store"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"time"
)

type workerKey struct{}

func WorkerAuth(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return nil, scheduler.Unauthenticated()
	}
	tls, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(tls.State.VerifiedChains) == 0 || len(tls.State.PeerCertificates) == 0 {
		return nil, scheduler.Unauthenticated()
	}
	w, err := identity.WorkerFromCertificate(tls.State.PeerCertificates[0])
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	out, err := handler(context.WithValue(ctx, workerKey{}, w), req)
	if err != nil {
		if _, ok := status.FromError(err); !ok {
			return nil, status.Error(codes.Unavailable, "Controller temporarily unavailable")
		}
		return nil, err
	}
	return out, nil
}

type Worker struct {
	pb.UnimplementedWorkerServiceServer
	Store *store.Store
}

func worker(ctx context.Context) identity.Worker { return ctx.Value(workerKey{}).(identity.Worker) }
func (w Worker) Heartbeat(ctx context.Context, r *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
	return w.Store.Heartbeat(ctx, worker(ctx), r)
}
func (w Worker) ClaimWork(ctx context.Context, r *pb.ClaimWorkRequest) (*pb.ClaimWorkResponse, error) {
	return w.Store.Claim(ctx, worker(ctx), r)
}
func (w Worker) AcceptAttempt(ctx context.Context, r *pb.AcceptAttemptRequest) (*pb.AcceptAttemptResponse, error) {
	return w.Store.Accept(ctx, worker(ctx), r)
}
func (w Worker) RejectAttempt(ctx context.Context, r *pb.RejectAttemptRequest) (*pb.RejectAttemptResponse, error) {
	return w.Store.Reject(ctx, worker(ctx), r)
}
func (w Worker) RenewLease(ctx context.Context, r *pb.RenewLeaseRequest) (*pb.RenewLeaseResponse, error) {
	return w.Store.Renew(ctx, worker(ctx), r)
}
func (w Worker) ReportResult(ctx context.Context, r *pb.ReportResultRequest) (*pb.ReportResultResponse, error) {
	return w.Store.Report(ctx, worker(ctx), r)
}
func (w Worker) BeginCheckpoint(ctx context.Context, r *pb.BeginCheckpointRequest) (*pb.BeginCheckpointResponse, error) {
	return w.Store.BeginCheckpoint(ctx, worker(ctx), r)
}
func (w Worker) CommitCheckpoint(ctx context.Context, r *pb.CommitCheckpointRequest) (*pb.CommitCheckpointResponse, error) {
	return w.Store.CommitCheckpoint(ctx, worker(ctx), r)
}
func (w Worker) GetSnapshotManifest(ctx context.Context, r *pb.GetSnapshotManifestRequest) (*pb.GetSnapshotManifestResponse, error) {
	return w.Store.GetSnapshotManifest(ctx, worker(ctx), r)
}
func (w Worker) ReadSnapshotBlobChunk(ctx context.Context, r *pb.ReadSnapshotBlobChunkRequest) (*pb.ReadSnapshotBlobChunkResponse, error) {
	return w.Store.ReadSnapshotBlobChunk(ctx, worker(ctx), r)
}
func (w Worker) BeginArtifactUpload(ctx context.Context, r *pb.BeginArtifactUploadRequest) (*pb.BeginArtifactUploadResponse, error) {
	return w.Store.BeginArtifactUpload(ctx, worker(ctx), r)
}
func (w Worker) WriteArtifactChunk(ctx context.Context, r *pb.WriteArtifactChunkRequest) (*pb.WriteArtifactChunkResponse, error) {
	return w.Store.WriteArtifactChunk(ctx, worker(ctx), r)
}
func (w Worker) CommitArtifact(ctx context.Context, r *pb.CommitArtifactRequest) (*pb.CommitArtifactResponse, error) {
	return w.Store.CommitArtifact(ctx, worker(ctx), r)
}
func (w Worker) SyncServices(ctx context.Context, r *pb.SyncServicesRequest) (*pb.SyncServicesResponse, error) {
	return w.Store.SyncServices(ctx, worker(ctx), r)
}
func (w Worker) ReportServiceStatus(ctx context.Context, r *pb.ReportServiceStatusRequest) (*pb.ReportServiceStatusResponse, error) {
	return w.Store.ReportServiceStatus(ctx, worker(ctx), r)
}
