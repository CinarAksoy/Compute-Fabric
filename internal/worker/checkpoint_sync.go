package worker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/checkpoint"
	"github.com/CinarAksoy/Compute-Fabric/internal/demo"
	"github.com/CinarAksoy/Compute-Fabric/internal/execution"
	"github.com/CinarAksoy/Compute-Fabric/internal/localstate"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
)

// uploadDurableCheckpoint uploads the canonical manifest JSON and any
// deduplicated missing immutable segment blobs to the Controller under the
// active lease so another eligible Worker can restore this checkpoint.
func (w *Worker) uploadDurableCheckpoint(
	ctx context.Context,
	ref *pb.AttemptRef,
	jobDir string,
	manifestFile string,
	manifest checkpoint.Manifest,
	digest string,
	liveUntil *atomic.Int64,
) (string, error) {
	uploadDeadline := func() time.Duration {
		return time.Duration(liveUntil.Load()) - 2*cleanupMargin
	}
	checkAuthority := func() error {
		if w.hardBlocked(ctx) {
			return errors.New("checkpoint upload blocked by worker stop or authority loss")
		}
		if execution.Clock() >= uploadDeadline() {
			return errors.New("checkpoint upload exceeded safe lease deadline")
		}
		return nil
	}

	if err := checkAuthority(); err != nil {
		return "", err
	}

	manifestsDir, err := checkpoint.ValidateRoot(filepath.Join(jobDir, "manifests"))
	if err != nil {
		return "", err
	}
	segmentsDir, err := checkpoint.ValidateRoot(filepath.Join(jobDir, "segments"))
	if err != nil {
		return "", err
	}
	manifestPath, err := checkpoint.SafePath(manifestsDir, manifestFile, true)
	if err != nil {
		return "", err
	}
	manifestBytes, err := os.ReadFile(manifestPath)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(manifestBytes)
	if hex.EncodeToString(sum[:]) != digest {
		return "", errors.New("manifest digest changed before durable upload")
	}

	segDescs := make([]*pb.CheckpointBlobDescriptor, 0, len(manifest.Segments))
	segFiles := make(map[string]string, len(manifest.Segments))
	segSizes := make(map[string]uint64, len(manifest.Segments))
	for _, seg := range manifest.Segments {
		segPath, err := checkpoint.SafePath(segmentsDir, seg.File, true)
		if err != nil {
			return "", fmt.Errorf("checkpoint segment %s unavailable: %w", seg.File, err)
		}
		segDescs = append(segDescs, &pb.CheckpointBlobDescriptor{
			Name:   seg.File,
			Sha256: seg.SHA256,
			Size:   uint64(seg.Bytes),
		})
		segFiles[seg.SHA256] = segPath
		segSizes[seg.SHA256] = uint64(seg.Bytes)
	}

	var beginResp *pb.BeginCheckpointUploadResponse
	for {
		if err := checkAuthority(); err != nil {
			return "", err
		}
		call, cancel := rpcContext(ctx, uploadDeadline())
		var rerr error
		beginResp, rerr = w.Client.BeginCheckpointUpload(call, &pb.BeginCheckpointUploadRequest{
			Attempt:        ref,
			ManifestDigest: digest,
			ManifestSize:   uint64(len(manifestBytes)),
			Segments:       segDescs,
		})
		cancel()
		if rerr == nil {
			break
		}
		w.rpcError(rerr)
		if !transient(rerr) {
			return "", fmt.Errorf("begin checkpoint upload failed: %w", rerr)
		}
		if !sleep(ctx, 250*time.Millisecond) {
			return "", errors.New("checkpoint upload cancelled")
		}
	}
	if beginResp.GetUploadId() == "" {
		return "", errors.New("controller returned empty checkpoint upload ID")
	}

	chunkSize := uint64(beginResp.GetChunkSizeBytes())
	if chunkSize == 0 || chunkSize > uint64(scheduler.MaxWorkerChunkBytes) {
		chunkSize = uint64(scheduler.MaxWorkerChunkBytes)
	}

	for _, mb := range beginResp.GetMissingBlobs() {
		if mb == nil || !scheduler.ValidSHA256(mb.Sha256) {
			return "", errors.New("controller requested invalid missing checkpoint blob")
		}
		if mb.ConfirmedOffset > mb.Size {
			return "", fmt.Errorf("invalid confirmed offset for blob %s", mb.Sha256)
		}
		if mb.Sha256 == digest {
			if mb.Size != uint64(len(manifestBytes)) {
				return "", errors.New("manifest blob size mismatch in upload plan")
			}
			if err := w.uploadCheckpointBlobBytes(ctx, ref, beginResp.UploadId, digest, manifestBytes, mb.ConfirmedOffset, chunkSize, uploadDeadline, checkAuthority); err != nil {
				return "", err
			}
			continue
		}
		segPath, ok := segFiles[mb.Sha256]
		if !ok {
			return "", fmt.Errorf("controller requested unknown checkpoint blob %s", mb.Sha256)
		}
		if mb.Size != segSizes[mb.Sha256] {
			return "", fmt.Errorf("segment blob size mismatch for %s", mb.Sha256)
		}
		if err := w.uploadCheckpointBlobFile(ctx, ref, beginResp.UploadId, mb.Sha256, segPath, mb.Size, mb.ConfirmedOffset, chunkSize, uploadDeadline, checkAuthority); err != nil {
			return "", err
		}
	}

	slog.Info(
		"durable checkpoint uploaded",
		"attempt", ref.AttemptId,
		"upload_id", beginResp.UploadId,
		"uploaded_blobs", len(beginResp.GetMissingBlobs()),
		"reused_blobs", beginResp.GetReusedBlobCount(),
	)
	return beginResp.UploadId, nil
}

func (w *Worker) uploadCheckpointBlobBytes(
	ctx context.Context,
	ref *pb.AttemptRef,
	uploadID, sha string,
	data []byte,
	startOffset, chunkSize uint64,
	uploadDeadline func() time.Duration,
	checkAuthority func() error,
) error {
	size := uint64(len(data))
	offset := startOffset
	for offset < size {
		if err := checkAuthority(); err != nil {
			return err
		}
		end := min(offset+chunkSize, size)
		chunk := data[offset:end]
		nextOffset, err := w.writeCheckpointChunkWithRetry(ctx, ref, uploadID, sha, offset, chunk, uploadDeadline, checkAuthority)
		if err != nil {
			return err
		}
		if nextOffset <= offset {
			return fmt.Errorf("checkpoint upload did not advance offset for %s", sha)
		}
		offset = nextOffset
	}
	return nil
}

func (w *Worker) uploadCheckpointBlobFile(
	ctx context.Context,
	ref *pb.AttemptRef,
	uploadID, sha, path string,
	size, startOffset, chunkSize uint64,
	uploadDeadline func() time.Duration,
	checkAuthority func() error,
) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	buf := make([]byte, chunkSize)
	offset := startOffset
	for offset < size {
		if err := checkAuthority(); err != nil {
			return err
		}
		want := int(min(chunkSize, size-offset))
		if _, err := f.Seek(int64(offset), io.SeekStart); err != nil {
			return err
		}
		n, rerr := io.ReadFull(f, buf[:want])
		if rerr != nil {
			return rerr
		}
		nextOffset, err := w.writeCheckpointChunkWithRetry(ctx, ref, uploadID, sha, offset, buf[:n], uploadDeadline, checkAuthority)
		if err != nil {
			return err
		}
		if nextOffset <= offset {
			return fmt.Errorf("checkpoint upload did not advance offset for %s", sha)
		}
		offset = nextOffset
	}
	return nil
}

func (w *Worker) writeCheckpointChunkWithRetry(
	ctx context.Context,
	ref *pb.AttemptRef,
	uploadID, sha string,
	offset uint64,
	data []byte,
	uploadDeadline func() time.Duration,
	checkAuthority func() error,
) (uint64, error) {
	for {
		if err := checkAuthority(); err != nil {
			return 0, err
		}
		call, cancel := rpcContext(ctx, uploadDeadline())
		ack, err := w.Client.WriteCheckpointBlobChunk(call, &pb.WriteCheckpointBlobChunkRequest{
			Attempt:  ref,
			UploadId: uploadID,
			Sha256:   sha,
			Offset:   offset,
			Data:     data,
		})
		cancel()
		if err == nil {
			return ack.GetConfirmedOffset(), nil
		}
		w.rpcError(err)
		if !transient(err) {
			return 0, fmt.Errorf("write checkpoint blob chunk %s failed: %w", sha, err)
		}
		if !sleep(ctx, 250*time.Millisecond) {
			return 0, errors.New("checkpoint blob chunk upload cancelled")
		}
	}
}

func checkpointJobExpectations(job *pb.JobSpec, cpTotal uint64) (total uint64, inputDigest string, opaque bool, err error) {
	if job == nil {
		return 0, "", false, errors.New("missing job spec")
	}
	switch job.GetCommandId() {
	case "batch":
		t, berr := demo.BatchArguments(job.Arguments)
		if berr != nil {
			return 0, "", false, berr
		}
		return t, demo.BatchInputDigest(t), false, nil
	case scheduler.CommandExec:
		if job.GetCheckpointPolicy() == nil || !scheduler.ValidExecArguments(job.Arguments) {
			return 0, "", false, errors.New("invalid checkpointed exec job")
		}
		if cpTotal < 1 || cpTotal > demo.MaxBatchRecords {
			return 0, "", false, errors.New("invalid checkpoint total records")
		}
		snapDigest := ""
		if job.GetSnapshot() != nil {
			snapDigest = job.GetSnapshot().GetManifestDigest()
		}
		return cpTotal, scheduler.ExecInputDigest(job.Arguments, snapDigest), true, nil
	default:
		return 0, "", false, errors.New("unsupported checkpoint command")
	}
}

// downloadAndVerifyCheckpoint restores a durable, portable checkpoint produced
// by another Worker BEFORE AcceptAttempt is called, verifying manifest digest,
// every segment SHA-256, and every record line (or opaque state bundle) via checkpoint.VerifyManifest.
func (w *Worker) downloadAndVerifyCheckpoint(
	ctx context.Context,
	ref *pb.AttemptRef,
	job *pb.JobSpec,
	cp *pb.CheckpointRef,
	offerEnd time.Duration,
) (string, error) {
	if cp == nil || job == nil || (job.GetCommandId() != "batch" && job.GetCommandId() != scheduler.CommandExec) {
		return "", errors.New("invalid cross-device checkpoint offer")
	}
	if cp.GetStorageMode() != pb.CheckpointStorageMode_CHECKPOINT_STORAGE_MODE_DURABLE_CONTROLLER || !cp.GetPortable() {
		return "", errors.New("checkpoint is not durable and portable")
	}
	if cp.JobId != ref.JobId {
		return "", errors.New("checkpoint job ID mismatch")
	}
	if _, err := scheduler.ParseID(cp.CheckpointId, 'C'); err != nil {
		return "", errors.New("invalid checkpoint ID")
	}
	if _, err := scheduler.ParseID(cp.DeviceId, 'W'); err != nil {
		return "", errors.New("invalid checkpoint source device ID")
	}
	if cp.FormatVersion != checkpoint.FormatVersion || cp.RuntimeVersion != checkpoint.RuntimeVersion {
		return "", errors.New("unsupported checkpoint format or runtime version")
	}
	if cp.Generation < 1 || cp.Generation > checkpoint.MaxGenerations {
		return "", errors.New("invalid checkpoint generation")
	}
	total, expectedInputDigest, opaque, err := checkpointJobExpectations(job, cp.TotalRecords)
	if err != nil {
		return "", err
	}
	if cp.TotalRecords != total || cp.InputDigest != expectedInputDigest {
		return "", errors.New("checkpoint input mismatch")
	}
	if !scheduler.ValidSHA256(cp.ManifestDigest) {
		return "", errors.New("invalid checkpoint manifest digest")
	}

	dlDeadline := offerEnd - cleanupMargin
	checkSafe := func() error {
		if w.hardBlocked(ctx) || !w.idleAllowed() || w.localPolicyBlocked() {
			return errors.New("checkpoint download blocked by worker policy or stop")
		}
		if execution.Clock() >= dlDeadline {
			return errors.New("checkpoint download exceeded offer deadline")
		}
		return nil
	}
	if err := checkSafe(); err != nil {
		return "", err
	}

	ws, err := checkpoint.ValidateRoot(w.Runner.Workspace)
	if err != nil {
		return "", err
	}
	jobsDir := filepath.Join(ws, "jobs")
	jobDir := filepath.Join(jobsDir, ref.JobId)
	manifestsDir := filepath.Join(jobDir, "manifests")
	segmentsDir := filepath.Join(jobDir, "segments")
	for _, d := range []string{jobsDir, jobDir, manifestsDir, segmentsDir} {
		if err := os.MkdirAll(d, 0700); err != nil {
			return "", err
		}
		if _, err := checkpoint.ValidateRoot(d); err != nil {
			return "", err
		}
	}

	// 1. Fetch durable checkpoint manifest metadata (and optional inline JSON).
	var resp *pb.ReadCheckpointManifestResponse
	for {
		if err := checkSafe(); err != nil {
			return "", err
		}
		call, cancel := rpcContext(ctx, dlDeadline)
		var rerr error
		resp, rerr = w.Client.ReadCheckpointManifest(call, &pb.ReadCheckpointManifestRequest{
			Attempt:      ref,
			CheckpointId: cp.CheckpointId,
		})
		cancel()
		if rerr == nil {
			break
		}
		w.rpcError(rerr)
		if !transient(rerr) {
			return "", fmt.Errorf("read checkpoint manifest failed: %w", rerr)
		}
		if !sleep(ctx, 250*time.Millisecond) {
			return "", errors.New("checkpoint manifest download cancelled")
		}
	}
	if resp.GetCheckpointId() != cp.CheckpointId {
		return "", errors.New("checkpoint manifest response ID mismatch")
	}
	if resp.GetManifestDigest() != cp.ManifestDigest {
		return "", errors.New("checkpoint manifest digest mismatch")
	}
	if resp.GetManifestSize() == 0 || resp.GetManifestSize() > uint64(checkpoint.MaxManifestBytes) {
		return "", errors.New("checkpoint manifest size out of bounds")
	}
	if len(resp.GetSegments()) > checkpoint.MaxSegments {
		return "", errors.New("checkpoint exceeds maximum segment count")
	}

	// 2. Obtain canonical manifest JSON bytes (inline or chunked).
	var manifestBytes []byte
	if len(resp.GetManifestJson()) > 0 {
		if uint64(len(resp.GetManifestJson())) != resp.GetManifestSize() {
			return "", errors.New("inline checkpoint manifest size mismatch")
		}
		manifestBytes = resp.GetManifestJson()
	} else {
		manifestBytes, err = w.readCheckpointBlobToBytes(ctx, ref, cp.CheckpointId, resp.GetManifestDigest(), resp.GetManifestSize(), dlDeadline, checkSafe)
		if err != nil {
			return "", err
		}
	}
	manifestSum := sha256.Sum256(manifestBytes)
	if hex.EncodeToString(manifestSum[:]) != cp.ManifestDigest {
		return "", errors.New("downloaded checkpoint manifest digest mismatch")
	}

	// 3. Strictly parse manifest JSON and cross-check against offer & Controller descriptors.
	var parsed checkpoint.Manifest
	dec := json.NewDecoder(bytes.NewReader(manifestBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&parsed); err != nil {
		return "", fmt.Errorf("malformed durable checkpoint manifest: %w", err)
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return "", errors.New("trailing data in durable checkpoint manifest")
	}
	if parsed.FormatVersion != cp.FormatVersion || parsed.RuntimeVersion != cp.RuntimeVersion ||
		parsed.JobID != ref.JobId || parsed.SourceAttemptID != cp.SourceAttemptId ||
		parsed.DeviceID != cp.DeviceId || parsed.Generation != cp.Generation ||
		parsed.TotalRecords != total || parsed.ProcessedRecords != cp.ProcessedRecords ||
		parsed.InputDigest != cp.InputDigest {
		return "", errors.New("durable checkpoint manifest fields disagree with offer")
	}
	if len(parsed.Segments) != len(resp.GetSegments()) {
		return "", errors.New("durable checkpoint segment list count mismatch")
	}
	respSegs := make(map[string]*pb.CheckpointBlobDescriptor, len(resp.GetSegments()))
	for _, s := range resp.GetSegments() {
		if s == nil || s.Name == "" || !scheduler.ValidSHA256(s.Sha256) || s.Size == 0 || s.Size > uint64(checkpoint.MaxSegmentBytes) {
			return "", errors.New("invalid segment descriptor in checkpoint manifest response")
		}
		if _, dup := respSegs[s.Name]; dup {
			return "", errors.New("duplicate segment descriptor in checkpoint manifest response")
		}
		respSegs[s.Name] = s
	}
	var cumulativeBytes uint64
	for _, seg := range parsed.Segments {
		desc, ok := respSegs[seg.File]
		if !ok || desc.Sha256 != seg.SHA256 || seg.Bytes <= 0 || desc.Size != uint64(seg.Bytes) {
			return "", fmt.Errorf("checkpoint segment descriptor mismatch for %s", seg.File)
		}
		cumulativeBytes += desc.Size
		if cumulativeBytes > uint64(checkpoint.MaxTotalBytes) {
			return "", errors.New("durable checkpoint total bytes exceed limit")
		}
	}

	// 4. Download each missing segment into segmentsDir with atomic temp+rename.
	var downloadedSegs []string
	cleanupDownloaded := func() {
		for _, p := range downloadedSegs {
			_ = os.Remove(p)
		}
	}
	for _, seg := range parsed.Segments {
		segPath, err := checkpoint.SafePath(segmentsDir, seg.File, false)
		if err != nil {
			cleanupDownloaded()
			return "", fmt.Errorf("unsafe checkpoint segment path %s: %w", seg.File, err)
		}
		if localSegmentValid(segPath, seg.Bytes, seg.SHA256) {
			continue
		}
		if err := w.downloadCheckpointSegment(ctx, ref, cp.CheckpointId, seg, segmentsDir, segPath, dlDeadline, checkSafe); err != nil {
			cleanupDownloaded()
			return "", err
		}
		downloadedSegs = append(downloadedSegs, segPath)
	}

	// 5. Atomically publish the downloaded manifest and run FULL record-level VerifyManifest.
	manifestName := checkpoint.ManifestFilename(cp.Generation)
	manifestPath, err := checkpoint.SafePath(manifestsDir, manifestName, false)
	if err != nil {
		cleanupDownloaded()
		return "", err
	}
	if err := localstate.Write(manifestPath, manifestBytes); err != nil {
		cleanupDownloaded()
		return "", err
	}
	processed := cp.ProcessedRecords
	if _, _, _, err := checkpoint.VerifyManifest(jobDir, "manifests", manifestName, checkpoint.Binding{
		FormatVersion:    cp.FormatVersion,
		RuntimeVersion:   cp.RuntimeVersion,
		JobID:            cp.JobId,
		SourceAttemptID:  cp.SourceAttemptId,
		DeviceID:         cp.DeviceId,
		TotalRecords:     total,
		InputDigest:      cp.InputDigest,
		ManifestDigest:   cp.ManifestDigest,
		Generation:       cp.Generation,
		ProcessedRecords: &processed,
		OpaqueSegments:   opaque,
	}); err != nil {
		_ = os.Remove(manifestPath)
		cleanupDownloaded()
		return "", fmt.Errorf("downloaded checkpoint failed full verification: %w", err)
	}

	slog.Info(
		"cross-device checkpoint restored and verified",
		"attempt", ref.AttemptId,
		"checkpoint", cp.CheckpointId,
		"source_device", cp.DeviceId,
		"generation", cp.Generation,
		"downloaded_segments", len(downloadedSegs),
	)
	return manifestName, nil
}

func localSegmentValid(path string, expectedBytes int64, expectedSHA string) bool {
	info, err := os.Lstat(path)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() || info.Size() != expectedBytes {
		return false
	}
	n, digest, err := hashRegularFile(path)
	return err == nil && n == expectedBytes && digest == expectedSHA
}

func (w *Worker) readCheckpointBlobToBytes(
	ctx context.Context,
	ref *pb.AttemptRef,
	checkpointID, sha string,
	expectedSize uint64,
	dlDeadline time.Duration,
	checkSafe func() error,
) ([]byte, error) {
	buf := bytes.NewBuffer(make([]byte, 0, expectedSize))
	h := sha256.New()
	var offset uint64
	for offset < expectedSize {
		want := uint32(min(uint64(scheduler.MaxWorkerChunkBytes), expectedSize-offset))
		chunk, err := w.readCheckpointChunkWithRetry(ctx, ref, checkpointID, sha, offset, want, dlDeadline, checkSafe)
		if err != nil {
			return nil, err
		}
		if chunk.Offset != offset || chunk.TotalSize != expectedSize {
			return nil, errors.New("checkpoint manifest chunk offset or size mismatch")
		}
		if len(chunk.Data) == 0 && !chunk.Eof {
			return nil, errors.New("empty non-eof checkpoint manifest chunk")
		}
		if len(chunk.Data) > int(scheduler.MaxWorkerChunkBytes) || offset+uint64(len(chunk.Data)) > expectedSize {
			return nil, errors.New("checkpoint manifest chunk exceeds declared bounds")
		}
		_, _ = buf.Write(chunk.Data)
		_, _ = h.Write(chunk.Data)
		offset += uint64(len(chunk.Data))
		if chunk.Eof {
			break
		}
	}
	if offset != expectedSize {
		return nil, fmt.Errorf("checkpoint manifest size mismatch: got %d want %d", offset, expectedSize)
	}
	if hex.EncodeToString(h.Sum(nil)) != sha {
		return nil, errors.New("checkpoint manifest blob SHA-256 mismatch")
	}
	return buf.Bytes(), nil
}

func (w *Worker) downloadCheckpointSegment(
	ctx context.Context,
	ref *pb.AttemptRef,
	checkpointID string,
	seg checkpoint.Segment,
	segDir, segPath string,
	dlDeadline time.Duration,
	checkSafe func() error,
) error {
	tmpFile, err := os.CreateTemp(segDir, ".seg-dl-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmpFile.Name()
	committed := false
	defer func() {
		if tmpFile != nil {
			_ = tmpFile.Close()
		}
		if !committed {
			_ = os.Remove(tmpPath)
		}
	}()

	expectedSize := uint64(seg.Bytes)
	h := sha256.New()
	var offset uint64
	for offset < expectedSize {
		want := uint32(min(uint64(scheduler.MaxWorkerChunkBytes), expectedSize-offset))
		chunk, err := w.readCheckpointChunkWithRetry(ctx, ref, checkpointID, seg.SHA256, offset, want, dlDeadline, checkSafe)
		if err != nil {
			return err
		}
		if chunk.Offset != offset || chunk.TotalSize != expectedSize {
			return fmt.Errorf("checkpoint segment %s chunk offset or size mismatch", seg.File)
		}
		if len(chunk.Data) == 0 && !chunk.Eof {
			return fmt.Errorf("empty non-eof chunk for checkpoint segment %s", seg.File)
		}
		if len(chunk.Data) > int(scheduler.MaxWorkerChunkBytes) || offset+uint64(len(chunk.Data)) > expectedSize {
			return fmt.Errorf("checkpoint segment %s chunk exceeds declared bounds", seg.File)
		}
		if _, err := tmpFile.Write(chunk.Data); err != nil {
			return err
		}
		_, _ = h.Write(chunk.Data)
		offset += uint64(len(chunk.Data))
		if chunk.Eof {
			break
		}
	}
	if offset != expectedSize {
		return fmt.Errorf("checkpoint segment %s size mismatch: got %d want %d", seg.File, offset, expectedSize)
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != seg.SHA256 {
		return fmt.Errorf("checkpoint segment %s SHA-256 mismatch", seg.File)
	}
	if err := tmpFile.Sync(); err != nil {
		return err
	}
	if err := tmpFile.Close(); err != nil {
		tmpFile = nil
		return err
	}
	tmpFile = nil

	if err := os.Rename(tmpPath, segPath); err != nil {
		// Replace an existing invalid/corrupt segment file on platforms where Rename does not overwrite.
		_ = os.Remove(segPath)
		if err2 := os.Rename(tmpPath, segPath); err2 != nil {
			return err2
		}
	}
	committed = true
	return nil
}

func (w *Worker) readCheckpointChunkWithRetry(
	ctx context.Context,
	ref *pb.AttemptRef,
	checkpointID, sha string,
	offset uint64,
	maxBytes uint32,
	dlDeadline time.Duration,
	checkSafe func() error,
) (*pb.ReadCheckpointBlobChunkResponse, error) {
	for {
		if err := checkSafe(); err != nil {
			return nil, err
		}
		call, cancel := rpcContext(ctx, dlDeadline)
		chunk, err := w.Client.ReadCheckpointBlobChunk(call, &pb.ReadCheckpointBlobChunkRequest{
			Attempt:      ref,
			CheckpointId: checkpointID,
			Sha256:       sha,
			Offset:       offset,
			MaxBytes:     maxBytes,
		})
		cancel()
		if err == nil {
			return chunk, nil
		}
		w.rpcError(err)
		if !transient(err) {
			return nil, fmt.Errorf("read checkpoint blob chunk %s failed: %w", sha, err)
		}
		if !sleep(ctx, 250*time.Millisecond) {
			return nil, errors.New("checkpoint blob download cancelled")
		}
	}
}
