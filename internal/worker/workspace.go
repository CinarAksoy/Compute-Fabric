package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/execution"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	"github.com/CinarAksoy/Compute-Fabric/internal/workspace"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
)

type attemptWorkspace struct {
	Root    string
	Input   string
	Scratch string
	Output  string
	Blobs   string
	Control string
}

func prepareAttemptWorkspace(baseWorkspace, attemptID string) (attemptWorkspace, error) {
	if _, err := scheduler.ParseID(attemptID, 'A'); err != nil {
		return attemptWorkspace{}, err
	}
	root := filepath.Join(baseWorkspace, "attempts", attemptID)
	_ = os.RemoveAll(root)
	aw := attemptWorkspace{
		Root:    root,
		Input:   filepath.Join(root, "input"),
		Scratch: filepath.Join(root, "scratch"),
		Output:  filepath.Join(root, "output"),
		Blobs:   filepath.Join(root, "blobs"),
		Control: filepath.Join(root, "control"),
	}
	for _, d := range []string{aw.Input, aw.Scratch, aw.Output, aw.Blobs, aw.Control} {
		if err := os.MkdirAll(d, 0700); err != nil {
			_ = os.RemoveAll(root)
			return attemptWorkspace{}, err
		}
	}
	return aw, nil
}

func (aw attemptWorkspace) Cleanup() {
	if aw.Root != "" {
		_ = os.RemoveAll(aw.Root)
	}
}

func (w *Worker) maxSnapshotBytes() uint64 {
	if w.MaxSnapshotBytes > 0 {
		return w.MaxSnapshotBytes
	}
	return scheduler.DefaultMaxSnapshotBytes
}

func (w *Worker) maxArtifactBytes() uint64 {
	if w.MaxArtifactBytes > 0 {
		return w.MaxArtifactBytes
	}
	return scheduler.DefaultMaxArtifactBytes
}

func (w *Worker) stagingSafe(ctx context.Context, liveUntil *atomic.Int64, ownerInterrupted *atomic.Bool) bool {
	if !w.idleAllowed() {
		ownerInterrupted.Store(true)
		return false
	}
	if w.hardBlocked(ctx) {
		return false
	}
	return execution.Clock()+cleanupMargin < time.Duration(liveUntil.Load())
}

// stageSnapshot downloads the immutable manifest and all unique blobs for an
// accepted RUNNING attempt, verifies every SHA-256 digest and size, and
// materializes files into a private attempt input root while continuously
// checking owner activity and lease authority.
func (w *Worker) stageSnapshot(ctx context.Context, ref *pb.AttemptRef, snapRef *pb.SnapshotRef, liveUntil *atomic.Int64, ownerInterrupted *atomic.Bool) (attemptWorkspace, error) {
	if snapRef == nil || snapRef.SnapshotId == "" || !scheduler.ValidSHA256(snapRef.ManifestDigest) {
		return attemptWorkspace{}, errors.New("invalid snapshot reference")
	}
	aw, err := prepareAttemptWorkspace(w.Runner.Workspace, ref.AttemptId)
	if err != nil {
		return attemptWorkspace{}, err
	}
	ok := false
	defer func() {
		if !ok {
			aw.Cleanup()
		}
	}()

	// 1. Fetch paginated manifest.
	var entries []workspace.FileEntry
	var offset uint32
	for {
		if !w.stagingSafe(ctx, liveUntil, ownerInterrupted) {
			return attemptWorkspace{}, errors.New("staging interrupted by policy or lease deadline")
		}
		var resp *pb.GetSnapshotManifestResponse
		for {
			if !w.stagingSafe(ctx, liveUntil, ownerInterrupted) {
				return attemptWorkspace{}, errors.New("staging interrupted during manifest fetch")
			}
			call, cancel := rpcContext(ctx, time.Duration(liveUntil.Load())-cleanupMargin)
			var rerr error
			resp, rerr = w.Client.GetSnapshotManifest(call, &pb.GetSnapshotManifestRequest{
				Attempt:    ref,
				SnapshotId: snapRef.SnapshotId,
				Offset:     offset,
				Limit:      100,
			})
			cancel()
			if rerr == nil {
				break
			}
			w.rpcError(rerr)
			if !transient(rerr) {
				return attemptWorkspace{}, fmt.Errorf("manifest fetch failed: %w", rerr)
			}
			if !sleep(ctx, 500*time.Millisecond) {
				return attemptWorkspace{}, errors.New("staging cancelled")
			}
		}
		if resp.ManifestDigest != snapRef.ManifestDigest {
			return attemptWorkspace{}, errors.New("snapshot manifest digest mismatch")
		}
		if resp.TotalBytes > w.maxSnapshotBytes() {
			return attemptWorkspace{}, errors.New("snapshot exceeds worker disk budget")
		}
		for _, f := range resp.Files {
			entries = append(entries, workspace.FileEntry{
				Path:   f.Path,
				Size:   int64(f.Size),
				SHA256: f.Sha256,
			})
		}
		if resp.Done {
			break
		}
		if resp.NextOffset <= offset {
			return attemptWorkspace{}, errors.New("invalid manifest pagination offset")
		}
		offset = resp.NextOffset
	}

	limits := workspace.Limits{MaxTotalBytes: int64(w.maxSnapshotBytes())}
	_, computedDigest, _, err := workspace.ValidateManifest(workspace.ManifestVersion, entries, limits)
	if err != nil {
		return attemptWorkspace{}, fmt.Errorf("invalid snapshot manifest: %w", err)
	}
	if computedDigest != snapRef.ManifestDigest {
		return attemptWorkspace{}, errors.New("computed manifest digest does not match job spec")
	}

	// 2. Download each unique blob into attempt-private blobs/ with verified SHA-256.
	unique := map[string]int64{}
	for _, f := range entries {
		unique[f.SHA256] = f.Size
	}
	digests := make([]string, 0, len(unique))
	for d := range unique {
		digests = append(digests, d)
	}
	sort.Strings(digests)

	for _, sha := range digests {
		expectedSize := unique[sha]
		if err := w.downloadSnapshotBlob(ctx, ref, snapRef.SnapshotId, sha, expectedSize, filepath.Join(aw.Blobs, sha), liveUntil, ownerInterrupted); err != nil {
			return attemptWorkspace{}, err
		}
	}

	if !w.stagingSafe(ctx, liveUntil, ownerInterrupted) {
		return attemptWorkspace{}, errors.New("staging interrupted before materialization")
	}

	// 3. Materialize into isolated input/ directory with containment + digest checks.
	manifest := workspace.Manifest{Version: workspace.ManifestVersion, Files: entries}
	err = workspace.Materialize(ctx, aw.Input, manifest, func(sha string) (io.ReadCloser, error) {
		return os.Open(filepath.Join(aw.Blobs, sha))
	}, limits)
	if err != nil {
		return attemptWorkspace{}, fmt.Errorf("materialize failed: %w", err)
	}
	_ = os.RemoveAll(aw.Blobs)

	if w.HookAfterStaging != nil {
		if herr := w.HookAfterStaging(ref, aw.Input); herr != nil {
			return attemptWorkspace{}, herr
		}
	}

	slog.Info("snapshot staged", "attempt", ref.AttemptId, "snapshot", snapRef.SnapshotId, "files", len(entries))
	ok = true
	return aw, nil
}

func (w *Worker) downloadSnapshotBlob(ctx context.Context, ref *pb.AttemptRef, snapshotID, sha string, expectedSize int64, destPath string, liveUntil *atomic.Int64, ownerInterrupted *atomic.Bool) error {
	f, err := os.OpenFile(destPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer f.Close()

	h := sha256.New()
	var offset uint64
	if expectedSize == 0 {
		if sha != workspace.EmptySHA256 {
			return errors.New("invalid empty blob digest")
		}
		return f.Sync()
	}

	for offset < uint64(expectedSize) {
		if !w.stagingSafe(ctx, liveUntil, ownerInterrupted) {
			return errors.New("blob download interrupted by policy or lease deadline")
		}
		var chunk *pb.ReadSnapshotBlobChunkResponse
		for {
			if !w.stagingSafe(ctx, liveUntil, ownerInterrupted) {
				return errors.New("blob download interrupted during retry")
			}
			call, cancel := rpcContext(ctx, time.Duration(liveUntil.Load())-cleanupMargin)
			var rerr error
			chunk, rerr = w.Client.ReadSnapshotBlobChunk(call, &pb.ReadSnapshotBlobChunkRequest{
				Attempt:    ref,
				SnapshotId: snapshotID,
				Sha256:     sha,
				Offset:     offset,
				MaxBytes:   scheduler.MaxWorkerChunkBytes,
			})
			cancel()
			if rerr == nil {
				break
			}
			w.rpcError(rerr)
			if !transient(rerr) {
				return fmt.Errorf("blob chunk fetch failed: %w", rerr)
			}
			if !sleep(ctx, 500*time.Millisecond) {
				return errors.New("blob download cancelled")
			}
		}
		if chunk.Offset != offset || chunk.TotalSize != uint64(expectedSize) {
			return errors.New("blob chunk offset or size mismatch")
		}
		if len(chunk.Data) == 0 && !chunk.Eof {
			return errors.New("empty non-eof blob chunk")
		}
		if _, err := f.Write(chunk.Data); err != nil {
			return err
		}
		_, _ = h.Write(chunk.Data)
		offset += uint64(len(chunk.Data))
		if chunk.Eof {
			break
		}
	}
	if offset != uint64(expectedSize) {
		return fmt.Errorf("blob size mismatch: got %d want %d", offset, expectedSize)
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != sha {
		return fmt.Errorf("blob sha256 mismatch for %s", sha)
	}
	return f.Sync()
}

type declaredOutput struct {
	Name      string
	MediaType string
	Required  bool
}

func declaredOutputsForCommand(commandID string, succeeded bool) []declaredOutput {
	switch commandID {
	case "inventory":
		return []declaredOutput{
			{Name: "inventory.json", MediaType: "application/json", Required: succeeded},
			{Name: "diagnostic.txt", MediaType: "text/plain; charset=utf-8", Required: false},
		}
	case scheduler.ProfileIDGoTest:
		return []declaredOutput{
			{Name: "test-report.json", MediaType: "application/json", Required: succeeded},
			{Name: "test-events.jsonl", MediaType: "application/x-ndjson", Required: false},
			{Name: "diagnostic.txt", MediaType: "text/plain; charset=utf-8", Required: false},
		}
	}
	return nil
}

func inferArtifactMediaType(name string) string {
	switch strings.ToLower(filepath.Ext(name)) {
	case ".json":
		return "application/json"
	case ".jsonl", ".ndjson":
		return "application/x-ndjson"
	case ".txt", ".log", ".md", ".csv", ".tsv", ".py", ".yaml", ".yml":
		return "text/plain; charset=utf-8"
	case ".html":
		return "text/html; charset=utf-8"
	case ".png":
		return "image/png"
	case ".jpg", ".jpeg":
		return "image/jpeg"
	case ".svg":
		return "image/svg+xml"
	case ".pdf":
		return "application/pdf"
	default:
		return "application/octet-stream"
	}
}

func discoverExecOutputs(outputDir string) ([]declaredOutput, error) {
	info, err := os.Lstat(outputDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, errors.New("output directory is invalid")
	}
	var names []string
	err = filepath.WalkDir(outputDir, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if p == outputDir {
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			return errors.New("output directory contains symlink")
		}
		if d.IsDir() {
			return nil
		}
		if !d.Type().IsRegular() {
			return errors.New("output directory contains non-regular file")
		}
		rel, rerr := filepath.Rel(outputDir, p)
		if rerr != nil {
			return rerr
		}
		posixRel := filepath.ToSlash(rel)
		if err := workspace.ValidateRelativePath(posixRel); err != nil {
			return err
		}
		if !scheduler.ValidBoundedASCII(posixRel, 128) {
			return fmt.Errorf("output artifact name %q exceeds 128-char ASCII limit", posixRel)
		}
		names = append(names, posixRel)
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(names)
	if len(names) > 16 {
		names = names[:16]
	}
	out := make([]declaredOutput, 0, len(names))
	for _, n := range names {
		out = append(out, declaredOutput{
			Name:      n,
			MediaType: inferArtifactMediaType(n),
			Required:  false,
		})
	}
	return out, nil
}

// uploadDeclaredArtifacts collects only declared output files under outputDir
// (or bounded regular files in outputDir for owner exec jobs), verifies safety
// and size bounds, and streams them to the Controller under the active lease.
func (w *Worker) uploadDeclaredArtifacts(ctx context.Context, ref *pb.AttemptRef, commandID, outputDir string, succeeded bool, liveUntil *atomic.Int64) ([]*pb.ArtifactRef, error) {
	if w.HookFailArtifactUpload {
		return nil, errors.New("injected artifact upload failure")
	}
	var declared []declaredOutput
	if commandID == scheduler.CommandExec {
		var derr error
		declared, derr = discoverExecOutputs(outputDir)
		if derr != nil {
			return nil, derr
		}
	} else {
		declared = declaredOutputsForCommand(commandID, succeeded)
	}
	var refs []*pb.ArtifactRef
	maxBytes := w.maxArtifactBytes()

	for _, decl := range declared {
		if err := workspace.ValidateRelativePath(decl.Name); err != nil {
			return nil, err
		}
		fullPath := filepath.Join(outputDir, decl.Name)
		info, err := os.Lstat(fullPath)
		if errors.Is(err, os.ErrNotExist) {
			if decl.Required {
				return nil, fmt.Errorf("required output %s missing", decl.Name)
			}
			continue
		}
		if err != nil {
			return nil, err
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			return nil, fmt.Errorf("output %s is not a regular file", decl.Name)
		}
		if uint64(info.Size()) > maxBytes {
			return nil, fmt.Errorf("output %s exceeds max artifact bytes", decl.Name)
		}
		size, digest, err := hashRegularFile(fullPath)
		if err != nil {
			return nil, err
		}
		if size != info.Size() {
			return nil, fmt.Errorf("output %s changed during collection", decl.Name)
		}
		artRef, err := w.uploadOneArtifact(ctx, ref, decl.Name, decl.MediaType, fullPath, uint64(size), digest, liveUntil)
		if err != nil {
			if decl.Required {
				return nil, err
			}
			slog.Warn("optional artifact upload failed", "attempt", ref.AttemptId, "name", decl.Name, "error", err.Error())
			continue
		}
		refs = append(refs, artRef)
	}
	return refs, nil
}

func (w *Worker) uploadOneArtifact(ctx context.Context, ref *pb.AttemptRef, name, mediaType, filePath string, size uint64, digest string, liveUntil *atomic.Int64) (*pb.ArtifactRef, error) {
	checkAuthority := func() error {
		if w.hardBlocked(ctx) {
			return errors.New("artifact upload blocked by worker stop or authority loss")
		}
		if execution.Clock()+cleanupMargin >= time.Duration(liveUntil.Load()) {
			return errors.New("artifact upload exceeded safe lease deadline")
		}
		return nil
	}

	// 1. BeginArtifactUpload (idempotent on retry).
	var beginResp *pb.BeginArtifactUploadResponse
	for {
		if err := checkAuthority(); err != nil {
			return nil, err
		}
		call, cancel := rpcContext(ctx, time.Duration(liveUntil.Load())-cleanupMargin)
		var err error
		beginResp, err = w.Client.BeginArtifactUpload(call, &pb.BeginArtifactUploadRequest{
			Attempt:   ref,
			Name:      name,
			MediaType: mediaType,
			Size:      size,
			Sha256:    digest,
		})
		cancel()
		if err == nil {
			break
		}
		w.rpcError(err)
		if !transient(err) {
			return nil, fmt.Errorf("begin artifact upload %s failed: %w", name, err)
		}
		if !sleep(ctx, 500*time.Millisecond) {
			return nil, errors.New("artifact upload cancelled")
		}
	}

	// 2. Stream bounded 32 KiB chunks from confirmed_offset.
	f, err := os.Open(filePath)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	chunkSize := uint64(beginResp.ChunkSizeBytes)
	if chunkSize == 0 || chunkSize > uint64(scheduler.MaxWorkerChunkBytes) {
		chunkSize = uint64(scheduler.MaxWorkerChunkBytes)
	}
	buf := make([]byte, chunkSize)
	offset := beginResp.ConfirmedOffset
	for offset < size {
		if err := checkAuthority(); err != nil {
			return nil, err
		}
		want := int(min(chunkSize, size-offset))
		if _, err := f.Seek(int64(offset), io.SeekStart); err != nil {
			return nil, err
		}
		n, rerr := io.ReadFull(f, buf[:want])
		if rerr != nil {
			return nil, rerr
		}
		for {
			if err := checkAuthority(); err != nil {
				return nil, err
			}
			call, cancel := rpcContext(ctx, time.Duration(liveUntil.Load())-cleanupMargin)
			ack, uerr := w.Client.WriteArtifactChunk(call, &pb.WriteArtifactChunkRequest{
				Attempt:  ref,
				UploadId: beginResp.UploadId,
				Offset:   offset,
				Data:     buf[:n],
			})
			cancel()
			if uerr == nil {
				offset = ack.ConfirmedOffset
				break
			}
			w.rpcError(uerr)
			if !transient(uerr) {
				return nil, fmt.Errorf("write artifact chunk %s failed: %w", name, uerr)
			}
			if !sleep(ctx, 500*time.Millisecond) {
				return nil, errors.New("artifact chunk upload cancelled")
			}
		}
	}

	// 3. CommitArtifact (idempotent on retry).
	for {
		if err := checkAuthority(); err != nil {
			return nil, err
		}
		call, cancel := rpcContext(ctx, time.Duration(liveUntil.Load())-cleanupMargin)
		commitResp, err := w.Client.CommitArtifact(call, &pb.CommitArtifactRequest{
			Attempt:  ref,
			UploadId: beginResp.UploadId,
			Sha256:   digest,
			Size:     size,
		})
		cancel()
		if err == nil {
			slog.Info("artifact staged", "attempt", ref.AttemptId, "artifact", commitResp.Artifact.ArtifactId, "name", name, "size", size)
			return commitResp.Artifact, nil
		}
		w.rpcError(err)
		if !transient(err) {
			return nil, fmt.Errorf("commit artifact %s failed: %w", name, err)
		}
		if !sleep(ctx, 500*time.Millisecond) {
			return nil, errors.New("artifact commit cancelled")
		}
	}
}

func hashRegularFile(path string) (int64, string, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, "", err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.CopyBuffer(h, f, make([]byte, 32*1024))
	if err != nil {
		return 0, "", err
	}
	return n, hex.EncodeToString(h.Sum(nil)), nil
}
