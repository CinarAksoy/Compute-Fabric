package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/client"
	"github.com/CinarAksoy/Compute-Fabric/internal/localstate"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	"github.com/CinarAksoy/Compute-Fabric/internal/workspace"
)

type execExitError struct {
	code    int
	message string
}

func (e *execExitError) Error() string {
	return e.message
}

func indexDoubleDash(args []string) int {
	for i, a := range args {
		if a == "--" {
			return i
		}
	}
	return -1
}

func parseTimeoutSeconds(raw string) (uint32, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 3600, nil
	}
	if n, err := strconv.ParseUint(raw, 10, 32); err == nil {
		if n < 1 || n > uint64(scheduler.MaxExecTimeoutSeconds) {
			return 0, fmt.Errorf("timeout must be between 1s and %ds", scheduler.MaxExecTimeoutSeconds)
		}
		return uint32(n), nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid --timeout %q (use seconds or duration like 30m, 2h)", raw)
	}
	secs := int64(d.Seconds())
	if secs < 1 || secs > int64(scheduler.MaxExecTimeoutSeconds) {
		return 0, fmt.Errorf("timeout must be between 1s and %ds", scheduler.MaxExecTimeoutSeconds)
	}
	return uint32(secs), nil
}

func runCustomCommand(ctx context.Context, h *client.HTTP, token, cliDir string, args []string) error {
	sep := indexDoubleDash(args)
	if sep < 0 {
		return fmt.Errorf("%w: expected '--' before command (e.g. fabric run -- python train.py)", errUsage)
	}
	flagArgs := args[:sep]
	cmdArgv := args[sep+1:]
	if len(cmdArgv) == 0 {
		return fmt.Errorf("%w: specify a command after '--' (e.g. fabric run -- python train.py)", errUsage)
	}
	if !scheduler.ValidExecArguments(cmdArgv) {
		return fmt.Errorf("%w: invalid command after '--' (program must be a PATH command or safe relative workspace path without '..' or drive letters)", errUsage)
	}

	fs := flag.NewFlagSet("fabric run", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	dirFlag := fs.String("dir", ".", "Local project directory to snapshot and stage as remote working directory")
	noUpload := fs.Bool("no-upload", false, "Run command without uploading a local workspace snapshot")
	downloadOut := fs.String("download-out", "", "Local directory to download artifacts written to $FABRIC_OUTPUT_DIR")
	waitFlag := fs.Bool("wait", true, "Wait for job completion and stream stdout/stderr")
	detachFlag := fs.Bool("detach", false, "Print job ID and return immediately without waiting")
	checkpointFlag := fs.Bool("checkpoint", false, "Enable cooperative checkpoint/resume ($FABRIC_CHECKPOINT_STATE_DIR, exit 75)")
	migratableFlag := fs.Bool("migratable", false, "Enable durable cross-device checkpoint migration (implies --checkpoint)")
	cpuFlag := fs.Uint("cpu", 1, "Required logical CPU cores (1..64)")
	memFlag := fs.Uint("memory", 256, "Required memory in MiB (1..1048576)")
	osFlag := fs.String("os", "ANY", "Target operating system (ANY, WINDOWS, LINUX)")
	archFlag := fs.String("arch", "ANY", "Target architecture (ANY, AMD64, ARM64)")
	timeoutFlag := fs.String("timeout", "1h", "Execution timeout (e.g. 30m, 2h, or seconds 1..86400)")
	retriesFlag := fs.Uint("retries", 1, "Maximum execution attempts (1..3)")
	retryFailure := fs.Bool("retry-on-failure", false, "Retry automatically on non-zero exit or local interruption")
	retryLoss := fs.Bool("retry-on-loss", true, "Retry automatically if Worker lease expires")
	if err := fs.Parse(flagArgs); err != nil {
		return fmt.Errorf("%w: %v", errUsage, err)
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("%w: unexpected arguments before '--' (%s)", errUsage, strings.Join(fs.Args(), " "))
	}

	if *cpuFlag < 1 || *cpuFlag > 64 {
		return fmt.Errorf("%w: --cpu must be between 1 and 64", errUsage)
	}
	if *memFlag < 1 || *memFlag > scheduler.MaxMemoryMiB {
		return fmt.Errorf("%w: --memory must be between 1 and %d", errUsage, scheduler.MaxMemoryMiB)
	}
	targetOS := strings.ToUpper(strings.TrimSpace(*osFlag))
	if targetOS != "ANY" && targetOS != "WINDOWS" && targetOS != "LINUX" {
		return fmt.Errorf("%w: --os must be ANY, WINDOWS, or LINUX", errUsage)
	}
	targetArch := strings.ToUpper(strings.TrimSpace(*archFlag))
	if targetArch != "ANY" && targetArch != "AMD64" && targetArch != "ARM64" {
		return fmt.Errorf("%w: --arch must be ANY, AMD64, or ARM64", errUsage)
	}
	timeoutSecs, err := parseTimeoutSeconds(*timeoutFlag)
	if err != nil {
		return fmt.Errorf("%w: %v", errUsage, err)
	}
	if *retriesFlag < 1 || *retriesFlag > 3 {
		return fmt.Errorf("%w: --retries must be between 1 and 3", errUsage)
	}
	wait := *waitFlag && !*detachFlag
	enableCheckpoint := *checkpointFlag || *migratableFlag

	var absDownloadDir string
	if strings.TrimSpace(*downloadOut) != "" {
		absDownloadDir, err = filepath.Abs(strings.TrimSpace(*downloadOut))
		if err != nil {
			return err
		}
	}

	ac := client.NewAgentClient(h, token)
	// Allow streaming larger workspace snapshots smoothly.
	if h.Client != nil && h.Client.Timeout < 60*time.Second {
		h.Client.Timeout = 60 * time.Second
	}

	var snapRef *scheduler.SnapshotRef
	if !*noUpload {
		rootDir, err := filepath.Abs(strings.TrimSpace(*dirFlag))
		if err != nil {
			return fmt.Errorf("%w: invalid --dir: %v", errUsage, err)
		}
		info, serr := os.Stat(rootDir)
		if serr != nil || !info.IsDir() {
			return fmt.Errorf("%w: --dir %q is not an accessible directory", errUsage, *dirFlag)
		}
		prepared, perr := ac.PrepareSnapshot(ctx, workspace.PrepareOptions{Root: rootDir})
		if perr != nil {
			return fmt.Errorf("workspace capture failed: %w", perr)
		}
		upKey, kerr := randomKey()
		if kerr != nil {
			return kerr
		}
		upSess, uerr := ac.BeginOrResumeUpload(ctx, "snap-"+upKey, prepared)
		if uerr != nil {
			return fmt.Errorf("workspace upload session failed: %w", uerr)
		}
		var stats *client.UploadStats
		if upSess.State != "COMMITTED" {
			stats, uerr = ac.UploadSnapshotBlobs(ctx, upSess, prepared, client.UploadOptions{})
			if uerr != nil {
				return fmt.Errorf("workspace blob upload failed: %w", uerr)
			}
			committed, cerr := ac.CommitSnapshot(ctx, upSess.SessionID, prepared.ManifestDigest)
			if cerr != nil {
				return fmt.Errorf("workspace snapshot commit failed: %w", cerr)
			}
			snapRef = &scheduler.SnapshotRef{
				SnapshotID:     committed.SnapshotID,
				ManifestDigest: committed.ManifestDigest,
			}
			fmt.Fprintf(os.Stderr, "Workspace snapshot %s (%d files, %d bytes; %d blobs uploaded, %d reused)\n",
				committed.SnapshotID, committed.FileCount, committed.TotalBytes, stats.BlobsUploaded, stats.BlobsReused)
		} else {
			snapRef = &scheduler.SnapshotRef{
				SnapshotID:     upSess.SnapshotID,
				ManifestDigest: upSess.ManifestDigest,
			}
			fmt.Fprintf(os.Stderr, "Workspace snapshot %s reused (%d files)\n", upSess.SnapshotID, len(prepared.Manifest.Files))
		}
	}

	spec := scheduler.Spec{
		Command:   scheduler.CommandExec,
		Arguments: cmdArgv,
		Workspace: "demo",
		Requirements: scheduler.Requirements{
			CPU:    uint32(*cpuFlag),
			Memory: uint32(*memFlag),
			OS:     targetOS,
			Arch:   targetArch,
		},
		Timeout: timeoutSecs,
		Retry: scheduler.Retry{
			Max:     uint32(*retriesFlag),
			Failure: *retryFailure,
			Loss:    *retryLoss && uint32(*retriesFlag) > 1,
		},
		Snapshot: snapRef,
	}
	if enableCheckpoint {
		spec.Checkpoint = &scheduler.CheckpointPolicy{
			Version:        scheduler.CheckpointVersion,
			FormatVersion:  scheduler.CheckpointFormatVersion,
			RuntimeVersion: scheduler.CheckpointRuntimeVersion,
			Migratable:     *migratableFlag,
		}
	}

	key, err := randomKey()
	if err != nil {
		return err
	}
	body, err := json.Marshal(spec)
	if err != nil {
		return err
	}
	pending := submission{Endpoint: h.URL, Key: key, Body: body}
	if rawPending, merr := json.Marshal(pending); merr == nil {
		_ = localstate.Write(filepath.Join(cliDir, pending.Key+".json"), rawPending)
	}

	fmt.Fprintf(os.Stderr, "Submission key: %s (retry with fabric retry %s)\n", pending.Key, pending.Key)
	var subResp struct {
		ID string `json:"job_id"`
	}
	if err := h.Request(ctx, "POST", "/v1/jobs", token, pending.Key, pending.Body, &subResp); err != nil {
		return err
	}
	if _, err := scheduler.ParseID(subResp.ID, 'J'); err != nil {
		return errors.New("invalid job ID in response; retry same submission")
	}

	if !wait {
		fmt.Println(subResp.ID)
		return nil
	}

	return waitAndStreamJob(ctx, ac, subResp.ID, absDownloadDir)
}

func waitAndStreamJob(ctx context.Context, ac *client.AgentClient, jobID, downloadDir string) error {
	lastBanner := ""
	for {
		job, err := ac.GetJob(ctx, jobID)
		if err != nil {
			return err
		}
		banner := formatLiveJobBanner(job)
		if banner != lastBanner {
			fmt.Fprintln(os.Stderr, banner)
			lastBanner = banner
		}

		switch job.State {
		case "SUCCEEDED", "FAILED", "LOST", "CANCELLED":
			if job.LatestAttempt != nil && job.LatestAttempt.Result != nil {
				res := job.LatestAttempt.Result
				if !res.OutputWithheld {
					if res.Stdout != nil && len(res.Stdout.Data) > 0 {
						_, _ = os.Stdout.Write(res.Stdout.Data)
						if res.Stdout.Data[len(res.Stdout.Data)-1] != '\n' {
							fmt.Fprintln(os.Stdout)
						}
					}
					if res.Stderr != nil && len(res.Stderr.Data) > 0 {
						_, _ = os.Stderr.Write(res.Stderr.Data)
						if res.Stderr.Data[len(res.Stderr.Data)-1] != '\n' {
							fmt.Fprintln(os.Stderr)
						}
					}
				}
				if len(res.Artifacts) > 0 {
					for _, art := range res.Artifacts {
						if downloadDir != "" {
							dest, derr := safeLocalArtifactDest(downloadDir, art.Name)
							if derr != nil {
								return fmt.Errorf("artifact %s download rejected: %w", art.Name, derr)
							}
							if _, dlErr := ac.DownloadArtifact(ctx, jobID, art.ArtifactID, dest, client.DownloadOptions{}); dlErr != nil {
								return fmt.Errorf("download artifact %s (%s): %w", art.Name, art.ArtifactID, dlErr)
							}
							fmt.Fprintf(os.Stderr, "Downloaded artifact %s -> %s (%d bytes, sha256=%s)\n", art.ArtifactID, dest, art.Size, art.SHA256)
						} else {
							fmt.Fprintf(os.Stderr, "Artifact %s: %s (%d bytes, sha256=%s)\n", art.ArtifactID, art.Name, art.Size, art.SHA256)
						}
					}
				}
				if job.State == "SUCCEEDED" {
					return nil
				}
				code := 1
				if res.ExitCode != nil && *res.ExitCode != 0 {
					code = int(*res.ExitCode)
					if code < 1 || code > 255 {
						code = 1
					}
				}
				detail := res.Outcome
				if res.FailureDetail != "" {
					detail = fmt.Sprintf("%s (%s)", res.Outcome, res.FailureDetail)
				} else if res.LocalStopReason != "" {
					detail = fmt.Sprintf("%s (%s)", res.Outcome, res.LocalStopReason)
				}
				return &execExitError{
					code:    code,
					message: fmt.Sprintf("job %s %s: %s", jobID, job.State, detail),
				}
			}
			if job.State == "SUCCEEDED" {
				return nil
			}
			msg := fmt.Sprintf("job %s ended in %s", jobID, job.State)
			if job.FailureDetail != "" {
				msg += ": " + job.FailureDetail
			}
			return &execExitError{code: 1, message: msg}
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func formatLiveJobBanner(job *client.JobDetail) string {
	var b strings.Builder
	fmt.Fprintf(&b, "[%s] %s", job.JobID, job.State)
	if job.LatestAttempt != nil {
		fmt.Fprintf(&b, " (attempt %s on %s)", job.LatestAttempt.AttemptID, job.LatestAttempt.WorkerID)
		if job.LatestAttempt.MigratedFromDeviceID != "" {
			fmt.Fprintf(&b, " [migrated from %s]", job.LatestAttempt.MigratedFromDeviceID)
		}
	}
	if job.State == "QUEUED" && job.SchedulingStatus != nil && job.SchedulingStatus.Code != "ELIGIBLE" {
		fmt.Fprintf(&b, " - %s: %s", job.SchedulingStatus.Code, job.SchedulingStatus.Message)
	}
	if job.PauseReason != "" {
		fmt.Fprintf(&b, " reason=%s", job.PauseReason)
	}
	if job.CurrentCheckpoint != nil {
		fmt.Fprintf(&b, " checkpoint=%s(%d/%d)",
			job.CurrentCheckpoint.CheckpointID,
			job.CurrentCheckpoint.ProcessedRecords,
			job.CurrentCheckpoint.TotalRecords,
		)
	}
	return b.String()
}

func safeLocalArtifactDest(baseDir, relName string) (string, error) {
	if err := workspace.ValidateRelativePath(relName); err != nil {
		return "", err
	}
	cleanBase := filepath.Clean(baseDir)
	target := filepath.Join(cleanBase, filepath.FromSlash(relName))
	rel, err := filepath.Rel(cleanBase, target)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", errors.New("artifact destination escaped output directory")
	}
	return target, nil
}
