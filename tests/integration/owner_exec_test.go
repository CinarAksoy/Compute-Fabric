package integration

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/client"
	"github.com/CinarAksoy/Compute-Fabric/internal/execution"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	"github.com/CinarAksoy/Compute-Fabric/internal/worker"
	"github.com/CinarAksoy/Compute-Fabric/internal/workspace"
)

func TestOwnerExecAuthorizationAndEndToEndPythonRun(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()

	execSpec := scheduler.Spec{
		Command:      scheduler.CommandExec,
		Arguments:    []string{"python", "-c", "print('ok')"},
		Workspace:    "demo",
		Requirements: scheduler.Requirements{CPU: 1, Memory: 128, OS: "ANY", Arch: "ANY"},
		Timeout:      120,
		Retry:        scheduler.Retry{Max: 1},
	}

	// 1. Delegated coding agent with jobs:submit + profiles:run MUST receive 403 FORBIDDEN.
	agentCli := h.agentClient("agent-preapproved")
	_, err := agentCli.SubmitJob(ctx, "agent-exec-attempt-1", execSpec)
	var apiErr *client.APIError
	if !errors.As(err, &apiErr) || apiErr.Status != 403 || apiErr.Code != "FORBIDDEN" {
		t.Fatalf("expected 403 FORBIDDEN for delegated agent submitting exec, got %v", err)
	}

	// 2. Static caller WITHOUT jobs:exec MUST also receive 403 FORBIDDEN.
	staticNoExec := h.agentClient(token)
	_, err = staticNoExec.SubmitJob(ctx, "static-no-exec-1", execSpec)
	if !errors.As(err, &apiErr) || apiErr.Status != 403 || apiErr.Code != "FORBIDDEN" {
		t.Fatalf("expected 403 FORBIDDEN for static caller missing jobs:exec, got %v", err)
	}

	// 3. Reject unsafe argv (absolute paths or '..' traversal) with 400 INVALID_ARGUMENT.
	ownerCli := h.agentClient("owner-exec")
	badSpec := execSpec
	badSpec.Arguments = []string{"../escape.py"}
	_, err = ownerCli.SubmitJob(ctx, "owner-bad-argv-1", badSpec)
	if !errors.As(err, &apiErr) || apiErr.Status != 400 {
		t.Fatalf("expected 400 INVALID_ARGUMENT for traversal argv, got %v", err)
	}

	pyCmd := "python"
	if _, lerr := exec.LookPath(pyCmd); lerr != nil {
		if _, lerr3 := exec.LookPath("python3"); lerr3 == nil {
			pyCmd = "python3"
		} else {
			t.Skip("python interpreter not installed on host; skipping live Python exec stage")
		}
	}

	// 4. Prepare a real Python workspace project that checks secret scrubbing and writes an output artifact.
	projectDir := makeFixtureDir(t, map[string][]byte{
		"train.py": []byte(`import json, os, sys
if "FABRIC_CALLER_TOKEN" in os.environ or "FABRIC_DATABASE_URL" in os.environ:
    print("SECRET_LEAK", file=sys.stderr)
    sys.exit(9)
epochs = int(sys.argv[1])
out_dir = os.environ["FABRIC_OUTPUT_DIR"]
with open(os.path.join(out_dir, "metrics.json"), "w", encoding="utf-8") as f:
    json.dump({"epochs": epochs, "loss": 0.0125}, f)
print(f"trained epochs={epochs}")
`),
	})

	prep, err := ownerCli.PrepareSnapshot(ctx, workspace.PrepareOptions{Root: projectDir})
	must(t, err)
	upSess, err := ownerCli.BeginOrResumeUpload(ctx, "owner-exec-snap-1", prep)
	must(t, err)
	_, err = ownerCli.UploadSnapshotBlobs(ctx, upSess, prep, client.UploadOptions{})
	must(t, err)
	committed, err := ownerCli.CommitSnapshot(ctx, upSess.SessionID, prep.ManifestDigest)
	must(t, err)

	// 5. Enroll and start a real runtime Worker with AllowOwnerExec=true and a leaked parent env secret to prove scrubbing.
	t.Setenv("FABRIC_CALLER_TOKEN", "must-never-reach-child")
	sumBin := filepath.Join(t.TempDir(), "sum.exe")
	buildSum := exec.Command("go", "build", "-o", sumBin, "./cmd/sum")
	buildSum.Dir = "../.."
	if out, berr := buildSum.CombinedOutput(); berr != nil {
		t.Fatalf("build sum: %v: %s", berr, out)
	}

	tw := h.enroll("owner")
	stateDir := t.TempDir()
	wsDir := t.TempDir()
	rtWorker := &worker.Worker{
		Client:         tw.client,
		Runner:         execution.Runner{State: stateDir, Executable: sumBin, Workspace: wsDir},
		Expires:        time.Now().Add(24 * time.Hour),
		Device:         tw.id,
		AllowOwnerExec: true,
	}
	wCtx, wCancel := context.WithCancel(ctx)
	wDone := make(chan error, 1)
	go func() { wDone <- rtWorker.Run(wCtx) }()
	defer func() {
		wCancel()
		<-wDone
	}()

	realSpec := scheduler.Spec{
		Command:      scheduler.CommandExec,
		Arguments:    []string{pyCmd, "train.py", "5"},
		Workspace:    "demo",
		Requirements: scheduler.Requirements{CPU: 1, Memory: 128, OS: "ANY", Arch: "ANY"},
		Timeout:      120,
		Retry:        scheduler.Retry{Max: 1},
		Snapshot: &scheduler.SnapshotRef{
			SnapshotID:     committed.SnapshotID,
			ManifestDigest: committed.ManifestDigest,
		},
	}
	sub, err := ownerCli.SubmitJob(ctx, "owner-real-py-1", realSpec)
	must(t, err)

	deadline := time.Now().Add(20 * time.Second)
	var finalJob *client.JobDetail
	for time.Now().Before(deadline) {
		j, gerr := ownerCli.GetJob(ctx, sub.JobID)
		must(t, gerr)
		if j.State == "SUCCEEDED" || j.State == "FAILED" || j.State == "LOST" {
			finalJob = j
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if finalJob == nil || finalJob.State != "SUCCEEDED" {
		t.Fatalf("expected job %s SUCCEEDED, got %+v", sub.JobID, finalJob)
	}
	stdoutStr := strings.TrimSpace(string(finalJob.LatestAttempt.Result.Stdout.Data))
	if stdoutStr != "trained epochs=5" {
		t.Fatalf("unexpected stdout %q", stdoutStr)
	}
	if len(finalJob.LatestAttempt.Result.Artifacts) != 1 || finalJob.LatestAttempt.Result.Artifacts[0].Name != "metrics.json" {
		t.Fatalf("expected metrics.json artifact, got %+v", finalJob.LatestAttempt.Result.Artifacts)
	}

	dlPath := filepath.Join(t.TempDir(), "metrics.json")
	_, err = ownerCli.DownloadArtifact(ctx, sub.JobID, finalJob.LatestAttempt.Result.Artifacts[0].ArtifactID, dlPath, client.DownloadOptions{})
	must(t, err)
	rawMetrics, err := os.ReadFile(dlPath)
	must(t, err)
	var parsed map[string]any
	must(t, json.Unmarshal(rawMetrics, &parsed))
	if parsed["epochs"] != float64(5) {
		t.Fatalf("unexpected downloaded metrics.json: %s", string(rawMetrics))
	}
}
