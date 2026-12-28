package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/checkpoint"
	"github.com/CinarAksoy/Compute-Fabric/internal/demo"
)

func TestBatchProgramMilestone4500ProcessResume(t *testing.T) {
	dir := t.TempDir()
	exe := filepath.Join(dir, "batch.exe")
	build := exec.Command("go", "build", "-o", exe, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build batch: %v %s", err, out)
	}

	// Uninterrupted reference process
	ws := filepath.Join(dir, "ws")
	if err := os.Mkdir(ws, 0700); err != nil {
		t.Fatal(err)
	}
	refLayout, err := checkpoint.PrepareLayout(ws, "J1", "A1")
	if err != nil {
		t.Fatal(err)
	}
	refOut, err := exec.Command(exe,
		"--total", "10000",
		"--job-id", "J1",
		"--attempt-id", "A1",
		"--device-id", "W1",
		"--job-dir", refLayout.JobDir,
		"--request-file", refLayout.RequestFile,
		"--stage-dir", refLayout.StageDir,
	).CombinedOutput()
	if err != nil {
		t.Fatalf("reference run failed: %v %s", err, refOut)
	}
	var refSummary checkpoint.Summary
	if err := json.Unmarshal(refOut, &refSummary); err != nil {
		t.Fatalf("decode ref summary: %v (%s)", err, refOut)
	}

	// Interrupted process with deterministic barrier at record 4,500
	l1, err := checkpoint.PrepareLayout(ws, "J2", "A2")
	if err != nil {
		t.Fatal(err)
	}
	readyFile := filepath.Join(l1.AttemptDir, "barrier.ready")
	releaseFile := filepath.Join(l1.AttemptDir, "barrier.release")
	cmd1 := exec.Command(exe,
		"--total", "10000",
		"--job-id", "J2",
		"--attempt-id", "A2",
		"--device-id", "W1",
		"--job-dir", l1.JobDir,
		"--request-file", l1.RequestFile,
		"--stage-dir", l1.StageDir,
		"--barrier-record", "4500",
		"--barrier-ready", readyFile,
		"--barrier-release", releaseFile,
	)
	var outBuf []byte
	done := make(chan error, 1)
	go func() {
		var err error
		outBuf, err = cmd1.CombinedOutput()
		done <- err
	}()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(readyFile); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := os.Stat(readyFile); err != nil {
		t.Fatal("barrier at record 4500 was not reached")
	}
	if err := checkpoint.RequestCheckpoint(l1.RequestFile, "OWNER_ACTIVITY"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(releaseFile, []byte("go"), 0600); err != nil {
		t.Fatal(err)
	}
	err = <-done
	exitErr, ok := err.(*exec.ExitError)
	if !ok || exitErr.ExitCode() != checkpoint.ExitCodeCheckpointed {
		t.Fatalf("expected checkpoint exit code %d, got err=%v output=%s", checkpoint.ExitCodeCheckpointed, err, outBuf)
	}
	var cpSummary checkpoint.Summary
	if err := json.Unmarshal(outBuf, &cpSummary); err != nil {
		t.Fatalf("decode checkpoint summary: %v (%s)", err, outBuf)
	}
	if cpSummary.Status != "CHECKPOINTED" || cpSummary.ProcessedRecords != 4500 || cpSummary.Generation != 1 {
		t.Fatalf("unexpected checkpoint summary: %+v", cpSummary)
	}

	// Fresh process resuming from saved manifest
	l2, err := checkpoint.PrepareLayout(ws, "J2", "A3")
	if err != nil {
		t.Fatal(err)
	}
	out2, err := exec.Command(exe,
		"--total", "10000",
		"--job-id", "J2",
		"--attempt-id", "A3",
		"--device-id", "W1",
		"--job-dir", l2.JobDir,
		"--request-file", l2.RequestFile,
		"--stage-dir", l2.StageDir,
		"--resume-manifest", cpSummary.ManifestFile,
		"--resume-digest", cpSummary.ManifestDigest,
		"--resume-generation", "1",
	).CombinedOutput()
	if err != nil {
		t.Fatalf("resumed run failed: %v %s", err, out2)
	}
	var finalSummary checkpoint.Summary
	if err := json.Unmarshal(out2, &finalSummary); err != nil {
		t.Fatalf("decode final summary: %v (%s)", err, out2)
	}
	if finalSummary.Status != "COMPLETED" || finalSummary.ProcessedRecords != 10000 || finalSummary.OutputDigest != refSummary.OutputDigest || finalSummary.OutputDigest != demo.BatchReferenceDigest(10000) {
		t.Fatalf("final resumed output mismatch: %+v vs ref %+v", finalSummary, refSummary)
	}
	// Verify second segment specifically started at 4,501!
	finalManifest, _, err := checkpoint.VerifyFinalOutput(l2.JobDir, checkpoint.Binding{
		FormatVersion:  checkpoint.FormatVersion,
		RuntimeVersion: checkpoint.RuntimeVersion,
		JobID:          "J2",
		DeviceID:       "W1",
		TotalRecords:   10000,
		InputDigest:    demo.BatchInputDigest(10000),
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(finalManifest.Segments) != 2 || finalManifest.Segments[0].EndID != 4500 || finalManifest.Segments[1].StartID != 4501 || finalManifest.Segments[1].EndID != 10000 {
		t.Fatalf("unexpected segments: %+v", finalManifest.Segments)
	}
}
