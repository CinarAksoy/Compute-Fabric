package checkpoint

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/CinarAksoy/Compute-Fabric/internal/demo"
)

// TestGoPythonCheckpointInterop verifies bidirectional wire compatibility
// between Go internal/checkpoint and Python sdk/python/compute_fabric.checkpoint.
func TestGoPythonCheckpointInterop(t *testing.T) {
	pyExe, err := exec.LookPath("python")
	if err != nil {
		pyExe, err = exec.LookPath("python3")
		if err != nil {
			t.Skip("python interpreter unavailable")
		}
	}
	sdkPythonDir, err := filepath.Abs(filepath.Join("..", "..", "sdk", "python"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(sdkPythonDir, "compute_fabric", "checkpoint.py")); err != nil {
		t.Fatalf("python checkpoint module missing: %v", err)
	}

	const total uint64 = 10000
	wantDigest := demo.BatchReferenceDigest(total)

	// 1. Python writes checkpoint at 4500/10000 -> Go verifies & resumes 4501..10000 -> VerifyFinalOutput.
	t.Run("PythonToGo", func(t *testing.T) {
		ws := t.TempDir()
		l1, err := PrepareLayout(ws, "J101", "A1")
		if err != nil {
			t.Fatal(err)
		}
		pyCode := `
import json, sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from compute_fabric.checkpoint import CheckpointHelper
h = CheckpointHelper.open(sys.argv[2], "J101", "A1", "W1", 10000, sys.argv[3], sys.argv[4])
s = h.run(on_record=lambda r: Path(sys.argv[3]).write_text("MANUAL", encoding="utf-8") if r == 4500 else None)
print(json.dumps(s.to_dict()))
`
		cmd := exec.Command(pyExe, "-c", pyCode, sdkPythonDir, l1.JobDir, l1.RequestFile, l1.StageDir)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("python checkpoint write failed: %v\n%s", err, out)
		}
		var pySum Summary
		if err := json.Unmarshal(out, &pySum); err != nil {
			t.Fatalf("unmarshal python summary: %v\n%s", err, out)
		}
		if pySum.Status != "CHECKPOINTED" || pySum.ProcessedRecords != 4500 || pySum.Generation != 1 {
			t.Fatalf("unexpected python summary: %+v", pySum)
		}

		// Go VerifyManifest + Go Open/Run resume
		processed := uint64(4500)
		_, dig, _, err := VerifyManifest(l1.JobDir, "manifests", pySum.ManifestFile, Binding{
			FormatVersion:    FormatVersion,
			RuntimeVersion:   RuntimeVersion,
			JobID:            "J101",
			SourceAttemptID:  "A1",
			DeviceID:         "W1",
			TotalRecords:     total,
			InputDigest:      demo.BatchInputDigest(total),
			ManifestDigest:   pySum.ManifestDigest,
			Generation:       1,
			ProcessedRecords: &processed,
		})
		if err != nil || dig != pySum.ManifestDigest {
			t.Fatalf("Go VerifyManifest failed on Python checkpoint: err=%v dig=%s want=%s", err, dig, pySum.ManifestDigest)
		}

		l2, err := PrepareLayout(ws, "J101", "A2")
		if err != nil {
			t.Fatal(err)
		}
		h2, err := Open(l2.JobDir, "J101", "A2", "W1", total, l2.RequestFile, l2.StageDir, pySum.ManifestFile, pySum.ManifestDigest, 1)
		if err != nil {
			t.Fatalf("Go Open resume failed: %v", err)
		}
		res, err := h2.Run()
		if err != nil {
			t.Fatalf("Go resume Run failed: %v", err)
		}
		if res.Status != "COMPLETED" || res.ProcessedRecords != total || res.OutputDigest != wantDigest {
			t.Fatalf("unexpected Go completion summary: %+v want digest %s", res, wantDigest)
		}
		if _, gotDig, err := VerifyFinalOutput(l2.JobDir, Binding{
			FormatVersion:  FormatVersion,
			RuntimeVersion: RuntimeVersion,
			JobID:          "J101",
			DeviceID:       "W1",
			TotalRecords:   total,
			InputDigest:    demo.BatchInputDigest(total),
		}); err != nil || gotDig != wantDigest {
			t.Fatalf("VerifyFinalOutput failed: err=%v got=%s want=%s", err, gotDig, wantDigest)
		}
	})

	// 2. Go writes checkpoint at 3000/10000 -> Python verifies & resumes 3001..10000 -> matches reference digest.
	t.Run("GoToPython", func(t *testing.T) {
		ws := t.TempDir()
		l1, err := PrepareLayout(ws, "J102", "A1")
		if err != nil {
			t.Fatal(err)
		}
		h1, err := Open(l1.JobDir, "J102", "A1", "W1", total, l1.RequestFile, l1.StageDir, "", "", 0)
		if err != nil {
			t.Fatal(err)
		}
		h1.OnRecord = func(id uint64) {
			if id == 3000 {
				_ = RequestCheckpoint(l1.RequestFile, "MANUAL")
			}
		}
		goSum, err := h1.Run()
		if err != nil {
			t.Fatal(err)
		}
		if goSum.Status != "CHECKPOINTED" || goSum.ProcessedRecords != 3000 || goSum.Generation != 1 {
			t.Fatalf("unexpected Go checkpoint summary: %+v", goSum)
		}

		l2, err := PrepareLayout(ws, "J102", "A2")
		if err != nil {
			t.Fatal(err)
		}
		pyCode := `
import json, sys
sys.path.insert(0, sys.argv[1])
from compute_fabric.checkpoint import CheckpointHelper, verify_final_output, batch_input_digest
h = CheckpointHelper.open(
    sys.argv[2], "J102", "A2", "W1", 10000, sys.argv[3], sys.argv[4],
    resume_manifest=sys.argv[5], resume_digest=sys.argv[6], resume_generation=1
)
s = h.run()
fm, dig = verify_final_output(sys.argv[2], job_id="J102", device_id="W1", total_records=10000, input_digest=batch_input_digest(10000))
assert len(fm.segments) == 2
assert dig == s.output_digest
print(json.dumps(s.to_dict()))
`
		cmd := exec.Command(pyExe, "-c", pyCode, sdkPythonDir, l2.JobDir, l2.RequestFile, l2.StageDir, goSum.ManifestFile, goSum.ManifestDigest)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("python resume failed: %v\n%s", err, out)
		}
		var pySum Summary
		if err := json.Unmarshal(out, &pySum); err != nil {
			t.Fatalf("unmarshal python summary: %v\n%s", err, out)
		}
		if pySum.Status != "COMPLETED" || pySum.ProcessedRecords != total || pySum.OutputDigest != wantDigest {
			t.Fatalf("unexpected python completion summary: %+v want %s", pySum, wantDigest)
		}
		// Double-check Go VerifyFinalOutput accepts the final manifest produced by Python!
		if _, gotDig, err := VerifyFinalOutput(l2.JobDir, Binding{
			FormatVersion:  FormatVersion,
			RuntimeVersion: RuntimeVersion,
			JobID:          "J102",
			DeviceID:       "W1",
			TotalRecords:   total,
			InputDigest:    demo.BatchInputDigest(total),
		}); err != nil || gotDig != wantDigest {
			t.Fatalf("Go VerifyFinalOutput rejected Python final output: err=%v got=%s want=%s", err, gotDig, wantDigest)
		}
	})
}
