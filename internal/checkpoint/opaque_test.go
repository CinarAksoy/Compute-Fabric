package checkpoint

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"
)

func TestOpaqueStateDirPackVerifyAndRestore(t *testing.T) {
	ws := t.TempDir()
	sum := sha256.Sum256([]byte("fabric-exec-v1:test"))
	inputDigest := hex.EncodeToString(sum[:])

	// Generation 1: write state.json + _fabric_progress.json (step 30 / 100).
	l1, err := PrepareLayout(ws, "J1", "A1")
	if err != nil {
		t.Fatal(err)
	}
	state1 := filepath.Join(l1.AttemptDir, "state")
	if err := os.MkdirAll(state1, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(state1, "state.json"), []byte(`{"epoch":3,"loss":0.25}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(state1, "_fabric_progress.json"), []byte(`{"processed_records":30,"total_records":100}`), 0600); err != nil {
		t.Fatal(err)
	}

	s1, err := PackStateDir(l1.JobDir, state1, "J1", "A1", "W1", inputDigest, "")
	if err != nil {
		t.Fatalf("PackStateDir gen 1: %v", err)
	}
	if s1.Generation != 1 || s1.ProcessedRecords != 30 || s1.TotalRecords != 100 {
		t.Fatalf("unexpected gen 1 summary: %+v", s1)
	}

	// Restore into attempt A2 and advance to step 70 / 100.
	l2, err := PrepareLayout(ws, "J1", "A2")
	if err != nil {
		t.Fatal(err)
	}
	state2 := filepath.Join(l2.AttemptDir, "state")
	if err := os.MkdirAll(state2, 0700); err != nil {
		t.Fatal(err)
	}
	p1 := uint64(30)
	if err := RestoreStateDir(l2.JobDir, s1.ManifestFile, state2, Binding{
		FormatVersion:    FormatVersion,
		RuntimeVersion:   RuntimeVersion,
		JobID:            "J1",
		SourceAttemptID:  "A1",
		DeviceID:         "W1",
		TotalRecords:     100,
		InputDigest:      inputDigest,
		ManifestDigest:   s1.ManifestDigest,
		Generation:       1,
		ProcessedRecords: &p1,
		OpaqueSegments:   true,
	}); err != nil {
		t.Fatalf("RestoreStateDir: %v", err)
	}
	restored, err := os.ReadFile(filepath.Join(state2, "state.json"))
	if err != nil || string(restored) != `{"epoch":3,"loss":0.25}` {
		t.Fatalf("unexpected restored state.json: %q err=%v", string(restored), err)
	}

	if err := os.WriteFile(filepath.Join(state2, "state.json"), []byte(`{"epoch":7,"loss":0.08}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(state2, "_fabric_progress.json"), []byte(`{"processed_records":70,"total_records":100}`), 0600); err != nil {
		t.Fatal(err)
	}
	s2, err := PackStateDir(l2.JobDir, state2, "J1", "A2", "W1", inputDigest, s1.ManifestFile)
	if err != nil {
		t.Fatalf("PackStateDir gen 2: %v", err)
	}
	if s2.Generation != 2 || s2.ProcessedRecords != 70 || s2.TotalRecords != 100 || s2.SegmentCount != 2 {
		t.Fatalf("unexpected gen 2 summary: %+v", s2)
	}
}
