package checkpoint

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/CinarAksoy/Compute-Fabric/internal/demo"
)

func TestMilestone4500AndFullComparison(t *testing.T) {
	ws := t.TempDir()
	// Run 1: uninterrupted reference 1..10000
	refLayout, err := PrepareLayout(ws, "J1", "A1")
	if err != nil {
		t.Fatal(err)
	}
	refHelper, err := Open(refLayout.JobDir, "J1", "A1", "W1", 10000, refLayout.RequestFile, refLayout.StageDir, "", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	refSummary, err := refHelper.Run()
	if err != nil {
		t.Fatal(err)
	}
	if refSummary.Status != "COMPLETED" || refSummary.ProcessedRecords != 10000 || refSummary.OutputDigest != demo.BatchReferenceDigest(10000) {
		t.Fatalf("unexpected reference summary: %+v", refSummary)
	}

	// Run 2: interrupt at exact record 4,500, verify first resumed input is 4,501, compare all 10,000 records.
	layout1, err := PrepareLayout(ws, "J2", "A2")
	if err != nil {
		t.Fatal(err)
	}
	h1, err := Open(layout1.JobDir, "J2", "A2", "W1", 10000, layout1.RequestFile, layout1.StageDir, "", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	h1.OnRecord = func(id uint64) {
		if id == 4500 {
			if err := RequestCheckpoint(layout1.RequestFile, "OWNER_ACTIVITY"); err != nil {
				t.Errorf("request checkpoint: %v", err)
			}
		}
	}
	s1, err := h1.Run()
	if err != nil {
		t.Fatal(err)
	}
	if s1.Status != "CHECKPOINTED" || s1.ProcessedRecords != 4500 || s1.Generation != 1 || s1.SegmentCount != 1 {
		t.Fatalf("unexpected checkpoint summary: %+v", s1)
	}

	// Resume in a fresh Helper with A3; verify first processed input is 4,501.
	layout2, err := PrepareLayout(ws, "J2", "A3")
	if err != nil {
		t.Fatal(err)
	}
	h2, err := Open(layout2.JobDir, "J2", "A3", "W1", 10000, layout2.RequestFile, layout2.StageDir, s1.ManifestFile, s1.ManifestDigest, s1.Generation)
	if err != nil {
		t.Fatal(err)
	}
	if h2.StartRecord != 4501 {
		t.Fatalf("expected StartRecord 4501, got %d", h2.StartRecord)
	}
	var firstObserved uint64
	h2.OnRecord = func(id uint64) {
		if firstObserved == 0 {
			firstObserved = id
		}
	}
	s2, err := h2.Run()
	if err != nil {
		t.Fatal(err)
	}
	if firstObserved != 4501 {
		t.Fatalf("expected first resumed input 4501, got %d", firstObserved)
	}
	if s2.Status != "COMPLETED" || s2.ProcessedRecords != 10000 || s2.OutputDigest != refSummary.OutputDigest {
		t.Fatalf("resumed output mismatch: %+v vs ref %+v", s2, refSummary)
	}
	// Independently verify every single record 1..10000 appears once with exact value.
	finalManifest, digest, err := VerifyFinalOutput(layout2.JobDir, Binding{
		FormatVersion:  FormatVersion,
		RuntimeVersion: RuntimeVersion,
		JobID:          "J2",
		DeviceID:       "W1",
		TotalRecords:   10000,
		InputDigest:    demo.BatchInputDigest(10000),
	})
	if err != nil {
		t.Fatal(err)
	}
	if digest != refSummary.OutputDigest || len(finalManifest.Segments) != 2 {
		t.Fatalf("final verification mismatch: digest=%s segs=%d", digest, len(finalManifest.Segments))
	}
}

func TestCorruptedMalformedTraversalAndRetention(t *testing.T) {
	ws := t.TempDir()
	layout, err := PrepareLayout(ws, "J10", "A10")
	if err != nil {
		t.Fatal(err)
	}
	h, err := Open(layout.JobDir, "J10", "A10", "W1", 500, layout.RequestFile, layout.StageDir, "", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	h.OnRecord = func(id uint64) {
		if id == 200 {
			_ = RequestCheckpoint(layout.RequestFile, "MANUAL")
		}
	}
	s1, err := h.Run()
	if err != nil {
		t.Fatal(err)
	}
	bind := Binding{
		FormatVersion:  FormatVersion,
		RuntimeVersion: RuntimeVersion,
		JobID:          "J10",
		DeviceID:       "W1",
		TotalRecords:   500,
		InputDigest:    demo.BatchInputDigest(500),
		ManifestDigest: s1.ManifestDigest,
		Generation:     1,
	}
	// Wrong device binding rejected
	wrongDev := bind
	wrongDev.DeviceID = "W2"
	if _, _, _, err := VerifyManifest(layout.JobDir, "manifests", s1.ManifestFile, wrongDev); err == nil {
		t.Fatal("wrong device accepted")
	}

	// Path traversal rejected
	if _, err := SafePath(layout.ManifestsDir, "../gen-1.json", false); err == nil {
		t.Fatal("path traversal accepted")
	}
	if _, err := SafePath(layout.SegmentsDir, `sub\seg.dat`, false); err == nil {
		t.Fatal("separator accepted")
	}

	// Simulate partial / interrupted write of generation 2 (orphan staging & truncated manifest);
	// generation 1 must remain completely readable and intact.
	orphanSeg := filepath.Join(layout.SegmentsDir, "seg-A11-g2-201-350.dat")
	if err := os.WriteFile(orphanSeg, []byte("201,partial"), 0600); err != nil {
		t.Fatal(err)
	}
	partialManifest := filepath.Join(layout.ManifestsDir, "gen-2.json")
	if err := os.WriteFile(partialManifest, []byte(`{"format_version":1,"broken`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := VerifyManifest(layout.JobDir, "manifests", "gen-2.json", Binding{JobID: "J10", DeviceID: "W1", TotalRecords: 500}); err == nil {
		t.Fatal("partial gen-2 manifest accepted")
	}
	if _, _, _, err := VerifyManifest(layout.JobDir, "manifests", s1.ManifestFile, bind); err != nil {
		t.Fatalf("previous generation damaged after partial write: %v", err)
	}

	// Malformed range (gap) rejected
	badRange := Manifest{
		FormatVersion: 1, RuntimeVersion: 1, JobID: "J10", SourceAttemptID: "A11", DeviceID: "W1",
		Generation: 2, TotalRecords: 500, ProcessedRecords: 300, InputDigest: demo.BatchInputDigest(500),
		Segments: []Segment{
			{File: "seg-A10-g1-1-200.dat", StartID: 1, EndID: 199, Bytes: 10, SHA256: strings.Repeat("a", 64)},
			{File: "seg-A11-g2-201-300.dat", StartID: 201, EndID: 300, Bytes: 10, SHA256: strings.Repeat("b", 64)},
		},
	}
	raw, _ := json.Marshal(badRange)
	_ = os.WriteFile(partialManifest, raw, 0600)
	if _, _, _, err := VerifyManifest(layout.JobDir, "manifests", "gen-2.json", Binding{JobID: "J10", DeviceID: "W1", TotalRecords: 500}); err == nil {
		t.Fatal("gapped range manifest accepted")
	}

	// Pruning unreferenced files removes orphan gen-2 and orphan segment while keeping gen-1 and its segment.
	if err := PruneUnreferenced(layout.JobDir, []string{s1.ManifestFile}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(orphanSeg); !os.IsNotExist(err) {
		t.Fatal("orphan segment not pruned")
	}
	if _, err := os.Stat(partialManifest); !os.IsNotExist(err) {
		t.Fatal("unreferenced manifest not pruned")
	}
	if _, _, _, err := VerifyManifest(layout.JobDir, "manifests", s1.ManifestFile, bind); err != nil {
		t.Fatalf("pruning damaged kept generation: %v", err)
	}

	// Corrupted segment byte rejected
	segPath := filepath.Join(layout.SegmentsDir, "seg-A10-g1-1-200.dat")
	orig, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatal(err)
	}
	corrupt := append([]byte(nil), orig...)
	corrupt[0] = 'X'
	if err := os.WriteFile(segPath, corrupt, 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := VerifyManifest(layout.JobDir, "manifests", s1.ManifestFile, bind); err == nil {
		t.Fatal("corrupted segment accepted")
	}
}

func TestCrossDeviceRestoreAndSourceDeviceBinding(t *testing.T) {
	ws := t.TempDir()
	// W1 produces gen-1 checkpoint at record 350 of 1000.
	l1, err := PrepareLayout(ws, "J20", "A1")
	if err != nil {
		t.Fatal(err)
	}
	h1, err := Open(l1.JobDir, "J20", "A1", "W1", 1000, l1.RequestFile, l1.StageDir, "", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	h1.OnRecord = func(id uint64) {
		if id == 350 {
			_ = RequestCheckpoint(l1.RequestFile, "MANUAL")
		}
	}
	s1, err := h1.Run()
	if err != nil {
		t.Fatal(err)
	}
	if s1.Status != "CHECKPOINTED" || s1.ProcessedRecords != 350 || s1.Generation != 1 {
		t.Fatalf("unexpected gen-1 summary: %+v", s1)
	}

	// Mismatched sourceDeviceID ("W3") must be strictly rejected.
	lBad, err := PrepareLayout(ws, "J20", "A2")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenWithSourceDevice(lBad.JobDir, "J20", "A2", "W2", "W3", 1000, lBad.RequestFile, lBad.StageDir, s1.ManifestFile, s1.ManifestDigest, s1.Generation); err == nil {
		t.Fatal("expected mismatched sourceDeviceID W3 to be rejected")
	}
	// Default same-device Open on W2 must also reject manifest produced by W1.
	if _, err := Open(lBad.JobDir, "J20", "A2", "W2", 1000, lBad.RequestFile, lBad.StageDir, s1.ManifestFile, s1.ManifestDigest, s1.Generation); err == nil {
		t.Fatal("expected same-device Open on W2 to reject W1 manifest")
	}

	// W2 restores from W1's gen-1 manifest, interrupts at record 700 -> gen-2 stamped with W2.
	l2, err := PrepareLayout(ws, "J20", "A3")
	if err != nil {
		t.Fatal(err)
	}
	h2, err := OpenWithSourceDevice(l2.JobDir, "J20", "A3", "W2", "W1", 1000, l2.RequestFile, l2.StageDir, s1.ManifestFile, s1.ManifestDigest, s1.Generation)
	if err != nil {
		t.Fatalf("cross-device OpenWithSourceDevice failed: %v", err)
	}
	if h2.StartRecord != 351 || h2.DeviceID != "W2" {
		t.Fatalf("unexpected helper state: start=%d device=%s", h2.StartRecord, h2.DeviceID)
	}
	h2.OnRecord = func(id uint64) {
		if id == 700 {
			_ = RequestCheckpoint(l2.RequestFile, "OWNER_ACTIVITY")
		}
	}
	s2, err := h2.Run()
	if err != nil {
		t.Fatal(err)
	}
	if s2.Status != "CHECKPOINTED" || s2.ProcessedRecords != 700 || s2.Generation != 2 || s2.SegmentCount != 2 {
		t.Fatalf("unexpected gen-2 summary: %+v", s2)
	}
	// Verify gen-2 manifest is stamped with resuming Worker "W2".
	m2, _, _, err := VerifyManifest(l2.JobDir, "manifests", s2.ManifestFile, Binding{
		FormatVersion:  FormatVersion,
		RuntimeVersion: RuntimeVersion,
		JobID:          "J20",
		DeviceID:       "W2",
		TotalRecords:   1000,
		InputDigest:    demo.BatchInputDigest(1000),
		ManifestDigest: s2.ManifestDigest,
		Generation:     2,
	})
	if err != nil {
		t.Fatalf("gen-2 manifest not stamped with W2: %v", err)
	}
	if m2.DeviceID != "W2" || m2.SourceAttemptID != "A3" {
		t.Fatalf("unexpected gen-2 identity: %+v", m2)
	}

	// W2 resumes gen-2 (with empty sourceDeviceID defaulting to W2) and completes 701..1000.
	l3, err := PrepareLayout(ws, "J20", "A4")
	if err != nil {
		t.Fatal(err)
	}
	h3, err := OpenWithSourceDevice(l3.JobDir, "J20", "A4", "W2", "", 1000, l3.RequestFile, l3.StageDir, s2.ManifestFile, s2.ManifestDigest, s2.Generation)
	if err != nil {
		t.Fatalf("same-device fallback OpenWithSourceDevice failed: %v", err)
	}
	s3, err := h3.Run()
	if err != nil {
		t.Fatal(err)
	}
	if s3.Status != "COMPLETED" || s3.ProcessedRecords != 1000 || s3.OutputDigest != demo.BatchReferenceDigest(1000) {
		t.Fatalf("unexpected final summary: %+v", s3)
	}
	finalM, finalDigest, err := VerifyFinalOutput(l3.JobDir, Binding{
		FormatVersion:  FormatVersion,
		RuntimeVersion: RuntimeVersion,
		JobID:          "J20",
		DeviceID:       "W2",
		TotalRecords:   1000,
		InputDigest:    demo.BatchInputDigest(1000),
	})
	if err != nil {
		t.Fatalf("final output verification failed: %v", err)
	}
	if finalM.DeviceID != "W2" || finalDigest != demo.BatchReferenceDigest(1000) || len(finalM.Segments) != 3 {
		t.Fatalf("unexpected final manifest: device=%s digest=%s segs=%d", finalM.DeviceID, finalDigest, len(finalM.Segments))
	}
}
