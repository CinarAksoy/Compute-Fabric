package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/CinarAksoy/Compute-Fabric/internal/workspace"
)

func TestInventoryMatchesPreparedSnapshotAndRejectsMismatch(t *testing.T) {
	inDir := t.TempDir()
	outDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(inDir, "main.go"), []byte("package main\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(inDir, "empty.txt"), []byte{}, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(inDir, "data.bin"), []byte{0x00, 0x01, 0xff}, 0600); err != nil {
		t.Fatal(err)
	}
	snap, err := workspace.Prepare(context.Background(), workspace.PrepareOptions{Root: inDir})
	if err != nil {
		t.Fatal(err)
	}
	if err := run([]string{
		"--input", inDir,
		"--output", outDir,
		"--job-id", "J1",
		"--attempt-id", "A1",
		"--snapshot-id", "S1",
		"--manifest-digest", snap.ManifestDigest,
	}); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(outDir, "inventory.json"))
	if err != nil {
		t.Fatal(err)
	}
	var report InventoryReport
	if err := json.Unmarshal(raw, &report); err != nil {
		t.Fatal(err)
	}
	if report.FileCount != 3 || report.TotalBytes != 16 || report.ComputedManifestDigest != snap.ManifestDigest {
		t.Fatalf("unexpected report: %+v", report)
	}

	// Mismatched expected digest must fail and write diagnostic.txt.
	badOut := t.TempDir()
	err = run([]string{
		"--input", inDir,
		"--output", badOut,
		"--job-id", "J1",
		"--attempt-id", "A1",
		"--snapshot-id", "S1",
		"--manifest-digest", "0000000000000000000000000000000000000000000000000000000000000000",
	})
	if err == nil {
		t.Fatal("expected digest mismatch failure")
	}
	if _, statErr := os.Stat(filepath.Join(badOut, "diagnostic.txt")); statErr != nil {
		t.Fatalf("expected diagnostic.txt on mismatch: %v", statErr)
	}
}
