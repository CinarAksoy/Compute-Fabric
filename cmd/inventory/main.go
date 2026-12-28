package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"github.com/CinarAksoy/Compute-Fabric/internal/localstate"
	"github.com/CinarAksoy/Compute-Fabric/internal/workspace"
)

type InventoryReport struct {
	Version                int                   `json:"version"`
	SnapshotID             string                `json:"snapshot_id"`
	ManifestDigest         string                `json:"manifest_digest"`
	ComputedManifestDigest string                `json:"computed_manifest_digest"`
	FileCount              int                   `json:"file_count"`
	TotalBytes             int64                 `json:"total_bytes"`
	Files                  []workspace.FileEntry `json:"files"`
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("inventory", flag.ContinueOnError)
	inputDir := fs.String("input", "", "materialized snapshot input directory")
	outputDir := fs.String("output", "", "attempt output directory")
	jobID := fs.String("job-id", "", "job identifier")
	attemptID := fs.String("attempt-id", "", "attempt identifier")
	snapshotID := fs.String("snapshot-id", "", "snapshot identifier")
	manifestDigest := fs.String("manifest-digest", "", "expected manifest digest")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *inputDir == "" || *outputDir == "" || *snapshotID == "" || *manifestDigest == "" {
		return errors.New("required flags: --input --output --snapshot-id --manifest-digest")
	}
	if !filepath.IsAbs(*inputDir) || !filepath.IsAbs(*outputDir) {
		return errors.New("--input and --output must be absolute paths")
	}

	// Read every materialized file strictly as data without applying client-side
	// exclusions (exclusions were already enforced on the client before upload).
	snap, err := workspace.Prepare(context.Background(), workspace.PrepareOptions{
		Root: *inputDir,
		Policy: workspace.Policy{
			DisableDefaultExclusion: true,
		},
	})
	if err != nil {
		writeDiagnostic(*outputDir, fmt.Sprintf("inventory scan failed for %s/%s: %v\n", *jobID, *attemptID, err))
		return err
	}

	report := InventoryReport{
		Version:                workspace.ManifestVersion,
		SnapshotID:             *snapshotID,
		ManifestDigest:         *manifestDigest,
		ComputedManifestDigest: snap.ManifestDigest,
		FileCount:              len(snap.Manifest.Files),
		TotalBytes:             snap.TotalBytes,
		Files:                  snap.Manifest.Files,
	}
	if report.Files == nil {
		report.Files = []workspace.FileEntry{}
	}
	raw, err := json.Marshal(report)
	if err != nil {
		return err
	}
	if snap.ManifestDigest != *manifestDigest {
		writeDiagnostic(*outputDir, fmt.Sprintf("manifest digest mismatch: expected %s, computed %s\n", *manifestDigest, snap.ManifestDigest))
		return fmt.Errorf("manifest digest mismatch: expected %s, got %s", *manifestDigest, snap.ManifestDigest)
	}
	if err := localstate.Write(filepath.Join(*outputDir, "inventory.json"), raw); err != nil {
		return err
	}
	summary := map[string]any{
		"file_count":      report.FileCount,
		"total_bytes":     report.TotalBytes,
		"snapshot_id":     report.SnapshotID,
		"manifest_digest": report.ComputedManifestDigest,
	}
	return json.NewEncoder(os.Stdout).Encode(summary)
}

func writeDiagnostic(outputDir, msg string) {
	_ = localstate.Write(filepath.Join(outputDir, "diagnostic.txt"), []byte(msg))
}
