package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/CinarAksoy/Compute-Fabric/internal/demo"
)

func TestComputeStats(t *testing.T) {
	s := computeStats([]float64{10, 50, 20, 40, 30})
	if s.Count != 5 || s.MinMS != 10 || s.P50MS != 30 || s.P95MS != 50 || s.MaxMS != 50 || s.AvgMS != 30 {
		t.Fatalf("unexpected stats: %+v", s)
	}
}

func TestVerifySegmentsIntegrityDetectsExactMissingAndDuplicates(t *testing.T) {
	dir := t.TempDir()
	const total uint64 = 10
	var seg1, seg2 strings.Builder
	for i := uint64(1); i <= 5; i++ {
		seg1.WriteString(demo.BatchRecordLine(i))
	}
	for i := uint64(6); i <= total; i++ {
		seg2.WriteString(demo.BatchRecordLine(i))
	}
	if err := os.WriteFile(filepath.Join(dir, "seg-1.dat"), []byte(seg1.String()), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "seg-2.dat"), []byte(seg2.String()), 0600); err != nil {
		t.Fatal(err)
	}
	want := demo.BatchReferenceDigest(total)
	ok, err := verifySegmentsIntegrity(dir, total, want, want)
	if err != nil {
		t.Fatal(err)
	}
	if !ok.DigestMatched || ok.MissingRecords != 0 || ok.DuplicateRecords != 0 || ok.CorruptRecords != 0 || ok.ObservedRecords != total {
		t.Fatalf("expected clean integrity, got %+v", ok)
	}

	// Inject a duplicate record 5 and drop record 10.
	badSeg2 := demo.BatchRecordLine(5) + demo.BatchRecordLine(6) + demo.BatchRecordLine(7) + demo.BatchRecordLine(8) + demo.BatchRecordLine(9)
	if err := os.WriteFile(filepath.Join(dir, "seg-2.dat"), []byte(badSeg2), 0600); err != nil {
		t.Fatal(err)
	}
	bad, err := verifySegmentsIntegrity(dir, total, want, want)
	if err != nil {
		t.Fatal(err)
	}
	if bad.DigestMatched || bad.MissingRecords != 1 || bad.DuplicateRecords != 1 {
		t.Fatalf("expected missing=1 duplicate=1, got %+v", bad)
	}
}

func TestRenderMarkdownIncludesHonestGPUSkip(t *testing.T) {
	md := renderMarkdown(Report{
		SchemaVersion: 1,
		GeneratedAt:   "2026-12-30T20:00:00Z",
		Build:         BuildMeta{Version: "0.5.0-beta.1", GitCommit: "abc1234", GoVersion: "go1.27.5"},
		Host:          HostMeta{OS: "windows", Arch: "amd64", LogicalCPUs: 16, TotalRAMMiB: 32768, AvailRAMMiB: 16384},
		Service:       ServiceBenchResult{Status: "SKIPPED_DOCKER_UNAVAILABLE", Reason: "Docker stopped"},
		GPU:           GPUBenchResult{Status: "HARDWARE_UNAVAILABLE", Reason: "HARDWARE_UNAVAILABLE: no NVIDIA NVML device detected on this host"},
	})
	if !strings.Contains(md, "HARDWARE_UNAVAILABLE: no NVIDIA NVML device") {
		t.Fatalf("markdown missing honest GPU skip:\n%s", md)
	}
	if !strings.Contains(md, "SKIPPED_DOCKER_UNAVAILABLE") {
		t.Fatalf("markdown missing honest Docker skip:\n%s", md)
	}
}
