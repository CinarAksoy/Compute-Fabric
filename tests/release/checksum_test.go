package release_test

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"
)

// verifyChecksumFile validates a SHA256SUMS.txt file using sha256sum format:
// "<64 lowercase hex>  <filename>".
func verifyChecksumFile(dir, sumsPath string) ([]string, error) {
	raw, err := os.ReadFile(sumsPath)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		if line == "" {
			continue
		}
		want, name, ok := strings.Cut(line, "  ")
		if !ok || len(want) != 64 || strings.ContainsAny(name, `/\`) || name == ".." {
			return names, errors.New("malformed SHA256SUMS entry")
		}
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return names, err
		}
		sum := sha256.Sum256(data)
		got := hex.EncodeToString(sum[:])
		if got != want {
			return names, errors.New("checksum mismatch for " + name)
		}
		names = append(names, name)
	}
	if len(names) == 0 {
		return nil, errors.New("empty SHA256SUMS file")
	}
	return names, nil
}

func tarEntries(archivePath string) (map[string]bool, error) {
	f, err := os.Open(archivePath)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	gr, err := gzip.NewReader(f)
	if err != nil {
		return nil, err
	}
	defer gr.Close()
	tr := tar.NewReader(gr)
	entries := map[string]bool{}
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		entries[path.Base(hdr.Name)] = true
	}
	return entries, nil
}

func assertRequiredLinuxEntries(t *testing.T, archivePath string) {
	t.Helper()
	entries, err := tarEntries(archivePath)
	if err != nil {
		t.Fatalf("failed reading %s: %v", archivePath, err)
	}
	for _, req := range []string{
		"controller", "worker", "fabric", "fabric-mcp", "fabric-dashboard",
		"fabric-bench", "sum", "batch", "inventory", "watchdog", "service_demo",
		"install-linux.sh", "uninstall-linux.sh",
	} {
		if !entries[req] {
			t.Fatalf("linux archive %s missing required entry %q", filepath.Base(archivePath), req)
		}
	}
}

func TestVerifyChecksumFile(t *testing.T) {
	dir := t.TempDir()
	bundle := filepath.Join(dir, "compute-fabric-test.zip")
	payload := []byte("reproducible-release-bytes")
	if err := os.WriteFile(bundle, payload, 0644); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(payload)
	sumsPath := filepath.Join(dir, "SHA256SUMS.txt")
	if err := os.WriteFile(sumsPath, []byte(hex.EncodeToString(sum[:])+"  compute-fabric-test.zip\n"), 0644); err != nil {
		t.Fatal(err)
	}
	names, err := verifyChecksumFile(dir, sumsPath)
	if err != nil || len(names) != 1 {
		t.Fatalf("expected 1 verified archive, got n=%d err=%v", len(names), err)
	}

	// Verify Linux tarball entry check catches missing binaries.
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gw)
	for _, name := range []string{"bundle/controller", "bundle/worker", "bundle/sum"} {
		body := []byte("x")
		_ = tw.WriteHeader(&tar.Header{Name: name, Mode: 0755, Size: int64(len(body))})
		_, _ = tw.Write(body)
	}
	_ = tw.Close()
	_ = gw.Close()
	sampleTar := filepath.Join(dir, "sample-linux.tar.gz")
	if err := os.WriteFile(sampleTar, buf.Bytes(), 0644); err != nil {
		t.Fatal(err)
	}
	entries, err := tarEntries(sampleTar)
	if err != nil || !entries["sum"] || entries["batch"] {
		t.Fatalf("unexpected sample tar entries: %v err=%v", entries, err)
	}

	// Tampering must fail checksum verification.
	if err := os.WriteFile(bundle, []byte("tampered"), 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := verifyChecksumFile(dir, sumsPath); err == nil {
		t.Fatal("expected tampered archive to fail checksum check")
	}

	// If FABRIC_RELEASE_DIR is set by release verification runs, verify real bundles too.
	if relDir := os.Getenv("FABRIC_RELEASE_DIR"); relDir != "" {
		realNames, err := verifyChecksumFile(relDir, filepath.Join(relDir, "SHA256SUMS.txt"))
		if err != nil {
			t.Fatalf("real release bundle verification failed: %v", err)
		}
		if len(realNames) != 5 {
			t.Fatalf("expected 5 release archives, verified %d", len(realNames))
		}
		linuxVerified := 0
		for _, name := range realNames {
			if strings.Contains(name, "-linux-") && strings.HasSuffix(name, ".tar.gz") {
				assertRequiredLinuxEntries(t, filepath.Join(relDir, name))
				linuxVerified++
			}
		}
		if linuxVerified != 2 {
			t.Fatalf("expected 2 verified Linux archives (arm64 & amd64), got %d", linuxVerified)
		}
	}
}
