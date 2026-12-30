package release_test

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// verifyChecksumFile validates a SHA256SUMS.txt file using sha256sum format:
// "<64 lowercase hex>  <filename>".
func verifyChecksumFile(dir, sumsPath string) (int, error) {
	raw, err := os.ReadFile(sumsPath)
	if err != nil {
		return 0, err
	}
	count := 0
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		if line == "" {
			continue
		}
		want, name, ok := strings.Cut(line, "  ")
		if !ok || len(want) != 64 || strings.ContainsAny(name, `/\`) || name == ".." {
			return count, errors.New("malformed SHA256SUMS entry")
		}
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return count, err
		}
		sum := sha256.Sum256(data)
		got := hex.EncodeToString(sum[:])
		if got != want {
			return count, errors.New("checksum mismatch for " + name)
		}
		count++
	}
	if count == 0 {
		return 0, errors.New("empty SHA256SUMS file")
	}
	return count, nil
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
	n, err := verifyChecksumFile(dir, sumsPath)
	if err != nil || n != 1 {
		t.Fatalf("expected 1 verified archive, got n=%d err=%v", n, err)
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
		realCount, err := verifyChecksumFile(relDir, filepath.Join(relDir, "SHA256SUMS.txt"))
		if err != nil {
			t.Fatalf("real release bundle verification failed: %v", err)
		}
		if realCount != 5 {
			t.Fatalf("expected 5 release archives, verified %d", realCount)
		}
	}
}
