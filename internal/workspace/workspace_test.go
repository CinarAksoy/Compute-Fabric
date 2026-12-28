package workspace

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestDeterministicDigestAndSingleByteSensitivity(t *testing.T) {
	a := []FileEntry{
		{Path: "pkg/b.go", Size: 5, SHA256: shaHex([]byte("hello"))},
		{Path: "empty.txt", Size: 0, SHA256: EmptySHA256},
		{Path: "bin/data.bin", Size: 4, SHA256: shaHex([]byte{0x00, 0xff, 0x10, 0x20})},
	}
	b := []FileEntry{a[2], a[0], a[1]}
	_, _, d1, tot1, err := BuildCanonicalManifest(a, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	_, _, d2, tot2, err := BuildCanonicalManifest(b, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	if d1 != d2 || tot1 != tot2 || tot1 != 9 {
		t.Fatalf("reordered manifest mismatch: %s vs %s (%d vs %d)", d1, d2, tot1, tot2)
	}
	// Single byte change must change digest.
	c := []FileEntry{
		{Path: "pkg/b.go", Size: 5, SHA256: shaHex([]byte("hellO"))},
		{Path: "empty.txt", Size: 0, SHA256: EmptySHA256},
		{Path: "bin/data.bin", Size: 4, SHA256: shaHex([]byte{0x00, 0xff, 0x10, 0x20})},
	}
	_, _, d3, _, err := BuildCanonicalManifest(c, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	if d3 == d1 {
		t.Fatal("single byte change did not change manifest digest")
	}
}

func TestPathValidationWindowsAndLinuxRules(t *testing.T) {
	bad := []string{
		"",
		"/etc/passwd",
		"\\windows\\system32",
		"a\\b.go",
		"../secret.txt",
		"a/../b.go",
		"./main.go",
		"a//b.go",
		"a/",
		"C:/foo.go",
		"file.txt:ads",
		"CON",
		"dir/con.txt",
		"dir/NUL",
		"dir/PRN.go",
		"dir/aux.md",
		"dir/COM1",
		"dir/LPT9.log",
		"trailing.",
		"trailing ",
		"dir/bad\x00name",
		"dir/bad\nname",
		"dir/bad<name>",
		"dir/bad?name",
	}
	for _, p := range bad {
		if err := ValidateRelativePath(p); err == nil {
			t.Errorf("expected invalid path %q to be rejected", p)
		}
	}
	good := []string{"main.go", "pkg/sub/file_1.go", "data/00.bin", "README.md", "go.mod"}
	for _, p := range good {
		if err := ValidateRelativePath(p); err != nil {
			t.Errorf("expected valid path %q to pass, got %v", p, err)
		}
	}
}

func TestCaseAndUnicodeCollisions(t *testing.T) {
	_, _, _, err := ValidateManifest(ManifestVersion, []FileEntry{
		{Path: "README.md", Size: 1, SHA256: shaHex([]byte("a"))},
		{Path: "readme.md", Size: 1, SHA256: shaHex([]byte("b"))},
	}, Limits{})
	if !errors.Is(err, ErrPathCollision) {
		t.Fatalf("expected case collision error, got %v", err)
	}
	// Composed vs decomposed 'é' (U+00E9 vs U+0065 U+0301).
	nfc := "caf\u00e9.txt"
	nfd := "cafe\u0301.txt"
	_, _, _, _, err = BuildCanonicalManifest([]FileEntry{
		{Path: nfc, Size: 1, SHA256: shaHex([]byte("a"))},
		{Path: nfd, Size: 1, SHA256: shaHex([]byte("b"))},
	}, Limits{})
	if !errors.Is(err, ErrPathCollision) {
		t.Fatalf("expected unicode collision error, got %v", err)
	}
	// File vs directory prefix collision.
	_, _, _, _, err = BuildCanonicalManifest([]FileEntry{
		{Path: "pkg", Size: 1, SHA256: shaHex([]byte("a"))},
		{Path: "pkg/a.go", Size: 1, SHA256: shaHex([]byte("b"))},
	}, Limits{})
	if !errors.Is(err, ErrPathCollision) {
		t.Fatalf("expected file/dir collision error, got %v", err)
	}
}

func TestPrepareExcludesCanaryBinaryEmptyAndDetectsMidCaptureEdit(t *testing.T) {
	root := t.TempDir()
	mustWrite(t, filepath.Join(root, "go.mod"), []byte("module example.com/fixture\n\ngo 1.27\n"))
	mustWrite(t, filepath.Join(root, "main.go"), []byte("package main\nfunc main() {}\n"))
	mustWrite(t, filepath.Join(root, "empty.txt"), []byte{})
	binBytes := []byte{0x00, 0x01, 0x7f, 0x80, 0xfe, 0xff}
	mustWrite(t, filepath.Join(root, "assets", "sample.bin"), binBytes)
	// Planted secrets and git metadata that MUST be excluded.
	mustWrite(t, filepath.Join(root, ".env"), []byte("CANARY_SECRET=DO_NOT_LEAK\n"))
	mustWrite(t, filepath.Join(root, "canary.secret"), []byte("TOP_SECRET_CANARY"))
	mustWrite(t, filepath.Join(root, "secrets", "api.txt"), []byte("API_KEY=12345"))
	mustWrite(t, filepath.Join(root, ".git", "HEAD"), []byte("0123456789abcdef0123456789abcdef01234567\n"))

	snap, err := Prepare(context.Background(), PrepareOptions{Root: root})
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Manifest.Files) != 4 {
		t.Fatalf("expected 4 included files, got %d: %+v", len(snap.Manifest.Files), snap.Manifest.Files)
	}
	for _, f := range snap.Manifest.Files {
		if f.Path == ".env" || f.Path == "canary.secret" || f.Path == "secrets/api.txt" {
			t.Fatalf("secret file leaked into manifest: %s", f.Path)
		}
	}
	if len(snap.Excluded) < 4 {
		t.Fatalf("expected excluded omissions to be reported, got %+v", snap.Excluded)
	}
	if snap.Provenance == nil || snap.Provenance.GitRevision != "0123456789abcdef0123456789abcdef01234567" {
		t.Fatalf("expected git provenance, got %+v", snap.Provenance)
	}

	// Verify empty and binary file entries.
	byPath := map[string]FileEntry{}
	for _, f := range snap.Manifest.Files {
		byPath[f.Path] = f
	}
	if byPath["empty.txt"].Size != 0 || byPath["empty.txt"].SHA256 != EmptySHA256 {
		t.Fatalf("bad empty file entry: %+v", byPath["empty.txt"])
	}
	if byPath["assets/sample.bin"].Size != int64(len(binBytes)) || byPath["assets/sample.bin"].SHA256 != shaHex(binBytes) {
		t.Fatalf("bad binary file entry: %+v", byPath["assets/sample.bin"])
	}

	// Mid-capture modification must abort with ErrSourceChanged.
	_, err = Prepare(context.Background(), PrepareOptions{
		Root: root,
		HookAfterStat: func(rel string) {
			if rel == "main.go" {
				p := filepath.Join(root, "main.go")
				_ = os.WriteFile(p, []byte("package main\n// edited mid-capture!\n"), 0600)
				future := time.Now().Add(2 * time.Second)
				_ = os.Chtimes(p, future, future)
			}
		},
	})
	if !errors.Is(err, ErrSourceChanged) {
		t.Fatalf("expected ErrSourceChanged on mid-capture modification, got %v", err)
	}
}

func TestLimitsAndMaterialize(t *testing.T) {
	root := t.TempDir()
	mustWrite(t, filepath.Join(root, "a.txt"), []byte("1234567890"))
	_, err := Prepare(context.Background(), PrepareOptions{
		Root:   root,
		Policy: Policy{Limits: Limits{MaxFileBytes: 5}},
	})
	if !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("expected ErrLimitExceeded, got %v", err)
	}

	snap, err := Prepare(context.Background(), PrepareOptions{Root: root})
	if err != nil {
		t.Fatal(err)
	}
	dest := t.TempDir()
	err = Materialize(context.Background(), dest, snap.Manifest, func(digest string) (io.ReadCloser, error) {
		src, ok := snap.Blobs[digest]
		if !ok {
			return nil, os.ErrNotExist
		}
		return os.Open(src.LocalPath)
	}, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(dest, "a.txt"))
	if err != nil || !bytes.Equal(got, []byte("1234567890")) {
		t.Fatalf("materialized bytes mismatch: %q (%v)", got, err)
	}

	// Corrupt blob during materialization must fail and leave no file behind.
	dest2 := t.TempDir()
	err = Materialize(context.Background(), dest2, snap.Manifest, func(digest string) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader([]byte("corrupt!!!"))), nil
	}, Limits{})
	if !errors.Is(err, ErrIntegrity) {
		t.Fatalf("expected ErrIntegrity on corrupt blob, got %v", err)
	}
	if _, statErr := os.Stat(filepath.Join(dest2, "a.txt")); !os.IsNotExist(statErr) {
		t.Fatalf("corrupt file was not removed: %v", statErr)
	}
}

func shaHex(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

func mustWrite(t *testing.T, p string, data []byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(p), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, data, 0600); err != nil {
		t.Fatal(err)
	}
}
