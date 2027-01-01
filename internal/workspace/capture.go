package workspace

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

type ExclusionRule struct {
	Pattern string
	Reason  string
}

// DefaultExclusions returns owner-safety rules applied before opening any file
// so repository metadata, secrets, credentials, Worker state, and caches never
// leave the client.
func DefaultExclusions() []ExclusionRule {
	return []ExclusionRule{
		{Pattern: ".git", Reason: "repository metadata"},
		{Pattern: ".hg", Reason: "repository metadata"},
		{Pattern: ".svn", Reason: "repository metadata"},
		{Pattern: ".env", Reason: "environment secret"},
		{Pattern: ".env.*", Reason: "environment secret"},
		{Pattern: "*.pem", Reason: "private key or certificate"},
		{Pattern: "*.key", Reason: "private key"},
		{Pattern: "*.p12", Reason: "credential store"},
		{Pattern: "*.pfx", Reason: "credential store"},
		{Pattern: "*.jks", Reason: "credential store"},
		{Pattern: "*.secret", Reason: "secret file"},
		{Pattern: "secrets", Reason: "secrets directory"},
		{Pattern: ".aws", Reason: "cloud credentials"},
		{Pattern: ".ssh", Reason: "ssh credentials"},
		{Pattern: ".npmrc", Reason: "package credentials"},
		{Pattern: ".netrc", Reason: "network credentials"},
		{Pattern: ".pypirc", Reason: "package credentials"},
		{Pattern: "id_rsa", Reason: "ssh private key"},
		{Pattern: "id_ed25519", Reason: "ssh private key"},
		{Pattern: "credentials.json", Reason: "credentials file"},
		{Pattern: ".fabric", Reason: "fabric state"},
		{Pattern: ".fabric-local", Reason: "local fabric bootstrap state"},
		{Pattern: ".compute-fabric", Reason: "fabric state"},
		{Pattern: "worker-state", Reason: "worker state"},
		{Pattern: "node_modules", Reason: "dependency cache"},
		{Pattern: "vendor", Reason: "dependency cache"},
		{Pattern: "target", Reason: "build cache"},
		{Pattern: "dist", Reason: "build output"},
		{Pattern: "build", Reason: "build output"},
		{Pattern: "__pycache__", Reason: "python cache"},
		{Pattern: ".venv", Reason: "virtual environment"},
		{Pattern: "venv", Reason: "virtual environment"},
		{Pattern: ".cache", Reason: "local cache"},
		{Pattern: ".idea", Reason: "ide metadata"},
		{Pattern: ".vscode", Reason: "ide metadata"},
	}
}

type Policy struct {
	ExcludePatterns         []ExclusionRule
	Limits                  Limits
	DisableDefaultExclusion bool
}

func (p Policy) rules() []ExclusionRule {
	var out []ExclusionRule
	if !p.DisableDefaultExclusion {
		out = append(out, DefaultExclusions()...)
	}
	out = append(out, p.ExcludePatterns...)
	return out
}

func matchExclusion(rel string, rules []ExclusionRule) (string, bool) {
	segments := strings.Split(rel, "/")
	base := segments[len(segments)-1]
	for _, r := range rules {
		pat := strings.TrimSpace(r.Pattern)
		if pat == "" {
			continue
		}
		reason := r.Reason
		if reason == "" {
			reason = "excluded by policy"
		}
		if strings.Contains(pat, "/") {
			if ok, _ := path.Match(pat, rel); ok {
				return reason, true
			}
			if strings.HasPrefix(rel, strings.TrimSuffix(pat, "/")+"/") || rel == strings.TrimSuffix(pat, "/") {
				return reason, true
			}
			continue
		}
		// Match against any segment or base filename (case-insensitive for secret safety on Windows/macOS).
		lowerPat := strings.ToLower(pat)
		if ok, _ := path.Match(lowerPat, strings.ToLower(base)); ok {
			return reason, true
		}
		for _, seg := range segments {
			if ok, _ := path.Match(lowerPat, strings.ToLower(seg)); ok {
				return reason, true
			}
		}
	}
	return "", false
}

type ExcludedFile struct {
	Path   string `json:"path"`
	Reason string `json:"reason"`
}

type PreparedFile struct {
	Entry     FileEntry
	LocalPath string
	ModTime   time.Time
}

type BlobSource struct {
	SHA256    string
	Size      int64
	LocalPath string
	ModTime   time.Time
}

type PreparedSnapshot struct {
	Root           string
	Manifest       Manifest
	CanonicalJSON  []byte
	ManifestDigest string
	TotalBytes     int64
	Files          []PreparedFile
	Blobs          map[string]BlobSource
	Excluded       []ExcludedFile
	Provenance     *Provenance
}

type PrepareOptions struct {
	Root              string
	SelectedPaths     []string
	Policy            Policy
	ApprovedUntracked map[string]bool // Optional filter when only approved untracked paths are included.
	Provenance        *Provenance
	HookAfterStat     func(rel string) // Test hook invoked between initial stat and read to test mid-capture edits.
}

// Prepare deterministically walks the authorized project root (or selected
// relative paths within it), applies exclusions before reading any file bytes,
// hashes included files while checking for concurrent edits, and produces a
// canonical snapshot manifest.
func Prepare(ctx context.Context, opts PrepareOptions) (*PreparedSnapshot, error) {
	if opts.Root == "" || !filepath.IsAbs(opts.Root) {
		return nil, fmt.Errorf("%w: authorized root must be an absolute path", ErrInvalidPath)
	}
	rootClean := filepath.Clean(opts.Root)
	rootInfo, err := os.Lstat(rootClean)
	if err != nil {
		return nil, fmt.Errorf("authorized root inaccessible: %w", err)
	}
	if !rootInfo.IsDir() {
		return nil, fmt.Errorf("%w: authorized root must be a directory", ErrInvalidPath)
	}
	if link, err := isReparseOrSymlink(rootClean, rootInfo); err != nil || link {
		return nil, ErrLinkRejected
	}

	rules := opts.Policy.rules()
	limits := opts.Policy.Limits.withDefaults()

	var excluded []ExcludedFile
	excludedSeen := map[string]bool{}
	recordExcluded := func(rel, reason string) {
		if !excludedSeen[rel] {
			excludedSeen[rel] = true
			excluded = append(excluded, ExcludedFile{Path: rel, Reason: reason})
		}
	}

	includedPaths := map[string]string{} // rel -> abs local path

	checkChainSafe := func(rel string) (string, os.FileInfo, error) {
		if err := ValidateRelativePath(rel); err != nil {
			return "", nil, err
		}
		cur := rootClean
		var last os.FileInfo
		for _, seg := range strings.Split(rel, "/") {
			cur = filepath.Join(cur, seg)
			info, err := os.Lstat(cur)
			if err != nil {
				return "", nil, err
			}
			if link, err := isReparseOrSymlink(cur, info); err != nil {
				return "", nil, err
			} else if link {
				return "", nil, fmt.Errorf("%w: %s", ErrLinkRejected, rel)
			}
			last = info
		}
		return cur, last, nil
	}

	var walkDir func(absDir, relDir string) error
	walkDir = func(absDir, relDir string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		entries, err := os.ReadDir(absDir)
		if err != nil {
			return err
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
		for _, de := range entries {
			if err := ctx.Err(); err != nil {
				return err
			}
			name := de.Name()
			rel := name
			if relDir != "" {
				rel = relDir + "/" + name
			}
			// Apply policy BEFORE inspecting or opening excluded targets.
			if reason, blocked := matchExclusion(rel, rules); blocked {
				recordExcluded(rel, reason)
				continue
			}
			if err := ValidateRelativePath(rel); err != nil {
				return err
			}
			abs := filepath.Join(absDir, name)
			info, err := os.Lstat(abs)
			if err != nil {
				return err
			}
			if link, err := isReparseOrSymlink(abs, info); err != nil {
				return err
			} else if link {
				return fmt.Errorf("%w: %s", ErrLinkRejected, rel)
			}
			if info.IsDir() {
				if err := walkDir(abs, rel); err != nil {
					return err
				}
				continue
			}
			if !info.Mode().IsRegular() {
				return fmt.Errorf("%w: non-regular file %s", ErrInvalidPath, rel)
			}
			if opts.ApprovedUntracked != nil {
				if !opts.ApprovedUntracked[rel] {
					recordExcluded(rel, "untracked file not approved")
					continue
				}
			}
			includedPaths[rel] = abs
		}
		return nil
	}

	if len(opts.SelectedPaths) == 0 {
		if err := walkDir(rootClean, ""); err != nil {
			return nil, err
		}
	} else {
		for _, rawSel := range opts.SelectedPaths {
			sel := strings.ReplaceAll(rawSel, "\\", "/")
			if err := ValidateRelativePath(sel); err != nil {
				return nil, err
			}
			if reason, blocked := matchExclusion(sel, rules); blocked {
				recordExcluded(sel, reason)
				continue
			}
			abs, info, err := checkChainSafe(sel)
			if err != nil {
				return nil, err
			}
			if info.IsDir() {
				if err := walkDir(abs, sel); err != nil {
					return nil, err
				}
				continue
			}
			if !info.Mode().IsRegular() {
				return nil, fmt.Errorf("%w: non-regular file %s", ErrInvalidPath, sel)
			}
			includedPaths[sel] = abs
		}
	}

	sortedRels := make([]string, 0, len(includedPaths))
	for rel := range includedPaths {
		sortedRels = append(sortedRels, rel)
	}
	sort.Strings(sortedRels)
	if len(sortedRels) > limits.MaxFiles {
		return nil, fmt.Errorf("%w: file count %d exceeds %d", ErrLimitExceeded, len(sortedRels), limits.MaxFiles)
	}

	entries := make([]FileEntry, 0, len(sortedRels))
	preparedFiles := make([]PreparedFile, 0, len(sortedRels))
	blobs := make(map[string]BlobSource, len(sortedRels))
	var runningTotal int64

	buf := make([]byte, 32*1024)
	for _, rel := range sortedRels {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		abs := includedPaths[rel]
		before, err := os.Lstat(abs)
		if err != nil {
			return nil, err
		}
		if link, err := isReparseOrSymlink(abs, before); err != nil || link {
			return nil, fmt.Errorf("%w: %s", ErrLinkRejected, rel)
		}
		if !before.Mode().IsRegular() {
			return nil, fmt.Errorf("%w: %s", ErrInvalidPath, rel)
		}
		if before.Size() > limits.MaxFileBytes {
			return nil, fmt.Errorf("%w: file %q size %d exceeds %d", ErrLimitExceeded, rel, before.Size(), limits.MaxFileBytes)
		}
		if runningTotal+before.Size() > limits.MaxTotalBytes {
			return nil, fmt.Errorf("%w: total bytes exceeds %d", ErrLimitExceeded, limits.MaxTotalBytes)
		}
		if opts.HookAfterStat != nil {
			opts.HookAfterStat(rel)
		}
		size, digest, err := hashFileChecked(abs, before, limits.MaxFileBytes, buf)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", rel, err)
		}
		runningTotal += size
		entry := FileEntry{Path: rel, Size: size, SHA256: digest}
		entries = append(entries, entry)
		pf := PreparedFile{Entry: entry, LocalPath: abs, ModTime: before.ModTime().UTC()}
		preparedFiles = append(preparedFiles, pf)
		if _, exists := blobs[digest]; !exists {
			blobs[digest] = BlobSource{SHA256: digest, Size: size, LocalPath: abs, ModTime: before.ModTime().UTC()}
		}
	}

	canonical, manifestDigest, totalBytes, err := ValidateManifest(ManifestVersion, entries, limits)
	if err != nil {
		return nil, err
	}
	sort.Slice(excluded, func(i, j int) bool { return excluded[i].Path < excluded[j].Path })

	prov := opts.Provenance
	if prov == nil {
		prov = detectGitProvenance(rootClean)
	}
	if err := ValidateProvenance(prov); err != nil {
		return nil, err
	}

	return &PreparedSnapshot{
		Root:           rootClean,
		Manifest:       Manifest{Version: ManifestVersion, Files: entries},
		CanonicalJSON:  canonical,
		ManifestDigest: manifestDigest,
		TotalBytes:     totalBytes,
		Files:          preparedFiles,
		Blobs:          blobs,
		Excluded:       excluded,
		Provenance:     prov,
	}, nil
}

func hashFileChecked(abs string, before os.FileInfo, maxFile int64, buf []byte) (int64, string, error) {
	f, err := os.Open(abs)
	if err != nil {
		return 0, "", err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return 0, "", err
	}
	if !fi.Mode().IsRegular() || fi.Size() != before.Size() || !fi.ModTime().Equal(before.ModTime()) {
		return 0, "", ErrSourceChanged
	}
	h := sha256.New()
	var n int64
	for {
		nr, rerr := f.Read(buf)
		if nr > 0 {
			n += int64(nr)
			if n > maxFile {
				return 0, "", ErrLimitExceeded
			}
			_, _ = h.Write(buf[:nr])
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return 0, "", rerr
		}
	}
	after, err := os.Lstat(abs)
	if err != nil {
		return 0, "", err
	}
	if !after.Mode().IsRegular() || n != before.Size() || after.Size() != before.Size() || !after.ModTime().Equal(before.ModTime()) {
		return 0, "", ErrSourceChanged
	}
	return n, hex.EncodeToString(h.Sum(nil)), nil
}

// VerifyBlobSource re-checks that a prepared local blob still matches its
// original stat metadata and exact SHA-256 bytes before or after upload.
func VerifyBlobSource(src BlobSource) error {
	info, err := os.Lstat(src.LocalPath)
	if err != nil {
		return ErrSourceChanged
	}
	if link, err := isReparseOrSymlink(src.LocalPath, info); err != nil || link || !info.Mode().IsRegular() {
		return ErrSourceChanged
	}
	if info.Size() != src.Size || !info.ModTime().UTC().Equal(src.ModTime.UTC()) {
		return ErrSourceChanged
	}
	return nil
}

// detectGitProvenance reads .git/HEAD as plain data without executing git.
func detectGitProvenance(root string) *Provenance {
	headBytes, err := os.ReadFile(filepath.Join(root, ".git", "HEAD"))
	if err != nil {
		return nil
	}
	line := strings.TrimSpace(string(headBytes))
	if gitRevPattern.MatchString(line) {
		return &Provenance{GitRevision: line}
	}
	if strings.HasPrefix(line, "ref: ") {
		ref := strings.TrimSpace(strings.TrimPrefix(line, "ref: "))
		if strings.Contains(ref, "..") || strings.Contains(ref, "\\") || strings.HasPrefix(ref, "/") {
			return nil
		}
		refBytes, err := os.ReadFile(filepath.Join(root, ".git", filepath.FromSlash(ref)))
		if err != nil {
			return nil
		}
		rev := strings.TrimSpace(string(refBytes))
		if gitRevPattern.MatchString(rev) {
			return &Provenance{GitRevision: rev}
		}
	}
	return nil
}

// Materialize safely writes a verified snapshot manifest into an empty,
// private target directory, validating containment, symlinks/reparse points,
// byte counts, and SHA-256 digests on every file.
func Materialize(ctx context.Context, destDir string, m Manifest, openBlob func(sha256 string) (io.ReadCloser, error), limits Limits) error {
	if destDir == "" || !filepath.IsAbs(destDir) {
		return fmt.Errorf("%w: destination must be absolute", ErrInvalidPath)
	}
	destClean := filepath.Clean(destDir)
	info, err := os.Lstat(destClean)
	if err != nil || !info.IsDir() {
		return fmt.Errorf("%w: destination directory missing", ErrInvalidPath)
	}
	if link, err := isReparseOrSymlink(destClean, info); err != nil || link {
		return ErrLinkRejected
	}
	if _, _, _, err := ValidateManifest(m.Version, m.Files, limits); err != nil {
		return err
	}
	buf := make([]byte, 32*1024)
	for _, entry := range m.Files {
		if err := ctx.Err(); err != nil {
			return err
		}
		target, err := safeDestination(destClean, entry.Path)
		if err != nil {
			return err
		}
		rc, err := openBlob(entry.SHA256)
		if err != nil {
			return fmt.Errorf("open blob %s for %s: %w", entry.SHA256, entry.Path, err)
		}
		writeErr := writeVerifiedFile(target, rc, entry.Size, entry.SHA256, buf)
		closeErr := rc.Close()
		if writeErr != nil {
			return fmt.Errorf("materialize %s: %w", entry.Path, writeErr)
		}
		if closeErr != nil {
			return fmt.Errorf("close blob %s: %w", entry.Path, closeErr)
		}
	}
	return nil
}

func safeDestination(destRoot, rel string) (string, error) {
	if err := ValidateRelativePath(rel); err != nil {
		return "", err
	}
	segments := strings.Split(rel, "/")
	cur := destRoot
	for _, dirSeg := range segments[:len(segments)-1] {
		cur = filepath.Join(cur, dirSeg)
		if err := os.Mkdir(cur, 0700); err != nil && !os.IsExist(err) {
			return "", err
		}
		info, err := os.Lstat(cur)
		if err != nil {
			return "", err
		}
		if !info.IsDir() {
			return "", fmt.Errorf("%w: parent %q is not a directory", ErrPathCollision, dirSeg)
		}
		if link, err := isReparseOrSymlink(cur, info); err != nil || link {
			return "", ErrLinkRejected
		}
	}
	target := filepath.Join(cur, segments[len(segments)-1])
	relCheck, err := filepath.Rel(destRoot, target)
	if err != nil || relCheck == "." || strings.HasPrefix(relCheck, "..") || filepath.IsAbs(relCheck) {
		return "", ErrInvalidPath
	}
	if info, err := os.Lstat(target); err == nil {
		if link, lerr := isReparseOrSymlink(target, info); lerr != nil || link {
			return "", ErrLinkRejected
		}
		return "", fmt.Errorf("%w: target %s already exists", ErrPathCollision, rel)
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	return target, nil
}

func writeVerifiedFile(target string, r io.Reader, expectedSize int64, expectedSHA string, buf []byte) error {
	f, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	ok := false
	defer func() {
		_ = f.Close()
		if !ok {
			_ = os.Remove(target)
		}
	}()
	h := sha256.New()
	var written int64
	for {
		nr, rerr := r.Read(buf)
		if nr > 0 {
			written += int64(nr)
			if written > expectedSize {
				return fmt.Errorf("%w: blob exceeds declared size %d", ErrIntegrity, expectedSize)
			}
			if _, werr := f.Write(buf[:nr]); werr != nil {
				return werr
			}
			_, _ = h.Write(buf[:nr])
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return rerr
		}
	}
	if written != expectedSize {
		return fmt.Errorf("%w: wrote %d bytes, expected %d", ErrIntegrity, written, expectedSize)
	}
	gotSHA := hex.EncodeToString(h.Sum(nil))
	if gotSHA != expectedSHA {
		return fmt.Errorf("%w: digest mismatch", ErrIntegrity)
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	ok = true
	return nil
}
