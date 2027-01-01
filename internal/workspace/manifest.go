package workspace

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"regexp"
	"sort"
	"strings"
	"unicode/utf8"

	"golang.org/x/text/unicode/norm"
)

const (
	ManifestVersion  = 1
	DefaultMaxFiles  = 2000
	MaxPathBytes     = 240
	MaxSegmentBytes  = 128
	MaxPathDepth     = 16
	DefaultMaxFile   = 256 << 20 // 256 MiB
	DefaultMaxTotal  = 1 << 30   // 1 GiB
	DefaultChunkSize = 256 << 10
)

var (
	ErrInvalidPath     = errors.New("invalid workspace path")
	ErrInvalidManifest = errors.New("invalid workspace manifest")
	ErrLimitExceeded   = errors.New("workspace snapshot limit exceeded")
	ErrSourceChanged   = errors.New("source file changed during snapshot capture")
	ErrPathCollision   = errors.New("ambiguous case or unicode path collision")
	ErrLinkRejected    = errors.New("symlinks and junctions are not permitted")
	ErrIntegrity       = errors.New("workspace content integrity mismatch")
)

var sha256HexPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)
var gitRevPattern = regexp.MustCompile(`^[0-9a-f]{40}$`)

var windowsReservedNames = map[string]bool{
	"CON": true, "PRN": true, "AUX": true, "NUL": true,
	"COM1": true, "COM2": true, "COM3": true, "COM4": true, "COM5": true,
	"COM6": true, "COM7": true, "COM8": true, "COM9": true,
	"LPT1": true, "LPT2": true, "LPT3": true, "LPT4": true, "LPT5": true,
	"LPT6": true, "LPT7": true, "LPT8": true, "LPT9": true,
}

type Limits struct {
	MaxFiles      int
	MaxFileBytes  int64
	MaxTotalBytes int64
}

func (l Limits) withDefaults() Limits {
	if l.MaxFiles <= 0 {
		l.MaxFiles = DefaultMaxFiles
	}
	if l.MaxFileBytes <= 0 {
		l.MaxFileBytes = DefaultMaxFile
	}
	if l.MaxTotalBytes <= 0 {
		l.MaxTotalBytes = DefaultMaxTotal
	}
	return l
}

type FileEntry struct {
	Path   string `json:"path"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

type Provenance struct {
	GitRevision string `json:"git_revision,omitempty"`
	Dirty       *bool  `json:"dirty,omitempty"`
}

func ValidateProvenance(p *Provenance) error {
	if p == nil {
		return nil
	}
	if p.GitRevision != "" && !gitRevPattern.MatchString(p.GitRevision) {
		return fmt.Errorf("%w: invalid git_revision", ErrInvalidManifest)
	}
	return nil
}

type Manifest struct {
	Version int         `json:"version"`
	Files   []FileEntry `json:"files"`
}

// ValidateRelativePath enforces cross-platform Windows and Linux path safety
// on canonical relative POSIX paths.
func ValidateRelativePath(p string) error {
	if p == "" || len(p) > MaxPathBytes || !utf8.ValidString(p) {
		return fmt.Errorf("%w: invalid length or utf-8", ErrInvalidPath)
	}
	if strings.HasPrefix(p, "/") || strings.HasSuffix(p, "/") || strings.Contains(p, "\\") {
		return fmt.Errorf("%w: path must be canonical relative POSIX", ErrInvalidPath)
	}
	// Reject Windows drive letters or alternate data streams anywhere.
	if strings.ContainsRune(p, ':') {
		return fmt.Errorf("%w: colon not permitted in path", ErrInvalidPath)
	}
	for i := 0; i < len(p); i++ {
		if p[i] < 0x20 || p[i] == 0x7f {
			return fmt.Errorf("%w: control character in path", ErrInvalidPath)
		}
	}
	// Reject characters forbidden on Windows filesystems.
	if strings.ContainsAny(p, `<>|"?*`) {
		return fmt.Errorf("%w: forbidden character in path", ErrInvalidPath)
	}
	segments := strings.Split(p, "/")
	if len(segments) > MaxPathDepth {
		return fmt.Errorf("%w: path depth exceeds limit", ErrInvalidPath)
	}
	for _, seg := range segments {
		if seg == "" || seg == "." || seg == ".." || len(seg) > MaxSegmentBytes {
			return fmt.Errorf("%w: invalid path segment %q", ErrInvalidPath, seg)
		}
		if strings.HasSuffix(seg, ".") || strings.HasSuffix(seg, " ") {
			return fmt.Errorf("%w: trailing dot or space in segment %q", ErrInvalidPath, seg)
		}
		base := seg
		if dot := strings.IndexByte(base, '.'); dot >= 0 {
			base = base[:dot]
		}
		if windowsReservedNames[strings.ToUpper(base)] {
			return fmt.Errorf("%w: reserved device name %q", ErrInvalidPath, seg)
		}
	}
	if path.Clean(p) != p {
		return fmt.Errorf("%w: path is not clean", ErrInvalidPath)
	}
	return nil
}

// ValidateManifest validates a canonical manifest whose files must already be
// sorted in strictly ascending UTF-8 byte order. It returns the canonical JSON
// bytes, lowercase hex SHA-256 digest, and total file byte count.
func ValidateManifest(version int, files []FileEntry, limits Limits) ([]byte, string, int64, error) {
	limits = limits.withDefaults()
	if version != ManifestVersion {
		return nil, "", 0, fmt.Errorf("%w: unsupported manifest version %d", ErrInvalidManifest, version)
	}
	if len(files) > limits.MaxFiles {
		return nil, "", 0, fmt.Errorf("%w: file count %d exceeds %d", ErrLimitExceeded, len(files), limits.MaxFiles)
	}
	seenNFC := make(map[string]string, len(files))
	seenFold := make(map[string]string, len(files))
	seenDirs := make(map[string]bool)
	seenFiles := make(map[string]bool, len(files))
	var total int64
	for i, f := range files {
		if err := ValidateRelativePath(f.Path); err != nil {
			return nil, "", 0, err
		}
		if i > 0 && files[i-1].Path >= f.Path {
			return nil, "", 0, fmt.Errorf("%w: files must be strictly sorted in ascending UTF-8 order", ErrInvalidManifest)
		}
		if f.Size < 0 || f.Size > limits.MaxFileBytes {
			return nil, "", 0, fmt.Errorf("%w: file %q size %d exceeds limit", ErrLimitExceeded, f.Path, f.Size)
		}
		if !sha256HexPattern.MatchString(f.SHA256) {
			return nil, "", 0, fmt.Errorf("%w: invalid sha256 for %q", ErrInvalidManifest, f.Path)
		}
		// Empty file must carry the exact SHA-256 of empty bytes.
		if f.Size == 0 && f.SHA256 != EmptySHA256 {
			return nil, "", 0, fmt.Errorf("%w: empty file %q has wrong digest", ErrInvalidManifest, f.Path)
		}
		nfc := norm.NFC.String(f.Path)
		if prev, ok := seenNFC[nfc]; ok {
			return nil, "", 0, fmt.Errorf("%w: unicode collision between %q and %q", ErrPathCollision, prev, f.Path)
		}
		seenNFC[nfc] = f.Path
		folded := strings.ToLower(nfc)
		if prev, ok := seenFold[folded]; ok {
			return nil, "", 0, fmt.Errorf("%w: case collision between %q and %q", ErrPathCollision, prev, f.Path)
		}
		seenFold[folded] = f.Path
		// Reject file/directory prefix conflicts (e.g., "a" and "a/b").
		seenFiles[folded] = true
		parts := strings.Split(folded, "/")
		for d := 1; d < len(parts); d++ {
			dir := strings.Join(parts[:d], "/")
			if seenFiles[dir] {
				return nil, "", 0, fmt.Errorf("%w: file/directory conflict at %q", ErrPathCollision, f.Path)
			}
			seenDirs[dir] = true
		}
		if seenDirs[folded] {
			return nil, "", 0, fmt.Errorf("%w: directory/file conflict at %q", ErrPathCollision, f.Path)
		}
		total += f.Size
		if total > limits.MaxTotalBytes {
			return nil, "", 0, fmt.Errorf("%w: total bytes %d exceeds %d", ErrLimitExceeded, total, limits.MaxTotalBytes)
		}
	}
	list := files
	if list == nil {
		list = []FileEntry{}
	}
	canonical, err := json.Marshal(Manifest{Version: version, Files: list})
	if err != nil {
		return nil, "", 0, err
	}
	sum := sha256.Sum256(canonical)
	return canonical, hex.EncodeToString(sum[:]), total, nil
}

// BuildCanonicalManifest sorts a copy of files and validates it.
func BuildCanonicalManifest(files []FileEntry, limits Limits) (Manifest, []byte, string, int64, error) {
	sorted := make([]FileEntry, len(files))
	copy(sorted, files)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Path < sorted[j].Path })
	canonical, digest, total, err := ValidateManifest(ManifestVersion, sorted, limits)
	if err != nil {
		return Manifest{}, nil, "", 0, err
	}
	return Manifest{Version: ManifestVersion, Files: sorted}, canonical, digest, total, nil
}

const EmptySHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
