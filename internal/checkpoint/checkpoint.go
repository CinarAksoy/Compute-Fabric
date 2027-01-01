package checkpoint

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strings"

	"github.com/CinarAksoy/Compute-Fabric/internal/demo"
	"github.com/CinarAksoy/Compute-Fabric/internal/localstate"
)

const (
	FormatVersion        uint32 = 1
	RuntimeVersion       uint32 = 1
	ExitCodeCheckpointed int    = 75

	MaxManifestBytes = 1 << 20   // 1 MiB
	MaxSegmentBytes  = 64 << 20  // 64 MiB
	MaxTotalBytes    = 256 << 20 // 256 MiB
	MaxSegments      = 1000
	MaxGenerations   = 20
)

var (
	segmentNamePattern  = regexp.MustCompile(`^seg-A[1-9][0-9]{0,17}-g[1-9][0-9]*-[1-9][0-9]*-[1-9][0-9]*\.dat$`)
	manifestNamePattern = regexp.MustCompile(`^gen-[1-9][0-9]*\.json$`)
	sha256Pattern       = regexp.MustCompile(`^[0-9a-f]{64}$`)
	jobIDPattern        = regexp.MustCompile(`^J[1-9][0-9]{0,17}$`)
	attemptIDPattern    = regexp.MustCompile(`^A[1-9][0-9]{0,17}$`)
	deviceIDPattern     = regexp.MustCompile(`^W[1-9][0-9]{0,17}$`)
)

// Segment describes an immutable, contiguous output record file.
type Segment struct {
	File    string `json:"file"`
	StartID uint64 `json:"start_id"`
	EndID   uint64 `json:"end_id"`
	Bytes   int64  `json:"bytes"`
	SHA256  string `json:"sha256"`
}

// Manifest is the authoritative local checkpoint or final-output descriptor.
type Manifest struct {
	FormatVersion    uint32    `json:"format_version"`
	RuntimeVersion   uint32    `json:"runtime_version"`
	JobID            string    `json:"job_id"`
	SourceAttemptID  string    `json:"source_attempt_id"`
	DeviceID         string    `json:"device_id"`
	Generation       uint32    `json:"generation"`
	TotalRecords     uint64    `json:"total_records"`
	ProcessedRecords uint64    `json:"processed_records"`
	InputDigest      string    `json:"input_digest"`
	Segments         []Segment `json:"segments"`
}

// Binding constrains manifest verification against expected job/Controller metadata.
type Binding struct {
	FormatVersion    uint32
	RuntimeVersion   uint32
	JobID            string
	SourceAttemptID  string // optional; checked when non-empty
	DeviceID         string
	TotalRecords     uint64
	InputDigest      string
	ManifestDigest   string // optional; checked when non-empty
	Generation       uint32 // optional; checked when > 0
	ProcessedRecords *uint64
	OpaqueSegments   bool // true for owner exec checkpoints (verifies SHA-256 & byte bounds without batch record format)
}

// Summary is the bounded JSON payload printed to stdout by cmd/batch.
type Summary struct {
	Status           string `json:"status"` // "CHECKPOINTED" or "COMPLETED"
	JobID            string `json:"job_id"`
	AttemptID        string `json:"attempt_id"`
	Generation       uint32 `json:"generation,omitempty"`
	ProcessedRecords uint64 `json:"processed_records"`
	TotalRecords     uint64 `json:"total_records"`
	ManifestFile     string `json:"manifest_file,omitempty"`
	ManifestDigest   string `json:"manifest_digest,omitempty"`
	OutputDigest     string `json:"output_digest,omitempty"`
	SegmentCount     int    `json:"segment_count"`
	TotalBytes       int64  `json:"total_bytes"`
}

// Layout holds isolated per-job and per-attempt filesystem paths.
type Layout struct {
	JobDir       string
	SegmentsDir  string
	ManifestsDir string
	OutputDir    string
	AttemptDir   string
	StageDir     string
	RequestFile  string
}

func samePath(a, b string) bool {
	if runtime.GOOS == "windows" {
		return strings.EqualFold(filepath.Clean(a), filepath.Clean(b))
	}
	return filepath.Clean(a) == filepath.Clean(b)
}

// ValidateRoot verifies that root is an existing absolute directory free of symlinks.
func ValidateRoot(root string) (string, error) {
	if !filepath.IsAbs(root) {
		return "", errors.New("checkpoint root must be absolute")
	}
	clean := filepath.Clean(root)
	info, err := os.Lstat(clean)
	if err != nil {
		return "", err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return "", errors.New("checkpoint root must be a real directory")
	}
	resolved, err := filepath.EvalSymlinks(clean)
	if err != nil || !samePath(clean, resolved) {
		return "", errors.New("checkpoint root must not traverse links")
	}
	return clean, nil
}

// SafePath resolves a single-component filename inside an already validated
// parent directory, rejecting traversal, separators, links, and non-regular files.
func SafePath(dir, name string, mustExist bool) (string, error) {
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, `/\:`+"\x00") || filepath.Base(name) != name {
		return "", errors.New("invalid checkpoint filename")
	}
	validDir, err := ValidateRoot(dir)
	if err != nil {
		return "", err
	}
	full := filepath.Join(validDir, name)
	if !samePath(filepath.Dir(full), validDir) {
		return "", errors.New("path escaped root")
	}
	info, err := os.Lstat(full)
	if err != nil {
		if !mustExist && os.IsNotExist(err) {
			return full, nil
		}
		return "", err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return "", errors.New("checkpoint entry must be a regular file")
	}
	resolved, err := filepath.EvalSymlinks(full)
	if err != nil || !samePath(full, resolved) {
		return "", errors.New("checkpoint entry must not traverse links")
	}
	return full, nil
}

// PrepareLayout creates and validates the isolated per-job and per-attempt directories.
func PrepareLayout(workspace, jobID, attemptID string) (Layout, error) {
	if !jobIDPattern.MatchString(jobID) || !attemptIDPattern.MatchString(attemptID) {
		return Layout{}, errors.New("invalid job or attempt identifier")
	}
	ws, err := ValidateRoot(workspace)
	if err != nil {
		return Layout{}, err
	}
	jobsDir := filepath.Join(ws, "jobs")
	jobDir := filepath.Join(jobsDir, jobID)
	segmentsDir := filepath.Join(jobDir, "segments")
	manifestsDir := filepath.Join(jobDir, "manifests")
	outputDir := filepath.Join(jobDir, "output")
	attemptsDir := filepath.Join(jobDir, "attempts")
	attemptDir := filepath.Join(attemptsDir, attemptID)
	stageDir := filepath.Join(attemptDir, "staging")
	for _, d := range []string{jobsDir, jobDir, segmentsDir, manifestsDir, outputDir, attemptsDir, attemptDir, stageDir} {
		if err := os.MkdirAll(d, 0700); err != nil {
			return Layout{}, err
		}
		if _, err := ValidateRoot(d); err != nil {
			return Layout{}, err
		}
	}
	return Layout{
		JobDir:       jobDir,
		SegmentsDir:  segmentsDir,
		ManifestsDir: manifestsDir,
		OutputDir:    outputDir,
		AttemptDir:   attemptDir,
		StageDir:     stageDir,
		RequestFile:  filepath.Join(attemptDir, "checkpoint.request"),
	}, nil
}

// JobDir returns the per-job isolated root under workspace.
func JobDir(workspace, jobID string) (string, error) {
	if !jobIDPattern.MatchString(jobID) {
		return "", errors.New("invalid job identifier")
	}
	ws, err := ValidateRoot(workspace)
	if err != nil {
		return "", err
	}
	return ValidateRoot(filepath.Join(ws, "jobs", jobID))
}

// ManifestFilename returns the canonical filename for a generation manifest.
func ManifestFilename(generation uint32) string {
	return fmt.Sprintf("gen-%d.json", generation)
}

// SegmentFilename returns the canonical filename for an immutable segment.
func SegmentFilename(attemptID string, generation uint32, startID, endID uint64) string {
	return fmt.Sprintf("seg-%s-g%d-%d-%d.dat", attemptID, generation, startID, endID)
}

// RequestCheckpoint signals an active attempt to save and exit by atomically
// writing its attempt-specific request file.
func RequestCheckpoint(requestFile, reason string) error {
	dir, err := ValidateRoot(filepath.Dir(requestFile))
	if err != nil {
		return err
	}
	target, err := SafePath(dir, filepath.Base(requestFile), false)
	if err != nil {
		return err
	}
	return localstate.Write(target, []byte(reason))
}

// Requested reports whether a cooperative checkpoint signal file exists.
func Requested(requestFile string) bool {
	if requestFile == "" {
		return false
	}
	info, err := os.Lstat(requestFile)
	return err == nil && info.Mode().IsRegular()
}

// PublishManifest validates, encodes, flushes, and atomically replaces a
// batch manifest file, returning the canonical JSON bytes and SHA-256 hex digest.
func PublishManifest(dir, name string, m Manifest) ([]byte, string, error) {
	return publishManifest(dir, name, m, false)
}

// PublishOpaqueManifest validates and publishes an owner-exec checkpoint manifest
// whose segments carry arbitrary SHA-256-verified state bytes.
func PublishOpaqueManifest(dir, name string, m Manifest) ([]byte, string, error) {
	return publishManifest(dir, name, m, true)
}

func publishManifest(dir, name string, m Manifest, opaque bool) ([]byte, string, error) {
	if m.Segments == nil {
		m.Segments = []Segment{}
	}
	if err := validateManifestFieldsMode(m, opaque); err != nil {
		return nil, "", err
	}
	raw, err := json.Marshal(m)
	if err != nil {
		return nil, "", err
	}
	if len(raw) > MaxManifestBytes {
		return nil, "", errors.New("manifest exceeds maximum size")
	}
	target, err := SafePath(dir, name, false)
	if err != nil {
		return nil, "", err
	}
	if err := localstate.Write(target, raw); err != nil {
		return nil, "", err
	}
	sum := sha256.Sum256(raw)
	return raw, hex.EncodeToString(sum[:]), nil
}

func validateManifestFields(m Manifest) error {
	return validateManifestFieldsMode(m, false)
}

func validateManifestFieldsMode(m Manifest, opaque bool) error {
	if m.FormatVersion != FormatVersion || m.RuntimeVersion != RuntimeVersion {
		return errors.New("unsupported checkpoint format or runtime version")
	}
	if !jobIDPattern.MatchString(m.JobID) || !attemptIDPattern.MatchString(m.SourceAttemptID) || !deviceIDPattern.MatchString(m.DeviceID) {
		return errors.New("invalid manifest identity fields")
	}
	if m.Generation < 1 || m.Generation > MaxGenerations+1 {
		return errors.New("invalid manifest generation")
	}
	if m.TotalRecords < 1 || m.TotalRecords > demo.MaxBatchRecords || m.ProcessedRecords > m.TotalRecords {
		return errors.New("invalid manifest record bounds")
	}
	if !sha256Pattern.MatchString(m.InputDigest) || (!opaque && m.InputDigest != demo.BatchInputDigest(m.TotalRecords)) {
		return errors.New("manifest input digest mismatch")
	}
	if len(m.Segments) > MaxSegments {
		return errors.New("manifest exceeds segment limit")
	}
	if m.ProcessedRecords == 0 {
		if len(m.Segments) != 0 {
			return errors.New("zero progress manifest must have no segments")
		}
		return nil
	}
	if len(m.Segments) == 0 {
		return errors.New("non-zero progress manifest missing segments")
	}
	var expectedStart uint64 = 1
	var totalBytes int64
	seen := map[string]bool{}
	for _, seg := range m.Segments {
		if !segmentNamePattern.MatchString(seg.File) || seen[seg.File] {
			return errors.New("invalid or duplicate segment filename")
		}
		seen[seg.File] = true
		if seg.StartID != expectedStart || seg.EndID < seg.StartID || seg.EndID > m.TotalRecords {
			return errors.New("non-contiguous or out-of-bounds segment range")
		}
		if seg.Bytes <= 0 || seg.Bytes > MaxSegmentBytes {
			return errors.New("invalid segment byte count")
		}
		totalBytes += seg.Bytes
		if totalBytes > MaxTotalBytes {
			return errors.New("cumulative segment bytes exceed limit")
		}
		if !sha256Pattern.MatchString(seg.SHA256) {
			return errors.New("invalid segment checksum format")
		}
		expectedStart = seg.EndID + 1
	}
	if expectedStart-1 != m.ProcessedRecords {
		return errors.New("segment coverage does not match processed records")
	}
	return nil
}

// VerifyManifest strictly validates a manifest file and every referenced
// segment's bytes, SHA-256 digest, contiguous record IDs, and deterministic values.
func VerifyManifest(jobDir, manifestRelDir, manifestName string, bind Binding) (Manifest, string, int64, error) {
	validJobDir, err := ValidateRoot(jobDir)
	if err != nil {
		return Manifest{}, "", 0, err
	}
	if manifestRelDir != "manifests" && manifestRelDir != "output" {
		return Manifest{}, "", 0, errors.New("invalid manifest directory")
	}
	if manifestRelDir == "manifests" && !manifestNamePattern.MatchString(manifestName) {
		return Manifest{}, "", 0, errors.New("unexpected manifest filename")
	}
	if manifestRelDir == "output" && manifestName != "final-manifest.json" {
		return Manifest{}, "", 0, errors.New("unexpected output manifest filename")
	}
	manifestDir, err := ValidateRoot(filepath.Join(validJobDir, manifestRelDir))
	if err != nil {
		return Manifest{}, "", 0, err
	}
	manifestPath, err := SafePath(manifestDir, manifestName, true)
	if err != nil {
		return Manifest{}, "", 0, err
	}
	info, err := os.Lstat(manifestPath)
	if err != nil {
		return Manifest{}, "", 0, err
	}
	if info.Size() <= 0 || info.Size() > MaxManifestBytes {
		return Manifest{}, "", 0, errors.New("manifest size out of bounds")
	}
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		return Manifest{}, "", 0, err
	}
	sum := sha256.Sum256(raw)
	digest := hex.EncodeToString(sum[:])
	if bind.ManifestDigest != "" && digest != bind.ManifestDigest {
		return Manifest{}, "", 0, errors.New("manifest digest mismatch")
	}
	var m Manifest
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&m); err != nil {
		return Manifest{}, "", 0, fmt.Errorf("malformed manifest JSON: %w", err)
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return Manifest{}, "", 0, errors.New("trailing data in manifest")
	}
	if err := validateManifestFieldsMode(m, bind.OpaqueSegments); err != nil {
		return Manifest{}, "", 0, err
	}
	if bind.FormatVersion != 0 && m.FormatVersion != bind.FormatVersion {
		return Manifest{}, "", 0, errors.New("manifest format version mismatch")
	}
	if bind.RuntimeVersion != 0 && m.RuntimeVersion != bind.RuntimeVersion {
		return Manifest{}, "", 0, errors.New("manifest runtime version mismatch")
	}
	if bind.JobID != "" && m.JobID != bind.JobID {
		return Manifest{}, "", 0, errors.New("manifest job ID mismatch")
	}
	if bind.SourceAttemptID != "" && m.SourceAttemptID != bind.SourceAttemptID {
		return Manifest{}, "", 0, errors.New("manifest source attempt mismatch")
	}
	if bind.DeviceID != "" && m.DeviceID != bind.DeviceID {
		return Manifest{}, "", 0, errors.New("manifest device ID mismatch")
	}
	if bind.TotalRecords != 0 && m.TotalRecords != bind.TotalRecords {
		return Manifest{}, "", 0, errors.New("manifest total records mismatch")
	}
	if bind.InputDigest != "" && m.InputDigest != bind.InputDigest {
		return Manifest{}, "", 0, errors.New("manifest input digest mismatch")
	}
	if bind.Generation != 0 && m.Generation != bind.Generation {
		return Manifest{}, "", 0, errors.New("manifest generation mismatch")
	}
	if bind.ProcessedRecords != nil && m.ProcessedRecords != *bind.ProcessedRecords {
		return Manifest{}, "", 0, errors.New("manifest processed records mismatch")
	}

	segmentsDir, err := ValidateRoot(filepath.Join(validJobDir, "segments"))
	if err != nil {
		return Manifest{}, "", 0, err
	}
	var totalBytes int64
	for _, seg := range m.Segments {
		segPath, err := SafePath(segmentsDir, seg.File, true)
		if err != nil {
			return Manifest{}, "", 0, fmt.Errorf("segment %s invalid: %w", seg.File, err)
		}
		if bind.OpaqueSegments {
			if err := verifyOpaqueSegmentFile(segPath, seg); err != nil {
				return Manifest{}, "", 0, fmt.Errorf("segment %s corrupt: %w", seg.File, err)
			}
		} else if err := verifySegmentFile(segPath, seg); err != nil {
			return Manifest{}, "", 0, fmt.Errorf("segment %s corrupt: %w", seg.File, err)
		}
		totalBytes += seg.Bytes
	}
	return m, digest, totalBytes, nil
}

func verifyOpaqueSegmentFile(path string, seg Segment) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return errors.New("segment must be a regular file")
	}
	if info.Size() != seg.Bytes {
		return errors.New("segment byte length mismatch")
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return err
	}
	if n != seg.Bytes {
		return errors.New("segment read size mismatch")
	}
	if hex.EncodeToString(h.Sum(nil)) != seg.SHA256 {
		return errors.New("segment SHA-256 digest mismatch")
	}
	return nil
}

type opaqueStateBundle struct {
	Version          uint32            `json:"version"`
	ProcessedRecords uint64            `json:"processed_records"`
	TotalRecords     uint64            `json:"total_records"`
	Files            []opaqueStateFile `json:"files"`
}

type opaqueStateFile struct {
	Name string `json:"name"`
	Data []byte `json:"data"`
}

type opaqueProgressMeta struct {
	ProcessedRecords uint64 `json:"processed_records"`
	TotalRecords     uint64 `json:"total_records"`
}

// PackStateDir packages regular files written into stateDir by an owner exec
// workload into an immutable SHA-256-verified segment and generation manifest.
func PackStateDir(jobDir, stateDir, jobID, attemptID, deviceID, inputDigest, prevManifest string) (Summary, error) {
	validJobDir, err := ValidateRoot(jobDir)
	if err != nil {
		return Summary{}, err
	}
	validStateDir, err := ValidateRoot(stateDir)
	if err != nil {
		return Summary{}, err
	}
	var prevGen uint32
	var prevProcessed uint64
	var totalRecords uint64 = 1000
	var prevSegments []Segment
	if prevManifest != "" {
		pm, _, _, verr := VerifyManifest(validJobDir, "manifests", prevManifest, Binding{
			FormatVersion:  FormatVersion,
			RuntimeVersion: RuntimeVersion,
			JobID:          jobID,
			InputDigest:    inputDigest,
			OpaqueSegments: true,
		})
		if verr != nil {
			return Summary{}, verr
		}
		prevGen = pm.Generation
		prevProcessed = pm.ProcessedRecords
		totalRecords = pm.TotalRecords
		prevSegments = append(prevSegments, pm.Segments...)
	}
	nextGen := prevGen + 1
	if nextGen > MaxGenerations {
		return Summary{}, errors.New("maximum checkpoint generations exceeded")
	}

	entries, err := os.ReadDir(validStateDir)
	if err != nil {
		return Summary{}, err
	}
	var files []opaqueStateFile
	var customProgress *opaqueProgressMeta
	var rawBytes int64
	for _, ent := range entries {
		name := ent.Name()
		full, serr := SafePath(validStateDir, name, true)
		if serr != nil {
			return Summary{}, fmt.Errorf("invalid checkpoint state file %q: %w", name, serr)
		}
		data, rerr := os.ReadFile(full)
		if rerr != nil {
			return Summary{}, rerr
		}
		if name == "_fabric_progress.json" {
			var pm opaqueProgressMeta
			if json.Unmarshal(data, &pm) == nil && pm.TotalRecords >= 1 && pm.TotalRecords <= demo.MaxBatchRecords && pm.ProcessedRecords <= pm.TotalRecords {
				if prevManifest == "" {
					totalRecords = pm.TotalRecords
				}
				if pm.TotalRecords == totalRecords && pm.ProcessedRecords > prevProcessed {
					customProgress = &pm
				}
			}
			continue
		}
		rawBytes += int64(len(data))
		if rawBytes > MaxSegmentBytes/2 {
			return Summary{}, errors.New("checkpoint state directory exceeds segment size limit")
		}
		files = append(files, opaqueStateFile{Name: name, Data: data})
	}
	if len(files) == 0 {
		return Summary{}, errors.New("checkpoint state directory is empty")
	}
	sort.Slice(files, func(i, j int) bool { return files[i].Name < files[j].Name })

	processed := prevProcessed + 1
	if customProgress != nil {
		processed = customProgress.ProcessedRecords
	}
	if processed > totalRecords {
		processed = totalRecords
	}
	if processed <= prevProcessed {
		return Summary{}, errors.New("checkpoint progress did not advance")
	}

	bundleBytes, err := json.Marshal(opaqueStateBundle{
		Version:          1,
		ProcessedRecords: processed,
		TotalRecords:     totalRecords,
		Files:            files,
	})
	if err != nil {
		return Summary{}, err
	}
	if len(bundleBytes) == 0 || len(bundleBytes) > MaxSegmentBytes {
		return Summary{}, errors.New("checkpoint state bundle out of bounds")
	}
	segSum := sha256.Sum256(bundleBytes)
	segSHA := hex.EncodeToString(segSum[:])
	startID := prevProcessed + 1
	endID := processed
	segName := SegmentFilename(attemptID, nextGen, startID, endID)
	segmentsDir, err := ValidateRoot(filepath.Join(validJobDir, "segments"))
	if err != nil {
		return Summary{}, err
	}
	segTarget, err := SafePath(segmentsDir, segName, false)
	if err != nil {
		return Summary{}, err
	}
	if err := localstate.Write(segTarget, bundleBytes); err != nil {
		return Summary{}, err
	}
	allSegs := append(prevSegments, Segment{
		File:    segName,
		StartID: startID,
		EndID:   endID,
		Bytes:   int64(len(bundleBytes)),
		SHA256:  segSHA,
	})
	var totalBytes int64
	for _, s := range allSegs {
		totalBytes += s.Bytes
	}
	manifestsDir, err := ValidateRoot(filepath.Join(validJobDir, "manifests"))
	if err != nil {
		return Summary{}, err
	}
	manifestName := ManifestFilename(nextGen)
	m := Manifest{
		FormatVersion:    FormatVersion,
		RuntimeVersion:   RuntimeVersion,
		JobID:            jobID,
		SourceAttemptID:  attemptID,
		DeviceID:         deviceID,
		Generation:       nextGen,
		TotalRecords:     totalRecords,
		ProcessedRecords: processed,
		InputDigest:      inputDigest,
		Segments:         allSegs,
	}
	_, manifestDigest, err := PublishOpaqueManifest(manifestsDir, manifestName, m)
	if err != nil {
		_ = os.Remove(segTarget)
		return Summary{}, err
	}
	return Summary{
		Status:           "CHECKPOINTED",
		JobID:            jobID,
		AttemptID:        attemptID,
		Generation:       nextGen,
		ProcessedRecords: processed,
		TotalRecords:     totalRecords,
		ManifestFile:     manifestName,
		ManifestDigest:   manifestDigest,
		SegmentCount:     len(allSegs),
		TotalBytes:       totalBytes,
	}, nil
}

// RestoreStateDir verifies manifestName and unpacks the latest state segment
// files into stateDir so a resumed owner exec job sees its saved files immediately.
func RestoreStateDir(jobDir, manifestName, stateDir string, bind Binding) error {
	bind.OpaqueSegments = true
	m, _, _, err := VerifyManifest(jobDir, "manifests", manifestName, bind)
	if err != nil {
		return err
	}
	if len(m.Segments) == 0 {
		return nil
	}
	validStateDir, err := ValidateRoot(stateDir)
	if err != nil {
		return err
	}
	segmentsDir, err := ValidateRoot(filepath.Join(jobDir, "segments"))
	if err != nil {
		return err
	}
	latest := m.Segments[len(m.Segments)-1]
	segPath, err := SafePath(segmentsDir, latest.File, true)
	if err != nil {
		return err
	}
	raw, err := os.ReadFile(segPath)
	if err != nil {
		return err
	}
	var bundle opaqueStateBundle
	if err := json.Unmarshal(raw, &bundle); err != nil || bundle.Version != 1 {
		return errors.New("invalid opaque checkpoint state bundle")
	}
	for _, f := range bundle.Files {
		target, serr := SafePath(validStateDir, f.Name, false)
		if serr != nil {
			return serr
		}
		if err := localstate.Write(target, f.Data); err != nil {
			return err
		}
	}
	progJSON, _ := json.Marshal(opaqueProgressMeta{
		ProcessedRecords: m.ProcessedRecords,
		TotalRecords:     m.TotalRecords,
	})
	if progTarget, perr := SafePath(validStateDir, "_fabric_progress.json", false); perr == nil {
		_ = localstate.Write(progTarget, progJSON)
	}
	return nil
}

func verifySegmentFile(path string, seg Segment) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if info.Size() != seg.Bytes {
		return errors.New("segment byte length mismatch")
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	hasher := sha256.New()
	reader := bufio.NewReaderSize(io.TeeReader(f, hasher), 64*1024)
	for id := seg.StartID; id <= seg.EndID; id++ {
		line, err := reader.ReadString('\n')
		if err != nil {
			return errors.New("unexpected EOF or read error in segment")
		}
		if line != demo.BatchRecordLine(id) {
			return fmt.Errorf("record %d mismatch", id)
		}
	}
	// Ensure no trailing bytes exist beyond EndID.
	if _, err := reader.ReadByte(); err != io.EOF {
		return errors.New("unexpected trailing records in segment")
	}
	if hex.EncodeToString(hasher.Sum(nil)) != seg.SHA256 {
		return errors.New("segment SHA-256 digest mismatch")
	}
	return nil
}

// VerifyFinalOutput reads all committed segments referenced by output/final-manifest.json,
// verifies every input ID 1..totalRecords appears exactly once with its expected value,
// and returns the canonical output SHA-256 digest.
func VerifyFinalOutput(jobDir string, bind Binding) (Manifest, string, error) {
	m, _, _, err := VerifyManifest(jobDir, "output", "final-manifest.json", bind)
	if err != nil {
		return Manifest{}, "", err
	}
	if m.ProcessedRecords != m.TotalRecords {
		return Manifest{}, "", errors.New("final output is incomplete")
	}
	segmentsDir, err := ValidateRoot(filepath.Join(jobDir, "segments"))
	if err != nil {
		return Manifest{}, "", err
	}
	h := sha256.New()
	for _, seg := range m.Segments {
		segPath, err := SafePath(segmentsDir, seg.File, true)
		if err != nil {
			return Manifest{}, "", err
		}
		f, err := os.Open(segPath)
		if err != nil {
			return Manifest{}, "", err
		}
		_, copyErr := io.Copy(h, f)
		closeErr := f.Close()
		if copyErr != nil {
			return Manifest{}, "", copyErr
		}
		if closeErr != nil {
			return Manifest{}, "", closeErr
		}
	}
	digest := hex.EncodeToString(h.Sum(nil))
	if digest != demo.BatchReferenceDigest(m.TotalRecords) {
		return Manifest{}, "", errors.New("final output digest disagrees with reference")
	}
	return m, digest, nil
}

// PruneUnreferenced removes superseded manifests and any segment files not
// referenced by keepManifests (filenames under manifests/) or output/final-manifest.json.
func PruneUnreferenced(jobDir string, keepManifestNames []string) error {
	validJobDir, err := ValidateRoot(jobDir)
	if err != nil {
		return err
	}
	keepManifests := map[string]bool{}
	for _, name := range keepManifestNames {
		keepManifests[name] = true
	}
	referencedSegments := map[string]bool{}
	collectFrom := func(relDir, name string) {
		dir, err := ValidateRoot(filepath.Join(validJobDir, relDir))
		if err != nil {
			return
		}
		p, err := SafePath(dir, name, true)
		if err != nil {
			return
		}
		raw, err := os.ReadFile(p)
		if err != nil {
			return
		}
		var m Manifest
		if json.Unmarshal(raw, &m) == nil {
			for _, seg := range m.Segments {
				referencedSegments[seg.File] = true
			}
		}
	}
	for name := range keepManifests {
		collectFrom("manifests", name)
	}
	collectFrom("output", "final-manifest.json")

	if manifestsDir, err := ValidateRoot(filepath.Join(validJobDir, "manifests")); err == nil {
		if entries, err := os.ReadDir(manifestsDir); err == nil {
			for _, e := range entries {
				if e.IsDir() {
					continue
				}
				if !keepManifests[e.Name()] {
					_ = os.Remove(filepath.Join(manifestsDir, e.Name()))
				}
			}
		}
	}
	if segmentsDir, err := ValidateRoot(filepath.Join(validJobDir, "segments")); err == nil {
		if entries, err := os.ReadDir(segmentsDir); err == nil {
			for _, e := range entries {
				if e.IsDir() {
					continue
				}
				if !referencedSegments[e.Name()] {
					_ = os.Remove(filepath.Join(segmentsDir, e.Name()))
				}
			}
		}
	}
	return nil
}

// RemoveAttemptDir cleans up an attempt-specific staging/control directory.
func RemoveAttemptDir(jobDir, attemptID string) {
	if !attemptIDPattern.MatchString(attemptID) {
		return
	}
	if validJobDir, err := ValidateRoot(jobDir); err == nil {
		_ = os.RemoveAll(filepath.Join(validJobDir, "attempts", attemptID))
	}
}
