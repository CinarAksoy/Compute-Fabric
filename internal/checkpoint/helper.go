package checkpoint

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/CinarAksoy/Compute-Fabric/internal/demo"
	"github.com/CinarAksoy/Compute-Fabric/internal/localstate"
)

// Helper provides cooperative checkpointing for a batch worker program.
// It keeps committed segments immutable, stages new records in an
// attempt-specific directory, and publishes manifests atomically last.
type Helper struct {
	JobDir         string
	AttemptID      string
	JobID          string
	DeviceID       string
	TotalRecords   uint64
	RequestFile    string
	StageDir       string
	NextGeneration uint32
	PrevSegments   []Segment
	StartRecord    uint64

	// OnRecord is an optional deterministic hook called after processing each
	// record (used by unit/milestone tests to inject exact record barriers).
	OnRecord func(recordID uint64)
}

// Open initializes a cooperative checkpoint helper, optionally verifying and
// restoring from a committed generation manifest produced by the same device.
func Open(jobDir, jobID, attemptID, deviceID string, totalRecords uint64, requestFile, stageDir string, resumeManifestName, resumeDigest string, resumeGen uint32) (*Helper, error) {
	return OpenWithSourceDevice(jobDir, jobID, attemptID, deviceID, deviceID, totalRecords, requestFile, stageDir, resumeManifestName, resumeDigest, resumeGen)
}

// OpenWithSourceDevice initializes a cooperative checkpoint helper, optionally
// verifying and restoring from a committed generation manifest produced by
// sourceDeviceID while stamping newly written manifests with deviceID.
func OpenWithSourceDevice(jobDir, jobID, attemptID, deviceID, sourceDeviceID string, totalRecords uint64, requestFile, stageDir, resumeManifestName, resumeDigest string, resumeGen uint32) (*Helper, error) {
	validJobDir, err := ValidateRoot(jobDir)
	if err != nil {
		return nil, err
	}
	validStageDir, err := ValidateRoot(stageDir)
	if err != nil {
		return nil, err
	}
	if sourceDeviceID == "" {
		sourceDeviceID = deviceID
	}
	if !jobIDPattern.MatchString(jobID) || !attemptIDPattern.MatchString(attemptID) || !deviceIDPattern.MatchString(deviceID) || !deviceIDPattern.MatchString(sourceDeviceID) {
		return nil, errors.New("invalid job, attempt, or device ID")
	}
	if totalRecords < 1 || totalRecords > demo.MaxBatchRecords {
		return nil, errors.New("total records out of bounds")
	}
	h := &Helper{
		JobDir:         validJobDir,
		JobID:          jobID,
		AttemptID:      attemptID,
		DeviceID:       deviceID,
		TotalRecords:   totalRecords,
		RequestFile:    requestFile,
		StageDir:       validStageDir,
		NextGeneration: 1,
		StartRecord:    1,
	}
	if resumeManifestName != "" {
		bind := Binding{
			FormatVersion:  FormatVersion,
			RuntimeVersion: RuntimeVersion,
			JobID:          jobID,
			DeviceID:       sourceDeviceID,
			TotalRecords:   totalRecords,
			InputDigest:    demo.BatchInputDigest(totalRecords),
			ManifestDigest: resumeDigest,
			Generation:     resumeGen,
		}
		m, _, _, err := VerifyManifest(validJobDir, "manifests", resumeManifestName, bind)
		if err != nil {
			return nil, fmt.Errorf("restore verification failed: %w", err)
		}
		h.PrevSegments = append([]Segment(nil), m.Segments...)
		h.NextGeneration = m.Generation + 1
		h.StartRecord = m.ProcessedRecords + 1
	}
	return h, nil
}

// Run executes records from StartRecord..TotalRecords, cooperatively saving
// and returning Summary{Status: "CHECKPOINTED"} if RequestFile appears at a
// record boundary, or Summary{Status: "COMPLETED"} after finishing all records.
func (h *Helper) Run() (Summary, error) {
	segmentsDir, err := ValidateRoot(filepath.Join(h.JobDir, "segments"))
	if err != nil {
		return Summary{}, err
	}
	manifestsDir, err := ValidateRoot(filepath.Join(h.JobDir, "manifests"))
	if err != nil {
		return Summary{}, err
	}
	outputDir, err := ValidateRoot(filepath.Join(h.JobDir, "output"))
	if err != nil {
		return Summary{}, err
	}

	var prevBytes int64
	for _, s := range h.PrevSegments {
		prevBytes += s.Bytes
	}

	// Stage new records into an attempt-specific temp file so committed segments
	// are never touched until atomic publication.
	stageFile, err := os.CreateTemp(h.StageDir, ".seg-*")
	if err != nil {
		return Summary{}, err
	}
	stagePath := stageFile.Name()
	cleanupStage := true
	defer func() {
		if stageFile != nil {
			_ = stageFile.Close()
		}
		if cleanupStage {
			_ = os.Remove(stagePath)
		}
	}()

	writer := bufio.NewWriterSize(stageFile, 64*1024)
	hasher := sha256.New()
	var writtenBytes int64
	lastProcessed := h.StartRecord - 1
	newStart := h.StartRecord
	interrupted := false

	for id := h.StartRecord; id <= h.TotalRecords; id++ {
		if Requested(h.RequestFile) {
			interrupted = true
			break
		}
		line := demo.BatchRecordLine(id)
		n, err := writer.WriteString(line)
		if err != nil {
			return Summary{}, err
		}
		_, _ = hasher.Write([]byte(line))
		writtenBytes += int64(n)
		if writtenBytes > MaxSegmentBytes || prevBytes+writtenBytes > MaxTotalBytes {
			return Summary{}, errors.New("checkpoint output size limit exceeded")
		}
		lastProcessed = id
		if h.OnRecord != nil {
			h.OnRecord(id)
		}
		if id < h.TotalRecords && Requested(h.RequestFile) {
			interrupted = true
			break
		}
	}

	if err := writer.Flush(); err != nil {
		return Summary{}, err
	}
	if err := stageFile.Sync(); err != nil {
		return Summary{}, err
	}
	if err := stageFile.Close(); err != nil {
		return Summary{}, err
	}
	stageFile = nil

	segments := append([]Segment(nil), h.PrevSegments...)
	totalBytes := prevBytes
	if lastProcessed >= newStart {
		segName := SegmentFilename(h.AttemptID, h.NextGeneration, newStart, lastProcessed)
		segTarget, err := SafePath(segmentsDir, segName, false)
		if err != nil {
			return Summary{}, err
		}
		if err := publishSegment(stagePath, segTarget); err != nil {
			return Summary{}, err
		}
		cleanupStage = false
		segments = append(segments, Segment{
			File:    segName,
			StartID: newStart,
			EndID:   lastProcessed,
			Bytes:   writtenBytes,
			SHA256:  hex.EncodeToString(hasher.Sum(nil)),
		})
		totalBytes += writtenBytes
	}

	manifest := Manifest{
		FormatVersion:    FormatVersion,
		RuntimeVersion:   RuntimeVersion,
		JobID:            h.JobID,
		SourceAttemptID:  h.AttemptID,
		DeviceID:         h.DeviceID,
		Generation:       h.NextGeneration,
		TotalRecords:     h.TotalRecords,
		ProcessedRecords: lastProcessed,
		InputDigest:      demo.BatchInputDigest(h.TotalRecords),
		Segments:         segments,
	}

	if interrupted {
		manifestName := ManifestFilename(h.NextGeneration)
		_, digest, err := PublishManifest(manifestsDir, manifestName, manifest)
		if err != nil {
			return Summary{}, err
		}
		return Summary{
			Status:           "CHECKPOINTED",
			JobID:            h.JobID,
			AttemptID:        h.AttemptID,
			Generation:       h.NextGeneration,
			ProcessedRecords: lastProcessed,
			TotalRecords:     h.TotalRecords,
			ManifestFile:     manifestName,
			ManifestDigest:   digest,
			SegmentCount:     len(segments),
			TotalBytes:       totalBytes,
		}, nil
	}

	_, digest, err := PublishManifest(outputDir, "final-manifest.json", manifest)
	if err != nil {
		return Summary{}, err
	}
	_, outputDigest, err := VerifyFinalOutput(h.JobDir, Binding{
		FormatVersion:  FormatVersion,
		RuntimeVersion: RuntimeVersion,
		JobID:          h.JobID,
		DeviceID:       h.DeviceID,
		TotalRecords:   h.TotalRecords,
		InputDigest:    demo.BatchInputDigest(h.TotalRecords),
		ManifestDigest: digest,
	})
	if err != nil {
		return Summary{}, err
	}
	return Summary{
		Status:           "COMPLETED",
		JobID:            h.JobID,
		AttemptID:        h.AttemptID,
		ProcessedRecords: lastProcessed,
		TotalRecords:     h.TotalRecords,
		OutputDigest:     outputDigest,
		SegmentCount:     len(segments),
		TotalBytes:       totalBytes,
	}, nil
}

func publishSegment(stagePath, targetPath string) error {
	// Ensure immutable segments are never overwritten.
	if _, err := os.Lstat(targetPath); err == nil {
		return errors.New("segment file already exists")
	} else if !os.IsNotExist(err) {
		return err
	}
	if err := os.Rename(stagePath, targetPath); err == nil {
		return nil
	}
	// Cross-volume fallback using atomic write-through publication.
	raw, err := os.ReadFile(stagePath)
	if err != nil {
		return err
	}
	if err := localstate.Write(targetPath, raw); err != nil {
		return err
	}
	_ = os.Remove(stagePath)
	return nil
}
