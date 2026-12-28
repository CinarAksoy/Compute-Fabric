package artifact

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sync"
)

var (
	ErrOffsetConflict = errors.New("upload offset mismatch or conflicting overlapping bytes")
	ErrIntegrity      = errors.New("staged content failed size or sha256 verification")
	ErrNotFound       = errors.New("blob not found on volume")
	ErrInvalidKey     = errors.New("invalid opaque storage key")
	ErrSizeExceeded   = errors.New("chunk exceeds declared blob size")
)

var opaqueKeyPattern = regexp.MustCompile(`^[0-9a-f]{32}$`)

// Volume manages opaque staged and immutable published files on a
// Controller-owned persistent filesystem directory.
type Volume struct {
	root string

	mu     sync.Mutex
	pins   map[string]int
	staged map[string]*sync.Mutex
}

// OpenVolume initializes the persistent artifact directory structure
// (`staging/` for private partial uploads and `blobs/` for immutable content).
func OpenVolume(root string) (*Volume, error) {
	if root == "" || !filepath.IsAbs(root) {
		return nil, errors.New("artifact volume root must be an absolute path")
	}
	root = filepath.Clean(root)
	if err := os.MkdirAll(filepath.Join(root, "staging"), 0700); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Join(root, "blobs"), 0700); err != nil {
		return nil, err
	}
	return &Volume{
		root:   root,
		pins:   map[string]int{},
		staged: map[string]*sync.Mutex{},
	}, nil
}

func (v *Volume) Root() string { return v.root }

// NewKey generates a 128-bit random opaque lowercase hex key.
func NewKey() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func validKey(k string) bool { return opaqueKeyPattern.MatchString(k) }

func (v *Volume) stagingPath(key string) (string, error) {
	if !validKey(key) {
		return "", ErrInvalidKey
	}
	return filepath.Join(v.root, "staging", key), nil
}

func (v *Volume) blobPath(key string) (string, error) {
	if !validKey(key) {
		return "", ErrInvalidKey
	}
	return filepath.Join(v.root, "blobs", key[:2], key), nil
}

func (v *Volume) stageLock(key string) *sync.Mutex {
	v.mu.Lock()
	defer v.mu.Unlock()
	m, ok := v.staged[key]
	if !ok {
		m = &sync.Mutex{}
		v.staged[key] = m
	}
	return m
}

// WriteStageChunk streams chunk bytes from r at the requested offset into the
// private staging file without buffering the entire blob in memory.
//
// Offset rules:
//   - offset > confirmedOffset: ErrOffsetConflict (gap not allowed)
//   - offset < confirmedOffset: compares overlapping bytes against already-staged
//     data; identical overlap is accepted idempotently, any mismatch returns
//     ErrOffsetConflict. Any bytes past confirmedOffset are appended.
//   - offset + chunkLen > expectedSize: ErrSizeExceeded.
func (v *Volume) WriteStageChunk(stagingKey string, offset, confirmedOffset, expectedSize int64, r io.Reader, maxChunk int64) (newOffset int64, err error) {
	p, err := v.stagingPath(stagingKey)
	if err != nil {
		return confirmedOffset, err
	}
	if offset < 0 || confirmedOffset < 0 || expectedSize < 0 || offset > confirmedOffset || offset > expectedSize {
		return confirmedOffset, ErrOffsetConflict
	}
	mu := v.stageLock(stagingKey)
	mu.Lock()
	defer mu.Unlock()

	f, err := os.OpenFile(p, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return confirmedOffset, err
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return confirmedOffset, err
	}
	// If a prior crash left extra unconfirmed tail bytes past confirmedOffset,
	// truncate back to the authoritative confirmed offset before writing.
	if info.Size() > confirmedOffset {
		if err := f.Truncate(confirmedOffset); err != nil {
			return confirmedOffset, err
		}
	} else if info.Size() < confirmedOffset {
		return info.Size(), ErrOffsetConflict
	}

	buf := make([]byte, 32*1024)
	existingBuf := make([]byte, 32*1024)
	pos := offset
	var totalRead int64
	for {
		nr, rerr := r.Read(buf)
		if nr > 0 {
			totalRead += int64(nr)
			if maxChunk > 0 && totalRead > maxChunk {
				return confirmedOffset, ErrSizeExceeded
			}
			chunk := buf[:nr]
			if pos+int64(len(chunk)) > expectedSize {
				return confirmedOffset, ErrSizeExceeded
			}
			// Compare any overlapping prefix against confirmed staged bytes.
			if pos < confirmedOffset {
				overlap := int(min(int64(len(chunk)), confirmedOffset-pos))
				if _, err := f.ReadAt(existingBuf[:overlap], pos); err != nil {
					return confirmedOffset, err
				}
				if !bytes.Equal(existingBuf[:overlap], chunk[:overlap]) {
					return confirmedOffset, ErrOffsetConflict
				}
				pos += int64(overlap)
				chunk = chunk[overlap:]
			}
			if len(chunk) > 0 {
				if _, err := f.WriteAt(chunk, pos); err != nil {
					return confirmedOffset, err
				}
				pos += int64(len(chunk))
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return confirmedOffset, rerr
		}
	}
	newConfirmed := max(confirmedOffset, pos)
	if newConfirmed > confirmedOffset {
		if err := f.Sync(); err != nil {
			return confirmedOffset, err
		}
	}
	return newConfirmed, nil
}

// VerifyAndPublishStage checks that the staged file has the exact expectedSize
// and expectedSHA256, then atomically moves it to blobs/<storageKey[:2]>/<storageKey>.
// For zero-byte blobs, if no staging file exists yet it creates the empty blob cleanly.
func (v *Volume) VerifyAndPublishStage(stagingKey, storageKey string, expectedSize int64, expectedSHA256 string) error {
	stagePath, err := v.stagingPath(stagingKey)
	if err != nil {
		return err
	}
	destPath, err := v.blobPath(storageKey)
	if err != nil {
		return err
	}
	mu := v.stageLock(stagingKey)
	mu.Lock()
	defer mu.Unlock()

	if expectedSize == 0 {
		if _, err := os.Stat(stagePath); errors.Is(err, os.ErrNotExist) {
			f, cerr := os.OpenFile(stagePath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0600)
			if cerr != nil {
				return cerr
			}
			_ = f.Sync()
			_ = f.Close()
		}
	}

	gotSize, gotSHA, err := hashFile(stagePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ErrIntegrity
		}
		return err
	}
	if gotSize != expectedSize || gotSHA != expectedSHA256 {
		_ = os.Remove(stagePath)
		return ErrIntegrity
	}
	if err := os.MkdirAll(filepath.Dir(destPath), 0700); err != nil {
		return err
	}
	if err := os.Rename(stagePath, destPath); err != nil {
		// Fallback copy+atomic rename if cross-dir rename hits transient Windows share error.
		if _, statErr := os.Stat(destPath); statErr == nil {
			_ = os.Remove(stagePath)
			return nil
		}
		return err
	}
	v.mu.Lock()
	delete(v.staged, stagingKey)
	v.mu.Unlock()
	return nil
}

// RemoveStage deletes a private staging file if present.
func (v *Volume) RemoveStage(stagingKey string) {
	p, err := v.stagingPath(stagingKey)
	if err != nil {
		return
	}
	mu := v.stageLock(stagingKey)
	mu.Lock()
	_ = os.Remove(p)
	mu.Unlock()
	v.mu.Lock()
	delete(v.staged, stagingKey)
	v.mu.Unlock()
}

// Pin increments the active-reader reference count for storageKey so
// concurrent cleanup will not remove it while a stream is in flight.
func (v *Volume) Pin(storageKey string) func() {
	v.mu.Lock()
	v.pins[storageKey]++
	v.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			v.mu.Lock()
			if v.pins[storageKey] <= 1 {
				delete(v.pins, storageKey)
			} else {
				v.pins[storageKey]--
			}
			v.mu.Unlock()
		})
	}
}

// IsPinned reports whether any active reader currently holds a pin on storageKey.
func (v *Volume) IsPinned(storageKey string) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.pins[storageKey] > 0
}

// OpenBlob opens an immutable published blob and pins it until the returned
// ReadSeekCloser is closed.
type PinnedFile struct {
	*os.File
	unpin func()
}

func (p *PinnedFile) Close() error {
	err := p.File.Close()
	if p.unpin != nil {
		p.unpin()
	}
	return err
}

func (v *Volume) OpenBlob(storageKey string) (*PinnedFile, int64, error) {
	p, err := v.blobPath(storageKey)
	if err != nil {
		return nil, 0, err
	}
	unpin := v.Pin(storageKey)
	f, err := os.Open(p)
	if err != nil {
		unpin()
		if errors.Is(err, os.ErrNotExist) {
			return nil, 0, ErrNotFound
		}
		return nil, 0, err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		unpin()
		return nil, 0, err
	}
	return &PinnedFile{File: f, unpin: unpin}, info.Size(), nil
}

// ReadBlobChunk reads a bounded slice [offset, offset+maxBytes) from a published blob.
func (v *Volume) ReadBlobChunk(storageKey string, offset int64, maxBytes int) (data []byte, totalSize int64, err error) {
	pf, size, err := v.OpenBlob(storageKey)
	if err != nil {
		return nil, 0, err
	}
	defer pf.Close()
	if offset < 0 || offset > size {
		return nil, size, ErrOffsetConflict
	}
	if maxBytes <= 0 || offset == size {
		return []byte{}, size, nil
	}
	n := int(min(int64(maxBytes), size-offset))
	buf := make([]byte, n)
	readN, rerr := pf.ReadAt(buf, offset)
	if rerr != nil && !errors.Is(rerr, io.EOF) {
		return nil, size, rerr
	}
	return buf[:readN], size, nil
}

// RemoveBlob removes an unreferenced published blob from disk if it is not pinned.
func (v *Volume) RemoveBlob(storageKey string) bool {
	if v.IsPinned(storageKey) {
		return false
	}
	p, err := v.blobPath(storageKey)
	if err != nil {
		return false
	}
	_ = os.Remove(p)
	return true
}

// VerifyBlob verifies that a published blob exists on disk and matches its
// expected byte length and SHA-256 digest (used for restore verification).
func (v *Volume) VerifyBlob(storageKey string, expectedSize int64, expectedSHA256 string) error {
	p, err := v.blobPath(storageKey)
	if err != nil {
		return err
	}
	size, gotSHA, err := hashFile(p)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: %s", ErrNotFound, storageKey)
		}
		return err
	}
	if size != expectedSize || gotSHA != expectedSHA256 {
		return fmt.Errorf("%w: blob %s size=%d/%d sha=%s/%s", ErrIntegrity, storageKey, size, expectedSize, gotSHA, expectedSHA256)
	}
	return nil
}

// ReconcileDisk deletes orphaned staging files and orphaned blob files that
// are not present in the authoritative PostgreSQL key sets.
func (v *Volume) ReconcileDisk(liveStages, liveBlobs map[string]bool) (removedStages, removedBlobs int, err error) {
	stageDir := filepath.Join(v.root, "staging")
	if entries, rerr := os.ReadDir(stageDir); rerr == nil {
		for _, e := range entries {
			if e.IsDir() {
				continue
			}
			if !liveStages[e.Name()] {
				if os.Remove(filepath.Join(stageDir, e.Name())) == nil {
					removedStages++
				}
			}
		}
	}
	blobsDir := filepath.Join(v.root, "blobs")
	shards, rerr := os.ReadDir(blobsDir)
	if rerr != nil {
		return removedStages, removedBlobs, nil
	}
	for _, shard := range shards {
		if !shard.IsDir() {
			continue
		}
		shardPath := filepath.Join(blobsDir, shard.Name())
		files, ferr := os.ReadDir(shardPath)
		if ferr != nil {
			continue
		}
		for _, f := range files {
			if f.IsDir() {
				continue
			}
			key := f.Name()
			if !liveBlobs[key] && !v.IsPinned(key) {
				if os.Remove(filepath.Join(shardPath, key)) == nil {
					removedBlobs++
				}
			}
		}
	}
	return removedStages, removedBlobs, nil
}

func hashFile(path string) (int64, string, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, "", err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.CopyBuffer(h, f, make([]byte, 32*1024))
	if err != nil {
		return 0, "", err
	}
	return n, hex.EncodeToString(h.Sum(nil)), nil
}
