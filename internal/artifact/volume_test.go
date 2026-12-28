package artifact

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"
)

func TestVolumeChunkedUploadOverlapConflictPublishAndReconcile(t *testing.T) {
	vol, err := OpenVolume(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("hello compute fabric world 0123456789!")
	sum := sha256.Sum256(payload)
	digest := hex.EncodeToString(sum[:])

	stageKey, err := NewKey()
	if err != nil {
		t.Fatal(err)
	}
	storageKey, err := NewKey()
	if err != nil {
		t.Fatal(err)
	}

	// Write first 10 bytes.
	off, err := vol.WriteStageChunk(stageKey, 0, 0, int64(len(payload)), bytes.NewReader(payload[:10]), 1<<20)
	if err != nil || off != 10 {
		t.Fatalf("first chunk failed: off=%d err=%v", off, err)
	}
	// Gap must be rejected.
	if _, err := vol.WriteStageChunk(stageKey, 12, 10, int64(len(payload)), bytes.NewReader(payload[12:15]), 1<<20); !errors.Is(err, ErrOffsetConflict) {
		t.Fatalf("expected ErrOffsetConflict for gap, got %v", err)
	}
	// Overlapping conflicting bytes must be rejected.
	if _, err := vol.WriteStageChunk(stageKey, 5, 10, int64(len(payload)), bytes.NewReader([]byte("XXXXX")), 1<<20); !errors.Is(err, ErrOffsetConflict) {
		t.Fatalf("expected ErrOffsetConflict for conflicting overlap, got %v", err)
	}
	// Overlapping identical bytes plus new tail must succeed idempotently.
	off, err = vol.WriteStageChunk(stageKey, 5, 10, int64(len(payload)), bytes.NewReader(payload[5:]), 1<<20)
	if err != nil || off != int64(len(payload)) {
		t.Fatalf("overlapping resume failed: off=%d err=%v", off, err)
	}

	// Publish with wrong digest must fail and delete corrupt stage.
	badStage, _ := NewKey()
	_, _ = vol.WriteStageChunk(badStage, 0, 0, 4, bytes.NewReader([]byte("oops")), 1<<20)
	if err := vol.VerifyAndPublishStage(badStage, storageKey, 4, digest); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("expected ErrIntegrity on bad digest, got %v", err)
	}

	// Publish good stage.
	if err := vol.VerifyAndPublishStage(stageKey, storageKey, int64(len(payload)), digest); err != nil {
		t.Fatal(err)
	}
	if err := vol.VerifyBlob(storageKey, int64(len(payload)), digest); err != nil {
		t.Fatal(err)
	}

	// Read chunk back.
	got, total, err := vol.ReadBlobChunk(storageKey, 6, 7)
	if err != nil || total != int64(len(payload)) || string(got) != "compute" {
		t.Fatalf("read chunk mismatch: %q total=%d err=%v", got, total, err)
	}

	// Pinning protects blob from removal during reconcile.
	orphanStage, _ := NewKey()
	_, _ = vol.WriteStageChunk(orphanStage, 0, 0, 3, bytes.NewReader([]byte("abc")), 1<<20)
	unpin := vol.Pin(storageKey)
	rs, rb, err := vol.ReconcileDisk(map[string]bool{}, map[string]bool{})
	if err != nil || rs != 1 || rb != 0 {
		t.Fatalf("reconcile with pin: rs=%d rb=%d err=%v", rs, rb, err)
	}
	unpin()
	rs, rb, err = vol.ReconcileDisk(map[string]bool{}, map[string]bool{})
	if err != nil || rs != 0 || rb != 1 {
		t.Fatalf("reconcile after unpin: rs=%d rb=%d err=%v", rs, rb, err)
	}
}
