package demo

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
)

const MaxBatchRecords = 1000000

// BatchArguments validates the exact v1 batch argument format: one canonical
// decimal integer record count between 1 and 1,000,000.
func BatchArguments(args []string) (uint64, error) {
	if len(args) != 1 {
		return 0, errors.New("batch requires one record count argument")
	}
	n, err := strconv.ParseUint(args[0], 10, 64)
	if err != nil || n < 1 || n > MaxBatchRecords || strconv.FormatUint(n, 10) != args[0] {
		return 0, errors.New("batch record count must be a canonical integer between 1 and 1000000")
	}
	return n, nil
}

// BatchInputDigest returns the deterministic SHA-256 hex fingerprint for a
// batch job's input sequence 1..totalRecords.
func BatchInputDigest(totalRecords uint64) string {
	sum := sha256.Sum256([]byte("fabric-batch-v1:" + strconv.FormatUint(totalRecords, 10)))
	return hex.EncodeToString(sum[:])
}

// BatchRecordValue returns the independently reproducible deterministic value
// for record id (1-based).
func BatchRecordValue(id uint64) string {
	sum := sha256.Sum256([]byte("fabric-record-v1:" + strconv.FormatUint(id, 10)))
	return hex.EncodeToString(sum[:8])
}

// BatchRecordLine returns the canonical line encoding for record id.
func BatchRecordLine(id uint64) string {
	return strconv.FormatUint(id, 10) + "," + BatchRecordValue(id) + "\n"
}

// BatchReferenceDigest independently computes the canonical SHA-256 output
// digest for an uninterrupted run over records 1..totalRecords.
func BatchReferenceDigest(totalRecords uint64) string {
	h := sha256.New()
	for id := uint64(1); id <= totalRecords; id++ {
		_, _ = h.Write([]byte(BatchRecordLine(id)))
	}
	return hex.EncodeToString(h.Sum(nil))
}
