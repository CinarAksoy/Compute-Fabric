package demo

import "testing"

func TestGPUChecksumAndBounds(t *testing.T) {
	if GPUChecksum(3) != 56 {
		t.Fatal("bad independent checksum")
	}
	for _, args := range [][]string{{"0", "1"}, {"1000001", "1"}, {"1", "1001"}, {"01", "1"}, {"1", "1", "extra"}} {
		if _, _, err := GPUArguments(args); err == nil {
			t.Fatalf("invalid args accepted: %v", args)
		}
	}
	if count, rounds, err := GPUArguments([]string{"1000000", "1000"}); err != nil || count != MaxGPUElements || rounds != MaxGPURounds {
		t.Fatal("valid upper bound rejected")
	}
}
