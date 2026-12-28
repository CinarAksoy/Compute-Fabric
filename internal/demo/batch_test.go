package demo

import "testing"

func TestBatchArgumentsAndDeterminism(t *testing.T) {
	n, err := BatchArguments([]string{"10000"})
	if err != nil || n != 10000 {
		t.Fatalf("expected 10000, got %d %v", n, err)
	}
	for _, bad := range [][]string{{}, {"0"}, {"01"}, {"1000001"}, {"1", "2"}, {"abc"}} {
		if _, err := BatchArguments(bad); err == nil {
			t.Fatalf("accepted invalid args %v", bad)
		}
	}
	if BatchInputDigest(10000) != "3ac8d6f9ee8b4c9896592f8bc40eb0574cd9d70d1ee652822ca99d3d3ab08c8f" {
		t.Fatalf("unexpected input digest: %s", BatchInputDigest(10000))
	}
	if BatchReferenceDigest(100) != BatchReferenceDigest(100) || BatchRecordValue(1) == BatchRecordValue(2) {
		t.Fatal("non-deterministic or colliding batch record values")
	}
}
