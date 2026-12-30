package telemetry

import "testing"

func TestParseMeminfo(t *testing.T) {
	sample := `MemTotal:       24576000 kB
MemFree:         2000000 kB
MemAvailable:   16777216 kB
Buffers:          300000 kB
`
	total, avail, ok := ParseMeminfo(sample)
	if !ok || total != 24000 || avail != 16384 {
		t.Fatalf("unexpected parse: total=%d avail=%d ok=%v", total, avail, ok)
	}

	// Overflow clamping to protocol bound (1048576 MiB).
	huge := "MemTotal: 99999999999999 kB\nMemAvailable: 99999999999999 kB\n"
	total, avail, ok = ParseMeminfo(huge)
	if !ok || total != MaxProtocolMemoryMiB || avail != MaxProtocolMemoryMiB {
		t.Fatalf("expected clamping to %d, got total=%d avail=%d ok=%v", MaxProtocolMemoryMiB, total, avail, ok)
	}

	// uint64 overflow string must fail closed.
	overflow := "MemTotal: 9999999999999999999999999 kB\nMemAvailable: 9999999999999999999999999 kB\n"
	if _, avail, ok = ParseMeminfo(overflow); ok || avail != 0 {
		t.Fatalf("expected overflow rejection, got avail=%d ok=%v", avail, ok)
	}

	// Missing MemAvailable must fail closed (never fabricate from MemTotal).
	missingAvail := "MemTotal: 16384000 kB\nMemFree: 8192000 kB\n"
	total, avail, ok = ParseMeminfo(missingAvail)
	if ok || avail != 0 || total != 16000 {
		t.Fatalf("expected fail-closed missing MemAvailable, got total=%d avail=%d ok=%v", total, avail, ok)
	}

	// Malformed / wrong unit / empty / zero.
	for _, raw := range []string{
		"",
		"MemAvailable: -1024 kB\n",
		"MemAvailable: 1024 MB\n",
		"MemAvailable: notanumber kB\n",
		"MemAvailable: 512 kB\n", // < 1 MiB
	} {
		if _, avail, ok = ParseMeminfo(raw); ok || avail != 0 {
			t.Fatalf("expected failure for %q, got avail=%d ok=%v", raw, avail, ok)
		}
	}

	if got := clampCPU(0); got != 0 {
		t.Fatalf("clampCPU(0)=%d", got)
	}
	if got := clampCPU(128); got != MaxProtocolCPUCores {
		t.Fatalf("clampCPU(128)=%d", got)
	}
}
