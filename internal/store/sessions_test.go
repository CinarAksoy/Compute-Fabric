package store

import "testing"

func TestValidateSessionStateJSONSecretDetection(t *testing.T) {
	allowed := []map[string]any{
		{"input_tokens": 900, "output_tokens": 250, "max_tokens": 4096, "token_count": 12},
		{"usage": map[string]any{"inputTokens": 1, "completion_tokens": 2}},
		{"note": "task-1 finished; disk-usage ok; risk-free retry"},
		{"note": "bearer of good news"},
		{"steps": []any{"skip-tests", "ask-owner"}},
	}
	for _, state := range allowed {
		if _, err := ValidateSessionStateJSON(state); err != nil {
			t.Errorf("harmless state rejected: %v", state)
		}
	}
	rejected := []map[string]any{
		{"api_token": "x"},
		{"accessToken": "x"},
		{"apiKey": "x"},
		{"APIKey": "x"},
		{"client_secret": "x"},
		{"password": "x"},
		{"nested": map[string]any{"refresh_token": "x"}},
		{"note": "Bearer supersecretvalue"},
		{"note": "use ghp_" + "0123456789abcdefghijABCDEFGHIJ"},
		{"note": "github_pat_" + "11ABCDEFG0123456789_abcdefghij"},
		{"note": "sk-" + "proj-0123456789abcdefABCDEF"},
		{"aws": "AKIA" + "IOSFODNN7EXAMPLE"},
		{"pem": "-----BEGIN OPENSSH PRIVATE KEY-----"},
		{"list": []any{"ok", "xoxb-" + "123456789012-abcdef"}},
	}
	for _, state := range rejected {
		if _, err := ValidateSessionStateJSON(state); err == nil {
			t.Errorf("secret-bearing state accepted: %v", state)
		}
	}
}

func TestClampTimingMS(t *testing.T) {
	if got := clampTimingMS(1500); got != 1500 {
		t.Fatalf("clampTimingMS(1500)=%d", got)
	}
	if got := clampTimingMS(1 << 63); got != MaxReportedTimingMS {
		t.Fatalf("clampTimingMS(2^63)=%d want %d", got, MaxReportedTimingMS)
	}
	if got := clampTimingMS(^uint64(0)); got != MaxReportedTimingMS {
		t.Fatalf("clampTimingMS(max)=%d want %d", got, MaxReportedTimingMS)
	}
}
