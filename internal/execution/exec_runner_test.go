package execution

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestResolveExecBinaryAndTraversalRejection(t *testing.T) {
	ws := t.TempDir()
	subDir := filepath.Join(ws, "scripts")
	if err := os.MkdirAll(subDir, 0700); err != nil {
		t.Fatal(err)
	}
	scriptPath := filepath.Join(subDir, "tool.exe")
	if err := os.WriteFile(scriptPath, []byte("binary"), 0700); err != nil {
		t.Fatal(err)
	}

	// Reject empty, absolute paths, drive letters, and ".." traversal.
	for _, bad := range []string{
		"",
		"   ",
		"/bin/sh",
		`\Windows\System32\cmd.exe`,
		`C:\Windows\System32\cmd.exe`,
		"../outside",
		"scripts/../../outside",
	} {
		if got, err := ResolveExecBinary(bad, ws); err == nil {
			t.Fatalf("expected ResolveExecBinary(%q) to fail, got %q", bad, got)
		}
	}

	// Workspace-relative file resolves strictly inside workspace.
	resolvedRel, err := ResolveExecBinary("scripts/tool.exe", ws)
	if err != nil {
		t.Fatalf("ResolveExecBinary relative: %v", err)
	}
	if !filepath.IsAbs(resolvedRel) {
		t.Fatalf("expected absolute path, got %q", resolvedRel)
	}

	// Bare command on PATH resolves cleanly.
	resolvedGo, err := ResolveExecBinary("go", ws)
	if err != nil || !filepath.IsAbs(resolvedGo) {
		t.Fatalf("expected PATH lookup for 'go' to succeed, got %q err=%v", resolvedGo, err)
	}
}

func TestCleanExecEnvScrubsSecrets(t *testing.T) {
	t.Setenv("FABRIC_CALLER_TOKEN", "top-secret-caller-token")
	t.Setenv("FABRIC_DATABASE_URL", "postgres://secret-password@db/fabric")
	t.Setenv("FABRIC_ENROLLMENT_TOKEN", "secret-enroll-43-chars")
	t.Setenv("OPENAI_API_KEY", "sk-secret-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "aws-secret")

	ws := filepath.Join(t.TempDir(), "input")
	scratch := filepath.Join(t.TempDir(), "scratch")
	out := filepath.Join(t.TempDir(), "output")
	env := CleanExecEnv(ws, scratch, out, map[string]string{
		"FABRIC_JOB_ID":     "J42",
		"FABRIC_ATTEMPT_ID": "A7",
	})

	joined := strings.Join(env, "\n")
	for _, secret := range []string{
		"FABRIC_CALLER_TOKEN",
		"top-secret-caller-token",
		"FABRIC_DATABASE_URL",
		"secret-password",
		"FABRIC_ENROLLMENT_TOKEN",
		"OPENAI_API_KEY",
		"sk-secret-key",
		"AWS_SECRET_ACCESS_KEY",
	} {
		if strings.Contains(joined, secret) {
			t.Fatalf("secret %q leaked into CleanExecEnv:\n%s", secret, joined)
		}
	}

	for _, expected := range []string{
		"FABRIC_WORKSPACE_DIR=" + ws,
		"FABRIC_OUTPUT_DIR=" + out,
		"FABRIC_JOB_ID=J42",
		"FABRIC_ATTEMPT_ID=A7",
		"HOME=" + scratch,
		"TMP=" + scratch,
		"PYTHONUNBUFFERED=1",
	} {
		if !strings.Contains(joined, expected) {
			t.Fatalf("expected %q in CleanExecEnv:\n%s", expected, joined)
		}
	}
}
