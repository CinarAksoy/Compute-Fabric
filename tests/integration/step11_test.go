package integration

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/CinarAksoy/Compute-Fabric/internal/client"
	"github.com/CinarAksoy/Compute-Fabric/internal/workspace"
)

// TestMissingScopeForbiddenGuidance verifies Step 11.4: missing-scope FORBIDDEN
// returns guidance="do_not_retry" (never "request_approval"), while a requestable
// profile without profiles:run returns 403 APPROVAL_REQUIRED with guidance="request_approval"
// and an actionable approval_descriptor.
func TestMissingScopeForbiddenGuidance(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module example.com/s11\n\ngo 1.24\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "s_test.go"), []byte("package s11\nimport \"testing\"\nfunc TestS(t *testing.T){}\n"), 0600); err != nil {
		t.Fatal(err)
	}

	// 1. Read-only delegated caller lacks workspaces:write -> 403 FORBIDDEN with guidance="do_not_retry".
	ro := h.agentClient("agent-readonly")
	prep, err := ro.PrepareSnapshot(ctx, workspace.PrepareOptions{Root: dir})
	if err != nil {
		t.Fatalf("PrepareSnapshot: %v", err)
	}
	_, err = ro.BeginOrResumeUploadWithProject(ctx, "step11-ro-upload-1", "calc-demo", prep)
	var apiErr *client.APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("expected APIError, got %v", err)
	}
	if apiErr.Status != 403 || apiErr.Code != "FORBIDDEN" {
		t.Fatalf("expected 403 FORBIDDEN, got status=%d code=%s", apiErr.Status, apiErr.Code)
	}
	if apiErr.Guidance != "do_not_retry" {
		t.Fatalf("expected FORBIDDEN guidance=do_not_retry (never request_approval), got %q", apiErr.Guidance)
	}
	if apiErr.ApprovalDescriptor != nil {
		t.Fatalf("expected nil approval_descriptor on generic FORBIDDEN, got %+v", apiErr.ApprovalDescriptor)
	}

	// 2. Requestable delegated caller submits go-test without approval -> 403 APPROVAL_REQUIRED with guidance="request_approval".
	reqClient := h.agentClient("agent-requestable")
	sess, err := reqClient.BeginOrResumeUploadWithProject(ctx, "step11-req-upload-1", "calc-demo", prep)
	if err != nil {
		t.Fatalf("BeginOrResumeUploadWithProject: %v", err)
	}
	if _, err := reqClient.UploadSnapshotBlobs(ctx, sess, prep, client.UploadOptions{}); err != nil {
		t.Fatalf("UploadSnapshotBlobs: %v", err)
	}
	snap, err := reqClient.CommitSnapshot(ctx, sess.SessionID, prep.ManifestDigest)
	if err != nil {
		t.Fatalf("CommitSnapshot: %v", err)
	}
	_, err = reqClient.SubmitJob(ctx, "step11-req-job-1", goTestSpec(snap, testProfileRev, "AMD64", 1, 512, 60))
	if !errors.As(err, &apiErr) {
		t.Fatalf("expected APIError, got %v", err)
	}
	if apiErr.Status != 403 || apiErr.Code != "APPROVAL_REQUIRED" || apiErr.Guidance != "request_approval" || apiErr.ApprovalDescriptor == nil || !apiErr.ApprovalDescriptor.Requestable {
		t.Fatalf("expected actionable APPROVAL_REQUIRED with request_approval guidance, got %+v", apiErr)
	}
}
