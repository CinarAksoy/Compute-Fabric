package integration

import (
	"context"
	"net/http"
	"os/exec"
	"strings"
	"testing"
	"time"

	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestStartupAndIncompatibleSchema(t *testing.T) {
	h := newHarness(t)
	h.stop()
	fail := func(env []string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, binary)
		cmd.Env = env
		out, err := cmd.CombinedOutput()
		if err == nil || ctx.Err() != nil || strings.Contains(string(out), "Controller ready:") {
			t.Fatalf("startup should fail before readiness: %s, %v", out, err)
		}
	}
	fail(append(append([]string{}, h.env...), "FABRIC_DATABASE_URL="))
	fail(append(append([]string{}, h.env...), "FABRIC_DATABASE_URL=postgres://fabric@127.0.0.1:1/missing?sslmode=disable"))
	h.exec("INSERT INTO fabric_schema VALUES(10)")
	fail(h.env)
	h.exec("DELETE FROM fabric_schema WHERE version=10")
	h.exec("ALTER TABLE attempts RENAME TO unavailable_attempts")
	fail(h.env)
	h.exec("ALTER TABLE unavailable_attempts RENAME TO attempts")
	h.start()
	h.restart()
}
func TestEnrollmentConcurrentAndRollback(t *testing.T) {
	h := newHarness(t)
	credential, payload, _ := h.enrollment("owner")
	h.exec("ALTER TABLE devices ADD CONSTRAINT reject_test_registration CHECK(name <> 'test-worker')")
	code, _, _ := h.request("POST", "/v1/enrollments", credential, "", payload)
	equal(t, code, 503)
	equal(t, h.count("SELECT count(*) FROM enrollment_tokens WHERE device IS NOT NULL"), 0)
	h.exec("ALTER TABLE devices DROP CONSTRAINT reject_test_registration")
	type reply struct {
		code int
		err  error
	}
	results := make(chan reply, 2)
	for range 2 {
		go func() {
			code, _, _, err := h.requestRaw("POST", "/v1/enrollments", credential, "", payload)
			results <- reply{code, err}
		}()
	}
	first, second := <-results, <-results
	must(t, first.err)
	must(t, second.err)
	equal(t, first.code+second.code, 602)
	equal(t, h.count("SELECT count(*) FROM devices"), 1)
	expired, payload, _ := h.enrollment("owner")
	h.exec("UPDATE enrollment_tokens SET expires=clock_timestamp()-interval '1 second' WHERE device IS NULL")
	code, _, _ = h.request("POST", "/v1/enrollments", expired, "", payload)
	equal(t, code, 401)
}
func TestSubmissionRollbackAndUnavailable(t *testing.T) {
	h := newHarness(t)
	h.exec("ALTER TABLE jobs ADD CONSTRAINT reject_test_submission CHECK(submission_key <> 'rollback')")
	code, _, _ := h.request("POST", "/v1/jobs", token, "rollback", sum)
	equal(t, code, 503)
	equal(t, h.count("SELECT count(*) FROM jobs"), 0)
	h.exec("ALTER TABLE jobs DROP CONSTRAINT reject_test_submission")
	h.submit("rollback", sum)
	equal(t, h.count("SELECT count(*) FROM jobs"), 1)
	h.exec("ALTER TABLE attempts RENAME TO unavailable_attempts")
	code, _, _ = h.request("GET", "/v1/devices", token, "", "")
	equal(t, code, 503)
	h.exec("ALTER TABLE unavailable_attempts RENAME TO attempts")
}
func TestEligibilityAndFreshness(t *testing.T) {
	h := newHarness(t)
	ineligible := strings.Replace(sum, `"logical_cpu_cores":1`, `"logical_cpu_cores":64`, 1)
	h.submit("old", ineligible)
	id := h.submit("eligible", sum)
	w := h.enroll("owner")
	equal(t, w.claim(t).GetNoWork().GetReason(), pb.NoWorkReason_NO_WORK_REASON_HEARTBEAT_STALE)
	w.heartbeat(t)
	h.exec("UPDATE devices SET heartbeat=clock_timestamp()-interval '15 seconds'")
	equal(t, w.claim(t).GetNoWork().GetReason(), pb.NoWorkReason_NO_WORK_REASON_HEARTBEAT_STALE)
	w.heartbeat(t)
	foreign := h.enroll("other")
	foreign.heartbeat(t)
	equal(t, foreign.claim(t).GetNoWork().GetReason(), pb.NoWorkReason_NO_WORK_REASON_NO_ELIGIBLE_JOB)
	a := w.claim(t).GetOffer().Attempt
	equal(t, a.JobId, id)
	before := h.job(id)["latest_attempt"].(map[string]any)["lease_expires_at"]
	_, err := w.client.Heartbeat(rpcContext(), &pb.HeartbeatRequest{Capabilities: &pb.Capabilities{Os: 1, Architecture: 1}, Availability: 3})
	must(t, err)
	equal(t, w.claim(t).GetNoWork().GetReason(), pb.NoWorkReason_NO_WORK_REASON_NOT_READY)
	equal(t, h.job(id)["latest_attempt"].(map[string]any)["lease_expires_at"], before)
	_, devices, _ := h.request("GET", "/v1/devices", token, "", "")
	equal(t, devices["devices"].([]any)[0].(map[string]any)["slot_reserved"], true)
}
func TestConcurrentRenewResultRevocation(t *testing.T) {
	h := newHarness(t)
	w, a := h.running(sum)
	ch := make(chan codes.Code, 2)
	go func() {
		_, err := w.client.RenewLease(rpcContext(), &pb.RenewLeaseRequest{Attempt: a, RenewalSequence: 1})
		ch <- status.Code(err)
	}()
	go func() { _, err := w.client.ReportResult(rpcContext(), result(a, 0, "5050")); ch <- status.Code(err) }()
	h.admin("revoke-device", w.id)
	for range 2 {
		code := <-ch
		if code != codes.OK && code != codes.PermissionDenied && code != codes.FailedPrecondition {
			t.Fatalf("unexpected race status: %v", code)
		}
	}
	h.expire(a)
	job := h.job(a.JobId)
	if job["state"] != "SUCCEEDED" && job["state"] != "LOST" {
		t.Fatalf("invalid final state: %v", job)
	}
	equal(t, h.count("SELECT count(*) FROM attempts WHERE state IN ('OFFERED','RUNNING')"), 0)
}

func TestWireValidation(t *testing.T) {
	h := newHarness(t)
	for _, test := range []struct {
		body, media string
		keys        []string
		code        int
	}{
		{sum, "text/plain", []string{"key"}, 415},
		{strings.Repeat(" ", 16385), "application/json", []string{"key"}, 413},
		{sum, "application/json", []string{"key", "key"}, 400},
		{sum, "application/json", nil, 400},
	} {
		req, err := http.NewRequest("POST", "https://"+h.httpAddr+"/v1/jobs", strings.NewReader(test.body))
		must(t, err)
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", test.media)
		for _, k := range test.keys {
			req.Header.Add("Idempotency-Key", k)
		}
		resp, err := h.client.Do(req)
		must(t, err)
		equal(t, resp.StatusCode, test.code)
		_ = resp.Body.Close()
	}
	equal(t, h.count("SELECT count(*) FROM jobs"), 0)
	code, _, _ := h.request("GET", "/v1/devices", "invalid", "", "")
	equal(t, code, 401)
	w, a := h.running(sum)
	_, err := w.client.ReportResult(rpcContext(), result(a, 0, strings.Repeat("x", 16385)))
	equal(t, status.Code(err), codes.InvalidArgument)
	_, err = w.client.ReportResult(rpcContext(), result(a, 0, strings.Repeat("x", 65536)))
	equal(t, status.Code(err), codes.ResourceExhausted)
	r := result(a, 0, "short")
	r.Result.Stdout.Truncated = proto.Bool(true)
	_, err = w.client.ReportResult(rpcContext(), r)
	equal(t, status.Code(err), codes.InvalidArgument)
	r.Result.Stdout.Truncated = nil
	_, err = w.client.ReportResult(rpcContext(), r)
	equal(t, status.Code(err), codes.InvalidArgument)
	r = result(a, 0, "")
	r.Result.Stdout.Data = []byte{0, 255, 128}
	w.report(t, r)
	equal(t, h.job(a.JobId)["latest_attempt"].(map[string]any)["result"].(map[string]any)["stdout"].(map[string]any)["data"], "AP+A")
}
func TestPeriodicRecovery(t *testing.T) {
	h := newHarness(t)
	_, a := h.running(sum)
	h.expire(a)
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if h.count("SELECT count(*) FROM attempts WHERE state='LOST'") == 1 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("periodic recovery failed to commit expiry")
}
