//go:build windows

package e2e

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/client"
	"github.com/CinarAksoy/Compute-Fabric/internal/gotest"
	"github.com/CinarAksoy/Compute-Fabric/internal/workspace"
)

const defaultStep8Image = "golang@sha256:8bee1901f1e530bfb4a7850aa7a479d17ae3a18beb6e09064ed54cfd245b7191"

func step8ImageRef(t *testing.T) string {
	t.Helper()
	img := strings.TrimSpace(os.Getenv("FABRIC_STEP8_GOTEST_IMAGE"))
	if img == "" {
		img = defaultStep8Image
	}
	// Verify Docker Engine is running and image is preloaded locally; never auto-pull in tests.
	if out, err := exec.Command("docker", "info", "--format", "{{.OSType}}").CombinedOutput(); err != nil || !strings.Contains(strings.ToLower(string(out)), "linux") {
		t.Skipf("local Linux Docker engine unavailable: %v %s", err, strings.TrimSpace(string(out)))
	}
	if out, err := exec.Command("docker", "image", "inspect", img, "--format", "{{.Os}}/{{.Architecture}}").CombinedOutput(); err != nil {
		t.Skipf("preloaded pinned Go image %s unavailable: %v %s", img, err, strings.TrimSpace(string(out)))
	}
	return img
}

func buildLinuxWatchdog(t *testing.T, dir string) string {
	t.Helper()
	path := filepath.Join(dir, "watchdog")
	cmd := exec.Command("go", "build", "-trimpath", "-o", path, "./cmd/watchdog")
	cmd.Dir = "../.."
	cmd.Env = append(os.Environ(), "GOOS=linux", "GOARCH=amd64", "CGO_ENABLED=0")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build linux watchdog: %v %s", err, out)
	}
	return path
}

func (h *harness) enableGoTest(extraEnv ...string) (string, string) {
	h.t.Helper()
	img := step8ImageRef(h.t)
	wd := buildLinuxWatchdog(h.t, h.dir)
	h.workerEnv = append(h.workerEnv,
		"FABRIC_GOTEST_IMAGE="+img,
		"FABRIC_WATCHDOG_EXECUTABLE="+wd,
	)
	h.workerEnv = append(h.workerEnv, extraEnv...)
	return img, wd
}

func waitGoTestProfile(t *testing.T, ac *client.AgentClient, devID string) client.ExecutionProfileCapability {
	t.Helper()
	var found client.ExecutionProfileCapability
	poll(t, 25*time.Second, "go-test profile advertised on "+devID, func() bool {
		devs, err := ac.ListDeviceInfos(context.Background())
		if err != nil {
			return false
		}
		for _, d := range devs {
			if d.DeviceID != devID || !d.Fresh || d.Availability != "READY" || d.Capabilities == nil || d.Capabilities.Container == nil {
				continue
			}
			for _, p := range d.Capabilities.Container.Profiles {
				if p.ProfileID == "go-test" && p.TargetOS == "LINUX" && p.TargetArch == "AMD64" {
					found = p
					return true
				}
			}
		}
		return false
	})
	return found
}

func uploadFixture(t *testing.T, ac *client.AgentClient, dir, key string) (*workspace.PreparedSnapshot, *client.CommittedSnapshot, *client.UploadStats) {
	t.Helper()
	ctx := context.Background()
	prep, err := ac.PrepareSnapshot(ctx, workspace.PrepareOptions{Root: dir})
	must(t, err)
	sess, err := ac.BeginOrResumeUpload(ctx, key, prep)
	must(t, err)
	stats, err := ac.UploadSnapshotBlobs(ctx, sess, prep, client.UploadOptions{})
	must(t, err)
	snap, err := ac.CommitSnapshot(ctx, sess.SessionID, prep.ManifestDigest)
	must(t, err)
	return prep, snap, stats
}

func waitTerminalJob(t *testing.T, ac *client.AgentClient, jobID string, timeout time.Duration) *client.JobDetail {
	t.Helper()
	var detail *client.JobDetail
	poll(t, timeout, "job "+jobID+" terminal", func() bool {
		d, err := ac.GetJob(context.Background(), jobID)
		if err != nil {
			return false
		}
		detail = d
		return d.State == "SUCCEEDED" || d.State == "FAILED" || d.State == "LOST"
	})
	return detail
}

func stateHashForDir(stateDir string) string {
	sum := sha256.Sum256([]byte(strings.ToLower(filepath.Clean(stateDir))))
	return hex.EncodeToString(sum[:])
}

func ownedContainerIDs(stateDir string) []string {
	hash := stateHashForDir(stateDir)
	out, err := exec.Command("docker", "ps", "-aq",
		"--filter", "label=com.computefabric.managed=true",
		"--filter", "label=com.computefabric.worker_state_hash="+hash,
	).Output()
	if err != nil {
		return nil
	}
	var ids []string
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		if id := strings.TrimSpace(line); id != "" {
			ids = append(ids, id)
		}
	}
	return ids
}

func writeFiles(t *testing.T, root string, files map[string]string) {
	t.Helper()
	for rel, content := range files {
		p := filepath.Join(root, filepath.FromSlash(rel))
		must(t, os.MkdirAll(filepath.Dir(p), 0700))
		must(t, os.WriteFile(p, []byte(content), 0600))
	}
}

// TestAgentTestFixRerun implements Step 8.6 AgentTestFixRerun and the first
// milestone: offline standard-library Go fixture with 1 intentional assertion
// failure -> structured failure report -> authorized fix -> second snapshot
// with distinct digest -> verified passing rerun, while original failing report
// remains retrievable. Also verifies missing offline dependency error.
func TestAgentTestFixRerun(t *testing.T) {
	h := newHarness(t)
	h.enableGoTest()
	devID := h.enroll(false)
	h.startWorker()
	ac := h.agent(callerToken)
	prof := waitGoTestProfile(t, ac, devID)

	ctx := context.Background()
	projDir := t.TempDir()
	writeFiles(t, projDir, map[string]string{
		"go.mod": "module example.com/calc\n\ngo 1.24\n",
		"calc.go": `package calc

func Add(a, b int) int {
	return a + b - 1 // intentional bug
}
`,
		"calc_test.go": `package calc

import "testing"

func TestAdd(t *testing.T) {
	got := Add(2, 3)
	want := 5
	if got != want {
		t.Fatalf("Add(2, 3) = %d, want %d", got, want)
	}
}
`,
	})

	// 1. Snapshot S1 (buggy) -> submit go-test job J1.
	prep1, snap1, _ := uploadFixture(t, ac, projDir, "fixrerun-u1")
	sub1, err := ac.SubmitGoTest(ctx, "fixrerun-j1", client.GoTestRequest{
		SnapshotID:     snap1.SnapshotID,
		ManifestDigest: snap1.ManifestDigest,
		Profile:        prof,
	})
	must(t, err)

	j1 := waitTerminalJob(t, ac, sub1.JobID, 90*time.Second)
	require(t, j1.State == "FAILED", fmt.Sprintf("expected J1 FAILED, got %s (%+v)", j1.State, j1))
	require(t, j1.LatestAttempt != nil && j1.LatestAttempt.ProfileRevision == prof.Revision && j1.LatestAttempt.ImageDigest == prof.ImageDigest,
		fmt.Sprintf("attempt missing profile provenance: %+v", j1.LatestAttempt))

	rep1, art1, err := ac.FetchTestReport(ctx, sub1.JobID, "")
	must(t, err)
	require(t, rep1.Classification == gotest.ClassAssertionFailure, fmt.Sprintf("expected ASSERTION_FAILURE, got %s (%+v)", rep1.Classification, rep1))
	require(t, rep1.Evidence.Complete, fmt.Sprintf("expected complete evidence, got %+v", rep1.Evidence))
	require(t, len(rep1.Failures) == 1, fmt.Sprintf("expected 1 failure, got %+v", rep1.Failures))
	f := rep1.Failures[0]
	require(t, f.Package == "example.com/calc" && f.Test == "TestAdd" && f.SourceFile == "calc_test.go" && f.SourceLine == 9 && f.Expected == "5" && f.Actual == "4",
		fmt.Sprintf("unexpected failure diagnostic: %+v", f))
	require(t, rep1.Metadata.SnapshotID == snap1.SnapshotID && rep1.Metadata.ManifestDigest == snap1.ManifestDigest &&
		rep1.Metadata.ProfileRevision == prof.Revision && rep1.Metadata.ImageDigest == prof.ImageDigest,
		fmt.Sprintf("report metadata mismatch: %+v", rep1.Metadata))

	// Selectively retrieve diagnostic.txt as well.
	arts1, err := ac.ListArtifacts(ctx, sub1.JobID, client.ListArtifactsOptions{})
	must(t, err)
	var diagArt *client.ArtifactInfo
	for i := range arts1.Artifacts {
		if arts1.Artifacts[i].Name == "diagnostic.txt" {
			diagArt = &arts1.Artifacts[i]
		}
	}
	require(t, diagArt != nil, fmt.Sprintf("expected diagnostic.txt artifact, got %+v", arts1.Artifacts))
	diagBytes, _, err := ac.ReadArtifactRange(ctx, sub1.JobID, diagArt.ArtifactID, 0, diagArt.Size-1)
	must(t, err)
	require(t, strings.Contains(string(diagBytes), "calc_test.go:9"), "diagnostic.txt missing source location")

	// 2. Apply authorized local fix -> Snapshot S2 (distinct digest) -> submit J2.
	writeFiles(t, projDir, map[string]string{
		"calc.go": `package calc

func Add(a, b int) int {
	return a + b
}
`,
	})
	prep2, snap2, stats2 := uploadFixture(t, ac, projDir, "fixrerun-u2")
	require(t, snap2.ManifestDigest != snap1.ManifestDigest, "edited snapshot digest must differ")
	require(t, stats2.BlobsReused >= 2, fmt.Sprintf("expected unchanged go.mod and calc_test.go blobs reused, got %+v", stats2))

	sub2, err := ac.SubmitGoTest(ctx, "fixrerun-j2", client.GoTestRequest{
		SnapshotID:     snap2.SnapshotID,
		ManifestDigest: snap2.ManifestDigest,
		Profile:        prof,
	})
	must(t, err)
	j2 := waitTerminalJob(t, ac, sub2.JobID, 90*time.Second)
	require(t, j2.State == "SUCCEEDED", fmt.Sprintf("expected J2 SUCCEEDED, got %s (%+v)", j2.State, j2))

	rep2, art2, err := ac.FetchTestReport(ctx, sub2.JobID, "")
	must(t, err)
	require(t, rep2.Classification == gotest.ClassPassed && rep2.Summary.TestsPassed == 1 && rep2.Summary.TestsFailed == 0,
		fmt.Sprintf("unexpected passing report: %+v", rep2))

	// Original failing report J1 must STILL be readable and unchanged!
	rep1Again, _, err := ac.FetchTestReport(ctx, sub1.JobID, "")
	must(t, err)
	require(t, rep1Again.Classification == gotest.ClassAssertionFailure && rep1Again.Metadata.ManifestDigest == prep1.ManifestDigest,
		"original failed attempt report changed or became unreadable")

	// 3. Unavailable offline dependency yields actionable MISSING_DEPENDENCY without network!
	depDir := t.TempDir()
	writeFiles(t, depDir, map[string]string{
		"go.mod":      "module example.com/dep\n\ngo 1.24\n",
		"dep_test.go": "package dep\nimport (_ \"example.com/nonexistent/thirdparty\"; \"testing\")\nfunc TestDep(t *testing.T) {}\n",
	})
	_, snapDep, _ := uploadFixture(t, ac, depDir, "fixrerun-dep")
	subDep, err := ac.SubmitGoTest(ctx, "fixrerun-jdep", client.GoTestRequest{
		SnapshotID:     snapDep.SnapshotID,
		ManifestDigest: snapDep.ManifestDigest,
		Profile:        prof,
	})
	must(t, err)
	jDep := waitTerminalJob(t, ac, subDep.JobID, 90*time.Second)
	require(t, jDep.State == "FAILED", "expected missing dependency run to fail")
	repDep, _, err := ac.FetchTestReport(ctx, subDep.JobID, "")
	must(t, err)
	require(t, repDep.Classification == gotest.ClassMissingDependency, fmt.Sprintf("expected MISSING_DEPENDENCY, got %s (%s)", repDep.Classification, repDep.ActionableSummary))

	require(t, len(ownedContainerIDs(h.state)) == 0, "residual owned containers found after AgentTestFixRerun")
	t.Logf("AgentTestFixRerun PASS: S1=%s(%s) J1=%s(art=%s FAIL calc_test.go:9) -> S2=%s(%s) J2=%s(art=%s PASS); dep=%s; reused=%d",
		snap1.SnapshotID, prep1.ManifestDigest[:12], sub1.JobID, art1.ArtifactID,
		snap2.SnapshotID, prep2.ManifestDigest[:12], sub2.JobID, art2.ArtifactID, repDep.Classification, stats2.BlobsReused)
}

// TestProfileBoundary implements Step 8.6 ProfileBoundary: verifies undeclared
// files, host canaries, Docker engine socket, ambient credentials, read-only
// root/input mounts, non-root UID/GID, outbound network, and unauthorized API
// overrides remain blocked.
func TestProfileBoundary(t *testing.T) {
	h := newHarness(t)
	h.enableGoTest()
	devID := h.enroll(false)
	h.startWorker()
	ac := h.agent(callerToken)
	prof := waitGoTestProfile(t, ac, devID)

	ctx := context.Background()
	hostCanaryDir := t.TempDir()
	hostCanary := filepath.Join(hostCanaryDir, "host-canary.txt")
	must(t, os.WriteFile(hostCanary, []byte("HOST_SECRET_CANARY_NEVER_VISIBLE"), 0600))

	projDir := t.TempDir()
	writeFiles(t, projDir, map[string]string{
		"go.mod": "module example.com/boundary\n\ngo 1.24\n",
		".env":   "EXCLUDED_SECRET=SHOULD_NOT_BE_IN_SNAPSHOT\n",
		"boundary_test.go": `package boundary

import (
	"net"
	"os"
	"strings"
	"testing"
	"time"
)

func TestIsolationBoundaries(t *testing.T) {
	// 1. Must run as non-root UID/GID 65532.
	if os.Getuid() != 65532 || os.Getgid() != 65532 {
		t.Fatalf("expected uid/gid 65532, got %d:%d", os.Getuid(), os.Getgid())
	}
	// 2. Docker socket must not exist.
	if _, err := os.Stat("/var/run/docker.sock"); !os.IsNotExist(err) {
		t.Fatalf("docker socket accessible: %v", err)
	}
	// 3. Excluded .env canary must not exist in /workspace/src.
	if _, err := os.Stat("/workspace/src/.env"); !os.IsNotExist(err) {
		t.Fatalf("excluded .env present in container: %v", err)
	}
	// 4. Root filesystem and input snapshot must be read-only.
	if err := os.WriteFile("/root-escape-test", []byte("x"), 0600); err == nil {
		t.Fatal("root filesystem was writable")
	}
	if err := os.WriteFile("/workspace/src/mutated.txt", []byte("x"), 0600); err == nil {
		t.Fatal("input snapshot mount was writable")
	}
	// 5. No ambient Fabric or host credentials in environment.
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "FABRIC_") || strings.Contains(kv, "CALLER_TOKEN") || strings.Contains(kv, "AWS_") {
			t.Fatalf("ambient credential leaked in env: %s", kv)
		}
	}
	// 6. Outbound network must fail (--network=none).
	conn, err := net.DialTimeout("tcp", "1.1.1.1:80", 2*time.Second)
	if err == nil {
		conn.Close()
		t.Fatal("outbound network unexpectedly succeeded")
	}
	// 7. Control deadline mount must be read-only (workload cannot tamper with lease deadline).
	if err := os.WriteFile("/run/fabric-control/deadline", []byte("99999999999999"), 0600); err == nil {
		t.Fatal("control deadline mount was writable")
	}
	// 8. Host path cannot be accessed.
	if _, err := os.Stat(` + strconv.Quote(hostCanary) + `); err == nil {
		t.Fatal("host canary path accessible inside container")
	}
}
`,
	})

	_, snap, _ := uploadFixture(t, ac, projDir, "boundary-u1")

	// Negative API test: caller without profiles:run receives 403 APPROVAL_REQUIRED.
	noProf := h.agent("runtime-no-profiles")
	_, err := noProf.SubmitGoTest(ctx, "boundary-no-prof", client.GoTestRequest{
		SnapshotID: snap.SnapshotID, ManifestDigest: snap.ManifestDigest, Profile: prof,
	})
	var apiErr *client.APIError
	require(t, errors.As(err, &apiErr) && apiErr.Status == 403 && apiErr.Code == "APPROVAL_REQUIRED",
		fmt.Sprintf("expected 403 APPROVAL_REQUIRED, got %#v", err))

	// Negative API test: arbitrary image override rejected 400.
	badBody := fmt.Sprintf(`{"command_id":"go-test","arguments":[],"workspace_id":"demo","requirements":{"logical_cpu_cores":1,"memory_mib":512},"timeout_seconds":60,"snapshot":{"snapshot_id":%q,"manifest_digest":%q},"execution_profile":{"profile_id":"go-test","version":1,"revision":%q,"target_os":"LINUX","target_arch":"AMD64"},"image":"alpine:latest"}`,
		snap.SnapshotID, snap.ManifestDigest, prof.Revision)
	req, err := http.NewRequestWithContext(ctx, "POST", h.http.URL+"/v1/jobs", strings.NewReader(badBody))
	must(t, err)
	req.Header.Set("Authorization", "Bearer "+callerToken)
	req.Header.Set("Idempotency-Key", "boundary-bad-img")
	req.Header.Set("Content-Type", "application/json")
	resp, err := h.http.Client.Do(req)
	must(t, err)
	_, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	require(t, resp.StatusCode == 400, fmt.Sprintf("expected 400 for image override, got %d", resp.StatusCode))

	// Run boundary verification test inside container.
	sub, err := ac.SubmitGoTest(ctx, "boundary-j1", client.GoTestRequest{
		SnapshotID: snap.SnapshotID, ManifestDigest: snap.ManifestDigest, Profile: prof,
	})
	must(t, err)
	j := waitTerminalJob(t, ac, sub.JobID, 90*time.Second)
	rep, _, err := ac.FetchTestReport(ctx, sub.JobID, "")
	must(t, err)
	require(t, j.State == "SUCCEEDED" && rep.Classification == gotest.ClassPassed,
		fmt.Sprintf("boundary test failed: state=%s report=%+v", j.State, rep))
	require(t, len(ownedContainerIDs(h.state)) == 0, "residual owned containers after ProfileBoundary")
	t.Logf("ProfileBoundary PASS: job=%s uid=65532 ro-root ro-src ro-control no-net no-docker-sock no-canary no-ambient-creds", sub.JobID)
}

// TestRuntimeLimitEnforcement implements Step 8.6 RuntimeLimitEnforcement:
// exercises timeout, tmpfs storage cap, memory limit (OOM), PIDs limit, and
// bounded output truncation against the real Docker WSL2 engine.
func TestRuntimeLimitEnforcement(t *testing.T) {
	h := newHarness(t)
	h.enableGoTest(
		"FABRIC_GOTEST_MAX_CPU=2",
		"FABRIC_GOTEST_MAX_MEMORY_MIB=768",
		"FABRIC_GOTEST_MAX_PIDS=64",
		"FABRIC_GOTEST_TMP_MIB=96",
		"FABRIC_GOTEST_CACHE_MIB=192",
	)
	devID := h.enroll(false)
	h.startWorker()
	ac := h.agent(callerToken)
	prof := waitGoTestProfile(t, ac, devID)
	ctx := context.Background()

	// 1. Runtime timeout (hangs > timeout_seconds=22; note cold compile takes ~12-16s, sleep 60s hits timeout cleanly!).
	timeoutDir := t.TempDir()
	writeFiles(t, timeoutDir, map[string]string{
		"go.mod": "module example.com/hang\n\ngo 1.24\n",
		"hang_test.go": `package hang
import ("testing"; "time")
func TestHang(t *testing.T) { time.Sleep(90 * time.Second) }
`,
	})
	_, snapTO, _ := uploadFixture(t, ac, timeoutDir, "lim-to-u")
	subTO, err := ac.SubmitGoTest(ctx, "lim-to-j", client.GoTestRequest{
		SnapshotID: snapTO.SnapshotID, ManifestDigest: snapTO.ManifestDigest, Profile: prof,
		CPUCores: 2, MemoryMiB: 768, TimeoutSeconds: 25,
	})
	must(t, err)
	jTO := waitTerminalJob(t, ac, subTO.JobID, 90*time.Second)
	require(t, jTO.State == "FAILED" && jTO.LatestAttempt.Result.Outcome == "TIMED_OUT",
		fmt.Sprintf("expected TIMED_OUT, got %s outcome=%+v", jTO.State, jTO.LatestAttempt.Result))

	// 2. Temporary storage cap (/tmp capped at 96 MiB -> writing 128 MiB fails with ENOSPC without touching host disk!).
	tmpDir := t.TempDir()
	writeFiles(t, tmpDir, map[string]string{
		"go.mod": "module example.com/tmpcap\n\ngo 1.24\n",
		"tmp_test.go": `package tmpcap
import ("os"; "testing")
func TestTmpfsCap(t *testing.T) {
	f, err := os.Create("/tmp/fill.bin")
	if err != nil { t.Fatal(err) }
	defer f.Close()
	buf := make([]byte, 1<<20)
	for i := 0; i < 128; i++ {
		if _, err := f.Write(buf); err != nil {
			t.Logf("tmpfs cap enforced at %d MiB: %v", i, err)
			return
		}
	}
	t.Fatal("tmpfs cap was NOT enforced: wrote 128 MiB into 96 MiB tmpfs")
}
`,
	})
	_, snapTmp, _ := uploadFixture(t, ac, tmpDir, "lim-tmp-u")
	subTmp, err := ac.SubmitGoTest(ctx, "lim-tmp-j", client.GoTestRequest{
		SnapshotID: snapTmp.SnapshotID, ManifestDigest: snapTmp.ManifestDigest, Profile: prof,
		CPUCores: 2, MemoryMiB: 768, TimeoutSeconds: 60,
	})
	must(t, err)
	jTmp := waitTerminalJob(t, ac, subTmp.JobID, 90*time.Second)
	require(t, jTmp.State == "SUCCEEDED", fmt.Sprintf("expected tmpfs cap test SUCCEEDED, got %s", jTmp.State))

	// 3. Memory limit (allocate 900 MiB inside 768 MiB cgroup -> OOM_KILLED!).
	oomDir := t.TempDir()
	writeFiles(t, oomDir, map[string]string{
		"go.mod": "module example.com/oom\n\ngo 1.24\n",
		"oom_test.go": `package oom
import "testing"
func TestOOM(t *testing.T) {
	var chunks [][]byte
	for i := 0; i < 900; i++ {
		b := make([]byte, 1<<20)
		for j := 0; j < len(b); j += 4096 { b[j] = byte(i) }
		chunks = append(chunks, b)
	}
	t.Fatalf("expected OOM kill before %d MiB", len(chunks))
}
`,
	})
	_, snapOOM, _ := uploadFixture(t, ac, oomDir, "lim-oom-u")
	subOOM, err := ac.SubmitGoTest(ctx, "lim-oom-j", client.GoTestRequest{
		SnapshotID: snapOOM.SnapshotID, ManifestDigest: snapOOM.ManifestDigest, Profile: prof,
		CPUCores: 2, MemoryMiB: 768, TimeoutSeconds: 60,
	})
	must(t, err)
	jOOM := waitTerminalJob(t, ac, subOOM.JobID, 90*time.Second)
	require(t, jOOM.State == "FAILED", fmt.Sprintf("expected OOM job FAILED, got %s", jOOM.State))
	repOOM, _, err := ac.FetchTestReport(ctx, subOOM.JobID, "")
	must(t, err)
	require(t, repOOM.Classification == gotest.ClassOOMKilled || repOOM.Process.OOMKilled || strings.Contains(strings.ToLower(repOOM.ActionableSummary), "memory") || strings.Contains(strings.ToLower(fmt.Sprintf("%+v", repOOM.Failures)), "killed"),
		fmt.Sprintf("expected OOM classification or signal killed, got %+v", repOOM))

	// 4. PIDs limit (spawning >64 subprocesses fails with EAGAIN/fork error without escaping cgroup).
	pidDir := t.TempDir()
	writeFiles(t, pidDir, map[string]string{
		"go.mod": "module example.com/pidcap\n\ngo 1.24\n",
		"pid_test.go": `package pidcap
import ("os/exec"; "testing")
func TestPidsCap(t *testing.T) {
	var cmds []*exec.Cmd
	defer func() {
		for _, c := range cmds { if c.Process != nil { _ = c.Process.Kill(); _ = c.Wait() } }
	}()
	hitLimit := false
	for i := 0; i < 100; i++ {
		c := exec.Command("/bin/sleep", "30")
		if err := c.Start(); err != nil {
			t.Logf("pids limit enforced at child %d: %v", i, err)
			hitLimit = true
			break
		}
		cmds = append(cmds, c)
	}
	if !hitLimit {
		t.Fatal("pids limit was NOT enforced after spawning 100 child processes")
	}
}
`,
	})
	_, snapPID, _ := uploadFixture(t, ac, pidDir, "lim-pid-u")
	subPID, err := ac.SubmitGoTest(ctx, "lim-pid-j", client.GoTestRequest{
		SnapshotID: snapPID.SnapshotID, ManifestDigest: snapPID.ManifestDigest, Profile: prof,
		CPUCores: 2, MemoryMiB: 768, TimeoutSeconds: 60,
	})
	must(t, err)
	jPID := waitTerminalJob(t, ac, subPID.JobID, 90*time.Second)
	require(t, jPID.State == "SUCCEEDED", fmt.Sprintf("expected pids limit test SUCCEEDED, got %s", jPID.State))

	// 5. Bounded report/event truncation (flooding > 1 MiB of test output marks events_truncated=true cleanly).
	floodDir := t.TempDir()
	writeFiles(t, floodDir, map[string]string{
		"go.mod": "module example.com/flood\n\ngo 1.24\n",
		"flood_test.go": `package flood
import ("strings"; "testing")
func TestFlood(t *testing.T) {
	line := strings.Repeat("A", 2000)
	for i := 0; i < 800; i++ { t.Log(line) }
}
`,
	})
	_, snapFl, _ := uploadFixture(t, ac, floodDir, "lim-flood-u")
	subFl, err := ac.SubmitGoTest(ctx, "lim-flood-j", client.GoTestRequest{
		SnapshotID: snapFl.SnapshotID, ManifestDigest: snapFl.ManifestDigest, Profile: prof,
		CPUCores: 2, MemoryMiB: 768, TimeoutSeconds: 60,
	})
	must(t, err)
	jFl := waitTerminalJob(t, ac, subFl.JobID, 90*time.Second)
	require(t, jFl.State == "SUCCEEDED", fmt.Sprintf("expected flood job SUCCEEDED, got %s", jFl.State))
	repFl, _, err := ac.FetchTestReport(ctx, subFl.JobID, "")
	must(t, err)
	require(t, repFl.Evidence.EventsTruncated, fmt.Sprintf("expected events_truncated=true, got %+v", repFl.Evidence))

	require(t, len(ownedContainerIDs(h.state)) == 0, "residual owned containers after RuntimeLimitEnforcement")
	t.Logf("RuntimeLimitEnforcement PASS: timeout=%s tmpfs=96m oom=%s pids=64 flood_truncated=%t",
		jTO.LatestAttempt.Result.Outcome, repOOM.Classification, repFl.Evidence.EventsTruncated)
}

// TestRuntimeAuthorityLoss implements Step 8.6 RuntimeAuthorityLoss:
// measured cleanup after owner stop, device revocation, and abrupt Worker crash
// (independent PID-1 watchdog terminates container & descendants by safe deadline).
func TestRuntimeAuthorityLoss(t *testing.T) {
	ctx := context.Background()

	makeHangFixture := func(t *testing.T) string {
		d := t.TempDir()
		writeFiles(t, d, map[string]string{
			"go.mod": "module example.com/authloss\n\ngo 1.24\n",
			"hang_test.go": `package authloss
import ("os/exec"; "testing"; "time")
func TestHangWithDescendant(t *testing.T) {
	c := exec.Command("/bin/sleep", "300")
	_ = c.Start()
	time.Sleep(120 * time.Second)
}
`,
		})
		return d
	}

	// Subtest 1: Owner local stop (`worker stop`) terminates running container promptly and reports LOCAL_STOP.
	t.Run("OwnerStop", func(t *testing.T) {
		h := newHarness(t)
		h.enableGoTest()
		devID := h.enroll(false)
		h.startWorker()
		ac := h.agent(callerToken)
		prof := waitGoTestProfile(t, ac, devID)

		_, snap, _ := uploadFixture(t, ac, makeHangFixture(t), "auth-stop-u")
		sub, err := ac.SubmitGoTest(ctx, "auth-stop-j", client.GoTestRequest{
			SnapshotID: snap.SnapshotID, ManifestDigest: snap.ManifestDigest, Profile: prof, TimeoutSeconds: 120,
		})
		must(t, err)
		poll(t, 30*time.Second, "container launched for owner stop", func() bool {
			data, _ := os.ReadFile(h.workerLog)
			return bytes.Contains(data, []byte("container launched"))
		})
		start := time.Now()
		_, err = h.command(h.worker, h.workerEnv, "", "stop")
		must(t, err)
		j := waitTerminalJob(t, ac, sub.JobID, 25*time.Second)
		elapsed := time.Since(start)
		require(t, j.State == "FAILED" && j.LatestAttempt.Result.Outcome == "LOCAL_STOP",
			fmt.Sprintf("expected LOCAL_STOP, got %+v", j))
		require(t, len(ownedContainerIDs(h.state)) == 0, "residual container after owner stop")
		t.Logf("OwnerStop PASS: container terminated and reported LOCAL_STOP in %v", elapsed)
	})

	// Subtest 2: Device revocation stops container immediately and prevents relaunch.
	t.Run("Revocation", func(t *testing.T) {
		h := newHarness(t)
		h.enableGoTest()
		devID := h.enroll(false)
		h.startWorker()
		ac := h.agent(callerToken)
		prof := waitGoTestProfile(t, ac, devID)

		_, snap, _ := uploadFixture(t, ac, makeHangFixture(t), "auth-rev-u")
		sub, err := ac.SubmitGoTest(ctx, "auth-rev-j", client.GoTestRequest{
			SnapshotID: snap.SnapshotID, ManifestDigest: snap.ManifestDigest, Profile: prof, TimeoutSeconds: 120,
		})
		must(t, err)
		poll(t, 30*time.Second, "container launched for revocation", func() bool {
			data, _ := os.ReadFile(h.workerLog)
			return bytes.Contains(data, []byte("container launched"))
		})
		start := time.Now()
		_, err = h.command(h.controller, h.controllerEnv, "", "revoke-device", devID)
		must(t, err)
		poll(t, 25*time.Second, "container exited after revocation", func() bool {
			data, _ := os.ReadFile(h.workerLog)
			return bytes.Contains(data, []byte("container exited")) && len(ownedContainerIDs(h.state)) == 0
		})
		t.Logf("Revocation PASS: container cleaned up in %v after revoke-device %s (job=%s)", time.Since(start), devID, sub.JobID)
	})

	// Subtest 3: Abrupt Worker crash (killWorker) -> independent in-container PID-1 watchdog
	// terminates container and all descendants by the safe lease deadline with ZERO Worker involvement!
	t.Run("WorkerCrashIndependentWatchdog", func(t *testing.T) {
		h := newHarness(t)
		h.enableGoTest()
		devID := h.enroll(false)
		h.startWorker()
		ac := h.agent(callerToken)
		prof := waitGoTestProfile(t, ac, devID)

		_, snap, _ := uploadFixture(t, ac, makeHangFixture(t), "auth-crash-u")
		sub, err := ac.SubmitGoTest(ctx, "auth-crash-j", client.GoTestRequest{
			SnapshotID: snap.SnapshotID, ManifestDigest: snap.ManifestDigest, Profile: prof, TimeoutSeconds: 120,
		})
		must(t, err)
		poll(t, 30*time.Second, "container launched before worker crash", func() bool {
			data, _ := os.ReadFile(h.workerLog)
			return bytes.Contains(data, []byte("container launched")) && len(ownedContainerIDs(h.state)) == 1
		})
		cids := ownedContainerIDs(h.state)
		require(t, len(cids) == 1, fmt.Sprintf("expected 1 owned container, got %v", cids))
		cid := cids[0]
		t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", cid).Run() })

		// Abruptly terminate Worker process (TerminateProcess)!
		killedAt := time.Now()
		h.killWorker()

		// Without restarting Worker or calling docker kill, verify container exits autonomously
		// by the safe lease deadline (<= 30s) via PID-1 watchdog!
		poll(t, 32*time.Second, "autonomous PID-1 watchdog exit after worker crash", func() bool {
			out, err := exec.Command("docker", "inspect", "--format", "{{.State.Running}}", cid).Output()
			return err == nil && strings.TrimSpace(string(out)) == "false"
		})
		autonomousElapsed := time.Since(killedAt)
		exitOut, err := exec.Command("docker", "inspect", "--format", "{{.State.ExitCode}}", cid).Output()
		must(t, err)
		require(t, strings.TrimSpace(string(exitOut)) == "137", fmt.Sprintf("expected PID-1 watchdog exit code 137, got %s", strings.TrimSpace(string(exitOut))))

		// Controller marks job LOST at lease expiry and never relaunches!
		j := waitTerminalJob(t, ac, sub.JobID, 40*time.Second)
		require(t, j.State == "LOST" && j.ExecutionAttemptsUsed == 1, fmt.Sprintf("expected LOST with 1 attempt, got %+v", j))
		t.Logf("WorkerCrashIndependentWatchdog PASS: container=%s exited autonomously (code=137) %v after Worker kill; job=%s LOST", cid[:12], autonomousElapsed, sub.JobID)
	})
}

// TestRuntimeRecovery implements Step 8.6 RuntimeRecovery: starts an unrelated
// container, kills the Worker mid-run, restarts the Worker, and verifies
// startup reconciliation removes ONLY the owned Fabric container, leaves the
// unrelated container running untouched, preserves the shared Go image, and
// prevents duplicate launch of the crashed attempt.
func TestRuntimeRecovery(t *testing.T) {
	h := newHarness(t)
	img, _ := h.enableGoTest()
	devID := h.enroll(false)
	h.startWorker()
	ac := h.agent(callerToken)
	prof := waitGoTestProfile(t, ac, devID)
	ctx := context.Background()

	// Start an unrelated container with no Fabric labels.
	unrelatedName := fmt.Sprintf("fabric-unrelated-%d", time.Now().UnixNano())
	out, err := exec.Command("docker", "run", "-d", "--name", unrelatedName, "--network=none", img, "/bin/sleep", "120").CombinedOutput()
	if err != nil {
		t.Fatalf("start unrelated container: %v %s", err, out)
	}
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", unrelatedName).Run() })

	hangDir := t.TempDir()
	writeFiles(t, hangDir, map[string]string{
		"go.mod":      "module example.com/rec\n\ngo 1.24\n",
		"rec_test.go": "package rec\nimport (\"testing\"; \"time\")\nfunc TestRec(t *testing.T) { time.Sleep(120 * time.Second) }\n",
	})
	_, snap, _ := uploadFixture(t, ac, hangDir, "rec-u1")
	sub, err := ac.SubmitGoTest(ctx, "rec-j1", client.GoTestRequest{
		SnapshotID: snap.SnapshotID, ManifestDigest: snap.ManifestDigest, Profile: prof,
		CPUCores: 1, MemoryMiB: 512, TimeoutSeconds: 120,
	})
	must(t, err)

	poll(t, 30*time.Second, "owned container launched", func() bool {
		return len(ownedContainerIDs(h.state)) == 1
	})
	ownedBefore := ownedContainerIDs(h.state)[0]

	// Kill Worker abruptly while container + active-container journal are live!
	h.killWorker()
	_, statErr := os.Stat(filepath.Join(h.state, "active-container"))
	require(t, statErr == nil, "expected active-container journal to persist across crash")

	// Restart Worker -> startup Recover() must clean up ONLY ownedBefore, keep unrelatedName running, and never relaunch attempt A1!
	h.startWorker()
	poll(t, 20*time.Second, "worker reconciled owned container and returned READY", func() bool {
		if len(ownedContainerIDs(h.state)) != 0 {
			return false
		}
		devs, err := ac.ListDeviceInfos(ctx)
		if err != nil {
			return false
		}
		for _, d := range devs {
			if d.DeviceID == devID && d.Fresh && d.Availability == "READY" {
				return true
			}
		}
		return false
	})

	// Unrelated container MUST still be running untouched!
	unrelRunning, err := exec.Command("docker", "inspect", "--format", "{{.State.Running}}", unrelatedName).Output()
	must(t, err)
	require(t, strings.TrimSpace(string(unrelRunning)) == "true", "unrelated container was disturbed during Worker recovery")

	// Shared Go image MUST still be present!
	_, err = exec.Command("docker", "image", "inspect", img).Output()
	must(t, err)

	// Wait for original attempt to expire LOST; verify no duplicate launch occurred.
	j := waitTerminalJob(t, ac, sub.JobID, 40*time.Second)
	require(t, j.State == "LOST" && j.ExecutionAttemptsUsed == 1, fmt.Sprintf("expected LOST with 1 attempt, got %+v", j))
	logData, _ := os.ReadFile(h.workerLog)
	require(t, bytes.Count(logData, []byte("container launched")) == 0, "restarted worker must never relaunch crashed attempt")

	// Verify restarted Worker can cleanly execute a new passing job afterwards!
	passDir := t.TempDir()
	writeFiles(t, passDir, map[string]string{
		"go.mod":     "module example.com/afterrec\n\ngo 1.24\n",
		"ok_test.go": "package afterrec\nimport \"testing\"\nfunc TestOK(t *testing.T) {}\n",
	})
	_, snapOK, _ := uploadFixture(t, ac, passDir, "rec-u2")
	subOK, err := ac.SubmitGoTest(ctx, "rec-j2", client.GoTestRequest{
		SnapshotID: snapOK.SnapshotID, ManifestDigest: snapOK.ManifestDigest, Profile: prof,
		CPUCores: 1, MemoryMiB: 512, TimeoutSeconds: 90,
	})
	must(t, err)
	jOK := waitTerminalJob(t, ac, subOK.JobID, 90*time.Second)
	require(t, jOK.State == "SUCCEEDED", fmt.Sprintf("post-recovery job failed: %+v", jOK))
	t.Logf("RuntimeRecovery PASS: reconciled=%s unrelated=%s(still running) image preserved, post-recovery=%s SUCCEEDED",
		ownedBefore[:12], unrelatedName, subOK.JobID)
}

// TestOracleStep8RemoteAgentWorkflow implements Step 8.6 RemoteAgentWorkflow:
// opt-in trial submitting failing + fixed Go fixtures through Oracle Controller
// to a separate Windows Worker running hardened Linux containers, verifying both
// reports survive Oracle Controller restart.
func TestOracleStep8RemoteAgentWorkflow(t *testing.T) {
	key, release := os.Getenv("FABRIC_STEP4_SSH_KEY"), os.Getenv("FABRIC_STEP8_RELEASE")
	if key == "" || release == "" {
		t.Skip("dedicated Oracle Step 8 release opt-in required")
	}
	img := step8ImageRef(t)
	o := &oracle{t: t, key: key, release: release, host: "ubuntu@51.170.38.26", https: port(t), grpc: port(t)}
	o.tunnel(o.https, "18443")
	o.tunnel(o.grpc, "18444")
	var err error
	o.client, err = client.NewHTTP("https://"+o.https, filepath.Join(release, "ca.pem"))
	must(t, err)

	w := o.worker(t, "step8-agent", false)
	w.workerEnv = append(w.workerEnv,
		"FABRIC_INVENTORY_EXECUTABLE="+filepath.Join(release, "inventory.exe"),
		"FABRIC_GOTEST_IMAGE="+img,
		"FABRIC_WATCHDOG_EXECUTABLE="+filepath.Join(release, "watchdog"),
	)
	devID := w.enrollRemote(false)
	w.startWorker()

	ctx := context.Background()
	ac := client.NewAgentClient(o.client, w.token)
	prof := waitGoTestProfile(t, ac, devID)

	projDir := t.TempDir()
	writeFiles(t, projDir, map[string]string{
		"go.mod":  "module example.com/remotetest\n\ngo 1.24\n",
		"math.go": "package remotetest\nfunc Multiply(a, b int) int { return a + b }\n",
		"math_test.go": `package remotetest
import "testing"
func TestMultiply(t *testing.T) {
	got := Multiply(3, 4)
	if got != 12 {
		t.Fatalf("Multiply(3, 4) = %d, want 12", got)
	}
}
`,
	})
	suffix := strconv.FormatInt(time.Now().UnixNano(), 10)
	start := time.Now()
	_, snap1, _ := uploadFixture(t, ac, projDir, "oracle-s8-u1-"+suffix)
	sub1, err := ac.SubmitGoTest(ctx, "oracle-s8-j1-"+suffix, client.GoTestRequest{
		SnapshotID: snap1.SnapshotID, ManifestDigest: snap1.ManifestDigest, Profile: prof,
	})
	must(t, err)
	j1 := waitTerminalJob(t, ac, sub1.JobID, 90*time.Second)
	require(t, j1.State == "FAILED", fmt.Sprintf("expected remote J1 FAILED, got %+v", j1))

	rep1, art1, err := ac.FetchTestReport(ctx, sub1.JobID, "")
	must(t, err)
	require(t, rep1.Classification == gotest.ClassAssertionFailure && len(rep1.Failures) == 1 &&
		rep1.Failures[0].Test == "TestMultiply" && rep1.Failures[0].Expected == "12" && rep1.Failures[0].Actual == "7",
		fmt.Sprintf("unexpected remote failure report: %+v", rep1))

	// Fix locally and resubmit new snapshot.
	writeFiles(t, projDir, map[string]string{
		"math.go": "package remotetest\nfunc Multiply(a, b int) int { return a * b }\n",
	})
	_, snap2, stats2 := uploadFixture(t, ac, projDir, "oracle-s8-u2-"+suffix)
	require(t, snap2.ManifestDigest != snap1.ManifestDigest && stats2.BlobsReused >= 2, "expected distinct snapshot with blob reuse")
	sub2, err := ac.SubmitGoTest(ctx, "oracle-s8-j2-"+suffix, client.GoTestRequest{
		SnapshotID: snap2.SnapshotID, ManifestDigest: snap2.ManifestDigest, Profile: prof,
	})
	must(t, err)
	j2 := waitTerminalJob(t, ac, sub2.JobID, 90*time.Second)
	require(t, j2.State == "SUCCEEDED", fmt.Sprintf("expected remote J2 SUCCEEDED, got %+v", j2))
	elapsed := time.Since(start)

	// Shut down Worker AND restart Oracle Controller, then verify BOTH reports survive!
	w.stopWorker()
	o.remote("", "docker compose restart controller")
	o.client.Client.CloseIdleConnections()

	rep1After, _, err := ac.FetchTestReport(ctx, sub1.JobID, "")
	must(t, err)
	rep2After, art2, err := ac.FetchTestReport(ctx, sub2.JobID, "")
	must(t, err)
	require(t, rep1After.Classification == gotest.ClassAssertionFailure && rep2After.Classification == gotest.ClassPassed,
		fmt.Sprintf("reports did not survive Controller restart: r1=%s r2=%s", rep1After.Classification, rep2After.Classification))

	vOut := o.remote("", "docker compose exec -T controller /controller verify-storage")
	t.Logf("RemoteAgentWorkflow PASS: device=%s J1=%s(FAIL art=%s) J2=%s(PASS art=%s) S1=%s S2=%s(reused=%d) total=%v verify=%s",
		devID, sub1.JobID, art1.ArtifactID, sub2.JobID, art2.ArtifactID, snap1.SnapshotID, snap2.SnapshotID, stats2.BlobsReused, elapsed, vOut)
}
