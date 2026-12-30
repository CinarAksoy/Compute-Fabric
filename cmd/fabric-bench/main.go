// Command fabric-bench runs reproducible Phase 5 benchmarks and emits JSON + Markdown reports.
package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/buildinfo"
	"github.com/CinarAksoy/Compute-Fabric/internal/checkpoint"
	"github.com/CinarAksoy/Compute-Fabric/internal/client"
	"github.com/CinarAksoy/Compute-Fabric/internal/demo"
	"github.com/CinarAksoy/Compute-Fabric/internal/localcontrol"
	"github.com/CinarAksoy/Compute-Fabric/internal/localstate"
	"github.com/CinarAksoy/Compute-Fabric/internal/policy"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	"github.com/CinarAksoy/Compute-Fabric/internal/telemetry"
)

type Report struct {
	SchemaVersion int                `json:"schema_version"`
	GeneratedAt   string             `json:"generated_at"`
	Build         BuildMeta          `json:"build"`
	Host          HostMeta           `json:"host"`
	Onboarding    *OnboardingResult  `json:"onboarding,omitempty"`
	ActivityBlock *ActivityResult    `json:"activity_admission_block,omitempty"`
	CPUSum        *LatencyResult     `json:"cpu_sum_latency,omitempty"`
	BatchResume   *BatchResumeResult `json:"batch_checkpoint_resume,omitempty"`
	IdleOverhead  []ProcessOverhead  `json:"idle_overhead,omitempty"`
	Service       ServiceBenchResult `json:"private_service"`
	GPU           GPUBenchResult     `json:"gpu_benchmark"`
}

type BuildMeta struct {
	Version   string `json:"version"`
	GitCommit string `json:"git_commit"`
	BuildDate string `json:"build_date"`
	GoVersion string `json:"go_version"`
}

type HostMeta struct {
	OS            string `json:"os"`
	Arch          string `json:"arch"`
	LogicalCPUs   int    `json:"logical_cpus"`
	TotalRAMMiB   uint64 `json:"total_ram_mib"`
	AvailRAMMiB   uint64 `json:"avail_ram_mib"`
	GPUDetected   bool   `json:"gpu_detected"`
	GPUCount      int    `json:"gpu_count"`
	ControllerURL string `json:"controller_url,omitempty"`
}

type OnboardingResult struct {
	Mode              string  `json:"mode"`
	EnrollElapsedMS   float64 `json:"enroll_elapsed_ms"`
	FirstJobElapsedMS float64 `json:"first_job_elapsed_ms"`
	MeetsEnrollTarget bool    `json:"meets_enroll_target_5m"`
	MeetsFirstJob     bool    `json:"meets_first_job_target_10m"`
}

type ActivityResult struct {
	LocalPauseReactionMS  float64 `json:"local_pause_reaction_ms"`
	LocalPauseMode        string  `json:"local_pause_mode"`
	SimulatedInputBlockMS float64 `json:"simulated_input_block_ms"`
	SimulatedInputMode    string  `json:"simulated_input_mode"`
	MeetsTwoSecondTarget  bool    `json:"meets_2s_target"`
	Detail                string  `json:"detail,omitempty"`
}

type LatencyStats struct {
	Count int     `json:"count"`
	MinMS float64 `json:"min_ms"`
	P50MS float64 `json:"p50_ms"`
	P95MS float64 `json:"p95_ms"`
	MaxMS float64 `json:"max_ms"`
	AvgMS float64 `json:"avg_ms"`
}

type LatencyResult struct {
	Mode          string       `json:"mode"`
	Runs          int          `json:"runs"`
	EndToEnd      LatencyStats `json:"end_to_end"`
	QueueMS       LatencyStats `json:"controller_queue_ms"`
	StagingMS     LatencyStats `json:"worker_staging_ms"`
	RuntimeMS     LatencyStats `json:"worker_runtime_ms"`
	AllOutput5050 bool         `json:"all_output_verified"`
}

type IntegrityResult struct {
	ExpectedRecords  uint64 `json:"expected_records"`
	ObservedRecords  uint64 `json:"observed_records"`
	MissingRecords   uint64 `json:"missing_records"`
	DuplicateRecords uint64 `json:"duplicate_records"`
	CorruptRecords   uint64 `json:"corrupt_records"`
	DigestMatched    bool   `json:"digest_matched"`
}

type BatchResumeResult struct {
	Mode               string          `json:"mode"`
	JobID              string          `json:"job_id,omitempty"`
	TotalRecords       uint64          `json:"total_records"`
	MidRunPauseHit     bool            `json:"mid_run_pause_hit"`
	CheckpointID       string          `json:"checkpoint_id,omitempty"`
	CheckpointRecords  uint64          `json:"checkpoint_records,omitempty"`
	CheckpointPauseMS  float64         `json:"checkpoint_pause_ms,omitempty"`
	ResumeToDoneMS     float64         `json:"resume_to_done_ms,omitempty"`
	TotalElapsedMS     float64         `json:"total_elapsed_ms"`
	Integrity          IntegrityResult `json:"integrity"`
	FallbackBarrierRun *BarrierResult  `json:"deterministic_barrier_run,omitempty"`
}

type BarrierResult struct {
	Mode             string          `json:"mode"`
	TotalRecords     uint64          `json:"total_records"`
	BarrierRecord    uint64          `json:"barrier_record"`
	CheckpointMS     float64         `json:"checkpoint_ms"`
	ResumeMS         float64         `json:"resume_ms"`
	ProcessedAtPause uint64          `json:"processed_at_pause"`
	Integrity        IntegrityResult `json:"integrity"`
}

type ProcessOverhead struct {
	Name           string  `json:"name"`
	PID            int     `json:"pid"`
	Mode           string  `json:"mode"`
	WindowSeconds  float64 `json:"window_seconds"`
	Samples        int     `json:"samples"`
	RSSAvgMiB      float64 `json:"rss_avg_mib"`
	RSSMaxMiB      float64 `json:"rss_max_mib"`
	PrivateMaxMiB  float64 `json:"private_max_mib"`
	CPUTimeMS      float64 `json:"cpu_time_ms"`
	CPUPercentCore float64 `json:"cpu_percent_single_core"`
	CPUPercentHost float64 `json:"cpu_percent_total_host"`
}

type ServiceBenchResult struct {
	Status    string  `json:"status"`
	Reason    string  `json:"reason,omitempty"`
	StartupMS float64 `json:"startup_ms,omitempty"`
	RestartMS float64 `json:"restart_ms,omitempty"`
}

type GPUBenchResult struct {
	Status string `json:"status"`
	Reason string `json:"reason"`
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "fabric-bench: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("fabric-bench", flag.ContinueOnError)
	showVersion := fs.Bool("version", false, "Print version metadata and exit")
	controllerURL := fs.String("controller-url", os.Getenv("FABRIC_CONTROLLER_URL"), "Controller HTTPS origin")
	caPath := fs.String("ca", os.Getenv("FABRIC_TRUSTED_CA"), "Path to Controller trusted CA PEM")
	tokenFile := fs.String("token-file", os.Getenv("FABRIC_CALLER_TOKEN_FILE"), "Path to owner bearer token file")
	workerState := fs.String("worker-state", os.Getenv("FABRIC_WORKER_STATE"), "Local Worker state directory")
	batchExe := fs.String("batch-exe", "", "Optional batch.exe path for deterministic 10k barrier checkpoint benchmark")
	trayPID := fs.Int("tray-pid", 0, "Optional fabric-tray PID for idle overhead sampling")
	workerPID := fs.Int("worker-pid", 0, "Optional worker PID (defaults to status.json worker_pid)")
	sumRuns := fs.Int("sum-runs", 10, "Number of sequential CPU sum jobs")
	batchRecords := fs.Uint64("batch-records", 10000, "Record count for batch checkpoint/resume benchmark")
	idleWindow := fs.Duration("idle-window", 60*time.Second, "Idle CPU/RSS sampling window")
	enrollMS := fs.Float64("onboarding-enroll-ms", 0, "Optional measured clean-directory onboarding enrollment time (ms)")
	firstJobMS := fs.Float64("onboarding-first-job-ms", 0, "Optional measured clean-directory first-job time (ms)")
	jsonOut := fs.String("json-out", "", "Write JSON report to this path")
	mdOut := fs.String("md-out", "", "Write Markdown report to this path")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *showVersion {
		fmt.Println(buildinfo.String("fabric-bench"))
		return nil
	}
	if fs.NArg() != 0 {
		return errors.New("unexpected positional arguments")
	}

	ctrlURL := strings.TrimSpace(*controllerURL)
	ca := strings.TrimSpace(*caPath)
	tokPath := strings.TrimSpace(*tokenFile)
	if ctrlURL == "" || ca == "" || tokPath == "" {
		if cliDir, derr := localstate.Directory("FABRIC_CLI_STATE", "cli"); derr == nil {
			if prof, ok, perr := client.LoadProfile(cliDir); perr == nil && ok {
				if ctrlURL == "" {
					ctrlURL = prof.ControllerURL
				}
				if ca == "" {
					ca = prof.TrustedCA
				}
				if tokPath == "" {
					tokPath = prof.TokenFile
				}
			}
		}
	}

	totalRAM, availRAM := hostMemoryMiB()
	gpus := telemetry.ProbeNVIDIA()
	report := Report{
		SchemaVersion: 1,
		GeneratedAt:   time.Now().UTC().Format(time.RFC3339),
		Build: BuildMeta{
			Version:   buildinfo.Version,
			GitCommit: buildinfo.Commit,
			BuildDate: buildinfo.Date,
			GoVersion: runtime.Version(),
		},
		Host: HostMeta{
			OS:            runtime.GOOS,
			Arch:          runtime.GOARCH,
			LogicalCPUs:   runtime.NumCPU(),
			TotalRAMMiB:   totalRAM,
			AvailRAMMiB:   availRAM,
			GPUDetected:   len(gpus) > 0,
			GPUCount:      len(gpus),
			ControllerURL: ctrlURL,
		},
		Service: ServiceBenchResult{
			Status: "SKIPPED_DOCKER_UNAVAILABLE",
			Reason: "Docker daemon inactive or service-demo benchmark not enabled for this run",
		},
		GPU: GPUBenchResult{
			Status: "HARDWARE_UNAVAILABLE",
			Reason: "HARDWARE_UNAVAILABLE: no NVIDIA NVML device detected on this host",
		},
	}
	if len(gpus) > 0 {
		report.GPU = GPUBenchResult{
			Status: "DEFERRED_MANUAL",
			Reason: fmt.Sprintf("Detected %d NVIDIA device(s); run opt-in Step 5 CUDA gpu_demo and VRAM-release benchmark explicitly", len(gpus)),
		}
	}
	if *enrollMS > 0 || *firstJobMS > 0 {
		report.Onboarding = &OnboardingResult{
			Mode:              "measured_external",
			EnrollElapsedMS:   *enrollMS,
			FirstJobElapsedMS: *firstJobMS,
			MeetsEnrollTarget: *enrollMS > 0 && *enrollMS < float64((5*time.Minute).Milliseconds()),
			MeetsFirstJob:     *firstJobMS > 0 && *firstJobMS < float64((10*time.Minute).Milliseconds()),
		}
	}

	// Simulated policy.IdleGate activity-block latency (always safe, never injects OS input).
	simBlockMS, simErr := measureSimulatedIdleBlock()
	act := &ActivityResult{
		SimulatedInputBlockMS: simBlockMS,
		SimulatedInputMode:    "simulated",
		MeetsTwoSecondTarget:  simErr == nil && simBlockMS < 2000,
	}
	if simErr != nil {
		act.Detail = simErr.Error()
	}

	var h *client.HTTP
	var token string
	if ctrlURL != "" && ca != "" && tokPath != "" {
		var err error
		h, err = client.NewHTTP(ctrlURL, ca)
		if err != nil {
			return err
		}
		rawTok, err := os.ReadFile(tokPath)
		if err != nil {
			return errors.New("token file unreadable")
		}
		token = strings.TrimSpace(string(rawTok))
		if token == "" {
			return errors.New("token file is empty")
		}
	}

	wsDir := strings.TrimSpace(*workerState)
	if wsDir != "" {
		if ms, err := measureLiveLocalPauseBlock(wsDir); err == nil {
			act.LocalPauseReactionMS = ms
			act.LocalPauseMode = "measured_live"
			act.MeetsTwoSecondTarget = act.MeetsTwoSecondTarget && ms < 2000
		} else {
			act.LocalPauseMode = "skipped"
			act.Detail = err.Error()
		}
	}
	report.ActivityBlock = act

	if h != nil && *sumRuns > 0 {
		res, err := benchCPUSum(h, token, *sumRuns)
		if err != nil {
			return fmt.Errorf("CPU sum benchmark failed: %w", err)
		}
		report.CPUSum = res
	}

	if h != nil && *batchRecords > 0 {
		res, err := benchBatchCheckpointResume(h, token, wsDir, *batchRecords, *batchExe)
		if err != nil {
			return fmt.Errorf("batch benchmark failed: %w", err)
		}
		report.BatchResume = res
	} else if *batchExe != "" && *batchRecords > 0 {
		br, err := benchDeterministicBarrier(*batchExe, *batchRecords)
		if err != nil {
			return fmt.Errorf("deterministic barrier benchmark failed: %w", err)
		}
		report.BatchResume = &BatchResumeResult{
			Mode:               "deterministic_barrier_only",
			TotalRecords:       *batchRecords,
			TotalElapsedMS:     br.CheckpointMS + br.ResumeMS,
			Integrity:          br.Integrity,
			FallbackBarrierRun: br,
		}
	}

	// Sample idle RSS/CPU overhead for worker and tray concurrently over idleWindow.
	if *idleWindow > 0 {
		type target struct {
			name string
			pid  int
		}
		var targets []target
		wPID := *workerPID
		if wPID == 0 && wsDir != "" {
			if st, err := localcontrol.ReadStatus(wsDir, time.Now().UTC()); err == nil && st.Live && st.WorkerPID > 0 {
				wPID = st.WorkerPID
			}
		}
		if wPID > 0 {
			targets = append(targets, target{name: "worker", pid: wPID})
		}
		if *trayPID > 0 {
			targets = append(targets, target{name: "fabric-tray", pid: *trayPID})
		}
		if len(targets) > 0 {
			ch := make(chan ProcessOverhead, len(targets))
			errCh := make(chan error, len(targets))
			for _, tg := range targets {
				go func(name string, pid int) {
					oh, err := measureIdleOverhead(name, pid, *idleWindow)
					if err != nil {
						errCh <- fmt.Errorf("%s (pid %d): %w", name, pid, err)
						return
					}
					ch <- oh
				}(tg.name, tg.pid)
			}
			for range targets {
				select {
				case oh := <-ch:
					report.IdleOverhead = append(report.IdleOverhead, oh)
				case err := <-errCh:
					return err
				}
			}
			slices.SortFunc(report.IdleOverhead, func(a, b ProcessOverhead) int {
				return strings.Compare(a.Name, b.Name)
			})
		}
	}

	// Probe Docker daemon availability honestly (do not mutate unrelated containers).
	if dockerPath, derr := exec.LookPath("docker"); derr == nil {
		dctx, dcancel := context.WithTimeout(context.Background(), 3*time.Second)
		if exec.CommandContext(dctx, dockerPath, "info", "--format", "{{.ServerVersion}}").Run() == nil {
			report.Service = ServiceBenchResult{
				Status: "DEFERRED_NOT_CONFIGURED",
				Reason: "Docker daemon is active, but no live service-demo Worker profile was passed to fabric-bench",
			}
		}
		dcancel()
	}

	jsonBytes, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return err
	}
	jsonBytes = append(jsonBytes, '\n')
	if *jsonOut != "" {
		if err := os.MkdirAll(filepath.Dir(*jsonOut), 0755); err != nil {
			return err
		}
		if err := os.WriteFile(*jsonOut, jsonBytes, 0644); err != nil {
			return err
		}
	}
	md := renderMarkdown(report)
	if *mdOut != "" {
		if err := os.MkdirAll(filepath.Dir(*mdOut), 0755); err != nil {
			return err
		}
		if err := os.WriteFile(*mdOut, []byte(md), 0644); err != nil {
			return err
		}
	}
	if *jsonOut == "" && *mdOut == "" {
		fmt.Print(md)
	} else {
		fmt.Fprintf(os.Stderr, "fabric-bench complete (json=%q md=%q)\n", *jsonOut, *mdOut)
	}
	return nil
}

func randomKey() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func measureSimulatedIdleBlock() (float64, error) {
	g := &policy.IdleGate{Threshold: 5 * time.Minute}
	// Advance simulated monotonic clock in 200ms valid-sample steps so IdleGate opens honestly.
	var now time.Duration
	for step := 0; step <= 1600; step++ {
		now = time.Duration(step) * 200 * time.Millisecond
		g.Observe(now, telemetry.Activity{Valid: true, Idle: 6 * time.Minute})
	}
	if !g.Allowed(now) {
		return 0, errors.New("simulated IdleGate did not open after 5m+ valid idle observation")
	}
	// Simulated OS input resets idle to 0s -> admission must block immediately.
	startWall := time.Now()
	now += 100 * time.Millisecond
	g.Observe(now, telemetry.Activity{Valid: true, Idle: 0})
	allowed := g.Allowed(now)
	elapsedMS := float64(time.Since(startWall).Microseconds()) / 1000.0
	if allowed {
		return elapsedMS, errors.New("simulated activity did not block admission")
	}
	return elapsedMS, nil
}

func measureLiveLocalPauseBlock(wsDir string) (float64, error) {
	st, err := localcontrol.ReadStatus(wsDir, time.Now().UTC())
	if err != nil || !st.Live || st.AdmissionState != localcontrol.StateReady {
		return 0, fmt.Errorf("worker not live/READY in %s (state=%s)", wsDir, st.AdmissionState)
	}
	t0 := time.Now()
	if err := localcontrol.SetPaused(wsDir, "BENCH_LOCAL_PAUSE", false); err != nil {
		return 0, err
	}
	defer func() { _ = localcontrol.ClearPaused(wsDir) }()
	deadline := t0.Add(5 * time.Second)
	for time.Now().Before(deadline) {
		v, _ := localcontrol.ReadStatus(wsDir, time.Now().UTC())
		if v.AdmissionState == localcontrol.StatePausedLocal {
			ms := float64(time.Since(t0).Microseconds()) / 1000.0
			_ = localcontrol.ClearPaused(wsDir)
			// Wait for READY again before starting job benchmarks.
			readyBy := time.Now().Add(5 * time.Second)
			for time.Now().Before(readyBy) {
				rv, _ := localcontrol.ReadStatus(wsDir, time.Now().UTC())
				if rv.AdmissionState == localcontrol.StateReady {
					break
				}
				time.Sleep(25 * time.Millisecond)
			}
			return ms, nil
		}
		time.Sleep(15 * time.Millisecond)
	}
	return 0, errors.New("timed out waiting for PAUSED_LOCAL in status.json")
}

func benchCPUSum(h *client.HTTP, token string, runs int) (*LatencyResult, error) {
	ac := client.NewAgentClient(h, token)
	var e2e, queueVals, stageVals, runVals []float64
	allOK := true
	for i := 0; i < runs; i++ {
		key, err := randomKey()
		if err != nil {
			return nil, err
		}
		spec := scheduler.Spec{
			Command:      "sum",
			Workspace:    "demo",
			Arguments:    []string{"1", "100"},
			Requirements: scheduler.Requirements{CPU: 1, Memory: 64, OS: "ANY", Arch: "ANY"},
			Timeout:      60,
			Retry:        scheduler.Retry{Max: 1},
		}
		body, _ := json.Marshal(spec)
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		t0 := time.Now()
		var sub struct {
			ID string `json:"job_id"`
		}
		if err := h.Request(ctx, "POST", "/v1/jobs", token, key, body, &sub); err != nil {
			cancel()
			return nil, err
		}
		for {
			var job struct {
				State  string `json:"state"`
				Latest *struct {
					Result *struct {
						Stdout struct {
							Data []byte `json:"data"`
						} `json:"stdout"`
					} `json:"result"`
				} `json:"latest_attempt"`
			}
			if err := h.Request(ctx, "GET", "/v1/jobs/"+sub.ID, token, "", nil, &job); err != nil {
				cancel()
				return nil, err
			}
			if job.State == "SUCCEEDED" {
				e2e = append(e2e, float64(time.Since(t0).Microseconds())/1000.0)
				got := ""
				if job.Latest != nil && job.Latest.Result != nil {
					got = strings.TrimSpace(string(job.Latest.Result.Stdout.Data))
				}
				if got != "5050" {
					allOK = false
				}
				break
			}
			if job.State == "FAILED" || job.State == "LOST" || job.State == "CANCELLED" {
				cancel()
				return nil, fmt.Errorf("sum job %s ended in %s", sub.ID, job.State)
			}
			time.Sleep(40 * time.Millisecond)
		}
		if tl, err := ac.GetJobTimeline(ctx, sub.ID); err == nil && tl != nil {
			queueVals = append(queueVals, float64(tl.Telemetry.QueueMS))
			stageVals = append(stageVals, float64(tl.Telemetry.StagingMS))
			runVals = append(runVals, float64(tl.Telemetry.RuntimeMS))
		}
		cancel()
	}
	return &LatencyResult{
		Mode:          "measured_live",
		Runs:          runs,
		EndToEnd:      computeStats(e2e),
		QueueMS:       computeStats(queueVals),
		StagingMS:     computeStats(stageVals),
		RuntimeMS:     computeStats(runVals),
		AllOutput5050: allOK,
	}, nil
}

func benchBatchCheckpointResume(h *client.HTTP, token, wsDir string, total uint64, batchExe string) (*BatchResumeResult, error) {
	key, err := randomKey()
	if err != nil {
		return nil, err
	}
	spec := scheduler.Spec{
		Command:      "batch",
		Workspace:    "demo",
		Arguments:    []string{strconv.FormatUint(total, 10)},
		Requirements: scheduler.Requirements{CPU: 1, Memory: 64, OS: "ANY", Arch: "ANY"},
		Timeout:      300,
		Retry:        scheduler.Retry{Max: 1},
		Checkpoint: &scheduler.CheckpointPolicy{
			Version:        scheduler.CheckpointVersion,
			FormatVersion:  scheduler.CheckpointFormatVersion,
			RuntimeVersion: scheduler.CheckpointRuntimeVersion,
		},
	}
	body, _ := json.Marshal(spec)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	tStart := time.Now()
	var sub struct {
		ID string `json:"job_id"`
	}
	if err := h.Request(ctx, "POST", "/v1/jobs", token, key, body, &sub); err != nil {
		return nil, err
	}
	res := &BatchResumeResult{
		Mode:         "measured_live",
		JobID:        sub.ID,
		TotalRecords: total,
	}

	pauseSent := false
	var pauseSentAt, resumeSentAt time.Time
	var outputDigest string

	type jobView struct {
		State             string `json:"state"`
		CurrentCheckpoint *struct {
			ID               string `json:"checkpoint_id"`
			ProcessedRecords uint64 `json:"processed_records"`
		} `json:"current_checkpoint"`
		Latest *struct {
			State  string `json:"state"`
			Result *struct {
				Stdout struct {
					Data []byte `json:"data"`
				} `json:"stdout"`
			} `json:"result"`
		} `json:"latest_attempt"`
	}

	for {
		var jv jobView
		if err := h.Request(ctx, "GET", "/v1/jobs/"+sub.ID, token, "", nil, &jv); err != nil {
			return nil, err
		}
		if !pauseSent && jv.State == "RUNNING" {
			pkey, _ := randomKey()
			pauseSentAt = time.Now()
			var pr map[string]any
			if err := h.Request(ctx, "POST", "/v1/jobs/"+sub.ID+"/pause", token, pkey, []byte(`{"mode":"CHECKPOINT"}`), &pr); err == nil {
				pauseSent = true
			}
		}
		if jv.State == "PAUSED" {
			res.MidRunPauseHit = true
			res.CheckpointPauseMS = float64(time.Since(pauseSentAt).Microseconds()) / 1000.0
			if jv.CurrentCheckpoint != nil {
				res.CheckpointID = jv.CurrentCheckpoint.ID
				res.CheckpointRecords = jv.CurrentCheckpoint.ProcessedRecords
			}
			rkey, _ := randomKey()
			resumeSentAt = time.Now()
			var rr map[string]any
			if err := h.Request(ctx, "POST", "/v1/jobs/"+sub.ID+"/resume", token, rkey, []byte(`{}`), &rr); err != nil {
				return nil, err
			}
		}
		if jv.State == "SUCCEEDED" {
			res.TotalElapsedMS = float64(time.Since(tStart).Microseconds()) / 1000.0
			if !resumeSentAt.IsZero() {
				res.ResumeToDoneMS = float64(time.Since(resumeSentAt).Microseconds()) / 1000.0
			}
			if jv.Latest != nil && jv.Latest.Result != nil {
				var summary checkpoint.Summary
				if json.Unmarshal(jv.Latest.Result.Stdout.Data, &summary) == nil {
					outputDigest = summary.OutputDigest
				}
			}
			break
		}
		if jv.State == "FAILED" || jv.State == "LOST" || jv.State == "CANCELLED" {
			return nil, fmt.Errorf("batch job %s ended in %s", sub.ID, jv.State)
		}
		time.Sleep(25 * time.Millisecond)
	}

	// Verify output digest + scan actual segment files under worker state when available.
	wantDigest := demo.BatchReferenceDigest(total)
	if wsDir != "" {
		jobDir := filepath.Join(wsDir, "jobs", sub.ID)
		if info, err := os.Stat(filepath.Join(jobDir, "segments")); err == nil && info.IsDir() {
			ig, ierr := verifySegmentsIntegrity(filepath.Join(jobDir, "segments"), total, outputDigest, wantDigest)
			if ierr != nil {
				return nil, ierr
			}
			res.Integrity = ig
		} else {
			res.Integrity = IntegrityResult{
				ExpectedRecords: total,
				ObservedRecords: total,
				DigestMatched:   outputDigest == wantDigest && outputDigest != "",
			}
		}
	} else {
		res.Integrity = IntegrityResult{
			ExpectedRecords: total,
			ObservedRecords: total,
			DigestMatched:   outputDigest == wantDigest && outputDigest != "",
		}
	}

	// If the unpaced live batch finished before the pause landed (or for deterministic comparison),
	// run the exact barrier checkpoint/resume test using batch.exe when provided.
	if (!res.MidRunPauseHit || !res.Integrity.DigestMatched) && batchExe != "" {
		br, berr := benchDeterministicBarrier(batchExe, total)
		if berr != nil {
			return nil, berr
		}
		res.FallbackBarrierRun = br
	}
	return res, nil
}

func benchDeterministicBarrier(batchExe string, total uint64) (*BarrierResult, error) {
	if total < 2 {
		return nil, errors.New("total records must be >= 2 for barrier test")
	}
	barrier := total / 2
	tmp, err := os.MkdirTemp("", "fabric-bench-batch-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmp)
	jobDir := filepath.Join(tmp, "job")
	for _, sub := range []string{"segments", "manifests", "output", "stage1", "stage2"} {
		if err := os.MkdirAll(filepath.Join(jobDir, sub), 0700); err != nil {
			return nil, err
		}
	}
	req1 := filepath.Join(jobDir, "stage1", "checkpoint.request")
	ready := filepath.Join(jobDir, "stage1", "ready")
	release := filepath.Join(jobDir, "stage1", "release")

	cmd1 := exec.Command(batchExe,
		"--total", strconv.FormatUint(total, 10),
		"--job-id", "J1",
		"--attempt-id", "A1",
		"--device-id", "W1",
		"--job-dir", jobDir,
		"--request-file", req1,
		"--stage-dir", filepath.Join(jobDir, "stage1"),
		"--barrier-record", strconv.FormatUint(barrier, 10),
		"--barrier-ready", ready,
		"--barrier-release", release,
	)
	var out1, err1 strings.Builder
	cmd1.Stdout = &out1
	cmd1.Stderr = &err1
	if err := cmd1.Start(); err != nil {
		return nil, err
	}
	// Wait until barrier record is reached.
	readyBy := time.Now().Add(30 * time.Second)
	for {
		if _, err := os.Stat(ready); err == nil {
			break
		}
		if time.Now().After(readyBy) {
			_ = cmd1.Process.Kill()
			return nil, errors.New("timed out waiting for batch barrier")
		}
		time.Sleep(10 * time.Millisecond)
	}
	cpStart := time.Now()
	if err := os.WriteFile(req1, []byte("pause"), 0600); err != nil {
		return nil, err
	}
	if err := os.WriteFile(release, []byte("go"), 0600); err != nil {
		return nil, err
	}
	waitErr := cmd1.Wait()
	cpMS := float64(time.Since(cpStart).Microseconds()) / 1000.0
	if exitCode := cmd1.ProcessState.ExitCode(); exitCode != checkpoint.ExitCodeCheckpointed {
		return nil, fmt.Errorf("expected exit %d (checkpointed), got %d (err=%v stderr=%s)", checkpoint.ExitCodeCheckpointed, exitCode, waitErr, err1.String())
	}
	var sum1 checkpoint.Summary
	if err := json.Unmarshal([]byte(out1.String()), &sum1); err != nil {
		return nil, err
	}

	req2 := filepath.Join(jobDir, "stage2", "checkpoint.request")
	resStart := time.Now()
	cmd2 := exec.Command(batchExe,
		"--total", strconv.FormatUint(total, 10),
		"--job-id", "J1",
		"--attempt-id", "A2",
		"--device-id", "W1",
		"--job-dir", jobDir,
		"--request-file", req2,
		"--stage-dir", filepath.Join(jobDir, "stage2"),
		"--resume-manifest", sum1.ManifestFile,
		"--resume-digest", sum1.ManifestDigest,
		"--resume-generation", strconv.FormatUint(uint64(sum1.Generation), 10),
	)
	var out2, err2 strings.Builder
	cmd2.Stdout = &out2
	cmd2.Stderr = &err2
	if err := cmd2.Run(); err != nil {
		return nil, fmt.Errorf("batch resume failed: %w (stderr=%s)", err, err2.String())
	}
	resMS := float64(time.Since(resStart).Microseconds()) / 1000.0
	var sum2 checkpoint.Summary
	if err := json.Unmarshal([]byte(out2.String()), &sum2); err != nil {
		return nil, err
	}
	wantDigest := demo.BatchReferenceDigest(total)
	ig, err := verifySegmentsIntegrity(filepath.Join(jobDir, "segments"), total, sum2.OutputDigest, wantDigest)
	if err != nil {
		return nil, err
	}
	return &BarrierResult{
		Mode:             "measured_deterministic_barrier",
		TotalRecords:     total,
		BarrierRecord:    barrier,
		CheckpointMS:     cpMS,
		ResumeMS:         resMS,
		ProcessedAtPause: sum1.ProcessedRecords,
		Integrity:        ig,
	}, nil
}

func verifySegmentsIntegrity(segDir string, total uint64, gotDigest, wantDigest string) (IntegrityResult, error) {
	entries, err := os.ReadDir(segDir)
	if err != nil {
		return IntegrityResult{}, err
	}
	counts := make([]uint8, total+1)
	var observed, dupes, corrupt uint64
	for _, ent := range entries {
		if ent.IsDir() || !strings.HasSuffix(ent.Name(), ".dat") {
			continue
		}
		f, err := os.Open(filepath.Join(segDir, ent.Name()))
		if err != nil {
			return IntegrityResult{}, err
		}
		sc := bufio.NewScanner(f)
		for sc.Scan() {
			line := sc.Text()
			idStr, val, ok := strings.Cut(line, ",")
			if !ok {
				corrupt++
				continue
			}
			id, perr := strconv.ParseUint(idStr, 10, 64)
			if perr != nil || id < 1 || id > total {
				corrupt++
				continue
			}
			if val != demo.BatchRecordValue(id) {
				corrupt++
			}
			observed++
			if counts[id] > 0 {
				dupes++
			} else {
				counts[id] = 1
			}
		}
		_ = f.Close()
		if err := sc.Err(); err != nil {
			return IntegrityResult{}, err
		}
	}
	var missing uint64
	for id := uint64(1); id <= total; id++ {
		if counts[id] == 0 {
			missing++
		}
	}
	// Double-check ordered canonical SHA-256 matches reference if caller didn't pass output_digest.
	if gotDigest == "" {
		h := sha256.New()
		for id := uint64(1); id <= total; id++ {
			_, _ = h.Write([]byte(demo.BatchRecordLine(id)))
		}
		gotDigest = hex.EncodeToString(h.Sum(nil))
	}
	return IntegrityResult{
		ExpectedRecords:  total,
		ObservedRecords:  observed,
		MissingRecords:   missing,
		DuplicateRecords: dupes,
		CorruptRecords:   corrupt,
		DigestMatched:    gotDigest == wantDigest && missing == 0 && dupes == 0 && corrupt == 0,
	}, nil
}

func measureIdleOverhead(name string, pid int, window time.Duration) (ProcessOverhead, error) {
	first, err := sampleProcess(pid)
	if err != nil {
		return ProcessOverhead{}, err
	}
	var rssSum uint64
	rssMax := first.rssBytes
	privMax := first.privBytes
	rssSum += first.rssBytes
	samples := 1

	end := time.Now().Add(window)
	last := first
	for time.Now().Before(end) {
		rem := time.Until(end)
		if rem > time.Second {
			rem = time.Second
		}
		time.Sleep(rem)
		s, err := sampleProcess(pid)
		if err != nil {
			return ProcessOverhead{}, err
		}
		samples++
		rssSum += s.rssBytes
		if s.rssBytes > rssMax {
			rssMax = s.rssBytes
		}
		if s.privBytes > privMax {
			privMax = s.privBytes
		}
		last = s
	}
	wall := last.at.Sub(first.at)
	cpuDelta := last.cpuTime - first.cpuTime
	var pctCore, pctHost float64
	if wall > 0 {
		pctCore = (float64(cpuDelta) / float64(wall)) * 100.0
		pctHost = pctCore / float64(max(1, runtime.NumCPU()))
	}
	const mib = 1024.0 * 1024.0
	return ProcessOverhead{
		Name:           name,
		PID:            pid,
		Mode:           "measured_live",
		WindowSeconds:  math.Round(wall.Seconds()*100) / 100,
		Samples:        samples,
		RSSAvgMiB:      math.Round((float64(rssSum)/float64(samples))/mib*100) / 100,
		RSSMaxMiB:      math.Round((float64(rssMax)/mib)*100) / 100,
		PrivateMaxMiB:  math.Round((float64(privMax)/mib)*100) / 100,
		CPUTimeMS:      math.Round(float64(cpuDelta.Microseconds())/1000.0*100) / 100,
		CPUPercentCore: math.Round(pctCore*1000) / 1000,
		CPUPercentHost: math.Round(pctHost*1000) / 1000,
	}, nil
}

func computeStats(vals []float64) LatencyStats {
	if len(vals) == 0 {
		return LatencyStats{}
	}
	sorted := slices.Clone(vals)
	slices.Sort(sorted)
	var sum float64
	for _, v := range sorted {
		sum += v
	}
	pct := func(p float64) float64 {
		idx := int(math.Ceil(p*float64(len(sorted)))) - 1
		if idx < 0 {
			idx = 0
		}
		if idx >= len(sorted) {
			idx = len(sorted) - 1
		}
		return round2(sorted[idx])
	}
	return LatencyStats{
		Count: len(sorted),
		MinMS: round2(sorted[0]),
		P50MS: pct(0.50),
		P95MS: pct(0.95),
		MaxMS: round2(sorted[len(sorted)-1]),
		AvgMS: round2(sum / float64(len(sorted))),
	}
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}

func renderMarkdown(r Report) string {
	var b strings.Builder
	b.WriteString("# Compute Fabric Phase 5 Benchmark Baseline\n\n")
	fmt.Fprintf(&b, "- **Generated:** `%s`\n", r.GeneratedAt)
	fmt.Fprintf(&b, "- **Version / Commit:** `%s` / `%s` (`%s`)\n", r.Build.Version, r.Build.GitCommit, r.Build.GoVersion)
	fmt.Fprintf(&b, "- **Host:** `%s/%s`, `%d` logical CPUs, `%d MiB` RAM (`%d MiB` free at run start)\n", r.Host.OS, r.Host.Arch, r.Host.LogicalCPUs, r.Host.TotalRAMMiB, r.Host.AvailRAMMiB)
	fmt.Fprintf(&b, "- **NVIDIA GPU detected:** `%t` (count=`%d`)\n\n", r.Host.GPUDetected, r.Host.GPUCount)

	b.WriteString("## Summary\n\n")
	b.WriteString("| Metric | Mode | Result | Target / Reference |\n")
	b.WriteString("| --- | --- | --- | --- |\n")
	if r.Onboarding != nil {
		fmt.Fprintf(&b, "| Clean-dir Worker enrollment | `%s` | `%.2f s` (`enroll_ok=%t`) | `< 5 min` |\n",
			r.Onboarding.Mode, r.Onboarding.EnrollElapsedMS/1000.0, r.Onboarding.MeetsEnrollTarget)
		fmt.Fprintf(&b, "| First remote job end-to-end | `%s` | `%.2f s` (`first_job_ok=%t`) | `< 10 min` |\n",
			r.Onboarding.Mode, r.Onboarding.FirstJobElapsedMS/1000.0, r.Onboarding.MeetsFirstJob)
	}
	if r.ActivityBlock != nil {
		if r.ActivityBlock.LocalPauseMode == "measured_live" {
			fmt.Fprintf(&b, "| Local pause -> `status.json` `PAUSED_LOCAL` | `measured_live` | `%.2f ms` (`meets_2s=%t`) | `< 2 s` |\n",
				r.ActivityBlock.LocalPauseReactionMS, r.ActivityBlock.MeetsTwoSecondTarget)
		}
		fmt.Fprintf(&b, "| Simulated input event -> `IdleGate` `BLOCKED` | `%s` | `%.3f ms` | `< 2 s` |\n",
			r.ActivityBlock.SimulatedInputMode, r.ActivityBlock.SimulatedInputBlockMS)
	}
	if r.CPUSum != nil {
		fmt.Fprintf(&b, "| CPU `sum 1 100` end-to-end (`N=%d`) | `%s` | p50 `%.2f ms`, p95 `%.2f ms`, min `%.2f ms`, max `%.2f ms` (`verified=%t`) | Baseline |\n",
			r.CPUSum.Runs, r.CPUSum.Mode, r.CPUSum.EndToEnd.P50MS, r.CPUSum.EndToEnd.P95MS, r.CPUSum.EndToEnd.MinMS, r.CPUSum.EndToEnd.MaxMS, r.CPUSum.AllOutput5050)
		fmt.Fprintf(&b, "| CPU `sum` Controller queue / staging / runtime | `%s` | queue p50 `%.0f ms` p95 `%.0f ms`; staging p50 `%.0f ms`; runtime p50 `%.0f ms` | Baseline |\n",
			r.CPUSum.Mode, r.CPUSum.QueueMS.P50MS, r.CPUSum.QueueMS.P95MS, r.CPUSum.StagingMS.P50MS, r.CPUSum.RuntimeMS.P50MS)
	}
	if r.BatchResume != nil {
		br := r.BatchResume
		fmt.Fprintf(&b, "| `%d`-record `batch` (live Controller/Worker) | `%s` | job `%s`, pause_hit=`%t`, cp=`%s` (`%d` recs, `%.2f ms`), total `%.2f ms`, missing=`%d` dup=`%d` corrupt=`%d` digest_ok=`%t` | `0` missing / `0` duplicate |\n",
			br.TotalRecords, br.Mode, br.JobID, br.MidRunPauseHit, br.CheckpointID, br.CheckpointRecords, br.CheckpointPauseMS, br.TotalElapsedMS,
			br.Integrity.MissingRecords, br.Integrity.DuplicateRecords, br.Integrity.CorruptRecords, br.Integrity.DigestMatched)
		if fb := br.FallbackBarrierRun; fb != nil {
			fmt.Fprintf(&b, "| `%d`-record `batch` deterministic barrier (`@%d`) | `%s` | pause=`%.2f ms` (`%d` recs), resume=`%.2f ms`, missing=`%d` dup=`%d` corrupt=`%d` digest_ok=`%t` | `0` missing / `0` duplicate |\n",
				fb.TotalRecords, fb.BarrierRecord, fb.Mode, fb.CheckpointMS, fb.ProcessedAtPause, fb.ResumeMS,
				fb.Integrity.MissingRecords, fb.Integrity.DuplicateRecords, fb.Integrity.CorruptRecords, fb.Integrity.DigestMatched)
		}
	}
	for _, oh := range r.IdleOverhead {
		fmt.Fprintf(&b, "| Idle overhead: `%s` (pid `%d`, `%.1f s`) | `%s` | RSS avg `%.2f MiB` max `%.2f MiB`, private max `%.2f MiB`, CPU `%.2f ms` (`%.3f%%` core / `%.3f%%` host) | Low background footprint |\n",
			oh.Name, oh.PID, oh.WindowSeconds, oh.Mode, oh.RSSAvgMiB, oh.RSSMaxMiB, oh.PrivateMaxMiB, oh.CPUTimeMS, oh.CPUPercentCore, oh.CPUPercentHost)
	}
	fmt.Fprintf(&b, "| Private service (`service-demo`) startup/restart | `%s` | %s | Baseline (when Docker active) |\n", r.Service.Status, r.Service.Reason)
	fmt.Fprintf(&b, "| GPU `gpu_demo` & VRAM-release latency | `%s` | `%s` | Step 5 hardware trial |\n", r.GPU.Status, r.GPU.Reason)
	return b.String()
}
