package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/client"
	"github.com/CinarAksoy/Compute-Fabric/internal/localcontrol"
	"github.com/CinarAksoy/Compute-Fabric/internal/localstate"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	"github.com/CinarAksoy/Compute-Fabric/internal/telemetry"
)

var validDeviceNameRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9 _.-]{0,63}$`)

type workerLaunchConfig struct {
	Version             int    `json:"version"`
	ControllerURL       string `json:"controller_url"`
	GRPCAddress         string `json:"grpc_address"`
	TrustedCA           string `json:"trusted_ca"`
	DeviceName          string `json:"device_name"`
	DeviceID            string `json:"device_id,omitempty"`
	Profile             string `json:"profile"`
	IdleOnly            bool   `json:"idle_only"`
	IdleThreshold       string `json:"idle_threshold,omitempty"`
	WorkerStateDir      string `json:"worker_state_dir"`
	DemoWorkspace       string `json:"demo_workspace"`
	SumExecutable       string `json:"sum_executable"`
	BatchExecutable     string `json:"batch_executable,omitempty"`
	InventoryExecutable string `json:"inventory_executable,omitempty"`
	GPUExecutable       string `json:"gpu_executable,omitempty"`
	WatchdogExecutable  string `json:"watchdog_executable,omitempty"`
	UpdatedAt           string `json:"updated_at"`
}

func runInit(args []string, in io.Reader, out, errOut io.Writer) error {
	if len(args) == 0 || args[0] == "help" || args[0] == "-h" || args[0] == "--help" {
		fmt.Fprintln(out, "fabric init client [--controller-url URL] [--ca PATH] [--token-stdin] [--smoke-test] [--yes]")
		fmt.Fprintln(out, "fabric init worker [--controller-url URL] [--grpc-address HOST:PORT] [--ca PATH] [--device-name NAME] [--profile personal|server] [--idle-threshold 5m] [--bin-dir DIR] [--worker-state DIR] [--demo-workspace DIR] [--token-stdin] [--no-start] [--start-tray] [--wait-ready 30s] [--replace] [--yes]")
		return nil
	}
	switch args[0] {
	case "client":
		return runInitClient(args[1:], in, out, errOut)
	case "worker":
		return runInitWorker(args[1:], in, out, errOut)
	default:
		return fmt.Errorf("%w: fabric init <client|worker>", errUsage)
	}
}

func promptLine(br *bufio.Reader, out io.Writer, label, defaultVal string) (string, error) {
	if defaultVal != "" {
		fmt.Fprintf(out, "%s [%s]: ", label, defaultVal)
	} else {
		fmt.Fprintf(out, "%s: ", label)
	}
	line, err := br.ReadString('\n')
	if err != nil && err != io.EOF {
		return "", err
	}
	val := strings.TrimSpace(line)
	if val == "" {
		return defaultVal, nil
	}
	return val, nil
}

func promptYesNo(br *bufio.Reader, out io.Writer, label string, defaultYes bool) (bool, error) {
	suffix := "[y/N]"
	if defaultYes {
		suffix = "[Y/n]"
	}
	fmt.Fprintf(out, "%s %s: ", label, suffix)
	line, err := br.ReadString('\n')
	if err != nil && err != io.EOF {
		return false, err
	}
	ans := strings.ToLower(strings.TrimSpace(line))
	if ans == "" {
		return defaultYes, nil
	}
	return ans == "y" || ans == "yes", nil
}

func runInitClient(args []string, in io.Reader, out, errOut io.Writer) error {
	start := time.Now()
	fs := flag.NewFlagSet("fabric init client", flag.ContinueOnError)
	fs.SetOutput(errOut)
	controllerURL := fs.String("controller-url", "", "Controller HTTPS origin (e.g. https://127.0.0.1:8443)")
	caPath := fs.String("ca", "", "Path to Controller trusted CA PEM certificate")
	tokenStdin := fs.Bool("token-stdin", false, "Read owner bearer token from stdin (never pass tokens as CLI flags)")
	smokeTest := fs.Bool("smoke-test", false, "Run a remote 'sum 1 100' smoke job after saving profile")
	yes := fs.Bool("yes", false, "Skip interactive confirmation prompts")
	if err := fs.Parse(args); err != nil {
		return fmt.Errorf("%w: %v", errUsage, err)
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("%w: unexpected positional arguments", errUsage)
	}

	br := bufio.NewReader(in)
	fIn, isFile := in.(*os.File)
	interactive := isFile && isTerminalFile(fIn)

	urlVal := strings.TrimSpace(*controllerURL)
	if urlVal == "" && interactive {
		var err error
		urlVal, err = promptLine(br, out, "Controller HTTPS URL", "https://127.0.0.1:8443")
		if err != nil {
			return err
		}
	}
	origin, err := client.ValidateControllerOrigin(urlVal)
	if err != nil {
		return fmt.Errorf("%w: %v", errUsage, err)
	}

	caVal := strings.TrimSpace(*caPath)
	if caVal == "" && interactive {
		var err error
		caVal, err = promptLine(br, out, "Controller CA certificate path", "")
		if err != nil {
			return err
		}
	}
	if caVal == "" || !filepath.IsAbs(caVal) {
		abs, aerr := filepath.Abs(caVal)
		if caVal == "" || aerr != nil {
			return fmt.Errorf("%w: valid CA certificate path required", errUsage)
		}
		caVal = abs
	}
	caVal = filepath.Clean(caVal)

	fps, err := client.CAFingerprints(caVal)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Controller: %s\n", origin)
	for i, fp := range fps {
		fmt.Fprintf(out, "CA cert #%d SHA-256: %s\n", i+1, fp)
	}
	if !*yes && interactive {
		ok, err := promptYesNo(br, out, "Trust this CA fingerprint?", false)
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("aborted: CA fingerprint not confirmed")
		}
	}

	h, err := client.NewHTTP(origin, caVal)
	if err != nil {
		return err
	}

	var token string
	switch {
	case *tokenStdin:
		line, rerr := bufio.NewReader(io.LimitReader(in, 4096)).ReadString('\n')
		if rerr != nil && rerr != io.EOF {
			return errors.New("failed reading bearer token from stdin")
		}
		token = strings.TrimSpace(line)
	case interactive:
		var rerr error
		token, rerr = readSecretLine(in, out, "Owner bearer token (hidden input): ")
		if rerr != nil {
			return errors.New("failed reading bearer token")
		}
	default:
		return fmt.Errorf("%w: pass --token-stdin when running non-interactively", errUsage)
	}
	if token == "" || strings.ContainsAny(token, " \t\r\n") {
		return errors.New("bearer token must be non-empty without whitespace")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var devResp struct {
		Devices []json.RawMessage `json:"devices"`
	}
	if err := h.Request(ctx, "GET", "/v1/devices", token, "", nil, &devResp); err != nil {
		return fmt.Errorf("Controller verification failed (credentials not saved): %w", err)
	}

	cliDir, err := localstate.Directory("FABRIC_CLI_STATE", "cli")
	if err != nil {
		return err
	}
	tokPath, err := client.SaveTokenFile(cliDir, token)
	if err != nil {
		return err
	}
	prof := client.Profile{
		Version:       client.ProfileVersion,
		ControllerURL: origin,
		TrustedCA:     caVal,
		TokenFile:     tokPath,
	}
	if err := client.SaveProfile(cliDir, prof); err != nil {
		return err
	}
	fmt.Fprintf(out, "Client authenticated (%d devices visible).\n", len(devResp.Devices))
	fmt.Fprintf(out, "Saved non-secret profile: %s\n", filepath.Join(cliDir, client.ProfileFileName))
	fmt.Fprintf(out, "Saved ACL-protected token file: %s\n", tokPath)

	runSmoke := *smokeTest
	if !runSmoke && !*yes && interactive && len(devResp.Devices) > 0 {
		var perr error
		runSmoke, perr = promptYesNo(br, out, "Run smoke job 'sum 1 100' now?", true)
		if perr != nil {
			return perr
		}
	}
	if runSmoke {
		jobID, sumOut, serr := runSmokeSumJob(h, token)
		if serr != nil {
			return fmt.Errorf("smoke test failed: %w", serr)
		}
		fmt.Fprintf(out, "Smoke job %s SUCCEEDED (output=%s).\n", jobID, sumOut)
	}
	fmt.Fprintf(out, "Client onboarding completed in %s.\n", time.Since(start).Round(time.Millisecond))
	return nil
}

func runSmokeSumJob(h *client.HTTP, token string) (string, string, error) {
	key, err := randomKey()
	if err != nil {
		return "", "", err
	}
	spec := scheduler.Spec{
		Command:      "sum",
		Workspace:    "demo",
		Arguments:    []string{"1", "100"},
		Requirements: scheduler.Requirements{CPU: 1, Memory: 64, OS: "ANY", Arch: "ANY"},
		Timeout:      60,
		Retry:        scheduler.Retry{Max: 1},
	}
	body, err := json.Marshal(spec)
	if err != nil {
		return "", "", err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var sub struct {
		ID string `json:"job_id"`
	}
	if err := h.Request(ctx, "POST", "/v1/jobs", token, key, body, &sub); err != nil {
		return "", "", err
	}
	for {
		var job struct {
			State  string   `json:"state"`
			Latest *attempt `json:"latest_attempt"`
		}
		if err := h.Request(ctx, "GET", "/v1/jobs/"+sub.ID, token, "", nil, &job); err != nil {
			return sub.ID, "", err
		}
		switch job.State {
		case "SUCCEEDED":
			got := ""
			if job.Latest != nil && job.Latest.Result != nil {
				got = strings.TrimSpace(string(job.Latest.Result.Stdout.Data))
			}
			if got != "5050" {
				return sub.ID, got, fmt.Errorf("unexpected sum output %q (expected 5050)", got)
			}
			return sub.ID, got, nil
		case "FAILED", "LOST", "CANCELLED":
			return sub.ID, "", fmt.Errorf("smoke job %s ended in %s", sub.ID, job.State)
		}
		select {
		case <-ctx.Done():
			return sub.ID, "", errors.New("timed out waiting for smoke job completion")
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func exeName(base string) string {
	if runtime.GOOS == "windows" {
		return base + ".exe"
	}
	return base
}

func sanitizeDeviceName(raw string) string {
	raw = strings.TrimSpace(raw)
	var b strings.Builder
	for _, r := range raw {
		if (r >= 'A' && r <= 'Z') || (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == ' ' || r == '_' || r == '.' || r == '-' {
			b.WriteRune(r)
		}
	}
	s := strings.TrimSpace(b.String())
	if len(s) > 64 {
		s = s[:64]
	}
	if s == "" || !validDeviceNameRe.MatchString(s) {
		return "fabric-worker"
	}
	return s
}

func runInitWorker(args []string, in io.Reader, out, errOut io.Writer) error {
	start := time.Now()
	fs := flag.NewFlagSet("fabric init worker", flag.ContinueOnError)
	fs.SetOutput(errOut)
	controllerURL := fs.String("controller-url", "", "Controller HTTPS origin")
	grpcAddr := fs.String("grpc-address", "", "Controller gRPC host:port")
	caPath := fs.String("ca", "", "Path to Controller trusted CA PEM certificate")
	deviceName := fs.String("device-name", "", "Device display name")
	profile := fs.String("profile", "personal", "Owner policy preset: personal (idle-only, 5m) or server (always-on)")
	idleThreshold := fs.String("idle-threshold", "5m", "Idle threshold for personal profile (1s..24h)")
	binDir := fs.String("bin-dir", "", "Directory containing Worker executables (defaults to fabric executable directory)")
	workerState := fs.String("worker-state", "", "Worker private state directory")
	demoWorkspace := fs.String("demo-workspace", "", "Worker demo workspace directory")
	tokenStdin := fs.Bool("token-stdin", false, "Read single-use 43-char enrollment token from stdin")
	replace := fs.Bool("replace", false, "Replace existing local Worker identity (after revoking old device)")
	noStart := fs.Bool("no-start", false, "Enroll and write config without launching Worker or Tray")
	startTray := fs.Bool("start-tray", runtime.GOOS == "windows", "Launch fabric-tray after starting Worker on Windows")
	waitReady := fs.Duration("wait-ready", 30*time.Second, "Wait up to this duration for local status.json connectivity")
	yes := fs.Bool("yes", false, "Skip interactive confirmation prompts")
	if err := fs.Parse(args); err != nil {
		return fmt.Errorf("%w: %v", errUsage, err)
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("%w: unexpected positional arguments", errUsage)
	}

	br := bufio.NewReader(in)
	fIn, isFile := in.(*os.File)
	interactive := isFile && isTerminalFile(fIn)

	// 1. Prerequisite report.
	totalRAM, availRAM := hostMemoryMiB()
	fmt.Fprintln(out, "=== Host Prerequisites ===")
	fmt.Fprintf(out, "Platform: %s/%s | Logical CPUs: %d | RAM: %d MiB free / %d MiB total\n",
		runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), availRAM, totalRAM)
	if isElevatedProcess() {
		fmt.Fprintln(out, "Session warning: running elevated/root; standard non-elevated user account is recommended for normal onboarding.")
	} else {
		fmt.Fprintln(out, "User session: standard non-elevated account (recommended).")
	}
	if runtime.GOOS == "linux" {
		fmt.Fprintln(out, "Platform note: Linux AMD64/ARM64 supports native job execution (sum, batch, inventory), DOCKER_LINUX go-test, and private Docker services. Use FABRIC_IDLE_ONLY=false on headless servers.")
	} else if runtime.GOOS != "windows" {
		fmt.Fprintln(out, "Platform note: native job execution runner is currently implemented for Windows AMD64 and Linux AMD64/ARM64 only (runner_other.go blocks native jobs on this platform).")
	}

	resolvedBin := strings.TrimSpace(*binDir)
	if resolvedBin == "" {
		self, err := os.Executable()
		if err != nil {
			return err
		}
		resolvedBin = filepath.Dir(self)
	}
	resolvedBin, err := filepath.Abs(resolvedBin)
	if err != nil {
		return err
	}

	workerExe := filepath.Join(resolvedBin, exeName("worker"))
	sumExe := filepath.Join(resolvedBin, exeName("sum"))
	batchExe := filepath.Join(resolvedBin, exeName("batch"))
	invExe := filepath.Join(resolvedBin, exeName("inventory"))
	gpuExe := filepath.Join(resolvedBin, exeName("gpu_demo"))
	trayExe := filepath.Join(resolvedBin, exeName("fabric-tray"))
	watchdogExe := filepath.Join(resolvedBin, "watchdog")
	dashExe := filepath.Join(resolvedBin, exeName("fabric-dashboard"))

	for _, req := range []struct{ label, path string }{
		{"worker", workerExe},
		{"sum", sumExe},
	} {
		if _, statErr := os.Stat(req.path); statErr != nil {
			return fmt.Errorf("required executable missing: %s (%s)", req.label, req.path)
		}
		fmt.Fprintf(out, "  [OK] %s: %s\n", req.label, req.path)
	}
	for _, opt := range []struct{ label, path string }{
		{"batch", batchExe},
		{"inventory", invExe},
		{"gpu_demo", gpuExe},
		{"fabric-tray", trayExe},
		{"fabric-dashboard", dashExe},
		{"watchdog", watchdogExe},
	} {
		if _, statErr := os.Stat(opt.path); statErr == nil {
			fmt.Fprintf(out, "  [OK] %s (optional): %s\n", opt.label, opt.path)
		} else {
			fmt.Fprintf(out, "  [--] %s (optional): not found\n", opt.label)
		}
	}

	if dockerPath, derr := exec.LookPath("docker"); derr == nil {
		dctx, dcancel := context.WithTimeout(context.Background(), 3*time.Second)
		cmd := exec.CommandContext(dctx, dockerPath, "info", "--format", "{{.OSType}}/{{.Architecture}}")
		var dbuf bytes.Buffer
		cmd.Stdout = &dbuf
		if cmd.Run() == nil {
			fmt.Fprintf(out, "  [OK] Docker (optional): active (%s)\n", strings.TrimSpace(dbuf.String()))
		} else {
			fmt.Fprintln(out, "  [--] Docker (optional): CLI installed, daemon stopped or unreachable")
		}
		dcancel()
	} else {
		fmt.Fprintln(out, "  [--] Docker (optional): not installed")
	}

	if runtime.GOOS == "windows" && runtime.GOARCH == "amd64" {
		gpus := telemetry.ProbeNVIDIA()
		if len(gpus) > 0 {
			fmt.Fprintf(out, "  [OK] NVIDIA GPU/NVML (optional): %d compatible device(s) detected\n", len(gpus))
		} else {
			fmt.Fprintln(out, "  [--] NVIDIA GPU/NVML (optional): not detected (CPU workloads unaffected)")
		}
	} else {
		fmt.Fprintln(out, "  [--] NVIDIA GPU/NVML (optional): Windows AMD64 probe only on this build")
	}

	// 2. Collect Controller, policy, and paths.
	urlVal := strings.TrimSpace(*controllerURL)
	if urlVal == "" && interactive {
		urlVal, err = promptLine(br, out, "Controller HTTPS URL", "https://127.0.0.1:8443")
		if err != nil {
			return err
		}
	}
	origin, err := client.ValidateControllerOrigin(urlVal)
	if err != nil {
		return fmt.Errorf("%w: %v", errUsage, err)
	}

	grpcVal := strings.TrimSpace(*grpcAddr)
	if grpcVal == "" && interactive {
		grpcVal, err = promptLine(br, out, "Controller gRPC address (host:port)", "127.0.0.1:8444")
		if err != nil {
			return err
		}
	}
	host, portStr, splitErr := net.SplitHostPort(grpcVal)
	portNum, portErr := strconv.Atoi(portStr)
	if splitErr != nil || host == "" || portErr != nil || portNum < 1 || portNum > 65535 {
		return fmt.Errorf("%w: valid --grpc-address host:port required", errUsage)
	}

	caVal := strings.TrimSpace(*caPath)
	if caVal == "" && interactive {
		caVal, err = promptLine(br, out, "Controller CA certificate path", "")
		if err != nil {
			return err
		}
	}
	if caVal == "" {
		return fmt.Errorf("%w: --ca path required", errUsage)
	}
	caVal, err = filepath.Abs(caVal)
	if err != nil {
		return err
	}
	fps, err := client.CAFingerprints(caVal)
	if err != nil {
		return err
	}
	for i, fp := range fps {
		fmt.Fprintf(out, "CA cert #%d SHA-256: %s\n", i+1, fp)
	}
	if !*yes && interactive {
		ok, perr := promptYesNo(br, out, "Trust this CA fingerprint?", false)
		if perr != nil {
			return perr
		}
		if !ok {
			return errors.New("aborted: CA fingerprint not confirmed")
		}
	}

	defaultHost, _ := os.Hostname()
	nameVal := strings.TrimSpace(*deviceName)
	if nameVal == "" && interactive {
		nameVal, err = promptLine(br, out, "Device display name", sanitizeDeviceName(defaultHost))
		if err != nil {
			return err
		}
	}
	if nameVal == "" {
		nameVal = sanitizeDeviceName(defaultHost)
	}
	if !validDeviceNameRe.MatchString(nameVal) {
		return fmt.Errorf("%w: invalid --device-name", errUsage)
	}

	profVal := strings.ToLower(strings.TrimSpace(*profile))
	if interactive && *profile == "personal" {
		chosen, perr := promptLine(br, out, "Policy preset (personal=idle-only 5m, server=always-on)", profVal)
		if perr != nil {
			return perr
		}
		profVal = strings.ToLower(strings.TrimSpace(chosen))
	}
	var idleOnly bool
	var threshStr string
	switch profVal {
	case "personal":
		idleOnly = true
		d, derr := time.ParseDuration(strings.TrimSpace(*idleThreshold))
		if derr != nil || d < time.Second || d > 24*time.Hour {
			return fmt.Errorf("%w: --idle-threshold must be between 1s and 24h", errUsage)
		}
		threshStr = d.String()
	case "server":
		idleOnly = false
	default:
		return fmt.Errorf("%w: --profile must be 'personal' or 'server'", errUsage)
	}

	stateDir := strings.TrimSpace(*workerState)
	if stateDir != "" {
		prev, had := os.LookupEnv("FABRIC_WORKER_STATE")
		_ = os.Setenv("FABRIC_WORKER_STATE", stateDir)
		defer func() {
			if had {
				_ = os.Setenv("FABRIC_WORKER_STATE", prev)
			} else {
				_ = os.Unsetenv("FABRIC_WORKER_STATE")
			}
		}()
	}
	stateDir, err = localstate.Directory("FABRIC_WORKER_STATE", "worker")
	if err != nil {
		return err
	}

	demoDir := strings.TrimSpace(*demoWorkspace)
	if demoDir == "" {
		demoDir = filepath.Join(filepath.Dir(stateDir), "demo")
	}
	demoDir, err = filepath.Abs(demoDir)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(demoDir, 0700); err != nil {
		return err
	}

	// 3. Read single-use enrollment token securely and pipe directly to worker enroll.
	var enrollToken string
	switch {
	case *tokenStdin:
		line, rerr := bufio.NewReader(io.LimitReader(in, 1024)).ReadString('\n')
		if rerr != nil && rerr != io.EOF {
			return errors.New("cannot read enrollment token from stdin")
		}
		enrollToken = strings.TrimSpace(line)
	case interactive:
		var rerr error
		enrollToken, rerr = readSecretLine(in, out, "Single-use 43-char enrollment token (hidden input): ")
		if rerr != nil {
			return errors.New("cannot read enrollment token")
		}
	default:
		return fmt.Errorf("%w: pass --token-stdin when running non-interactively", errUsage)
	}
	if len(enrollToken) != 43 || strings.ContainsAny(enrollToken, " \t\r\n") {
		return errors.New("invalid enrollment token (expected 43-character token without whitespace)")
	}

	enrollArgs := []string{"enroll"}
	if *replace {
		enrollArgs = append(enrollArgs, "--replace")
	}
	enrollCmd := exec.Command(workerExe, enrollArgs...)
	enrollCmd.Env = append(cleanFabricEnv(os.Environ()),
		"FABRIC_CONTROLLER_URL="+origin,
		"FABRIC_TRUSTED_CA="+caVal,
		"FABRIC_WORKER_STATE="+stateDir,
		"FABRIC_DEVICE_NAME="+nameVal,
	)
	enrollCmd.Stdin = strings.NewReader(enrollToken + "\n")
	var enrollOut, enrollErr bytes.Buffer
	enrollCmd.Stdout = &enrollOut
	enrollCmd.Stderr = &enrollErr
	if err := enrollCmd.Run(); err != nil {
		return fmt.Errorf("worker enroll failed: %s", localcontrol.SanitizeError(enrollErr.String()))
	}
	deviceID := strings.TrimSpace(enrollOut.String())
	if _, err := scheduler.ParseID(deviceID, 'W'); err != nil {
		return fmt.Errorf("worker enroll returned unexpected device ID: %q", deviceID)
	}
	// Clear token reference promptly.
	enrollToken = ""

	if _, err := os.Stat(filepath.Join(stateDir, "identity.json")); err != nil {
		return errors.New("enrollment completed but identity.json was not persisted")
	}

	cfg := workerLaunchConfig{
		Version:        1,
		ControllerURL:  origin,
		GRPCAddress:    grpcVal,
		TrustedCA:      caVal,
		DeviceName:     nameVal,
		DeviceID:       deviceID,
		Profile:        profVal,
		IdleOnly:       idleOnly,
		IdleThreshold:  threshStr,
		WorkerStateDir: stateDir,
		DemoWorkspace:  demoDir,
		SumExecutable:  sumExe,
		UpdatedAt:      time.Now().UTC().Format(time.RFC3339),
	}
	if _, err := os.Stat(batchExe); err == nil {
		cfg.BatchExecutable = batchExe
	}
	if _, err := os.Stat(invExe); err == nil {
		cfg.InventoryExecutable = invExe
	}
	if _, err := os.Stat(watchdogExe); err == nil {
		cfg.WatchdogExecutable = watchdogExe
	}
	cfgBytes, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return err
	}
	if err := localstate.Write(filepath.Join(stateDir, "worker-config.json"), append(cfgBytes, '\n')); err != nil {
		return err
	}
	fmt.Fprintf(out, "Enrolled device %s (%s, profile=%s) in %s.\n", deviceID, nameVal, profVal, time.Since(start).Round(time.Millisecond))

	if *noStart {
		fmt.Fprintf(out, "Saved non-secret Worker config: %s\n", filepath.Join(stateDir, "worker-config.json"))
		return nil
	}

	// 4. Launch Worker (and optional Tray on Windows), then poll local status.json.
	workerEnv := append(cleanFabricEnv(os.Environ()),
		"FABRIC_CONTROLLER_URL="+origin,
		"FABRIC_GRPC_ADDRESS="+grpcVal,
		"FABRIC_TRUSTED_CA="+caVal,
		"FABRIC_WORKER_STATE="+stateDir,
		"FABRIC_DEMO_WORKSPACE="+demoDir,
		"FABRIC_SUM_EXECUTABLE="+sumExe,
		"FABRIC_IDLE_ONLY="+strconv.FormatBool(idleOnly),
	)
	if idleOnly && threshStr != "" {
		workerEnv = append(workerEnv, "FABRIC_IDLE_THRESHOLD="+threshStr)
	}
	if cfg.BatchExecutable != "" {
		workerEnv = append(workerEnv, "FABRIC_BATCH_EXECUTABLE="+cfg.BatchExecutable)
	}
	if cfg.InventoryExecutable != "" {
		workerEnv = append(workerEnv, "FABRIC_INVENTORY_EXECUTABLE="+cfg.InventoryExecutable)
	}
	wCmd := exec.Command(workerExe, "start")
	wCmd.Env = workerEnv
	logPath := filepath.Join(stateDir, "worker.log")
	logFile, lerr := os.OpenFile(logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if lerr == nil {
		wCmd.Stdout = logFile
		wCmd.Stderr = logFile
	}
	if err := wCmd.Start(); err != nil {
		if logFile != nil {
			_ = logFile.Close()
		}
		return fmt.Errorf("failed to start worker: %w", err)
	}
	if logFile != nil {
		_ = logFile.Close()
	}

	if *startTray && runtime.GOOS == "windows" {
		if _, serr := os.Stat(trayExe); serr == nil {
			tCmd := exec.Command(trayExe, "--state-dir", stateDir, "--dashboard-url", "http://127.0.0.1:18080")
			tCmd.Env = cleanFabricEnv(os.Environ())
			if err := tCmd.Start(); err != nil {
				fmt.Fprintf(out, "Tray launch warning: %v\n", err)
			} else {
				fmt.Fprintf(out, "Started fabric-tray (pid=%d).\n", tCmd.Process.Pid)
			}
		}
	}

	deadline := time.Now().Add(*waitReady)
	var lastView localcontrol.StatusView
	connected := false
	for time.Now().Before(deadline) {
		v, _ := localcontrol.ReadStatus(stateDir, time.Now().UTC())
		lastView = v
		if v.Live && v.Connectivity == localcontrol.ConnConnected {
			connected = true
			if v.AdmissionState == localcontrol.StateReady {
				break
			}
		}
		time.Sleep(250 * time.Millisecond)
	}
	if connected {
		fmt.Fprintf(out, "Worker connected (pid=%d, state=%s, elapsed=%s).\n",
			lastView.WorkerPID, lastView.AdmissionState, time.Since(start).Round(time.Millisecond))
	} else {
		fmt.Fprintf(out, "Worker launched (pid=%d); status=%s connectivity=%s (check %s).\n",
			wCmd.Process.Pid, lastView.AdmissionState, lastView.Connectivity, logPath)
	}
	fmt.Fprintln(out, "Next steps:")
	fmt.Fprintln(out, "  1. Open Owner Dashboard: fabric-dashboard --listen 127.0.0.1:18080 --open")
	fmt.Fprintln(out, "  2. Submit smoke job:     fabric run sum 1 100")
	return nil
}

// cleanFabricEnv removes any caller/enrollment secret env vars before spawning child processes.
func cleanFabricEnv(environ []string) []string {
	out := make([]string, 0, len(environ))
	for _, kv := range environ {
		k, _, _ := strings.Cut(kv, "=")
		upper := strings.ToUpper(k)
		if upper == "FABRIC_CALLER_TOKEN" || upper == "FABRIC_SERVICE_TOKEN" || upper == "FABRIC_DATABASE_URL" || upper == "FABRIC_ENROLLMENT_TOKEN" {
			continue
		}
		out = append(out, kv)
	}
	return out
}
