package main

import (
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
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/bootstrap"
	"github.com/CinarAksoy/Compute-Fabric/internal/client"
	"github.com/CinarAksoy/Compute-Fabric/internal/localcontrol"
	"github.com/CinarAksoy/Compute-Fabric/internal/localstate"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
)

const (
	localStackFile        = "local-stack.json"
	localDockerPGName     = "compute-fabric-local-pg17"
	defaultLocalPGPort    = 55432
	defaultLocalHTTPSPort = 8443
	defaultLocalGRPCPort  = 8444
)

type localStackState struct {
	Version          int    `json:"version"`
	ControllerURL    string `json:"controller_url"`
	GRPCAddress      string `json:"grpc_address"`
	TrustedCA        string `json:"trusted_ca"`
	ControllerPID    int    `json:"controller_pid"`
	WorkerPID        int    `json:"worker_pid,omitempty"`
	DashboardPID     int    `json:"dashboard_pid,omitempty"`
	DeviceID         string `json:"device_id,omitempty"`
	LocalDir         string `json:"local_dir"`
	WorkerStateDir   string `json:"worker_state_dir"`
	DBMode           string `json:"db_mode"` // external | pg_ctl | docker
	PGDataDir        string `json:"pg_data_dir,omitempty"`
	PGCtlPath        string `json:"pg_ctl_path,omitempty"`
	PGPort           int    `json:"pg_port,omitempty"`
	DockerPGName     string `json:"docker_pg_name,omitempty"`
	StartedAt        string `json:"started_at"`
}

func runUp(args []string, out, errOut io.Writer) error {
	start := time.Now()
	fs := flag.NewFlagSet("fabric up", flag.ContinueOnError)
	fs.SetOutput(errOut)
	httpsPort := fs.Int("https-port", defaultLocalHTTPSPort, "Controller HTTPS loopback port")
	grpcPort := fs.Int("grpc-port", defaultLocalGRPCPort, "Controller mTLS gRPC loopback port")
	pgPort := fs.Int("pg-port", defaultLocalPGPort, "Managed local PostgreSQL loopback port")
	idleOnly := fs.Bool("idle-only", false, "Start local Worker in idle-only mode (default false for immediate local runs)")
	idleThreshold := fs.String("idle-threshold", "5s", "Idle threshold when --idle-only is enabled")
	binDir := fs.String("bin-dir", "", "Directory containing Compute Fabric binaries (auto-builds from source if missing)")
	openDashboard := fs.Bool("open-dashboard", false, "Launch loopback Owner Web Dashboard in browser")
	startTray := fs.Bool("start-tray", false, "Launch Windows system tray icon alongside local stack")
	if err := fs.Parse(args); err != nil {
		return fmt.Errorf("%w: %v", errUsage, err)
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("%w: unexpected arguments: %s", errUsage, strings.Join(fs.Args(), " "))
	}
	if *httpsPort < 1024 || *httpsPort > 65535 || *grpcPort < 1024 || *grpcPort > 65535 || *httpsPort == *grpcPort {
		return fmt.Errorf("%w: invalid --https-port or --grpc-port", errUsage)
	}
	if *idleOnly {
		d, derr := time.ParseDuration(strings.TrimSpace(*idleThreshold))
		if derr != nil || d < time.Second || d > 24*time.Hour {
			return fmt.Errorf("%w: --idle-threshold must be between 1s and 24h", errUsage)
		}
	}

	localDir, err := localstate.Directory("FABRIC_LOCAL_STATE", "local")
	if err != nil {
		return err
	}
	cliDir, err := localstate.Directory("FABRIC_CLI_STATE", "cli")
	if err != nil {
		return err
	}
	workerStateDir := filepath.Join(localDir, "worker")
	workspaceDir := filepath.Join(localDir, "workspace")
	for _, d := range []string{localDir, cliDir, workerStateDir, workspaceDir} {
		if err := os.MkdirAll(d, 0700); err != nil {
			return err
		}
	}

	// Check if stack is already healthy and connected.
	if prev, ok := readLocalStackState(localDir); ok {
		if isControllerHealthy(prev.ControllerURL, prev.TrustedCA, cliDir) {
			view, _ := localcontrol.ReadStatus(prev.WorkerStateDir, time.Now().UTC())
			if view.Live && view.Connectivity == localcontrol.ConnConnected {
				fmt.Fprintf(out, "Compute Fabric local stack is already running (%s, device=%s, worker_state=%s).\n",
					prev.ControllerURL, view.DeviceID, view.AdmissionState)
				return nil
			}
		}
	}

	// 1. Resolve or auto-build required executables (controller, worker, sum, batch, inventory).
	bins, err := resolveOrBuildLocalBinaries(strings.TrimSpace(*binDir), filepath.Join(localDir, "bin"), out)
	if err != nil {
		return err
	}

	// 2. Provision or connect PostgreSQL 17 automatically.
	dsn, dbInfo, err := ensureLocalPostgres(localDir, *pgPort, out)
	if err != nil {
		return err
	}

	// 3. Auto-generate Ed25519 CA, localhost server TLS cert, and full-scope owner credentials.
	controllerURL := fmt.Sprintf("https://127.0.0.1:%d", *httpsPort)
	grpcAddr := fmt.Sprintf("127.0.0.1:%d", *grpcPort)
	mat, err := bootstrap.Ensure(localDir, bootstrap.Options{
		Owner:               "local-owner",
		Subject:             "owner-cli",
		PublicControllerURL: controllerURL,
	})
	if err != nil {
		return fmt.Errorf("bootstrap PKI & credentials: %w", err)
	}
	tokPath, err := client.SaveTokenFile(cliDir, mat.OwnerToken)
	if err != nil {
		return err
	}
	if err := client.SaveProfile(cliDir, client.Profile{
		Version:       client.ProfileVersion,
		ControllerURL: controllerURL,
		TrustedCA:     mat.CACertPath,
		TokenFile:     tokPath,
	}); err != nil {
		return err
	}

	// 4. Start Controller if not already serving on controllerURL.
	ctrlPID := 0
	if !isControllerHealthy(controllerURL, mat.CACertPath, cliDir) {
		artDir := filepath.Join(localDir, "artifacts")
		if err := os.MkdirAll(artDir, 0700); err != nil {
			return err
		}
		cCmd := exec.Command(bins.Controller)
		cCmd.Env = append(cleanFabricEnv(os.Environ()),
			"FABRIC_DATABASE_URL="+dsn,
			"FABRIC_HTTP_ADDR="+fmt.Sprintf("127.0.0.1:%d", *httpsPort),
			"FABRIC_GRPC_ADDR="+grpcAddr,
			"FABRIC_TLS_CERT="+mat.TLSCertPath,
			"FABRIC_TLS_KEY="+mat.TLSKeyPath,
			"FABRIC_CA_CERT="+mat.CACertPath,
			"FABRIC_CA_KEY="+mat.CAKeyPath,
			"FABRIC_CALLERS_FILE="+mat.CallersPath,
			"FABRIC_ARTIFACT_DIR="+artDir,
		)
		cLog, lerr := os.OpenFile(filepath.Join(localDir, "controller.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
		if lerr != nil {
			return lerr
		}
		cCmd.Stdout = cLog
		cCmd.Stderr = cLog
		detachDaemonCmd(cCmd)
		if err := cCmd.Start(); err != nil {
			_ = cLog.Close()
			return fmt.Errorf("start controller: %w", err)
		}
		_ = cLog.Close()
		ctrlPID = cCmd.Process.Pid

		deadline := time.Now().Add(20 * time.Second)
		ready := false
		for time.Now().Before(deadline) {
			if isControllerHealthy(controllerURL, mat.CACertPath, cliDir) {
				ready = true
				break
			}
			time.Sleep(200 * time.Millisecond)
		}
		if !ready {
			_ = terminatePID(ctrlPID)
			return fmt.Errorf("controller did not become ready on %s within 20s (check %s)", controllerURL, filepath.Join(localDir, "controller.log"))
		}
	}

	// 5. Enroll local Worker if not already enrolled (or if CA rotated).
	h, err := client.NewHTTP(controllerURL, mat.CACertPath)
	if err != nil {
		return err
	}
	needEnroll := false
	var deviceID string
	if ident, _, lerr := client.LoadIdentity(workerStateDir, h.Roots); lerr != nil {
		needEnroll = true
	} else {
		deviceID = ident.Device
	}

	if needEnroll {
		issueCmd := exec.Command(bins.Controller, "issue-token", mat.Owner)
		issueCmd.Env = append(cleanFabricEnv(os.Environ()), "FABRIC_DATABASE_URL="+dsn)
		var issueOut, issueErr bytes.Buffer
		issueCmd.Stdout = &issueOut
		issueCmd.Stderr = &issueErr
		if err := issueCmd.Run(); err != nil {
			return fmt.Errorf("issue enrollment token: %s", localcontrol.SanitizeError(issueErr.String()))
		}
		var enrollTok string
		if err := json.Unmarshal(bytes.TrimSpace(issueOut.Bytes()), &enrollTok); err != nil || len(enrollTok) != 43 {
			return errors.New("controller issue-token returned invalid enrollment token")
		}

		hostName, _ := os.Hostname()
		devName := sanitizeDeviceName(hostName)
		enrollArgs := []string{"enroll"}
		if _, serr := os.Stat(filepath.Join(workerStateDir, "identity.json")); serr == nil {
			enrollArgs = append(enrollArgs, "--replace")
		}
		eCmd := exec.Command(bins.Worker, enrollArgs...)
		eCmd.Env = append(cleanFabricEnv(os.Environ()),
			"FABRIC_CONTROLLER_URL="+controllerURL,
			"FABRIC_TRUSTED_CA="+mat.CACertPath,
			"FABRIC_WORKER_STATE="+workerStateDir,
			"FABRIC_DEVICE_NAME="+devName,
		)
		eCmd.Stdin = strings.NewReader(enrollTok + "\n")
		var eOut, eErr bytes.Buffer
		eCmd.Stdout = &eOut
		eCmd.Stderr = &eErr
		enrollTok = ""
		if err := eCmd.Run(); err != nil {
			return fmt.Errorf("worker enroll failed: %s", localcontrol.SanitizeError(eErr.String()))
		}
		deviceID = strings.TrimSpace(eOut.String())
		if _, err := scheduler.ParseID(deviceID, 'W'); err != nil {
			return fmt.Errorf("unexpected enrolled device ID %q", deviceID)
		}
	}

	// 6. Start local Worker if not already live & connected.
	workerPID := 0
	curView, _ := localcontrol.ReadStatus(workerStateDir, time.Now().UTC())
	if !curView.Live || curView.Connectivity != localcontrol.ConnConnected {
		wEnv := append(cleanFabricEnv(os.Environ()),
			"FABRIC_CONTROLLER_URL="+controllerURL,
			"FABRIC_GRPC_ADDRESS="+grpcAddr,
			"FABRIC_TRUSTED_CA="+mat.CACertPath,
			"FABRIC_WORKER_STATE="+workerStateDir,
			"FABRIC_DEMO_WORKSPACE="+workspaceDir,
			"FABRIC_SUM_EXECUTABLE="+bins.Sum,
			"FABRIC_ALLOW_OWNER_EXEC=true",
			"FABRIC_IDLE_ONLY="+strconv.FormatBool(*idleOnly),
		)
		if *idleOnly {
			wEnv = append(wEnv, "FABRIC_IDLE_THRESHOLD="+strings.TrimSpace(*idleThreshold))
		}
		if bins.Batch != "" {
			wEnv = append(wEnv, "FABRIC_BATCH_EXECUTABLE="+bins.Batch)
		}
		if bins.Inventory != "" {
			wEnv = append(wEnv, "FABRIC_INVENTORY_EXECUTABLE="+bins.Inventory)
		}
		wCmd := exec.Command(bins.Worker, "start")
		wCmd.Env = wEnv
		wLog, lerr := os.OpenFile(filepath.Join(workerStateDir, "worker.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
		if lerr != nil {
			return lerr
		}
		wCmd.Stdout = wLog
		wCmd.Stderr = wLog
		detachDaemonCmd(wCmd)
		if err := wCmd.Start(); err != nil {
			_ = wLog.Close()
			return fmt.Errorf("start worker: %w", err)
		}
		_ = wLog.Close()
		workerPID = wCmd.Process.Pid

		wDeadline := time.Now().Add(20 * time.Second)
		connected := false
		for time.Now().Before(wDeadline) {
			v, _ := localcontrol.ReadStatus(workerStateDir, time.Now().UTC())
			if v.Live && v.Connectivity == localcontrol.ConnConnected {
				connected = true
				workerPID = v.WorkerPID
				if v.DeviceID != "" {
					deviceID = v.DeviceID
				}
				if !*idleOnly && v.AdmissionState == localcontrol.StateReady {
					break
				}
				if *idleOnly {
					break
				}
			}
			time.Sleep(200 * time.Millisecond)
		}
		if !connected {
			return fmt.Errorf("worker did not connect within 20s (check %s)", filepath.Join(workerStateDir, "worker.log"))
		}
	} else {
		workerPID = curView.WorkerPID
		if curView.DeviceID != "" {
			deviceID = curView.DeviceID
		}
	}

	if *startTray && runtime.GOOS == "windows" && bins.Tray != "" {
		tCmd := exec.Command(bins.Tray, "--state-dir", workerStateDir, "--dashboard-url", "http://127.0.0.1:18080")
		tCmd.Env = cleanFabricEnv(os.Environ())
		detachDaemonCmd(tCmd)
		_ = tCmd.Start()
	}

	dashPID := 0
	if *openDashboard && bins.Dashboard != "" {
		dCmd := exec.Command(bins.Dashboard, "--listen", "127.0.0.1:18080", "--worker-state", workerStateDir, "--open")
		dCmd.Env = cleanFabricEnv(os.Environ())
		dLog, lerr := os.OpenFile(filepath.Join(localDir, "dashboard.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
		if lerr == nil {
			dCmd.Stdout = dLog
			dCmd.Stderr = dLog
		}
		detachDaemonCmd(dCmd)
		if err := dCmd.Start(); err == nil {
			dashPID = dCmd.Process.Pid
		}
		if dLog != nil {
			_ = dLog.Close()
		}
	}

	st := localStackState{
		Version:        1,
		ControllerURL:  controllerURL,
		GRPCAddress:    grpcAddr,
		TrustedCA:      mat.CACertPath,
		ControllerPID:  ctrlPID,
		WorkerPID:      workerPID,
		DashboardPID:   dashPID,
		DeviceID:       deviceID,
		LocalDir:       localDir,
		WorkerStateDir: workerStateDir,
		DBMode:         dbInfo.Mode,
		PGDataDir:      dbInfo.DataDir,
		PGCtlPath:      dbInfo.PGCtlPath,
		PGPort:         dbInfo.Port,
		DockerPGName:   dbInfo.DockerName,
		StartedAt:      time.Now().UTC().Format(time.RFC3339),
	}
	if raw, merr := json.MarshalIndent(st, "", "  "); merr == nil {
		_ = localstate.Write(filepath.Join(localDir, localStackFile), append(raw, '\n'))
	}

	fmt.Fprintf(out, "Compute Fabric ready in %s!\n", time.Since(start).Round(time.Millisecond))
	fmt.Fprintf(out, "  Controller:  %s (PostgreSQL: %s)\n", controllerURL, dbInfo.Mode)
	fmt.Fprintf(out, "  Worker:      %s (owner command execution enabled, idle_only=%v)\n", deviceID, *idleOnly)
	fmt.Fprintf(out, "  CLI Profile: %s\n", filepath.Join(cliDir, client.ProfileFileName))
	fmt.Fprintln(out, "Run your own command now:")
	fmt.Fprintln(out, "  fabric run -- python -c \"print('Hello from Compute Fabric!')\"")
	fmt.Fprintln(out, "Stop the local stack anytime with:")
	fmt.Fprintln(out, "  fabric down")
	return nil
}

func runDown(args []string, out, errOut io.Writer) error {
	fs := flag.NewFlagSet("fabric down", flag.ContinueOnError)
	fs.SetOutput(errOut)
	stopDB := fs.Bool("stop-db", true, "Stop managed local PostgreSQL instance")
	if err := fs.Parse(args); err != nil {
		return fmt.Errorf("%w: %v", errUsage, err)
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("%w: fabric down [--stop-db=true|false]", errUsage)
	}
	localDir, err := localstate.Directory("FABRIC_LOCAL_STATE", "local")
	if err != nil {
		return err
	}
	st, ok := readLocalStackState(localDir)
	workerStateDir := filepath.Join(localDir, "worker")
	if ok && st.WorkerStateDir != "" {
		workerStateDir = st.WorkerStateDir
	}

	// 1. Trigger clean offline owner stop on local Worker.
	if _, serr := os.Stat(workerStateDir); serr == nil {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_, _ = localcontrol.TriggerEmergencyStop(ctx, workerStateDir, nil)
		cancel()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			v, _ := localcontrol.ReadStatus(workerStateDir, time.Now().UTC())
			if !v.Live {
				break
			}
			time.Sleep(150 * time.Millisecond)
		}
	}
	if ok && st.WorkerPID > 0 {
		_ = terminatePID(st.WorkerPID)
	}
	if ok && st.DashboardPID > 0 {
		_ = terminatePID(st.DashboardPID)
	}
	if ok && st.ControllerPID > 0 {
		_ = terminatePID(st.ControllerPID)
	}

	if *stopDB && ok {
		switch st.DBMode {
		case "pg_ctl":
			if st.PGCtlPath != "" && st.PGDataDir != "" {
				ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				_ = exec.CommandContext(ctx, st.PGCtlPath, "-D", st.PGDataDir, "-m", "fast", "-w", "stop").Run()
				cancel()
			}
		case "docker":
			if st.DockerPGName != "" {
				if dockerBin, derr := exec.LookPath("docker"); derr == nil {
					ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
					_ = exec.CommandContext(ctx, dockerBin, "stop", st.DockerPGName).Run()
					cancel()
				}
			}
		}
	}
	_ = os.Remove(filepath.Join(localDir, localStackFile))
	fmt.Fprintln(out, "Compute Fabric local stack stopped.")
	return nil
}

func runLocalStatus(args []string, out io.Writer) error {
	if len(args) != 0 {
		return fmt.Errorf("%w: fabric status", errUsage)
	}
	localDir, err := localstate.Directory("FABRIC_LOCAL_STATE", "local")
	if err != nil {
		return err
	}
	cliDir, _ := localstate.Directory("FABRIC_CLI_STATE", "cli")
	if st, ok := readLocalStackState(localDir); ok {
		ctrlUp := isControllerHealthy(st.ControllerURL, st.TrustedCA, cliDir)
		view, _ := localcontrol.ReadStatus(st.WorkerStateDir, time.Now().UTC())
		fmt.Fprintf(out, "Local stack (%s):\n", st.LocalDir)
		fmt.Fprintf(out, "  Controller: %s (reachable=%v, db=%s)\n", st.ControllerURL, ctrlUp, st.DBMode)
		fmt.Fprintf(out, "  Worker:     device=%s live=%v connectivity=%s state=%s\n",
			st.DeviceID, view.Live, view.Connectivity, view.AdmissionState)
		return nil
	}
	if urlVal, caPath, tokPath, ok := client.ResolveLocalComposeBundle(); ok {
		rawTok, _ := os.ReadFile(tokPath)
		up := isControllerHealthyWithToken(urlVal, caPath, strings.TrimSpace(string(rawTok)))
		fmt.Fprintf(out, "Docker Compose bundle (.fabric-local):\n")
		fmt.Fprintf(out, "  Controller: %s (reachable=%v)\n", urlVal, up)
		return nil
	}
	fmt.Fprintln(out, "No active local stack found. Start one with `fabric up` or `docker compose up -d`.")
	return nil
}

type localBinaries struct {
	Controller string
	Worker     string
	Sum        string
	Batch      string
	Inventory  string
	Dashboard  string
	Tray       string
}

func resolveOrBuildLocalBinaries(explicitDir, cacheBinDir string, out io.Writer) (localBinaries, error) {
	var dirs []string
	if explicitDir != "" {
		abs, err := filepath.Abs(explicitDir)
		if err != nil {
			return localBinaries{}, err
		}
		dirs = append(dirs, abs)
	}
	if self, err := os.Executable(); err == nil {
		dirs = append(dirs, filepath.Dir(self))
	}
	dirs = append(dirs, cacheBinDir)

	findBin := func(name string) string {
		target := exeName(name)
		for _, d := range dirs {
			cand := filepath.Join(d, target)
			if info, err := os.Stat(cand); err == nil && info.Mode().IsRegular() {
				return cand
			}
		}
		return ""
	}

	b := localBinaries{
		Controller: findBin("controller"),
		Worker:     findBin("worker"),
		Sum:        findBin("sum"),
		Batch:      findBin("batch"),
		Inventory:  findBin("inventory"),
		Dashboard:  findBin("fabric-dashboard"),
		Tray:       findBin("fabric-tray"),
	}
	if b.Controller != "" && b.Worker != "" && b.Sum != "" {
		return b, nil
	}

	// Auto-build missing binaries from source checkout when go.mod is present.
	repoRoot := findRepoRoot()
	goBin, goErr := exec.LookPath("go")
	if repoRoot == "" || goErr != nil {
		return localBinaries{}, errors.New("required binaries (controller, worker, sum) not found alongside fabric; run from a release bundle or repository checkout with Go installed")
	}
	if err := os.MkdirAll(cacheBinDir, 0700); err != nil {
		return localBinaries{}, err
	}
	fmt.Fprintln(out, "Building local Compute Fabric components...")
	toBuild := []struct {
		dst *string
		pkg string
		out string
	}{
		{&b.Controller, "./cmd/controller", "controller"},
		{&b.Worker, "./cmd/worker", "worker"},
		{&b.Sum, "./cmd/sum", "sum"},
		{&b.Batch, "./cmd/batch", "batch"},
		{&b.Inventory, "./cmd/inventory", "inventory"},
		{&b.Dashboard, "./cmd/fabric-dashboard", "fabric-dashboard"},
	}
	for _, item := range toBuild {
		if *item.dst != "" {
			continue
		}
		outPath := filepath.Join(cacheBinDir, exeName(item.out))
		cmd := exec.Command(goBin, "build", "-o", outPath, item.pkg)
		cmd.Dir = repoRoot
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			return localBinaries{}, fmt.Errorf("go build %s failed: %s", item.pkg, strings.TrimSpace(stderr.String()))
		}
		*item.dst = outPath
	}
	return b, nil
}

func findRepoRoot() string {
	cwd, err := os.Getwd()
	if err != nil {
		return ""
	}
	dir := cwd
	for depth := 0; depth < 6; depth++ {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			if _, cerr := os.Stat(filepath.Join(dir, "cmd", "controller", "main.go")); cerr == nil {
				return dir
			}
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	return ""
}

type managedPGInfo struct {
	Mode       string
	DataDir    string
	PGCtlPath  string
	Port       int
	DockerName string
}

func ensureLocalPostgres(localDir string, preferredPort int, out io.Writer) (string, managedPGInfo, error) {
	if ext := strings.TrimSpace(os.Getenv("FABRIC_DATABASE_URL")); ext != "" {
		return ext, managedPGInfo{Mode: "external"}, nil
	}

	// 1. Prefer native PostgreSQL 17/16 binaries (zero Docker daemon needed).
	if pgBinDir := findPostgresBinDir(); pgBinDir != "" {
		initdb := filepath.Join(pgBinDir, exeName("initdb"))
		pgCtl := filepath.Join(pgBinDir, exeName("pg_ctl"))
		createdb := filepath.Join(pgBinDir, exeName("createdb"))
		pgIsReady := filepath.Join(pgBinDir, exeName("pg_isready"))
		dataDir := filepath.Join(localDir, "pgdata")
		logFile := filepath.Join(localDir, "postgres.log")

		if _, err := os.Stat(filepath.Join(dataDir, "PG_VERSION")); os.IsNotExist(err) {
			fmt.Fprintf(out, "Initializing local PostgreSQL cluster (%s)...\n", pgBinDir)
			if err := os.MkdirAll(dataDir, 0700); err != nil {
				return "", managedPGInfo{}, err
			}
			cmd := exec.Command(initdb, "-D", dataDir, "-U", "fabric", "-A", "trust", "-E", "UTF8", "--no-locale")
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			if err := cmd.Run(); err != nil {
				return "", managedPGInfo{}, fmt.Errorf("initdb failed: %s", strings.TrimSpace(stderr.String()))
			}
		}

		alreadyUp := false
		if _, err := os.Stat(pgIsReady); err == nil {
			if exec.Command(pgIsReady, "-h", "127.0.0.1", "-p", strconv.Itoa(preferredPort), "-U", "fabric").Run() == nil {
				alreadyUp = true
			}
		}
		if !alreadyUp {
			opts := fmt.Sprintf("-h 127.0.0.1 -p %d", preferredPort)
			ctlLogPath := filepath.Join(localDir, "pg_ctl.log")
			ctlLog, lerr := os.OpenFile(ctlLogPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
			if lerr != nil {
				return "", managedPGInfo{}, lerr
			}
			// Pass *os.File handles directly (never bytes.Buffer pipes) so background
			// postgres.exe grandchildren on Windows cannot block Go's cmd.Wait().
			cmd := exec.Command(pgCtl, "-D", dataDir, "-l", logFile, "-o", opts, "-w", "start")
			cmd.Stdout = ctlLog
			cmd.Stderr = ctlLog
			detachDaemonCmd(cmd)
			runErr := cmd.Run()
			_ = ctlLog.Close()
			if runErr != nil {
				errBytes, _ := os.ReadFile(ctlLogPath)
				return "", managedPGInfo{}, fmt.Errorf("pg_ctl start failed: %s", strings.TrimSpace(string(errBytes)))
			}
		}
		// Ensure fabric_local database exists (ignore error if already created).
		_ = exec.Command(createdb, "-h", "127.0.0.1", "-p", strconv.Itoa(preferredPort), "-U", "fabric", "fabric_local").Run()

		dsn := fmt.Sprintf("postgres://fabric@127.0.0.1:%d/fabric_local?sslmode=disable", preferredPort)
		return dsn, managedPGInfo{
			Mode:      "pg_ctl",
			DataDir:   dataDir,
			PGCtlPath: pgCtl,
			Port:      preferredPort,
		}, nil
	}

	// 2. Fallback to a managed postgres:17-alpine Docker container.
	dockerBin, derr := exec.LookPath("docker")
	if derr != nil {
		return "", managedPGInfo{}, errors.New("no PostgreSQL 17 installation or Docker daemon found; install PostgreSQL 17, start Docker, or set FABRIC_DATABASE_URL")
	}
	pwPath := filepath.Join(localDir, "pg.secret")
	pwBytes, rerr := os.ReadFile(pwPath)
	pw := strings.TrimSpace(string(pwBytes))
	if rerr != nil || pw == "" {
		var kerr error
		pw, kerr = randomKey()
		if kerr != nil {
			return "", managedPGInfo{}, kerr
		}
		if err := localstate.Write(pwPath, []byte(pw+"\n")); err != nil {
			return "", managedPGInfo{}, err
		}
	}

	// Start existing container or create it.
	if exec.Command(dockerBin, "start", localDockerPGName).Run() != nil {
		fmt.Fprintln(out, "Starting managed PostgreSQL 17 container...")
		runArgs := []string{
			"run", "-d",
			"--name", localDockerPGName,
			"-e", "POSTGRES_USER=fabric",
			"-e", "POSTGRES_PASSWORD=" + pw,
			"-e", "POSTGRES_DB=fabric",
			"-p", fmt.Sprintf("127.0.0.1:%d:5432", preferredPort),
			"-v", "compute-fabric-local-pgdata:/var/lib/postgresql/data",
			"postgres:17-alpine",
		}
		var stderr bytes.Buffer
		cmd := exec.Command(dockerBin, runArgs...)
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			return "", managedPGInfo{}, fmt.Errorf("docker run postgres:17-alpine failed: %s", strings.TrimSpace(stderr.String()))
		}
	}

	deadline := time.Now().Add(25 * time.Second)
	ready := false
	for time.Now().Before(deadline) {
		if exec.Command(dockerBin, "exec", localDockerPGName, "pg_isready", "-U", "fabric", "-d", "fabric").Run() == nil {
			conn, cerr := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", preferredPort), time.Second)
			if cerr == nil {
				_ = conn.Close()
				ready = true
				break
			}
		}
		time.Sleep(300 * time.Millisecond)
	}
	if !ready {
		return "", managedPGInfo{}, errors.New("managed PostgreSQL 17 container did not become ready within 25s")
	}
	dsn := fmt.Sprintf("postgres://fabric:%s@127.0.0.1:%d/fabric?sslmode=disable", pw, preferredPort)
	return dsn, managedPGInfo{
		Mode:       "docker",
		Port:       preferredPort,
		DockerName: localDockerPGName,
	}, nil
}

func findPostgresBinDir() string {
	if p, err := exec.LookPath("pg_ctl"); err == nil {
		dir := filepath.Dir(p)
		if _, ierr := os.Stat(filepath.Join(dir, exeName("initdb"))); ierr == nil {
			return dir
		}
	}
	var candidates []string
	if runtime.GOOS == "windows" {
		pf := os.Getenv("ProgramFiles")
		if pf == "" {
			pf = `C:\Program Files`
		}
		candidates = append(candidates,
			filepath.Join(pf, "PostgreSQL", "17", "bin"),
			filepath.Join(pf, "PostgreSQL", "16", "bin"),
		)
	} else {
		candidates = append(candidates,
			"/usr/lib/postgresql/17/bin",
			"/usr/lib/postgresql/16/bin",
			"/opt/homebrew/opt/postgresql@17/bin",
			"/usr/local/opt/postgresql@17/bin",
		)
	}
	for _, c := range candidates {
		if _, err1 := os.Stat(filepath.Join(c, exeName("pg_ctl"))); err1 == nil {
			if _, err2 := os.Stat(filepath.Join(c, exeName("initdb"))); err2 == nil {
				return c
			}
		}
	}
	return ""
}

func readLocalStackState(localDir string) (localStackState, bool) {
	raw, err := os.ReadFile(filepath.Join(localDir, localStackFile))
	if err != nil {
		return localStackState{}, false
	}
	var st localStackState
	if json.Unmarshal(raw, &st) != nil || st.ControllerURL == "" {
		return localStackState{}, false
	}
	return st, true
}

func isControllerHealthy(controllerURL, caPath, cliDir string) bool {
	prof, ok, err := client.LoadProfile(cliDir)
	if err != nil || !ok || prof.TokenFile == "" {
		return false
	}
	rawTok, err := os.ReadFile(prof.TokenFile)
	if err != nil {
		return false
	}
	return isControllerHealthyWithToken(controllerURL, caPath, strings.TrimSpace(string(rawTok)))
}

func isControllerHealthyWithToken(controllerURL, caPath, token string) bool {
	if controllerURL == "" || caPath == "" || token == "" {
		return false
	}
	h, err := client.NewHTTP(controllerURL, caPath)
	if err != nil {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var out struct {
		Devices []json.RawMessage `json:"devices"`
	}
	return h.Request(ctx, "GET", "/v1/devices", token, "", nil, &out) == nil
}

func terminatePID(pid int) error {
	if pid <= 0 {
		return nil
	}
	proc, err := os.FindProcess(pid)
	if err != nil {
		return err
	}
	if runtime.GOOS != "windows" {
		_ = proc.Signal(os.Interrupt)
		time.Sleep(300 * time.Millisecond)
	}
	return proc.Kill()
}
