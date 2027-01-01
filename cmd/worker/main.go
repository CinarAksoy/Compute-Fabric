package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/buildinfo"
	"github.com/CinarAksoy/Compute-Fabric/internal/client"
	"github.com/CinarAksoy/Compute-Fabric/internal/execution"
	"github.com/CinarAksoy/Compute-Fabric/internal/localcontrol"
	"github.com/CinarAksoy/Compute-Fabric/internal/localstate"
	"github.com/CinarAksoy/Compute-Fabric/internal/outputrpc"
	"github.com/CinarAksoy/Compute-Fabric/internal/policy"
	"github.com/CinarAksoy/Compute-Fabric/internal/telemetry"
	runtimeworker "github.com/CinarAksoy/Compute-Fabric/internal/worker"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)))
	if err := run(os.Args[1:]); err != nil {
		slog.Error("worker command failed", "error", err.Error())
		os.Exit(1)
	}
}
func run(args []string) error {
	if len(args) == 0 || args[0] == "help" {
		fmt.Println("worker enroll [--replace] | start | stop | status [--json] | pause [--no-checkpoint] [--reason <text>] | resume | policy <show|set|reset> | version")
		return nil
	}
	if args[0] == "version" {
		fmt.Println(buildinfo.String("worker"))
		return nil
	}
	dir, err := localstate.Directory("FABRIC_WORKER_STATE", "worker")
	if err != nil {
		return err
	}
	// Offline owner-control subcommands work strictly against FABRIC_WORKER_STATE
	// without acquiring the Worker state lock or contacting the Controller.
	switch args[0] {
	case "stop":
		if len(args) != 1 {
			return errors.New("usage: worker stop")
		}
		return ownerStop(context.Background(), dir, serviceSweepRuntime(dir), os.Stdout)
	case "status":
		return runStatus(dir, args[1:], os.Stdout)
	case "pause":
		return runPause(dir, args[1:], os.Stdout)
	case "resume":
		if len(args) != 1 {
			return errors.New("usage: worker resume")
		}
		if err := localcontrol.ClearPaused(dir); err != nil {
			return err
		}
		fmt.Fprintln(os.Stdout, "local admission pause cleared")
		return nil
	case "policy":
		return runPolicy(dir, args[1:], os.Stdout)
	}
	unlock, err := localstate.Lock(dir)
	if err != nil {
		return errors.New("Worker state already in use or inaccessible")
	}
	defer unlock()
	autoEnrollFile := strings.TrimSpace(os.Getenv("FABRIC_AUTO_ENROLL_TOKEN_FILE"))
	caFile := os.Getenv("FABRIC_TRUSTED_CA")
	if autoEnrollFile != "" && caFile != "" {
		waitUntil := time.Now().Add(30 * time.Second)
		for time.Now().Before(waitUntil) {
			if info, serr := os.Stat(caFile); serr == nil && info.Size() > 0 {
				break
			}
			time.Sleep(250 * time.Millisecond)
		}
	}
	h, err := client.NewHTTP(os.Getenv("FABRIC_CONTROLLER_URL"), caFile)
	if err != nil {
		return err
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	switch args[0] {
	case "enroll":
		replace := len(args) == 2 && args[1] == "--replace"
		if len(args) != 1 && !replace {
			return errors.New("usage: worker enroll [--replace]")
		}
		name := os.Getenv("FABRIC_DEVICE_NAME")
		if !regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9 _.-]{0,63}$`).MatchString(name) {
			return errors.New("invalid FABRIC_DEVICE_NAME")
		}
		data, err := io.ReadAll(io.LimitReader(os.Stdin, 1024))
		if err != nil {
			return errors.New("cannot read enrollment token")
		}
		token := strings.TrimSpace(string(data))
		if len(token) != 43 {
			return errors.New("invalid enrollment token")
		}
		id, err := h.Enroll(ctx, dir, name, token, replace)
		if err != nil {
			return fmt.Errorf("enrollment failed; reconcile token with administrator: %w", err)
		}
		fmt.Println(id)
		return nil
	case "start":
		if len(args) != 1 {
			return errors.New("usage: worker start")
		}
		addr := os.Getenv("FABRIC_GRPC_ADDRESS")
		host, port, err := net.SplitHostPort(addr)
		portNumber, portErr := strconv.Atoi(port)
		if err != nil || host == "" || portErr != nil || portNumber < 1 || portNumber > 65535 {
			return errors.New("invalid FABRIC_GRPC_ADDRESS")
		}
		parseBoundedOptU32 := func(env string, minVal, maxVal uint64) (uint32, error) {
			raw := strings.TrimSpace(os.Getenv(env))
			if raw == "" {
				return 0, nil
			}
			v, perr := strconv.ParseUint(raw, 10, 32)
			if perr != nil || v < minVal || v > maxVal {
				return 0, fmt.Errorf("%s must be an integer between %d and %d", env, minVal, maxVal)
			}
			return uint32(v), nil
		}
		allocCPUCap, err := parseBoundedOptU32("FABRIC_ALLOCATABLE_CPU", 1, uint64(telemetry.MaxProtocolCPUCores))
		if err != nil {
			return err
		}
		allocMemCap, err := parseBoundedOptU32("FABRIC_ALLOCATABLE_MEMORY_MIB", 1, uint64(telemetry.MaxProtocolMemoryMiB))
		if err != nil {
			return err
		}
		runner := execution.Runner{
			State:              dir,
			Executable:         os.Getenv("FABRIC_SUM_EXECUTABLE"),
			Workspace:          os.Getenv("FABRIC_DEMO_WORKSPACE"),
			CgroupRoot:         strings.TrimSpace(os.Getenv("FABRIC_CGROUP_ROOT")),
			CgroupMemoryMaxMiB: allocMemCap,
		}
		if !filepath.IsAbs(runner.Executable) || !filepath.IsAbs(runner.Workspace) {
			return errors.New("absolute executable and workspace paths required")
		}
		var idle *policy.IdleGate
		switch os.Getenv("FABRIC_IDLE_ONLY") {
		case "", "false":
		case "true":
			threshold := 5 * time.Minute
			if raw := os.Getenv("FABRIC_IDLE_THRESHOLD"); raw != "" {
				threshold, err = time.ParseDuration(raw)
				if err != nil || threshold < time.Second || threshold > 24*time.Hour {
					return errors.New("FABRIC_IDLE_THRESHOLD must be between 1s and 24h")
				}
			}
			idle = &policy.IdleGate{Threshold: threshold}
		default:
			return errors.New("FABRIC_IDLE_ONLY must be true or false")
		}
		gpuExecutable := os.Getenv("FABRIC_GPU_EXECUTABLE")
		var gpu *telemetry.GPUInventory
		if gpuExecutable != "" {
			if idle == nil || !filepath.IsAbs(gpuExecutable) {
				return errors.New("GPU requires FABRIC_IDLE_ONLY=true and an absolute FABRIC_GPU_EXECUTABLE")
			}
			gpu = telemetry.NewGPUInventory(execution.Clock, telemetry.ProbeNVIDIA)
		}
		batchExecutable := os.Getenv("FABRIC_BATCH_EXECUTABLE")
		if batchExecutable != "" && !filepath.IsAbs(batchExecutable) {
			return errors.New("FABRIC_BATCH_EXECUTABLE must be an absolute path")
		}
		inventoryExecutable := os.Getenv("FABRIC_INVENTORY_EXECUTABLE")
		if inventoryExecutable != "" && !filepath.IsAbs(inventoryExecutable) {
			return errors.New("FABRIC_INVENTORY_EXECUTABLE must be an absolute path")
		}
		var allowOwnerExec bool
		switch strings.ToLower(strings.TrimSpace(os.Getenv("FABRIC_ALLOW_OWNER_EXEC"))) {
		case "", "false":
		case "true":
			allowOwnerExec = true
		default:
			return errors.New("FABRIC_ALLOW_OWNER_EXEC must be true or false")
		}
		var containerRunner *execution.ContainerRunner
		if goTestImg := strings.TrimSpace(os.Getenv("FABRIC_GOTEST_IMAGE")); goTestImg != "" {
			watchdogExe := strings.TrimSpace(os.Getenv("FABRIC_WATCHDOG_EXECUTABLE"))
			if !filepath.IsAbs(watchdogExe) {
				return errors.New("FABRIC_WATCHDOG_EXECUTABLE must be an absolute path when FABRIC_GOTEST_IMAGE is set")
			}
			prof, perr := execution.DefaultGoTestProfileForArch(goTestImg, "", os.Getenv("FABRIC_GOTEST_ARCH"))
			if perr != nil {
				return fmt.Errorf("invalid FABRIC_GOTEST_IMAGE or FABRIC_GOTEST_ARCH: %w", perr)
			}
			parseOptUint32 := func(env string, target *uint32) error {
				raw := strings.TrimSpace(os.Getenv(env))
				if raw == "" {
					return nil
				}
				v, err := strconv.ParseUint(raw, 10, 32)
				if err != nil || v == 0 {
					return fmt.Errorf("invalid %s", env)
				}
				*target = uint32(v)
				return nil
			}
			for _, item := range []struct {
				name string
				dst  *uint32
			}{
				{"FABRIC_GOTEST_MAX_CPU", &prof.MaxCPUCores},
				{"FABRIC_GOTEST_MAX_MEMORY_MIB", &prof.MaxMemoryMiB},
				{"FABRIC_GOTEST_MAX_PIDS", &prof.MaxPIDs},
				{"FABRIC_GOTEST_TMP_MIB", &prof.TmpMiB},
				{"FABRIC_GOTEST_CACHE_MIB", &prof.CacheMiB},
				{"FABRIC_GOTEST_MAX_TIMEOUT", &prof.MaxTimeoutSeconds},
			} {
				if err := parseOptUint32(item.name, item.dst); err != nil {
					return err
				}
			}
			if err := prof.Validate(); err != nil {
				return fmt.Errorf("invalid go-test profile limits: %w", err)
			}
			containerRunner = &execution.ContainerRunner{
				State:          dir,
				DockerBinary:   strings.TrimSpace(os.Getenv("FABRIC_DOCKER_BIN")),
				WatchdogBinary: watchdogExe,
				Profiles:       []execution.ContainerProfile{prof},
			}
		}
		var serviceSupervisor *runtimeworker.ServiceSupervisor
		svcPolicy := strings.ToUpper(strings.TrimSpace(os.Getenv("FABRIC_SERVICE_POLICY")))
		if svcPolicy == "" {
			svcPolicy = execution.ServicePolicyDisabled
		}
		if svcPolicy != execution.ServicePolicyDisabled && svcPolicy != execution.ServicePolicyOnDemand && svcPolicy != execution.ServicePolicyAlwaysOn {
			return errors.New("FABRIC_SERVICE_POLICY must be DISABLED, ON_DEMAND, or ALWAYS_ON")
		}
		if idle != nil && svcPolicy == execution.ServicePolicyAlwaysOn {
			return errors.New("idle-only Worker (FABRIC_IDLE_ONLY=true) refuses FABRIC_SERVICE_POLICY=ALWAYS_ON")
		}
		if svcImg := strings.TrimSpace(os.Getenv("FABRIC_SERVICE_DEMO_IMAGE")); svcImg != "" && svcPolicy != execution.ServicePolicyDisabled {
			sprof, serr := execution.DefaultServiceDemoProfile(svcImg, "", "")
			if serr != nil {
				return fmt.Errorf("invalid FABRIC_SERVICE_DEMO_IMAGE: %w", serr)
			}
			parseOptU32 := func(env string, def uint32) (uint32, error) {
				raw := strings.TrimSpace(os.Getenv(env))
				if raw == "" {
					return def, nil
				}
				v, err := strconv.ParseUint(raw, 10, 32)
				if err != nil || v == 0 {
					return 0, fmt.Errorf("invalid %s", env)
				}
				return uint32(v), nil
			}
			maxCPU, err := parseOptU32("FABRIC_SERVICE_MAX_CPU", 2)
			if err != nil {
				return err
			}
			maxMem, err := parseOptU32("FABRIC_SERVICE_MAX_MEMORY_MIB", 512)
			if err != nil {
				return err
			}
			portStart, err := parseOptU32("FABRIC_SERVICE_PORT_START", 19100)
			if err != nil {
				return err
			}
			portEnd, err := parseOptU32("FABRIC_SERVICE_PORT_END", 19199)
			if err != nil {
				return err
			}
			if portStart < 1024 || portEnd < portStart || portEnd > 65535 {
				return errors.New("FABRIC_SERVICE_PORT_START/END must be valid range in 1024..65535")
			}
			tokFile := strings.TrimSpace(os.Getenv("FABRIC_SERVICE_TOKEN_FILE"))
			if tokFile != "" {
				if !filepath.IsAbs(tokFile) {
					return errors.New("FABRIC_SERVICE_TOKEN_FILE must be an absolute path")
				}
				// Fail closed: an empty token would otherwise start the service open.
				if err := execution.ValidateServiceTokenFile(tokFile); err != nil {
					return fmt.Errorf("invalid FABRIC_SERVICE_TOKEN_FILE: %w", err)
				}
				sprof.AuthRequired = true
			}
			if err := sprof.Validate(); err != nil {
				return fmt.Errorf("invalid service-demo profile: %w", err)
			}
			serviceSupervisor = &runtimeworker.ServiceSupervisor{
				Runtime: &execution.DockerServiceRuntime{
					State:        dir,
					DockerBinary: strings.TrimSpace(os.Getenv("FABRIC_DOCKER_BIN")),
					Profiles:     []execution.ServiceProfile{sprof},
				},
				Profiles:       []execution.ServiceProfile{sprof},
				StateDir:       dir,
				Policy:         svcPolicy,
				IdleOnly:       idle != nil,
				MaxCPU:         maxCPU,
				MaxMemoryMiB:   maxMem,
				PortRangeStart: portStart,
				PortRangeEnd:   portEnd,
				TokenFile:      tokFile,
			}
		}
		if serviceSupervisor != nil {
			// defer LoadIdentity until optional auto-enrollment completes below
		}
		if autoEnrollFile != "" {
			if _, serr := os.Stat(filepath.Join(dir, "identity.json")); os.IsNotExist(serr) {
				devName := strings.TrimSpace(os.Getenv("FABRIC_DEVICE_NAME"))
				if devName == "" {
					devName = "compose-worker"
				}
				waitUntil := time.Now().Add(30 * time.Second)
				var enrolledID string
				var lastErr error
				for time.Now().Before(waitUntil) && ctx.Err() == nil {
					rawTok, rerr := os.ReadFile(autoEnrollFile)
					if rerr != nil {
						lastErr = rerr
						time.Sleep(300 * time.Millisecond)
						continue
					}
					tok := strings.TrimSpace(string(rawTok))
					if len(tok) != 43 {
						lastErr = errors.New("waiting for valid 43-char bootstrap enrollment token")
						time.Sleep(300 * time.Millisecond)
						continue
					}
					id, eerr := h.Enroll(ctx, dir, devName, tok, false)
					if eerr != nil {
						lastErr = eerr
						time.Sleep(500 * time.Millisecond)
						continue
					}
					enrolledID = id
					_ = os.Remove(autoEnrollFile)
					slog.Info("worker auto-enrolled via bootstrap handoff", "device", enrolledID, "name", devName)
					break
				}
				if enrolledID == "" {
					return fmt.Errorf("auto-enrollment timed out: %w", lastErr)
				}
			}
		}
		identity, pair, err := client.LoadIdentity(dir, h.Roots)
		if err != nil {
			return err
		}
		unlockIdentity, err := localstate.LockIdentity(pair.Certificate[0])
		if err != nil {
			return errors.New("Worker certificate already in use or inaccessible")
		}
		defer unlockIdentity()
		conn, err := grpc.NewClient("dns:///"+addr,
			grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{RootCAs: h.Roots, Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS13})),
			grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(65536), grpc.MaxCallSendMsgSize(65536)),
			grpc.WithConnectParams(grpc.ConnectParams{Backoff: backoff.Config{BaseDelay: time.Second, Multiplier: 1.4, Jitter: 0.2, MaxDelay: 2 * time.Second}, MinConnectTimeout: 3 * time.Second}))
		if err != nil {
			return errors.New("cannot configure Worker connection")
		}
		defer conn.Close()
		serviceSupervisor, err = prepareServices(ctx, dir, identity.Device, serviceSweepRuntime(dir), serviceSupervisor)
		if err != nil {
			return err
		}
		if err = os.Remove(filepath.Join(dir, "stop")); err != nil && !os.IsNotExist(err) {
			return errors.New("cannot clear owner stop")
		}
		if containerRunner != nil {
			containerRunner.DeviceID = identity.Device
		}
		if serviceSupervisor != nil {
			serviceSupervisor.Device = identity.Device
			if dr, ok := serviceSupervisor.Runtime.(*execution.DockerServiceRuntime); ok {
				dr.DeviceID = identity.Device
			}
		}
		w := runtimeworker.Worker{
			Client:          pb.NewWorkerServiceClient(conn),
			OutputClient:    outputrpc.NewClient(conn),
			Runner:          runner,
			Expires:         identity.Expires,
			Device:          identity.Device,
			Idle:            idle,
			DefaultIdleOnly: idle != nil,
			DefaultIdleThreshold: func() time.Duration {
				if idle != nil {
					return idle.Threshold
				}
				return 5 * time.Minute
			}(),
			DefaultCooldown:         policy.ActivityCooldown,
			AllocatableCPUCap:       allocCPUCap,
			AllocatableMemoryMiBCap: allocMemCap,
			GPU:                     gpu,
			GPUExecutable:           gpuExecutable,
			BatchExecutable:         batchExecutable,
			InventoryExecutable:     inventoryExecutable,
			AllowOwnerExec:          allowOwnerExec,
			Container:               containerRunner,
			Services:                serviceSupervisor,
		}
		return w.Run(ctx)
	default:
		return errors.New("unknown Worker command")
	}
}

func serviceSweepRuntime(dir string) *execution.DockerServiceRuntime {
	return &execution.DockerServiceRuntime{State: dir, DockerBinary: strings.TrimSpace(os.Getenv("FABRIC_DOCKER_BIN"))}
}

func runStatus(dir string, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("status", flag.ContinueOnError)
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("usage: worker status [--json]")
	}
	view, readErr := localcontrol.ReadStatus(dir, time.Now().UTC())
	pol, hasPol, polErr := localcontrol.ReadPolicy(dir)
	if polErr != nil {
		view.PolicyError = true
	}
	if *asJSON {
		payload := map[string]any{
			"status":        view,
			"policy_exists": hasPol,
		}
		if hasPol && polErr == nil {
			payload["policy"] = pol
		}
		if polErr != nil {
			payload["policy_error"] = localcontrol.SanitizeError(polErr.Error())
		}
		if readErr != nil {
			payload["status_error"] = localcontrol.SanitizeError(readErr.Error())
		}
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		return enc.Encode(payload)
	}
	fmt.Fprintf(out, "State: %s (live=%v, connectivity=%s)\n", view.AdmissionState, view.Live, view.Connectivity)
	if view.DeviceID != "" {
		fmt.Fprintf(out, "Device: %s (pid=%d)\n", view.DeviceID, view.WorkerPID)
	}
	fmt.Fprintf(out, "Paused: %v | Emergency stop marker: %v\n", view.Paused, view.StopMarker)
	if view.AdmissionState == localcontrol.StateStoppingEmergency {
		fmt.Fprintln(out, "Emergency stop requested; waiting for worker exit (not yet confirmed)")
	}
	if view.ActiveJob != nil {
		cp := ""
		if view.ActiveJob.CheckpointProgress != "" {
			cp = " checkpoint=" + view.ActiveJob.CheckpointProgress
		}
		fmt.Fprintf(out, "Active job: %s (%s, %s)%s\n", view.ActiveJob.JobID, view.ActiveJob.AttemptID, view.ActiveJob.CommandID, cp)
	}
	if len(view.ActiveServices) > 0 {
		fmt.Fprintf(out, "Active services: %d\n", len(view.ActiveServices))
	}
	if view.EffectivePolicy.Source != "" {
		fmt.Fprintf(out, "Policy: source=%s idle_only=%v threshold=%ds cooldown=%ds quiet_windows=%d blocked_apps=%d\n",
			view.EffectivePolicy.Source,
			view.EffectivePolicy.IdleOnly,
			view.EffectivePolicy.IdleThresholdSeconds,
			view.EffectivePolicy.CooldownSeconds,
			view.EffectivePolicy.QuietHoursCount,
			view.EffectivePolicy.BlockedExecutablesCount,
		)
	}
	if polErr != nil {
		fmt.Fprintf(out, "Policy error (fail-closed): %s\n", localcontrol.SanitizeError(polErr.Error()))
	} else if view.LastError != "" {
		fmt.Fprintf(out, "Error [%s]: %s\n", view.LastErrorCode, view.LastError)
	}
	return nil
}

func runPause(dir string, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("pause", flag.ContinueOnError)
	noCheckpoint := fs.Bool("no-checkpoint", false, "block new work without checkpointing/stopping an active job")
	reason := fs.String("reason", "CLI_LOCAL_PAUSE", "local pause reason")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("usage: worker pause [--no-checkpoint] [--reason <text>]")
	}
	if err := localcontrol.SetPaused(dir, *reason, !*noCheckpoint); err != nil {
		return err
	}
	fmt.Fprintf(out, "local admission pause recorded (checkpoint_running=%v)\n", !*noCheckpoint)
	return nil
}

func runPolicy(dir string, args []string, out io.Writer) error {
	if len(args) == 0 || args[0] == "show" {
		if len(args) > 1 {
			return errors.New("usage: worker policy show")
		}
		pol, exists, err := localcontrol.ReadPolicy(dir)
		if err != nil {
			return fmt.Errorf("policy.json invalid (fail-closed): %w", err)
		}
		if !exists {
			fmt.Fprintln(out, "no local policy.json override (using startup environment policy)")
			return nil
		}
		// Fields absent from the output keep the Worker's startup values.
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		return enc.Encode(pol)
	}
	switch args[0] {
	case "reset":
		if len(args) != 1 {
			return errors.New("usage: worker policy reset")
		}
		if err := os.Remove(filepath.Join(dir, localcontrol.PolicyFile)); err != nil && !os.IsNotExist(err) {
			return err
		}
		fmt.Fprintln(out, "local policy.json removed (Worker will revert to startup environment policy)")
		return nil
	case "set":
		fs := flag.NewFlagSet("policy set", flag.ContinueOnError)
		idleOnlyStr := fs.String("idle-only", "", "true or false")
		idleThresholdStr := fs.String("idle-threshold", "", "duration between 1s and 24h (e.g. 5m)")
		cooldownStr := fs.String("cooldown", "", "duration between 0s and 1h (e.g. 2s)")
		quietStr := fs.String("quiet-hours", "", "comma-separated HH:MM-HH:MM windows (empty clears)")
		blockExeStr := fs.String("block-exe", "", "comma-separated lowercase .exe basenames (empty clears)")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if fs.NArg() != 0 {
			return errors.New("usage: worker policy set [--idle-only true|false] [--idle-threshold 5m] [--cooldown 2s] [--quiet-hours HH:MM-HH:MM,...] [--block-exe app.exe,...]")
		}
		seen := map[string]bool{}
		fs.Visit(func(f *flag.Flag) { seen[f.Name] = true })
		if len(seen) == 0 {
			return errors.New("specify at least one policy flag")
		}
		// A new policy.json holds only the flags given here; idle_only and the
		// other unset fields keep the Worker's startup values.
		pol, err := localcontrol.LoadOrSeedPolicy(dir)
		if err != nil {
			return fmt.Errorf("existing policy.json is invalid; fix it or run worker policy reset first: %w", err)
		}
		if seen["idle-only"] {
			var on bool
			switch strings.ToLower(strings.TrimSpace(*idleOnlyStr)) {
			case "true":
				on = true
			case "false":
				on = false
			default:
				return errors.New("--idle-only must be true or false")
			}
			pol.IdleOnly = &on
		}
		if seen["idle-threshold"] {
			d, derr := time.ParseDuration(strings.TrimSpace(*idleThresholdStr))
			if derr != nil || d < time.Second || d > 24*time.Hour || d%time.Second != 0 {
				return errors.New("--idle-threshold must be a whole-second duration between 1s and 24h")
			}
			th := int(d / time.Second)
			pol.IdleThresholdSeconds = &th
		}
		if seen["cooldown"] {
			d, derr := time.ParseDuration(strings.TrimSpace(*cooldownStr))
			if derr != nil || d < 0 || d > time.Hour || d%time.Second != 0 {
				return errors.New("--cooldown must be a whole-second duration between 0s and 1h")
			}
			cd := int(d / time.Second)
			pol.CooldownSeconds = &cd
		}
		if seen["quiet-hours"] {
			raw := strings.TrimSpace(*quietStr)
			if raw == "" {
				pol.QuietHours = nil
			} else {
				var windows []localcontrol.QuietHourWindow
				for _, part := range strings.Split(raw, ",") {
					start, end, ok := strings.Cut(strings.TrimSpace(part), "-")
					if !ok {
						return fmt.Errorf("invalid quiet window %q (expected HH:MM-HH:MM)", part)
					}
					windows = append(windows, localcontrol.QuietHourWindow{Start: strings.TrimSpace(start), End: strings.TrimSpace(end)})
				}
				pol.QuietHours = windows
			}
		}
		if seen["block-exe"] {
			raw := strings.TrimSpace(*blockExeStr)
			if raw == "" {
				pol.BlockedExecutables = nil
			} else {
				var exes []string
				for i, part := range strings.Split(raw, ",") {
					norm, nerr := localcontrol.NormalizeExecutableName(part)
					if nerr != nil {
						return fmt.Errorf("--block-exe entry %d: %w", i+1, nerr)
					}
					exes = append(exes, norm)
				}
				pol.BlockedExecutables = exes
			}
		}
		if err := localcontrol.WritePolicy(dir, pol); err != nil {
			return err
		}
		fmt.Fprintln(out, "local policy.json updated")
		return nil
	default:
		return errors.New("usage: worker policy <show|set|reset>")
	}
}

// ownerStop records the stop marker first, so a running Worker stops even if
// the sweep fails, then force-removes this Worker's labeled service containers
// whether or not the Worker or its service supervisor is running. It runs
// without the state lock and never writes the service journal.
func ownerStop(ctx context.Context, dir string, rt execution.ServiceRuntime, out io.Writer) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	removed, err := localcontrol.TriggerEmergencyStop(ctx, dir, func(sctx context.Context) ([]string, error) {
		items, serr := execution.SweepOwnedServices(sctx, rt)
		ids := make([]string, 0, len(items))
		for _, it := range items {
			ids = append(ids, it.ID)
		}
		return ids, serr
	})
	switch {
	case err == nil:
		fmt.Fprintf(out, "owner stop recorded; removed %d managed service containers\n", len(removed))
		return nil
	case errors.Is(err, execution.ErrUncertain):
		return fmt.Errorf("owner stop recorded, but managed service container removal is unverified: %w", err)
	default:
		// Without a reachable Docker daemon nothing can be listed. The marker
		// stays, and the next Worker start sweeps again before clearing it.
		fmt.Fprintln(out, "owner stop recorded; Docker unreachable, service container sweep deferred to the next Worker start")
		return nil
	}
}

// prepareServices runs under the Worker state lock before the stop marker is
// cleared. After an owner stop, or whenever services are disabled, it sweeps
// every labeled service container so none survives into this run. After an
// owner stop it also turns journaled instances into STOPPED tombstones. When
// services are disabled but service state remains, it returns a drain-only
// supervisor that confirms the leftovers STOPPED to the Controller and exits.
func prepareServices(ctx context.Context, dir, device string, rt *execution.DockerServiceRuntime, configured *runtimeworker.ServiceSupervisor) (*runtimeworker.ServiceSupervisor, error) {
	ownerStopped := runtimeworker.Stopped(dir)
	if !ownerStopped && configured != nil {
		// The supervisor reconciles running containers against the Controller.
		return configured, nil
	}
	sweepCtx, cancel := context.WithTimeout(ctx, time.Minute)
	removed, err := execution.SweepOwnedServices(sweepCtx, rt)
	cancel()
	if err != nil {
		if ownerStopped && errors.Is(err, execution.ErrUncertain) {
			return nil, fmt.Errorf("owner stop is in effect and managed service containers could not be removed; remove them, then start again: %w", err)
		}
		slog.Warn("managed service container sweep unavailable at startup", "error", err.Error())
	} else if len(removed) > 0 {
		slog.Warn("removed managed service containers at startup", "count", len(removed), "owner_stop", ownerStopped)
	}
	if ownerStopped {
		if _, terr := runtimeworker.TombstoneServiceJournal(dir, device, "emergency stop terminated local service"); terr != nil {
			return nil, fmt.Errorf("cannot record owner stop in service journal: %w", terr)
		}
	}
	if configured != nil {
		return configured, nil
	}
	leftover, serr := runtimeworker.HasServiceState(dir, device)
	if serr != nil {
		return nil, serr
	}
	if !leftover && len(removed) == 0 {
		return nil, nil
	}
	rt.DeviceID = device
	return &runtimeworker.ServiceSupervisor{
		Runtime:  rt,
		StateDir: dir,
		Device:   device,
		Policy:   execution.ServicePolicyDisabled,
		Drain:    true,
	}, nil
}
