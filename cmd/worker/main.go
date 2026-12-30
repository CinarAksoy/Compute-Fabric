package main

import (
	"context"
	"crypto/tls"
	"errors"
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

	"github.com/CinarAksoy/Compute-Fabric/internal/client"
	"github.com/CinarAksoy/Compute-Fabric/internal/execution"
	"github.com/CinarAksoy/Compute-Fabric/internal/localstate"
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
		fmt.Println("worker enroll [--replace] | start | stop")
		return nil
	}
	dir, err := localstate.Directory("FABRIC_WORKER_STATE", "worker")
	if err != nil {
		return err
	}
	if args[0] == "stop" && len(args) == 1 {
		return ownerStop(context.Background(), dir, serviceSweepRuntime(dir), os.Stdout)
	}
	unlock, err := localstate.Lock(dir)
	if err != nil {
		return errors.New("Worker state already in use or inaccessible")
	}
	defer unlock()
	h, err := client.NewHTTP(os.Getenv("FABRIC_CONTROLLER_URL"), os.Getenv("FABRIC_TRUSTED_CA"))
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
		runner := execution.Runner{State: dir, Executable: os.Getenv("FABRIC_SUM_EXECUTABLE"), Workspace: os.Getenv("FABRIC_DEMO_WORKSPACE")}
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
		var containerRunner *execution.ContainerRunner
		if goTestImg := strings.TrimSpace(os.Getenv("FABRIC_GOTEST_IMAGE")); goTestImg != "" {
			watchdogExe := strings.TrimSpace(os.Getenv("FABRIC_WATCHDOG_EXECUTABLE"))
			if !filepath.IsAbs(watchdogExe) {
				return errors.New("FABRIC_WATCHDOG_EXECUTABLE must be an absolute path when FABRIC_GOTEST_IMAGE is set")
			}
			prof, perr := execution.DefaultGoTestProfile(goTestImg, "")
			if perr != nil {
				return fmt.Errorf("invalid FABRIC_GOTEST_IMAGE: %w", perr)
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
		w := runtimeworker.Worker{Client: pb.NewWorkerServiceClient(conn), Runner: runner, Expires: identity.Expires, Device: identity.Device, Idle: idle, GPU: gpu, GPUExecutable: gpuExecutable, BatchExecutable: batchExecutable, InventoryExecutable: inventoryExecutable, Container: containerRunner, Services: serviceSupervisor}
		return w.Run(ctx)
	default:
		return errors.New("unknown Worker command")
	}
}

func serviceSweepRuntime(dir string) *execution.DockerServiceRuntime {
	return &execution.DockerServiceRuntime{State: dir, DockerBinary: strings.TrimSpace(os.Getenv("FABRIC_DOCKER_BIN"))}
}

// ownerStop records the stop marker first, so a running Worker stops even if
// the sweep fails, then force-removes this Worker's labeled service containers
// whether or not the Worker or its service supervisor is running. It runs
// without the state lock and never writes the service journal.
func ownerStop(ctx context.Context, dir string, rt execution.ServiceRuntime, out io.Writer) error {
	if err := localstate.Write(filepath.Join(dir, "stop"), []byte("owner stop")); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	removed, err := execution.SweepOwnedServices(ctx, rt)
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
