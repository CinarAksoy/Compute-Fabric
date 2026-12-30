package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/apps/tray"
	"github.com/CinarAksoy/Compute-Fabric/internal/localstate"
)

type config struct {
	stateDir     string
	dashboardURL string
	dockerBin    string
	pollInterval time.Duration
}

func parseConfig(args []string) (config, error) {
	fs := flag.NewFlagSet("fabric-tray", flag.ContinueOnError)
	stateFlag := fs.String("state-dir", os.Getenv("FABRIC_WORKER_STATE"), "Worker local state directory")
	dashFlag := fs.String("dashboard-url", os.Getenv("FABRIC_DASHBOARD_URL"), "Loopback Owner Dashboard URL (default http://127.0.0.1:18080)")
	dockerFlag := fs.String("docker-bin", strings.TrimSpace(os.Getenv("FABRIC_DOCKER_BIN")), "Optional Docker CLI path for emergency stop container sweep")
	pollFlag := fs.Duration("poll-interval", time.Second, "Local status.json refresh interval")
	if err := fs.Parse(args); err != nil {
		return config{}, err
	}
	if fs.NArg() != 0 {
		return config{}, errors.New("unexpected positional arguments")
	}
	dashURL, err := tray.ValidateDashboardURL(*dashFlag)
	if err != nil {
		return config{}, err
	}
	poll := *pollFlag
	if poll < 250*time.Millisecond || poll > 30*time.Second {
		return config{}, errors.New("--poll-interval must be between 250ms and 30s")
	}
	dir := strings.TrimSpace(*stateFlag)
	if dir != "" {
		prev, had := os.LookupEnv("FABRIC_WORKER_STATE")
		_ = os.Setenv("FABRIC_WORKER_STATE", dir)
		defer func() {
			if had {
				_ = os.Setenv("FABRIC_WORKER_STATE", prev)
			} else {
				_ = os.Unsetenv("FABRIC_WORKER_STATE")
			}
		}()
	}
	dir, err = localstate.Directory("FABRIC_WORKER_STATE", "worker")
	if err != nil {
		return config{}, err
	}
	return config{
		stateDir:     dir,
		dashboardURL: dashURL,
		dockerBin:    *dockerFlag,
		pollInterval: poll,
	}, nil
}

func main() {
	cfg, err := parseConfig(os.Args[1:])
	if err != nil {
		fmt.Fprintf(os.Stderr, "fabric-tray: %v\n", err)
		os.Exit(1)
	}
	if err := runTray(cfg); err != nil {
		fmt.Fprintf(os.Stderr, "fabric-tray: %v\n", err)
		os.Exit(1)
	}
}
