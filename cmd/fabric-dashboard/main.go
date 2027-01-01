package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"strings"
	"syscall"

	"github.com/CinarAksoy/Compute-Fabric/internal/buildinfo"
	"github.com/CinarAksoy/Compute-Fabric/internal/client"
	"github.com/CinarAksoy/Compute-Fabric/internal/dashboard"
	"github.com/CinarAksoy/Compute-Fabric/internal/localcontrol"
	"github.com/CinarAksoy/Compute-Fabric/internal/localstate"
)

const callerTokenEnv = "FABRIC_CALLER_TOKEN"

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "fabric-dashboard: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("fabric-dashboard", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	listenDefault := os.Getenv("FABRIC_DASHBOARD_LISTEN")
	if listenDefault == "" {
		listenDefault = dashboard.DefaultListenAddr
	}
	listenAddr := fs.String("listen", listenDefault, "Strict loopback listen address (127.0.0.1:<port> or [::1]:<port>)")
	controllerURL := fs.String("controller-url", os.Getenv("FABRIC_CONTROLLER_URL"), "Controller HTTPS origin")
	trustedCA := fs.String("trusted-ca", os.Getenv("FABRIC_TRUSTED_CA"), "Path to Controller trusted CA PEM")
	tokenFile := fs.String("token-file", os.Getenv("FABRIC_CALLER_TOKEN_FILE"), "Path to owner bearer token file, re-read per request (preferred over FABRIC_CALLER_TOKEN)")
	openFlag := fs.Bool("open", false, "Open the default browser to the one-time loopback launch URL")
	devProxy := fs.String("dev-proxy", "", "Development-only loopback Vite dev server URL")
	workerState := fs.String("worker-state", os.Getenv("FABRIC_WORKER_STATE"), "Optional local Worker state directory for same-host controls")
	dockerBin := fs.String("docker-bin", strings.TrimSpace(os.Getenv("FABRIC_DOCKER_BIN")), "Optional Docker CLI path for local emergency stop container sweep")
	showVersion := fs.Bool("version", false, "Print version metadata and exit")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *showVersion {
		fmt.Println(buildinfo.String("fabric-dashboard"))
		return nil
	}
	if fs.NArg() != 0 {
		return errors.New("unexpected positional arguments")
	}
	if *controllerURL == "" || *trustedCA == "" || (*tokenFile == "" && os.Getenv(callerTokenEnv) == "") {
		if os.Getenv("FABRIC_CLI_STATE") == "" {
			if cURL, cCA, cTok, ok := client.ResolveLocalComposeBundle(); ok {
				if *controllerURL == "" {
					*controllerURL = cURL
				}
				if *trustedCA == "" {
					*trustedCA = cCA
				}
				if *tokenFile == "" && os.Getenv(callerTokenEnv) == "" {
					*tokenFile = cTok
				}
			}
		}
	}
	if *controllerURL == "" || *trustedCA == "" || (*tokenFile == "" && os.Getenv(callerTokenEnv) == "") {
		if cliDir, derr := localstate.Directory("FABRIC_CLI_STATE", "cli"); derr == nil {
			if prof, ok, perr := client.LoadProfile(cliDir); perr != nil {
				return perr
			} else if ok {
				if *controllerURL == "" {
					*controllerURL = prof.ControllerURL
				}
				if *trustedCA == "" {
					*trustedCA = prof.TrustedCA
				}
				if *tokenFile == "" && os.Getenv(callerTokenEnv) == "" {
					*tokenFile = prof.TokenFile
				}
			}
		}
	}
	var localWorkerDir string
	if ws := strings.TrimSpace(*workerState); ws != "" {
		validated, verr := localcontrol.ValidateExistingStateDir(ws)
		if verr != nil {
			return fmt.Errorf("invalid --worker-state: %w", verr)
		}
		localWorkerDir = validated
	}

	cfg := dashboard.Config{
		ListenAddr:           *listenAddr,
		ControllerURL:        *controllerURL,
		TrustedCA:            *trustedCA,
		DevProxyURL:          *devProxy,
		LocalWorkerStateDir:  localWorkerDir,
		LocalWorkerDockerBin: *dockerBin,
		// Printed to stdout only, never to the structured log.
		OnLaunchURL: func(u string) {
			fmt.Printf("Launch URL used. Next one-time launch URL (for another browser): %s\n", u)
		},
	}
	if *tokenFile != "" {
		path := *tokenFile
		// Re-read per request, like fabric-mcp, so token rotation needs no restart.
		cfg.TokenProvider = func() (string, error) { return readTokenFile(path) }
		if _, err := cfg.TokenProvider(); err != nil {
			return err
		}
	} else {
		cfg.Token = os.Getenv(callerTokenEnv)
	}
	if cfg.Token == "" && cfg.TokenProvider == nil {
		return errors.New("owner bearer token required via --token-file / FABRIC_CALLER_TOKEN_FILE or FABRIC_CALLER_TOKEN")
	}

	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg.Logger = logger
	srv, err := dashboard.NewServer(cfg)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	return srv.ListenAndServe(ctx, func(u string) {
		// The structured log gets the bare origin; the launch token goes to stdout once.
		logger.Info("fabric-dashboard listening (loopback-only)", "url", u, "controller", *controllerURL)
		launch := srv.LaunchURL()
		fmt.Printf("Compute Fabric Owner Dashboard: %s\n", u)
		fmt.Printf("One-time launch URL (mints the browser session, then rotates): %s\n", launch)
		if *openFlag {
			if err := openBrowser(launch); err != nil {
				logger.Warn("could not open browser; open the launch URL manually", "error", err.Error())
			}
		}
	})
}

func readTokenFile(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", errors.New("caller token file unreadable")
	}
	tok := strings.TrimSpace(string(data))
	if tok == "" {
		return "", errors.New("caller token file is empty")
	}
	return tok, nil
}

// browserEnv drops the owner bearer token so a browser started by --open
// never inherits Controller credentials. Windows names are case-insensitive.
func browserEnv(environ []string) []string {
	out := make([]string, 0, len(environ))
	for _, kv := range environ {
		name, _, _ := strings.Cut(kv, "=")
		if strings.EqualFold(name, callerTokenEnv) {
			continue
		}
		out = append(out, kv)
	}
	return out
}

func openBrowser(rawURL string) error {
	u, err := url.Parse(rawURL)
	if err != nil || u.Scheme != "http" {
		return errors.New("refusing to open non-http loopback URL")
	}
	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "windows":
		// Avoid cmd.exe shell parsing when launching the default browser.
		cmd = exec.Command("rundll32", "url.dll,FileProtocolHandler", u.String())
	case "darwin":
		cmd = exec.Command("open", u.String())
	default:
		cmd = exec.Command("xdg-open", u.String())
	}
	cmd.Env = browserEnv(os.Environ())
	return cmd.Start()
}
