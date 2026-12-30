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

	"github.com/CinarAksoy/Compute-Fabric/internal/dashboard"
)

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
	tokenFile := fs.String("token-file", os.Getenv("FABRIC_CALLER_TOKEN_FILE"), "Path to owner bearer token file (preferred over FABRIC_CALLER_TOKEN)")
	openFlag := fs.Bool("open", false, "Open the default browser to the loopback dashboard URL")
	devProxy := fs.String("dev-proxy", "", "Development-only loopback Vite dev server URL")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("unexpected positional arguments")
	}

	token := os.Getenv("FABRIC_CALLER_TOKEN")
	if *tokenFile != "" {
		data, err := os.ReadFile(*tokenFile)
		if err != nil {
			return errors.New("caller token file unreadable")
		}
		token = strings.TrimSpace(string(data))
	}
	if token == "" {
		return errors.New("owner bearer token required via --token-file / FABRIC_CALLER_TOKEN_FILE or FABRIC_CALLER_TOKEN")
	}

	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	srv, err := dashboard.NewServer(dashboard.Config{
		ListenAddr:    *listenAddr,
		ControllerURL: *controllerURL,
		TrustedCA:     *trustedCA,
		Token:         token,
		DevProxyURL:   *devProxy,
		Logger:        logger,
	})
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	return srv.ListenAndServe(ctx, func(u string) {
		logger.Info("fabric-dashboard listening (loopback-only)", "url", u, "controller", *controllerURL)
		fmt.Printf("Compute Fabric Owner Dashboard: %s\n", u)
		if *openFlag {
			_ = openBrowser(u)
		}
	})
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
	return cmd.Start()
}
