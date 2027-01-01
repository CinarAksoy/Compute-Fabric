package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/artifact"
	"github.com/CinarAksoy/Compute-Fabric/internal/bootstrap"
	"github.com/CinarAksoy/Compute-Fabric/internal/identity"
	"github.com/CinarAksoy/Compute-Fabric/internal/localstate"
	"github.com/CinarAksoy/Compute-Fabric/internal/outputrpc"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	"github.com/CinarAksoy/Compute-Fabric/internal/store"
	"github.com/CinarAksoy/Compute-Fabric/internal/transport"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		log.Print(err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	dsn := os.Getenv("FABRIC_DATABASE_URL")
	if dsn == "" {
		return errors.New("FABRIC_DATABASE_URL is required")
	}
	var callers *identity.ReloadableCallers
	var authority *identity.Authority
	var cert tls.Certificate
	var bootMat *bootstrap.Material
	var err error
	if len(args) == 0 {
		if bootDir := strings.TrimSpace(os.Getenv("FABRIC_BOOTSTRAP_DIR")); bootDir != "" {
			exportDir := strings.TrimSpace(os.Getenv("FABRIC_BOOTSTRAP_EXPORT_DIR"))
			var extraHosts []string
			if sans := strings.TrimSpace(os.Getenv("FABRIC_TLS_SANS")); sans != "" {
				extraHosts = append(extraHosts, sans)
			}
			bootMat, err = bootstrap.Ensure(bootDir, bootstrap.Options{
				Owner:               strings.TrimSpace(os.Getenv("FABRIC_BOOTSTRAP_OWNER")),
				ExtraHosts:          extraHosts,
				ExportDir:           exportDir,
				PublicControllerURL: strings.TrimSpace(os.Getenv("FABRIC_BOOTSTRAP_PUBLIC_URL")),
				WorldReadableExport: exportDir != "",
			})
			if err != nil {
				return fmt.Errorf("auto-bootstrap failed: %w", err)
			}
			setDefaultEnv := func(k, v string) {
				if os.Getenv(k) == "" {
					_ = os.Setenv(k, v)
				}
			}
			setDefaultEnv("FABRIC_HTTP_ADDR", "0.0.0.0:8443")
			setDefaultEnv("FABRIC_GRPC_ADDR", "0.0.0.0:8444")
			setDefaultEnv("FABRIC_TLS_CERT", bootMat.TLSCertPath)
			setDefaultEnv("FABRIC_TLS_KEY", bootMat.TLSKeyPath)
			setDefaultEnv("FABRIC_CA_CERT", bootMat.CACertPath)
			setDefaultEnv("FABRIC_CA_KEY", bootMat.CAKeyPath)
			setDefaultEnv("FABRIC_CALLERS_FILE", bootMat.CallersPath)
			setDefaultEnv("FABRIC_ARTIFACT_DIR", filepath.Join(bootDir, "artifacts"))
		}
		for _, key := range []string{"FABRIC_HTTP_ADDR", "FABRIC_GRPC_ADDR", "FABRIC_TLS_CERT", "FABRIC_TLS_KEY", "FABRIC_CA_CERT", "FABRIC_CA_KEY", "FABRIC_CALLERS_FILE"} {
			if os.Getenv(key) == "" {
				return fmt.Errorf("%s is required", key)
			}
		}
		callers, err = identity.NewReloadableCallers(os.Getenv("FABRIC_CALLERS_FILE"))
		if err != nil {
			return err
		}
		authority, err = identity.LoadAuthority(os.Getenv("FABRIC_CA_CERT"), os.Getenv("FABRIC_CA_KEY"))
		if err != nil {
			return err
		}
		cert, err = tls.LoadX509KeyPair(os.Getenv("FABRIC_TLS_CERT"), os.Getenv("FABRIC_TLS_KEY"))
		if err != nil {
			return errors.New("invalid server TLS certificate or key")
		}
		now := time.Now()
		if cert.Leaf == nil || now.Before(cert.Leaf.NotBefore) || !now.Before(cert.Leaf.NotAfter) {
			return errors.New("server TLS certificate is outside its validity period")
		}
	}
	startup, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	db, err := store.Open(startup, dsn)
	if err != nil {
		return errors.New("Controller database connection or schema initialization failed: " + safeDatabaseError(err))
	}
	defer db.Close()
	if artDir := os.Getenv("FABRIC_ARTIFACT_DIR"); artDir != "" {
		vol, err := artifact.OpenVolume(artDir)
		if err != nil {
			return fmt.Errorf("artifact volume initialization failed: %w", err)
		}
		cfg := store.StorageConfig{Volume: vol}
		if v := os.Getenv("FABRIC_STORAGE_BUDGET_BYTES"); v != "" {
			if n, err := strconv.ParseInt(v, 10, 64); err != nil || n <= 0 {
				return errors.New("invalid FABRIC_STORAGE_BUDGET_BYTES")
			} else {
				cfg.GlobalBudgetBytes = n
			}
		}
		if v := os.Getenv("FABRIC_SUBJECT_QUOTA_BYTES"); v != "" {
			if n, err := strconv.ParseInt(v, 10, 64); err != nil || n <= 0 {
				return errors.New("invalid FABRIC_SUBJECT_QUOTA_BYTES")
			} else {
				cfg.SubjectQuotaBytes = n
			}
		}
		if v := os.Getenv("FABRIC_UPLOAD_SESSION_TTL"); v != "" {
			if d, err := time.ParseDuration(v); err != nil || d <= 0 {
				return errors.New("invalid FABRIC_UPLOAD_SESSION_TTL")
			} else {
				cfg.UploadSessionTTL = d
			}
		}
		if v := os.Getenv("FABRIC_SNAPSHOT_TTL"); v != "" {
			if d, err := time.ParseDuration(v); err != nil || d <= 0 {
				return errors.New("invalid FABRIC_SNAPSHOT_TTL")
			} else {
				cfg.SnapshotTTL = d
			}
		}
		if v := os.Getenv("FABRIC_ARTIFACT_TTL"); v != "" {
			if d, err := time.ParseDuration(v); err != nil || d <= 0 {
				return errors.New("invalid FABRIC_ARTIFACT_TTL")
			} else {
				cfg.ArtifactTTL = d
			}
		}
		if v := os.Getenv("FABRIC_AUDIT_RETENTION"); v != "" {
			if d, err := time.ParseDuration(v); err != nil || d <= 0 {
				return errors.New("invalid FABRIC_AUDIT_RETENTION")
			} else {
				cfg.AuditRetention = d
			}
		}
		db.ConfigureStorage(cfg)
	}
	if len(args) > 0 {
		return admin(startup, db, args)
	}
	if err = db.Recover(startup); err != nil {
		return errors.New("Controller startup recovery failed")
	}
	if bootMat != nil {
		if enrollFile := strings.TrimSpace(os.Getenv("FABRIC_BOOTSTRAP_ENROLL_FILE")); enrollFile != "" {
			if activeCount, cerr := db.ActiveDeviceCount(startup, bootMat.Owner); cerr == nil && activeCount == 0 {
				if tok, ierr := db.IssueToken(startup, bootMat.Owner); ierr == nil {
					_ = os.MkdirAll(filepath.Dir(enrollFile), 0700)
					_ = localstate.Write(enrollFile, []byte(tok+"\n"))
				}
			}
		}
	}
	if db.Volume() != nil {
		if _, err = db.CleanupStorage(startup, true); err != nil {
			return errors.New("Controller artifact disk reconciliation failed")
		}
	}
	httpListener, err := net.Listen("tcp", os.Getenv("FABRIC_HTTP_ADDR"))
	if err != nil {
		return errors.New("HTTPS listener failed")
	}
	defer httpListener.Close()
	grpcListener, err := net.Listen("tcp", os.Getenv("FABRIC_GRPC_ADDR"))
	if err != nil {
		return errors.New("gRPC listener failed")
	}
	defer grpcListener.Close()
	httpTLS := &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}}
	workerTLS := httpTLS.Clone()
	workerTLS.ClientAuth = tls.RequireAndVerifyClientCert
	workerTLS.ClientCAs = authority.Roots
	requestLog := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	httpServer := &http.Server{Handler: transport.HTTP{Store: db, CallerSource: callers, Authority: authority, Logger: requestLog}.Handler(),
		TLSConfig: httpTLS, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 35 * time.Second, WriteTimeout: 35 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 8192,
		ErrorLog: log.New(io.Discard, "", 0)}
	grpcServer := grpc.NewServer(grpc.Creds(credentials.NewTLS(workerTLS)), grpc.MaxRecvMsgSize(65536), grpc.MaxSendMsgSize(65536), grpc.UnaryInterceptor(transport.WorkerAuth))
	workerSrv := transport.Worker{Store: db}
	pb.RegisterWorkerServiceServer(grpcServer, workerSrv)
	outputrpc.RegisterServer(grpcServer, workerSrv)
	errorsCh := make(chan error, 2)
	go func() { errorsCh <- httpServer.ServeTLS(httpListener, "", "") }()
	go func() { errorsCh <- grpcServer.Serve(grpcListener) }()
	recoveryCtx, stopRecovery := context.WithCancel(context.Background())
	recoveryDone := make(chan struct{})
	go func() {
		defer close(recoveryDone)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-recoveryCtx.Done():
				return
			case <-ticker.C:
				check, cancel := context.WithTimeout(recoveryCtx, 3*time.Second)
				err := db.Recover(check)
				cancel()
				if err != nil && recoveryCtx.Err() == nil {
					log.Print("Periodic recovery failed; will retry")
				}
			}
		}
	}()
	log.Printf("Controller ready: HTTPS %s, gRPC %s", httpListener.Addr(), grpcListener.Addr())
	var serveErr error
	select {
	case <-ctx.Done():
	case <-errorsCh:
		serveErr = errors.New("Controller listener stopped unexpectedly")
	}
	stopRecovery()
	drain, finish := context.WithTimeout(context.Background(), 5*time.Second)
	defer finish()
	grpcDone := make(chan struct{})
	go func() { grpcServer.GracefulStop(); close(grpcDone) }()
	if err = httpServer.Shutdown(drain); err != nil {
		_ = httpServer.Close()
	}
	select {
	case <-grpcDone:
	case <-drain.Done():
		grpcServer.Stop()
	}
	<-recoveryDone
	return serveErr
}

func safeDatabaseError(err error) string {
	switch err.Error() {
	case "database unreachable", "invalid database configuration", "database pool initialization failed":
		return err.Error()
	default:
		return "check database availability and schema version"
	}
}

func admin(ctx context.Context, db *store.Store, args []string) error {
	if len(args) == 1 && args[0] == "verify-storage" {
		out, err := db.VerifyStorageIntegrity(ctx)
		if err != nil {
			return fmt.Errorf("storage verification failed: %w", err)
		}
		return json.NewEncoder(os.Stdout).Encode(out)
	}
	if len(args) != 2 {
		return errors.New("usage: controller [issue-token OWNER | inspect-token - | revoke-token - | revoke-device W1 | verify-storage]")
	}
	var out any
	var err error
	switch args[0] {
	case "issue-token":
		out, err = db.IssueToken(ctx, args[1])
	case "inspect-token", "revoke-token":
		if args[1] != "-" {
			return errors.New("provide enrollment token via stdin using -")
		}
		data, readErr := io.ReadAll(io.LimitReader(os.Stdin, 128))
		if readErr != nil {
			return errors.New("token input failed")
		}
		out, err = db.TokenStatus(ctx, strings.TrimSpace(string(data)), args[0] == "revoke-token")
	case "revoke-device":
		id, e := scheduler.ParseID(args[1], 'W')
		if e != nil {
			return errors.New("invalid device ID")
		}
		err = db.RevokeDevice(ctx, id)
		out = map[string]bool{"revoked": err == nil}
	default:
		return errors.New("unknown administrator command")
	}
	if err != nil {
		return errors.New("administrator operation failed")
	}
	return json.NewEncoder(os.Stdout).Encode(out)
}
