package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/buildinfo"
	"github.com/CinarAksoy/Compute-Fabric/internal/client"
	"github.com/CinarAksoy/Compute-Fabric/internal/demo"
	"github.com/CinarAksoy/Compute-Fabric/internal/localstate"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type submission struct {
	Endpoint string
	Key      string
	Body     json.RawMessage
}
type output struct {
	Data      []byte `json:"data"`
	Truncated bool   `json:"truncated"`
}
type artifactRef struct {
	ID        string `json:"artifact_id"`
	Name      string `json:"name"`
	MediaType string `json:"media_type"`
	Size      int64  `json:"size"`
	SHA256    string `json:"sha256"`
}
type result struct {
	Outcome         string `json:"outcome"`
	ExitCode        *int32 `json:"exit_code"`
	LocalStopReason string `json:"local_stop_reason"`
	FailureDetail   string `json:"failure_detail"`
	Stdout, Stderr  output
	OutputWithheld  bool          `json:"output_withheld"`
	Artifacts       []artifactRef `json:"artifacts"`
}
type checkpointInfo struct {
	ID               string `json:"checkpoint_id"`
	JobID            string `json:"job_id"`
	SourceAttemptID  string `json:"source_attempt_id"`
	DeviceID         string `json:"device_id"`
	FormatVersion    uint32 `json:"format_version"`
	RuntimeVersion   uint32 `json:"runtime_version"`
	ProcessedRecords uint64 `json:"processed_records"`
	TotalRecords     uint64 `json:"total_records"`
	InputDigest      string `json:"input_digest"`
	ManifestDigest   string `json:"manifest_digest"`
	Generation       uint32 `json:"generation"`
	StorageMode      string `json:"storage_mode"`
	Portable         bool   `json:"portable"`
	SourceOS         string `json:"source_os"`
	SourceArch       string `json:"source_arch"`
	DurableBlobCount int    `json:"durable_blob_count"`
	DurableBytes     int64  `json:"durable_bytes"`
}
type attempt struct {
	ID                   string `json:"attempt_id"`
	Worker               string `json:"worker_id"`
	FencingToken         string `json:"fencing_token"`
	State                string
	Result               *result
	DeclineReason        string `json:"decline_reason"`
	DeclineDetail        string `json:"decline_detail"`
	SelectedGPU          string `json:"selected_gpu_id"`
	ResumeCheckpoint     string `json:"resume_checkpoint_id"`
	CommittedCheckpoint  string `json:"committed_checkpoint_id"`
	MigratedFromDeviceID string `json:"migrated_from_device_id"`
}

var errUsage = errors.New("invalid command arguments")

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		var exitErr *execExitError
		if errors.As(err, &exitErr) {
			os.Exit(exitErr.code)
		}
		if errors.Is(err, errUsage) || status.Code(err) == codes.InvalidArgument {
			os.Exit(2)
		}
		if errors.Is(err, client.ErrUnavailable) {
			os.Exit(6)
		}
		var apiErr *client.APIError
		if errors.As(err, &apiErr) {
			switch apiErr.Status {
			case 400, 413, 415:
				os.Exit(2)
			case 401, 403:
				os.Exit(3)
			case 404:
				os.Exit(4)
			case 409, 410:
				os.Exit(5)
			case 503:
				os.Exit(6)
			}
		}
		var httpErr *client.HTTPError
		if errors.As(err, &httpErr) {
			switch httpErr.Status {
			case 400, 413, 415:
				os.Exit(2)
			case 401, 403:
				os.Exit(3)
			case 404:
				os.Exit(4)
			case 409:
				os.Exit(5)
			case 503:
				os.Exit(6)
			}
		}
		os.Exit(1)
	}
}

func randomKey() (string, error) {
	key := make([]byte, 16)
	if _, err := rand.Read(key); err != nil {
		return "", err
	}
	return hex.EncodeToString(key), nil
}

func run(args []string) error {
	if len(args) == 0 || args[0] == "help" {
		fmt.Println("fabric up [--idle-only] [--open-dashboard] | down | status | init <client|worker> | version | devices | jobs [--state S] [--command C] [--subject <sub|all>] [--limit N] [--cursor C] | run [flags] -- <command> [args...] | run batch <records> [--migratable] | run sum <start> <end> | retry <submission-key> | pause <id> --checkpoint [--key <key>] | resume <id> [--key <key>] | cancel <id> [--reason <text>] [--key <key>] | approvals <list|inspect|approve|deny|revoke> ... | sessions <list|inspect|close> ... | services <list|deploy|inspect|stop|start|events> ... | eval <replay|suite|list|inspect> ... | monitor [--window 24h] [--subject <sub|all>] | monitor job <id> | audit [--limit N] [--action A] [--subject S] | job <id> | inspect <id> | dashboard")
		return nil
	}
	if args[0] == "version" {
		fmt.Println(buildinfo.String("fabric"))
		return nil
	}
	if args[0] == "init" {
		return runInit(args[1:], os.Stdin, os.Stdout, os.Stderr)
	}
	switch args[0] {
	case "up":
		return runUp(args[1:], os.Stdout, os.Stderr)
	case "down":
		return runDown(args[1:], os.Stdout, os.Stderr)
	case "status":
		return runLocalStatus(args[1:], os.Stdout)
	}
	if args[0] == "eval" && len(args) >= 2 && args[1] == "suite" {
		return runEvalSuite(args[2:])
	}
	if args[0] == "dashboard" {
		fmt.Println("Run the loopback-only Owner Web Dashboard with:")
		fmt.Println("  fabric-dashboard --listen 127.0.0.1:18080 --open")
		fmt.Println("Uses FABRIC_CONTROLLER_URL, FABRIC_TRUSTED_CA, and FABRIC_CALLER_TOKEN_FILE (or the saved client.json from `fabric init client`) strictly server-side.")
		fmt.Println("Open the one-time launch URL it prints (--open does this); the token mints the browser session once.")
		return nil
	}
	ctrlURL := os.Getenv("FABRIC_CONTROLLER_URL")
	caPath := os.Getenv("FABRIC_TRUSTED_CA")
	token := os.Getenv("FABRIC_CALLER_TOKEN")
	tokenFile := os.Getenv("FABRIC_CALLER_TOKEN_FILE")
	cliDir, cliDirErr := localstate.Directory("FABRIC_CLI_STATE", "cli")
	allowComposeAuto := os.Getenv("FABRIC_CLI_STATE") == ""
	applyConn := func(u, ca, tf string) {
		if ctrlURL == "" {
			ctrlURL = u
		}
		if caPath == "" {
			caPath = ca
		}
		if token == "" && tokenFile == "" {
			tokenFile = tf
		}
	}
	if ctrlURL == "" || caPath == "" || (token == "" && tokenFile == "") {
		if allowComposeAuto {
			if cURL, cCA, cTok, ok := client.ResolveLocalComposeBundle(); ok {
				applyConn(cURL, cCA, cTok)
				if cliDirErr == nil {
					_ = client.SaveComposeBundle(cliDir, client.Profile{
						ControllerURL: cURL,
						TrustedCA:     cCA,
						TokenFile:     cTok,
					})
				}
			}
		}
	}
	if ctrlURL == "" || caPath == "" || (token == "" && tokenFile == "") {
		if cliDirErr == nil {
			if prof, ok, perr := client.LoadProfile(cliDir); perr != nil {
				return perr
			} else if ok {
				applyConn(prof.ControllerURL, prof.TrustedCA, prof.TokenFile)
			}
		}
	}
	if ctrlURL == "" || caPath == "" || (token == "" && tokenFile == "") {
		if allowComposeAuto {
			if cURL, cCA, cTok, ok := client.ResolveExecutableComposeBundle(); ok {
				applyConn(cURL, cCA, cTok)
				if cliDirErr == nil {
					_ = client.SaveComposeBundle(cliDir, client.Profile{
						ControllerURL: cURL,
						TrustedCA:     cCA,
						TokenFile:     cTok,
					})
				}
			}
		}
	}
	if ctrlURL == "" || caPath == "" || (token == "" && tokenFile == "") {
		if allowComposeAuto && cliDirErr == nil {
			if prof, ok := client.LoadComposeBundle(cliDir); ok {
				applyConn(prof.ControllerURL, prof.TrustedCA, prof.TokenFile)
			}
		}
	}
	if strings.TrimSpace(ctrlURL) == "" {
		return errors.New("no Compute Fabric controller configured: run 'fabric up', 'fabric init client', or set FABRIC_CONTROLLER_URL (for Docker Compose, run 'fabric devices' once inside the cloned repo or invoke the fabric binary from the repo directory)")
	}
	h, err := client.NewHTTP(ctrlURL, caPath)
	if err != nil {
		return err
	}
	if tokenFile != "" {
		data, err := os.ReadFile(tokenFile)
		if err != nil {
			return errors.New("caller token file unavailable")
		}
		token = strings.TrimSpace(string(data))
	}
	if token == "" {
		return errors.New("caller token required")
	}
	ctx := context.Background()
	switch args[0] {
	case "devices":
		if len(args) != 1 {
			return fmt.Errorf("%w: fabric devices", errUsage)
		}
		var data struct {
			Devices []json.RawMessage `json:"devices"`
		}
		if err = h.Request(ctx, "GET", "/v1/devices", token, "", nil, &data); err != nil {
			return err
		}
		for _, device := range data.Devices {
			encoded, _ := json.MarshalIndent(device, "", "  ")
			fmt.Println(string(encoded))
		}
		return nil
	case "jobs":
		opts := client.ListJobsOptions{Limit: 25}
		for i := 1; i < len(args); i += 2 {
			if i+1 >= len(args) {
				return fmt.Errorf("%w: fabric jobs [--state S] [--command C] [--subject <sub|all>] [--limit N] [--cursor C]", errUsage)
			}
			switch args[i] {
			case "--state":
				opts.State = args[i+1]
			case "--command":
				opts.CommandID = args[i+1]
			case "--subject":
				opts.Subject = args[i+1]
			case "--limit":
				n, convErr := strconv.Atoi(args[i+1])
				if convErr != nil || n < 1 || n > 100 {
					return fmt.Errorf("%w: invalid --limit", errUsage)
				}
				opts.Limit = n
			case "--cursor":
				opts.Cursor = args[i+1]
			default:
				return fmt.Errorf("%w: fabric jobs [--state S] [--command C] [--subject <sub|all>] [--limit N] [--cursor C]", errUsage)
			}
		}
		list, err := client.NewAgentClient(h, token).ListJobs(ctx, opts)
		if err != nil {
			return err
		}
		if len(list.Jobs) == 0 {
			fmt.Println("No jobs found.")
			return nil
		}
		for _, j := range list.Jobs {
			fmt.Printf("%s %s cmd=%s subject=%s attempts=%d", j.JobID, j.State, j.CommandID, j.Subject, j.ExecutionAttemptsUsed)
			if j.LatestAttempt != nil {
				fmt.Printf(" latest=%s(%s@%s)", j.LatestAttempt.AttemptID, j.LatestAttempt.State, j.LatestAttempt.WorkerID)
			}
			if j.CurrentCheckpoint != nil {
				fmt.Printf(" checkpoint=%d/%d", j.CurrentCheckpoint.ProcessedRecords, j.CurrentCheckpoint.TotalRecords)
			}
			if j.PauseReason != "" {
				fmt.Printf(" pause=%s", j.PauseReason)
			}
			if j.SessionID != "" {
				fmt.Printf(" session=%s", j.SessionID)
			}
			if j.TraceID != "" {
				fmt.Printf(" trace=%s", j.TraceID)
			}
			fmt.Printf(" updated=%s\n", j.UpdatedAt.Format(time.RFC3339))
		}
		if list.NextCursor != "" {
			fmt.Printf("Next cursor: %s\n", list.NextCursor)
		}
		return nil
	case "job", "inspect":
		if len(args) != 2 {
			return fmt.Errorf("%w: fabric %s <id>", errUsage, args[0])
		}
		if _, err = scheduler.ParseID(args[1], 'J'); err != nil {
			return err
		}
		var job struct {
			ID                  string          `json:"job_id"`
			State               string          `json:"state"`
			Latest              *attempt        `json:"latest_attempt"`
			Used                int             `json:"execution_attempts_used"`
			Spec                scheduler.Spec  `json:"spec"`
			PauseReason         string          `json:"pause_reason"`
			PausePending        bool            `json:"pause_pending"`
			ResumeEligible      *bool           `json:"resume_eligible"`
			UnavailableReason   string          `json:"unavailable_reason"`
			ProjectAlias        string          `json:"project_alias"`
			ApprovalID          string          `json:"approval_id"`
			SessionID           string          `json:"session_id"`
			TraceID             string          `json:"trace_id"`
			CancelPending       bool            `json:"cancel_pending"`
			CancellationOutcome string          `json:"cancellation_outcome"`
			CurrentCheckpoint   *checkpointInfo `json:"current_checkpoint"`
		}
		if err = h.Request(ctx, "GET", "/v1/jobs/"+args[1], token, "", nil, &job); err != nil {
			return err
		}
		fmt.Printf("%s %s (execution attempts used: %d)\n", job.ID, job.State, job.Used)
		if len(job.Spec.Arguments) > 0 {
			fmt.Printf("Command: %s (%s)\n", job.Spec.Command, strings.Join(job.Spec.Arguments, " "))
		} else if job.Spec.Command != "" {
			fmt.Println("Command:", job.Spec.Command)
		}
		if job.ProjectAlias != "" {
			fmt.Println("Project alias:", job.ProjectAlias)
		}
		if job.ApprovalID != "" {
			fmt.Println("Approval ID:", job.ApprovalID)
		}
		if job.SessionID != "" {
			fmt.Println("Session ID:", job.SessionID)
		}
		if job.TraceID != "" {
			fmt.Println("Trace ID:", job.TraceID)
		}
		if job.CancelPending {
			fmt.Println("Cancel pending: true")
		}
		if job.CancellationOutcome != "" {
			fmt.Println("Cancellation outcome:", job.CancellationOutcome)
		}
		if g := job.Spec.Requirements.GPU; g != nil {
			fmt.Printf("GPU requirement: %s, %d MiB allocatable VRAM\n", g.Runtime, g.MinVRAM)
		}
		if job.PausePending {
			fmt.Println("Pause pending: true")
		}
		if job.PauseReason != "" {
			fmt.Println("Pause reason:", job.PauseReason)
		}
		if job.ResumeEligible != nil {
			if job.UnavailableReason != "" {
				fmt.Printf("Resume eligible: %t (%s)\n", *job.ResumeEligible, job.UnavailableReason)
			} else {
				fmt.Printf("Resume eligible: %t\n", *job.ResumeEligible)
			}
		} else if job.UnavailableReason != "" {
			fmt.Println("Unavailable reason:", job.UnavailableReason)
		}
		if cp := job.CurrentCheckpoint; cp != nil {
			fmt.Printf("Progress: %d/%d records\n", cp.ProcessedRecords, cp.TotalRecords)
			fmt.Printf("Checkpoint: %s (gen %d, attempt %s, device %s, digest %s)\n", cp.ID, cp.Generation, cp.SourceAttemptID, cp.DeviceID, cp.ManifestDigest)
			if cp.StorageMode != "" || cp.Portable || cp.SourceOS != "" || cp.DurableBlobCount > 0 {
				fmt.Printf("Checkpoint portability: storage_mode=%s portable=%t", cp.StorageMode, cp.Portable)
				if cp.SourceOS != "" || cp.SourceArch != "" {
					fmt.Printf(" source=%s/%s", cp.SourceOS, cp.SourceArch)
				}
				if cp.DurableBlobCount > 0 || cp.DurableBytes > 0 {
					fmt.Printf(" durable_blobs=%d durable_bytes=%d", cp.DurableBlobCount, cp.DurableBytes)
				}
				fmt.Println()
			}
		}
		if a := job.Latest; a != nil {
			fmt.Printf("Attempt %s %s on %s\n", a.ID, a.State, a.Worker)
			if a.SelectedGPU != "" {
				fmt.Println("Selected GPU:", a.SelectedGPU)
			}
			if a.ResumeCheckpoint != "" {
				fmt.Println("Resumed from:", a.ResumeCheckpoint)
			}
			if a.MigratedFromDeviceID != "" {
				fmt.Println("Migrated from device:", a.MigratedFromDeviceID)
			}
			if a.CommittedCheckpoint != "" {
				fmt.Println("Committed checkpoint:", a.CommittedCheckpoint)
			}
			if a.DeclineReason != "" {
				if a.DeclineDetail != "" {
					fmt.Printf("Decline: %s (%s)\n", a.DeclineReason, a.DeclineDetail)
				} else {
					fmt.Println("Decline:", a.DeclineReason)
				}
			}
			if r := a.Result; r != nil {
				fmt.Println("Outcome:", r.Outcome)
				if r.LocalStopReason != "" {
					fmt.Println("Interruption:", r.LocalStopReason)
				}
				if r.FailureDetail != "" {
					fmt.Println("Failure detail:", r.FailureDetail)
				}
				if r.ExitCode != nil {
					fmt.Println("Exit code:", *r.ExitCode)
				}
				for _, art := range r.Artifacts {
					fmt.Printf("Artifact: %s %s (%s, %d bytes, sha256=%s)\n", art.ID, art.Name, art.MediaType, art.Size, art.SHA256)
				}
				if r.OutputWithheld {
					fmt.Println("stdout/stderr: withheld (another subject's output requires jobs:admin)")
				} else {
					fmt.Printf("stdout (truncated=%t):\n", r.Stdout.Truncated)
					os.Stdout.Write(r.Stdout.Data)
					fmt.Println()
					fmt.Printf("stderr (truncated=%t):\n", r.Stderr.Truncated)
					os.Stdout.Write(r.Stderr.Data)
					fmt.Println()
				}
			}
		}
		return nil
	case "pause":
		if len(args) != 3 && len(args) != 5 {
			return fmt.Errorf("%w: fabric pause <id> --checkpoint [--key <key>]", errUsage)
		}
		if _, err = scheduler.ParseID(args[1], 'J'); err != nil {
			return err
		}
		if args[2] != "--checkpoint" {
			return fmt.Errorf("%w: fabric pause <id> --checkpoint [--key <key>]", errUsage)
		}
		key := ""
		if len(args) == 5 {
			if args[3] != "--key" || args[4] == "" {
				return fmt.Errorf("%w: fabric pause <id> --checkpoint [--key <key>]", errUsage)
			}
			key = args[4]
		} else {
			key, err = randomKey()
			if err != nil {
				return err
			}
		}
		fmt.Fprintln(os.Stderr, "Control key:", key)
		var resp struct {
			JobID        string `json:"job_id"`
			State        string `json:"state"`
			PausePending bool   `json:"pause_pending"`
			Replayed     bool   `json:"replayed"`
		}
		if err = h.Request(ctx, "POST", "/v1/jobs/"+args[1]+"/pause", token, key, []byte(`{"mode":"CHECKPOINT"}`), &resp); err != nil {
			return err
		}
		fmt.Printf("%s %s (pause_pending=%t, replayed=%t)\n", resp.JobID, resp.State, resp.PausePending, resp.Replayed)
		return nil
	case "resume":
		if len(args) != 2 && len(args) != 4 {
			return fmt.Errorf("%w: fabric resume <id> [--key <key>]", errUsage)
		}
		if _, err = scheduler.ParseID(args[1], 'J'); err != nil {
			return err
		}
		key := ""
		if len(args) == 4 {
			if args[2] != "--key" || args[3] == "" {
				return fmt.Errorf("%w: fabric resume <id> [--key <key>]", errUsage)
			}
			key = args[3]
		} else {
			key, err = randomKey()
			if err != nil {
				return err
			}
		}
		fmt.Fprintln(os.Stderr, "Control key:", key)
		var resp struct {
			JobID    string `json:"job_id"`
			State    string `json:"state"`
			Replayed bool   `json:"replayed"`
		}
		if err = h.Request(ctx, "POST", "/v1/jobs/"+args[1]+"/resume", token, key, []byte(`{}`), &resp); err != nil {
			return err
		}
		fmt.Printf("%s %s (replayed=%t)\n", resp.JobID, resp.State, resp.Replayed)
		return nil
	case "cancel":
		if len(args) < 2 {
			return fmt.Errorf("%w: fabric cancel <id> [--reason <text>] [--key <key>]", errUsage)
		}
		if _, err = scheduler.ParseID(args[1], 'J'); err != nil {
			return err
		}
		var reason, key string
		for i := 2; i < len(args); i += 2 {
			if i+1 >= len(args) {
				return fmt.Errorf("%w: fabric cancel <id> [--reason <text>] [--key <key>]", errUsage)
			}
			switch args[i] {
			case "--reason":
				reason = args[i+1]
			case "--key":
				key = args[i+1]
			default:
				return fmt.Errorf("%w: fabric cancel <id> [--reason <text>] [--key <key>]", errUsage)
			}
		}
		if key == "" {
			key, err = randomKey()
			if err != nil {
				return err
			}
		}
		fmt.Fprintln(os.Stderr, "Control key:", key)
		ac := client.NewAgentClient(h, token)
		resp, err := ac.CancelJob(ctx, args[1], key, reason)
		if err != nil {
			return err
		}
		if resp.CancellationOutcome != "" {
			fmt.Printf("%s %s (disposition=%s, cancel_pending=%t, outcome=%s, replayed=%t)\n", resp.JobID, resp.State, resp.Disposition, resp.CancelPending, resp.CancellationOutcome, resp.Replayed)
		} else {
			fmt.Printf("%s %s (disposition=%s, cancel_pending=%t, replayed=%t)\n", resp.JobID, resp.State, resp.Disposition, resp.CancelPending, resp.Replayed)
		}
		return nil
	case "approvals":
		return runApprovals(ctx, client.NewAgentClient(h, token), args[1:])
	case "sessions":
		return runSessions(ctx, client.NewAgentClient(h, token), args[1:])
	case "monitor":
		return runMonitor(ctx, client.NewAgentClient(h, token), args[1:])
	case "services":
		return runServices(ctx, client.NewAgentClient(h, token), args[1:])
	case "eval":
		return runEvalOnline(ctx, client.NewAgentClient(h, token), args[1:])
	case "audit":
		var action, subject string
		limit := 50
		for i := 1; i < len(args); i += 2 {
			if i+1 >= len(args) {
				return fmt.Errorf("%w: fabric audit [--limit N] [--action A] [--subject S]", errUsage)
			}
			switch args[i] {
			case "--limit":
				n, convErr := strconv.Atoi(args[i+1])
				if convErr != nil || n < 1 || n > 100 {
					return fmt.Errorf("%w: invalid --limit", errUsage)
				}
				limit = n
			case "--action":
				action = args[i+1]
			case "--subject":
				subject = args[i+1]
			default:
				return fmt.Errorf("%w: fabric audit [--limit N] [--action A] [--subject S]", errUsage)
			}
		}
		events, err := client.NewAgentClient(h, token).ListAuditEvents(ctx, action, subject, limit)
		if err != nil {
			return err
		}
		for _, ev := range events {
			fmt.Printf("%s [%s/%s] %s %s -> %s", ev.OccurredAt.Format(time.RFC3339), ev.ActorType, ev.Subject, ev.Action, ev.ResourceID, ev.Outcome)
			if ev.ProjectAlias != "" {
				fmt.Printf(" project=%s", ev.ProjectAlias)
			}
			if ev.SessionID != "" {
				fmt.Printf(" session=%s", ev.SessionID)
			}
			if ev.TraceID != "" {
				fmt.Printf(" trace=%s", ev.TraceID)
			}
			if ev.Detail != "" {
				fmt.Printf(" (%s)", ev.Detail)
			}
			fmt.Println()
		}
		return nil
	case "run", "retry":
		dir, err := localstate.Directory("FABRIC_CLI_STATE", "cli")
		if err != nil {
			return err
		}
		var pending submission
		if args[0] == "run" {
			if indexDoubleDash(args[1:]) >= 0 {
				return runCustomCommand(ctx, h, token, dir, args[1:])
			}
			if len(args) < 3 {
				return fmt.Errorf("%w: fabric run [flags] -- <command> [args...] | fabric run sum <start> <end> | fabric run batch <records>", errUsage)
			}
			spec := scheduler.Spec{
				Command:      args[1],
				Workspace:    "demo",
				Arguments:    args[2:],
				Requirements: scheduler.Requirements{CPU: 1, Memory: 64, OS: "ANY", Arch: "ANY"},
				Timeout:      60,
				Retry:        scheduler.Retry{Max: 1},
			}
			switch args[1] {
			case "sum":
				if len(args) != 4 {
					return fmt.Errorf("%w: fabric run sum <start> <end>", errUsage)
				}
				_, err = demo.Sum(args[2:])
			case "gpu_demo":
				if len(args) != 4 {
					return fmt.Errorf("%w: fabric run gpu_demo <elements> <rounds>", errUsage)
				}
				_, _, err = demo.GPUArguments(args[2:])
				spec.Requirements.OS, spec.Requirements.Arch, spec.Requirements.Memory = "WINDOWS", "AMD64", 256
				spec.Requirements.GPU = &scheduler.GPURequirements{Version: scheduler.GPUVersion, Runtime: scheduler.GPURuntime, MinVRAM: scheduler.MinGPUVRAM}
			case "batch":
				var batchArgs []string
				migratable := false
				for _, tok := range args[2:] {
					if tok == "--migratable" {
						migratable = true
						continue
					}
					batchArgs = append(batchArgs, tok)
				}
				if len(batchArgs) != 1 {
					return fmt.Errorf("%w: fabric run batch <records> [--migratable]", errUsage)
				}
				_, err = demo.BatchArguments(batchArgs)
				spec.Arguments = batchArgs
				spec.Timeout = 300
				spec.Checkpoint = &scheduler.CheckpointPolicy{
					Version:        scheduler.CheckpointVersion,
					FormatVersion:  scheduler.CheckpointFormatVersion,
					RuntimeVersion: scheduler.CheckpointRuntimeVersion,
					Migratable:     migratable,
				}
			default:
				return fmt.Errorf("%w: fabric run [flags] -- <command> [args...] | fabric run batch <records> | fabric run sum <start> <end>", errUsage)
			}
			if err != nil {
				return fmt.Errorf("%w: %v", errUsage, err)
			}
			key, err := randomKey()
			if err != nil {
				return err
			}
			body, err := json.Marshal(spec)
			if err != nil {
				return err
			}
			pending = submission{h.URL, key, body}
			data, err := json.Marshal(pending)
			if err != nil {
				return err
			}
			if err = localstate.Write(filepath.Join(dir, pending.Key+".json"), data); err != nil {
				return err
			}
		} else {
			if len(args) != 2 {
				return fmt.Errorf("%w: fabric retry <submission-key>", errUsage)
			}
			key, err := hex.DecodeString(args[1])
			if err != nil || len(key) != 16 {
				return fmt.Errorf("%w: invalid submission key", errUsage)
			}
			data, err := os.ReadFile(filepath.Join(dir, args[1]+".json"))
			if err != nil {
				return err
			}
			if json.Unmarshal(data, &pending) != nil || pending.Key != args[1] || pending.Endpoint != h.URL || len(pending.Body) == 0 {
				return errors.New("invalid pending submission or different Controller")
			}
		}
		fmt.Fprintln(os.Stderr, "Submission key:", pending.Key, "(retry with fabric retry", pending.Key+")")
		var response struct {
			ID string `json:"job_id"`
		}
		if err = h.Request(ctx, "POST", "/v1/jobs", token, pending.Key, pending.Body, &response); err != nil {
			return err
		}
		if _, err = scheduler.ParseID(response.ID, 'J'); err != nil {
			return errors.New("invalid job ID in response; retry same submission")
		}
		fmt.Println(response.ID)
		return nil
	default:
		return fmt.Errorf("%w: use fabric help", errUsage)
	}
}

func runApprovals(ctx context.Context, ac *client.AgentClient, args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("%w: fabric approvals <list|inspect|approve|deny|revoke> ...", errUsage)
	}
	switch args[0] {
	case "list":
		var state string
		limit := 25
		for i := 1; i < len(args); i += 2 {
			if i+1 >= len(args) {
				return fmt.Errorf("%w: fabric approvals list [--state STATE] [--limit N]", errUsage)
			}
			switch args[i] {
			case "--state":
				state = args[i+1]
			case "--limit":
				n, err := strconv.Atoi(args[i+1])
				if err != nil || n < 1 || n > 50 {
					return fmt.Errorf("%w: invalid --limit", errUsage)
				}
				limit = n
			default:
				return fmt.Errorf("%w: fabric approvals list [--state STATE] [--limit N]", errUsage)
			}
		}
		items, err := ac.ListApprovals(ctx, state, limit)
		if err != nil {
			return err
		}
		for _, a := range items {
			fmt.Printf("%s %s requester=%s project=%s profile=%s(%s/%s) snapshot=%s files=%d limits=%dcpu/%dMiB/%ds expires=%s\n",
				a.ApprovalID, a.State, a.RequesterSubject, a.ProjectAlias, a.ProfileID, a.TargetOS, a.TargetArch,
				a.SnapshotID, a.Summary.FileCount, a.CPUCores, a.MemoryMiB, a.TimeoutSeconds, a.ExpiresAt.Format(time.RFC3339))
		}
		return nil
	case "inspect":
		if len(args) != 2 {
			return fmt.Errorf("%w: fabric approvals inspect <approval-id>", errUsage)
		}
		if _, err := scheduler.ParseID(args[1], 'P'); err != nil {
			return err
		}
		a, err := ac.GetApproval(ctx, args[1])
		if err != nil {
			return err
		}
		fmt.Printf("Approval %s: %s\n", a.ApprovalID, a.State)
		fmt.Printf("  Owner / Requester: %s / %s\n", a.Owner, a.RequesterSubject)
		fmt.Printf("  Operation:         %s (submission_key=%s)\n", a.Operation, a.SubmissionKey)
		fmt.Printf("  Project alias:     %s\n", a.ProjectAlias)
		fmt.Printf("  Snapshot:          %s (digest=%s, %d files, %d bytes)\n", a.SnapshotID, a.ManifestDigest, a.Summary.FileCount, a.Summary.TotalBytes)
		if len(a.Summary.SampleFiles) > 0 {
			fmt.Printf("  Affected files:    %s\n", strings.Join(a.Summary.SampleFiles, ", "))
		}
		fmt.Printf("  Destination:       profile=%s v%d rev=%s target=%s/%s\n", a.ProfileID, a.ProfileVersion, a.ProfileRevision, a.TargetOS, a.TargetArch)
		fmt.Printf("  Resource limits:   cpu=%d memory=%dMiB timeout=%ds\n", a.CPUCores, a.MemoryMiB, a.TimeoutSeconds)
		if a.Reason != "" {
			fmt.Printf("  Requester reason:  %s\n", a.Reason)
		}
		fmt.Printf("  Created / Expires: %s / %s\n", a.CreatedAt.Format(time.RFC3339), a.ExpiresAt.Format(time.RFC3339))
		if a.DecidedBy != "" {
			fmt.Printf("  Decided by:        %s at %s (%s)\n", a.DecidedBy, a.DecidedAt.Format(time.RFC3339), a.DecisionNote)
		}
		if a.ConsumedJobID != "" {
			fmt.Printf("  Consumed by job:   %s at %s\n", a.ConsumedJobID, a.ConsumedAt.Format(time.RFC3339))
		}
		return nil
	case "approve", "deny", "revoke":
		if len(args) < 2 {
			return fmt.Errorf("%w: fabric approvals %s <approval-id> [--note <text>] [--key <key>]", errUsage, args[0])
		}
		if _, err := scheduler.ParseID(args[1], 'P'); err != nil {
			return err
		}
		var note, key string
		for i := 2; i < len(args); i += 2 {
			if i+1 >= len(args) {
				return fmt.Errorf("%w: fabric approvals %s <approval-id> [--note <text>] [--key <key>]", errUsage, args[0])
			}
			switch args[i] {
			case "--note":
				note = args[i+1]
			case "--key":
				key = args[i+1]
			default:
				return fmt.Errorf("%w: fabric approvals %s <approval-id> [--note <text>] [--key <key>]", errUsage, args[0])
			}
		}
		if key == "" {
			var err error
			key, err = randomKey()
			if err != nil {
				return err
			}
		}
		fmt.Fprintln(os.Stderr, "Control key:", key)
		var (
			a   *client.Approval
			err error
		)
		switch args[0] {
		case "approve":
			a, err = ac.DecideApproval(ctx, args[1], key, "APPROVE", note)
		case "deny":
			a, err = ac.DecideApproval(ctx, args[1], key, "DENY", note)
		case "revoke":
			a, err = ac.RevokeApproval(ctx, args[1], key, note)
		}
		if err != nil {
			return err
		}
		fmt.Printf("%s %s (replayed=%t)\n", a.ApprovalID, a.State, a.Replayed)
		return nil
	default:
		return fmt.Errorf("%w: fabric approvals <list|inspect|approve|deny|revoke> ...", errUsage)
	}
}

func runSessions(ctx context.Context, ac *client.AgentClient, args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("%w: fabric sessions <list|inspect|close> ...", errUsage)
	}
	switch args[0] {
	case "list":
		// The owner CLI lists every session it may see by default; the Controller
		// narrows "all" to the caller's own subject for non-inspector tokens.
		subject, state := "all", ""
		limit := 25
		for i := 1; i < len(args); i += 2 {
			if i+1 >= len(args) {
				return fmt.Errorf("%w: fabric sessions list [--subject <sub|all>] [--state STATE] [--limit N]", errUsage)
			}
			switch args[i] {
			case "--subject":
				subject = args[i+1]
			case "--state":
				state = args[i+1]
			case "--limit":
				n, err := strconv.Atoi(args[i+1])
				if err != nil || n < 1 || n > 100 {
					return fmt.Errorf("%w: invalid --limit", errUsage)
				}
				limit = n
			default:
				return fmt.Errorf("%w: fabric sessions list [--subject <sub|all>] [--state STATE] [--limit N]", errUsage)
			}
		}
		items, err := ac.ListAgentSessions(ctx, subject, state, limit)
		if err != nil {
			return err
		}
		for _, s := range items {
			fmt.Printf("%s %s subject=%s v=%d", s.SessionID, s.State, s.Subject, s.Version)
			if s.ProjectAlias != "" {
				fmt.Printf(" project=%s", s.ProjectAlias)
			}
			if s.TraceID != "" {
				fmt.Printf(" trace=%s", s.TraceID)
			}
			fmt.Printf(" updated=%s expires=%s\n", s.UpdatedAt.Format(time.RFC3339), s.ExpiresAt.Format(time.RFC3339))
		}
		return nil
	case "inspect":
		if len(args) != 2 {
			return fmt.Errorf("%w: fabric sessions inspect <ASn>", errUsage)
		}
		if _, err := scheduler.ParseSessionID(args[1]); err != nil {
			return err
		}
		s, err := ac.GetAgentSession(ctx, args[1])
		if err != nil {
			return err
		}
		fmt.Printf("Session %s: %s (v%d)\n", s.SessionID, s.State, s.Version)
		fmt.Printf("  Owner / Subject:   %s / %s\n", s.Owner, s.Subject)
		if s.ProjectAlias != "" {
			fmt.Printf("  Project alias:     %s\n", s.ProjectAlias)
		}
		if s.TraceID != "" {
			fmt.Printf("  Trace ID:          %s\n", s.TraceID)
		}
		fmt.Printf("  Created / Updated: %s / %s\n", s.CreatedAt.Format(time.RFC3339), s.UpdatedAt.Format(time.RFC3339))
		fmt.Printf("  Expires:           %s\n", s.ExpiresAt.Format(time.RFC3339))
		if s.ClosedAt != nil {
			fmt.Printf("  Closed:            %s (%s)\n", s.ClosedAt.Format(time.RFC3339), s.CloseReason)
		}
		fmt.Printf("  State JSON:        %s\n", string(s.StateJSON))
		fmt.Printf("  Usage (caller-reported=%t): records=%d in=%d out=%d est_cost=$%.4f\n",
			s.UsageSummary.CallerReported, s.UsageSummary.RecordsCount, s.UsageSummary.InputTokens, s.UsageSummary.OutputTokens, s.UsageSummary.EstimatedCostUSD)
		fmt.Printf("  Linked jobs (%d):\n", len(s.Jobs))
		for _, j := range s.Jobs {
			fmt.Printf("    %s %s cmd=%s attempts=%d", j.JobID, j.State, j.CommandID, j.ExecutionAttemptsUsed)
			if j.PauseReason != "" {
				fmt.Printf(" pause=%s", j.PauseReason)
			}
			if j.CurrentCheckpoint != nil {
				fmt.Printf(" checkpoint=%s(%d/%d)", j.CurrentCheckpoint.CheckpointID, j.CurrentCheckpoint.ProcessedRecords, j.CurrentCheckpoint.TotalRecords)
			}
			if j.TraceID != "" {
				fmt.Printf(" trace=%s", j.TraceID)
			}
			fmt.Println()
		}
		if len(s.Approvals) > 0 {
			fmt.Printf("  Linked approvals:  %d\n", len(s.Approvals))
		}
		if len(s.Artifacts) > 0 {
			fmt.Printf("  Linked artifacts:  %d\n", len(s.Artifacts))
		}
		return nil
	case "close":
		if len(args) < 2 {
			return fmt.Errorf("%w: fabric sessions close <ASn> [--reason <text>]", errUsage)
		}
		if _, err := scheduler.ParseSessionID(args[1]); err != nil {
			return err
		}
		var reason string
		for i := 2; i < len(args); i += 2 {
			if i+1 >= len(args) || args[i] != "--reason" {
				return fmt.Errorf("%w: fabric sessions close <ASn> [--reason <text>]", errUsage)
			}
			reason = args[i+1]
		}
		s, err := ac.CloseAgentSession(ctx, args[1], reason)
		if err != nil {
			return err
		}
		fmt.Printf("%s %s (v%d)\n", s.SessionID, s.State, s.Version)
		return nil
	default:
		return fmt.Errorf("%w: fabric sessions <list|inspect|close> ...", errUsage)
	}
}

func runMonitor(ctx context.Context, ac *client.AgentClient, args []string) error {
	if len(args) > 0 && args[0] == "job" {
		if len(args) != 2 {
			return fmt.Errorf("%w: fabric monitor job <Jn>", errUsage)
		}
		if _, err := scheduler.ParseID(args[1], 'J'); err != nil {
			return err
		}
		tl, err := ac.GetJobTimeline(ctx, args[1])
		if err != nil {
			return err
		}
		fmt.Printf("Job %s [%s] cmd=%s subject=%s\n", tl.JobID, tl.State, tl.CommandID, tl.Subject)
		if tl.SessionID != "" {
			fmt.Printf("  Session:       %s\n", tl.SessionID)
		}
		if tl.TraceID != "" {
			fmt.Printf("  Trace ID:      %s\n", tl.TraceID)
		}
		fmt.Printf("  Telemetry:     worker=%s queue=%dms staging=%dms runtime=%dms checkpoint=%dms\n",
			tl.Telemetry.WorkerID, tl.Telemetry.QueueMS, tl.Telemetry.StagingMS, tl.Telemetry.RuntimeMS, tl.Telemetry.CheckpointMS)
		fmt.Printf("  Interruptions: owner_activity=%d manual=%d checkpoints=%d retries=%d records=%d/%d\n",
			tl.Telemetry.OwnerActivityInterruptions, tl.Telemetry.ManualPauseInterruptions, tl.Telemetry.CheckpointsCommitted, tl.Telemetry.Retries, tl.Telemetry.ProcessedRecords, tl.Telemetry.TotalRecords)
		fmt.Printf("  Attempts (%d):\n", len(tl.Attempts))
		for _, a := range tl.Attempts {
			fmt.Printf("    %s %s worker=%s staging=%dms runtime=%dms checkpoint=%dms\n",
				a.AttemptID, a.State, a.WorkerID, a.StagingMS, a.RuntimeMS, a.CheckpointMS)
		}
		if len(tl.AuditEvents) > 0 {
			fmt.Printf("  Audit events (%d):\n", len(tl.AuditEvents))
			for _, ev := range tl.AuditEvents {
				fmt.Printf("    %s [%s/%s] %s %s -> %s trace=%s\n",
					ev.OccurredAt.Format(time.RFC3339), ev.ActorType, ev.Subject, ev.Action, ev.ResourceID, ev.Outcome, ev.TraceID)
			}
		}
		return nil
	}

	window := "24h"
	var subject string
	for i := 0; i < len(args); i += 2 {
		if i+1 >= len(args) {
			return fmt.Errorf("%w: fabric monitor [--window 24h] [--subject <sub|all>]", errUsage)
		}
		switch args[i] {
		case "--window":
			window = args[i+1]
		case "--subject":
			subject = args[i+1]
		default:
			return fmt.Errorf("%w: fabric monitor [--window 24h] [--subject <sub|all>]", errUsage)
		}
	}
	sum, err := ac.GetMonitoringSummary(ctx, window, subject)
	if err != nil {
		return err
	}
	scopeLabel := "all"
	if sum.Subject != "" {
		scopeLabel = sum.Subject
	}
	fmt.Printf("Compute Fabric Monitor (window=%s, subject=%s, at=%s)\n", sum.Window, scopeLabel, sum.GeneratedAt.Format(time.RFC3339))
	fmt.Printf("  Devices:       total=%d active=%d fresh=%d ready=%d busy=%d\n",
		sum.Devices.Total, sum.Devices.Active, sum.Devices.Fresh, sum.Devices.Ready, sum.Devices.Busy)
	fmt.Printf("  Queue depth:   queued=%d leased=%d running=%d checkpointing=%d paused=%d\n",
		sum.Queue.Queued, sum.Queue.Leased, sum.Queue.Running, sum.Queue.Checkpointing, sum.Queue.Paused)
	fmt.Printf("  Jobs:          total=%d succeeded=%d failed=%d lost=%d cancelled=%d active=%d\n",
		sum.Jobs.Total, sum.Jobs.Succeeded, sum.Jobs.Failed, sum.Jobs.Lost, sum.Jobs.Cancelled, sum.Jobs.Active)
	fmt.Printf("  Interruptions: owner_activity=%d manual=%d checkpoints=%d records_preserved=%d\n",
		sum.Interruptions.OwnerActivity, sum.Interruptions.ManualPause, sum.Interruptions.CheckpointsCommitted, sum.Interruptions.CheckpointRecordsPreserved)
	fmt.Printf("  Latencies(ms): queue p50=%d p95=%d | staging p50=%d p95=%d | runtime p50=%d p95=%d | checkpoint p50=%d p95=%d\n",
		sum.LatenciesMS.QueueP50, sum.LatenciesMS.QueueP95, sum.LatenciesMS.StagingP50, sum.LatenciesMS.StagingP95,
		sum.LatenciesMS.RuntimeP50, sum.LatenciesMS.RuntimeP95, sum.LatenciesMS.CheckpointP50, sum.LatenciesMS.CheckpointP95)
	if sum.ComputeMS != nil {
		fmt.Printf("  Compute(ms):   total=%d cpu=%d gpu=%d window=%d\n",
			sum.ComputeMS.TotalRuntimeMS, sum.ComputeMS.CPURuntimeMS, sum.ComputeMS.GPURuntimeMS, sum.ComputeMS.WindowMS)
	}
	fmt.Printf("  Usage (caller-reported=%t): records=%d in=%d out=%d est_cost=$%.4f\n",
		sum.Usage.CallerReported, sum.Usage.RecordsCount, sum.Usage.InputTokens, sum.Usage.OutputTokens, sum.Usage.EstimatedCostUSD)
	return nil
}

func runServices(ctx context.Context, ac *client.AgentClient, args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("%w: fabric services <list|deploy|inspect|stop|start|events> ...", errUsage)
	}
	switch args[0] {
	case "list":
		var stateFilter string
		for i := 1; i < len(args); i += 2 {
			if i+1 >= len(args) || args[i] != "--state" {
				return fmt.Errorf("%w: fabric services list [--state HEALTHY]", errUsage)
			}
			stateFilter = args[i+1]
		}
		svcs, err := ac.ListServices(ctx, stateFilter)
		if err != nil {
			return err
		}
		if len(svcs) == 0 {
			fmt.Println("No services found.")
			return nil
		}
		for _, s := range svcs {
			restarts := uint32(0)
			if s.Instance != nil {
				restarts = s.Instance.RestartCount
			}
			fmt.Printf("%s alias=%s state=%s desired=%s profile=%s@v%d device=%s port=127.0.0.1:%d cpu=%d mem=%dMiB restarts=%d\n",
				s.ServiceID, s.Alias, s.State, s.DesiredState, s.ProfileID, s.ProfileVersion, s.TargetDeviceID, s.Endpoint.Port, s.CPUCores, s.MemoryMiB, restarts)
		}
		return nil
	case "deploy":
		var req client.DeployServiceRequest
		var key string
		for i := 1; i < len(args); i += 2 {
			if i+1 >= len(args) {
				return fmt.Errorf("%w: fabric services deploy --name <alias> --profile <id> [--device <WID>] [--cpu <n>] [--memory <mib>] [--restart <never|on-failure|always>] [--key <key>]", errUsage)
			}
			switch args[i] {
			case "--name":
				req.Alias = args[i+1]
			case "--profile":
				req.ProfileID = args[i+1]
			case "--device":
				req.DeviceID = args[i+1]
			case "--cpu":
				v, err := strconv.ParseUint(args[i+1], 10, 32)
				if err != nil || v < 1 || v > 64 {
					return fmt.Errorf("%w: invalid --cpu", errUsage)
				}
				req.CPUCores = uint32(v)
			case "--memory":
				v, err := strconv.ParseUint(args[i+1], 10, 32)
				if err != nil || v < 32 {
					return fmt.Errorf("%w: invalid --memory", errUsage)
				}
				req.MemoryMiB = uint32(v)
			case "--restart":
				req.RestartPolicy = args[i+1]
			case "--key":
				key = args[i+1]
			default:
				return fmt.Errorf("%w: unknown flag %s", errUsage, args[i])
			}
		}
		if req.Alias == "" || req.ProfileID == "" {
			return fmt.Errorf("%w: --name and --profile are required", errUsage)
		}
		if key == "" {
			var err error
			key, err = randomKey()
			if err != nil {
				return err
			}
		}
		s, err := ac.DeployService(ctx, key, req)
		if err != nil {
			return err
		}
		replayed := s.Replayed != nil && *s.Replayed
		fmt.Printf("%s alias=%s state=%s desired=%s device=%s endpoint=http://%s:%d%s replayed=%t key=%s\n",
			s.ServiceID, s.Alias, s.State, s.DesiredState, s.TargetDeviceID, s.Endpoint.Host, s.Endpoint.Port, s.Endpoint.HealthPath, replayed, key)
		return nil
	case "inspect":
		if len(args) != 2 {
			return fmt.Errorf("%w: fabric services inspect <SVn>", errUsage)
		}
		if _, err := scheduler.ParseServiceID(args[1]); err != nil {
			return err
		}
		s, err := ac.GetService(ctx, args[1])
		if err != nil {
			return err
		}
		fmt.Printf("Service %s (%s)\n", s.ServiceID, s.Alias)
		fmt.Printf("  State:         %s (desired: %s)\n", s.State, s.DesiredState)
		fmt.Printf("  Profile:       %s v%d (%s)\n", s.ProfileID, s.ProfileVersion, s.ProfileRevision)
		fmt.Printf("  Device:        %s (availability: %s)\n", s.TargetDeviceID, s.TargetAvailability)
		fmt.Printf("  Resources:     %d CPU, %d MiB RAM, restart=%s\n", s.CPUCores, s.MemoryMiB, s.RestartPolicy)
		fmt.Printf("  Endpoint:      http://%s:%d%s (auth_required=%t)\n", s.Endpoint.Host, s.Endpoint.Port, s.Endpoint.HealthPath, s.Endpoint.AuthRequired)
		fmt.Printf("  Access:        %s\n", s.Endpoint.AccessHint)
		if inst := s.Instance; inst != nil {
			fmt.Printf("  Instance:      %s gen=%d state=%s restarts=%d failures=%d\n",
				inst.InstanceID, inst.Generation, inst.State, inst.RestartCount, inst.ConsecutiveFailures)
			if inst.LastProbeStatus != nil {
				ms := 0
				if inst.LastProbeMS != nil {
					ms = *inst.LastProbeMS
				}
				fmt.Printf("  Last probe:    HTTP %d (%dms)\n", *inst.LastProbeStatus, ms)
			}
			if inst.LastDiagnostic != "" {
				fmt.Printf("  Diagnostic:    %s\n", inst.LastDiagnostic)
			}
		}
		return nil
	case "stop":
		if len(args) < 2 {
			return fmt.Errorf("%w: fabric services stop <SVn> [--key <key>]", errUsage)
		}
		if _, err := scheduler.ParseServiceID(args[1]); err != nil {
			return err
		}
		var key string
		for i := 2; i < len(args); i += 2 {
			if i+1 >= len(args) || args[i] != "--key" {
				return fmt.Errorf("%w: fabric services stop <SVn> [--key <key>]", errUsage)
			}
			key = args[i+1]
		}
		if key == "" {
			var err error
			key, err = randomKey()
			if err != nil {
				return err
			}
		}
		res, err := ac.StopService(ctx, args[1], key)
		if err != nil {
			return err
		}
		fmt.Printf("%s alias=%s desired=%s state=%s replayed=%t\n", res.ServiceID, res.Alias, res.DesiredState, res.State, res.Replayed)
		return nil
	case "start":
		if len(args) < 2 {
			return fmt.Errorf("%w: fabric services start <SVn> [--key <key>]", errUsage)
		}
		if _, err := scheduler.ParseServiceID(args[1]); err != nil {
			return err
		}
		var key string
		for i := 2; i < len(args); i += 2 {
			if i+1 >= len(args) || args[i] != "--key" {
				return fmt.Errorf("%w: fabric services start <SVn> [--key <key>]", errUsage)
			}
			key = args[i+1]
		}
		if key == "" {
			var err error
			key, err = randomKey()
			if err != nil {
				return err
			}
		}
		res, err := ac.StartService(ctx, args[1], key)
		if err != nil {
			return err
		}
		fmt.Printf("%s alias=%s desired=%s state=%s instance=%s replayed=%t\n", res.ServiceID, res.Alias, res.DesiredState, res.State, res.InstanceID, res.Replayed)
		return nil
	case "events":
		if len(args) < 2 {
			return fmt.Errorf("%w: fabric services events <SVn> [--limit 20]", errUsage)
		}
		if _, err := scheduler.ParseServiceID(args[1]); err != nil {
			return err
		}
		limit := 20
		for i := 2; i < len(args); i += 2 {
			if i+1 >= len(args) || args[i] != "--limit" {
				return fmt.Errorf("%w: fabric services events <SVn> [--limit 20]", errUsage)
			}
			v, err := strconv.Atoi(args[i+1])
			if err != nil || v < 1 || v > 100 {
				return fmt.Errorf("%w: invalid --limit", errUsage)
			}
			limit = v
		}
		events, err := ac.ListServiceEvents(ctx, args[1], limit)
		if err != nil {
			return err
		}
		if len(events) == 0 {
			fmt.Println("No service events.")
			return nil
		}
		for _, ev := range events {
			fmt.Printf("%s %s %s->%s restarts=%d diag=%q\n",
				ev.OccurredAt.Format(time.RFC3339), ev.EventType, ev.PrevState, ev.NewState, ev.RestartCount, ev.Diagnostic)
		}
		return nil
	default:
		return fmt.Errorf("%w: fabric services <list|deploy|inspect|stop|start|events> ...", errUsage)
	}
}
