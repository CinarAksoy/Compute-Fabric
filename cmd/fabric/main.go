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
	"strings"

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
}
type attempt struct {
	ID                  string `json:"attempt_id"`
	Worker              string `json:"worker_id"`
	FencingToken        string `json:"fencing_token"`
	State               string
	Result              *result
	DeclineReason       string `json:"decline_reason"`
	DeclineDetail       string `json:"decline_detail"`
	SelectedGPU         string `json:"selected_gpu_id"`
	ResumeCheckpoint    string `json:"resume_checkpoint_id"`
	CommittedCheckpoint string `json:"committed_checkpoint_id"`
}

var errUsage = errors.New("invalid command arguments")

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		if errors.Is(err, errUsage) || status.Code(err) == codes.InvalidArgument {
			os.Exit(2)
		}
		if errors.Is(err, client.ErrUnavailable) {
			os.Exit(6)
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
		fmt.Println("fabric devices | run sum <start> <end> | run gpu_demo <elements> <rounds> | run batch <records> | retry <submission-key> | pause <id> --checkpoint [--key <key>] | resume <id> [--key <key>] | job <id>")
		return nil
	}
	h, err := client.NewHTTP(os.Getenv("FABRIC_CONTROLLER_URL"), os.Getenv("FABRIC_TRUSTED_CA"))
	if err != nil {
		return err
	}
	token := os.Getenv("FABRIC_CALLER_TOKEN")
	if path := os.Getenv("FABRIC_CALLER_TOKEN_FILE"); path != "" {
		data, err := os.ReadFile(path)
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
	case "job":
		if len(args) != 2 {
			return fmt.Errorf("%w: fabric job <id>", errUsage)
		}
		if _, err = scheduler.ParseID(args[1], 'J'); err != nil {
			return err
		}
		var job struct {
			ID                string          `json:"job_id"`
			State             string          `json:"state"`
			Latest            *attempt        `json:"latest_attempt"`
			Used              int             `json:"execution_attempts_used"`
			Spec              scheduler.Spec  `json:"spec"`
			PauseReason       string          `json:"pause_reason"`
			PausePending      bool            `json:"pause_pending"`
			ResumeEligible    *bool           `json:"resume_eligible"`
			UnavailableReason string          `json:"unavailable_reason"`
			CurrentCheckpoint *checkpointInfo `json:"current_checkpoint"`
		}
		if err = h.Request(ctx, "GET", "/v1/jobs/"+args[1], token, "", nil, &job); err != nil {
			return err
		}
		fmt.Printf("%s %s (execution attempts used: %d)\n", job.ID, job.State, job.Used)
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
		}
		if a := job.Latest; a != nil {
			fmt.Printf("Attempt %s %s on %s\n", a.ID, a.State, a.Worker)
			if a.SelectedGPU != "" {
				fmt.Println("Selected GPU:", a.SelectedGPU)
			}
			if a.ResumeCheckpoint != "" {
				fmt.Println("Resumed from:", a.ResumeCheckpoint)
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
				fmt.Printf("stdout (truncated=%t):\n", r.Stdout.Truncated)
				os.Stdout.Write(r.Stdout.Data)
				fmt.Println()
				fmt.Printf("stderr (truncated=%t):\n", r.Stderr.Truncated)
				os.Stdout.Write(r.Stderr.Data)
				fmt.Println()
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
	case "run", "retry":
		dir, err := localstate.Directory("FABRIC_CLI_STATE", "cli")
		if err != nil {
			return err
		}
		var pending submission
		if args[0] == "run" {
			if len(args) < 3 {
				return fmt.Errorf("%w: fabric run sum <start> <end> | fabric run gpu_demo <elements> <rounds> | fabric run batch <records>", errUsage)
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
				if len(args) != 3 {
					return fmt.Errorf("%w: fabric run batch <records>", errUsage)
				}
				_, err = demo.BatchArguments(args[2:])
				spec.Timeout = 300
				spec.Checkpoint = &scheduler.CheckpointPolicy{
					Version:        scheduler.CheckpointVersion,
					FormatVersion:  scheduler.CheckpointFormatVersion,
					RuntimeVersion: scheduler.CheckpointRuntimeVersion,
				}
			default:
				return fmt.Errorf("%w: fabric run sum <start> <end> | fabric run gpu_demo <elements> <rounds> | fabric run batch <records>", errUsage)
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
