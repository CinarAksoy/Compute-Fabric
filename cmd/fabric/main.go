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
type result struct {
	Outcome         string `json:"outcome"`
	ExitCode        *int32 `json:"exit_code"`
	LocalStopReason string `json:"local_stop_reason"`
	Stdout, Stderr  output
}
type attempt struct {
	ID            string `json:"attempt_id"`
	Worker        string `json:"worker_id"`
	State         string
	Result        *result
	DeclineReason string `json:"decline_reason"`
	SelectedGPU   string `json:"selected_gpu_id"`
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
func run(args []string) error {
	if len(args) == 0 || args[0] == "help" {
		fmt.Println("fabric devices | run sum <start> <end> | run gpu_demo <elements> <rounds> | retry <submission-key> | job <id>")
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
			ID     string `json:"job_id"`
			State  string
			Latest *attempt       `json:"latest_attempt"`
			Used   int            `json:"execution_attempts_used"`
			Spec   scheduler.Spec `json:"spec"`
		}
		if err = h.Request(ctx, "GET", "/v1/jobs/"+args[1], token, "", nil, &job); err != nil {
			return err
		}
		fmt.Printf("%s %s (execution attempts used: %d)\n", job.ID, job.State, job.Used)
		if g := job.Spec.Requirements.GPU; g != nil {
			fmt.Printf("GPU requirement: %s, %d MiB allocatable VRAM\n", g.Runtime, g.MinVRAM)
		}
		if a := job.Latest; a != nil {
			fmt.Printf("Attempt %s %s on %s\n", a.ID, a.State, a.Worker)
			if a.SelectedGPU != "" {
				fmt.Println("Selected GPU:", a.SelectedGPU)
			}
			if a.DeclineReason != "" {
				fmt.Println("Decline:", a.DeclineReason)
			}
			if r := a.Result; r != nil {
				fmt.Println("Outcome:", r.Outcome)
				if r.LocalStopReason != "" {
					fmt.Println("Interruption:", r.LocalStopReason)
				}
				if r.ExitCode != nil {
					fmt.Println("Exit code:", *r.ExitCode)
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
	case "run", "retry":
		dir, err := localstate.Directory("FABRIC_CLI_STATE", "cli")
		if err != nil {
			return err
		}
		var pending submission
		if args[0] == "run" {
			if len(args) != 4 || (args[1] != "sum" && args[1] != "gpu_demo") {
				return fmt.Errorf("%w: fabric run sum <start> <end> | fabric run gpu_demo <elements> <rounds>", errUsage)
			}
			requirements := scheduler.Requirements{CPU: 1, Memory: 64, OS: "ANY", Arch: "ANY"}
			if args[1] == "sum" {
				_, err = demo.Sum(args[2:])
			} else {
				_, _, err = demo.GPUArguments(args[2:])
				requirements.OS, requirements.Arch, requirements.Memory = "WINDOWS", "AMD64", 256
				requirements.GPU = &scheduler.GPURequirements{Version: scheduler.GPUVersion, Runtime: scheduler.GPURuntime, MinVRAM: scheduler.MinGPUVRAM}
			}
			if err != nil {
				return fmt.Errorf("%w: %v", errUsage, err)
			}
			key := make([]byte, 16)
			if _, err = rand.Read(key); err != nil {
				return err
			}
			body, err := json.Marshal(scheduler.Spec{Command: args[1], Workspace: "demo", Arguments: args[2:], Requirements: requirements, Timeout: 60, Retry: scheduler.Retry{Max: 1}})
			if err != nil {
				return err
			}
			pending = submission{h.URL, hex.EncodeToString(key), body}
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
