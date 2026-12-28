package scheduler

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	OfferDuration = 10 * time.Second
	LeaseDuration = 30 * time.Second
	Freshness     = 15 * time.Second
	MaxID         = 999999999999999999
)

type Requirements struct {
	CPU    uint32           `json:"logical_cpu_cores"`
	Memory uint32           `json:"memory_mib"`
	OS     string           `json:"os"`
	Arch   string           `json:"architecture"`
	GPU    *GPURequirements `json:"gpu,omitempty"`
}
type GPURequirements struct {
	Version uint32 `json:"version"`
	Runtime string `json:"runtime"`
	MinVRAM uint32 `json:"min_vram_mib"`
}

const GPURuntime = "CUDA_PTX_60"
const GPUVersion = 1
const GPUFreshness = 10 * time.Second
const MinGPUDriver = 9000
const MinGPUVRAM = 256
const MaxMemoryMiB = 1048576

var gpuIDPattern = regexp.MustCompile(`^GPU-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

func ValidGPUId(id string) bool { return gpuIDPattern.MatchString(id) }

type Retry struct {
	Max     uint32 `json:"max_execution_attempts"`
	Failure bool   `json:"retry_on_failure"`
	Loss    bool   `json:"retry_on_loss"`
}
type Spec struct {
	Command      string       `json:"command_id"`
	Arguments    []string     `json:"arguments"`
	Workspace    string       `json:"workspace_id"`
	Requirements Requirements `json:"requirements"`
	Timeout      uint32       `json:"timeout_seconds"`
	Retry        Retry        `json:"retry_policy"`
}

func ParseSpec(data []byte) (Spec, error) {
	var spec Spec
	err := json.Unmarshal(data, &spec)
	return spec, err
}

func enumName(value fmt.Stringer, prefix string) string {
	return strings.TrimPrefix(value.String(), prefix)
}
func OS(v pb.OperatingSystem) string        { return enumName(v, "OPERATING_SYSTEM_") }
func Arch(v pb.Architecture) string         { return enumName(v, "ARCHITECTURE_") }
func Availability(v pb.Availability) string { return enumName(v, "AVAILABILITY_") }
func JobState(s string) pb.JobState         { return pb.JobState(pb.JobState_value["JOB_STATE_"+s]) }
func AttemptState(s string) pb.AttemptState {
	return pb.AttemptState(pb.AttemptState_value["ATTEMPT_STATE_"+s])
}

func (s Spec) Proto() *pb.JobSpec {
	r := s.Requirements
	job := &pb.JobSpec{CommandId: s.Command, Arguments: s.Arguments, WorkspaceId: s.Workspace, TimeoutSeconds: s.Timeout,
		Requirements: &pb.CpuRequirements{LogicalCpuCores: r.CPU, MemoryMib: r.Memory, Os: pb.OperatingSystem(pb.OperatingSystem_value["OPERATING_SYSTEM_"+r.OS]), Architecture: pb.Architecture(pb.Architecture_value["ARCHITECTURE_"+r.Arch])},
		RetryPolicy:  &pb.RetryPolicy{MaxExecutionAttempts: s.Retry.Max, RetryOnFailure: s.Retry.Failure, RetryOnLoss: s.Retry.Loss}}
	if r.GPU != nil {
		job.Requirements.Gpu = &pb.GpuRequirements{Version: r.GPU.Version, Runtime: r.GPU.Runtime, MinVramMib: r.GPU.MinVRAM}
	}
	return job
}

func MatchesResources(job *pb.JobSpec, c *pb.Capabilities) bool {
	if job == nil || c == nil || job.Requirements == nil || job.WorkspaceId != "demo" {
		return false
	}
	r := job.Requirements
	if r.LogicalCpuCores == 0 || r.MemoryMib == 0 || r.LogicalCpuCores > c.LogicalCpuCores || r.MemoryMib > c.MemoryMib ||
		(r.Os != pb.OperatingSystem_OPERATING_SYSTEM_ANY && r.Os != c.Os) || (r.Architecture != pb.Architecture_ARCHITECTURE_ANY && r.Architecture != c.Architecture) {
		return false
	}
	for _, pair := range c.SupportedCommands {
		if pair != nil && pair.CommandId == job.CommandId && pair.WorkspaceId == job.WorkspaceId {
			return true
		}
	}
	return false
}

// SelectDevice returns one stable GPU UUID for a GPU job, or an empty ID for
// CPU work. Age is the elapsed time since the capability heartbeat committed.
func SelectDevice(job *pb.JobSpec, c *pb.Capabilities, version uint32, age time.Duration, selected string) (string, bool) {
	if !MatchesResources(job, c) {
		return "", false
	}
	r := job.Requirements.Gpu
	if job.CommandId == "sum" {
		return "", r == nil && selected == ""
	}
	if job.CommandId != "gpu_demo" || r == nil || r.Version != GPUVersion || r.Runtime != GPURuntime || r.MinVramMib < MinGPUVRAM || r.MinVramMib > MaxMemoryMiB || version != GPUVersion || c.GetGpu().GetVersion() != GPUVersion || age < 0 || c.Os != pb.OperatingSystem_OPERATING_SYSTEM_WINDOWS || c.Architecture != pb.Architecture_ARCHITECTURE_AMD64 {
		return "", false
	}
	chosen := ""
	for _, gpu := range c.Gpu.Devices {
		if !validGPU(gpu) || gpu.Runtime != r.Runtime || gpu.AvailableVramMib < r.MinVramMib || age+time.Duration(gpu.SampleAgeMs)*time.Millisecond >= GPUFreshness || (selected != "" && gpu.Id != selected) {
			continue
		}
		if chosen == "" || gpu.Id < chosen {
			chosen = gpu.Id
		}
	}
	return chosen, chosen != ""
}

func validGPU(g *pb.GpuDevice) bool {
	return g != nil && ValidGPUId(g.Id) && g.Runtime == GPURuntime && g.CudaDriverVersion >= MinGPUDriver && g.CudaDriverVersion <= 999999 && g.TotalVramMib > 0 && g.TotalVramMib <= MaxMemoryMiB && g.FreeVramMib <= g.TotalVramMib && g.AvailableVramMib <= g.FreeVramMib && g.SampleAgeMs <= uint32(GPUFreshness/time.Millisecond)
}

func AfterFailure(s Spec, used int, lost bool) string {
	if used < int(s.Retry.Max) && ((!lost && s.Retry.Failure) || (lost && s.Retry.Loss)) {
		return "QUEUED"
	}
	if lost {
		return "LOST"
	}
	return "FAILED"
}

func Grant(expiry, now time.Time, limit time.Duration) *pb.LeaseGrant {
	remaining := min(max(expiry.Sub(now), 0), limit)
	return &pb.LeaseGrant{ExpiresAt: timestamppb.New(expiry), RemainingMs: uint32(remaining / time.Millisecond)}
}

func ParseID(value string, prefix byte) (int64, error) {
	if len(value) < 2 || len(value) > 19 || value[0] != prefix || value[1] < '1' || value[1] > '9' {
		return 0, Invalid()
	}
	for _, c := range value[1:] {
		if c < '0' || c > '9' {
			return 0, Invalid()
		}
	}
	id, err := strconv.ParseInt(value[1:], 10, 64)
	if err != nil || id > MaxID {
		return 0, Invalid()
	}
	return id, nil
}
func Invalid() error { return status.Error(codes.InvalidArgument, "Invalid request fields") }
func Precondition() error {
	return status.Error(codes.FailedPrecondition, "Assignment is no longer valid")
}
func Denied() error {
	return status.Error(codes.PermissionDenied, "Registration or assignment is inaccessible")
}
func Conflict() error { return status.Error(codes.AlreadyExists, "Conflicting replay") }
func Unauthenticated() error {
	return status.Error(codes.Unauthenticated, "Valid credentials required")
}

func ValidateHeartbeat(r *pb.HeartbeatRequest) error {
	c := r.GetCapabilities()
	if c == nil || c.Os < 1 || c.Os > 2 || c.Architecture < 1 || c.Architecture > 2 ||
		c.LogicalCpuCores > 64 || c.MemoryMib > 1048576 || len(c.SupportedCommands) > 2 ||
		r.Availability < 1 || r.Availability > 3 {
		return Invalid()
	}
	commands := map[string]bool{}
	for _, p := range c.SupportedCommands {
		if p == nil || (p.CommandId != "sum" && p.CommandId != "gpu_demo") || p.WorkspaceId != "demo" || commands[p.CommandId] {
			return Invalid()
		}
		commands[p.CommandId] = true
	}
	if commands["gpu_demo"] && (c.GetGpu().GetVersion() != GPUVersion || c.Os != pb.OperatingSystem_OPERATING_SYSTEM_WINDOWS || c.Architecture != pb.Architecture_ARCHITECTURE_AMD64) {
		return Invalid()
	}
	if c.Gpu != nil {
		if c.Gpu.Version != GPUVersion || len(c.Gpu.Devices) > 16 {
			return Invalid()
		}
		ids := map[string]bool{}
		for _, g := range c.Gpu.Devices {
			if !validGPU(g) || ids[g.Id] {
				return Invalid()
			}
			ids[g.Id] = true
		}
	}
	return nil
}

func ValidateResult(r *pb.Result) error {
	if r == nil || r.Outcome < 1 || r.Outcome > 4 ||
		(r.Outcome == pb.ResultOutcome_RESULT_OUTCOME_EXITED && r.ExitCode == nil) ||
		(r.Outcome == pb.ResultOutcome_RESULT_OUTCOME_START_FAILED && r.ExitCode != nil) {
		return Invalid()
	}
	if r.LocalStopReason != nil && (r.Outcome != pb.ResultOutcome_RESULT_OUTCOME_LOCAL_STOP || r.GetLocalStopReason() != "OWNER_ACTIVITY") {
		return Invalid()
	}
	for _, o := range []*pb.CapturedOutput{r.Stdout, r.Stderr} {
		if o == nil || o.Truncated == nil || len(o.Data) > 16384 || (*o.Truncated && len(o.Data) != 16384) {
			return Invalid()
		}
	}
	return nil
}
