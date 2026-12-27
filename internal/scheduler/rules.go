package scheduler

import (
	"encoding/json"
	"fmt"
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
	CPU    uint32 `json:"logical_cpu_cores"`
	Memory uint32 `json:"memory_mib"`
	OS     string `json:"os"`
	Arch   string `json:"architecture"`
}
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
	return &pb.JobSpec{CommandId: s.Command, Arguments: s.Arguments, WorkspaceId: s.Workspace, TimeoutSeconds: s.Timeout,
		Requirements: &pb.CpuRequirements{LogicalCpuCores: r.CPU, MemoryMib: r.Memory, Os: pb.OperatingSystem(pb.OperatingSystem_value["OPERATING_SYSTEM_"+r.OS]), Architecture: pb.Architecture(pb.Architecture_value["ARCHITECTURE_"+r.Arch])},
		RetryPolicy:  &pb.RetryPolicy{MaxExecutionAttempts: s.Retry.Max, RetryOnFailure: s.Retry.Failure, RetryOnLoss: s.Retry.Loss}}
}

func Eligible(s Spec, c *pb.Capabilities) bool {
	r := s.Requirements
	return c != nil && (r.OS == "ANY" || r.OS == OS(c.Os)) && (r.Arch == "ANY" || r.Arch == Arch(c.Architecture)) &&
		r.CPU <= c.LogicalCpuCores && r.Memory <= c.MemoryMib && len(c.SupportedCommands) == 1 &&
		c.SupportedCommands[0].CommandId == s.Command && c.SupportedCommands[0].WorkspaceId == s.Workspace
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
		c.LogicalCpuCores > 64 || c.MemoryMib > 1048576 || len(c.SupportedCommands) > 1 ||
		r.Availability < 1 || r.Availability > 3 {
		return Invalid()
	}
	for _, p := range c.SupportedCommands {
		if p == nil || p.CommandId != "sum" || p.WorkspaceId != "demo" {
			return Invalid()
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
	for _, o := range []*pb.CapturedOutput{r.Stdout, r.Stderr} {
		if o == nil || o.Truncated == nil || len(o.Data) > 16384 || (*o.Truncated && len(o.Data) != 16384) {
			return Invalid()
		}
	}
	return nil
}
