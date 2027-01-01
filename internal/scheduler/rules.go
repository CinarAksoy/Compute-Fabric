package scheduler

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/CinarAksoy/Compute-Fabric/internal/demo"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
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

const CheckpointVersion uint32 = 1
const CheckpointMigrationVersion uint32 = 2
const CheckpointFormatVersion uint32 = 1
const CheckpointRuntimeVersion uint32 = 1
const MaxPauseCycles = 20
const MaxZeroProgressPauses = 2
const MaxCheckpointSegments = 1000
const MaxCheckpointTotalBytes uint64 = 256 << 20
const MaxInlineCheckpointManifestBytes = 49152

const WorkspaceVersion uint32 = 1
const DefaultMaxSnapshotBytes uint64 = 1 << 30   // 1 GiB
const DefaultMaxArtifactBytes uint64 = 256 << 20 // 256 MiB
const MaxWorkerChunkBytes uint32 = 32768
const MaxStagingFailures = 3

const ContainerVersion uint32 = 1
const CancelVersion uint32 = 1
const ServiceVersion uint32 = 1
const CommandExec = "exec"
const MaxExecArguments = 64
const MaxExecArgumentBytes = 1024
const MaxExecTimeoutSeconds uint32 = 86400
const MaxSupportedCommands = 8
const ProfileIDGoTest = "go-test"
const ProfileVersionGoTest uint32 = 1
const ServiceProfileIDDemo = "service-demo"
const ServiceProfileVersionDemo uint32 = 1
const MaxServiceRestartsInWindow uint32 = 20

var gpuIDPattern = regexp.MustCompile(`^GPU-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
var sha256Pattern = regexp.MustCompile(`^[0-9a-f]{64}$`)
var imageDigestPattern = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
var runtimeNamePattern = regexp.MustCompile(`^[A-Z0-9_]{2,32}$`)
var projectAliasPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)
var traceIDPattern = regexp.MustCompile(`^tr_[0-9a-f]{16,32}$`)
var serviceHealthPathPattern = regexp.MustCompile(`^/[A-Za-z0-9._/-]{0,63}$`)

func ValidGPUId(id string) bool       { return gpuIDPattern.MatchString(id) }
func ValidSHA256(id string) bool      { return sha256Pattern.MatchString(id) }
func ValidImageDigest(id string) bool { return imageDigestPattern.MatchString(id) }
func ValidRuntimeName(s string) bool  { return runtimeNamePattern.MatchString(s) }
func ValidProjectAlias(s string) bool { return projectAliasPattern.MatchString(s) }
func ValidTraceID(s string) bool      { return traceIDPattern.MatchString(s) }
func ValidServiceHealthPath(s string) bool {
	return serviceHealthPathPattern.MatchString(s) && !strings.Contains(s, "..")
}

// ValidExecArguments validates a direct-argv owner command invocation.
// arguments[0] must be either a bare executable name resolved via PATH or a
// safe relative path within the staged workspace (never an absolute host path
// or traversal containing "..").
func ValidExecArguments(args []string) bool {
	if len(args) < 1 || len(args) > MaxExecArguments {
		return false
	}
	prog := args[0]
	if strings.TrimSpace(prog) == "" || len(prog) > MaxExecArgumentBytes || !utf8.ValidString(prog) || strings.ContainsRune(prog, 0) {
		return false
	}
	if strings.HasPrefix(prog, "/") || strings.HasPrefix(prog, "\\") || (len(prog) >= 2 && prog[1] == ':') || strings.Contains(prog, ":") {
		return false
	}
	norm := strings.ReplaceAll(prog, "\\", "/")
	for _, seg := range strings.Split(norm, "/") {
		if seg == ".." {
			return false
		}
	}
	for i := 1; i < len(args); i++ {
		arg := args[i]
		if len(arg) > MaxExecArgumentBytes || !utf8.ValidString(arg) || strings.ContainsRune(arg, 0) {
			return false
		}
	}
	return true
}

// ExecInputDigest returns the deterministic 64-hex SHA-256 input digest binding
// a checkpointed owner exec job to its exact argv and optional snapshot digest.
func ExecInputDigest(args []string, snapshotManifestDigest string) string {
	h := sha256.New()
	_, _ = h.Write([]byte("fabric-exec-v1:"))
	_, _ = h.Write([]byte(snapshotManifestDigest))
	for _, a := range args {
		_, _ = h.Write([]byte{0})
		_, _ = h.Write([]byte(a))
	}
	return hex.EncodeToString(h.Sum(nil))
}

func NewTraceID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "tr_" + hex.EncodeToString(b[:])
}

type CheckpointPolicy struct {
	Version        uint32 `json:"version"`
	FormatVersion  uint32 `json:"format_version"`
	RuntimeVersion uint32 `json:"runtime_version"`
	Migratable     bool   `json:"migratable,omitempty"`
}

type SnapshotRef struct {
	SnapshotID     string `json:"snapshot_id"`
	ManifestDigest string `json:"manifest_digest"`
}

type ExecutionProfileRef struct {
	ProfileID  string `json:"profile_id"`
	Version    uint32 `json:"version"`
	Revision   string `json:"revision"`
	TargetOS   string `json:"target_os"`
	TargetArch string `json:"target_arch"`
}

type Retry struct {
	Max     uint32 `json:"max_execution_attempts"`
	Failure bool   `json:"retry_on_failure"`
	Loss    bool   `json:"retry_on_loss"`
}
type Spec struct {
	Command          string               `json:"command_id"`
	Arguments        []string             `json:"arguments"`
	Workspace        string               `json:"workspace_id"`
	Requirements     Requirements         `json:"requirements"`
	Timeout          uint32               `json:"timeout_seconds"`
	Retry            Retry                `json:"retry_policy"`
	Checkpoint       *CheckpointPolicy    `json:"checkpoint_policy,omitempty"`
	Snapshot         *SnapshotRef         `json:"snapshot,omitempty"`
	ExecutionProfile *ExecutionProfileRef `json:"execution_profile,omitempty"`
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
func PauseReason(v pb.PauseReason) string   { return enumName(v, "PAUSE_REASON_") }
func CheckpointStorageMode(v pb.CheckpointStorageMode) string {
	return enumName(v, "CHECKPOINT_STORAGE_MODE_")
}
func ParseCheckpointStorageMode(s string) pb.CheckpointStorageMode {
	switch s {
	case "LOCAL_ONLY":
		return pb.CheckpointStorageMode_CHECKPOINT_STORAGE_MODE_LOCAL_ONLY
	case "DURABLE_CONTROLLER":
		return pb.CheckpointStorageMode_CHECKPOINT_STORAGE_MODE_DURABLE_CONTROLLER
	default:
		return pb.CheckpointStorageMode_CHECKPOINT_STORAGE_MODE_UNSPECIFIED
	}
}
func ServicePolicyMode(v pb.ServicePolicyMode) string {
	return enumName(v, "SERVICE_POLICY_MODE_")
}
func ServiceState(v pb.ServiceState) string {
	return enumName(v, "SERVICE_STATE_")
}
func ServiceDesiredState(v pb.ServiceDesiredState) string {
	return enumName(v, "SERVICE_DESIRED_STATE_")
}
func ServiceRestartPolicy(v pb.ServiceRestartPolicy) string {
	switch v {
	case pb.ServiceRestartPolicy_SERVICE_RESTART_POLICY_NEVER:
		return "never"
	case pb.ServiceRestartPolicy_SERVICE_RESTART_POLICY_ON_FAILURE:
		return "on-failure"
	case pb.ServiceRestartPolicy_SERVICE_RESTART_POLICY_ALWAYS:
		return "always"
	default:
		return ""
	}
}
func ParseServiceRestartPolicy(s string) pb.ServiceRestartPolicy {
	switch s {
	case "never":
		return pb.ServiceRestartPolicy_SERVICE_RESTART_POLICY_NEVER
	case "on-failure":
		return pb.ServiceRestartPolicy_SERVICE_RESTART_POLICY_ON_FAILURE
	case "always":
		return pb.ServiceRestartPolicy_SERVICE_RESTART_POLICY_ALWAYS
	default:
		return pb.ServiceRestartPolicy_SERVICE_RESTART_POLICY_UNSPECIFIED
	}
}
func ValidServiceState(s string) bool {
	switch s {
	case "PENDING", "STARTING", "HEALTHY", "UNHEALTHY", "CRASH_LOOP_BACKOFF", "STOPPING", "STOPPED", "LOST":
		return true
	default:
		return false
	}
}
func ValidServiceDesiredState(s string) bool {
	return s == "RUNNING" || s == "STOPPED"
}
func ValidServiceRestartPolicy(s string) bool {
	return s == "never" || s == "on-failure" || s == "always"
}
func JobState(s string) pb.JobState { return pb.JobState(pb.JobState_value["JOB_STATE_"+s]) }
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
	if s.Checkpoint != nil {
		cp := &pb.CheckpointPolicy{Version: s.Checkpoint.Version, FormatVersion: s.Checkpoint.FormatVersion, RuntimeVersion: s.Checkpoint.RuntimeVersion}
		if s.Checkpoint.Migratable {
			cp.Migratable = proto.Bool(true)
		}
		job.CheckpointPolicy = cp
	}
	if s.Snapshot != nil {
		job.Snapshot = &pb.SnapshotRef{SnapshotId: s.Snapshot.SnapshotID, ManifestDigest: s.Snapshot.ManifestDigest}
	}
	if s.ExecutionProfile != nil {
		ep := s.ExecutionProfile
		job.ExecutionProfile = &pb.ExecutionProfileRef{
			ProfileId:  ep.ProfileID,
			Version:    ep.Version,
			Revision:   ep.Revision,
			TargetOs:   pb.OperatingSystem(pb.OperatingSystem_value["OPERATING_SYSTEM_"+ep.TargetOS]),
			TargetArch: pb.Architecture(pb.Architecture_value["ARCHITECTURE_"+ep.TargetArch]),
		}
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
func SelectDevice(job *pb.JobSpec, c *pb.Capabilities, gpuVersion uint32, age time.Duration, selected string) (string, bool) {
	gpu, _, ok := SelectAssignment(job, c, gpuVersion, c.GetCheckpoint().GetVersion(), c.GetWorkspace().GetVersion(), c.GetContainer().GetVersion(), age, selected)
	return gpu, ok
}

// SelectDeviceWithCheckpoint enforces GPU and cooperative checkpoint
// version compatibility so legacy Workers never receive checkpoint assignments.
func SelectDeviceWithCheckpoint(job *pb.JobSpec, c *pb.Capabilities, gpuVersion, checkpointVersion uint32, age time.Duration, selected string) (string, bool) {
	gpu, _, ok := SelectAssignment(job, c, gpuVersion, checkpointVersion, c.GetWorkspace().GetVersion(), c.GetContainer().GetVersion(), age, selected)
	return gpu, ok
}

// SelectDeviceWithFeatures enforces GPU, checkpoint, and workspace version
// compatibility so legacy Workers never receive unsupported assignments.
func SelectDeviceWithFeatures(job *pb.JobSpec, c *pb.Capabilities, gpuVersion, checkpointVersion, workspaceVersion uint32, age time.Duration, selected string) (string, bool) {
	gpu, _, ok := SelectAssignment(job, c, gpuVersion, checkpointVersion, workspaceVersion, c.GetContainer().GetVersion(), age, selected)
	return gpu, ok
}

// SelectAssignment enforces GPU, checkpoint, workspace, and container profile
// version compatibility, returning selected GPU ID (for gpu_demo) or selected
// pinned image digest (for go-test).
func SelectAssignment(job *pb.JobSpec, c *pb.Capabilities, gpuVersion, checkpointVersion, workspaceVersion, containerVersion uint32, age time.Duration, selected string) (gpuID string, imageDigest string, ok bool) {
	if !MatchesResources(job, c) {
		return "", "", false
	}
	r := job.Requirements.Gpu
	if job.CommandId == "sum" {
		return "", "", r == nil && job.CheckpointPolicy == nil && job.Snapshot == nil && job.ExecutionProfile == nil && selected == ""
	}
	if job.CommandId == "batch" {
		cp := job.CheckpointPolicy
		cc := c.GetCheckpoint()
		if r != nil || job.Snapshot != nil || job.ExecutionProfile != nil || selected != "" || cp == nil ||
			cp.Version != CheckpointVersion || cp.FormatVersion != CheckpointFormatVersion || cp.RuntimeVersion != CheckpointRuntimeVersion ||
			checkpointVersion < CheckpointVersion || checkpointVersion > CheckpointMigrationVersion ||
			cc == nil || (cc.Version != CheckpointVersion && cc.Version != CheckpointMigrationVersion) ||
			cc.FormatVersion != cp.FormatVersion || cc.RuntimeVersion != cp.RuntimeVersion {
			return "", "", false
		}
		if cp.GetMigratable() && (checkpointVersion < CheckpointMigrationVersion || cc.Version < CheckpointMigrationVersion) {
			return "", "", false
		}
		return "", "", true
	}
	if job.CommandId == "inventory" {
		wc := c.GetWorkspace()
		return "", "", r == nil && job.CheckpointPolicy == nil && job.ExecutionProfile == nil && selected == "" && job.Snapshot != nil &&
			workspaceVersion == WorkspaceVersion && wc != nil &&
			wc.Version == WorkspaceVersion && wc.MaxSnapshotBytes > 0 && wc.MaxArtifactBytes > 0
	}
	if job.CommandId == CommandExec {
		if r != nil || job.ExecutionProfile != nil || selected != "" || !ValidExecArguments(job.Arguments) {
			return "", "", false
		}
		wc := c.GetWorkspace()
		if workspaceVersion != WorkspaceVersion || wc == nil || wc.Version != WorkspaceVersion || wc.MaxSnapshotBytes == 0 || wc.MaxArtifactBytes == 0 {
			return "", "", false
		}
		if cp := job.CheckpointPolicy; cp != nil {
			cc := c.GetCheckpoint()
			if cp.Version != CheckpointVersion || cp.FormatVersion != CheckpointFormatVersion || cp.RuntimeVersion != CheckpointRuntimeVersion ||
				checkpointVersion < CheckpointVersion || checkpointVersion > CheckpointMigrationVersion ||
				cc == nil || (cc.Version != CheckpointVersion && cc.Version != CheckpointMigrationVersion) ||
				cc.FormatVersion != cp.FormatVersion || cc.RuntimeVersion != cp.RuntimeVersion {
				return "", "", false
			}
			if cp.GetMigratable() && (checkpointVersion < CheckpointMigrationVersion || cc.Version < CheckpointMigrationVersion) {
				return "", "", false
			}
		}
		return "", "", true
	}
	if job.CommandId == ProfileIDGoTest {
		wc := c.GetWorkspace()
		cc := c.GetContainer()
		ep := job.GetExecutionProfile()
		if r != nil || job.CheckpointPolicy != nil || selected != "" || job.Snapshot == nil || ep == nil ||
			workspaceVersion != WorkspaceVersion || wc == nil || wc.Version != WorkspaceVersion || wc.MaxSnapshotBytes == 0 || wc.MaxArtifactBytes == 0 ||
			containerVersion != ContainerVersion || cc == nil || cc.Version != ContainerVersion {
			return "", "", false
		}
		for _, prof := range cc.Profiles {
			if prof == nil {
				continue
			}
			if prof.ProfileId == ep.ProfileId && prof.Version == ep.Version && prof.Revision == ep.Revision &&
				prof.TargetOs == ep.TargetOs && prof.TargetArch == ep.TargetArch &&
				job.Requirements.LogicalCpuCores <= prof.MaxCpuCores &&
				job.Requirements.MemoryMib <= prof.MaxMemoryMib &&
				job.TimeoutSeconds <= prof.MaxTimeoutSeconds &&
				ValidImageDigest(prof.ImageDigest) {
				return "", prof.ImageDigest, true
			}
		}
		return "", "", false
	}
	if job.CommandId != "gpu_demo" || job.CheckpointPolicy != nil || job.Snapshot != nil || job.ExecutionProfile != nil || r == nil || r.Version != GPUVersion || r.Runtime != GPURuntime || r.MinVramMib < MinGPUVRAM || r.MinVramMib > MaxMemoryMiB || gpuVersion != GPUVersion || c.GetGpu().GetVersion() != GPUVersion || age < 0 || c.Os != pb.OperatingSystem_OPERATING_SYSTEM_WINDOWS || c.Architecture != pb.Architecture_ARCHITECTURE_AMD64 {
		return "", "", false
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
	return chosen, "", chosen != ""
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

func ParsePrefixedID(value, prefix string) (int64, error) {
	if prefix == "" || !strings.HasPrefix(value, prefix) {
		return 0, Invalid()
	}
	rest := value[len(prefix):]
	if len(rest) < 1 || len(rest) > 18 || rest[0] < '1' || rest[0] > '9' {
		return 0, Invalid()
	}
	for _, c := range rest {
		if c < '0' || c > '9' {
			return 0, Invalid()
		}
	}
	id, err := strconv.ParseInt(rest, 10, 64)
	if err != nil || id > MaxID {
		return 0, Invalid()
	}
	return id, nil
}

// SubtractServiceCapacity returns a shallow copy of capabilities with active
// service CPU and RAM reservations removed so preemptible jobs never overcommit
// the Worker.
func SubtractServiceCapacity(c *pb.Capabilities, resCPU, resMem uint32) *pb.Capabilities {
	if c == nil || (resCPU == 0 && resMem == 0) {
		return c
	}
	cp := proto.CloneOf(c)
	if resCPU >= cp.LogicalCpuCores {
		cp.LogicalCpuCores = 0
	} else {
		cp.LogicalCpuCores -= resCPU
	}
	if resMem >= cp.MemoryMib {
		cp.MemoryMib = 0
	} else {
		cp.MemoryMib -= resMem
	}
	return cp
}

func ParseSessionID(value string) (int64, error) {
	return ParsePrefixedID(value, "AS")
}
func ParseServiceID(value string) (int64, error) {
	return ParsePrefixedID(value, "SV")
}
func ParseServiceInstanceID(value string) (int64, error) {
	return ParsePrefixedID(value, "SI")
}
func ParseCheckpointUploadID(value string) (int64, error) {
	return ParsePrefixedID(value, "CU")
}
func ParseReplayID(value string) (int64, error) {
	return ParsePrefixedID(value, "EV")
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
		c.LogicalCpuCores > 64 || c.MemoryMib > 1048576 || len(c.SupportedCommands) > MaxSupportedCommands ||
		r.Availability < 1 || r.Availability > 3 {
		return Invalid()
	}
	commands := map[string]bool{}
	for _, p := range c.SupportedCommands {
		if p == nil || (p.CommandId != "sum" && p.CommandId != "gpu_demo" && p.CommandId != "batch" && p.CommandId != "inventory" && p.CommandId != ProfileIDGoTest && p.CommandId != CommandExec) || p.WorkspaceId != "demo" || commands[p.CommandId] {
			return Invalid()
		}
		commands[p.CommandId] = true
	}
	if commands["gpu_demo"] && (c.GetGpu().GetVersion() != GPUVersion || c.Os != pb.OperatingSystem_OPERATING_SYSTEM_WINDOWS || c.Architecture != pb.Architecture_ARCHITECTURE_AMD64) {
		return Invalid()
	}
	validCheckpointVer := func(v uint32) bool {
		return v == CheckpointVersion || v == CheckpointMigrationVersion
	}
	if commands["batch"] && (c.Checkpoint == nil || !validCheckpointVer(c.Checkpoint.Version) || c.Checkpoint.FormatVersion != CheckpointFormatVersion || c.Checkpoint.RuntimeVersion != CheckpointRuntimeVersion) {
		return Invalid()
	}
	if c.Checkpoint != nil && (!validCheckpointVer(c.Checkpoint.Version) || c.Checkpoint.FormatVersion != CheckpointFormatVersion || c.Checkpoint.RuntimeVersion != CheckpointRuntimeVersion) {
		return Invalid()
	}
	if (commands["inventory"] || commands[ProfileIDGoTest] || commands[CommandExec]) && (c.Workspace == nil || c.Workspace.Version != WorkspaceVersion || c.Workspace.MaxSnapshotBytes == 0 || c.Workspace.MaxArtifactBytes == 0) {
		return Invalid()
	}
	if c.Workspace != nil && (c.Workspace.Version != WorkspaceVersion || c.Workspace.MaxSnapshotBytes == 0 || c.Workspace.MaxSnapshotBytes > 1073741824 || c.Workspace.MaxArtifactBytes == 0 || c.Workspace.MaxArtifactBytes > 268435456) {
		return Invalid()
	}
	if commands[ProfileIDGoTest] && (c.Container == nil || c.Container.Version != ContainerVersion || len(c.Container.Profiles) == 0) {
		return Invalid()
	}
	if c.Container != nil {
		if c.Container.Version != ContainerVersion || !ValidRuntimeName(c.Container.Runtime) || len(c.Container.Profiles) > 8 {
			return Invalid()
		}
		seenProf := map[string]bool{}
		hasGoTest := false
		for _, prof := range c.Container.Profiles {
			if prof == nil || prof.ProfileId != ProfileIDGoTest || prof.Version != ProfileVersionGoTest ||
				!ValidSHA256(prof.Revision) || prof.TargetOs != pb.OperatingSystem_OPERATING_SYSTEM_LINUX ||
				(prof.TargetArch != pb.Architecture_ARCHITECTURE_AMD64 && prof.TargetArch != pb.Architecture_ARCHITECTURE_ARM64) ||
				!ValidImageDigest(prof.ImageDigest) ||
				prof.MaxCpuCores < 1 || prof.MaxCpuCores > 64 ||
				prof.MaxMemoryMib < 256 || prof.MaxMemoryMib > MaxMemoryMiB ||
				prof.MaxTimeoutSeconds < 1 || prof.MaxTimeoutSeconds > 300 ||
				prof.MaxPids < 16 || prof.MaxPids > 4096 ||
				prof.MaxTmpMib < 16 || prof.MaxTmpMib > 4096 {
				return Invalid()
			}
			key := fmt.Sprintf("%s:%d:%s:%d:%d", prof.ProfileId, prof.Version, prof.Revision, prof.TargetOs, prof.TargetArch)
			if seenProf[key] {
				return Invalid()
			}
			seenProf[key] = true
			if prof.ProfileId == ProfileIDGoTest {
				hasGoTest = true
			}
		}
		if commands[ProfileIDGoTest] && !hasGoTest {
			return Invalid()
		}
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
	if c.Service != nil {
		sc := c.Service
		if sc.Version != ServiceVersion || !ValidRuntimeName(sc.Runtime) ||
			sc.Policy < pb.ServicePolicyMode_SERVICE_POLICY_MODE_DISABLED ||
			sc.Policy > pb.ServicePolicyMode_SERVICE_POLICY_MODE_ALWAYS_ON ||
			sc.MaxServiceCpu > 64 || sc.MaxServiceMemoryMib > MaxMemoryMiB ||
			len(sc.Profiles) > 8 {
			return Invalid()
		}
		if sc.Policy != pb.ServicePolicyMode_SERVICE_POLICY_MODE_DISABLED {
			if sc.PortRangeStart < 1024 || sc.PortRangeEnd < sc.PortRangeStart || sc.PortRangeEnd > 65535 ||
				sc.MaxServiceCpu < 1 || sc.MaxServiceMemoryMib < 32 {
				return Invalid()
			}
		} else if sc.PortRangeStart != 0 || sc.PortRangeEnd != 0 {
			if sc.PortRangeStart < 1024 || sc.PortRangeEnd < sc.PortRangeStart || sc.PortRangeEnd > 65535 {
				return Invalid()
			}
		}
		seenSvc := map[string]bool{}
		for _, prof := range sc.Profiles {
			if prof == nil || !ValidProjectAlias(prof.ProfileId) || prof.Version < 1 ||
				!ValidSHA256(prof.Revision) ||
				prof.TargetOs != pb.OperatingSystem_OPERATING_SYSTEM_LINUX ||
				(prof.TargetArch != pb.Architecture_ARCHITECTURE_AMD64 && prof.TargetArch != pb.Architecture_ARCHITECTURE_ARM64) ||
				!ValidImageDigest(prof.ImageDigest) ||
				prof.MaxCpuCores < 1 || prof.MaxCpuCores > 64 ||
				prof.DefaultCpuCores < 1 || prof.DefaultCpuCores > prof.MaxCpuCores ||
				prof.MaxMemoryMib < 32 || prof.MaxMemoryMib > MaxMemoryMiB ||
				prof.DefaultMemoryMib < 32 || prof.DefaultMemoryMib > prof.MaxMemoryMib ||
				prof.MaxPids < 16 || prof.MaxPids > 4096 ||
				prof.TmpMib < 16 || prof.TmpMib > 4096 ||
				!ValidServiceHealthPath(prof.HealthPath) ||
				prof.HealthIntervalS < 1 || prof.HealthIntervalS > 300 ||
				prof.HealthTimeoutS < 1 || prof.HealthTimeoutS > 30 ||
				prof.UnhealthyThreshold < 1 || prof.UnhealthyThreshold > 10 ||
				prof.StartupGraceS < 1 || prof.StartupGraceS > 300 ||
				ServiceRestartPolicy(prof.DefaultRestartPolicy) == "" ||
				prof.MaxRestartsInWindow < 1 || prof.MaxRestartsInWindow > MaxServiceRestartsInWindow ||
				prof.RestartWindowS < 10 || prof.RestartWindowS > 3600 {
				return Invalid()
			}
			key := fmt.Sprintf("%s:%d:%s:%d:%d", prof.ProfileId, prof.Version, prof.Revision, prof.TargetOs, prof.TargetArch)
			if seenSvc[key] {
				return Invalid()
			}
			seenSvc[key] = true
		}
	}
	return nil
}

func ValidPauseReason(r pb.PauseReason) bool {
	return r == pb.PauseReason_PAUSE_REASON_OWNER_ACTIVITY || r == pb.PauseReason_PAUSE_REASON_MANUAL
}

func ValidDetail(s string) bool {
	return ValidBoundedASCII(s, 128)
}

func ValidBoundedASCII(s string, maxLen int) bool {
	if len(s) == 0 || len(s) > maxLen {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] > 0x7e {
			return false
		}
	}
	return true
}

func ValidateCheckpointManifest(m *pb.CheckpointManifest, expectedTotal uint64, expectedInputDigest string) error {
	if m == nil || m.FormatVersion != CheckpointFormatVersion || m.RuntimeVersion != CheckpointRuntimeVersion ||
		m.TotalRecords != expectedTotal || m.ProcessedRecords > m.TotalRecords ||
		m.InputDigest != expectedInputDigest || !ValidSHA256(m.InputDigest) || !ValidSHA256(m.ManifestDigest) ||
		m.SegmentCount > MaxCheckpointSegments || m.TotalBytes > MaxCheckpointTotalBytes {
		return Invalid()
	}
	if m.ProcessedRecords == 0 && (m.SegmentCount != 0 || m.TotalBytes != 0) {
		return Invalid()
	}
	if m.ProcessedRecords > 0 && (m.SegmentCount == 0 || m.TotalBytes == 0) {
		return Invalid()
	}
	return nil
}

func ValidateCheckpointManifestForJob(spec Spec, m *pb.CheckpointManifest) error {
	if spec.Checkpoint == nil || m == nil {
		return Invalid()
	}
	switch spec.Command {
	case "batch":
		total, err := demo.BatchArguments(spec.Arguments)
		if err != nil {
			return err
		}
		return ValidateCheckpointManifest(m, total, demo.BatchInputDigest(total))
	case CommandExec:
		if m.TotalRecords < 1 || m.TotalRecords > demo.MaxBatchRecords {
			return Invalid()
		}
		snapDigest := ""
		if spec.Snapshot != nil {
			snapDigest = spec.Snapshot.ManifestDigest
		}
		return ValidateCheckpointManifest(m, m.TotalRecords, ExecInputDigest(spec.Arguments, snapDigest))
	default:
		return Invalid()
	}
}

func ValidateResult(r *pb.Result) error {
	if r == nil || r.Outcome < 1 || r.Outcome > 6 ||
		(r.Outcome == pb.ResultOutcome_RESULT_OUTCOME_EXITED && r.ExitCode == nil) ||
		((r.Outcome == pb.ResultOutcome_RESULT_OUTCOME_START_FAILED || r.Outcome == pb.ResultOutcome_RESULT_OUTCOME_TRANSFER_FAILED || r.Outcome == pb.ResultOutcome_RESULT_OUTCOME_CANCELLED) && r.ExitCode != nil) {
		return Invalid()
	}
	if r.LocalStopReason != nil && (r.Outcome != pb.ResultOutcome_RESULT_OUTCOME_LOCAL_STOP || r.GetLocalStopReason() != "OWNER_ACTIVITY") {
		return Invalid()
	}
	if r.FailureDetail != nil && !ValidBoundedASCII(*r.FailureDetail, 256) {
		return Invalid()
	}
	if len(r.Artifacts) > 16 {
		return Invalid()
	}
	seenArt := map[string]bool{}
	for _, a := range r.Artifacts {
		if a == nil || !ValidBoundedASCII(a.Name, 128) || !ValidBoundedASCII(a.MediaType, 128) || !ValidSHA256(a.Sha256) || seenArt[a.Name] {
			return Invalid()
		}
		if _, err := ParseID(a.ArtifactId, 'R'); err != nil {
			return Invalid()
		}
		seenArt[a.Name] = true
	}
	for _, o := range []*pb.CapturedOutput{r.Stdout, r.Stderr} {
		if o == nil || o.Truncated == nil || len(o.Data) > 16384 || (*o.Truncated && len(o.Data) != 16384) {
			return Invalid()
		}
	}
	return nil
}
