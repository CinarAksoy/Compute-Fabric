package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/execution"
	"github.com/CinarAksoy/Compute-Fabric/internal/localcontrol"
	"github.com/CinarAksoy/Compute-Fabric/internal/localstate"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// A journaled record whose DesiredState is localTombstone must never be
// relaunched. The supervisor keeps retrying its teardown and reports confirmed
// STOPPED only once no container for the instance can exist.
const localTombstone = "STOPPED"

const (
	diagOwnerStop = "emergency stop terminated local service"
	diagRevoked   = "worker authority revoked; local service terminated"
	diagShutdown  = "worker shutdown stopped local service"
)

type managedServiceRecord struct {
	ServiceID           string  `json:"service_id"`
	Alias               string  `json:"alias"`
	InstanceID          string  `json:"instance_id"`
	Generation          uint64  `json:"generation"`
	DesiredState        string  `json:"desired_state"`
	State               string  `json:"state"`
	ContainerID         string  `json:"container_id,omitempty"`
	ProfileID           string  `json:"profile_id"`
	ProfileVersion      uint32  `json:"profile_version"`
	ProfileRevision     string  `json:"profile_revision"`
	ImageDigest         string  `json:"image_digest"`
	CPUCores            uint32  `json:"cpu_cores"`
	MemoryMiB           uint32  `json:"memory_mib"`
	HostPort            uint32  `json:"host_port"`
	HealthPath          string  `json:"health_path"`
	RestartPolicy       string  `json:"restart_policy"`
	RestartCount        uint32  `json:"restart_count"`
	RestartTimesMS      []int64 `json:"restart_times_ms,omitempty"`
	ConsecutiveFailures uint32  `json:"consecutive_failures"`
	BackoffUntilMS      int64   `json:"backoff_until_ms,omitempty"`
	StartedAtMS         int64   `json:"started_at_ms,omitempty"`
	LastProbeAtMS       int64   `json:"last_probe_at_ms,omitempty"`
	LastProbeStatus     *int32  `json:"last_probe_status,omitempty"`
	LastProbeMS         *uint32 `json:"last_probe_ms,omitempty"`
	LastDiagnostic      string  `json:"last_diagnostic,omitempty"`
	LastReportedState   string  `json:"last_reported_state,omitempty"`
	LastReportedRestart uint32  `json:"last_reported_restart,omitempty"`
	TraceID             string  `json:"trace_id,omitempty"`
}

func (r *managedServiceRecord) tombstone(diag string) {
	r.DesiredState = localTombstone
	r.State = "STOPPING"
	r.LastDiagnostic = diag
}

type pendingServiceReport struct {
	Key     string `json:"key"`
	Payload []byte `json:"payload"`
}

// ServiceSupervisor manages owner-approved private long-running service
// containers alongside—but strictly isolated from—the single preemptible job slot.
type ServiceSupervisor struct {
	Client   pb.WorkerServiceClient
	Runtime  execution.ServiceRuntime
	Profiles []execution.ServiceProfile
	StateDir string
	Device   string
	Policy   string // DISABLED | ON_DEMAND | ALWAYS_ON
	IdleOnly bool
	// IdleOnlyFn reports the Worker's live idle-only setting, which a local
	// policy.json can change at runtime. When nil, IdleOnly applies.
	IdleOnlyFn     func() bool
	MaxCPU         uint32
	MaxMemoryMiB   uint32
	PortRangeStart uint32
	PortRangeEnd   uint32
	TokenFile      string
	// Drain makes Run return once no local or Controller-assigned service is
	// left. It is used with Policy DISABLED to confirm leftover services STOPPED.
	Drain         bool
	SyncInterval  time.Duration
	BackoffBase   time.Duration
	BackoffMax    time.Duration
	ProbeClient   *http.Client
	Now           func() time.Time
	Stopped       func() bool
	OnDenied      func()
	OnCapsChanged func()

	mu      sync.Mutex
	records map[string]*managedServiceRecord // keyed by instance_id
	pending []pendingServiceReport
	orphans map[string]execution.OwnedServiceContainer // keyed by container ID
	// discovered is set once owned containers have been listed, so every
	// container the journal does not track is known before a confirmed STOPPED.
	discovered bool
	caps       atomic.Value  // *pb.ServiceCapabilities
	reserved   atomic.Uint64 // CPU cores << 32 | memory MiB of journaled services
	stopping   atomic.Bool   // owner stop or revocation observed; no further launches
}

func (s *ServiceSupervisor) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

func (s *ServiceSupervisor) idleOnly() bool {
	if s.IdleOnlyFn != nil {
		return s.IdleOnlyFn()
	}
	return s.IdleOnly
}

// idleOnlyRefusal returns why idle-only mode refuses a service with the given
// restart policy, or "". It is the startup rule (an idle-only Worker refuses
// FABRIC_SERVICE_POLICY=ALWAYS_ON and always-restart services) applied to the
// live setting, so enabling idle_only in policy.json cannot bypass it.
func (s *ServiceSupervisor) idleOnlyRefusal(restartPolicy string) string {
	switch {
	case !s.idleOnly():
		return ""
	case s.Policy == execution.ServicePolicyAlwaysOn:
		return "idle-only worker refuses ALWAYS_ON service policy"
	case restartPolicy == execution.ServiceRestartAlways:
		return "idle-only worker refuses always-on service"
	}
	return ""
}

func (s *ServiceSupervisor) isStopped() bool {
	if s.Stopped != nil {
		return s.Stopped()
	}
	return Stopped(s.StateDir)
}

func serviceJournalPath(dir, device string) string {
	return filepath.Join(dir, "services-"+device+".json")
}

func servicePendingPath(dir, device string) string {
	return filepath.Join(dir, "services-pending-"+device+".json")
}

func (s *ServiceSupervisor) journalPath() string { return serviceJournalPath(s.StateDir, s.Device) }

func (s *ServiceSupervisor) pendingPath() string { return servicePendingPath(s.StateDir, s.Device) }

func (s *ServiceSupervisor) syncInterval() time.Duration {
	if s.SyncInterval > 0 {
		return s.SyncInterval
	}
	return 2 * time.Second
}

func (s *ServiceSupervisor) backoffBase() time.Duration {
	if s.BackoffBase > 0 {
		return s.BackoffBase
	}
	return execution.ServiceBackoffBase
}

func (s *ServiceSupervisor) backoffMax() time.Duration {
	if s.BackoffMax > 0 {
		return s.BackoffMax
	}
	return execution.ServiceBackoffMax
}

func (s *ServiceSupervisor) httpClient(timeout time.Duration) *http.Client {
	if s.ProbeClient != nil {
		return s.ProbeClient
	}
	return &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			Proxy:               nil,
			DisableKeepAlives:   true,
			MaxIdleConnsPerHost: 1,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func (s *ServiceSupervisor) Capabilities() *pb.ServiceCapabilities {
	if s.idleOnly() && s.Policy == execution.ServicePolicyAlwaysOn {
		// Withdraw at once rather than at the next capability probe.
		return nil
	}
	v, _ := s.caps.Load().(*pb.ServiceCapabilities)
	return v
}

// Reservations reports the CPU cores and MiB held by journaled services
// without taking s.mu, so a job lease check never waits behind a slow Step.
func (s *ServiceSupervisor) Reservations() (uint32, uint32) {
	if s == nil {
		return 0, 0
	}
	v := s.reserved.Load()
	return uint32(v >> 32), uint32(v)
}

// Summaries returns lightweight local service metadata without tokens or payload diagnostics.
func (s *ServiceSupervisor) Summaries() []localcontrol.ServiceSummary {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.records) == 0 {
		return nil
	}
	out := make([]localcontrol.ServiceSummary, 0, len(s.records))
	for _, r := range s.records {
		out = append(out, localcontrol.ServiceSummary{
			ServiceID: r.ServiceID,
			Alias:     r.Alias,
			State:     r.State,
			HostPort:  r.HostPort,
		})
	}
	return out
}

func (s *ServiceSupervisor) publishReservationsLocked() {
	var cpu, mem uint64
	for _, r := range s.records {
		cpu += uint64(r.CPUCores)
		mem += uint64(r.MemoryMiB)
	}
	s.reserved.Store(min(cpu, math.MaxUint32)<<32 | min(mem, math.MaxUint32))
}

func (s *ServiceSupervisor) policyProto() pb.ServicePolicyMode {
	switch s.Policy {
	case execution.ServicePolicyAlwaysOn:
		if s.idleOnly() {
			return pb.ServicePolicyMode_SERVICE_POLICY_MODE_DISABLED
		}
		return pb.ServicePolicyMode_SERVICE_POLICY_MODE_ALWAYS_ON
	case execution.ServicePolicyOnDemand:
		return pb.ServicePolicyMode_SERVICE_POLICY_MODE_ON_DEMAND
	default:
		return pb.ServicePolicyMode_SERVICE_POLICY_MODE_DISABLED
	}
}

// RefreshCapabilities probes the local container runtime and advertises
// service capabilities only when policy is enabled and probes pass.
func (s *ServiceSupervisor) RefreshCapabilities(ctx context.Context) *pb.ServiceCapabilities {
	if s == nil || s.Runtime == nil || s.Policy == "" || s.Policy == execution.ServicePolicyDisabled || s.stopping.Load() {
		s.caps.Store((*pb.ServiceCapabilities)(nil))
		return nil
	}
	if s.idleOnly() && s.Policy == execution.ServicePolicyAlwaysOn {
		s.caps.Store((*pb.ServiceCapabilities)(nil))
		return nil
	}
	runtimeName, ready, err := s.Runtime.Probe(ctx)
	if err != nil || len(ready) == 0 || s.stopping.Load() {
		s.caps.Store((*pb.ServiceCapabilities)(nil))
		return nil
	}
	sc := &pb.ServiceCapabilities{
		Version:             scheduler.ServiceVersion,
		Runtime:             runtimeName,
		Policy:              s.policyProto(),
		MaxServiceCpu:       s.MaxCPU,
		MaxServiceMemoryMib: s.MaxMemoryMiB,
		PortRangeStart:      s.PortRangeStart,
		PortRangeEnd:        s.PortRangeEnd,
	}
	for _, p := range ready {
		rev, rerr := p.Revision()
		if rerr != nil {
			continue
		}
		sc.Profiles = append(sc.Profiles, &pb.ServiceProfileCapability{
			ProfileId:            p.ID,
			Version:              p.Version,
			Revision:             rev,
			TargetOs:             pb.OperatingSystem(pb.OperatingSystem_value["OPERATING_SYSTEM_"+p.TargetOS]),
			TargetArch:           pb.Architecture(pb.Architecture_value["ARCHITECTURE_"+p.TargetArch]),
			ImageDigest:          p.ImageDigest,
			DefaultCpuCores:      p.DefaultCPUCores,
			DefaultMemoryMib:     p.DefaultMemoryMiB,
			MaxCpuCores:          p.MaxCPUCores,
			MaxMemoryMib:         p.MaxMemoryMiB,
			MaxPids:              p.MaxPIDs,
			TmpMib:               p.TmpMiB,
			HealthPath:           p.HealthPath,
			HealthIntervalS:      p.HealthIntervalS,
			HealthTimeoutS:       p.HealthTimeoutS,
			UnhealthyThreshold:   p.UnhealthyThreshold,
			StartupGraceS:        p.StartupGraceS,
			DefaultRestartPolicy: scheduler.ParseServiceRestartPolicy(p.DefaultRestartPolicy),
			MaxRestartsInWindow:  p.MaxRestartsInWindow,
			RestartWindowS:       p.RestartWindowS,
			AuthRequired:         p.AuthRequired || s.TokenFile != "",
		})
	}
	if len(sc.Profiles) == 0 {
		s.caps.Store((*pb.ServiceCapabilities)(nil))
		return nil
	}
	s.caps.Store(sc)
	return sc
}

func (s *ServiceSupervisor) findProfile(id string, ver uint32, rev string) (execution.ServiceProfile, bool) {
	for _, p := range s.Profiles {
		pRev, err := p.Revision()
		if err != nil {
			continue
		}
		if p.ID == id && p.Version == ver && pRev == rev {
			return p, true
		}
	}
	return execution.ServiceProfile{}, false
}

func readServiceJournal(dir, device string) (map[string]*managedServiceRecord, error) {
	records := map[string]*managedServiceRecord{}
	data, err := os.ReadFile(serviceJournalPath(dir, device))
	if os.IsNotExist(err) {
		return records, nil
	}
	if err != nil {
		return nil, err
	}
	if jerr := json.Unmarshal(data, &records); jerr != nil {
		return nil, fmt.Errorf("invalid service journal: %w", jerr)
	}
	if records == nil {
		records = map[string]*managedServiceRecord{}
	}
	return records, nil
}

func readPendingServiceReports(dir, device string) ([]pendingServiceReport, error) {
	var pending []pendingServiceReport
	data, err := os.ReadFile(servicePendingPath(dir, device))
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if jerr := json.Unmarshal(data, &pending); jerr != nil {
		return nil, fmt.Errorf("invalid pending service reports: %w", jerr)
	}
	return pending, nil
}

// HasServiceState reports whether the Worker state directory holds journaled
// service instances or unsent service reports for the device.
func HasServiceState(dir, device string) (bool, error) {
	records, err := readServiceJournal(dir, device)
	if err != nil {
		return false, err
	}
	pending, err := readPendingServiceReports(dir, device)
	if err != nil {
		return false, err
	}
	return len(records) > 0 || len(pending) > 0, nil
}

// TombstoneServiceJournal marks every journaled service instance as locally
// stopped after an owner stop. The caller must hold the Worker state lock.
// The supervisor then reports each instance STOPPED once its container is
// verified gone, instead of relaunching it.
func TombstoneServiceJournal(dir, device, diag string) (int, error) {
	records, err := readServiceJournal(dir, device)
	if err != nil || len(records) == 0 {
		return 0, err
	}
	for _, rec := range records {
		rec.tombstone(diag)
	}
	data, err := json.Marshal(records)
	if err != nil {
		return 0, err
	}
	return len(records), localstate.Write(serviceJournalPath(dir, device), data)
}

func (s *ServiceSupervisor) loadState() error {
	records, err := readServiceJournal(s.StateDir, s.Device)
	if err != nil {
		return err
	}
	pending, err := readPendingServiceReports(s.StateDir, s.Device)
	if err != nil {
		return err
	}
	s.records = records
	s.pending = pending
	s.orphans = map[string]execution.OwnedServiceContainer{}
	s.discovered = false
	s.publishReservationsLocked()
	return nil
}

func (s *ServiceSupervisor) saveJournalLocked() error {
	s.publishReservationsLocked()
	data, err := json.Marshal(s.records)
	if err != nil {
		return err
	}
	return localstate.Write(s.journalPath(), data)
}

func (s *ServiceSupervisor) savePendingLocked() error {
	data, err := json.Marshal(s.pending)
	if err != nil {
		return err
	}
	return localstate.Write(s.pendingPath(), data)
}

func (s *ServiceSupervisor) enqueueReportLocked(req *pb.ReportServiceStatusRequest) error {
	raw, err := proto.Marshal(req)
	if err != nil {
		return err
	}
	key := fmt.Sprintf("%s:%d:%s:%d", req.InstanceId, req.Generation, req.State.String(), req.RestartCount)
	// Deduplicate identical pending entries while preserving newest STOPPED confirmation.
	filtered := s.pending[:0]
	for _, p := range s.pending {
		if strings.HasPrefix(p.Key, req.InstanceId+":") && req.State == pb.ServiceState_SERVICE_STATE_STOPPED {
			continue
		}
		if p.Key == key {
			continue
		}
		filtered = append(filtered, p)
	}
	s.pending = append(filtered, pendingServiceReport{Key: key, Payload: raw})
	return s.savePendingLocked()
}

func (s *ServiceSupervisor) sanitizeDiag(msg string) string {
	s_ := strings.Map(func(r rune) rune {
		if r >= 0x20 && r <= 0x7e {
			return r
		}
		return ' '
	}, msg)
	s_ = strings.TrimSpace(s_)
	if len(s_) > 256 {
		s_ = s_[:256]
	}
	return s_
}

// serviceStartDiagnostic maps a launch failure to a bounded code. The Docker
// output, image references, and host paths in err stay in the local log.
func serviceStartDiagnostic(err error) string {
	switch {
	case errors.Is(err, execution.ErrServiceTokenUnavailable):
		return "start failed: SERVICE_TOKEN_UNAVAILABLE"
	case errors.Is(err, execution.ErrServiceNetworkUnavailable):
		return "start failed: SERVICE_NETWORK_UNAVAILABLE"
	case errors.Is(err, execution.ErrProfileUnavailable):
		return "start failed: PROFILE_UNAVAILABLE"
	case errors.Is(err, execution.ErrRuntimeUnavailable):
		return "start failed: RUNTIME_UNAVAILABLE"
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return "start failed: INTERRUPTED"
	default:
		return "start failed: START_FAILED"
	}
}

// probeDiagnostic maps a health probe transport error to a bounded code.
func probeDiagnostic(err error) string {
	var netErr net.Error
	lower := strings.ToLower(err.Error())
	switch {
	case errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout()):
		return "health probe error: TIMEOUT"
	case strings.Contains(lower, "connection refused") || strings.Contains(lower, "actively refused"):
		return "health probe error: CONNECTION_REFUSED"
	case strings.Contains(lower, "connection reset") || strings.Contains(lower, "forcibly closed") || errors.Is(err, io.EOF):
		return "health probe error: CONNECTION_RESET"
	default:
		return "health probe error: PROBE_FAILED"
	}
}

func (s *ServiceSupervisor) authDenied(err error) bool {
	code := status.Code(err)
	return code == codes.Unauthenticated || code == codes.PermissionDenied
}

// untrackedContainerPossible reports whether a container for the instance may
// exist outside the journal, which forbids a confirmed STOPPED report.
func (s *ServiceSupervisor) untrackedContainerPossible(instanceID string) bool {
	if !s.discovered {
		return true
	}
	for _, c := range s.orphans {
		if c.ServiceInstanceID == instanceID {
			return true
		}
	}
	return false
}

// discoverLocked lists labeled service containers. Containers the journal does
// not track (a crash between docker create and the journal write, or a Worker
// restart after a crash) become orphans for the next reconciliation.
func (s *ServiceSupervisor) discoverLocked(ctx context.Context) {
	owned, err := s.Runtime.ListOwned(ctx)
	if err != nil {
		return
	}
	s.discovered = true
	for _, c := range owned {
		matched := false
		for _, rec := range s.records {
			if rec.ContainerID == c.ID {
				matched = true
				break
			}
			if rec.ContainerID == "" && rec.ServiceInstanceIDMatches(c) {
				rec.ContainerID = c.ID
				matched = true
				break
			}
		}
		if !matched {
			s.orphans[c.ID] = c
		}
	}
	_ = s.saveJournalLocked()
}

func stoppedReport(serviceID, instanceID string, generation uint64, restarts uint32, diag string) *pb.ReportServiceStatusRequest {
	confirmed := true
	return &pb.ReportServiceStatusRequest{
		ServiceId:        serviceID,
		InstanceId:       instanceID,
		Generation:       generation,
		State:            pb.ServiceState_SERVICE_STATE_STOPPED,
		RestartCount:     restarts,
		ConfirmedStopped: &confirmed,
		Diagnostic:       &diag,
	}
}

// EmergencyStop force-removes every local managed service container, even
// while disconnected from the Controller, and journals confirmed STOPPED
// reports for the instances whose containers are verified gone.
func (s *ServiceSupervisor) EmergencyStop(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.emergencyStopLocked(ctx, diagOwnerStop, true)
}

// emergencyStopLocked is EmergencyStop for callers that already hold s.mu. An
// instance is confirmed STOPPED and dropped only after its container is
// verified gone and a label sweep found no other container for it. Otherwise
// it stays journaled as a tombstone so a later pass or the next Worker start
// retries. flush is false when the Controller already denied this Worker.
func (s *ServiceSupervisor) emergencyStopLocked(ctx context.Context, diag string, flush bool) error {
	s.stopping.Store(true)
	s.caps.Store((*pb.ServiceCapabilities)(nil))
	if s.records == nil {
		if err := s.loadState(); err != nil {
			return err
		}
	}
	var firstErr error
	note := func(err error) {
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	survivors := map[string]bool{}
	owned, listErr := s.Runtime.ListOwned(ctx)
	note(listErr)
	if listErr == nil {
		s.discovered = true
		for _, c := range owned {
			if err := s.Runtime.ForceRemove(ctx, c.ID); err != nil {
				note(err)
				survivors[c.ServiceInstanceID] = true
				continue
			}
			delete(s.orphans, c.ID)
			if _, tracked := s.records[c.ServiceInstanceID]; tracked || c.ServiceID == "" || c.ServiceInstanceID == "" || c.Generation == 0 {
				continue
			}
			note(s.enqueueReportLocked(stoppedReport(c.ServiceID, c.ServiceInstanceID, c.Generation, 0, "emergency stop removed untracked service container")))
		}
	}
	for instID, rec := range s.records {
		rec.tombstone(diag)
		if rec.ContainerID != "" {
			if err := s.Runtime.ForceRemove(ctx, rec.ContainerID); err != nil {
				note(err)
				continue
			}
			rec.ContainerID = ""
		}
		if listErr != nil || survivors[instID] {
			continue
		}
		if err := s.enqueueReportLocked(stoppedReport(rec.ServiceID, rec.InstanceID, rec.Generation, rec.RestartCount, diag)); err != nil {
			note(err)
			continue
		}
		delete(s.records, instID)
	}
	note(s.saveJournalLocked())
	if flush {
		s.flushPendingLocked(ctx, 1500*time.Millisecond)
	}
	return firstErr
}

// shutdownLocked stops every managed service container when the Worker exits
// normally, so no container outlives the Worker process. Desired-RUNNING
// records stay journaled without a container and are relaunched when the
// Worker next starts; the Controller shows them LOST in the meantime.
func (s *ServiceSupervisor) shutdownLocked(ctx context.Context) error {
	s.caps.Store((*pb.ServiceCapabilities)(nil))
	var firstErr error
	note := func(err error) {
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	for _, rec := range s.records {
		if rec.ContainerID == "" {
			continue
		}
		if err := s.Runtime.StopAndRemove(ctx, rec.ContainerID); err != nil {
			// The journaled container is adopted or removed at the next start.
			note(err)
			continue
		}
		rec.ContainerID = ""
		if rec.DesiredState != localTombstone {
			rec.State = "PENDING"
			rec.LastDiagnostic = diagShutdown
			rec.LastReportedState = ""
			rec.LastProbeAtMS = 0
			rec.ConsecutiveFailures = 0
		}
	}
	if owned, err := s.Runtime.ListOwned(ctx); err == nil {
		for _, c := range owned {
			if rerr := s.Runtime.StopAndRemove(ctx, c.ID); rerr != nil {
				note(rerr)
				continue
			}
			delete(s.orphans, c.ID)
		}
	} else {
		note(err)
	}
	note(s.saveJournalLocked())
	s.flushPendingLocked(ctx, 1500*time.Millisecond)
	return firstErr
}

// finishOwnerStop reconciles the journal after an owner stop, retrying the
// teardown briefly. Anything still unverified stays journaled as a tombstone
// for the sweep at the next Worker start.
func (s *ServiceSupervisor) finishOwnerStop() error {
	var err error
	for attempt := 0; attempt < 5; attempt++ {
		s.mu.Lock()
		err = s.emergencyStopLocked(context.Background(), diagOwnerStop, true)
		remaining := len(s.records)
		s.mu.Unlock()
		if err == nil && remaining == 0 {
			return nil
		}
		time.Sleep(time.Second)
	}
	slog.Error("owner stop left service teardown unverified; the next Worker start retries", "error", fmt.Sprint(err))
	return err
}

// watchStop polls the owner stop marker independently of Step and s.mu. On
// detection it cancels in-flight RPCs, probes, and Docker calls, then
// force-removes every labeled service container without waiting for Step.
func (s *ServiceSupervisor) watchStop(ctx context.Context, cancelStep context.CancelFunc, stopped chan<- struct{}) {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if !s.isStopped() {
				continue
			}
			s.stopping.Store(true)
			s.caps.Store((*pb.ServiceCapabilities)(nil))
			cancelStep()
			sweepCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			removed, err := execution.SweepOwnedServices(sweepCtx, s.Runtime)
			cancel()
			if err != nil {
				slog.Error("emergency stop sweep incomplete; retrying under the supervisor lock", "removed", len(removed), "error", err.Error())
			} else {
				slog.Warn("emergency stop removed managed service containers", "count", len(removed))
			}
			close(stopped)
			return
		}
	}
}

func (s *ServiceSupervisor) flushPendingLocked(ctx context.Context, timeout time.Duration) bool {
	if s.Client == nil || len(s.pending) == 0 {
		return false
	}
	remaining := make([]pendingServiceReport, 0, len(s.pending))
	denied := false
	for i, item := range s.pending {
		var req pb.ReportServiceStatusRequest
		if proto.Unmarshal(item.Payload, &req) != nil {
			continue
		}
		callCtx, cancel := context.WithTimeout(ctx, timeout)
		_, err := s.Client.ReportServiceStatus(callCtx, &req)
		cancel()
		if err == nil {
			continue
		}
		if s.authDenied(err) {
			denied = true
			remaining = append(remaining, s.pending[i:]...)
			break
		}
		if transient(err) {
			remaining = append(remaining, s.pending[i:]...)
			break
		}
		// Non-retryable contract rejection (e.g. stale generation/already stopped).
		slog.Warn("dropping rejected pending service report", "instance", req.InstanceId, "code", status.Code(err).String())
	}
	s.pending = remaining
	_ = s.savePendingLocked()
	return denied
}

// Run starts the service supervision loop. It blocks until ctx is cancelled,
// emergency stop triggers, or the Worker identity is revoked, and tears down
// every managed service container before returning.
func (s *ServiceSupervisor) Run(ctx context.Context) error {
	if s == nil || s.Runtime == nil {
		<-ctx.Done()
		return nil
	}
	s.mu.Lock()
	if err := s.loadState(); err != nil {
		s.mu.Unlock()
		return err
	}
	s.mu.Unlock()
	if s.isStopped() {
		return s.finishOwnerStop()
	}

	// Step and capability probes run under stepCtx so the stop watcher can
	// cancel whatever they are blocked on.
	stepCtx, cancelStep := context.WithCancel(ctx)
	defer cancelStep()
	stopped := make(chan struct{})
	watchCtx, cancelWatch := context.WithCancel(context.Background())
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		s.watchStop(watchCtx, cancelStep, stopped)
	}()
	defer func() {
		cancelWatch()
		<-watchDone
	}()

	s.mu.Lock()
	s.discoverLocked(stepCtx)
	s.mu.Unlock()

	lastProfCount := -1
	if cc := s.RefreshCapabilities(stepCtx); cc != nil {
		lastProfCount = len(cc.Profiles)
	}
	if s.OnCapsChanged != nil {
		s.OnCapsChanged()
	}

	// Execute one immediate cycle before waiting on tickers.
	if s.Step(stepCtx) {
		return s.afterTerminalStep()
	}

	syncTicker := time.NewTicker(s.syncInterval())
	defer syncTicker.Stop()
	probeTicker := time.NewTicker(3 * time.Second)
	defer probeTicker.Stop()

	for {
		select {
		case <-stopped:
			slog.Warn("emergency stop detected; terminating all local managed services")
			return s.finishOwnerStop()
		case <-ctx.Done():
			if s.isStopped() {
				return s.finishOwnerStop()
			}
			s.mu.Lock()
			err := s.shutdownLocked(context.Background())
			s.mu.Unlock()
			if err != nil {
				slog.Error("worker shutdown could not verify service container removal", "error", err.Error())
			}
			return nil
		case <-probeTicker.C:
			cc := s.RefreshCapabilities(stepCtx)
			n := 0
			if cc != nil {
				n = len(cc.Profiles)
			}
			if n != lastProfCount {
				lastProfCount = n
				if s.OnCapsChanged != nil {
					s.OnCapsChanged()
				}
			}
		case <-syncTicker.C:
			if s.Step(stepCtx) {
				return s.afterTerminalStep()
			}
		}
	}
}

// afterTerminalStep finishes an owner stop that Step detected; a revocation or
// a completed drain needs no further work.
func (s *ServiceSupervisor) afterTerminalStep() error {
	if s.isStopped() {
		return s.finishOwnerStop()
	}
	return nil
}

func (r *managedServiceRecord) ServiceInstanceIDMatches(c execution.OwnedServiceContainer) bool {
	return r.InstanceID == c.ServiceInstanceID && r.Generation == c.Generation
}

// launchRefusal returns why local policy refuses to run an assignment, or "".
// The same gates apply to fresh launches, journaled records, and orphaned
// containers left by a previous Worker run.
func (s *ServiceSupervisor) launchRefusal(a *pb.DesiredServiceAssignment) string {
	switch {
	case s.Policy == "" || s.Policy == execution.ServicePolicyDisabled:
		return "services disabled on this worker"
	case s.idleOnlyRefusal(scheduler.ServiceRestartPolicy(a.RestartPolicy)) != "":
		return s.idleOnlyRefusal(scheduler.ServiceRestartPolicy(a.RestartPolicy))
	case a.HostPort < s.PortRangeStart || a.HostPort > s.PortRangeEnd:
		return "assigned port outside worker approved loopback range"
	}
	if _, ok := s.findProfile(a.ProfileId, a.ProfileVersion, a.ProfileRevision); !ok {
		return "approved service profile revision unavailable locally"
	}
	return ""
}

func (s *ServiceSupervisor) adoptable(a *pb.DesiredServiceAssignment, c execution.OwnedServiceContainer) bool {
	return a.Generation == c.Generation &&
		a.DesiredState == pb.ServiceDesiredState_SERVICE_DESIRED_STATE_RUNNING &&
		c.ProfileID == a.ProfileId && c.ProfileRevision == a.ProfileRevision &&
		!s.stopping.Load() && s.launchRefusal(a) == ""
}

// finishStoppedLocked confirms a record whose container is gone, unless a
// container for it could still exist outside the journal; then the record
// stays a tombstone and a later pass confirms it.
func (s *ServiceSupervisor) finishStoppedLocked(instID string, rec *managedServiceRecord) *pb.ReportServiceStatusRequest {
	if rec.DesiredState != localTombstone {
		rec.tombstone(rec.LastDiagnostic)
	}
	if rec.ContainerID != "" || s.untrackedContainerPossible(instID) {
		return nil
	}
	rec.State = "STOPPED"
	delete(s.records, instID)
	return s.buildReport(rec, true)
}

// Step performs one reconciliation, health-probe, restart, and reporting pass.
// Returns true if supervision terminated due to emergency stop, authority
// denial, or a completed drain.
func (s *ServiceSupervisor) Step(ctx context.Context) bool {
	if s.stopping.Load() || s.isStopped() {
		_ = s.EmergencyStop(context.Background())
		return true
	}

	s.mu.Lock()
	if s.records == nil {
		if err := s.loadState(); err != nil {
			s.mu.Unlock()
			slog.Error("service journal load failed", "error", err.Error())
			return false
		}
	}
	if !s.discovered {
		s.discoverLocked(ctx)
	}
	if s.flushPendingLocked(ctx, rpcTimeout) {
		_ = s.emergencyStopLocked(context.Background(), diagRevoked, false)
		s.mu.Unlock()
		if s.OnDenied != nil {
			s.OnDenied()
		}
		return true
	}
	s.mu.Unlock()

	// Sync desired assignments from Controller.
	var synced []*pb.DesiredServiceAssignment
	syncOK := false
	if s.Client != nil {
		callCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
		resp, err := s.Client.SyncServices(callCtx, &pb.SyncServicesRequest{ServiceVersion: scheduler.ServiceVersion})
		cancel()
		if err != nil {
			if s.authDenied(err) {
				s.mu.Lock()
				_ = s.emergencyStopLocked(context.Background(), diagRevoked, false)
				s.mu.Unlock()
				if s.OnDenied != nil {
					s.OnDenied()
				}
				return true
			}
			slog.Debug("service sync unavailable; continuing local supervision", "code", status.Code(err).String())
		} else {
			syncOK = true
			synced = resp.GetServices()
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	var toReport []*pb.ReportServiceStatusRequest
	if syncOK {
		desiredByInst := map[string]*pb.DesiredServiceAssignment{}
		for _, a := range synced {
			desiredByInst[a.InstanceId] = a
		}
		// Reconcile orphaned containers from a previous run: adopt only what local
		// policy would launch now, and remove everything else.
		for cid, c := range s.orphans {
			a, ok := desiredByInst[c.ServiceInstanceID]
			if ok && s.adoptable(a, c) {
				if _, exists := s.records[a.InstanceId]; !exists {
					rec := s.newRecord(a)
					rec.ContainerID = cid
					rec.State = "STARTING"
					rec.StartedAtMS = s.now().UnixMilli()
					s.records[a.InstanceId] = rec
					delete(s.orphans, cid)
					slog.Info("adopted running service container after worker restart", "service", a.ServiceId, "instance", a.InstanceId, "container", cid[:min(12, len(cid))])
					continue
				}
			}
			slog.Info("removing orphaned managed service container", "container", cid[:min(12, len(cid))], "instance", c.ServiceInstanceID)
			if err := s.Runtime.StopAndRemove(ctx, cid); err != nil {
				slog.Warn("orphaned service container removal unverified", "container", cid[:min(12, len(cid))], "error", err.Error())
				continue
			}
			delete(s.orphans, cid)
		}

		for _, a := range synced {
			rec, exists := s.records[a.InstanceId]
			if a.DesiredState == pb.ServiceDesiredState_SERVICE_DESIRED_STATE_STOPPED {
				if exists {
					if rec.DesiredState != localTombstone {
						rec.tombstone("service stopped and removed")
					}
					if rec.ContainerID != "" {
						if err := s.Runtime.StopAndRemove(ctx, rec.ContainerID); err != nil {
							slog.Error("failed to stop service container", "instance", a.InstanceId, "error", err.Error())
							continue
						}
						rec.ContainerID = ""
					}
					if req := s.finishStoppedLocked(a.InstanceId, rec); req != nil {
						toReport = append(toReport, req)
					}
					continue
				}
				if !s.untrackedContainerPossible(a.InstanceId) {
					toReport = append(toReport, stoppedReport(a.ServiceId, a.InstanceId, a.Generation, 0, "service stopped and removed"))
				}
				continue
			}

			// Desired RUNNING:
			if exists && rec.DesiredState == localTombstone {
				// Never relaunch a locally stopped instance; teardown finishes below.
				continue
			}
			if exists && rec.Generation != a.Generation {
				if rec.ContainerID != "" {
					if err := s.Runtime.StopAndRemove(ctx, rec.ContainerID); err != nil {
						slog.Error("failed to stop superseded service container", "instance", a.InstanceId, "error", err.Error())
						continue
					}
				}
				delete(s.records, a.InstanceId)
				exists = false
			}
			reason := s.launchRefusal(a)
			if exists {
				if reason != "" {
					// Policy changed since launch (for example, services disabled).
					rec.tombstone(reason)
				}
				continue
			}
			if reason != "" {
				if !s.untrackedContainerPossible(a.InstanceId) {
					toReport = append(toReport, stoppedReport(a.ServiceId, a.InstanceId, a.Generation, 0, reason))
				}
				continue
			}
			s.records[a.InstanceId] = s.newRecord(a)
		}

		// Stop any local record no longer present in Controller desired RUNNING set.
		for instID, rec := range s.records {
			if _, ok := desiredByInst[instID]; ok {
				continue
			}
			if rec.ContainerID != "" {
				if err := s.Runtime.StopAndRemove(ctx, rec.ContainerID); err != nil {
					slog.Error("failed to stop unassigned service container", "instance", instID, "error", err.Error())
					continue
				}
			}
			delete(s.records, instID)
		}
	}

	now := s.now()
	nowMS := now.UnixMilli()

	// Supervise every active local service record.
	for instID, rec := range s.records {
		if s.stopping.Load() {
			// The stop watcher already swept the containers; the emergency
			// teardown reconciles the journal after this pass.
			break
		}
		if rec.DesiredState != localTombstone {
			// Enforced here as well as at sync, so idle-only mode enabled while
			// the Controller is unreachable still stops refused services.
			if reason := s.idleOnlyRefusal(rec.RestartPolicy); reason != "" {
				rec.tombstone(reason)
			}
		}
		if rec.DesiredState == localTombstone {
			if rec.ContainerID != "" {
				if err := s.Runtime.StopAndRemove(ctx, rec.ContainerID); err != nil {
					slog.Error("service teardown unverified; retrying", "instance", instID, "error", err.Error())
					continue
				}
				rec.ContainerID = ""
			}
			if req := s.finishStoppedLocked(instID, rec); req != nil {
				toReport = append(toReport, req)
			}
			continue
		}
		if rec.State == "CRASH_LOOP_BACKOFF" {
			// Circuit breaker tripped: halt automatic restarts until owner intervenes.
			if rec.LastReportedState != "CRASH_LOOP_BACKOFF" {
				toReport = append(toReport, s.buildReport(rec, false))
			}
			continue
		}
		prof, ok := s.findProfile(rec.ProfileID, rec.ProfileVersion, rec.ProfileRevision)
		if !ok {
			rec.tombstone("service profile no longer available locally")
			if rec.ContainerID != "" {
				if err := s.Runtime.StopAndRemove(ctx, rec.ContainerID); err != nil {
					slog.Error("service teardown unverified; retrying", "instance", instID, "error", err.Error())
					continue
				}
				rec.ContainerID = ""
			}
			if req := s.finishStoppedLocked(instID, rec); req != nil {
				toReport = append(toReport, req)
			}
			continue
		}

		// Launch container if none running and backoff window elapsed.
		if rec.ContainerID == "" {
			if rec.BackoffUntilMS > nowMS {
				continue
			}
			if s.stopping.Load() || s.isStopped() {
				break
			}
			cid, err := s.Runtime.Start(ctx, execution.ServiceLaunchSpec{
				ServiceID:         rec.ServiceID,
				ServiceInstanceID: rec.InstanceID,
				Generation:        rec.Generation,
				Profile:           prof,
				HostPort:          rec.HostPort,
				CPUCores:          rec.CPUCores,
				MemoryMiB:         rec.MemoryMiB,
				TokenFile:         s.TokenFile,
			})
			if err != nil {
				slog.Warn("service container launch failed", "instance", rec.InstanceID, "error", err.Error())
				// A failed launch may leave a created container behind; list again
				// before any confirmed STOPPED report.
				s.discovered = false
				if ctx.Err() != nil {
					continue
				}
				rec.LastDiagnostic = serviceStartDiagnostic(err)
				s.handleContainerExitLocked(rec, prof, 1, false, now)
				if rec.State == "STOPPED" {
					if req := s.finishStoppedLocked(instID, rec); req != nil {
						toReport = append(toReport, req)
					}
				} else {
					toReport = append(toReport, s.buildReport(rec, false))
				}
				continue
			}
			rec.ContainerID = cid
			rec.State = "STARTING"
			rec.StartedAtMS = nowMS
			rec.LastProbeAtMS = 0
			rec.ConsecutiveFailures = 0
			rec.BackoffUntilMS = 0
			rec.LastDiagnostic = "container started"
			toReport = append(toReport, s.buildReport(rec, false))
			continue
		}

		// Inspect running container state.
		st, exists, ierr := s.Runtime.Inspect(ctx, rec.ContainerID)
		if s.stopping.Load() || s.isStopped() {
			break
		}
		if ierr != nil {
			continue
		}
		if !exists || !st.Running {
			exitCode := 1
			oom := false
			if exists {
				exitCode = st.ExitCode
				oom = st.OOMKilled
				if err := s.Runtime.StopAndRemove(ctx, rec.ContainerID); err != nil {
					slog.Error("exited service container removal unverified; retrying", "instance", instID, "error", err.Error())
					continue
				}
			}
			rec.ContainerID = ""
			rec.LastDiagnostic = s.sanitizeDiag(fmt.Sprintf("container exited (code=%d oom=%t)", exitCode, oom))
			s.handleContainerExitLocked(rec, prof, exitCode, oom, now)
			if rec.State == "STOPPED" {
				if req := s.finishStoppedLocked(instID, rec); req != nil {
					toReport = append(toReport, req)
				}
			} else {
				toReport = append(toReport, s.buildReport(rec, false))
			}
			continue
		}

		// Perform loopback HTTP health probe when interval elapsed.
		intervalMS := int64(prof.HealthIntervalS) * 1000
		if rec.LastProbeAtMS > 0 && nowMS-rec.LastProbeAtMS < intervalMS {
			continue
		}
		prevState := rec.State
		statusCode, probeMS, probeErr := s.probeLoopback(ctx, rec.HostPort, prof.HealthPath, time.Duration(prof.HealthTimeoutS)*time.Second)
		if probeErr != nil && ctx.Err() != nil {
			// Cancelled by emergency stop; not a health signal.
			continue
		}
		rec.LastProbeAtMS = nowMS
		ms := uint32(max(probeMS, 0))
		rec.LastProbeMS = &ms
		if probeErr == nil && statusCode == http.StatusOK {
			ps := int32(statusCode)
			rec.LastProbeStatus = &ps
			rec.ConsecutiveFailures = 0
			rec.State = "HEALTHY"
			rec.LastDiagnostic = "health probe passed"
		} else {
			rec.ConsecutiveFailures++
			if probeErr == nil {
				ps := int32(statusCode)
				rec.LastProbeStatus = &ps
				rec.LastDiagnostic = fmt.Sprintf("health probe HTTP %d", statusCode)
			} else {
				ps := int32(0)
				rec.LastProbeStatus = &ps
				rec.LastDiagnostic = probeDiagnostic(probeErr)
			}
			graceElapsed := nowMS-rec.StartedAtMS >= int64(prof.StartupGraceS)*1000
			if rec.State == "STARTING" && !graceElapsed {
				rec.State = "STARTING"
			} else if rec.ConsecutiveFailures >= prof.UnhealthyThreshold {
				rec.State = "UNHEALTHY"
			}
		}
		if rec.State != prevState || rec.LastReportedState != rec.State || rec.LastReportedRestart != rec.RestartCount {
			toReport = append(toReport, s.buildReport(rec, false))
		}
	}

	_ = s.saveJournalLocked()

	// Send status reports. After the first transient failure the Controller is
	// treated as unreachable for this pass and the rest are queued unsent, so a
	// partition never holds s.mu for one RPC timeout per report.
	offline := s.Client == nil
	for _, req := range toReport {
		if offline {
			_ = s.enqueueReportLocked(req)
			continue
		}
		callCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
		resp, err := s.Client.ReportServiceStatus(callCtx, req)
		cancel()
		if err != nil {
			if s.authDenied(err) {
				// s.mu is held: use the locked teardown, never EmergencyStop.
				_ = s.emergencyStopLocked(context.Background(), diagRevoked, false)
				if s.OnDenied != nil {
					s.OnDenied()
				}
				return true
			}
			if transient(err) || ctx.Err() != nil {
				offline = true
				_ = s.enqueueReportLocked(req)
				continue
			}
			slog.Warn("dropping rejected service report", "instance", req.InstanceId, "code", status.Code(err).String())
			continue
		}
		if rec, ok := s.records[req.InstanceId]; ok {
			rec.LastReportedState = scheduler.ServiceState(req.State)
			rec.LastReportedRestart = req.RestartCount
		}
		if resp.GetDesiredState() != pb.ServiceDesiredState_SERVICE_DESIRED_STATE_STOPPED {
			continue
		}
		rec, ok := s.records[req.InstanceId]
		if !ok {
			continue
		}
		if rec.DesiredState != localTombstone {
			rec.tombstone("service stopped on controller command")
		}
		if rec.ContainerID != "" {
			if err := s.Runtime.StopAndRemove(ctx, rec.ContainerID); err != nil {
				slog.Error("failed to stop service container", "instance", req.InstanceId, "error", err.Error())
				continue
			}
			rec.ContainerID = ""
		}
		if stopReq := s.finishStoppedLocked(req.InstanceId, rec); stopReq != nil {
			// Flushed at the start of the next pass.
			_ = s.enqueueReportLocked(stopReq)
		}
	}
	_ = s.saveJournalLocked()

	if s.Drain && syncOK && len(synced) == 0 && len(s.records) == 0 && len(s.orphans) == 0 && len(s.pending) == 0 && s.discovered {
		slog.Info("service drain complete; no managed services remain")
		return true
	}
	return false
}

func (s *ServiceSupervisor) newRecord(a *pb.DesiredServiceAssignment) *managedServiceRecord {
	tid := ""
	if a.TraceId != nil {
		tid = *a.TraceId
	}
	return &managedServiceRecord{
		ServiceID:       a.ServiceId,
		Alias:           a.Alias,
		InstanceID:      a.InstanceId,
		Generation:      a.Generation,
		DesiredState:    scheduler.ServiceDesiredState(a.DesiredState),
		State:           "PENDING",
		ProfileID:       a.ProfileId,
		ProfileVersion:  a.ProfileVersion,
		ProfileRevision: a.ProfileRevision,
		ImageDigest:     a.ImageDigest,
		CPUCores:        a.CpuCores,
		MemoryMiB:       a.MemoryMib,
		HostPort:        a.HostPort,
		HealthPath:      a.HealthPath,
		RestartPolicy:   scheduler.ServiceRestartPolicy(a.RestartPolicy),
		TraceID:         tid,
	}
}

func (s *ServiceSupervisor) handleContainerExitLocked(rec *managedServiceRecord, prof execution.ServiceProfile, exitCode int, oom bool, now time.Time) {
	shouldRestart := false
	switch rec.RestartPolicy {
	case execution.ServiceRestartAlways:
		shouldRestart = true
	case execution.ServiceRestartOnFailure:
		shouldRestart = exitCode != 0 || oom
	default:
		shouldRestart = false
	}
	if !shouldRestart {
		rec.State = "STOPPED"
		if rec.RestartPolicy == execution.ServiceRestartNever {
			rec.LastDiagnostic = "container exited; restart_policy=never"
		} else {
			rec.LastDiagnostic = "container exited cleanly (code=0)"
		}
		return
	}
	windowStart := now.Add(-time.Duration(prof.RestartWindowS) * time.Second).UnixMilli()
	var recent []int64
	for _, ts := range rec.RestartTimesMS {
		if ts >= windowStart {
			recent = append(recent, ts)
		}
	}
	if uint32(len(recent)) >= prof.MaxRestartsInWindow {
		rec.RestartTimesMS = recent
		rec.State = "CRASH_LOOP_BACKOFF"
		rec.BackoffUntilMS = 0
		rec.LastDiagnostic = fmt.Sprintf("crash loop circuit breaker tripped (%d restarts in %ds); automatic restarts halted", len(recent), prof.RestartWindowS)
		return
	}
	recent = append(recent, now.UnixMilli())
	rec.RestartTimesMS = recent
	rec.RestartCount++
	backoff := execution.RestartBackoff(len(recent), s.backoffBase(), s.backoffMax())
	rec.BackoffUntilMS = now.Add(backoff).UnixMilli()
	rec.State = "UNHEALTHY"
	rec.LastDiagnostic = fmt.Sprintf("restart %d scheduled after %s backoff (exit=%d oom=%t)", rec.RestartCount, backoff, exitCode, oom)
}

func (s *ServiceSupervisor) probeLoopback(ctx context.Context, port uint32, path string, timeout time.Duration) (int, int64, error) {
	url := fmt.Sprintf("http://127.0.0.1:%d%s", port, path)
	pctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(pctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, 0, err
	}
	start := time.Now()
	resp, err := s.httpClient(timeout).Do(req)
	elapsed := time.Since(start).Milliseconds()
	if err != nil {
		return 0, elapsed, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	return resp.StatusCode, elapsed, nil
}

func (s *ServiceSupervisor) buildReport(rec *managedServiceRecord, confirmedStopped bool) *pb.ReportServiceStatusRequest {
	stateEnum := pb.ServiceState(pb.ServiceState_value["SERVICE_STATE_"+rec.State])
	req := &pb.ReportServiceStatusRequest{
		ServiceId:           rec.ServiceID,
		InstanceId:          rec.InstanceID,
		Generation:          rec.Generation,
		State:               stateEnum,
		RestartCount:        rec.RestartCount,
		ConsecutiveFailures: rec.ConsecutiveFailures,
		LastProbeStatus:     rec.LastProbeStatus,
		LastProbeMs:         rec.LastProbeMS,
	}
	if rec.LastDiagnostic != "" {
		d := s.sanitizeDiag(rec.LastDiagnostic)
		req.Diagnostic = &d
	}
	if rec.BackoffUntilMS > 0 {
		b := uint64(rec.BackoffUntilMS)
		req.BackoffUntilUnixMs = &b
	}
	if confirmedStopped {
		c := true
		req.ConfirmedStopped = &c
	}
	return req
}
