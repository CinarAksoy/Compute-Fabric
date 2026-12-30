package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/execution"
	"github.com/CinarAksoy/Compute-Fabric/internal/localstate"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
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

type pendingServiceReport struct {
	Key     string `json:"key"`
	Payload []byte `json:"payload"`
}

// ServiceSupervisor manages owner-approved private long-running service
// containers alongside—but strictly isolated from—the single preemptible job slot.
type ServiceSupervisor struct {
	Client         pb.WorkerServiceClient
	Runtime        execution.ServiceRuntime
	Profiles       []execution.ServiceProfile
	StateDir       string
	Device         string
	Policy         string // DISABLED | ON_DEMAND | ALWAYS_ON
	IdleOnly       bool
	MaxCPU         uint32
	MaxMemoryMiB   uint32
	PortRangeStart uint32
	PortRangeEnd   uint32
	TokenFile      string
	SyncInterval   time.Duration
	BackoffBase    time.Duration
	BackoffMax     time.Duration
	ProbeClient    *http.Client
	Now            func() time.Time
	Stopped        func() bool
	OnDenied       func()
	OnCapsChanged  func()

	mu      sync.Mutex
	records map[string]*managedServiceRecord // keyed by instance_id
	pending []pendingServiceReport
	orphans map[string]execution.OwnedServiceContainer // keyed by container ID
	caps    atomic.Value                               // *pb.ServiceCapabilities
}

func (s *ServiceSupervisor) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

func (s *ServiceSupervisor) isStopped() bool {
	if s.Stopped != nil {
		return s.Stopped()
	}
	return Stopped(s.StateDir)
}

func (s *ServiceSupervisor) journalPath() string {
	return filepath.Join(s.StateDir, "services-"+s.Device+".json")
}

func (s *ServiceSupervisor) pendingPath() string {
	return filepath.Join(s.StateDir, "services-pending-"+s.Device+".json")
}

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
	v, _ := s.caps.Load().(*pb.ServiceCapabilities)
	return v
}

func (s *ServiceSupervisor) policyProto() pb.ServicePolicyMode {
	switch s.Policy {
	case execution.ServicePolicyAlwaysOn:
		if s.IdleOnly {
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
	if s == nil || s.Runtime == nil || s.Policy == "" || s.Policy == execution.ServicePolicyDisabled {
		s.caps.Store((*pb.ServiceCapabilities)(nil))
		return nil
	}
	if s.IdleOnly && s.Policy == execution.ServicePolicyAlwaysOn {
		s.caps.Store((*pb.ServiceCapabilities)(nil))
		return nil
	}
	runtimeName, ready, err := s.Runtime.Probe(ctx)
	if err != nil || len(ready) == 0 {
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

func (s *ServiceSupervisor) loadState() error {
	s.records = map[string]*managedServiceRecord{}
	s.orphans = map[string]execution.OwnedServiceContainer{}
	if data, err := os.ReadFile(s.journalPath()); err == nil {
		if jerr := json.Unmarshal(data, &s.records); jerr != nil {
			return fmt.Errorf("invalid service journal: %w", jerr)
		}
		if s.records == nil {
			s.records = map[string]*managedServiceRecord{}
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	if data, err := os.ReadFile(s.pendingPath()); err == nil {
		if jerr := json.Unmarshal(data, &s.pending); jerr != nil {
			return fmt.Errorf("invalid pending service reports: %w", jerr)
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	return nil
}

func (s *ServiceSupervisor) saveJournalLocked() error {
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

func (s *ServiceSupervisor) authDenied(err error) bool {
	code := status.Code(err)
	return code == codes.Unauthenticated || code == codes.PermissionDenied
}

// EmergencyStop immediately terminates and removes all local managed service
// containers—even when disconnected from the Controller—and persists STOPPED
// confirmations to flush on reconnect.
func (s *ServiceSupervisor) EmergencyStop(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.records == nil {
		_ = s.loadState()
	}
	var firstErr error
	// Stop every journaled managed service container.
	for instID, rec := range s.records {
		if rec.ContainerID != "" {
			if err := s.Runtime.StopAndRemove(ctx, rec.ContainerID); err != nil && firstErr == nil {
				firstErr = err
			} else {
				rec.ContainerID = ""
			}
		}
		confirmed := true
		diag := "emergency stop terminated local service"
		req := &pb.ReportServiceStatusRequest{
			ServiceId:        rec.ServiceID,
			InstanceId:       rec.InstanceID,
			Generation:       rec.Generation,
			State:            pb.ServiceState_SERVICE_STATE_STOPPED,
			RestartCount:     rec.RestartCount,
			ConfirmedStopped: &confirmed,
			Diagnostic:       &diag,
		}
		_ = s.enqueueReportLocked(req)
		delete(s.records, instID)
	}
	// Stop any owned service containers discovered via labels (even if not in journal).
	if owned, err := s.Runtime.ListOwned(ctx); err == nil {
		for _, c := range owned {
			if terr := s.Runtime.StopAndRemove(ctx, c.ID); terr != nil && firstErr == nil {
				firstErr = terr
			}
			if c.ServiceID != "" && c.ServiceInstanceID != "" && c.Generation > 0 {
				confirmed := true
				diag := "emergency stop removed orphaned service container"
				_ = s.enqueueReportLocked(&pb.ReportServiceStatusRequest{
					ServiceId:        c.ServiceID,
					InstanceId:       c.ServiceInstanceID,
					Generation:       c.Generation,
					State:            pb.ServiceState_SERVICE_STATE_STOPPED,
					ConfirmedStopped: &confirmed,
					Diagnostic:       &diag,
				})
			}
		}
	}
	s.orphans = map[string]execution.OwnedServiceContainer{}
	_ = s.saveJournalLocked()
	// Best-effort quick flush if Controller happens to be reachable.
	s.flushPendingLocked(ctx, 1500*time.Millisecond)
	return firstErr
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
// emergency stop triggers, or the Worker identity is revoked.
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
	if s.isStopped() {
		s.mu.Unlock()
		_ = s.EmergencyStop(context.Background())
		return nil
	}
	// Discover any already-running owned service containers from before a Worker crash.
	if owned, err := s.Runtime.ListOwned(ctx); err == nil {
		for _, c := range owned {
			matched := false
			for _, rec := range s.records {
				if rec.ContainerID == c.ID || (rec.ServiceInstanceIDMatches(c)) {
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
	s.mu.Unlock()

	lastProfCount := -1
	if cc := s.RefreshCapabilities(ctx); cc != nil {
		lastProfCount = len(cc.Profiles)
	}
	if s.OnCapsChanged != nil {
		s.OnCapsChanged()
	}

	// Execute one immediate cycle before waiting on tickers.
	if s.Step(ctx) {
		return nil
	}

	syncTicker := time.NewTicker(s.syncInterval())
	defer syncTicker.Stop()
	stopTicker := time.NewTicker(100 * time.Millisecond)
	defer stopTicker.Stop()
	probeTicker := time.NewTicker(3 * time.Second)
	defer probeTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			if s.isStopped() {
				_ = s.EmergencyStop(context.Background())
			}
			return nil
		case <-stopTicker.C:
			if s.isStopped() {
				slog.Warn("emergency stop detected; terminating all local managed services")
				_ = s.EmergencyStop(context.Background())
				return nil
			}
		case <-probeTicker.C:
			cc := s.RefreshCapabilities(ctx)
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
			if s.isStopped() {
				slog.Warn("emergency stop detected; terminating all local managed services")
				_ = s.EmergencyStop(context.Background())
				return nil
			}
			if s.Step(ctx) {
				return nil
			}
		}
	}
}

func (r *managedServiceRecord) ServiceInstanceIDMatches(c execution.OwnedServiceContainer) bool {
	return r.InstanceID == c.ServiceInstanceID && r.Generation == c.Generation
}

// Step performs one reconciliation, health-probe, restart, and reporting pass.
// Returns true if supervision terminated due to emergency stop or authority denial.
func (s *ServiceSupervisor) Step(ctx context.Context) bool {
	if s.isStopped() {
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
	if s.flushPendingLocked(ctx, rpcTimeout) {
		s.mu.Unlock()
		if s.OnDenied != nil {
			s.OnDenied()
		}
		_ = s.EmergencyStop(context.Background())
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
				if s.OnDenied != nil {
					s.OnDenied()
				}
				_ = s.EmergencyStop(context.Background())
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
		// Reconcile orphaned containers discovered on startup: adopt if desired RUNNING, remove otherwise.
		for cid, c := range s.orphans {
			a, ok := desiredByInst[c.ServiceInstanceID]
			if ok && a.Generation == c.Generation && a.DesiredState == pb.ServiceDesiredState_SERVICE_DESIRED_STATE_RUNNING {
				if _, exists := s.records[a.InstanceId]; !exists {
					s.records[a.InstanceId] = s.newRecord(a)
					s.records[a.InstanceId].ContainerID = cid
					s.records[a.InstanceId].State = "STARTING"
					s.records[a.InstanceId].StartedAtMS = s.now().UnixMilli()
					slog.Info("adopted running service container after worker restart", "service", a.ServiceId, "instance", a.InstanceId, "container", cid[:min(12, len(cid))])
				}
				delete(s.orphans, cid)
			} else {
				slog.Info("removing orphaned managed service container", "container", cid[:min(12, len(cid))], "instance", c.ServiceInstanceID)
				if err := s.Runtime.StopAndRemove(ctx, cid); err == nil {
					delete(s.orphans, cid)
					if ok && a.Generation == c.Generation && a.DesiredState == pb.ServiceDesiredState_SERVICE_DESIRED_STATE_STOPPED {
						confirmed := true
						diag := "orphaned container removed on worker reconciliation"
						toReport = append(toReport, &pb.ReportServiceStatusRequest{
							ServiceId:        a.ServiceId,
							InstanceId:       a.InstanceId,
							Generation:       a.Generation,
							State:            pb.ServiceState_SERVICE_STATE_STOPPED,
							ConfirmedStopped: &confirmed,
							Diagnostic:       &diag,
						})
					}
				}
			}
		}

		for _, a := range synced {
			rec, exists := s.records[a.InstanceId]
			if a.DesiredState == pb.ServiceDesiredState_SERVICE_DESIRED_STATE_STOPPED {
				if exists {
					if rec.ContainerID != "" {
						if err := s.Runtime.StopAndRemove(ctx, rec.ContainerID); err != nil {
							slog.Error("failed to stop service container", "instance", a.InstanceId, "error", err.Error())
							continue
						}
						rec.ContainerID = ""
					}
					delete(s.records, a.InstanceId)
				}
				confirmed := true
				diag := "service stopped and removed"
				toReport = append(toReport, &pb.ReportServiceStatusRequest{
					ServiceId:        a.ServiceId,
					InstanceId:       a.InstanceId,
					Generation:       a.Generation,
					State:            pb.ServiceState_SERVICE_STATE_STOPPED,
					ConfirmedStopped: &confirmed,
					Diagnostic:       &diag,
				})
				continue
			}

			// Desired RUNNING:
			if exists && rec.Generation != a.Generation {
				if rec.ContainerID != "" {
					_ = s.Runtime.StopAndRemove(ctx, rec.ContainerID)
				}
				delete(s.records, a.InstanceId)
				exists = false
			}
			if !exists {
				// Enforce local policy gates strictly.
				if s.Policy == "" || s.Policy == execution.ServicePolicyDisabled || (s.IdleOnly && scheduler.ServiceRestartPolicy(a.RestartPolicy) == execution.ServiceRestartAlways) {
					confirmed := true
					diag := "idle-only or disabled worker refuses always-on service"
					toReport = append(toReport, &pb.ReportServiceStatusRequest{
						ServiceId:        a.ServiceId,
						InstanceId:       a.InstanceId,
						Generation:       a.Generation,
						State:            pb.ServiceState_SERVICE_STATE_STOPPED,
						ConfirmedStopped: &confirmed,
						Diagnostic:       &diag,
					})
					continue
				}
				if a.HostPort < s.PortRangeStart || a.HostPort > s.PortRangeEnd {
					confirmed := true
					diag := "assigned port outside worker approved loopback range"
					toReport = append(toReport, &pb.ReportServiceStatusRequest{
						ServiceId:        a.ServiceId,
						InstanceId:       a.InstanceId,
						Generation:       a.Generation,
						State:            pb.ServiceState_SERVICE_STATE_STOPPED,
						ConfirmedStopped: &confirmed,
						Diagnostic:       &diag,
					})
					continue
				}
				if _, ok := s.findProfile(a.ProfileId, a.ProfileVersion, a.ProfileRevision); !ok {
					confirmed := true
					diag := "approved service profile revision unavailable locally"
					toReport = append(toReport, &pb.ReportServiceStatusRequest{
						ServiceId:        a.ServiceId,
						InstanceId:       a.InstanceId,
						Generation:       a.Generation,
						State:            pb.ServiceState_SERVICE_STATE_STOPPED,
						ConfirmedStopped: &confirmed,
						Diagnostic:       &diag,
					})
					continue
				}
				rec = s.newRecord(a)
				s.records[a.InstanceId] = rec
			}
		}

		// Stop any local record no longer present in Controller desired RUNNING set.
		for instID, rec := range s.records {
			if _, ok := desiredByInst[instID]; !ok {
				if rec.ContainerID != "" {
					if err := s.Runtime.StopAndRemove(ctx, rec.ContainerID); err != nil {
						continue
					}
				}
				delete(s.records, instID)
			}
		}
	}

	now := s.now()
	nowMS := now.UnixMilli()

	// Supervise every active local service record.
	for instID, rec := range s.records {
		if rec.State == "CRASH_LOOP_BACKOFF" {
			// Circuit breaker tripped: halt automatic restarts until owner intervenes.
			if rec.LastReportedState != "CRASH_LOOP_BACKOFF" {
				toReport = append(toReport, s.buildReport(rec, false))
			}
			continue
		}
		prof, ok := s.findProfile(rec.ProfileID, rec.ProfileVersion, rec.ProfileRevision)
		if !ok {
			if rec.ContainerID != "" {
				_ = s.Runtime.StopAndRemove(ctx, rec.ContainerID)
				rec.ContainerID = ""
			}
			rec.State = "STOPPED"
			rec.LastDiagnostic = "service profile no longer available locally"
			toReport = append(toReport, s.buildReport(rec, true))
			delete(s.records, instID)
			continue
		}

		// Launch container if none running and backoff window elapsed.
		if rec.ContainerID == "" {
			if rec.BackoffUntilMS > nowMS {
				continue
			}
			if s.isStopped() {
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
				rec.LastDiagnostic = s.sanitizeDiag("start failed: " + err.Error())
				s.handleContainerExitLocked(rec, prof, 1, false, now)
				if rec.State == "STOPPED" {
					toReport = append(toReport, s.buildReport(rec, true))
					delete(s.records, instID)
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
		if ierr != nil {
			continue
		}
		if !exists || !st.Running {
			exitCode := 1
			oom := false
			if exists {
				exitCode = st.ExitCode
				oom = st.OOMKilled
				_ = s.Runtime.StopAndRemove(ctx, rec.ContainerID)
			}
			rec.ContainerID = ""
			rec.LastDiagnostic = s.sanitizeDiag(fmt.Sprintf("container exited (code=%d oom=%t)", exitCode, oom))
			s.handleContainerExitLocked(rec, prof, exitCode, oom, now)
			if rec.State == "STOPPED" {
				toReport = append(toReport, s.buildReport(rec, true))
				delete(s.records, instID)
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
				rec.LastDiagnostic = s.sanitizeDiag("health probe error: " + probeErr.Error())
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

	// Send status reports (queueing any transient failures for reconnect).
	for _, req := range toReport {
		if s.Client == nil {
			_ = s.enqueueReportLocked(req)
			continue
		}
		callCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
		resp, err := s.Client.ReportServiceStatus(callCtx, req)
		cancel()
		if err != nil {
			if s.authDenied(err) {
				if s.OnDenied != nil {
					s.OnDenied()
				}
				return true
			}
			_ = s.enqueueReportLocked(req)
			continue
		}
		if rec, ok := s.records[req.InstanceId]; ok {
			rec.LastReportedState = scheduler.ServiceState(req.State)
			rec.LastReportedRestart = req.RestartCount
		}
		if resp.GetDesiredState() == pb.ServiceDesiredState_SERVICE_DESIRED_STATE_STOPPED {
			if rec, ok := s.records[req.InstanceId]; ok {
				if rec.ContainerID != "" {
					_ = s.Runtime.StopAndRemove(ctx, rec.ContainerID)
				}
				delete(s.records, req.InstanceId)
				confirmed := true
				diag := "service stopped on controller command"
				stopReq := &pb.ReportServiceStatusRequest{
					ServiceId:        req.ServiceId,
					InstanceId:       req.InstanceId,
					Generation:       req.Generation,
					State:            pb.ServiceState_SERVICE_STATE_STOPPED,
					RestartCount:     req.RestartCount,
					ConfirmedStopped: &confirmed,
					Diagnostic:       &diag,
				}
				callCtx2, cancel2 := context.WithTimeout(ctx, rpcTimeout)
				if _, err2 := s.Client.ReportServiceStatus(callCtx2, stopReq); err2 != nil {
					_ = s.enqueueReportLocked(stopReq)
				}
				cancel2()
			}
		}
	}
	_ = s.saveJournalLocked()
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
