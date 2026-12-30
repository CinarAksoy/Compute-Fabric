package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/identity"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	MaxServiceEventsLimit     = 100
	DefaultServiceEventsLimit = 20
	RetainedEventsPerService  = 100
	minServiceMemoryMiB       = 32
	// maxServiceBackoffUnixMS is 9999-12-31T23:59:59.999Z, inside the timestamptz range.
	maxServiceBackoffUnixMS = 253402300799999
	lostResolvedDiagnostic  = "owner resolved LOST on revoked/offline device; container stop unconfirmed"
)

var (
	windowsPathPattern = regexp.MustCompile(`(?:[A-Za-z]:[\\/]|\\\\)[^\s"'<>|]*`)
	posixPathPattern   = regexp.MustCompile(`(?:/[A-Za-z0-9._~+-]+){2,}/?`)
)

// redactHostPaths removes absolute host paths from Worker-reported
// diagnostics, including those sent by Workers older than the bounded
// diagnostic codes.
func redactHostPaths(diag string) string {
	diag = windowsPathPattern.ReplaceAllString(diag, "<path>")
	return posixPathPattern.ReplaceAllString(diag, "<path>")
}

func serviceAccessHint(port uint32) string {
	return fmt.Sprintf("loopback 127.0.0.1:%d on the Worker host only; remote access requires an owner-authorized SSH port-forward or local proxy", port)
}

// redactServiceView keeps operator diagnostics with non-delegated owners.
// Delegated agents see state, counters, and endpoint metadata only.
func redactServiceView(caller identity.Caller, v *ServiceView) {
	if caller.IsDelegated() && v.Instance != nil {
		v.Instance.LastDiagnostic = ""
	}
}

// serviceOnlyWorker reports whether a Worker structurally cannot run jobs, so
// its job availability is always BLOCKED (the Linux service-only Worker). The
// conditions mirror policy.Availability.
func serviceOnlyWorker(c *pb.Capabilities) bool {
	return c.LogicalCpuCores < 1 || c.MemoryMib < 64 || len(c.SupportedCommands) == 0
}

// activeJobReservation returns the CPU and memory requested by the job holding
// the Worker's single slot, so service placement cannot overcommit the host.
func activeJobReservation(ctx context.Context, tx pgx.Tx, deviceID int64) (uint32, uint32, error) {
	var spec []byte
	err := tx.QueryRow(ctx, `SELECT j.spec FROM attempts a JOIN jobs j ON j.id = a.job
		WHERE a.device=$1 AND a.state IN ('OFFERED','RUNNING','CHECKPOINTING') LIMIT 1`, deviceID).Scan(&spec)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, 0, nil
	}
	if err != nil {
		return 0, 0, err
	}
	parsed, err := scheduler.ParseSpec(spec)
	if err != nil {
		return 0, 0, err
	}
	return parsed.Requirements.CPU, parsed.Requirements.Memory, nil
}

type DeployServiceInput struct {
	Alias           string `json:"alias"`
	ProfileID       string `json:"profile_id"`
	ProfileVersion  uint32 `json:"profile_version,omitempty"`
	ProfileRevision string `json:"profile_revision,omitempty"`
	DeviceID        string `json:"device_id,omitempty"`
	CPUCores        uint32 `json:"cpu_cores,omitempty"`
	MemoryMiB       uint32 `json:"memory_mib,omitempty"`
	RestartPolicy   string `json:"restart_policy,omitempty"`
	RequestID       string `json:"-"`
	TraceID         string `json:"-"`
}

type ServiceInstanceView struct {
	InstanceID          string     `json:"instance_id"`
	ServiceID           string     `json:"service_id"`
	DeviceID            string     `json:"device_id"`
	Generation          uint64     `json:"generation"`
	State               string     `json:"state"`
	HostPort            uint32     `json:"host_port"`
	ReservedCPUCores    uint32     `json:"reserved_cpu_cores"`
	ReservedMemoryMiB   uint32     `json:"reserved_memory_mib"`
	ImageDigest         string     `json:"image_digest"`
	RestartCount        uint32     `json:"restart_count"`
	ConsecutiveFailures uint32     `json:"consecutive_failures"`
	LastHealthAt        *time.Time `json:"last_health_at,omitempty"`
	LastProbeStatus     *int       `json:"last_probe_status,omitempty"`
	LastProbeMS         *int       `json:"last_probe_ms,omitempty"`
	LastDiagnostic      string     `json:"last_diagnostic,omitempty"`
	LastReportedAt      *time.Time `json:"last_reported_at,omitempty"`
	BackoffUntil        *time.Time `json:"backoff_until,omitempty"`
	CreatedAt           time.Time  `json:"created_at"`
	UpdatedAt           time.Time  `json:"updated_at"`
	StoppedAt           *time.Time `json:"stopped_at,omitempty"`
}

type ServiceEndpointView struct {
	Host         string `json:"host"`
	Port         uint32 `json:"port"`
	HealthPath   string `json:"health_path"`
	AuthRequired bool   `json:"auth_required"`
	AccessHint   string `json:"access_hint"`
}

type ServiceView struct {
	ServiceID          string               `json:"service_id"`
	Owner              string               `json:"owner"`
	Subject            string               `json:"subject"`
	Alias              string               `json:"alias"`
	ProfileID          string               `json:"profile_id"`
	ProfileVersion     uint32               `json:"profile_version"`
	ProfileRevision    string               `json:"profile_revision"`
	TargetDeviceID     string               `json:"target_device_id,omitempty"`
	TargetAvailability string               `json:"target_availability,omitempty"`
	DesiredState       string               `json:"desired_state"`
	State              string               `json:"state"`
	CPUCores           uint32               `json:"cpu_cores"`
	MemoryMiB          uint32               `json:"memory_mib"`
	RestartPolicy      string               `json:"restart_policy"`
	Endpoint           ServiceEndpointView  `json:"endpoint"`
	Instance           *ServiceInstanceView `json:"instance,omitempty"`
	TraceID            string               `json:"trace_id,omitempty"`
	CreatedAt          time.Time            `json:"created_at"`
	UpdatedAt          time.Time            `json:"updated_at"`
	Replayed           *bool                `json:"replayed,omitempty"`
}

type ServiceHealthEventView struct {
	ID           int64     `json:"id"`
	ServiceID    string    `json:"service_id"`
	InstanceID   string    `json:"instance_id,omitempty"`
	DeviceID     string    `json:"device_id,omitempty"`
	EventType    string    `json:"event_type"`
	PrevState    string    `json:"prev_state,omitempty"`
	NewState     string    `json:"new_state"`
	RestartCount uint32    `json:"restart_count"`
	ProbeStatus  *int      `json:"probe_status,omitempty"`
	ProbeMS      *int      `json:"probe_ms,omitempty"`
	Diagnostic   string    `json:"diagnostic,omitempty"`
	TraceID      string    `json:"trace_id,omitempty"`
	OccurredAt   time.Time `json:"occurred_at"`
}

type ServiceActionResponse struct {
	ServiceID    string `json:"service_id"`
	Alias        string `json:"alias"`
	DesiredState string `json:"desired_state"`
	State        string `json:"state"`
	InstanceID   string `json:"instance_id,omitempty"`
	Replayed     bool   `json:"replayed"`
}

type serviceRow struct {
	ID              int64
	Owner           string
	Subject         string
	IdempotencyKey  string
	Alias           string
	ProfileID       string
	ProfileVersion  uint32
	ProfileRevision string
	TargetDeviceID  *int64
	DesiredState    string
	CPUCores        uint32
	MemoryMiB       uint32
	RestartPolicy   string
	EndpointPort    uint32
	HealthPath      string
	AuthRequired    bool
	RequestBody     []byte
	RequestFP       []byte
	TraceID         *string
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

type serviceInstanceRow struct {
	ID                  int64
	ServiceID           int64
	DeviceID            int64
	Generation          uint64
	State               string
	HostPort            uint32
	ReservedCPUCores    uint32
	ReservedMemoryMiB   uint32
	ImageDigest         string
	RestartCount        uint32
	ConsecutiveFailures uint32
	LastHealthAt        *time.Time
	LastProbeStatus     *int
	LastProbeMS         *int
	LastDiagnostic      *string
	LastReportedAt      *time.Time
	BackoffUntil        *time.Time
	CreatedAt           time.Time
	UpdatedAt           time.Time
	StoppedAt           *time.Time
}

const serviceFields = "id,owner,subject,idempotency_key,alias,profile_id,profile_version,profile_revision,target_device_id,desired_state,cpu_cores,memory_mib,restart_policy,endpoint_port,health_path,auth_required,request_body,request_fp,trace_id,created_at,updated_at"
const serviceInstanceFields = "id,service_id,device_id,generation,state,host_port,reserved_cpu_cores,reserved_memory_mib,image_digest,restart_count,consecutive_failures,last_health_at,last_probe_status,last_probe_ms,last_diagnostic,last_reported_at,backoff_until,created_at,updated_at,stopped_at"

func scanService(row pgx.Row) (serviceRow, error) {
	var r serviceRow
	var pver, cpu, mem, port int32
	err := row.Scan(
		&r.ID, &r.Owner, &r.Subject, &r.IdempotencyKey, &r.Alias,
		&r.ProfileID, &pver, &r.ProfileRevision, &r.TargetDeviceID,
		&r.DesiredState, &cpu, &mem, &r.RestartPolicy, &port,
		&r.HealthPath, &r.AuthRequired, &r.RequestBody, &r.RequestFP,
		&r.TraceID, &r.CreatedAt, &r.UpdatedAt,
	)
	r.ProfileVersion = uint32(pver)
	r.CPUCores = uint32(cpu)
	r.MemoryMiB = uint32(mem)
	r.EndpointPort = uint32(port)
	r.CreatedAt = r.CreatedAt.UTC()
	r.UpdatedAt = r.UpdatedAt.UTC()
	return r, err
}

func scanServiceInstance(row pgx.Row) (serviceInstanceRow, error) {
	var r serviceInstanceRow
	var gen int64
	var port, cpu, mem, restarts, fails int32
	err := row.Scan(
		&r.ID, &r.ServiceID, &r.DeviceID, &gen, &r.State, &port,
		&cpu, &mem, &r.ImageDigest, &restarts, &fails,
		&r.LastHealthAt, &r.LastProbeStatus, &r.LastProbeMS, &r.LastDiagnostic,
		&r.LastReportedAt, &r.BackoffUntil, &r.CreatedAt, &r.UpdatedAt, &r.StoppedAt,
	)
	r.Generation = uint64(gen)
	r.HostPort = uint32(port)
	r.ReservedCPUCores = uint32(cpu)
	r.ReservedMemoryMiB = uint32(mem)
	r.RestartCount = uint32(restarts)
	r.ConsecutiveFailures = uint32(fails)
	r.CreatedAt = r.CreatedAt.UTC()
	r.UpdatedAt = r.UpdatedAt.UTC()
	if r.LastHealthAt != nil {
		t := r.LastHealthAt.UTC()
		r.LastHealthAt = &t
	}
	if r.LastReportedAt != nil {
		t := r.LastReportedAt.UTC()
		r.LastReportedAt = &t
	}
	if r.BackoffUntil != nil {
		t := r.BackoffUntil.UTC()
		r.BackoffUntil = &t
	}
	if r.StoppedAt != nil {
		t := r.StoppedAt.UTC()
		r.StoppedAt = &t
	}
	return r, err
}

func (r serviceInstanceRow) view() ServiceInstanceView {
	v := ServiceInstanceView{
		InstanceID:          ID("SI", r.ID),
		ServiceID:           ID("SV", r.ServiceID),
		DeviceID:            ID("W", r.DeviceID),
		Generation:          r.Generation,
		State:               r.State,
		HostPort:            r.HostPort,
		ReservedCPUCores:    r.ReservedCPUCores,
		ReservedMemoryMiB:   r.ReservedMemoryMiB,
		ImageDigest:         r.ImageDigest,
		RestartCount:        r.RestartCount,
		ConsecutiveFailures: r.ConsecutiveFailures,
		LastHealthAt:        r.LastHealthAt,
		LastProbeStatus:     r.LastProbeStatus,
		LastProbeMS:         r.LastProbeMS,
		LastReportedAt:      r.LastReportedAt,
		BackoffUntil:        r.BackoffUntil,
		CreatedAt:           r.CreatedAt,
		UpdatedAt:           r.UpdatedAt,
		StoppedAt:           r.StoppedAt,
	}
	if r.LastDiagnostic != nil {
		v.LastDiagnostic = *r.LastDiagnostic
	}
	return v
}

func activeServiceReservations(ctx context.Context, tx pgx.Tx, deviceID int64) (uint32, uint32, error) {
	var cpu, mem int64
	err := tx.QueryRow(ctx, `SELECT COALESCE(SUM(reserved_cpu_cores),0), COALESCE(SUM(reserved_memory_mib),0)
		FROM service_instances
		WHERE device_id=$1 AND state IN ('PENDING','STARTING','HEALTHY','UNHEALTHY','CRASH_LOOP_BACKOFF','STOPPING','LOST')`,
		deviceID,
	).Scan(&cpu, &mem)
	if err != nil {
		return 0, 0, err
	}
	return uint32(max(cpu, 0)), uint32(max(mem, 0)), nil
}

func recordServiceEvent(ctx context.Context, tx pgx.Tx, now time.Time, svcID int64, instID *int64, devID *int64, eventType, prevState, newState string, restartCount uint32, probeStatus, probeMS *int, diag, traceID string) error {
	var prevPtr, diagPtr, tracePtr *string
	if prevState != "" {
		prevPtr = &prevState
	}
	if diag != "" {
		if len(diag) > 256 {
			diag = diag[:256]
		}
		diagPtr = &diag
	}
	if traceID != "" && scheduler.ValidTraceID(traceID) {
		tracePtr = &traceID
	}
	_, err := tx.Exec(ctx, `INSERT INTO service_health_events(
		service_id, instance_id, device_id, event_type, prev_state, new_state,
		restart_count, probe_status, probe_ms, diagnostic, trace_id, occurred_at
	) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`,
		svcID, instID, devID, eventType, prevPtr, newState,
		int32(restartCount), probeStatus, probeMS, diagPtr, tracePtr, now,
	)
	return err
}

func buildServiceView(ctx context.Context, tx pgx.Tx, now time.Time, s serviceRow) (ServiceView, error) {
	v := ServiceView{
		ServiceID:       ID("SV", s.ID),
		Owner:           s.Owner,
		Subject:         s.Subject,
		Alias:           s.Alias,
		ProfileID:       s.ProfileID,
		ProfileVersion:  s.ProfileVersion,
		ProfileRevision: s.ProfileRevision,
		DesiredState:    s.DesiredState,
		State:           "STOPPED",
		CPUCores:        s.CPUCores,
		MemoryMiB:       s.MemoryMiB,
		RestartPolicy:   s.RestartPolicy,
		Endpoint: ServiceEndpointView{
			Host:         "127.0.0.1",
			Port:         s.EndpointPort,
			HealthPath:   s.HealthPath,
			AuthRequired: s.AuthRequired,
			AccessHint:   serviceAccessHint(s.EndpointPort),
		},
		CreatedAt: s.CreatedAt,
		UpdatedAt: s.UpdatedAt,
	}
	if s.TraceID != nil {
		v.TraceID = *s.TraceID
	}
	if s.TargetDeviceID != nil {
		v.TargetDeviceID = ID("W", *s.TargetDeviceID)
	}
	inst, err := scanServiceInstance(tx.QueryRow(ctx,
		"SELECT "+serviceInstanceFields+" FROM service_instances WHERE service_id=$1 ORDER BY generation DESC, id DESC LIMIT 1",
		s.ID,
	))
	if err == nil {
		iv := inst.view()
		v.Instance = &iv
		v.State = inst.State
		v.TargetDeviceID = ID("W", inst.DeviceID)
		v.Endpoint.Port = inst.HostPort
		v.Endpoint.AccessHint = serviceAccessHint(inst.HostPort)
		if dev, derr := scanDevice(tx.QueryRow(ctx, "SELECT "+deviceFields+" FROM devices WHERE id=$1", inst.DeviceID)); derr == nil {
			if dev.fresh(now) {
				v.TargetAvailability = dev.Availability
			} else {
				v.TargetAvailability = "OFFLINE"
			}
		}
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return v, err
	} else if s.TargetDeviceID != nil {
		if dev, derr := scanDevice(tx.QueryRow(ctx, "SELECT "+deviceFields+" FROM devices WHERE id=$1", *s.TargetDeviceID)); derr == nil {
			if dev.fresh(now) {
				v.TargetAvailability = dev.Availability
			} else {
				v.TargetAvailability = "OFFLINE"
			}
		}
	}
	return v, nil
}

type servicePlacement struct {
	device       device
	profile      *pb.ServiceProfileCapability
	cpuCores     uint32
	memoryMiB    uint32
	hostPort     uint32
	restartPol   string
	authRequired bool
	healthPath   string
}

func selectServicePlacement(ctx context.Context, tx pgx.Tx, now time.Time, owner string, profileID string, profileVersion uint32, profileRevision string, targetDeviceID *int64, reqCPU, reqMem uint32, reqRestart string) (servicePlacement, error) {
	rows, err := tx.Query(ctx, "SELECT "+deviceFields+" FROM devices WHERE owner=$1 ORDER BY id", owner)
	if err != nil {
		return servicePlacement{}, err
	}
	devices, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (device, error) { return scanDevice(row) })
	if err != nil {
		return servicePlacement{}, err
	}
	var lastReason error
	for _, d := range devices {
		if targetDeviceID != nil && d.ID != *targetDeviceID {
			continue
		}
		if !d.fresh(now) {
			if targetDeviceID != nil {
				return servicePlacement{}, status.Error(codes.FailedPrecondition, "Target Worker is offline, expired, or revoked")
			}
			continue
		}
		var caps pb.Capabilities
		if proto.Unmarshal(d.Capabilities, &caps) != nil {
			continue
		}
		sc := caps.GetService()
		if sc == nil || sc.Version != scheduler.ServiceVersion || sc.Policy == pb.ServicePolicyMode_SERVICE_POLICY_MODE_DISABLED {
			if targetDeviceID != nil {
				return servicePlacement{}, status.Error(codes.FailedPrecondition, "Target Worker does not allow private services (idle-only or disabled)")
			}
			continue
		}
		// A job-capable Worker reports BLOCKED for owner activity, owner stop,
		// denial, or unsafe cleanup. A service-only Worker always reports BLOCKED
		// for jobs, so it withdraws capabilities.service when stopped instead.
		if d.Availability == "BLOCKED" && !serviceOnlyWorker(&caps) {
			if targetDeviceID != nil {
				return servicePlacement{}, status.Error(codes.FailedPrecondition, "Target Worker is blocked by owner policy or emergency stop")
			}
			lastReason = status.Error(codes.FailedPrecondition, "Eligible Workers are blocked by owner policy or emergency stop")
			continue
		}
		var matched *pb.ServiceProfileCapability
		for _, prof := range sc.Profiles {
			if prof == nil || prof.ProfileId != profileID {
				continue
			}
			if profileVersion > 0 && prof.Version != profileVersion {
				continue
			}
			if profileRevision != "" && prof.Revision != profileRevision {
				continue
			}
			matched = prof
			break
		}
		if matched == nil {
			if targetDeviceID != nil {
				return servicePlacement{}, status.Error(codes.FailedPrecondition, "Target Worker does not advertise the requested service profile")
			}
			continue
		}
		restartPol := reqRestart
		if restartPol == "" {
			restartPol = scheduler.ServiceRestartPolicy(matched.DefaultRestartPolicy)
		}
		// Strict policy separation: only ALWAYS_ON Workers may accept always-on services.
		if restartPol == "always" && sc.Policy != pb.ServicePolicyMode_SERVICE_POLICY_MODE_ALWAYS_ON {
			if targetDeviceID != nil {
				return servicePlacement{}, status.Error(codes.FailedPrecondition, "Non-always-on Worker refuses always-on service")
			}
			lastReason = status.Error(codes.FailedPrecondition, "No always-on Worker available for restart_policy=always")
			continue
		}
		cpu := reqCPU
		if cpu == 0 {
			cpu = matched.DefaultCpuCores
		}
		mem := reqMem
		if mem == 0 {
			mem = matched.DefaultMemoryMib
		}
		if cpu < 1 || mem < minServiceMemoryMiB {
			// The Worker advertised defaults outside the reservation bounds.
			if targetDeviceID != nil {
				return servicePlacement{}, status.Error(codes.FailedPrecondition, "Target Worker advertises an invalid service profile default")
			}
			continue
		}
		if cpu > matched.MaxCpuCores || mem > matched.MaxMemoryMib {
			if targetDeviceID != nil {
				return servicePlacement{}, status.Error(codes.InvalidArgument, "Requested CPU or memory exceeds service profile maximum")
			}
			continue
		}
		usedCPU, usedMem, err := activeServiceReservations(ctx, tx, d.ID)
		if err != nil {
			return servicePlacement{}, err
		}
		jobCPU, jobMem, err := activeJobReservation(ctx, tx, d.ID)
		if err != nil {
			return servicePlacement{}, err
		}
		// Services are bounded by the Worker's service reserve, and services
		// plus the job holding the slot are bounded by the host capacity. A
		// service-only Worker advertises zero job capacity, so only its
		// service reserve applies.
		overService := usedCPU+cpu > sc.MaxServiceCpu || usedMem+mem > sc.MaxServiceMemoryMib
		overHost := (caps.LogicalCpuCores > 0 && usedCPU+jobCPU+cpu > caps.LogicalCpuCores) ||
			(caps.MemoryMib > 0 && usedMem+jobMem+mem > caps.MemoryMib)
		if overService || overHost {
			if targetDeviceID != nil {
				return servicePlacement{}, status.Error(codes.FailedPrecondition, "Insufficient service capacity on target Worker")
			}
			lastReason = status.Error(codes.FailedPrecondition, "Insufficient service capacity on eligible Workers")
			continue
		}
		// Pick the lowest free loopback port in the Worker's approved range.
		portRows, err := tx.Query(ctx, `SELECT host_port FROM service_instances
			WHERE device_id=$1 AND state IN ('PENDING','STARTING','HEALTHY','UNHEALTHY','CRASH_LOOP_BACKOFF','STOPPING','LOST')`, d.ID)
		if err != nil {
			return servicePlacement{}, err
		}
		usedPorts := map[uint32]bool{}
		for portRows.Next() {
			var p int32
			if err := portRows.Scan(&p); err != nil {
				portRows.Close()
				return servicePlacement{}, err
			}
			usedPorts[uint32(p)] = true
		}
		portRows.Close()
		var chosenPort uint32
		for p := sc.PortRangeStart; p <= sc.PortRangeEnd; p++ {
			if !usedPorts[p] {
				chosenPort = p
				break
			}
		}
		if chosenPort == 0 {
			if targetDeviceID != nil {
				return servicePlacement{}, status.Error(codes.FailedPrecondition, "No free loopback port available on target Worker")
			}
			lastReason = status.Error(codes.FailedPrecondition, "No free loopback port available on eligible Workers")
			continue
		}
		return servicePlacement{
			device:       d,
			profile:      matched,
			cpuCores:     cpu,
			memoryMiB:    mem,
			hostPort:     chosenPort,
			restartPol:   restartPol,
			authRequired: matched.AuthRequired,
			healthPath:   matched.HealthPath,
		}, nil
	}
	if targetDeviceID != nil {
		return servicePlacement{}, missing()
	}
	if lastReason != nil {
		return servicePlacement{}, lastReason
	}
	return servicePlacement{}, status.Error(codes.FailedPrecondition, "No eligible service-capable Worker online")
}

func (s *Store) DeployService(ctx context.Context, caller identity.Caller, key string, in DeployServiceInput) (out ServiceView, err error) {
	if !caller.CanManageServices() {
		return out, scheduler.Denied()
	}
	if !scheduler.ValidBoundedASCII(key, 128) || !scheduler.ValidProjectAlias(in.Alias) || !scheduler.ValidProjectAlias(in.ProfileID) {
		return out, scheduler.Invalid()
	}
	if in.ProfileRevision != "" && !scheduler.ValidSHA256(in.ProfileRevision) {
		return out, scheduler.Invalid()
	}
	if in.RestartPolicy != "" && !scheduler.ValidServiceRestartPolicy(in.RestartPolicy) {
		return out, scheduler.Invalid()
	}
	var targetDevID *int64
	if in.DeviceID != "" {
		id, perr := scheduler.ParseID(in.DeviceID, 'W')
		if perr != nil {
			return out, scheduler.Invalid()
		}
		targetDevID = &id
	}
	// Zero selects the profile default; explicit values must satisfy the
	// database bounds so a bad request is 400, never a CHECK failure (503).
	if in.CPUCores > 64 || in.MemoryMiB > scheduler.MaxMemoryMiB || (in.MemoryMiB != 0 && in.MemoryMiB < minServiceMemoryMiB) {
		return out, scheduler.Invalid()
	}
	canonicalReq, err := json.Marshal(struct {
		Alias           string `json:"alias"`
		ProfileID       string `json:"profile_id"`
		ProfileVersion  uint32 `json:"profile_version,omitempty"`
		ProfileRevision string `json:"profile_revision,omitempty"`
		DeviceID        string `json:"device_id,omitempty"`
		CPUCores        uint32 `json:"cpu_cores,omitempty"`
		MemoryMiB       uint32 `json:"memory_mib,omitempty"`
		RestartPolicy   string `json:"restart_policy,omitempty"`
	}{
		Alias: in.Alias, ProfileID: in.ProfileID, ProfileVersion: in.ProfileVersion,
		ProfileRevision: in.ProfileRevision, DeviceID: in.DeviceID,
		CPUCores: in.CPUCores, MemoryMiB: in.MemoryMiB, RestartPolicy: in.RestartPolicy,
	})
	if err != nil {
		return out, err
	}
	fp := Digest(string(canonicalReq))

	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		existing, rerr := scanService(tx.QueryRow(ctx,
			"SELECT "+serviceFields+" FROM services WHERE owner=$1 AND subject=$2 AND idempotency_key=$3",
			caller.Owner, caller.Subject, key,
		))
		if rerr == nil {
			if !bytes.Equal(existing.RequestBody, canonicalReq) || !bytes.Equal(existing.RequestFP, fp) {
				return scheduler.Conflict()
			}
			v, verr := buildServiceView(ctx, tx, now, existing)
			if verr != nil {
				return verr
			}
			replayed := true
			v.Replayed = &replayed
			out = v
			return nil
		}
		if !errors.Is(rerr, pgx.ErrNoRows) {
			return rerr
		}
		var dupID int64
		if err := tx.QueryRow(ctx, "SELECT id FROM services WHERE owner=$1 AND alias=$2", caller.Owner, in.Alias).Scan(&dupID); err == nil {
			return status.Error(codes.FailedPrecondition, "Service alias already registered")
		} else if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}

		pver := in.ProfileVersion
		if pver == 0 {
			pver = 1
		}
		place, perr := selectServicePlacement(ctx, tx, now, caller.Owner, in.ProfileID, pver, in.ProfileRevision, targetDevID, in.CPUCores, in.MemoryMiB, in.RestartPolicy)
		if perr != nil {
			return perr
		}
		var tracePtr *string
		if in.TraceID != "" && scheduler.ValidTraceID(in.TraceID) {
			t := in.TraceID
			tracePtr = &t
		}
		var svc serviceRow
		err = tx.QueryRow(ctx, `INSERT INTO services(
			owner, subject, idempotency_key, alias, profile_id, profile_version, profile_revision,
			target_device_id, desired_state, cpu_cores, memory_mib, restart_policy,
			endpoint_port, health_path, auth_required, request_body, request_fp,
			trace_id, created_at, updated_at
		) VALUES($1,$2,$3,$4,$5,$6,$7,$8,'RUNNING',$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$18)
		RETURNING `+serviceFields,
			caller.Owner, caller.Subject, key, in.Alias, place.profile.ProfileId, int32(place.profile.Version), place.profile.Revision,
			targetDevID, int32(place.cpuCores), int32(place.memoryMiB), place.restartPol,
			int32(place.hostPort), place.healthPath, place.authRequired, canonicalReq, fp,
			tracePtr, now,
		).Scan(
			&svc.ID, &svc.Owner, &svc.Subject, &svc.IdempotencyKey, &svc.Alias,
			&svc.ProfileID, &pver, &svc.ProfileRevision, &svc.TargetDeviceID,
			&svc.DesiredState, &svc.CPUCores, &svc.MemoryMiB, &svc.RestartPolicy, &svc.EndpointPort,
			&svc.HealthPath, &svc.AuthRequired, &svc.RequestBody, &svc.RequestFP,
			&svc.TraceID, &svc.CreatedAt, &svc.UpdatedAt,
		)
		if err != nil {
			return err
		}
		svc.ProfileVersion = pver
		var instID int64
		err = tx.QueryRow(ctx, `INSERT INTO service_instances(
			service_id, device_id, generation, state, host_port,
			reserved_cpu_cores, reserved_memory_mib, image_digest,
			created_at, updated_at
		) VALUES($1,$2,1,'PENDING',$3,$4,$5,$6,$7,$7) RETURNING id`,
			svc.ID, place.device.ID, int32(place.hostPort),
			int32(place.cpuCores), int32(place.memoryMiB), place.profile.ImageDigest,
			now,
		).Scan(&instID)
		if err != nil {
			return err
		}
		if err := recordServiceEvent(ctx, tx, now, svc.ID, &instID, &place.device.ID, "REGISTERED", "", "PENDING", 0, nil, nil, "service registered and placed on "+ID("W", place.device.ID), in.TraceID); err != nil {
			return err
		}
		recordAuditEvent(ctx, tx, now, AuditInput{
			ActorType: "caller", Owner: caller.Owner, Subject: caller.Subject,
			Action: "service.deploy", ResourceID: ID("SV", svc.ID), Outcome: "PENDING",
			Detail:      fmt.Sprintf("alias=%s profile=%s device=%s port=%d", svc.Alias, svc.ProfileID, ID("W", place.device.ID), place.hostPort),
			OperationID: key, RequestID: in.RequestID, TraceID: in.TraceID,
		})
		v, verr := buildServiceView(ctx, tx, now, svc)
		if verr != nil {
			return verr
		}
		replayed := false
		v.Replayed = &replayed
		out = v
		return nil
	})
	return
}

func (s *Store) ListServices(ctx context.Context, caller identity.Caller, stateFilter string) (out []ServiceView, err error) {
	if !caller.CanReadServices() {
		return nil, scheduler.Denied()
	}
	if stateFilter != "" && !scheduler.ValidServiceState(stateFilter) {
		return nil, scheduler.Invalid()
	}
	out = []ServiceView{}
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		rows, err := tx.Query(ctx, "SELECT "+serviceFields+" FROM services WHERE owner=$1 ORDER BY id", caller.Owner)
		if err != nil {
			return err
		}
		svcs, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (serviceRow, error) { return scanService(row) })
		if err != nil {
			return err
		}
		for _, svc := range svcs {
			if !caller.AllowsService(svc.Alias) {
				continue
			}
			v, verr := buildServiceView(ctx, tx, now, svc)
			if verr != nil {
				return verr
			}
			if stateFilter != "" && v.State != stateFilter {
				continue
			}
			redactServiceView(caller, &v)
			out = append(out, v)
		}
		return nil
	})
	return
}

func (s *Store) GetService(ctx context.Context, caller identity.Caller, serviceID int64) (out ServiceView, err error) {
	if !caller.CanReadServices() {
		return out, scheduler.Denied()
	}
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		svc, rerr := scanService(tx.QueryRow(ctx, "SELECT "+serviceFields+" FROM services WHERE id=$1 AND owner=$2", serviceID, caller.Owner))
		if rerr != nil {
			return rowError(rerr)
		}
		if !caller.AllowsService(svc.Alias) {
			return missing()
		}
		out, err = buildServiceView(ctx, tx, now, svc)
		redactServiceView(caller, &out)
		return err
	})
	return
}

func (s *Store) ListServiceEvents(ctx context.Context, caller identity.Caller, serviceID int64, limit int) (out []ServiceHealthEventView, err error) {
	if !caller.CanReadServices() {
		return nil, scheduler.Denied()
	}
	if limit <= 0 {
		limit = DefaultServiceEventsLimit
	}
	if limit > MaxServiceEventsLimit {
		return nil, scheduler.Invalid()
	}
	out = []ServiceHealthEventView{}
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		svc, rerr := scanService(tx.QueryRow(ctx, "SELECT "+serviceFields+" FROM services WHERE id=$1 AND owner=$2", serviceID, caller.Owner))
		if rerr != nil {
			return rowError(rerr)
		}
		if !caller.AllowsService(svc.Alias) {
			return missing()
		}
		rows, err := tx.Query(ctx, `SELECT id, service_id, instance_id, device_id, event_type, prev_state, new_state,
			restart_count, probe_status, probe_ms, diagnostic, trace_id, occurred_at
			FROM service_health_events WHERE service_id=$1 ORDER BY occurred_at DESC, id DESC LIMIT $2`, serviceID, limit)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var ev ServiceHealthEventView
			var sid int64
			var iid, did *int64
			var prev, diag, trace *string
			var restarts int32
			if err := rows.Scan(&ev.ID, &sid, &iid, &did, &ev.EventType, &prev, &ev.NewState,
				&restarts, &ev.ProbeStatus, &ev.ProbeMS, &diag, &trace, &ev.OccurredAt); err != nil {
				return err
			}
			ev.ServiceID = ID("SV", sid)
			ev.RestartCount = uint32(restarts)
			ev.OccurredAt = ev.OccurredAt.UTC()
			if iid != nil {
				ev.InstanceID = ID("SI", *iid)
			}
			if did != nil {
				ev.DeviceID = ID("W", *did)
			}
			if prev != nil {
				ev.PrevState = *prev
			}
			if diag != nil && !caller.IsDelegated() {
				ev.Diagnostic = *diag
			}
			if trace != nil {
				ev.TraceID = *trace
			}
			out = append(out, ev)
		}
		return rows.Err()
	})
	return
}

func (s *Store) StopService(ctx context.Context, caller identity.Caller, serviceID int64, key, reqID, traceID string) (out ServiceActionResponse, err error) {
	if !caller.CanManageServices() {
		return out, scheduler.Denied()
	}
	if !scheduler.ValidBoundedASCII(key, 128) {
		return out, scheduler.Invalid()
	}
	canonicalReq := []byte(`{"operation":"STOP"}`)
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		svc, rerr := scanService(tx.QueryRow(ctx, "SELECT "+serviceFields+" FROM services WHERE id=$1 AND owner=$2", serviceID, caller.Owner))
		if rerr != nil {
			return rowError(rerr)
		}
		var prevReq, prevResp []byte
		err := tx.QueryRow(ctx, "SELECT request_body, response_body FROM service_controls WHERE owner=$1 AND subject=$2 AND service_id=$3 AND operation='STOP' AND idempotency_key=$4",
			caller.Owner, caller.Subject, serviceID, key).Scan(&prevReq, &prevResp)
		if err == nil {
			if !bytes.Equal(prevReq, canonicalReq) {
				return scheduler.Conflict()
			}
			if err := json.Unmarshal(prevResp, &out); err != nil {
				return err
			}
			out.Replayed = true
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}

		if _, err := tx.Exec(ctx, "UPDATE services SET desired_state='STOPPED', updated_at=$1 WHERE id=$2", now, svc.ID); err != nil {
			return err
		}
		inst, ierr := scanServiceInstance(tx.QueryRow(ctx,
			"SELECT "+serviceInstanceFields+" FROM service_instances WHERE service_id=$1 ORDER BY generation DESC, id DESC LIMIT 1", svc.ID))
		nextState := "STOPPED"
		instIDStr := ""
		if ierr == nil {
			instIDStr = ID("SI", inst.ID)
			switch inst.State {
			case "STOPPED":
				nextState = "STOPPED"
			case "LOST":
				dev, derr := scanDevice(tx.QueryRow(ctx, "SELECT "+deviceFields+" FROM devices WHERE id=$1", inst.DeviceID))
				if derr != nil {
					return derr
				}
				if dev.fresh(now) {
					// The Worker is back but has not reported yet; it receives
					// desired STOPPED on its next sync and confirms the stop.
					nextState = "STOPPING"
					if _, err := tx.Exec(ctx, "UPDATE service_instances SET state='STOPPING', updated_at=$1 WHERE id=$2", now, inst.ID); err != nil {
						return err
					}
					if err := recordServiceEvent(ctx, tx, now, svc.ID, &inst.ID, &inst.DeviceID, "STOP_REQUESTED", inst.State, "STOPPING", inst.RestartCount, nil, nil, "owner requested service stop", traceID); err != nil {
						return err
					}
					break
				}
				// The owner resolves LOST on a revoked, expired, or offline Worker.
				// The stop is not confirmed: a Worker that reconnects removes any
				// surviving container because the instance is no longer assigned.
				nextState = "STOPPED"
				if _, err := tx.Exec(ctx, "UPDATE service_instances SET state='STOPPED', stopped_at=$1, updated_at=$1, last_diagnostic=$2 WHERE id=$3", now, lostResolvedDiagnostic, inst.ID); err != nil {
					return err
				}
				if err := recordServiceEvent(ctx, tx, now, svc.ID, &inst.ID, &inst.DeviceID, "STOPPED", inst.State, "STOPPED", inst.RestartCount, nil, nil, lostResolvedDiagnostic, traceID); err != nil {
					return err
				}
			case "PENDING":
				var dispatchedAt *time.Time
				if err := tx.QueryRow(ctx, "SELECT dispatched_at FROM service_instances WHERE id=$1", inst.ID).Scan(&dispatchedAt); err != nil {
					return err
				}
				if inst.LastReportedAt == nil && dispatchedAt == nil {
					// Never handed to the Worker, so no container can exist.
					nextState = "STOPPED"
					if _, err := tx.Exec(ctx, "UPDATE service_instances SET state='STOPPED', stopped_at=$1, updated_at=$1, last_diagnostic='stopped before launch' WHERE id=$2", now, inst.ID); err != nil {
						return err
					}
					if err := recordServiceEvent(ctx, tx, now, svc.ID, &inst.ID, &inst.DeviceID, "STOPPED", inst.State, "STOPPED", inst.RestartCount, nil, nil, "stopped before launch", traceID); err != nil {
						return err
					}
					break
				}
				fallthrough
			default:
				nextState = "STOPPING"
				if _, err := tx.Exec(ctx, "UPDATE service_instances SET state='STOPPING', updated_at=$1 WHERE id=$2", now, inst.ID); err != nil {
					return err
				}
				if err := recordServiceEvent(ctx, tx, now, svc.ID, &inst.ID, &inst.DeviceID, "STOP_REQUESTED", inst.State, "STOPPING", inst.RestartCount, nil, nil, "owner requested service stop", traceID); err != nil {
					return err
				}
			}
		} else if !errors.Is(ierr, pgx.ErrNoRows) {
			return ierr
		}

		out = ServiceActionResponse{
			ServiceID:    ID("SV", svc.ID),
			Alias:        svc.Alias,
			DesiredState: "STOPPED",
			State:        nextState,
			InstanceID:   instIDStr,
			Replayed:     false,
		}
		respBytes, err := json.Marshal(out)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "INSERT INTO service_controls(owner,subject,service_id,operation,idempotency_key,request_body,response_body,created_at) VALUES($1,$2,$3,'STOP',$4,$5,$6,$7)",
			caller.Owner, caller.Subject, serviceID, key, canonicalReq, respBytes, now); err != nil {
			return err
		}
		recordAuditEvent(ctx, tx, now, AuditInput{
			ActorType: "caller", Owner: caller.Owner, Subject: caller.Subject,
			Action: "service.stop", ResourceID: ID("SV", svc.ID), Outcome: nextState,
			Detail: "alias=" + svc.Alias, OperationID: key, RequestID: reqID, TraceID: traceID,
		})
		return nil
	})
	return
}

func (s *Store) StartService(ctx context.Context, caller identity.Caller, serviceID int64, key, reqID, traceID string) (out ServiceActionResponse, err error) {
	if !caller.CanManageServices() {
		return out, scheduler.Denied()
	}
	if !scheduler.ValidBoundedASCII(key, 128) {
		return out, scheduler.Invalid()
	}
	canonicalReq := []byte(`{"operation":"START"}`)
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		svc, rerr := scanService(tx.QueryRow(ctx, "SELECT "+serviceFields+" FROM services WHERE id=$1 AND owner=$2", serviceID, caller.Owner))
		if rerr != nil {
			return rowError(rerr)
		}
		var prevReq, prevResp []byte
		err := tx.QueryRow(ctx, "SELECT request_body, response_body FROM service_controls WHERE owner=$1 AND subject=$2 AND service_id=$3 AND operation='START' AND idempotency_key=$4",
			caller.Owner, caller.Subject, serviceID, key).Scan(&prevReq, &prevResp)
		if err == nil {
			if !bytes.Equal(prevReq, canonicalReq) {
				return scheduler.Conflict()
			}
			if err := json.Unmarshal(prevResp, &out); err != nil {
				return err
			}
			out.Replayed = true
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}

		inst, ierr := scanServiceInstance(tx.QueryRow(ctx,
			"SELECT "+serviceInstanceFields+" FROM service_instances WHERE service_id=$1 ORDER BY generation DESC, id DESC LIMIT 1", svc.ID))
		var nextGen uint64 = 1
		if ierr == nil {
			nextGen = inst.Generation + 1
			if inst.State == "PENDING" || inst.State == "STARTING" || inst.State == "HEALTHY" || inst.State == "UNHEALTHY" {
				if svc.DesiredState == "RUNNING" {
					out = ServiceActionResponse{
						ServiceID:    ID("SV", svc.ID),
						Alias:        svc.Alias,
						DesiredState: "RUNNING",
						State:        inst.State,
						InstanceID:   ID("SI", inst.ID),
						Replayed:     false,
					}
					return nil
				}
			}
			if inst.State == "CRASH_LOOP_BACKOFF" || inst.State == "STOPPING" || inst.State == "LOST" {
				return status.Error(codes.FailedPrecondition, "Service must be stopped and confirmed before restarting")
			}
		} else if !errors.Is(ierr, pgx.ErrNoRows) {
			return ierr
		}

		place, perr := selectServicePlacement(ctx, tx, now, caller.Owner, svc.ProfileID, svc.ProfileVersion, svc.ProfileRevision, svc.TargetDeviceID, svc.CPUCores, svc.MemoryMiB, svc.RestartPolicy)
		if perr != nil {
			return perr
		}
		if _, err := tx.Exec(ctx, "UPDATE services SET desired_state='RUNNING', endpoint_port=$1, updated_at=$2 WHERE id=$3",
			int32(place.hostPort), now, svc.ID); err != nil {
			return err
		}
		var instID int64
		if err := tx.QueryRow(ctx, `INSERT INTO service_instances(
			service_id, device_id, generation, state, host_port,
			reserved_cpu_cores, reserved_memory_mib, image_digest,
			created_at, updated_at
		) VALUES($1,$2,$3,'PENDING',$4,$5,$6,$7,$8,$8) RETURNING id`,
			svc.ID, place.device.ID, int64(nextGen), int32(place.hostPort),
			int32(place.cpuCores), int32(place.memoryMiB), place.profile.ImageDigest,
			now,
		).Scan(&instID); err != nil {
			return err
		}
		if err := recordServiceEvent(ctx, tx, now, svc.ID, &instID, &place.device.ID, "START_REQUESTED", "STOPPED", "PENDING", 0, nil, nil, "placed generation "+fmt.Sprint(nextGen)+" on "+ID("W", place.device.ID), traceID); err != nil {
			return err
		}
		out = ServiceActionResponse{
			ServiceID:    ID("SV", svc.ID),
			Alias:        svc.Alias,
			DesiredState: "RUNNING",
			State:        "PENDING",
			InstanceID:   ID("SI", instID),
			Replayed:     false,
		}
		respBytes, err := json.Marshal(out)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "INSERT INTO service_controls(owner,subject,service_id,operation,idempotency_key,request_body,response_body,created_at) VALUES($1,$2,$3,'START',$4,$5,$6,$7)",
			caller.Owner, caller.Subject, serviceID, key, canonicalReq, respBytes, now); err != nil {
			return err
		}
		recordAuditEvent(ctx, tx, now, AuditInput{
			ActorType: "caller", Owner: caller.Owner, Subject: caller.Subject,
			Action: "service.start", ResourceID: ID("SV", svc.ID), Outcome: "PENDING",
			Detail:      fmt.Sprintf("alias=%s gen=%d device=%s", svc.Alias, nextGen, ID("W", place.device.ID)),
			OperationID: key, RequestID: reqID, TraceID: traceID,
		})
		return nil
	})
	return
}

func (s *Store) SyncServices(ctx context.Context, w identity.Worker, r *pb.SyncServicesRequest) (out *pb.SyncServicesResponse, err error) {
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		if _, err := authorize(ctx, tx, now, w); err != nil {
			return err
		}
		if r.GetServiceVersion() != scheduler.ServiceVersion {
			return scheduler.Invalid()
		}
		rows, err := tx.Query(ctx, `SELECT i.id, i.service_id, i.generation, i.host_port, i.reserved_cpu_cores, i.reserved_memory_mib, i.image_digest,
			s.alias, s.desired_state, s.profile_id, s.profile_version, s.profile_revision, s.health_path, s.restart_policy, s.trace_id
			FROM service_instances i
			JOIN services s ON s.id = i.service_id
			WHERE i.device_id=$1 AND i.state IN ('PENDING','STARTING','HEALTHY','UNHEALTHY','CRASH_LOOP_BACKOFF','STOPPING','LOST')
			ORDER BY i.service_id, i.generation DESC`, w.ID)
		if err != nil {
			return err
		}
		defer rows.Close()
		var assignments []*pb.DesiredServiceAssignment
		var dispatched []int64
		seenSvc := map[int64]bool{}
		for rows.Next() {
			var iid, sid, gen int64
			var port, cpu, mem, pver int32
			var digest, alias, desired, pid, prev, hpath, rpol string
			var trace *string
			if err := rows.Scan(&iid, &sid, &gen, &port, &cpu, &mem, &digest, &alias, &desired, &pid, &pver, &prev, &hpath, &rpol, &trace); err != nil {
				return err
			}
			if seenSvc[sid] {
				continue
			}
			seenSvc[sid] = true
			dState := pb.ServiceDesiredState_SERVICE_DESIRED_STATE_RUNNING
			if desired == "STOPPED" {
				dState = pb.ServiceDesiredState_SERVICE_DESIRED_STATE_STOPPED
			}
			a := &pb.DesiredServiceAssignment{
				ServiceId:       ID("SV", sid),
				Alias:           alias,
				InstanceId:      ID("SI", iid),
				Generation:      uint64(gen),
				DesiredState:    dState,
				ProfileId:       pid,
				ProfileVersion:  uint32(pver),
				ProfileRevision: prev,
				ImageDigest:     digest,
				CpuCores:        uint32(cpu),
				MemoryMib:       uint32(mem),
				HostPort:        uint32(port),
				HealthPath:      hpath,
				RestartPolicy:   scheduler.ParseServiceRestartPolicy(rpol),
			}
			if trace != nil {
				a.TraceId = trace
			}
			assignments = append(assignments, a)
			dispatched = append(dispatched, iid)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		rows.Close()
		// Once an instance has been handed to the Worker, a container may exist
		// even before the first status report, so a stop must wait for the
		// Worker's confirmation.
		if len(dispatched) > 0 {
			if _, err := tx.Exec(ctx, "UPDATE service_instances SET dispatched_at=$1 WHERE id = ANY($2) AND dispatched_at IS NULL", now, dispatched); err != nil {
				return err
			}
		}
		out = &pb.SyncServicesResponse{
			ServerTime: timestamppb.New(now),
			Services:   assignments,
		}
		return nil
	})
	return
}

func (s *Store) ReportServiceStatus(ctx context.Context, w identity.Worker, r *pb.ReportServiceStatusRequest) (out *pb.ReportServiceStatusResponse, err error) {
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		d, err := authorize(ctx, tx, now, w)
		if err != nil {
			return err
		}
		sid, err := scheduler.ParseServiceID(r.GetServiceId())
		if err != nil {
			return err
		}
		iid, err := scheduler.ParseServiceInstanceID(r.GetInstanceId())
		if err != nil {
			return err
		}
		if r.GetGeneration() < 1 || r.GetGeneration() > scheduler.MaxID {
			return scheduler.Invalid()
		}
		newState := scheduler.ServiceState(r.GetState())
		if !scheduler.ValidServiceState(newState) || newState == "LOST" || newState == "PENDING" {
			return scheduler.Invalid()
		}
		if newState == "STOPPED" && !r.GetConfirmedStopped() {
			return scheduler.Invalid()
		}
		if r.Diagnostic != nil && !scheduler.ValidBoundedASCII(*r.Diagnostic, 256) {
			return scheduler.Invalid()
		}
		// Reject values the integer and timestamp columns cannot hold before
		// any write, so they surface as INVALID_ARGUMENT rather than 503.
		if r.GetRestartCount() > math.MaxInt32 || r.GetConsecutiveFailures() > math.MaxInt32 ||
			(r.LastProbeMs != nil && r.GetLastProbeMs() > math.MaxInt32) || r.GetBackoffUntilUnixMs() > maxServiceBackoffUnixMS {
			return scheduler.Invalid()
		}
		inst, err := scanServiceInstance(tx.QueryRow(ctx,
			"SELECT "+serviceInstanceFields+" FROM service_instances WHERE id=$1 AND service_id=$2", iid, sid))
		if err != nil {
			return rowError(err)
		}
		if inst.DeviceID != w.ID {
			return scheduler.Denied()
		}
		if inst.Generation != r.GetGeneration() {
			return scheduler.Precondition()
		}
		svc, err := scanService(tx.QueryRow(ctx, "SELECT "+serviceFields+" FROM services WHERE id=$1", sid))
		if err != nil {
			return err
		}
		dState := pb.ServiceDesiredState_SERVICE_DESIRED_STATE_RUNNING
		if svc.DesiredState == "STOPPED" {
			dState = pb.ServiceDesiredState_SERVICE_DESIRED_STATE_STOPPED
		}
		if inst.State == "STOPPED" {
			if newState == "STOPPED" {
				out = &pb.ReportServiceStatusResponse{Accepted: true, DesiredState: dState, Replayed: true}
				return nil
			}
			return scheduler.Precondition()
		}

		var lastHealthAt *time.Time = inst.LastHealthAt
		var probeStatus *int = inst.LastProbeStatus
		var probeMS *int = inst.LastProbeMS
		if r.LastProbeStatus != nil {
			ps := int(r.GetLastProbeStatus())
			probeStatus = &ps
			t := now
			lastHealthAt = &t
		}
		if r.LastProbeMs != nil {
			pm := int(r.GetLastProbeMs())
			probeMS = &pm
		}
		var diagPtr *string = inst.LastDiagnostic
		if r.Diagnostic != nil {
			dcopy := redactHostPaths(*r.Diagnostic)
			diagPtr = &dcopy
		}
		var backoffUntil *time.Time
		if r.BackoffUntilUnixMs != nil && r.GetBackoffUntilUnixMs() > 0 {
			t := time.UnixMilli(int64(r.GetBackoffUntilUnixMs())).UTC()
			backoffUntil = &t
		}
		var stoppedAt *time.Time
		if newState == "STOPPED" {
			stoppedAt = &now
		}

		if svc.DesiredState == "STOPPED" && newState != "STOPPED" {
			// A report sent before the Worker processed the stop never moves
			// the instance back to a live state; it stays STOPPING until the
			// Worker confirms the container is gone.
			newState = "STOPPING"
		}
		prevState := inst.State
		restarted := r.GetRestartCount() > inst.RestartCount
		if _, err := tx.Exec(ctx, `UPDATE service_instances SET
			state=$1, restart_count=$2, consecutive_failures=$3,
			last_health_at=$4, last_probe_status=$5, last_probe_ms=$6,
			last_diagnostic=$7, last_reported_at=$8, backoff_until=$9,
			updated_at=$8, stopped_at=COALESCE($10, stopped_at)
			WHERE id=$11`,
			newState, int32(r.GetRestartCount()), int32(r.GetConsecutiveFailures()),
			lastHealthAt, probeStatus, probeMS, diagPtr, now, backoffUntil, stoppedAt, inst.ID,
		); err != nil {
			return err
		}

		traceStr := ""
		if svc.TraceID != nil {
			traceStr = *svc.TraceID
		}
		diagStr := ""
		if diagPtr != nil {
			diagStr = *diagPtr
		}
		if restarted {
			if err := recordServiceEvent(ctx, tx, now, svc.ID, &inst.ID, &d.ID, "RESTARTED", prevState, newState, r.GetRestartCount(), probeStatus, probeMS, diagStr, traceStr); err != nil {
				return err
			}
		} else if prevState != newState {
			evType := "STATE_CHANGED"
			switch newState {
			case "CRASH_LOOP_BACKOFF":
				evType = "CRASH_LOOP"
				recordAuditEvent(ctx, tx, now, AuditInput{
					ActorType: "worker", Owner: svc.Owner, Subject: svc.Subject,
					Action: "service.crash_loop", ResourceID: ID("SV", svc.ID), Outcome: newState,
					Detail: diagStr, TraceID: traceStr,
				})
			case "STOPPED":
				evType = "STOPPED"
				recordAuditEvent(ctx, tx, now, AuditInput{
					ActorType: "worker", Owner: svc.Owner, Subject: svc.Subject,
					Action: "service.stopped", ResourceID: ID("SV", svc.ID), Outcome: newState,
					Detail: diagStr, TraceID: traceStr,
				})
			}
			if err := recordServiceEvent(ctx, tx, now, svc.ID, &inst.ID, &d.ID, evType, prevState, newState, r.GetRestartCount(), probeStatus, probeMS, diagStr, traceStr); err != nil {
				return err
			}
		}
		out = &pb.ReportServiceStatusResponse{Accepted: true, DesiredState: dState, Replayed: false}
		return nil
	})
	return
}

func reconcileServices(ctx context.Context, tx pgx.Tx, now time.Time) error {
	rows, err := tx.Query(ctx, `SELECT i.id, i.service_id, i.device_id, i.state, i.restart_count, s.owner, s.subject, s.trace_id
		FROM service_instances i
		JOIN devices d ON d.id = i.device_id
		JOIN services s ON s.id = i.service_id
		WHERE i.state IN ('PENDING','STARTING','HEALTHY','UNHEALTHY','CRASH_LOOP_BACKOFF','STOPPING')
		  AND (d.revoked = true OR d.expires <= $1 OR d.heartbeat IS NULL OR d.heartbeat <= $2)`,
		now, now.Add(-scheduler.Freshness),
	)
	if err != nil {
		return err
	}
	type staleItem struct {
		iid, sid, did int64
		prev          string
		restarts      uint32
		owner, subj   string
		trace         *string
	}
	var stale []staleItem
	for rows.Next() {
		var it staleItem
		var restarts int32
		if err := rows.Scan(&it.iid, &it.sid, &it.did, &it.prev, &restarts, &it.owner, &it.subj, &it.trace); err != nil {
			rows.Close()
			return err
		}
		it.restarts = uint32(restarts)
		stale = append(stale, it)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, it := range stale {
		diag := "worker heartbeat stale or revoked; container stop unconfirmed"
		if _, err := tx.Exec(ctx, "UPDATE service_instances SET state='LOST', last_diagnostic=$1, updated_at=$2 WHERE id=$3",
			diag, now, it.iid); err != nil {
			return err
		}
		traceStr := ""
		if it.trace != nil {
			traceStr = *it.trace
		}
		if err := recordServiceEvent(ctx, tx, now, it.sid, &it.iid, &it.did, "LOST", it.prev, "LOST", it.restarts, nil, nil, diag, traceStr); err != nil {
			return err
		}
		recordAuditEvent(ctx, tx, now, AuditInput{
			ActorType: "system", Owner: it.owner, Subject: it.subj,
			Action: "service.lost", ResourceID: ID("SV", it.sid), Outcome: "LOST",
			Detail: ID("SI", it.iid) + " on " + ID("W", it.did), TraceID: traceStr,
		})
	}
	return nil
}

func cleanupServiceHealthEvents(ctx context.Context, tx pgx.Tx, cutoff time.Time) error {
	_, err := tx.Exec(ctx, `DELETE FROM service_health_events e
		WHERE e.occurred_at < $1
		  AND e.id NOT IN (
		    SELECT id FROM (
		      SELECT id, ROW_NUMBER() OVER (PARTITION BY service_id ORDER BY occurred_at DESC, id DESC) AS rn
		      FROM service_health_events
		    ) ranked
		    WHERE rn <= $2
		  )`, cutoff, RetainedEventsPerService)
	return err
}
