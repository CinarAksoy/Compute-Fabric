package client

import (
	"context"
	"net/url"
	"strconv"
	"time"
)

type DeployServiceRequest struct {
	Alias           string `json:"alias"`
	ProfileID       string `json:"profile_id"`
	ProfileVersion  uint32 `json:"profile_version,omitempty"`
	ProfileRevision string `json:"profile_revision,omitempty"`
	DeviceID        string `json:"device_id,omitempty"`
	CPUCores        uint32 `json:"cpu_cores,omitempty"`
	MemoryMiB       uint32 `json:"memory_mib,omitempty"`
	RestartPolicy   string `json:"restart_policy,omitempty"`
}

type ServiceInstanceInfo struct {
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

type ServiceEndpointInfo struct {
	Host         string `json:"host"`
	Port         uint32 `json:"port"`
	HealthPath   string `json:"health_path"`
	AuthRequired bool   `json:"auth_required"`
	AccessHint   string `json:"access_hint"`
}

type ServiceInfo struct {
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
	Endpoint           ServiceEndpointInfo  `json:"endpoint"`
	Instance           *ServiceInstanceInfo `json:"instance,omitempty"`
	TraceID            string               `json:"trace_id,omitempty"`
	CreatedAt          time.Time            `json:"created_at"`
	UpdatedAt          time.Time            `json:"updated_at"`
	Replayed           *bool                `json:"replayed,omitempty"`
}

type ServiceHealthEvent struct {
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

type ServiceActionResult struct {
	ServiceID    string `json:"service_id"`
	Alias        string `json:"alias"`
	DesiredState string `json:"desired_state"`
	State        string `json:"state"`
	InstanceID   string `json:"instance_id,omitempty"`
	Replayed     bool   `json:"replayed"`
}

func (c *AgentClient) DeployService(ctx context.Context, key string, req DeployServiceRequest) (ServiceInfo, error) {
	var out ServiceInfo
	err := c.doJSON(ctx, "POST", "/v1/services", key, req, &out)
	return out, err
}

func (c *AgentClient) ListServices(ctx context.Context, stateFilter string) ([]ServiceInfo, error) {
	path := "/v1/services"
	if stateFilter != "" {
		path += "?state=" + url.QueryEscape(stateFilter)
	}
	var resp struct {
		Services []ServiceInfo `json:"services"`
	}
	if err := c.doJSON(ctx, "GET", path, "", nil, &resp); err != nil {
		return nil, err
	}
	return resp.Services, nil
}

func (c *AgentClient) GetService(ctx context.Context, serviceID string) (ServiceInfo, error) {
	var out ServiceInfo
	err := c.doJSON(ctx, "GET", "/v1/services/"+url.PathEscape(serviceID), "", nil, &out)
	return out, err
}

func (c *AgentClient) StopService(ctx context.Context, serviceID, key string) (ServiceActionResult, error) {
	var out ServiceActionResult
	err := c.doJSON(ctx, "POST", "/v1/services/"+url.PathEscape(serviceID)+"/stop", key, struct{}{}, &out)
	return out, err
}

func (c *AgentClient) StartService(ctx context.Context, serviceID, key string) (ServiceActionResult, error) {
	var out ServiceActionResult
	err := c.doJSON(ctx, "POST", "/v1/services/"+url.PathEscape(serviceID)+"/start", key, struct{}{}, &out)
	return out, err
}

func (c *AgentClient) ListServiceEvents(ctx context.Context, serviceID string, limit int) ([]ServiceHealthEvent, error) {
	path := "/v1/services/" + url.PathEscape(serviceID) + "/events"
	if limit > 0 {
		path += "?limit=" + strconv.Itoa(limit)
	}
	var resp struct {
		Events []ServiceHealthEvent `json:"events"`
	}
	if err := c.doJSON(ctx, "GET", path, "", nil, &resp); err != nil {
		return nil, err
	}
	return resp.Events, nil
}
