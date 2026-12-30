package mcpserver

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/client"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestStep12MultiWorkloadRoutingAndBoundary(t *testing.T) {
	outer := t.TempDir()
	projDir := filepath.Join(outer, "proj")
	if err := os.MkdirAll(projDir, 0700); err != nil {
		t.Fatal(err)
	}
	caPath := writeTestCA(t, outer)
	cfg, _ := makeTestConfig(t, "https://127.0.0.1:18443", caPath, "tok-s12-route", map[string]ProjectConfig{
		"proj-auto": {Root: projDir, Preference: PreferenceAuto},
	})

	cpuBatchTarget := []DiscoveredProfileTarget{{
		DeviceID:            "W1",
		DisplayName:         "home-cpu",
		Status:              "READY",
		RegistrationStatus:  "ACTIVE",
		Availability:        "READY",
		Fresh:               true,
		HostOS:              "WINDOWS",
		HostArch:            "AMD64",
		ProfileID:           "batch",
		ProfileVersion:      1,
		TargetOS:            "WINDOWS",
		TargetArch:          "AMD64",
		EffectiveMaxCPU:     2,
		EffectiveMaxMemMiB:  1024,
		EffectiveMaxSec:     120,
		CheckpointSupported: true,
	}}
	gpuTarget := []DiscoveredProfileTarget{{
		DeviceID:            "W2",
		DisplayName:         "home-rtx",
		Status:              "READY",
		RegistrationStatus:  "ACTIVE",
		Availability:        "READY",
		Fresh:               true,
		HostOS:              "WINDOWS",
		HostArch:            "AMD64",
		ProfileID:           "gpu_demo",
		ProfileVersion:      1,
		TargetOS:            "WINDOWS",
		TargetArch:          "AMD64",
		EffectiveMaxCPU:     2,
		EffectiveMaxMemMiB:  1024,
		EffectiveMaxSec:     120,
		GPURuntime:          "CUDA_PTX_60",
		GPUAvailableVRAMMiB: 4096,
		GPUCount:            1,
	}}

	// 1. Batch routes to ready checkpoint-capable Worker.
	recBatch := EvaluateRoute(cfg, DiscoverProfilesInput{WorkloadKind: "batch"}, cpuBatchTarget, nil)
	if recBatch.Route != RouteFabric || recBatch.ReasonCode != "BATCH_WORKER_READY" {
		t.Fatalf("unexpected batch recommendation: %+v", recBatch)
	}

	// 2. GPU request against CPU-only Worker stays cleanly blocked with NO_COMPATIBLE_WORKER.
	recGPUNoWorker := EvaluateRoute(cfg, DiscoverProfilesInput{WorkloadKind: "gpu_demo", MinVRAMMiB: 256}, cpuBatchTarget, nil)
	if recGPUNoWorker.Route != RouteBlocked || recGPUNoWorker.ReasonCode != "NO_COMPATIBLE_WORKER" {
		t.Fatalf("expected GPU blocked on CPU-only worker, got %+v", recGPUNoWorker)
	}

	// 3. GPU request routes to matching NVIDIA GPU Worker when VRAM suffices, and blocks when VRAM exceeds capacity.
	recGPUReady := EvaluateRoute(cfg, DiscoverProfilesInput{WorkloadKind: "gpu_demo", MinVRAMMiB: 1024}, gpuTarget, nil)
	if recGPUReady.Route != RouteFabric || recGPUReady.ReasonCode != "GPU_WORKER_READY" {
		t.Fatalf("unexpected GPU ready recommendation: %+v", recGPUReady)
	}
	recGPUVRAM := EvaluateRoute(cfg, DiscoverProfilesInput{WorkloadKind: "gpu_demo", MinVRAMMiB: 8192}, gpuTarget, nil)
	if recGPUVRAM.Route != RouteBlocked || recGPUVRAM.ReasonCode != "LIMITS_EXCEED_PROFILE" {
		t.Fatalf("expected GPU VRAM mismatch blocked, got %+v", recGPUVRAM)
	}
}

func TestStep12SessionRecoveryPauseVisibilityAndMultiWorkloadMCP(t *testing.T) {
	var (
		mu             sync.Mutex
		traceHeaders   []string
		sessionHeaders []string
		sessionVer     = 1
		sessionState   = "ACTIVE"
		sessionJSON    = map[string]any{"stage": "init"}
		jobState       = "PAUSED"
		pauseReason    = "OWNER_ACTIVITY"
		resumeEligible = true
	)

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if tid := r.Header.Get("X-Fabric-Trace-Id"); tid != "" {
			traceHeaders = append(traceHeaders, tid)
		}
		if sid := r.Header.Get("X-Fabric-Session-Id"); sid != "" {
			sessionHeaders = append(sessionHeaders, sid)
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == "POST" && r.URL.Path == "/v1/agent-sessions":
			w.WriteHeader(201)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"session_id": "AS1", "owner": "owner", "subject": "agent-s12",
				"project_alias": "calc-demo", "state": sessionState, "state_json": sessionJSON,
				"version": sessionVer, "trace_id": r.Header.Get("X-Fabric-Trace-Id"),
				"created_at": time.Now().UTC(), "updated_at": time.Now().UTC(), "expires_at": time.Now().UTC().Add(time.Hour),
				"replayed": false,
			})
		case r.Method == "GET" && r.URL.Path == "/v1/agent-sessions":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"sessions": []map[string]any{{
					"session_id": "AS1", "owner": "owner", "subject": "agent-s12",
					"project_alias": "calc-demo", "state": sessionState, "state_json": sessionJSON,
					"version": sessionVer, "trace_id": "tr_0123456789abcdef",
					"created_at": time.Now().UTC(), "updated_at": time.Now().UTC(), "expires_at": time.Now().UTC().Add(time.Hour),
				}},
			})
		case r.Method == "GET" && r.URL.Path == "/v1/agent-sessions/AS1":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"session_id": "AS1", "owner": "owner", "subject": "agent-s12",
				"project_alias": "calc-demo", "state": sessionState, "state_json": sessionJSON,
				"version": sessionVer, "trace_id": "tr_0123456789abcdef",
				"created_at": time.Now().UTC(), "updated_at": time.Now().UTC(), "expires_at": time.Now().UTC().Add(time.Hour),
				"jobs": []map[string]any{{
					"job_id": "J1", "command_id": "batch", "state": jobState,
					"pause_reason": pauseReason, "trace_id": "tr_0123456789abcdef",
					"execution_attempts_used": 0, "created_at": time.Now().UTC(), "updated_at": time.Now().UTC(),
				}},
				"approvals": []any{}, "artifacts": []any{},
				"usage_summary": map[string]any{"caller_reported": true, "records_count": 0, "input_tokens": 0, "output_tokens": 0, "estimated_cost_usd": 0},
			})
		case r.Method == "POST" && r.URL.Path == "/v1/jobs":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body["command_id"] == "gpu_demo" {
				w.WriteHeader(403)
				_ = json.NewEncoder(w).Encode(map[string]any{"code": "FORBIDDEN", "message": "gpu_demo prohibited", "guidance": "do_not_retry"})
				return
			}
			w.WriteHeader(201)
			_ = json.NewEncoder(w).Encode(map[string]any{"job_id": "J1", "replayed": false})
		case r.Method == "GET" && r.URL.Path == "/v1/jobs/J1":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"job_id": "J1", "state": jobState, "execution_attempts_used": 0,
				"session_id": "AS1", "trace_id": "tr_0123456789abcdef",
				"pause_reason": pauseReason, "resume_eligible": resumeEligible,
				"current_checkpoint": map[string]any{
					"checkpoint_id": "C1", "job_id": "J1", "source_attempt_id": "A1", "device_id": "W1",
					"format_version": 1, "runtime_version": 1, "processed_records": 4200, "total_records": 10000,
					"input_digest": strings.Repeat("a", 64), "manifest_digest": strings.Repeat("b", 64), "generation": 1,
				},
				"spec": map[string]any{
					"command_id": "batch", "arguments": []string{"10000"}, "workspace_id": "demo",
					"requirements":    map[string]any{"logical_cpu_cores": 1, "memory_mib": 64, "os": "ANY", "architecture": "ANY"},
					"timeout_seconds": 120, "retry_policy": map[string]any{"max_execution_attempts": 1, "retry_on_failure": false, "retry_on_loss": false},
				},
				"latest_attempt": nil,
			})
		case r.Method == "GET" && r.URL.Path == "/v1/devices":
			now := time.Now().UTC()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"devices": []map[string]any{{
					"device_id": "W1", "display_name": "home-win", "registration_status": "ACTIVE",
					"availability": "READY", "last_heartbeat_at": now, "fresh": true, "slot_reserved": false,
					"capabilities": map[string]any{
						"os": "WINDOWS", "architecture": "AMD64", "logical_cpu_cores": 4, "memory_mib": 4096,
						"supported_commands": []map[string]string{{"command_id": "batch", "workspace_id": "demo"}},
						"checkpoint":         map[string]any{"version": 1, "format_version": 1, "runtime_version": 1},
					},
				}},
			})
		default:
			w.WriteHeader(404)
		}
	}))
	defer srv.Close()

	projRoot := t.TempDir()
	caPath := writeServerCAPEM(t, srv)
	cfg, _ := makeTestConfig(t, srv.URL, caPath, "tok-s12-mcp", map[string]ProjectConfig{
		"calc-demo": {Root: projRoot, Preference: PreferenceAuto},
	})

	// Process 1: create session, discover batch, submit batch, observe PAUSED with checkpoint progress.
	s1, err := NewServer(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t1, t2 := mcp.NewInMemoryTransports()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = s1.MCPServer().Run(ctx, t1) }()
	c1 := mcp.NewClient(&mcp.Implementation{Name: "test-s12-1", Version: "0.12.0"}, nil)
	sess1, err := c1.Connect(ctx, t2, nil)
	if err != nil {
		t.Fatal(err)
	}

	res, text := callInMemoryTool(t, sess1, "fabric_session", map[string]any{
		"action": "create", "operation_id": "s12-op-1", "project_alias": "calc-demo",
		"state_json": map[string]any{"stage": "dispatch"},
	})
	if res.IsError {
		t.Fatalf("create session failed: %s", text)
	}

	res, text = callInMemoryTool(t, sess1, "fabric_discover_profiles", map[string]any{"workload_kind": "batch"})
	if res.IsError {
		t.Fatalf("discover batch failed: %s", text)
	}
	var disc DiscoverProfilesOutput
	_ = json.Unmarshal([]byte(text), &disc)
	if disc.Recommendation == nil || disc.Recommendation.Route != RouteFabric || disc.Recommendation.ReasonCode != "BATCH_WORKER_READY" {
		t.Fatalf("unexpected batch discovery: %+v", disc)
	}

	res, text = callInMemoryTool(t, sess1, "fabric_submit_job", map[string]any{
		"command_id": "batch", "operation_id": "batch-op-1", "records": 10000, "timeout_seconds": 120,
	})
	if res.IsError {
		t.Fatalf("submit batch failed: %s", text)
	}
	var subOut SubmitJobOutput
	_ = json.Unmarshal([]byte(text), &subOut)
	if subOut.JobID != "J1" || subOut.SessionID != "AS1" {
		t.Fatalf("unexpected submit output: %+v", subOut)
	}

	// Prohibited gpu_demo fails closed with FORBIDDEN.
	res, text = callInMemoryTool(t, sess1, "fabric_submit_job", map[string]any{
		"command_id": "gpu_demo", "operation_id": "gpu-op-1", "elements": 1000, "rounds": 2,
	})
	if !res.IsError || !strings.Contains(text, "FORBIDDEN") {
		t.Fatalf("expected FORBIDDEN on prohibited gpu_demo, got isError=%v text=%s", res.IsError, text)
	}

	// Observe PAUSED (OWNER_ACTIVITY) with verified progress and wait_for_owner_idle next_step.
	res, text = callInMemoryTool(t, sess1, "fabric_get_job", map[string]any{"job_id": "J1"})
	if res.IsError {
		t.Fatalf("get job failed: %s", text)
	}
	var gj GetJobOutput
	_ = json.Unmarshal([]byte(text), &gj)
	if gj.State != "PAUSED" || gj.PauseReason != "OWNER_ACTIVITY" || gj.NextStep != "wait_for_owner_idle" ||
		gj.CommittedCheckpoint == nil || gj.CommittedCheckpoint.ProcessedRecords != 4200 || gj.CommittedCheckpoint.TotalRecords != 10000 {
		t.Fatalf("unexpected paused job output: %+v", gj)
	}
	_ = sess1.Close()

	// Process 2: simulate restart with completely empty local state_dir!
	cfg2, _ := makeTestConfig(t, srv.URL, caPath, "tok-s12-mcp", map[string]ProjectConfig{
		"calc-demo": {Root: projRoot, Preference: PreferenceAuto},
	})
	s2, err := NewServer(cfg2, nil)
	if err != nil {
		t.Fatal(err)
	}
	t3, t4 := mcp.NewInMemoryTransports()
	go func() { _ = s2.MCPServer().Run(ctx, t3) }()
	c2 := mcp.NewClient(&mcp.Implementation{Name: "test-s12-2", Version: "0.12.0"}, nil)
	sess2, err := c2.Connect(ctx, t4, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer sess2.Close()

	res, text = callInMemoryTool(t, sess2, "fabric_session", map[string]any{"action": "recover", "project_alias": "calc-demo"})
	if res.IsError {
		t.Fatalf("recover session failed: %s", text)
	}
	var recOut SessionOutput
	_ = json.Unmarshal([]byte(text), &recOut)
	if !recOut.Recovered || recOut.Detail == nil || recOut.Detail.SessionID != "AS1" || len(recOut.Detail.Jobs) != 1 || recOut.Detail.Jobs[0].JobID != "J1" {
		t.Fatalf("expected recovered AS1 + J1 from Controller, got %+v", recOut)
	}

	// Verify trace_id and session_id headers were propagated!
	mu.Lock()
	defer mu.Unlock()
	if len(traceHeaders) == 0 {
		t.Fatal("expected X-Fabric-Trace-Id header on outgoing MCP requests")
	}
	for _, th := range traceHeaders {
		if !strings.HasPrefix(th, "tr_") {
			t.Fatalf("invalid trace_id header: %q", th)
		}
	}
	if len(sessionHeaders) == 0 || sessionHeaders[0] != "AS1" {
		t.Fatalf("expected X-Fabric-Session-Id=AS1 on job submit, got %+v", sessionHeaders)
	}
	_ = client.ErrUnavailable
}
