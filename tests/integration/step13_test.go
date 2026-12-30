package integration

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/client"
	"github.com/CinarAksoy/Compute-Fabric/internal/execution"
	"github.com/CinarAksoy/Compute-Fabric/internal/identity"
	"github.com/CinarAksoy/Compute-Fabric/internal/store"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"github.com/jackc/pgx/v5"
)

func (h *harness) addStep13Callers(t *testing.T) {
	t.Helper()
	path := filepath.Join(h.dir, "callers.json")
	raw, err := os.ReadFile(path)
	must(t, err)
	var list []map[string]any
	must(t, json.Unmarshal(raw, &list))
	list = append(list,
		map[string]any{
			"owner": "owner", "subject": "s13-owner-svc", "type": "static",
			"sha256": hex.EncodeToString(store.Digest("tok-s13-owner")),
			"scopes": []string{"devices:read", "jobs:submit", "jobs:read", "services:manage", "services:read", "audit:read"},
		},
		map[string]any{
			"owner": "owner", "subject": "s13-agent-allow", "type": "delegated",
			"sha256": hex.EncodeToString(store.Digest("tok-s13-agent")),
			"scopes": []string{"devices:read", "services:read"},
			"delegation": map[string]any{
				"allowed_projects": []string{"calc-demo"},
				"allowed_services": []string{"demo-api"},
			},
		},
	)
	updated, err := json.Marshal(list)
	must(t, err)
	must(t, os.WriteFile(path, updated, 0600))
	future := time.Now().Add(3 * time.Second)
	_ = os.Chtimes(path, future, future)
}

func testServiceCapabilities(policy pb.ServicePolicyMode, rev, digest string, maxCPU, maxMem, portStart, portEnd uint32) *pb.ServiceCapabilities {
	return &pb.ServiceCapabilities{
		Version:             1,
		Runtime:             "DOCKER_LINUX",
		Policy:              policy,
		MaxServiceCpu:       maxCPU,
		MaxServiceMemoryMib: maxMem,
		PortRangeStart:      portStart,
		PortRangeEnd:        portEnd,
		Profiles: []*pb.ServiceProfileCapability{{
			ProfileId:            "service-demo",
			Version:              1,
			Revision:             rev,
			TargetOs:             pb.OperatingSystem_OPERATING_SYSTEM_LINUX,
			TargetArch:           pb.Architecture_ARCHITECTURE_ARM64,
			ImageDigest:          digest,
			DefaultCpuCores:      1,
			DefaultMemoryMib:     64,
			MaxCpuCores:          4,
			MaxMemoryMib:         2048,
			MaxPids:              64,
			TmpMib:               16,
			HealthPath:           "/healthz",
			HealthIntervalS:      2,
			HealthTimeoutS:       2,
			UnhealthyThreshold:   2,
			StartupGraceS:        15,
			DefaultRestartPolicy: pb.ServiceRestartPolicy_SERVICE_RESTART_POLICY_ON_FAILURE,
			MaxRestartsInWindow:  3,
			RestartWindowS:       60,
			AuthRequired:         false,
		}},
	}
}

func TestStep13ServiceRegistryCapacityPolicyAndMCPBoundary(t *testing.T) {
	// Ensure ParseCallers rejects services:manage on delegated callers.
	badCallers, _ := json.Marshal([]map[string]any{{
		"owner": "owner", "subject": "bad-agent", "type": "delegated",
		"sha256": hex.EncodeToString(store.Digest("tok-bad")),
		"scopes": []string{"services:manage"},
		"delegation": map[string]any{
			"allowed_projects": []string{"calc-demo"},
		},
	}})
	if _, err := identity.ParseCallers(badCallers); err == nil {
		t.Fatal("ParseCallers accepted services:manage on delegated caller")
	}

	h := newHarness(t)
	ctx := context.Background()
	h.addStep13Callers(t)

	owner := h.agentClient("tok-s13-owner")
	agent := h.agentClient("tok-s13-agent")

	digest := "sha256:4444444444444444444444444444444444444444444444444444444444444444"
	prof, err := execution.DefaultServiceDemoProfile("service-demo@"+digest, "", "ARM64")
	must(t, err)
	prof.MaxCPUCores = 4
	prof.MaxMemoryMiB = 2048
	rev, err := prof.Revision()
	must(t, err)

	// 1. Idle-only Worker (no service capability) refuses placement.
	wIdle, wIdleID := h.enrollWorker(t, "idle")
	_, err = wIdle.Heartbeat(ctx, &pb.HeartbeatRequest{
		Capabilities: &pb.Capabilities{
			Os: pb.OperatingSystem_OPERATING_SYSTEM_LINUX, Architecture: pb.Architecture_ARCHITECTURE_ARM64,
			LogicalCpuCores: 4, MemoryMib: 4096,
			SupportedCommands: []*pb.CommandWorkspace{{CommandId: "sum", WorkspaceId: "demo"}},
		},
		Availability: pb.Availability_AVAILABILITY_READY,
	})
	must(t, err)

	_, err = owner.DeployService(ctx, "svc-fail-idle", client.DeployServiceRequest{
		Alias: "demo-api", ProfileID: "service-demo", DeviceID: wIdleID,
		CPUCores: 1, MemoryMiB: 64, RestartPolicy: "always",
	})
	assertAPIStatus(t, err, 409, "STATE_CONFLICT")

	// 2. ON_DEMAND Worker refuses always-on service (restart_policy=always).
	wDemand, wDemandID := h.enrollWorker(t, "ondemand")
	_, err = wDemand.Heartbeat(ctx, &pb.HeartbeatRequest{
		Capabilities: &pb.Capabilities{
			Os: pb.OperatingSystem_OPERATING_SYSTEM_LINUX, Architecture: pb.Architecture_ARCHITECTURE_ARM64,
			LogicalCpuCores: 4, MemoryMib: 2048,
			SupportedCommands: []*pb.CommandWorkspace{{CommandId: "sum", WorkspaceId: "demo"}},
			Service:           testServiceCapabilities(pb.ServicePolicyMode_SERVICE_POLICY_MODE_ON_DEMAND, rev, digest, 2, 512, 19100, 19110),
		},
		Availability: pb.Availability_AVAILABILITY_READY,
	})
	must(t, err)
	_, err = owner.DeployService(ctx, "svc-fail-demand", client.DeployServiceRequest{
		Alias: "demo-api", ProfileID: "service-demo", DeviceID: wDemandID,
		CPUCores: 1, MemoryMiB: 64, RestartPolicy: "always",
	})
	assertAPIStatus(t, err, 409, "STATE_CONFLICT")

	// 3. ALWAYS_ON Worker (4 CPU, 2048 MiB) accepts demo-api (2 CPU, 1024 MiB) + secret-svc (1 CPU, 256 MiB).
	wSvc, wSvcID := h.enrollWorker(t, "alwayson")
	_, err = wSvc.Heartbeat(ctx, &pb.HeartbeatRequest{
		Capabilities: &pb.Capabilities{
			Os: pb.OperatingSystem_OPERATING_SYSTEM_LINUX, Architecture: pb.Architecture_ARCHITECTURE_ARM64,
			LogicalCpuCores: 4, MemoryMib: 2048,
			SupportedCommands: []*pb.CommandWorkspace{{CommandId: "sum", WorkspaceId: "demo"}},
			Service:           testServiceCapabilities(pb.ServicePolicyMode_SERVICE_POLICY_MODE_ALWAYS_ON, rev, digest, 3, 1536, 19100, 19105),
		},
		Availability: pb.Availability_AVAILABILITY_READY,
	})
	must(t, err)

	svc1, err := owner.DeployService(ctx, "svc-key-1", client.DeployServiceRequest{
		Alias: "demo-api", ProfileID: "service-demo", DeviceID: wSvcID,
		CPUCores: 2, MemoryMiB: 1024, RestartPolicy: "always",
	})
	must(t, err)
	equal(t, svc1.ServiceID, "SV1")
	equal(t, svc1.State, "PENDING")
	equal(t, svc1.Endpoint.Port, uint32(19100))

	// Idempotent replay & conflict.
	replay, err := owner.DeployService(ctx, "svc-key-1", client.DeployServiceRequest{
		Alias: "demo-api", ProfileID: "service-demo", DeviceID: wSvcID,
		CPUCores: 2, MemoryMiB: 1024, RestartPolicy: "always",
	})
	must(t, err)
	equal(t, replay.ServiceID, "SV1")
	equal(t, *replay.Replayed, true)

	_, err = owner.DeployService(ctx, "svc-key-1", client.DeployServiceRequest{
		Alias: "demo-api", ProfileID: "service-demo", DeviceID: wSvcID,
		CPUCores: 1, MemoryMiB: 64, RestartPolicy: "always",
	})
	assertAPIStatus(t, err, 409, "IDEMPOTENCY_CONFLICT")

	// Alias collision with new key.
	_, err = owner.DeployService(ctx, "svc-key-dup-alias", client.DeployServiceRequest{
		Alias: "demo-api", ProfileID: "service-demo", DeviceID: wSvcID,
		CPUCores: 1, MemoryMiB: 64,
	})
	assertAPIStatus(t, err, 409, "STATE_CONFLICT")

	// Second service gets next free loopback port (19101), not allowlisted to agent.
	svc2, err := owner.DeployService(ctx, "svc-key-2", client.DeployServiceRequest{
		Alias: "secret-svc", ProfileID: "service-demo", DeviceID: wSvcID,
		CPUCores: 1, MemoryMiB: 256, RestartPolicy: "on-failure",
	})
	must(t, err)
	equal(t, svc2.Endpoint.Port, uint32(19101))

	// Worker syncs and reports HEALTHY for SV1.
	syncResp, err := wSvc.SyncServices(ctx, &pb.SyncServicesRequest{ServiceVersion: 1})
	must(t, err)
	equal(t, len(syncResp.Services), 2)
	ps := int32(200)
	pms := uint32(3)
	diag := "health probe passed"
	_, err = wSvc.ReportServiceStatus(ctx, &pb.ReportServiceStatusRequest{
		ServiceId: svc1.ServiceID, InstanceId: svc1.Instance.InstanceID, Generation: 1,
		State: pb.ServiceState_SERVICE_STATE_HEALTHY, LastProbeStatus: &ps, LastProbeMs: &pms, Diagnostic: &diag,
	})
	must(t, err)

	// 4. Capacity subtraction check:
	// wSvc has 4 CPU / 2048 MiB total; SV1 (2 CPU, 1024 MiB) + SV2 (1 CPU, 256 MiB) = 3 CPU / 1280 MiB reserved -> 1 CPU / 768 MiB available!
	// Submit over-budget job (2 CPU, 512 MiB) -> must remain QUEUED (NO_ELIGIBLE_JOB).
	_, raw := h.submitWithToken("tok-s13-owner", "over-budget-job", `{"command_id":"sum","arguments":["1","10"],"workspace_id":"demo","requirements":{"logical_cpu_cores":2,"memory_mib":512},"timeout_seconds":60}`)
	var overJob map[string]any
	must(t, json.Unmarshal(raw, &overJob))
	claimOver, err := wSvc.ClaimWork(ctx, &pb.ClaimWorkRequest{})
	must(t, err)
	if claimOver.GetOffer() != nil {
		t.Fatalf("scheduler overcommitted CPU! Offered %s despite 3/4 CPU reserved by services", claimOver.GetOffer().GetAttempt().GetJobId())
	}
	equal(t, claimOver.GetNoWork().GetReason(), pb.NoWorkReason_NO_WORK_REASON_NO_ELIGIBLE_JOB)

	// Verify GET /v1/devices reports reserved and available capacity accurately.
	statusCode, devBody := h.httpDo("GET", "/v1/devices", "tok-s13-owner", "", nil)
	equal(t, statusCode, 200)
	var devList struct {
		Devices []map[string]any `json:"devices"`
	}
	must(t, json.Unmarshal(devBody, &devList))
	foundDev := false
	for _, d := range devList.Devices {
		if d["device_id"] == wSvcID {
			foundDev = true
			equal(t, int(d["reserved_service_cpu_cores"].(float64)), 3)
			equal(t, int(d["reserved_service_memory_mib"].(float64)), 1280)
			equal(t, int(d["available_cpu_cores"].(float64)), 1)
			equal(t, int(d["available_memory_mib"].(float64)), 768)
		}
	}
	if !foundDev {
		t.Fatal("missing wSvc in /v1/devices")
	}

	// Submit fitting job (1 CPU, 256 MiB) -> must be claimed by wSvc immediately!
	_, raw = h.submitWithToken("tok-s13-owner", "fit-job", `{"command_id":"sum","arguments":["1","5"],"workspace_id":"demo","requirements":{"logical_cpu_cores":1,"memory_mib":256},"timeout_seconds":60}`)
	var fitJob map[string]any
	must(t, json.Unmarshal(raw, &fitJob))
	claimFit, err := wSvc.ClaimWork(ctx, &pb.ClaimWorkRequest{})
	must(t, err)
	if claimFit.GetOffer() == nil || claimFit.GetOffer().GetAttempt().GetJobId() != fitJob["job_id"] {
		t.Fatalf("expected fitting job %v to be offered, got %+v", fitJob["job_id"], claimFit)
	}

	// 5. Delegated agent allowlist & forbidden mutation checks.
	agentSvcs, err := agent.ListServices(ctx, "")
	must(t, err)
	equal(t, len(agentSvcs), 1)
	equal(t, agentSvcs[0].Alias, "demo-api")
	equal(t, agentSvcs[0].State, "HEALTHY")

	_, err = agent.GetService(ctx, svc2.ServiceID)
	assertAPIStatus(t, err, 404, "NOT_FOUND")
	_, err = agent.ListServiceEvents(ctx, svc2.ServiceID, 10)
	assertAPIStatus(t, err, 404, "NOT_FOUND")
	_, err = agent.DeployService(ctx, "agent-bad-deploy", client.DeployServiceRequest{Alias: "x", ProfileID: "service-demo"})
	assertAPIStatus(t, err, 403, "FORBIDDEN")
	_, err = agent.StopService(ctx, svc1.ServiceID, "agent-bad-stop")
	assertAPIStatus(t, err, 403, "FORBIDDEN")
	_, err = agent.StartService(ctx, svc1.ServiceID, "agent-bad-start")
	assertAPIStatus(t, err, 403, "FORBIDDEN")

	// 6. Stale Worker heartbeat reconciles SV1 to LOST (excluded from HEALTHY list).
	_, err = h.db.Exec(ctx, "UPDATE devices SET heartbeat = clock_timestamp() - interval '30 seconds' WHERE id = $1", mustParseW(t, wSvcID))
	must(t, err)
	healthyAfterStale, err := owner.ListServices(ctx, "HEALTHY")
	must(t, err)
	equal(t, len(healthyAfterStale), 0)
	sv1Lost, err := owner.GetService(ctx, svc1.ServiceID)
	must(t, err)
	equal(t, sv1Lost.State, "LOST")

	// Events include LOST transition.
	events, err := owner.ListServiceEvents(ctx, svc1.ServiceID, 20)
	must(t, err)
	foundLost := false
	for _, ev := range events {
		if ev.EventType == "LOST" && ev.NewState == "LOST" {
			foundLost = true
		}
	}
	if !foundLost {
		t.Fatalf("expected LOST event in %+v", events)
	}

	// 7. Reconnect confirms STOPPED on SV1 -> frees 2 CPU / 1024 MiB -> over-budget job is now claimable!
	_, err = wSvc.Heartbeat(ctx, &pb.HeartbeatRequest{
		Capabilities: &pb.Capabilities{
			Os: pb.OperatingSystem_OPERATING_SYSTEM_LINUX, Architecture: pb.Architecture_ARCHITECTURE_ARM64,
			LogicalCpuCores: 4, MemoryMib: 2048,
			SupportedCommands: []*pb.CommandWorkspace{{CommandId: "sum", WorkspaceId: "demo"}},
			Service:           testServiceCapabilities(pb.ServicePolicyMode_SERVICE_POLICY_MODE_ALWAYS_ON, rev, digest, 3, 1536, 19100, 19105),
		},
		Availability: pb.Availability_AVAILABILITY_READY,
	})
	must(t, err)
	confirmed := true
	stopDiag := "emergency stop terminated local service"
	_, err = wSvc.ReportServiceStatus(ctx, &pb.ReportServiceStatusRequest{
		ServiceId: svc1.ServiceID, InstanceId: svc1.Instance.InstanceID, Generation: 1,
		State: pb.ServiceState_SERVICE_STATE_STOPPED, ConfirmedStopped: &confirmed, Diagnostic: &stopDiag,
	})
	must(t, err)
	// Also stop SV2 via owner API -> worker confirms STOPPED.
	stopAct, err := owner.StopService(ctx, svc2.ServiceID, "stop-sv2")
	must(t, err)
	equal(t, stopAct.DesiredState, "STOPPED")
	_, err = wSvc.ReportServiceStatus(ctx, &pb.ReportServiceStatusRequest{
		ServiceId: svc2.ServiceID, InstanceId: svc2.Instance.InstanceID, Generation: 1,
		State: pb.ServiceState_SERVICE_STATE_STOPPED, ConfirmedStopped: &confirmed, Diagnostic: &stopDiag,
	})
	must(t, err)

	// Audit log contains service.deploy, service.lost, service.stopped, service.stop.
	auditCode, auditRaw := h.httpDo("GET", "/v1/audit-events?limit=50", "tok-s13-owner", "", nil)
	equal(t, auditCode, 200)
	var auditResp struct {
		Events []map[string]any `json:"events"`
	}
	must(t, json.Unmarshal(auditRaw, &auditResp))
	seenActions := map[string]bool{}
	for _, ev := range auditResp.Events {
		seenActions[ev["action"].(string)] = true
	}
	for _, want := range []string{"service.deploy", "service.lost", "service.stopped", "service.stop"} {
		if !seenActions[want] {
			t.Fatalf("missing audit event %q in %+v", want, seenActions)
		}
	}
}

func mustParseW(t *testing.T, id string) int64 {
	t.Helper()
	var n int64
	_, err := fmt.Sscanf(id, "W%d", &n)
	must(t, err)
	return n
}

func (h *harness) submitWithToken(tok, key, body string) (int, []byte) {
	return h.httpDo("POST", "/v1/jobs", tok, key, []byte(body))
}

func (h *harness) httpDo(method, path, tok, key string, body []byte) (int, []byte) {
	h.t.Helper()
	status, parsed, _ := h.request(method, path, tok, key, string(body))
	data, _ := json.Marshal(parsed)
	return status, data
}

func TestStep13SchemaUpgradeFrom1To8(t *testing.T) {
	base := os.Getenv("FABRIC_TEST_DATABASE_URL")
	if base == "" {
		t.Skip("FABRIC_TEST_DATABASE_URL required")
	}
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, base)
	must(t, err)
	defer admin.Close(ctx)

	for _, startVer := range []int{1, 7} {
		t.Run(fmt.Sprintf("schema_%d_to_8", startVer), func(t *testing.T) {
			schema := fmt.Sprintf("fabric_s13_mig_%d_%d", startVer, time.Now().UnixNano())
			_, err := admin.Exec(ctx, "CREATE SCHEMA "+schema)
			must(t, err)
			defer func() { _, _ = admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE") }()

			u, err := url.Parse(base)
			must(t, err)
			q := u.Query()
			q.Set("search_path", schema)
			u.RawQuery = q.Encode()
			dsn := u.String()

			conn, err := pgx.Connect(ctx, dsn)
			must(t, err)
			defer conn.Close(ctx)

			_, err = conn.Exec(ctx, "CREATE TABLE fabric_schema (version integer PRIMARY KEY)")
			must(t, err)
			for v := 1; v <= startVer; v++ {
				sqlBytes, rerr := os.ReadFile(fmt.Sprintf("../../internal/store/%03d.sql", v))
				must(t, rerr)
				_, err = conn.Exec(ctx, string(sqlBytes))
				must(t, err)
				_, err = conn.Exec(ctx, "INSERT INTO fabric_schema VALUES ($1)", v)
				must(t, err)
			}
			_, err = conn.Exec(ctx, "INSERT INTO devices(id,owner,name,fingerprint,expires) VALUES(nextval('worker_ids'),'owner','legacy',decode('01','hex'),clock_timestamp()+interval '1 day')")
			must(t, err)

			st, err := store.Open(ctx, dsn)
			must(t, err)
			defer st.Close()

			var maxVer int
			must(t, conn.QueryRow(ctx, "SELECT max(version) FROM fabric_schema").Scan(&maxVer))
			equal(t, maxVer, 9)

			var devCount int
			must(t, conn.QueryRow(ctx, "SELECT count(*) FROM devices").Scan(&devCount))
			equal(t, devCount, 1)

			for _, idx := range []string{"idx_service_instances_live_service", "idx_service_instances_live_port", "idx_service_health_events_service"} {
				var exists bool
				must(t, conn.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM pg_indexes WHERE schemaname=$1 AND indexname=$2)", schema, idx).Scan(&exists))
				if !exists {
					t.Fatalf("missing index %s after %d->8 migration", idx, startVer)
				}
			}
			var hasDispatchedAt bool
			must(t, conn.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=$1 AND table_name='service_instances' AND column_name='dispatched_at')", schema).Scan(&hasDispatchedAt))
			if !hasDispatchedAt {
				t.Fatalf("missing dispatched_at column after %d->8 migration", startVer)
			}
		})
	}
}
