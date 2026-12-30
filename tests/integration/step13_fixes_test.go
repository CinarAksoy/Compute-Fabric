package integration

import (
	"context"
	"encoding/json"
	"math"
	"strings"
	"testing"

	"github.com/CinarAksoy/Compute-Fabric/internal/client"
	"github.com/CinarAksoy/Compute-Fabric/internal/execution"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestStep13ReviewFixesStoreAndHTTPBoundaries(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.addStep13Callers(t)

	owner := h.agentClient("tok-s13-owner")
	agent := h.agentClient("tok-s13-agent")

	digest := "sha256:5555555555555555555555555555555555555555555555555555555555555555"
	prof, err := execution.DefaultServiceDemoProfile("service-demo@"+digest, "", "ARM64")
	must(t, err)
	prof.MaxCPUCores = 4
	prof.MaxMemoryMiB = 2048
	rev, err := prof.Revision()
	must(t, err)

	// 1. Blocked job-capable Worker refuses placement; dedicated service-only Worker (1deca31) is accepted.
	wBlocked, wBlockedID := h.enrollWorker(t, "blocked-job-worker")
	_, err = wBlocked.Heartbeat(ctx, &pb.HeartbeatRequest{
		Capabilities: &pb.Capabilities{
			Os: pb.OperatingSystem_OPERATING_SYSTEM_LINUX, Architecture: pb.Architecture_ARCHITECTURE_ARM64,
			LogicalCpuCores: 4, MemoryMib: 4096,
			SupportedCommands: []*pb.CommandWorkspace{{CommandId: "sum", WorkspaceId: "demo"}},
			Service:           testServiceCapabilities(pb.ServicePolicyMode_SERVICE_POLICY_MODE_ALWAYS_ON, rev, digest, 2, 1024, 19200, 19210),
		},
		Availability: pb.Availability_AVAILABILITY_BLOCKED,
	})
	must(t, err)

	code, _ := h.httpDo("POST", "/v1/services", "tok-s13-owner", "k-blocked-dev", []byte(`{"alias":"demo-api","profile_id":"service-demo","device_id":"`+wBlockedID+`","cpu_cores":1,"memory_mib":64}`))
	equal(t, code, 409)

	// Invalid memory_mib (< 32) returns 400 INVALID_ARGUMENT, never 503.
	code, _ = h.httpDo("POST", "/v1/services", "tok-s13-owner", "k-bad-mem", []byte(`{"alias":"demo-api","profile_id":"service-demo","cpu_cores":1,"memory_mib":16}`))
	equal(t, code, 400)

	// Dedicated service-only Worker (LogicalCpuCores=0, SupportedCommands=nil, Availability=BLOCKED) is eligible.
	wSvcOnly, wSvcOnlyID := h.enrollWorker(t, "service-only-linux")
	_, err = wSvcOnly.Heartbeat(ctx, &pb.HeartbeatRequest{
		Capabilities: &pb.Capabilities{
			Os: pb.OperatingSystem_OPERATING_SYSTEM_LINUX, Architecture: pb.Architecture_ARCHITECTURE_ARM64,
			LogicalCpuCores: 0, MemoryMib: 0, SupportedCommands: nil,
			Service: testServiceCapabilities(pb.ServicePolicyMode_SERVICE_POLICY_MODE_ALWAYS_ON, rev, digest, 2, 1024, 19220, 19230),
		},
		Availability: pb.Availability_AVAILABILITY_BLOCKED,
	})
	must(t, err)

	svc, err := owner.DeployService(ctx, "k-deploy-svconly", client.DeployServiceRequest{
		Alias: "demo-api", ProfileID: "service-demo", DeviceID: wSvcOnlyID,
		CPUCores: 1, MemoryMiB: 64, RestartPolicy: "always",
	})
	must(t, err)
	equal(t, svc.State, "PENDING")

	// M3: once SyncServices hands the instance to the Worker, StopService must transition to STOPPING (not premature STOPPED).
	syncResp, err := wSvcOnly.SyncServices(ctx, &pb.SyncServicesRequest{ServiceVersion: 1})
	must(t, err)
	equal(t, len(syncResp.Services), 1)
	instID := syncResp.Services[0].InstanceId

	stoppedView, err := owner.StopService(ctx, svc.ServiceID, "k-stop-dispatched")
	must(t, err)
	equal(t, stoppedView.State, "STOPPING")

	// Minor: stale Worker status report (HEALTHY) cannot move a STOPPING instance out of STOPPING.
	_, err = wSvcOnly.ReportServiceStatus(ctx, &pb.ReportServiceStatusRequest{
		ServiceId: svc.ServiceID, InstanceId: instID, Generation: 1,
		State: pb.ServiceState_SERVICE_STATE_HEALTHY,
	})
	must(t, err)
	afterStale, err := owner.GetService(ctx, svc.ServiceID)
	must(t, err)
	equal(t, afterStale.State, "STOPPING")

	// Minor: out-of-range restart count / backoff returns InvalidArgument before DB write.
	_, err = wSvcOnly.ReportServiceStatus(ctx, &pb.ReportServiceStatusRequest{
		ServiceId: svc.ServiceID, InstanceId: instID, Generation: 1,
		State: pb.ServiceState_SERVICE_STATE_UNHEALTHY, RestartCount: math.MaxInt32 + 5,
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for oversized restart count, got %v", err)
	}

	// M6: Worker-sent diagnostic containing host paths is redacted on store and stripped completely for delegated callers.
	badDiag := `token unreadable at C:\Users\secret\svc.tok and /home/ubuntu/private/key.pem`
	confirmed := true
	_, err = wSvcOnly.ReportServiceStatus(ctx, &pb.ReportServiceStatusRequest{
		ServiceId: svc.ServiceID, InstanceId: instID, Generation: 1,
		State: pb.ServiceState_SERVICE_STATE_STOPPED, ConfirmedStopped: &confirmed,
		Diagnostic: &badDiag,
	})
	must(t, err)

	ownerView, err := owner.GetService(ctx, svc.ServiceID)
	must(t, err)
	if strings.Contains(ownerView.Instance.LastDiagnostic, "Users") || strings.Contains(ownerView.Instance.LastDiagnostic, "/home/ubuntu") {
		t.Fatalf("host path leaked into owner diagnostic: %q", ownerView.Instance.LastDiagnostic)
	}
	if !strings.Contains(ownerView.Instance.LastDiagnostic, "<path>") {
		t.Fatalf("expected <path> redaction marker, got %q", ownerView.Instance.LastDiagnostic)
	}

	// Delegated agent calling GET /v1/services/{id}, GET /v1/services, and GET /v1/services/{id}/events sees zero diagnostics.
	agentView, err := agent.GetService(ctx, svc.ServiceID)
	must(t, err)
	if agentView.Instance != nil && agentView.Instance.LastDiagnostic != "" {
		t.Fatalf("delegated GetService leaked diagnostic: %q", agentView.Instance.LastDiagnostic)
	}
	agentList, err := agent.ListServices(ctx, "")
	must(t, err)
	for _, item := range agentList {
		if item.Instance != nil && item.Instance.LastDiagnostic != "" {
			t.Fatalf("delegated ListServices leaked diagnostic: %q", item.Instance.LastDiagnostic)
		}
	}
	evCode, evRaw := h.httpDo("GET", "/v1/services/"+svc.ServiceID+"/events?limit=20", "tok-s13-agent", "", nil)
	equal(t, evCode, 200)
	var evResp struct {
		Events []struct {
			Diagnostic string `json:"diagnostic"`
		} `json:"events"`
	}
	must(t, json.Unmarshal(evRaw, &evResp))
	for _, ev := range evResp.Events {
		if ev.Diagnostic != "" {
			t.Fatalf("delegated /events leaked diagnostic: %q", ev.Diagnostic)
		}
	}

	// M7: Restart service on wSvcOnly, revoke wSvcOnly (marks LOST), then owner StopService resolves LOST -> STOPPED.
	restarted, err := owner.StartService(ctx, svc.ServiceID, "k-restart-for-lost")
	must(t, err)
	equal(t, restarted.State, "PENDING")
	_, err = h.db.Exec(ctx, "UPDATE devices SET revoked = true WHERE id = $1", mustParseW(t, wSvcOnlyID))
	must(t, err)

	lostView, err := owner.GetService(ctx, svc.ServiceID)
	must(t, err)
	equal(t, lostView.State, "LOST")

	resolved, err := owner.StopService(ctx, svc.ServiceID, "k-resolve-lost")
	must(t, err)
	equal(t, resolved.State, "STOPPED")

	// Bidirectional capacity check: running job reservation prevents overcommitting a host with a new service.
	wJobSvc, wJobSvcID := h.enrollWorker(t, "shared-host")
	_, err = wJobSvc.Heartbeat(ctx, &pb.HeartbeatRequest{
		Capabilities: &pb.Capabilities{
			Os: pb.OperatingSystem_OPERATING_SYSTEM_LINUX, Architecture: pb.Architecture_ARCHITECTURE_ARM64,
			LogicalCpuCores: 2, MemoryMib: 512,
			SupportedCommands: []*pb.CommandWorkspace{{CommandId: "sum", WorkspaceId: "demo"}},
			Service:           testServiceCapabilities(pb.ServicePolicyMode_SERVICE_POLICY_MODE_ALWAYS_ON, rev, digest, 2, 512, 19240, 19250),
		},
		Availability: pb.Availability_AVAILABILITY_READY,
	})
	must(t, err)

	// Submit and accept a 2-CPU, 256-MiB sum job occupying wJobSvc's CPU capacity.
	jCode, _ := h.submitWithToken("tok-s13-owner", "k-job-2cpu", `{"command_id":"sum","workspace_id":"demo","arguments":["1","10"],"requirements":{"os":"LINUX","architecture":"ARM64","logical_cpu_cores":2,"memory_mib":256},"timeout_seconds":60}`)
	equal(t, jCode, 201)
	claim, err := wJobSvc.ClaimWork(ctx, &pb.ClaimWorkRequest{})
	must(t, err)
	if claim.GetOffer() == nil {
		t.Fatal("expected offer for 2-CPU job")
	}
	_, err = wJobSvc.AcceptAttempt(ctx, &pb.AcceptAttemptRequest{Attempt: claim.GetOffer().GetAttempt()})
	must(t, err)

	// Placing a 1-CPU service on wJobSvc now exceeds 2-CPU host headroom (2 - 2 = 0) and is rejected with 409.
	overCode, _ := h.httpDo("POST", "/v1/services", "tok-s13-owner", "k-overcommit-svc", []byte(`{"alias":"second-svc","profile_id":"service-demo","device_id":"`+wJobSvcID+`","cpu_cores":1,"memory_mib":64}`))
	equal(t, overCode, 409)
}
