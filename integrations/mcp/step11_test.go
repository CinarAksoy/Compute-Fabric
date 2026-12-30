package mcpserver

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func boolPtr(v bool) *bool { return &v }

func makeTestConfig(t *testing.T, controllerURL, caFile, tokenVal string, projects map[string]ProjectConfig) (*Config, string) {
	t.Helper()
	outer := t.TempDir()
	stateDir := filepath.Join(outer, "state")
	tokPath := filepath.Join(outer, "agent.token")
	if err := os.WriteFile(tokPath, []byte(tokenVal+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfgPath := filepath.Join(outer, "mcp.json")
	raw, err := json.Marshal(map[string]any{
		"controller_url":  controllerURL,
		"trusted_ca_file": caFile,
		"token_file":      tokPath,
		"state_dir":       stateDir,
		"projects":        projects,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfgPath, raw, 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(cfgPath)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	return cfg, cfgPath
}

func writeServerCAPEM(t *testing.T, srv *httptest.Server) string {
	t.Helper()
	cert := srv.Certificate()
	caPath := filepath.Join(t.TempDir(), "ca.pem")
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw})
	if err := os.WriteFile(caPath, pemBytes, 0600); err != nil {
		t.Fatal(err)
	}
	return caPath
}

func TestConfigProjectPreferencesAndDisabled(t *testing.T) {
	outer := t.TempDir()
	p1 := filepath.Join(outer, "p1")
	p2 := filepath.Join(outer, "p2")
	p3 := filepath.Join(outer, "p3")
	for _, d := range []string{p1, p2, p3} {
		if err := os.MkdirAll(d, 0700); err != nil {
			t.Fatal(err)
		}
	}
	caPath := writeTestCA(t, outer)
	cfg, _ := makeTestConfig(t, "https://127.0.0.1:18443", caPath, "tok-pref-123", map[string]ProjectConfig{
		"default-auto": {Root: p1},
		"remote-pref":  {Root: p2, Preference: PreferencePreferFabric},
		"local-only":   {Root: p3, Preference: PreferenceLocalOnly},
		"disabled-one": {Root: p3, Preference: PreferencePreferFabric, Disabled: true},
	})

	if got := cfg.Projects["default-auto"].Preference; got != PreferenceAuto {
		t.Fatalf("expected default preference auto, got %q", got)
	}
	if _, _, errDetail := cfg.AuthorizeRemoteProject("local-only"); errDetail == nil || errDetail.Code != "FORBIDDEN" {
		t.Fatalf("expected FORBIDDEN for local_only project, got %+v", errDetail)
	}
	if _, _, errDetail := cfg.AuthorizeRemoteProject("disabled-one"); errDetail == nil || errDetail.Code != "FORBIDDEN" {
		t.Fatalf("expected FORBIDDEN for disabled project, got %+v", errDetail)
	}
	if _, _, errDetail := cfg.AuthorizeRemoteProject("remote-pref"); errDetail != nil {
		t.Fatalf("expected remote-pref authorized, got %+v", errDetail)
	}

	// Reject unknown preference mode.
	badCfg := filepath.Join(outer, "bad-pref.json")
	tokPath := filepath.Join(outer, "tok2.txt")
	_ = os.WriteFile(tokPath, []byte("tok2\n"), 0600)
	b, _ := json.Marshal(map[string]any{
		"controller_url":  "https://127.0.0.1:18443",
		"trusted_ca_file": caPath,
		"token_file":      tokPath,
		"state_dir":       filepath.Join(outer, "s2"),
		"projects": map[string]any{
			"bad": map[string]any{"root": p1, "preference": "always_cloud"},
		},
	})
	_ = os.WriteFile(badCfg, b, 0600)
	if _, err := LoadConfig(badCfg); err == nil {
		t.Fatal("expected rejection of invalid project preference")
	}
}

func TestEvaluateRouteMatrix(t *testing.T) {
	outer := t.TempDir()
	projDir := filepath.Join(outer, "proj")
	if err := os.MkdirAll(projDir, 0700); err != nil {
		t.Fatal(err)
	}
	caPath := writeTestCA(t, outer)
	cfg, _ := makeTestConfig(t, "https://127.0.0.1:18443", caPath, "tok-matrix-123", map[string]ProjectConfig{
		"proj-auto":     {Root: projDir, Preference: PreferenceAuto},
		"proj-fabric":   {Root: projDir, Preference: PreferencePreferFabric},
		"proj-local":    {Root: projDir, Preference: PreferenceLocalOnly},
		"proj-disabled": {Root: projDir, Preference: PreferenceAuto, Disabled: true},
	})

	revA := strings.Repeat("a", 64)
	readyLinux := []DiscoveredProfileTarget{{
		DeviceID:           "W2",
		DisplayName:        "win-wsl-worker",
		Status:             "READY",
		RegistrationStatus: "ACTIVE",
		Availability:       "READY",
		Fresh:              true,
		HostOS:             "WINDOWS",
		HostArch:           "AMD64",
		ProfileID:          "go-test",
		ProfileVersion:     1,
		ProfileRevision:    revA,
		TargetOS:           "LINUX",
		TargetArch:         "AMD64",
		EffectiveMaxCPU:    2,
		EffectiveMaxMemMiB: 1024,
		EffectiveMaxSec:    120,
	}}
	busyLinux := []DiscoveredProfileTarget{{
		DeviceID:           "W2",
		Status:             "BUSY",
		RegistrationStatus: "ACTIVE",
		Availability:       "BUSY",
		Fresh:              true,
		SlotReserved:       true,
		ProfileID:          "go-test",
		ProfileVersion:     1,
		ProfileRevision:    revA,
		TargetOS:           "LINUX",
		TargetArch:         "AMD64",
		EffectiveMaxCPU:    2,
		EffectiveMaxMemMiB: 1024,
		EffectiveMaxSec:    120,
	}}
	staleWorker := []DiscoveredProfileTarget{{
		DeviceID:           "W2",
		Status:             "STALE",
		RegistrationStatus: "ACTIVE",
		Availability:       "BLOCKED",
		Fresh:              false,
	}}

	cases := []struct {
		name           string
		in             DiscoverProfilesInput
		targets        []DiscoveredProfileTarget
		wantRoute      string
		wantReasonCode string
		wantAction     string
		wantLocalCap   string
		wantPolicyAst  bool
	}{
		{
			name: "explicit local-only overrides prefer_fabric",
			in: DiscoverProfilesInput{
				ProjectAlias:      "proj-fabric",
				ExplicitLocalOnly: true,
				LocalOS:           "WINDOWS",
				LocalGoAvailable:  boolPtr(true),
			},
			targets:        readyLinux,
			wantRoute:      RouteLocal,
			wantReasonCode: "EXPLICIT_LOCAL_ONLY",
			wantAction:     ActionRunLocal,
			wantLocalCap:   LocalCapacitySufficient,
		},
		{
			name: "project local_only stays local",
			in: DiscoverProfilesInput{
				ProjectAlias:     "proj-local",
				RequiredOS:       "LINUX",
				LocalOS:          "WINDOWS",
				LocalGoAvailable: boolPtr(true),
			},
			targets:        readyLinux,
			wantRoute:      RouteLocal,
			wantReasonCode: "PROJECT_LOCAL_ONLY",
			wantAction:     ActionRunLocal,
			wantLocalCap:   LocalCapacityIncompatibleOS,
		},
		{
			name: "disabled project stays local",
			in: DiscoverProfilesInput{
				ProjectAlias:     "proj-disabled",
				LocalOS:          "WINDOWS",
				LocalGoAvailable: boolPtr(true),
			},
			targets:        readyLinux,
			wantRoute:      RouteLocal,
			wantReasonCode: "PROJECT_DISABLED",
			wantAction:     ActionRunLocal,
			wantLocalCap:   LocalCapacitySufficient,
		},
		{
			name: "unauthorized project blocked",
			in: DiscoverProfilesInput{
				ProjectAlias: "unknown-repo",
			},
			targets:        readyLinux,
			wantRoute:      RouteBlocked,
			wantReasonCode: "PROJECT_UNAUTHORIZED",
			wantAction:     ActionReportBlocker,
			wantLocalCap:   LocalCapacityUnknown,
		},
		{
			name: "documentation edit avoids snapshot or job",
			in: DiscoverProfilesInput{
				ProjectAlias: "proj-fabric",
				WorkloadKind: "docs",
			},
			targets:        readyLinux,
			wantRoute:      RouteNoOp,
			wantReasonCode: "DOCS_NO_TEST_WORK",
			wantAction:     ActionSkipTests,
			wantLocalCap:   LocalCapacityNotApplicable,
		},
		{
			name: "arbitrary shell workload unsupported",
			in: DiscoverProfilesInput{
				ProjectAlias: "proj-auto",
				WorkloadKind: "shell",
			},
			targets:        readyLinux,
			wantRoute:      RouteUnsupported,
			wantReasonCode: "UNSUPPORTED_WORKLOAD",
			wantAction:     ActionReportUnsupported,
			wantLocalCap:   LocalCapacityUnknown,
		},
		{
			name: "gpu workload unsupported in go-test release",
			in: DiscoverProfilesInput{
				ProjectAlias: "proj-auto",
				WorkloadKind: "gpu",
			},
			targets:        readyLinux,
			wantRoute:      RouteUnsupported,
			wantReasonCode: "UNSUPPORTED_WORKLOAD",
			wantAction:     ActionReportUnsupported,
			wantLocalCap:   LocalCapacityUnknown,
		},
		{
			name: "external services unsupported by offline profile",
			in: DiscoverProfilesInput{
				ProjectAlias:             "proj-auto",
				WorkloadKind:             "go-test",
				RequiresExternalServices: true,
			},
			targets:        readyLinux,
			wantRoute:      RouteUnsupported,
			wantReasonCode: "EXTERNAL_SERVICES_UNSUPPORTED",
			wantAction:     ActionReportUnsupported,
			wantLocalCap:   LocalCapacityUnknown,
		},
		{
			name: "small native test in auto mode prefers local",
			in: DiscoverProfilesInput{
				ProjectAlias:     "proj-auto",
				WorkloadKind:     "go-test",
				RequiredOS:       "ANY",
				LocalOS:          "WINDOWS",
				LocalArch:        "AMD64",
				LocalGoAvailable: boolPtr(true),
			},
			targets:        readyLinux,
			wantRoute:      RouteLocal,
			wantReasonCode: "LOCAL_SUFFICIENT_AUTO",
			wantAction:     ActionRunLocal,
			wantLocalCap:   LocalCapacitySufficient,
		},
		{
			name: "linux required on windows without local linux containers uses fabric",
			in: DiscoverProfilesInput{
				ProjectAlias:     "proj-auto",
				WorkloadKind:     "go-test",
				RequiredOS:       "LINUX",
				RequiredArch:     "AMD64",
				LocalOS:          "WINDOWS",
				LocalArch:        "AMD64",
				LocalGoAvailable: boolPtr(true),
			},
			targets:        readyLinux,
			wantRoute:      RouteFabric,
			wantReasonCode: "LINUX_TARGET_REQUIRED_FABRIC",
			wantAction:     ActionPrepareSnapshot,
			wantLocalCap:   LocalCapacityIncompatibleOS,
		},
		{
			name: "windows host offering local linux containers eligible locally in auto mode",
			in: DiscoverProfilesInput{
				ProjectAlias:         "proj-auto",
				WorkloadKind:         "go-test",
				RequiredOS:           "LINUX",
				LocalOS:              "WINDOWS",
				LocalGoAvailable:     boolPtr(true),
				LocalLinuxContainers: boolPtr(true),
			},
			targets:        readyLinux,
			wantRoute:      RouteLocal,
			wantReasonCode: "LOCAL_CONTAINERS_AVAILABLE",
			wantAction:     ActionRunLocal,
			wantLocalCap:   LocalCapacitySufficient,
		},
		{
			name: "missing local go uses fabric with insufficient local status",
			in: DiscoverProfilesInput{
				ProjectAlias:     "proj-auto",
				WorkloadKind:     "go-test",
				LocalOS:          "WINDOWS",
				LocalGoAvailable: boolPtr(false),
			},
			targets:        readyLinux,
			wantRoute:      RouteFabric,
			wantReasonCode: "LOCAL_TOOLCHAIN_MISSING_FABRIC_READY",
			wantAction:     ActionPrepareSnapshot,
			wantLocalCap:   LocalCapacityInsufficient,
		},
		{
			name: "prefer_fabric uses fabric even with local go and marks policy_assisted",
			in: DiscoverProfilesInput{
				ProjectAlias:     "proj-fabric",
				WorkloadKind:     "go-test",
				LocalOS:          "WINDOWS",
				LocalGoAvailable: boolPtr(true),
			},
			targets:        readyLinux,
			wantRoute:      RouteFabric,
			wantReasonCode: "POLICY_PREFER_FABRIC",
			wantAction:     ActionPrepareSnapshot,
			wantLocalCap:   LocalCapacitySufficient,
			wantPolicyAst:  true,
		},
		{
			name: "prefer_fabric falls back locally only when offline and local equivalent",
			in: DiscoverProfilesInput{
				ProjectAlias:     "proj-fabric",
				WorkloadKind:     "go-test",
				LocalOS:          "WINDOWS",
				LocalGoAvailable: boolPtr(true),
			},
			targets:        staleWorker,
			wantRoute:      RouteLocal,
			wantReasonCode: "FABRIC_UNAVAILABLE_LOCAL_FALLBACK",
			wantAction:     ActionRunLocal,
			wantLocalCap:   LocalCapacitySufficient,
		},
		{
			name: "linux required with busy single-slot worker returns wait",
			in: DiscoverProfilesInput{
				ProjectAlias:     "proj-auto",
				WorkloadKind:     "go-test",
				RequiredOS:       "LINUX",
				LocalOS:          "WINDOWS",
				LocalGoAvailable: boolPtr(true),
			},
			targets:        busyLinux,
			wantRoute:      RouteWait,
			wantReasonCode: "WORKER_BUSY",
			wantAction:     ActionWaitAndRefresh,
			wantLocalCap:   LocalCapacityIncompatibleOS,
		},
		{
			name: "linux required with stale worker blocks instead of non-equivalent local fallback",
			in: DiscoverProfilesInput{
				ProjectAlias:     "proj-auto",
				WorkloadKind:     "go-test",
				RequiredOS:       "LINUX",
				LocalOS:          "WINDOWS",
				LocalGoAvailable: boolPtr(true),
			},
			targets:        staleWorker,
			wantRoute:      RouteBlocked,
			wantReasonCode: "NO_COMPATIBLE_WORKER",
			wantAction:     ActionReportBlocker,
			wantLocalCap:   LocalCapacityIncompatibleOS,
		},
		{
			name: "requested cpu exceeds worker effective limit blocks",
			in: DiscoverProfilesInput{
				ProjectAlias:     "proj-auto",
				WorkloadKind:     "go-test",
				RequiredOS:       "LINUX",
				LocalOS:          "WINDOWS",
				LocalGoAvailable: boolPtr(true),
				CPUCores:         8,
			},
			targets:        readyLinux,
			wantRoute:      RouteBlocked,
			wantReasonCode: "LIMITS_EXCEED_PROFILE",
			wantAction:     ActionReportBlocker,
			wantLocalCap:   LocalCapacityIncompatibleOS,
		},
		{
			name: "unknown local capacity distinguished from insufficient on unconstrained auto",
			in: DiscoverProfilesInput{
				ProjectAlias: "proj-auto",
			},
			targets:        readyLinux,
			wantRoute:      RouteLocal,
			wantReasonCode: "LOCAL_CAPACITY_UNKNOWN_CHECK_LOCAL",
			wantAction:     ActionRunLocal,
			wantLocalCap:   LocalCapacityUnknown,
		},
		{
			name: "unknown local capacity with linux target recommends ready fabric worker",
			in: DiscoverProfilesInput{
				ProjectAlias: "proj-auto",
				TargetOS:     "LINUX",
			},
			targets:        readyLinux,
			wantRoute:      RouteFabric,
			wantReasonCode: "LOCAL_CAPACITY_UNKNOWN_FABRIC_READY",
			wantAction:     ActionPrepareSnapshot,
			wantLocalCap:   LocalCapacityUnknown,
		},
	}

	journal, err := OpenJournal(cfg.StateDir)
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := EvaluateRoute(cfg, tc.in, tc.targets, journal)
			if rec.Route != tc.wantRoute {
				t.Fatalf("route = %q, want %q (full=%+v)", rec.Route, tc.wantRoute, rec)
			}
			if rec.ReasonCode != tc.wantReasonCode {
				t.Fatalf("reason_code = %q, want %q (full=%+v)", rec.ReasonCode, tc.wantReasonCode, rec)
			}
			if rec.SuggestedNextAction != tc.wantAction {
				t.Fatalf("action = %q, want %q", rec.SuggestedNextAction, tc.wantAction)
			}
			if rec.LocalCapacityStatus != tc.wantLocalCap {
				t.Fatalf("local_capacity_status = %q, want %q", rec.LocalCapacityStatus, tc.wantLocalCap)
			}
			if rec.PolicyAssisted != tc.wantPolicyAst {
				t.Fatalf("policy_assisted = %v, want %v", rec.PolicyAssisted, tc.wantPolicyAst)
			}
			if strings.TrimSpace(rec.Reason) == "" {
				t.Fatal("expected non-empty human-readable reason")
			}
			if rec.MeasuredHistory != nil {
				t.Fatalf("expected nil measured_history on cold start, got %+v", rec.MeasuredHistory)
			}
		})
	}

	// Verify measured history is returned ONLY when comparable (same project, profile, revision, target).
	if err := journal.RecordPhaseTiming(PhaseTimingEntry{
		ProjectAlias:    "proj-auto",
		ProfileID:       "go-test",
		ProfileRevision: revA,
		TargetOS:        "LINUX",
		TargetArch:      "AMD64",
		DiscoveryMS:     25,
		SnapshotMS:      15,
		TransferMS:      40,
		QueueMS:         300,
		RuntimeMS:       1800,
		RetrievalMS:     30,
	}); err != nil {
		t.Fatal(err)
	}
	recComparable := EvaluateRoute(cfg, DiscoverProfilesInput{
		ProjectAlias:     "proj-auto",
		RequiredOS:       "LINUX",
		LocalOS:          "WINDOWS",
		LocalGoAvailable: boolPtr(true),
	}, readyLinux, journal)
	if recComparable.MeasuredHistory == nil || recComparable.MeasuredHistory.SampleCount != 1 || recComparable.MeasuredHistory.AvgRuntimeMS != 1800 {
		t.Fatalf("expected comparable measured history, got %+v", recComparable.MeasuredHistory)
	}

	// Different project should not reuse proj-auto's timing history.
	recOtherProj := EvaluateRoute(cfg, DiscoverProfilesInput{
		ProjectAlias:     "proj-fabric",
		RequiredOS:       "LINUX",
		LocalOS:          "WINDOWS",
		LocalGoAvailable: boolPtr(true),
	}, readyLinux, journal)
	if recOtherProj.MeasuredHistory != nil {
		t.Fatalf("expected nil measured history for different project, got %+v", recOtherProj.MeasuredHistory)
	}
}

func connectInMemoryMCP(t *testing.T, srv *Server) (*mcp.ClientSession, *mcp.InitializeResult) {
	t.Helper()
	ct, st := mcp.NewInMemoryTransports()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	srvDone := make(chan error, 1)
	go func() {
		srvDone <- srv.MCPServer().Run(ctx, st)
	}()
	cli := mcp.NewClient(&mcp.Implementation{Name: "step11-test-client", Version: "0.11.0"}, nil)
	sess, err := cli.Connect(ctx, ct, nil)
	if err != nil {
		t.Fatalf("in-memory MCP connect: %v", err)
	}
	t.Cleanup(func() {
		_ = sess.Close()
		cancel()
		<-srvDone
	})
	return sess, sess.InitializeResult()
}

func callInMemoryTool(t *testing.T, sess *mcp.ClientSession, name string, args map[string]any) (*mcp.CallToolResult, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	res, err := sess.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: args})
	if err != nil {
		t.Fatalf("CallTool %s: %v", name, err)
	}
	if len(res.Content) == 0 {
		t.Fatalf("CallTool %s returned empty content", name)
	}
	tc, ok := res.Content[0].(*mcp.TextContent)
	if !ok {
		t.Fatalf("CallTool %s expected TextContent", name)
	}
	return res, tc.Text
}

func TestMCPProtocolDiscoveryInstructionsAndBoundaries(t *testing.T) {
	revA := strings.Repeat("a", 64)
	var uploadCalls atomic.Int32
	var jobCalls atomic.Int32

	mockCtrl := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Request-Id", "req_mock_112")
		switch {
		case r.Method == "GET" && r.URL.Path == "/v1/devices":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"devices": []map[string]any{{
					"device_id":           "W2",
					"display_name":        "dev-wsl2",
					"registration_status": "ACTIVE",
					"availability":        "READY",
					"fresh":               true,
					"last_heartbeat_at":   time.Now().UTC().Format(time.RFC3339),
					"capabilities": map[string]any{
						"os":                "WINDOWS",
						"architecture":      "AMD64",
						"logical_cpu_cores": 8,
						"memory_mib":        16384,
						"container": map[string]any{
							"runtime": "DOCKER_WSL2",
							"profiles": []map[string]any{{
								"profile_id":          "go-test",
								"version":             1,
								"revision":            revA,
								"target_os":           "LINUX",
								"target_arch":         "AMD64",
								"image_digest":        "sha256:" + strings.Repeat("1", 64),
								"max_cpu_cores":       2,
								"max_memory_mib":      1024,
								"max_timeout_seconds": 120,
							}},
						},
					},
				}},
			})
		case strings.HasPrefix(r.URL.Path, "/v1/workspace-uploads"):
			uploadCalls.Add(1)
			w.WriteHeader(500)
		case strings.HasPrefix(r.URL.Path, "/v1/jobs"):
			jobCalls.Add(1)
			w.WriteHeader(500)
		default:
			w.WriteHeader(404)
		}
	}))
	defer mockCtrl.Close()

	caFile := writeServerCAPEM(t, mockCtrl)
	secretToken := "super-secret-step11-token-xyz"
	projRoot := t.TempDir()
	_ = os.WriteFile(filepath.Join(projRoot, "go.mod"), []byte("module example.com/t\n\ngo 1.24\n"), 0600)
	_ = os.WriteFile(filepath.Join(projRoot, "a_test.go"), []byte("package t\nimport \"testing\"\nfunc TestA(t *testing.T){}\n"), 0600)

	cfg, _ := makeTestConfig(t, mockCtrl.URL, caFile, secretToken, map[string]ProjectConfig{
		"linux-app":    {Root: projRoot, Preference: PreferenceAuto, ExtraExclusions: []string{"*.privkey"}},
		"pref-app":     {Root: projRoot, Preference: PreferencePreferFabric},
		"local-app":    {Root: projRoot, Preference: PreferenceLocalOnly},
		"disabled-app": {Root: projRoot, Preference: PreferenceAuto, Disabled: true},
	})
	srv, err := NewServer(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	sess, initRes := connectInMemoryMCP(t, srv)

	// 1. Initialization instructions present, safe, and free of paths/tokens/exclusions.
	instr := initRes.Instructions
	if instr == "" {
		t.Fatal("expected non-empty MCP ServerOptions.Instructions")
	}
	for _, mustContain := range []string{"go-test", "fabric_discover_profiles", "fabric_get_test_report", "linux-app (mode=auto)", "pref-app (mode=prefer_fabric)", "local-app (mode=local_only)", "disabled-app (mode=disabled)"} {
		if !strings.Contains(instr, mustContain) {
			t.Fatalf("instructions missing %q:\n%s", mustContain, instr)
		}
	}
	for _, mustNotContain := range []string{projRoot, secretToken, "*.privkey", cfg.StateDir, cfg.TokenFile} {
		if strings.Contains(instr, mustNotContain) {
			t.Fatalf("instructions leaked sensitive data %q:\n%s", mustNotContain, instr)
		}
	}

	// 2. Strictly 11 bounded tools with discoverable descriptions.
	list, err := sess.ListTools(context.Background(), &mcp.ListToolsParams{})
	if err != nil {
		t.Fatal(err)
	}
	if len(list.Tools) != 11 {
		t.Fatalf("expected strictly 11 tools, got %d", len(list.Tools))
	}
	descByName := map[string]string{}
	for _, tool := range list.Tools {
		descByName[tool.Name] = tool.Description
	}
	if !strings.Contains(descByName["fabric_discover_profiles"], "Read-only") || !strings.Contains(descByName["fabric_discover_profiles"], "go-test") {
		t.Fatalf("unexpected discover description: %q", descByName["fabric_discover_profiles"])
	}

	// 3. Discovery-only session creates ZERO uploads and ZERO jobs, returns bounded recommendation.
	res, text := callInMemoryTool(t, sess, "fabric_discover_profiles", map[string]any{
		"project_alias":      "linux-app",
		"workload_kind":      "go-test",
		"required_os":        "LINUX",
		"local_os":           "WINDOWS",
		"local_go_available": true,
	})
	if res.IsError {
		t.Fatalf("discovery failed: %s", text)
	}
	if len(text) > cfg.Limits.MaxResponseBytes {
		t.Fatalf("discovery response exceeded bound: %d", len(text))
	}
	if strings.Contains(text, projRoot) || strings.Contains(text, secretToken) {
		t.Fatalf("discovery output leaked path or secret: %s", text)
	}
	var out DiscoverProfilesOutput
	if err := json.Unmarshal([]byte(text), &out); err != nil {
		t.Fatal(err)
	}
	if out.Recommendation == nil || out.Recommendation.Route != RouteFabric || out.Recommendation.ReasonCode != "LINUX_TARGET_REQUIRED_FABRIC" {
		t.Fatalf("unexpected recommendation: %+v", out.Recommendation)
	}
	if len(out.Projects) != 4 || len(out.PermittedProjects) != 2 {
		t.Fatalf("expected 4 configured projects (2 remote-permitted), got projects=%+v permitted=%+v", out.Projects, out.PermittedProjects)
	}
	if uploadCalls.Load() != 0 || jobCalls.Load() != 0 {
		t.Fatalf("discovery-only session made writes: uploads=%d jobs=%d", uploadCalls.Load(), jobCalls.Load())
	}

	// 4. local_only and disabled projects are refused locally BEFORE touching Controller.
	for _, alias := range []string{"local-app", "disabled-app"} {
		rSnap, txtSnap := callInMemoryTool(t, sess, "fabric_prepare_snapshot", map[string]any{"project_alias": alias})
		if !rSnap.IsError {
			t.Fatalf("expected error preparing snapshot for %s", alias)
		}
		var errEnv ErrorResponse
		_ = json.Unmarshal([]byte(txtSnap), &errEnv)
		if errEnv.Error.Code != "FORBIDDEN" || errEnv.Error.Guidance != "do_not_retry" {
			t.Fatalf("unexpected error for %s snapshot: %+v", alias, errEnv)
		}
	}
	if uploadCalls.Load() != 0 || jobCalls.Load() != 0 {
		t.Fatalf("blocked projects still touched Controller: uploads=%d jobs=%d", uploadCalls.Load(), jobCalls.Load())
	}
}

func TestMCPErrorGuidanceAndRecoveryScenarios(t *testing.T) {
	revA := strings.Repeat("a", 64)
	revB := strings.Repeat("b", 64)
	digest := strings.Repeat("c", 64)

	var (
		workerMode        atomic.Int32 // 0=ready revA, 1=busy revA, 2=ready revB
		dropFirstSubmit   atomic.Bool
		submitHTTPCount   atomic.Int32
		submitMode        atomic.Int32 // 0=ok, 1=old-ctrl-forbidden, 2=requestable-approval, 3=unauthenticated
		committedSnapID   = "S1"
		uploadBeginCount  atomic.Int32
		approvalState     atomic.Value
		seenSubmitIdemKey atomic.Value
	)
	approvalState.Store("DENIED")
	dropFirstSubmit.Store(true)

	mockCtrl := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Request-Id", "req_step11_rec")

		switch {
		case r.Method == "GET" && r.URL.Path == "/v1/devices":
			mode := workerMode.Load()
			avail := "READY"
			rev := revA
			if mode == 1 {
				avail = "BUSY"
			} else if mode == 2 {
				rev = revB
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"devices": []map[string]any{{
					"device_id":           "W2",
					"display_name":        "worker-2",
					"registration_status": "ACTIVE",
					"availability":        avail,
					"slot_reserved":       avail == "BUSY",
					"fresh":               true,
					"last_heartbeat_at":   time.Now().UTC().Format(time.RFC3339),
					"capabilities": map[string]any{
						"os": "WINDOWS", "architecture": "AMD64", "logical_cpu_cores": 4, "memory_mib": 8192,
						"container": map[string]any{
							"runtime": "DOCKER_WSL2",
							"profiles": []map[string]any{{
								"profile_id": "go-test", "version": 1, "revision": rev,
								"target_os": "LINUX", "target_arch": "AMD64",
								"image_digest":  "sha256:" + strings.Repeat("2", 64),
								"max_cpu_cores": 2, "max_memory_mib": 1024, "max_timeout_seconds": 120,
							}},
						},
					},
				}},
			})
		case r.Method == "POST" && r.URL.Path == "/v1/workspace-uploads":
			uploadBeginCount.Add(1)
			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"session_id":        "U1",
				"state":             "OPEN",
				"manifest_digest":   req["manifest_digest"],
				"missing_blobs":     []any{},
				"reused_blob_count": 1,
				"reused_bytes":      32,
			})
		case r.Method == "POST" && r.URL.Path == "/v1/workspace-uploads/U1/commit":
			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"snapshot_id":     committedSnapID,
				"manifest_digest": req["manifest_digest"],
				"file_count":      2,
				"total_bytes":     64,
				"replayed":        false,
			})
		case r.Method == "GET" && r.URL.Path == "/v1/approvals/P7":
			st := approvalState.Load().(string)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"approval_id":      "P7",
				"state":            st,
				"operation":        "SUBMIT_GO_TEST",
				"project_alias":    "demo",
				"snapshot_id":      "S1",
				"manifest_digest":  digest,
				"profile_id":       "go-test",
				"profile_version":  1,
				"profile_revision": revA,
				"target_os":        "LINUX",
				"target_arch":      "AMD64",
				"cpu_cores":        2, "memory_mib": 1024, "timeout_seconds": 90,
				"submission_key": "k1",
				"decision_note":  "owner declined",
				"expires_at":     time.Now().Add(time.Minute).UTC().Format(time.RFC3339),
			})
		case r.Method == "POST" && r.URL.Path == "/v1/jobs":
			submitHTTPCount.Add(1)
			switch submitMode.Load() {
			case 1: // Older Step 9 Controller returning generic FORBIDDEN with guidance=request_approval
				w.WriteHeader(403)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"code":       "FORBIDDEN",
					"message":    "Required scope is missing.",
					"guidance":   "request_approval",
					"request_id": "req_old_ctrl",
				})
				return
			case 2: // Actionable APPROVAL_REQUIRED descriptor
				w.WriteHeader(403)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"code":       "APPROVAL_REQUIRED",
					"message":    "Owner approval required.",
					"guidance":   "request_approval",
					"request_id": "req_app_req",
					"approval_descriptor": map[string]any{
						"requestable":      true,
						"operation":        "SUBMIT_GO_TEST",
						"project_alias":    "demo",
						"snapshot_id":      "S1",
						"manifest_digest":  digest,
						"profile_id":       "go-test",
						"profile_version":  1,
						"profile_revision": revA,
						"target_os":        "LINUX",
						"target_arch":      "AMD64",
						"cpu_cores":        2,
						"memory_mib":       1024,
						"timeout_seconds":  90,
						"submission_key":   r.Header.Get("Idempotency-Key"),
					},
				})
				return
			case 3: // Expired/revoked credentials
				w.WriteHeader(401)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"code":       "UNAUTHENTICATED",
					"message":    "Valid credentials required.",
					"request_id": "req_unauth",
				})
				return
			}
			idem := r.Header.Get("Idempotency-Key")
			prev, hadPrev := seenSubmitIdemKey.Load().(string)
			seenSubmitIdemKey.Store(idem)
			if dropFirstSubmit.Load() {
				// Simulate lost submission acknowledgment after Controller committed the job!
				hj, ok := w.(http.Hijacker)
				if ok {
					conn, _, err := hj.Hijack()
					if err == nil {
						_ = conn.Close()
						return
					}
				}
			}
			replayed := hadPrev && prev == idem
			w.WriteHeader(201)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"job_id":   "J42",
				"replayed": replayed,
			})
		default:
			w.WriteHeader(404)
		}
	}))
	defer mockCtrl.Close()

	caFile := writeServerCAPEM(t, mockCtrl)
	projDir := t.TempDir()
	_ = os.WriteFile(filepath.Join(projDir, "go.mod"), []byte("module example.com/demo\n\ngo 1.24\n"), 0600)
	_ = os.WriteFile(filepath.Join(projDir, "d_test.go"), []byte("package demo\nimport \"testing\"\nfunc TestD(t *testing.T){}\n"), 0600)
	cfg, _ := makeTestConfig(t, mockCtrl.URL, caFile, "tok-rec-123", map[string]ProjectConfig{
		"demo": {Root: projDir, Preference: PreferenceAuto},
	})
	srv, err := NewServer(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	sess, _ := connectInMemoryMCP(t, srv)

	// 1. Stale discovery + availability change during capture preserves snapshot journal.
	_, snapTxt := callInMemoryTool(t, sess, "fabric_prepare_snapshot", map[string]any{
		"project_alias": "demo",
		"operation_id":  "op-snap-stable",
	})
	var snapOut PrepareSnapshotOutput
	_ = json.Unmarshal([]byte(snapTxt), &snapOut)
	if snapOut.SnapshotID != "S1" || uploadBeginCount.Load() != 1 {
		t.Fatalf("unexpected initial snapshot: %+v uploads=%d", snapOut, uploadBeginCount.Load())
	}

	// Worker becomes BUSY -> refreshed discovery reports WORKER_BUSY.
	workerMode.Store(1)
	_, discBusyTxt := callInMemoryTool(t, sess, "fabric_discover_profiles", map[string]any{
		"project_alias": "demo", "required_os": "LINUX", "local_os": "WINDOWS", "local_go_available": true,
	})
	var discBusy DiscoverProfilesOutput
	_ = json.Unmarshal([]byte(discBusyTxt), &discBusy)
	if discBusy.Recommendation.Route != RouteWait || discBusy.Recommendation.ReasonCode != "WORKER_BUSY" {
		t.Fatalf("expected WORKER_BUSY wait, got %+v", discBusy.Recommendation)
	}

	// Re-calling prepare_snapshot with same operation_id replays S1 with zero extra upload.
	_, snapReplayTxt := callInMemoryTool(t, sess, "fabric_prepare_snapshot", map[string]any{
		"project_alias": "demo",
		"operation_id":  "op-snap-stable",
	})
	var snapReplay PrepareSnapshotOutput
	_ = json.Unmarshal([]byte(snapReplayTxt), &snapReplay)
	if !snapReplay.Replayed || uploadBeginCount.Load() != 1 {
		t.Fatalf("expected replayed snapshot without re-upload, got %+v uploads=%d", snapReplay, uploadBeginCount.Load())
	}

	// 2. Older Controller returning FORBIDDEN + guidance=request_approval -> normalized to do_not_retry.
	workerMode.Store(2)
	submitMode.Store(1)
	rOld, txtOld := callInMemoryTool(t, sess, "fabric_submit_tests", map[string]any{
		"project_alias": "demo", "operation_id": "op-old-forbid",
		"snapshot_id": "S1", "manifest_digest": snapOut.ManifestDigest,
		"profile_id": "go-test", "profile_version": 1, "profile_revision": revB,
		"target_os": "LINUX", "target_arch": "AMD64",
	})
	if !rOld.IsError {
		t.Fatal("expected error for FORBIDDEN")
	}
	var oldEnv ErrorResponse
	_ = json.Unmarshal([]byte(txtOld), &oldEnv)
	if oldEnv.Error.Code != "FORBIDDEN" || oldEnv.Error.Guidance != "do_not_retry" {
		t.Fatalf("older Controller FORBIDDEN must normalize guidance to do_not_retry, got %+v", oldEnv.Error)
	}

	// 3. Actionable APPROVAL_REQUIRED preserves guidance=request_approval and descriptor.
	submitMode.Store(2)
	rReq, txtReq := callInMemoryTool(t, sess, "fabric_submit_tests", map[string]any{
		"project_alias": "demo", "operation_id": "op-req-app",
		"snapshot_id": "S1", "manifest_digest": snapOut.ManifestDigest,
		"profile_id": "go-test", "profile_version": 1, "profile_revision": revA,
		"target_os": "LINUX", "target_arch": "AMD64",
	})
	if !rReq.IsError {
		t.Fatal("expected APPROVAL_REQUIRED")
	}
	var reqEnv ErrorResponse
	_ = json.Unmarshal([]byte(txtReq), &reqEnv)
	if reqEnv.Error.Code != "APPROVAL_REQUIRED" || reqEnv.Error.Guidance != "request_approval" || reqEnv.Error.ApprovalDescriptor == nil {
		t.Fatalf("expected actionable APPROVAL_REQUIRED, got %+v", reqEnv.Error)
	}

	// 4. Denied approval recorded by get_approval cannot silently resubmit!
	_, appTxt := callInMemoryTool(t, sess, "fabric_get_approval", map[string]any{"approval_id": "P7"})
	var appOut GetApprovalOutput
	_ = json.Unmarshal([]byte(appTxt), &appOut)
	if appOut.State != "DENIED" {
		t.Fatalf("expected DENIED approval, got %+v", appOut)
	}
	beforeSubmits := submitHTTPCount.Load()
	submitMode.Store(0)
	rDenied, txtDenied := callInMemoryTool(t, sess, "fabric_submit_tests", map[string]any{
		"project_alias": "demo", "operation_id": "op-denied-try",
		"snapshot_id": "S1", "manifest_digest": snapOut.ManifestDigest,
		"profile_id": "go-test", "profile_version": 1, "profile_revision": revA,
		"target_os": "LINUX", "target_arch": "AMD64", "approval_id": "P7",
	})
	if !rDenied.IsError {
		t.Fatal("expected rejection of denied approval_id")
	}
	var deniedEnv ErrorResponse
	_ = json.Unmarshal([]byte(txtDenied), &deniedEnv)
	if deniedEnv.Error.Code != "STATE_CONFLICT" || deniedEnv.Error.Guidance != "do_not_retry" {
		t.Fatalf("expected STATE_CONFLICT/do_not_retry for denied approval, got %+v", deniedEnv.Error)
	}
	if submitHTTPCount.Load() != beforeSubmits {
		t.Fatal("denied approval should have been blocked locally before calling Controller")
	}

	// 5. Lost submission acknowledgment -> retry with same operation_id recovers J42 (replayed=true).
	rLost, txtLost := callInMemoryTool(t, sess, "fabric_submit_tests", map[string]any{
		"project_alias": "demo", "operation_id": "op-lost-ack",
		"snapshot_id": "S1", "manifest_digest": snapOut.ManifestDigest,
		"profile_id": "go-test", "profile_version": 1, "profile_revision": revB,
		"target_os": "LINUX", "target_arch": "AMD64",
	})
	if !rLost.IsError {
		t.Fatalf("expected UNAVAILABLE on dropped response, got %s", txtLost)
	}
	var lostEnv ErrorResponse
	_ = json.Unmarshal([]byte(txtLost), &lostEnv)
	if lostEnv.Error.Code != "UNAVAILABLE" || lostEnv.Error.Guidance != "retry_same_operation" {
		t.Fatalf("expected UNAVAILABLE/retry_same_operation, got %+v", lostEnv.Error)
	}
	dropFirstSubmit.Store(false)
	rRecover, txtRecover := callInMemoryTool(t, sess, "fabric_submit_tests", map[string]any{
		"project_alias": "demo", "operation_id": "op-lost-ack",
		"snapshot_id": "S1", "manifest_digest": snapOut.ManifestDigest,
		"profile_id": "go-test", "profile_version": 1, "profile_revision": revB,
		"target_os": "LINUX", "target_arch": "AMD64",
	})
	if rRecover.IsError {
		t.Fatalf("expected recovery of J42, got %s", txtRecover)
	}
	var recOut SubmitTestsOutput
	_ = json.Unmarshal([]byte(txtRecover), &recOut)
	if recOut.JobID != "J42" || !recOut.Replayed {
		t.Fatalf("expected J42 replayed=true, got %+v", recOut)
	}

	// 6. Changed snapshot under same operation_id rejected with IDEMPOTENCY_CONFLICT.
	otherDigestSum := sha256.Sum256([]byte("changed"))
	rChanged, txtChanged := callInMemoryTool(t, sess, "fabric_submit_tests", map[string]any{
		"project_alias": "demo", "operation_id": "op-lost-ack",
		"snapshot_id": "S2", "manifest_digest": hex.EncodeToString(otherDigestSum[:]),
		"profile_id": "go-test", "profile_version": 1, "profile_revision": revB,
		"target_os": "LINUX", "target_arch": "AMD64",
	})
	if !rChanged.IsError {
		t.Fatal("expected IDEMPOTENCY_CONFLICT for changed snapshot under same operation_id")
	}
	var chgEnv ErrorResponse
	_ = json.Unmarshal([]byte(txtChanged), &chgEnv)
	if chgEnv.Error.Code != "IDEMPOTENCY_CONFLICT" {
		t.Fatalf("expected IDEMPOTENCY_CONFLICT, got %+v", chgEnv.Error)
	}

	// 7. Expired/revoked credentials return UNAUTHENTICATED cleanly.
	submitMode.Store(3)
	rUnauth, txtUnauth := callInMemoryTool(t, sess, "fabric_submit_tests", map[string]any{
		"project_alias": "demo", "operation_id": "op-expired-tok",
		"snapshot_id": "S1", "manifest_digest": snapOut.ManifestDigest,
		"profile_id": "go-test", "profile_version": 1, "profile_revision": revB,
		"target_os": "LINUX", "target_arch": "AMD64",
	})
	if !rUnauth.IsError {
		t.Fatal("expected UNAUTHENTICATED")
	}
	var unauthEnv ErrorResponse
	_ = json.Unmarshal([]byte(txtUnauth), &unauthEnv)
	if unauthEnv.Error.Code != "UNAUTHENTICATED" || unauthEnv.Error.Guidance != "do_not_retry" {
		t.Fatalf("expected UNAUTHENTICATED/do_not_retry, got %+v", unauthEnv.Error)
	}
}
