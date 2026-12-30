package scheduler

import (
	"testing"
	"time"

	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
)

func TestStep19IDAndStorageModeHelpers(t *testing.T) {
	if id, err := ParseCheckpointUploadID("CU1"); err != nil || id != 1 {
		t.Fatalf("ParseCheckpointUploadID(CU1) = (%d, %v), want (1, nil)", id, err)
	}
	if _, err := ParseCheckpointUploadID("CU0"); err == nil {
		t.Fatalf("ParseCheckpointUploadID(CU0) expected error")
	}
	if _, err := ParseCheckpointUploadID("C1"); err == nil {
		t.Fatalf("ParseCheckpointUploadID(C1) expected error")
	}
	if id, err := ParseReplayID("EV42"); err != nil || id != 42 {
		t.Fatalf("ParseReplayID(EV42) = (%d, %v), want (42, nil)", id, err)
	}
	if _, err := ParseReplayID("EV0"); err == nil {
		t.Fatalf("ParseReplayID(EV0) expected error")
	}
	if got := CheckpointStorageMode(pb.CheckpointStorageMode_CHECKPOINT_STORAGE_MODE_LOCAL_ONLY); got != "LOCAL_ONLY" {
		t.Fatalf("CheckpointStorageMode(LOCAL_ONLY) = %q", got)
	}
	if got := CheckpointStorageMode(pb.CheckpointStorageMode_CHECKPOINT_STORAGE_MODE_DURABLE_CONTROLLER); got != "DURABLE_CONTROLLER" {
		t.Fatalf("CheckpointStorageMode(DURABLE_CONTROLLER) = %q", got)
	}
	if got := ParseCheckpointStorageMode("LOCAL_ONLY"); got != pb.CheckpointStorageMode_CHECKPOINT_STORAGE_MODE_LOCAL_ONLY {
		t.Fatalf("ParseCheckpointStorageMode(LOCAL_ONLY) = %v", got)
	}
	if got := ParseCheckpointStorageMode("DURABLE_CONTROLLER"); got != pb.CheckpointStorageMode_CHECKPOINT_STORAGE_MODE_DURABLE_CONTROLLER {
		t.Fatalf("ParseCheckpointStorageMode(DURABLE_CONTROLLER) = %v", got)
	}
	if got := ParseCheckpointStorageMode("INVALID"); got != pb.CheckpointStorageMode_CHECKPOINT_STORAGE_MODE_UNSPECIFIED {
		t.Fatalf("ParseCheckpointStorageMode(INVALID) = %v", got)
	}
}

func TestStep19HeartbeatAndBatchMigrationGating(t *testing.T) {
	makeCaps := func(cpVer uint32) *pb.Capabilities {
		return &pb.Capabilities{
			Os:              pb.OperatingSystem_OPERATING_SYSTEM_LINUX,
			Architecture:    pb.Architecture_ARCHITECTURE_ARM64,
			LogicalCpuCores: 4,
			MemoryMib:       4096,
			SupportedCommands: []*pb.CommandWorkspace{
				{CommandId: "batch", WorkspaceId: "demo"},
			},
			Checkpoint: &pb.CheckpointCapabilities{
				Version:        cpVer,
				FormatVersion:  CheckpointFormatVersion,
				RuntimeVersion: CheckpointRuntimeVersion,
			},
		}
	}

	// ValidateHeartbeat accepts checkpoint version 1 and 2, rejects 0 and 3.
	for _, ver := range []uint32{1, 2} {
		if err := ValidateHeartbeat(&pb.HeartbeatRequest{
			Capabilities: makeCaps(ver),
			Availability: pb.Availability_AVAILABILITY_READY,
		}); err != nil {
			t.Fatalf("ValidateHeartbeat(checkpoint v%d) unexpected error: %v", ver, err)
		}
	}
	for _, ver := range []uint32{0, 3} {
		if err := ValidateHeartbeat(&pb.HeartbeatRequest{
			Capabilities: makeCaps(ver),
			Availability: pb.Availability_AVAILABILITY_READY,
		}); err == nil {
			t.Fatalf("ValidateHeartbeat(checkpoint v%d) expected error", ver)
		}
	}

	legacySpec := Spec{
		Command:      "batch",
		Arguments:    []string{"1000"},
		Workspace:    "demo",
		Requirements: Requirements{CPU: 1, Memory: 64, OS: "ANY", Arch: "ANY"},
		Timeout:      300,
		Retry:        Retry{Max: 1},
		Checkpoint:   &CheckpointPolicy{Version: 1, FormatVersion: 1, RuntimeVersion: 1},
	}
	if legacySpec.Proto().GetCheckpointPolicy().Migratable != nil {
		t.Fatalf("legacySpec.Proto() should omit Migratable")
	}

	migSpec := legacySpec
	migSpec.Checkpoint = &CheckpointPolicy{Version: 1, FormatVersion: 1, RuntimeVersion: 1, Migratable: true}
	if !migSpec.Proto().GetCheckpointPolicy().GetMigratable() {
		t.Fatalf("migSpec.Proto() should set Migratable=true")
	}

	v1Caps := makeCaps(1)
	v2Caps := makeCaps(2)

	// Non-migratable batch is claimable by both v1 and v2 Workers.
	if _, _, ok := SelectAssignment(legacySpec.Proto(), v1Caps, 0, 1, 0, 0, time.Second, ""); !ok {
		t.Fatalf("v1 worker should be able to claim non-migratable batch")
	}
	if _, _, ok := SelectAssignment(legacySpec.Proto(), v2Caps, 0, 2, 0, 0, time.Second, ""); !ok {
		t.Fatalf("v2 worker should be able to claim non-migratable batch")
	}

	// Migratable batch requires both claim checkpointVersion >= 2 and capability version >= 2.
	if _, _, ok := SelectAssignment(migSpec.Proto(), v1Caps, 0, 1, 0, 0, time.Second, ""); ok {
		t.Fatalf("v1 worker must NOT claim migratable batch")
	}
	if _, _, ok := SelectAssignment(migSpec.Proto(), v2Caps, 0, 1, 0, 0, time.Second, ""); ok {
		t.Fatalf("v2 worker claiming with checkpoint_version=1 must NOT claim migratable batch")
	}
	if _, _, ok := SelectAssignment(migSpec.Proto(), v1Caps, 0, 2, 0, 0, time.Second, ""); ok {
		t.Fatalf("v1 capability worker claiming with checkpoint_version=2 must NOT claim migratable batch")
	}
	if _, _, ok := SelectAssignment(migSpec.Proto(), v2Caps, 0, 2, 0, 0, time.Second, ""); !ok {
		t.Fatalf("v2 worker claiming with checkpoint_version=2 should claim migratable batch")
	}
}
