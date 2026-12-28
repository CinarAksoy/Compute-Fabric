package policy

import (
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
)

func Availability(connected, stopped, ready, busy bool, c *pb.Capabilities) pb.Availability {
	if !connected || stopped || !ready || c == nil || c.LogicalCpuCores < 1 || c.MemoryMib < 64 || len(c.SupportedCommands) != 1 {
		return pb.Availability_AVAILABILITY_BLOCKED
	}
	if busy {
		return pb.Availability_AVAILABILITY_BUSY
	}
	return pb.Availability_AVAILABILITY_READY
}
func Matches(job *pb.JobSpec, c *pb.Capabilities) bool {
	if job == nil || c == nil || job.Requirements == nil || job.CommandId != "sum" || job.WorkspaceId != "demo" || len(c.SupportedCommands) != 1 {
		return false
	}
	r := job.Requirements
	return r.LogicalCpuCores > 0 && r.MemoryMib > 0 && r.LogicalCpuCores <= c.LogicalCpuCores && r.MemoryMib <= c.MemoryMib && (r.Os == pb.OperatingSystem_OPERATING_SYSTEM_ANY || r.Os == c.Os) && (r.Architecture == pb.Architecture_ARCHITECTURE_ANY || r.Architecture == c.Architecture)
}
