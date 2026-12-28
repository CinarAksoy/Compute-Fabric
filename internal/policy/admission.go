package policy

import (
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
)

func Availability(connected, stopped, ready, busy bool, c *pb.Capabilities) pb.Availability {
	if !connected || stopped || !ready || c == nil || c.LogicalCpuCores < 1 || c.MemoryMib < 64 || len(c.SupportedCommands) == 0 {
		return pb.Availability_AVAILABILITY_BLOCKED
	}
	if busy {
		return pb.Availability_AVAILABILITY_BUSY
	}
	return pb.Availability_AVAILABILITY_READY
}
func Matches(job *pb.JobSpec, c *pb.Capabilities, selected string) bool {
	if job == nil || (job.CommandId == "gpu_demo" && selected == "") {
		return false
	}
	_, ok := scheduler.SelectDevice(job, c, c.GetGpu().GetVersion(), 0, selected)
	return ok
}
