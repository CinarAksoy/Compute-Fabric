package telemetry

import (
	"runtime"

	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
)

func Capabilities(configured bool) *pb.Capabilities {
	c := &pb.Capabilities{}
	switch runtime.GOOS {
	case "windows":
		c.Os = pb.OperatingSystem_OPERATING_SYSTEM_WINDOWS
	case "linux":
		c.Os = pb.OperatingSystem_OPERATING_SYSTEM_LINUX
	}
	switch runtime.GOARCH {
	case "amd64":
		c.Architecture = pb.Architecture_ARCHITECTURE_AMD64
	case "arm64":
		c.Architecture = pb.Architecture_ARCHITECTURE_ARM64
	}
	c.LogicalCpuCores, c.MemoryMib = resources()
	if configured {
		c.SupportedCommands = []*pb.CommandWorkspace{{CommandId: "sum", WorkspaceId: "demo"}}
	}
	return c
}
