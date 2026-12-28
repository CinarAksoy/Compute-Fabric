//go:build !windows

package telemetry

import pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"

func ProbeNVIDIA() []*pb.GpuDevice { return nil }
