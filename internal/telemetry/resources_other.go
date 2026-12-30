//go:build !windows && !linux

package telemetry

func resources() (uint32, uint32) { return 0, 0 }
