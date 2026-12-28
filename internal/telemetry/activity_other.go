//go:build !windows

package telemetry

func SampleActivity() Activity { return Activity{} }
