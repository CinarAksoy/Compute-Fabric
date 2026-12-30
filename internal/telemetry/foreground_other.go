//go:build !windows

package telemetry

func foregroundApp() (string, bool) { return "", false }
