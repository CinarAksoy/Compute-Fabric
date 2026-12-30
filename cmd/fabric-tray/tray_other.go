//go:build !windows

package main

import "errors"

func runTray(_ config) error {
	return errors.New("fabric-tray native system tray is currently supported on Windows only; use `worker status|pause|resume|stop|policy` on this platform")
}
