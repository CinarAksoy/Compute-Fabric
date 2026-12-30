//go:build windows

package telemetry

import (
	"path/filepath"
	"strings"
	"unsafe"

	"golang.org/x/sys/windows"
)

// Privacy boundary: this file queries strictly the foreground window's owning
// process executable basename via QueryFullProcessImageNameW. It intentionally
// never reads window titles, hooks input, inspects the clipboard, or captures
// screen pixels.
var (
	fgWindowProc = user32.NewProc("GetForegroundWindow")
	fgPIDProc    = user32.NewProc("GetWindowThreadProcessId")
)

func foregroundApp() (string, bool) {
	hwnd, _, _ := fgWindowProc.Call()
	if hwnd == 0 {
		return "", false
	}
	var pid uint32
	fgPIDProc.Call(hwnd, uintptr(unsafe.Pointer(&pid)))
	if pid == 0 {
		return "", false
	}
	h, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, pid)
	if err != nil {
		return "", false
	}
	defer windows.CloseHandle(h)

	buf := make([]uint16, 1024)
	size := uint32(len(buf))
	if err := windows.QueryFullProcessImageName(h, 0, &buf[0], &size); err != nil || size == 0 {
		return "", false
	}
	full := windows.UTF16ToString(buf[:size])
	base := strings.ToLower(strings.TrimSpace(filepath.Base(full)))
	if base == "" || base == "." || strings.ContainsAny(base, `/\`) {
		return "", false
	}
	return base, true
}
