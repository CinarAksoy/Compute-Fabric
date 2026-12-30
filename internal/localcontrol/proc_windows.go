//go:build windows

package localcontrol

import (
	"os"
	"strings"

	"golang.org/x/sys/windows"
)

const stillActive = 259

func samePath(a, b string) bool { return strings.EqualFold(a, b) }

// openReadShared opens a file with FILE_SHARE_DELETE so concurrent readers
// (tray, CLI, dashboard) never block atomic MoveFileEx replacements on Windows.
func openReadShared(path string) (*os.File, error) {
	p, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return nil, err
	}
	h, err := windows.CreateFile(
		p,
		windows.GENERIC_READ,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil,
		windows.OPEN_EXISTING,
		windows.FILE_ATTRIBUTE_NORMAL,
		0,
	)
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: path, Err: err}
	}
	return os.NewFile(uintptr(h), path), nil
}

// ProcessAlive reports whether pid refers to a currently running process accessible to this user.
func ProcessAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	h, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION|windows.SYNCHRONIZE, false, uint32(pid))
	if err != nil {
		return false
	}
	defer windows.CloseHandle(h)
	// WaitForSingleObject(0) distinguishes a running process from one that exited with code 259.
	if ev, werr := windows.WaitForSingleObject(h, 0); werr != nil || ev != uint32(windows.WAIT_TIMEOUT) {
		return false
	}
	var code uint32
	if err := windows.GetExitCodeProcess(h, &code); err != nil {
		return false
	}
	return code == stillActive
}
