package telemetry

import (
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

var (
	user32           = windows.NewLazySystemDLL("user32.dll")
	lastInputProc    = user32.NewProc("GetLastInputInfo")
	openDesktopProc  = user32.NewProc("OpenInputDesktop")
	closeDesktopProc = user32.NewProc("CloseDesktop")
	desktopInfoProc  = user32.NewProc("GetUserObjectInformationW")
	activityTicks    = windows.NewLazySystemDLL("kernel32.dll").NewProc("GetTickCount64")
)

func SampleActivity() Activity {
	var session uint32
	if windows.ProcessIdToSessionId(windows.GetCurrentProcessId(), &session) != nil || session == 0 || session != windows.WTSGetActiveConsoleSessionId() {
		return Activity{}
	}
	var sessions *windows.WTS_SESSION_INFO
	var count uint32
	if windows.WTSEnumerateSessions(0, 0, 1, &sessions, &count) != nil || sessions == nil {
		return Activity{}
	}
	defer windows.WTSFreeMemory(uintptr(unsafe.Pointer(sessions)))
	active := false
	for _, s := range unsafe.Slice(sessions, count) {
		if s.SessionID == session && s.State == windows.WTSActive {
			active = true
		} else if s.SessionID != 0 && s.State != windows.WTSListen && s.State != windows.WTSDown && s.State != windows.WTSInit {
			return Activity{}
		}
	}
	if !active {
		return Activity{}
	}
	// The secure desktop is inaccessible (or has a name other than Default)
	// while the session is locked, switching users, or showing secure prompts.
	desktop, _, _ := openDesktopProc.Call(0, 0, 1) // DESKTOP_READOBJECTS
	if desktop == 0 {
		return Activity{}
	}
	defer closeDesktopProc.Call(desktop)
	var name [128]uint16
	var needed uint32
	ok, _, _ := desktopInfoProc.Call(desktop, 2, uintptr(unsafe.Pointer(&name[0])), uintptr(unsafe.Sizeof(name)), uintptr(unsafe.Pointer(&needed)))
	if ok == 0 || windows.UTF16ToString(name[:]) != "Default" {
		return Activity{}
	}
	var input struct{ Size, Tick uint32 }
	input.Size = uint32(unsafe.Sizeof(input))
	if ok, _, _ := lastInputProc.Call(uintptr(unsafe.Pointer(&input))); ok == 0 {
		return Activity{}
	}
	now, _, _ := activityTicks.Call()
	// GetLastInputInfo uses 32-bit ticks. A wrap is handled by subtraction;
	// future/unreasonably old samples are treated as unknown.
	elapsed := uint32(now) - input.Tick
	if elapsed > uint32((24*time.Hour)/time.Millisecond) || session != windows.WTSGetActiveConsoleSessionId() {
		return Activity{}
	}
	return Activity{Idle: time.Duration(elapsed) * time.Millisecond, Valid: true}
}
