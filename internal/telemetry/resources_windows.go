package telemetry

import (
	"runtime"
	"unsafe"

	"golang.org/x/sys/windows"
)

type memoryStatus struct {
	Length, Load                                                                                         uint32
	TotalPhys, AvailPhys, TotalPageFile, AvailPageFile, TotalVirtual, AvailVirtual, AvailExtendedVirtual uint64
}

var memoryStatusProc = windows.NewLazySystemDLL("kernel32.dll").NewProc("GlobalMemoryStatusEx")

func resources() (uint32, uint32) {
	var status memoryStatus
	status.Length = uint32(unsafe.Sizeof(status))
	ok, _, _ := memoryStatusProc.Call(uintptr(unsafe.Pointer(&status)))
	if ok == 0 {
		return 0, 0
	}
	return uint32(min(runtime.NumCPU(), 64)), uint32(min(status.AvailPhys/(1<<20), 1048576))
}
