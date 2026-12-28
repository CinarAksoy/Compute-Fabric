package telemetry

import (
	"fmt"
	"runtime"
	"strings"
	"unsafe"

	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"golang.org/x/sys/windows"
)

var nvml = windows.NewLazySystemDLL("nvml.dll")
var cuda = windows.NewLazySystemDLL("nvcuda.dll")

//go:uintptrescapes
func vendorCall(lib *windows.LazyDLL, name string, args ...uintptr) (uintptr, bool) {
	proc := lib.NewProc(name)
	if proc.Find() != nil {
		return 0, false
	}
	code, _, _ := proc.Call(args...)
	return code, true
}

//go:uintptrescapes
func nvmlOK(name string, args ...uintptr) bool {
	code, found := vendorCall(nvml, name, args...)
	return found && code == 0
}

func ProbeNVIDIA() []*pb.GpuDevice {
	if runtime.GOARCH != "amd64" || !nvmlOK("nvmlInit_v2") {
		return nil
	}
	defer nvmlOK("nvmlShutdown")
	if code, found := vendorCall(cuda, "cuInit", 0); !found || code != 0 {
		return nil
	}
	var driver uint32
	if code, found := vendorCall(cuda, "cuDriverGetVersion", uintptr(unsafe.Pointer(&driver))); !found || code != 0 || driver < scheduler.MinGPUDriver || driver > 999999 {
		return nil
	}
	accessible := cudaUUIDs()
	if len(accessible) == 0 {
		return nil
	}
	var count uint32
	if !nvmlOK("nvmlDeviceGetCount_v2", uintptr(unsafe.Pointer(&count))) || count > 16 {
		return nil
	}
	var devices []*pb.GpuDevice
	for i := uint32(0); i < count; i++ {
		var handle uintptr
		if !nvmlOK("nvmlDeviceGetHandleByIndex_v2", uintptr(i), uintptr(unsafe.Pointer(&handle))) {
			continue
		}
		var uuid [96]byte
		var major, minor int32
		var mem struct{ Total, Free, Used uint64 }
		if !nvmlOK("nvmlDeviceGetUUID", handle, uintptr(unsafe.Pointer(&uuid[0])), uintptr(len(uuid))) ||
			!nvmlOK("nvmlDeviceGetCudaComputeCapability", handle, uintptr(unsafe.Pointer(&major)), uintptr(unsafe.Pointer(&minor))) || major < 5 ||
			!nvmlOK("nvmlDeviceGetMemoryInfo", handle, uintptr(unsafe.Pointer(&mem))) || mem.Total < (1<<20) || mem.Free > mem.Total || mem.Total/(1<<20) > scheduler.MaxMemoryMiB {
			continue
		}
		id := "GPU-" + strings.ToLower(strings.TrimPrefix(windows.ByteSliceToString(uuid[:]), "GPU-"))
		if !scheduler.ValidGPUId(id) || !accessible[id] {
			continue
		}
		free := uint32(mem.Free / (1 << 20))
		devices = append(devices, &pb.GpuDevice{Id: id, Runtime: scheduler.GPURuntime, TotalVramMib: uint32(mem.Total / (1 << 20)), FreeVramMib: free, AvailableVramMib: free - min(free, GPUReserveMiB), CudaDriverVersion: driver, ProcessMemoryQueryAvailable: processMemoryAvailable(handle)})
	}
	return devices
}

func cudaUUIDs() map[string]bool {
	ids := map[string]bool{}
	var count int32
	if code, found := vendorCall(cuda, "cuDeviceGetCount", uintptr(unsafe.Pointer(&count))); !found || code != 0 || count < 1 || count > 16 {
		return ids
	}
	uuidProc := "cuDeviceGetUuid_v2"
	if cuda.NewProc(uuidProc).Find() != nil {
		uuidProc = "cuDeviceGetUuid"
	}
	for i := int32(0); i < count; i++ {
		var device int32
		if code, found := vendorCall(cuda, "cuDeviceGet", uintptr(unsafe.Pointer(&device)), uintptr(i)); !found || code != 0 {
			continue
		}
		var uuid [16]byte
		if code, found := vendorCall(cuda, uuidProc, uintptr(unsafe.Pointer(&uuid[0])), uintptr(device)); !found || code != 0 {
			continue
		}
		ids[fmt.Sprintf("GPU-%x-%x-%x-%x-%x", uuid[:4], uuid[4:6], uuid[6:8], uuid[8:10], uuid[10:])] = true
	}
	return ids
}

func processMemoryAvailable(handle uintptr) bool {
	// WDDM may expose a process list without readable per-process VRAM.
	// Advertise measurement only after a nonempty measurement is observed.
	var count uint32
	code, found := vendorCall(nvml, "nvmlDeviceGetComputeRunningProcesses_v2", handle, uintptr(unsafe.Pointer(&count)), 0)
	if !found || code != 7 || count == 0 || count > 1024 {
		return false
	}
	type process struct {
		PID                          uint32
		Used                         uint64
		GPUInstance, ComputeInstance uint32
	}
	items := make([]process, count)
	if !nvmlOK("nvmlDeviceGetComputeRunningProcesses_v2", handle, uintptr(unsafe.Pointer(&count)), uintptr(unsafe.Pointer(&items[0]))) || count == 0 || count > uint32(len(items)) {
		return false
	}
	for _, item := range items[:count] {
		if item.Used == ^uint64(0) {
			return false
		}
	}
	return true
}
