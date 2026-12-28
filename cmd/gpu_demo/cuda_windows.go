package main

import (
	"fmt"
	"runtime"
	"unsafe"

	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	"github.com/CinarAksoy/Compute-Fabric/internal/telemetry"
	"golang.org/x/sys/windows"
)

var cudaDriver = windows.NewLazySystemDLL("nvcuda.dll")

//go:uintptrescapes
func cudaCall(name string, args ...uintptr) error {
	proc := cudaDriver.NewProc(name)
	if err := proc.Find(); err != nil {
		return fmt.Errorf("NVIDIA driver function %s unavailable", name)
	}
	code, _, _ := proc.Call(args...)
	if code != 0 {
		return fmt.Errorf("CUDA %s failed (code %d)", name, code)
	}
	return nil
}

// The kernel writes (i*i+17) modulo 2^32 for each index. It has a fixed
// entrypoint, no user-supplied code, and one four-byte output per element.
const ptx = `.version 6.0
.target sm_50
.address_size 64
.visible .entry fabric_demo(.param .u64 output, .param .u32 count) {
    .reg .pred %p;
    .reg .b32 %r<7>;
    .reg .b64 %rd<3>;
    ld.param.u64 %rd1, [output];
    ld.param.u32 %r1, [count];
    mov.u32 %r2, %ctaid.x;
    mov.u32 %r3, %ntid.x;
    mov.u32 %r4, %tid.x;
    mad.lo.u32 %r5, %r2, %r3, %r4;
    setp.ge.u32 %p, %r5, %r1;
    @%p bra END;
    mad.lo.u32 %r6, %r5, %r5, 17;
    mul.wide.u32 %rd2, %r5, 4;
    add.u64 %rd2, %rd1, %rd2;
    st.global.u32 [%rd2], %r6;
END:
    ret;
}
`

func execute(id string, count, rounds, minimum uint32) (uint64, error) {
	if runtime.GOARCH != "amd64" {
		return 0, fmt.Errorf("CUDA demo requires Windows amd64")
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	if err := cudaCall("cuInit", 0); err != nil {
		return 0, err
	}
	var version uint32
	if err := cudaCall("cuDriverGetVersion", uintptr(unsafe.Pointer(&version))); err != nil {
		return 0, err
	}
	if version < scheduler.MinGPUDriver {
		return 0, fmt.Errorf("CUDA driver too old for PTX 6.0")
	}
	var devices int32
	if err := cudaCall("cuDeviceGetCount", uintptr(unsafe.Pointer(&devices))); err != nil {
		return 0, err
	}
	if devices < 1 || devices > 16 {
		return 0, fmt.Errorf("unsupported CUDA device count")
	}
	var device int32
	found := false
	uuidProc := "cuDeviceGetUuid_v2"
	if cudaDriver.NewProc(uuidProc).Find() != nil {
		uuidProc = "cuDeviceGetUuid"
	}
	for i := int32(0); i < devices; i++ {
		if err := cudaCall("cuDeviceGet", uintptr(unsafe.Pointer(&device)), uintptr(i)); err != nil {
			continue
		}
		var uuid [16]byte
		if err := cudaCall(uuidProc, uintptr(unsafe.Pointer(&uuid[0])), uintptr(device)); err != nil {
			continue
		}
		candidate := fmt.Sprintf("GPU-%x-%x-%x-%x-%x", uuid[:4], uuid[4:6], uuid[6:8], uuid[8:10], uuid[10:])
		if candidate == id {
			found = true
			break
		}
	}
	if !found {
		return 0, fmt.Errorf("selected NVIDIA GPU not exposed by CUDA")
	}
	var cudaContext uintptr
	if err := cudaCall("cuCtxCreate_v2", uintptr(unsafe.Pointer(&cudaContext)), 0, uintptr(device)); err != nil {
		return 0, err
	}
	defer cudaCall("cuCtxDestroy_v2", cudaContext)
	var free, total uint64
	if err := cudaCall("cuMemGetInfo_v2", uintptr(unsafe.Pointer(&free)), uintptr(unsafe.Pointer(&total))); err != nil {
		return 0, err
	}
	if free/(1<<20) < uint64(minimum)+telemetry.GPUReserveMiB {
		return 0, fmt.Errorf("selected GPU no longer has required VRAM after owner reserve")
	}
	var module uintptr
	code := append([]byte(ptx), 0)
	if err := cudaCall("cuModuleLoadData", uintptr(unsafe.Pointer(&module)), uintptr(unsafe.Pointer(&code[0]))); err != nil {
		return 0, err
	}
	defer cudaCall("cuModuleUnload", module)
	var kernel uintptr
	name := []byte("fabric_demo\x00")
	if err := cudaCall("cuModuleGetFunction", uintptr(unsafe.Pointer(&kernel)), module, uintptr(unsafe.Pointer(&name[0]))); err != nil {
		return 0, err
	}
	var output uint64
	size := uintptr(count) * 4
	if err := cudaCall("cuMemAlloc_v2", uintptr(unsafe.Pointer(&output)), size); err != nil {
		return 0, err
	}
	defer cudaCall("cuMemFree_v2", uintptr(output))
	params := [2]unsafe.Pointer{unsafe.Pointer(&output), unsafe.Pointer(&count)}
	var pin runtime.Pinner
	pin.Pin(&output)
	pin.Pin(&count)
	defer pin.Unpin()
	const blockSize = 128
	for i := uint32(0); i < rounds; i++ {
		grid := uintptr((count + blockSize - 1) / blockSize)
		if err := cudaCall("cuLaunchKernel", kernel, grid, 1, 1, blockSize, 1, 1, 0, 0, uintptr(unsafe.Pointer(&params[0])), 0); err != nil {
			return 0, err
		}
		if err := cudaCall("cuCtxSynchronize"); err != nil {
			return 0, err
		}
	}
	result := make([]uint32, count)
	if err := cudaCall("cuMemcpyDtoH_v2", uintptr(unsafe.Pointer(&result[0])), uintptr(output), size); err != nil {
		return 0, err
	}
	var checksum uint64
	for _, v := range result {
		checksum += uint64(v)
	}
	return checksum, nil
}
