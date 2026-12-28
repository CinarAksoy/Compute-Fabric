// gpu_demo runs a bounded CUDA kernel on the Worker-selected GPU. It requires
// the NVIDIA driver but no CUDA toolkit at build time.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"strconv"

	"github.com/CinarAksoy/Compute-Fabric/internal/demo"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) != 4 || !scheduler.ValidGPUId(args[2]) {
		return fmt.Errorf("gpu_demo requires elements, rounds, Worker-selected GPU UUID, and minimum VRAM")
	}
	count, rounds, err := demo.GPUArguments(args[:2])
	if err != nil {
		return err
	}
	minimum, err := strconv.ParseUint(args[3], 10, 32)
	if err != nil || minimum < scheduler.MinGPUVRAM || minimum > scheduler.MaxMemoryMiB || strconv.FormatUint(minimum, 10) != args[3] {
		return fmt.Errorf("invalid minimum VRAM")
	}
	checksum, err := execute(args[2], count, rounds, uint32(minimum))
	if err != nil {
		return err
	}
	if checksum != demo.GPUChecksum(count) {
		return fmt.Errorf("GPU checksum differs from CPU verification")
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]any{"gpu_id": args[2], "elements": count, "rounds": rounds, "checksum": checksum})
}
