package demo

import (
	"errors"
	"strconv"
)

const MaxGPUElements = 1000000
const MaxGPURounds = 1000

// GPUArguments bounds memory and total launched work. The selected UUID is
// passed by the Worker separately; it cannot be supplied as a job argument.
func GPUArguments(args []string) (count, rounds uint32, err error) {
	if len(args) != 2 {
		return 0, 0, errors.New("gpu_demo requires element count and rounds")
	}
	values := [2]uint32{}
	for i, limit := range []uint64{MaxGPUElements, MaxGPURounds} {
		n, e := strconv.ParseUint(args[i], 10, 32)
		if e != nil || n < 1 || n > limit || strconv.FormatUint(n, 10) != args[i] {
			return 0, 0, errors.New("invalid gpu_demo element count or rounds")
		}
		values[i] = uint32(n)
	}
	return values[0], values[1], nil
}

// GPUChecksum independently computes the expected sum of uint32 kernel output.
func GPUChecksum(count uint32) uint64 {
	var checksum uint64
	for i := uint32(0); i < count; i++ {
		checksum += uint64(i*i + 17)
	}
	return checksum
}
