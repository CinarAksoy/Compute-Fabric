//go:build !windows

package main

import "errors"

func execute(string, uint32, uint32, uint32) (uint64, error) {
	return 0, errors.New("CUDA demo requires Windows amd64 NVIDIA driver")
}
