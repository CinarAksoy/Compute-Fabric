//go:build windows

package main

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"strings"
	"unsafe"

	"golang.org/x/sys/windows"
)

func isTerminalFile(f *os.File) bool {
	if f == nil {
		return false
	}
	var mode uint32
	return windows.GetConsoleMode(windows.Handle(f.Fd()), &mode) == nil
}

func readSecretLine(in io.Reader, out io.Writer, prompt string) (string, error) {
	if f, ok := in.(*os.File); ok && isTerminalFile(f) {
		fmt.Fprint(out, prompt)
		h := windows.Handle(f.Fd())
		var orig uint32
		if err := windows.GetConsoleMode(h, &orig); err != nil {
			return "", err
		}
		noEcho := orig &^ windows.ENABLE_ECHO_INPUT
		if err := windows.SetConsoleMode(h, noEcho); err != nil {
			return "", err
		}
		defer func() {
			_ = windows.SetConsoleMode(h, orig)
			fmt.Fprintln(out)
		}()
		line, err := bufio.NewReader(io.LimitReader(f, 4096)).ReadString('\n')
		if err != nil && err != io.EOF {
			return "", err
		}
		return strings.TrimSpace(line), nil
	}
	line, err := bufio.NewReader(io.LimitReader(in, 4096)).ReadString('\n')
	if err != nil && err != io.EOF {
		return "", err
	}
	return strings.TrimSpace(line), nil
}

func hostMemoryMiB() (totalMiB, availMiB uint64) {
	type memoryStatusEx struct {
		Length               uint32
		MemoryLoad           uint32
		TotalPhys            uint64
		AvailPhys            uint64
		TotalPageFile        uint64
		AvailPageFile        uint64
		TotalVirtual         uint64
		AvailVirtual         uint64
		AvailExtendedVirtual uint64
	}
	var st memoryStatusEx
	st.Length = uint32(unsafe.Sizeof(st))
	k32 := windows.NewLazySystemDLL("kernel32.dll")
	proc := k32.NewProc("GlobalMemoryStatusEx")
	ret, _, _ := proc.Call(uintptr(unsafe.Pointer(&st)))
	if ret == 0 {
		return 0, 0
	}
	return st.TotalPhys >> 20, st.AvailPhys >> 20
}

func isElevatedProcess() bool {
	var elevated bool
	tok := windows.GetCurrentProcessToken()
	var buf [4]byte
	var outLen uint32
	if err := windows.GetTokenInformation(tok, windows.TokenElevation, &buf[0], uint32(len(buf)), &outLen); err == nil {
		elevated = buf[0] != 0
	}
	return elevated
}
