//go:build !windows

package main

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

func isTerminalFile(f *os.File) bool {
	if f == nil {
		return false
	}
	_, err := getTermios(int(f.Fd()))
	return err == nil
}

func readSecretLine(in io.Reader, out io.Writer, prompt string) (string, error) {
	if f, ok := in.(*os.File); ok {
		fd := int(f.Fd())
		if orig, err := getTermios(fd); err == nil {
			fmt.Fprint(out, prompt)
			noEcho := *orig
			noEcho.Lflag &^= unix.ECHO
			if err := setTermios(fd, &noEcho); err != nil {
				return "", err
			}
			defer func() {
				_ = setTermios(fd, orig)
				fmt.Fprintln(out)
			}()
			line, rerr := bufio.NewReader(io.LimitReader(f, 4096)).ReadString('\n')
			if rerr != nil && rerr != io.EOF {
				return "", rerr
			}
			return strings.TrimSpace(line), nil
		}
	}
	line, err := bufio.NewReader(io.LimitReader(in, 4096)).ReadString('\n')
	if err != nil && err != io.EOF {
		return "", err
	}
	return strings.TrimSpace(line), nil
}

func hostMemoryMiB() (totalMiB, availMiB uint64) {
	raw, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return 0, 0
	}
	for _, line := range strings.Split(string(raw), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		kb, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			continue
		}
		switch fields[0] {
		case "MemTotal:":
			totalMiB = kb >> 10
		case "MemAvailable:":
			availMiB = kb >> 10
		}
	}
	return totalMiB, availMiB
}

func isElevatedProcess() bool {
	return os.Geteuid() == 0
}
