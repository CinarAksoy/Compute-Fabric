// Process is a deliberately long-running test fixture, never a production command.
package main

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"time"
)

func main() {
	if len(os.Args) < 2 {
		os.Exit(2)
	}
	switch os.Args[1] {
	case "child":
		time.Sleep(2 * time.Minute)
	case "2":
		os.Stdout.Write(bytes.Repeat([]byte{0xff, 0x00}, 10000))
		os.Stderr.Write(bytes.Repeat([]byte{0x80}, 17000))
	case "3":
		if os.Getenv("FABRIC_CALLER_TOKEN") != "" || os.Getenv("FABRIC_CA_KEY") != "" {
			os.Exit(41)
		}
		f, err := os.OpenFile("launches", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
		if err != nil {
			panic(err)
		}
		fmt.Fprintln(f, "launch")
		f.Close()
		fmt.Println("quick")
	default:
		exe, err := os.Executable()
		if err != nil {
			panic(err)
		}
		c := exec.Command(exe, "child")
		if err = c.Start(); err != nil {
			panic(err)
		}
		f, err := os.OpenFile("pids", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
		if err != nil {
			panic(err)
		}
		fmt.Fprintln(f, strconv.Itoa(os.Getpid()), strconv.Itoa(c.Process.Pid))
		f.Close()
		time.Sleep(2 * time.Minute)
	}
}
