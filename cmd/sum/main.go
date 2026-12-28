package main

import (
	"fmt"
	"os"

	"github.com/CinarAksoy/Compute-Fabric/internal/demo"
)

func main() {
	value, err := demo.Sum(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	fmt.Println(value)
}
