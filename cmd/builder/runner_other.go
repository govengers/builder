//go:build !linux

package main

import (
	"fmt"
	"os"
)

// runRunner refuses: the runner is PID 1 of a Linux sandbox (design B87).
func runRunner([]string) int {
	_, _ = fmt.Fprintln(os.Stderr, "builder runner: runs only as PID 1 of a Linux sandbox") // nowhere else to report it
	return 1
}
