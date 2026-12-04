//go:build !unix

package process

import (
	"os"
	"os/exec"
	"time"
)

// signalOf is unknown outside Unix.
func signalOf(*exec.ExitError) os.Signal { return nil }

// cpuOf is unknown outside Unix.
func cpuOf(*exec.ExitError) time.Duration { return 0 }
