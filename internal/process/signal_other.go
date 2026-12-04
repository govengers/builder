//go:build !unix

package process

import (
	"os"
	"os/exec"
)

// signalOf is unknown outside Unix.
func signalOf(*exec.ExitError) os.Signal { return nil }
