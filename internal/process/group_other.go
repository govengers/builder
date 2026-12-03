//go:build !unix

package process

import "os/exec"

// startsGroup kills the program alone where process groups do not exist.
func startsGroup(*exec.Cmd) {}
