//go:build !linux

package hostshare

import "os/exec"

// dieWithParent has no parent-death signal outside Linux: the end of the supervisor's standard
// input alone tells it the agent went.
func dieWithParent() error { return nil }

// dieWithSupervisor has no parent-death signal outside Linux.
func dieWithSupervisor(*exec.Cmd) {}
