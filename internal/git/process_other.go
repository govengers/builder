//go:build !unix

package git

import "os/exec"

// processGroup is a no-op on systems without process groups: git alone is killed when ctx ends,
// and WaitDelay bounds the wait for its helpers.
type processGroup struct{}

func (*processGroup) startsGroup(*exec.Cmd) {}

func (*processGroup) started(*exec.Cmd) {}

func (*processGroup) kill() {}

func (*processGroup) killWhenLeaderExits() bool { return true }
