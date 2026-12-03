//go:build !unix

package git

import "os/exec"

// killGroupOnCancel keeps exec's default on systems without process groups: the git process
// alone is killed, and WaitDelay bounds the wait for its helpers.
func killGroupOnCancel(*exec.Cmd) {}
