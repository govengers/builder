//go:build !unix

package process

import (
	"os"
	"os/exec"
	"sync"
)

// Group is the program alone on systems without process groups: crossing an output
// bound or ending ctx kills the program (os/exec's own Cancel does the latter); WaitDelay bounds the
// wait for its helpers. os.Process never signals a process it has reaped.
type Group struct {
	mutex   sync.Mutex
	process *os.Process
	pending bool
}

func (*Group) Starts(*exec.Cmd) {}

// Started records the started process; a kill asked for before it is done now.
func (g *Group) Started(command *exec.Cmd) {
	g.mutex.Lock()
	defer g.mutex.Unlock()
	g.process = command.Process
	if g.pending {
		_ = g.process.Kill() // it may have exited already
	}
}

// kill kills the program if it still runs.
func (g *Group) Kill() {
	g.mutex.Lock()
	defer g.mutex.Unlock()
	if g.process == nil {
		g.pending = true
		return
	}
	_ = g.process.Kill() // os.ErrProcessDone: it has exited and was reaped
}

// AwaitExit has nothing to wait for here.
func (*Group) AwaitExit() error { return nil }

// interrupt ends the program: no gentler signal than a kill here.
func interrupt(program *os.Process) error {
	return program.Kill()
}
