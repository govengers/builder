//go:build !unix

package git

import (
	"os"
	"os/exec"
	"sync"
)

// processGroup is git's process alone on systems without process groups: crossing an output
// bound or ending ctx kills git (os/exec's own Cancel does the latter); WaitDelay bounds the
// wait for its helpers.
type processGroup struct {
	mutex    sync.Mutex
	process  *os.Process
	pending  bool
	finished bool
}

func (*processGroup) startsGroup(*exec.Cmd) {}

// started records the started process; a kill asked for before it is done now.
func (g *processGroup) started(command *exec.Cmd) {
	g.mutex.Lock()
	defer g.mutex.Unlock()
	g.process = command.Process
	if g.pending {
		_ = g.process.Kill() // it may have exited already
	}
}

// kill kills git if it still runs.
func (g *processGroup) kill() {
	g.mutex.Lock()
	defer g.mutex.Unlock()
	if g.finished {
		return
	}
	if g.process == nil {
		g.pending = true
		return
	}
	_ = g.process.Kill() // os.ErrProcessDone: it has exited
}

// killWhenLeaderExits is not available here; the caller calls lastKill after Wait.
func (*processGroup) killWhenLeaderExits() bool { return false }

// lastKill ends the kills: os.Process answers a kill after Wait with ErrProcessDone, so nothing
// else is hit, and none goes out any more.
func (g *processGroup) lastKill() {
	g.mutex.Lock()
	defer g.mutex.Unlock()
	g.finished = true
}
