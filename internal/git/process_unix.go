//go:build unix

package git

import (
	"os/exec"
	"sync"
	"syscall"
)

// processGroup is git's process group: git and every helper it starts (remote helpers,
// credential helpers). It is killed as a whole, also after git itself has exited and a helper
// lives on holding git's output open, which os/exec no longer watches then (B63).
type processGroup struct {
	mutex   sync.Mutex
	id      int
	pending bool
	// finished: the group got its last kill while git was still unreaped; after git is reaped
	// its id may be reused, so no kill goes out any more (an output bound crossed while the
	// pipes drain, a late cancel).
	finished bool
}

// startsGroup makes command start a process group of its own, killed when ctx ends.
func (g *processGroup) startsGroup(command *exec.Cmd) {
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	command.Cancel = func() error {
		g.kill()
		return nil
	}
}

// started records the group of the started command; a kill asked for before it is done now.
func (g *processGroup) started(command *exec.Cmd) {
	g.mutex.Lock()
	defer g.mutex.Unlock()
	g.id = command.Process.Pid
	if g.pending {
		_ = syscall.Kill(-g.id, syscall.SIGKILL) // the group may be gone already
	}
}

// kill kills every process of the group that is still alive.
func (g *processGroup) kill() {
	g.mutex.Lock()
	defer g.mutex.Unlock()
	if g.finished {
		return
	}
	if g.id == 0 {
		g.pending = true
		return
	}
	_ = syscall.Kill(-g.id, syscall.SIGKILL) // ESRCH: nothing of the group is left
}

// killWhenLeaderExits waits for git to exit, without reaping it, and kills its group. It
// answers false where that wait is not available; the caller then kills the group after Wait.
func (g *processGroup) killWhenLeaderExits() bool {
	g.mutex.Lock()
	leader := g.id
	g.mutex.Unlock()
	if err := waitForLeaderExit(leader); err != nil {
		return false
	}
	g.lastKill()
	return true
}

// lastKill kills the group for the last time; every later kill is a no-op.
func (g *processGroup) lastKill() {
	g.kill()
	g.mutex.Lock()
	defer g.mutex.Unlock()
	g.finished = true
}
