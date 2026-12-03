//go:build unix

package git

import (
	"os"
	"os/exec"
	"sync"
	"syscall"
)

// processGroup is git's process group: git and every helper it starts (remote helpers,
// credential helpers). Where git's exit can be watched without reaping it (canWatchLeader), the
// group is killed as a whole, also when git has exited and a helper lives on holding git's
// output open, which os/exec no longer watches then (B63). No kill is ever sent after git was
// reaped: the group's id may belong to another process by then.
type processGroup struct {
	mutex   sync.Mutex
	process *os.Process
	pending bool
	// finished: the group got its last kill while git was unreaped; every later kill is a no-op.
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

// started records the started command; a kill asked for before it is done now.
func (g *processGroup) started(command *exec.Cmd) {
	g.mutex.Lock()
	defer g.mutex.Unlock()
	g.process = command.Process
	if g.pending {
		g.signal()
	}
}

// kill kills the group, or git alone where its exit cannot be watched.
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
	g.signal()
}

// signal kills: the whole group, which is safe because awaitExit ends every kill before git is
// reaped; or, without that watch, git alone through os.Process, which never signals a process
// it has reaped.
func (g *processGroup) signal() {
	if canWatchLeader {
		_ = syscall.Kill(-g.process.Pid, syscall.SIGKILL) // ESRCH: nothing of the group is left
		return
	}
	_ = g.process.Kill() // os.ErrProcessDone: git was reaped
}

// awaitExit waits for git to exit without reaping it, gives the group its last kill and ends
// every kill; the caller reaps git afterwards. When the watch fails, the group is killed at once
// (git is still unreaped) and the failure answered. Without the watch it does nothing: there a
// helper may outlive git, and WaitDelay bounds the wait for its output.
func (g *processGroup) awaitExit() error {
	if !canWatchLeader {
		return nil
	}
	err := waitForLeaderExit(g.process.Pid)
	g.kill()
	g.mutex.Lock()
	defer g.mutex.Unlock()
	g.finished = true
	return err
}
