//go:build unix

package process

import (
	"os"
	"os/exec"
	"sync"
	"syscall"
)

// Group is a program's process group: the program, its leader, and every process it starts (git's
// remote and credential helpers, gc's repack). Where the leader's exit can be watched without
// reaping it (canWatchLeader), the group is killed as a whole, also when the leader has exited
// and a child lives on holding its output open, which os/exec no longer watches then (B63, B75).
// No kill is ever sent after the leader was reaped: the group's id may belong to another process
// by then.
type Group struct {
	mutex   sync.Mutex
	process *os.Process
	pending bool
	// finished: the group got its last kill while git was unreaped; every later kill is a no-op.
	finished bool
}

// Starts makes command start a process group of its own, killed when ctx ends.
func (g *Group) Starts(command *exec.Cmd) {
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	command.Cancel = func() error {
		g.Kill()
		return nil
	}
}

// Started records the started command; a kill asked for before it is done now.
func (g *Group) Started(command *exec.Cmd) {
	g.mutex.Lock()
	defer g.mutex.Unlock()
	g.process = command.Process
	if g.pending {
		g.signal()
	}
}

// Kill kills the group, or the leader alone where its exit cannot be watched.
func (g *Group) Kill() {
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
func (g *Group) signal() {
	if canWatchLeader {
		_ = syscall.Kill(-g.process.Pid, syscall.SIGKILL) // ESRCH: nothing of the group is left
		return
	}
	_ = g.process.Kill() // os.ErrProcessDone: git was reaped
}

// AwaitExit waits for the leader to exit without reaping it, gives the group its last kill and
// ends every kill; the caller reaps the leader afterwards. When the watch fails, the group is
// killed at once (the leader is still unreaped) and the failure answered. Without the watch it
// does nothing: there a child may outlive the leader, and WaitDelay bounds the wait for its
// output.
func (g *Group) AwaitExit() error {
	if !canWatchLeader {
		return nil
	}
	err := waitForLeaderExit(g.process.Pid)
	g.Kill()
	g.mutex.Lock()
	defer g.mutex.Unlock()
	g.finished = true
	return err
}

// interrupt asks the program to end: SIGTERM, which lets it clean up (os/exec's WaitDelay kills it
// after that).
func interrupt(program *os.Process) error {
	return program.Signal(syscall.SIGTERM)
}
