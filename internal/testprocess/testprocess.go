//go:build unix

// Package testprocess tells the tests whether a process or a process group they ended is gone.
//
// A killed process stays a zombie until its parent reaps it. In B70's sandbox PID 1 is the run's
// command (just, in the sandbox workflow), which waits for its own child only and never reaps an
// orphan the kernel hands to it, so kill(pid, 0), which a zombie answers, would call it alive for
// ever. A zombie whose parent is PID 1 has ended and closed its descriptors: it counts as gone. A
// zombie of any other parent is a reap the code under test missed: alive. Without /proc (macOS,
// whose launchd reaps), kill(pid, 0) alone decides.
package testprocess

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
)

// Gone says whether the process ended: no such process, or an orphan PID 1 has not reaped.
func Gone(pid int) bool {
	if syscall.Kill(pid, 0) != nil {
		return true
	}
	state, ok := stateOf(pid)
	return ok && unreapedOrphan(state)
}

// GroupGone says whether every process of the group ended: no member left, or only orphans PID 1
// has not reaped.
func GroupGone(group int) bool {
	if syscall.Kill(-group, 0) != nil {
		return true
	}
	stats, err := filepath.Glob("/proc/[0-9]*/stat")
	if err != nil || len(stats) == 0 {
		return false // no /proc: a member answered kill
	}
	for _, path := range stats {
		pid, err := strconv.Atoi(filepath.Base(filepath.Dir(path)))
		if err != nil {
			continue
		}
		state, ok := stateOf(pid)
		if ok && state.group == group && !unreapedOrphan(state) {
			return false
		}
	}
	return true
}

// processState is what /proc/<pid>/stat says of a process: its state letter, parent and group.
type processState struct {
	state  string
	parent int
	group  int
}

// stateOf reads /proc/<pid>/stat: "<pid> (<command>) <state> <parent> <group> ...", the fields after
// the last parenthesis, since the command may hold any. False without /proc or the process.
func stateOf(pid int) (processState, bool) {
	stat, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return processState{}, false
	}
	text := string(stat)
	end := strings.LastIndexByte(text, ')')
	if end < 0 {
		return processState{}, false
	}
	fields := strings.Fields(text[end+1:])
	if len(fields) < 3 {
		return processState{}, false
	}
	parent, parentErr := strconv.Atoi(fields[1])
	group, groupErr := strconv.Atoi(fields[2])
	if parentErr != nil || groupErr != nil {
		return processState{}, false
	}
	return processState{state: fields[0], parent: parent, group: group}, true
}

// unreapedOrphan is a zombie handed to PID 1.
func unreapedOrphan(state processState) bool { return state.state == "Z" && state.parent == 1 }
