package service

import (
	"fmt"
	"runtime"
	"strings"
)

// ChangesHandled says whether the dispatcher has nothing noted to handle and its handling
// goroutine waits for the next change: what it has read so far it has dispatched too.
func (d *Dispatcher) ChangesHandled() bool {
	d.mutex.Lock()
	noted := len(d.pending) > 0 || d.resync || d.limitsChanged
	d.mutex.Unlock()
	if noted {
		return false
	}
	stacks := make([]byte, 1<<20)
	for {
		if written := runtime.Stack(stacks, true); written < len(stacks) {
			stacks = stacks[:written]
			break
		}
		stacks = make([]byte, 2*len(stacks))
	}
	handling := fmt.Sprintf("(*Dispatcher).handleChanges(%p", d)
	for stack := range strings.SplitSeq(string(stacks), "\n\n") {
		state, rest, _ := strings.Cut(stack, "\n")
		if top, _, _ := strings.Cut(rest, "\n"); strings.Contains(state, "[select") && strings.Contains(top, handling) {
			return true
		}
	}
	return false
}

// QueuedWalks counts the walks that wait for their turn.
func (s *TrustService) QueuedWalks() int {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return len(s.queued)
}
