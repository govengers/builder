package service_test

import (
	"runtime"
	"strings"
)

// parked counts the goroutines that wait in the function frame names, in one of the states: the
// event of a wait that nothing else says. A goroutine's stack begins with its state, and its
// second line names the function it waits in.
func parked(frame string, states ...string) (count int) {
	stacks := make([]byte, 1<<20)
	for {
		if written := runtime.Stack(stacks, true); written < len(stacks) {
			stacks = stacks[:written]
			break
		}
		stacks = make([]byte, 2*len(stacks))
	}
	for stack := range strings.SplitSeq(string(stacks), "\n\n") {
		state, rest, _ := strings.Cut(stack, "\n")
		top, _, _ := strings.Cut(rest, "\n")
		for _, wanted := range states {
			if strings.Contains(state, "["+wanted) && strings.Contains(top, frame) {
				count++
			}
		}
	}
	return count
}
