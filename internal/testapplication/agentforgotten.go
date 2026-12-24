package testapplication

import (
	"slices"
	"sync"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/agent/protocol"
)

// forgotten holds, for each session that said hello through a FakeAgent, the fence of every run it
// was told to forget: as the real agent, it starts nothing at or below it again (B162).
var forgotten sync.Map // forgottenRun -> int64

type forgottenRun struct{ session, run uuid.UUID }

// remember takes a frame of the server as the agent of session does; false for an assign the real
// agent would not start.
func remember(session uuid.UUID, data []byte) bool {
	switch kind, _ := protocol.TypeOf(data); kind {
	case protocol.TypeSettled:
		var settled protocol.Settled
		if protocol.DecodeFrame(data, &settled) == nil {
			forget(forgottenRun{session, settled.Assignment}, settled.Fence)
		}
	case protocol.TypeAssign:
		var assign protocol.Assign
		return protocol.DecodeFrame(data, &assign) != nil || starts(session, assign)
	}
	return true
}

// forget keeps the highest fence the session was told to forget of the run.
func forget(run forgottenRun, fence int64) {
	for {
		kept, found := forgotten.LoadOrStore(run, fence)
		if !found || kept.(int64) >= fence || forgotten.CompareAndSwap(run, kept, fence) {
			return
		}
	}
}

func starts(session uuid.UUID, assign protocol.Assign) bool {
	fence, told := forgotten.Load(forgottenRun{session, assign.Assignment})
	return !told || assign.Fence > fence.(int64)
}

// takeWelcome is remember for a welcome's assignments.
func takeWelcome(session uuid.UUID, welcome *protocol.Welcome) {
	welcome.Assignments = slices.DeleteFunc(welcome.Assignments, func(assign protocol.Assign) bool { return !starts(session, assign) })
}
