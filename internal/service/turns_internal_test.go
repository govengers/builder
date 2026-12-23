package service

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// A pick among a thousand waiting runs of projects that all execute runs, so none ends the search
// early, takes under a millisecond.
func TestAPickAmongAThousandWaitingRunsTakesUnderAMillisecond(t *testing.T) {
	t.Parallel()
	queue := turns{limits: map[uuid.UUID]int{}}
	running := map[uuid.UUID]int{}
	projects := []uuid.UUID{uuid.New(), uuid.New(), uuid.New(), uuid.New()}
	for index, project := range projects {
		running[project] = index + 1
		queue.limits[project] = 1000
	}
	queued := time.Date(2026, 12, 23, 1, 0, 0, 0, time.UTC)
	for index := range 1000 {
		queue.add(waitingRun{run: uuid.New(), project: projects[index%len(projects)], queuedAt: queued.Add(time.Duration(index) * time.Second)})
	}

	fastest := time.Hour
	for range 20 { // the fastest of several: the machine's load is not the queue's
		began := time.Now()
		next, found := queue.next(running, func(*waitingRun) bool { return true })
		fastest = min(fastest, time.Since(began))
		require.True(t, found)
		require.Equal(t, projects[0], next.project, "the project that executes the fewest")
		running[next.project]--
	}
	require.Less(t, fastest, time.Millisecond)
}
