package service

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// A pick among a thousand waiting runs asks whether one can start only of a run that would have
// the turn before the one found so far, at most one of each project here, however many wait: the
// check of a run, not the walk over them, is what a pick costs.
func TestAPickAmongAThousandWaitingRunsAsksAboutOneOfEachProject(t *testing.T) {
	t.Parallel()
	queue := turns{limits: map[uuid.UUID]int{}}
	running := map[uuid.UUID]int{}
	projects := []uuid.UUID{uuid.New(), uuid.New(), uuid.New(), uuid.New()}
	for index, project := range projects {
		running[project] = len(projects) - index // the oldest runs' projects execute the most
		queue.limits[project] = 1000
	}
	queued := time.Date(2026, 12, 23, 1, 0, 0, 0, time.UTC)
	for index := range 1000 {
		queue.add(waitingRun{run: uuid.New(), project: projects[index%len(projects)], queuedAt: queued.Add(time.Duration(index) * time.Second)})
	}

	asked := 0
	next, found := queue.next(running, func(*waitingRun) bool { asked++; return true })

	require.True(t, found)
	require.Equal(t, projects[3], next.project, "the project that executes the fewest")
	require.Equal(t, len(projects), asked)
}
