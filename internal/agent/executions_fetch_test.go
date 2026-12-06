package agent_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/agent/hostshare"
	"github.com/govengers/builder/internal/agent/protocol"
)

// objectsFailing answers each Fetch with the next of failures, then nil, and records the calls.
type objectsFailing struct {
	mutex    sync.Mutex
	failures []error
	fetches  []string
	unpinned []string
}

func (o *objectsFailing) Fetch(_ context.Context, _ uuid.UUID, pin string, commits ...string) (string, error) {
	o.mutex.Lock()
	defer o.mutex.Unlock()
	o.fetches = append(o.fetches, pin+"@"+commits[0])
	if len(o.failures) == 0 {
		return "", errors.New("the test ends here: no executor") // a success would reach the executor
	}
	failure := o.failures[0]
	o.failures = o.failures[1:]
	return "", failure
}

func (o *objectsFailing) Unpin(_ context.Context, _ uuid.UUID, pin string) error {
	o.mutex.Lock()
	defer o.mutex.Unlock()
	o.unpinned = append(o.unpinned, pin)
	return nil
}

// A run's objects are fetched first, pinned by its id: a commit the server lacks for now is fetched
// again, any other failure ends the run errored with the fetch's stage, and the pin goes in every
// case (B80, B92, B99, B117).
func TestTheRunsObjectsAreFetchedFirst(t *testing.T) {
	t.Parallel()
	objects := &objectsFailing{failures: []error{hostshare.ErrCommitMissing, hostshare.ErrNoRepository}}
	executions := agent.ExecutionsOf(nil, nil, objects, protocol.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64}, "example.com/agent:1")
	run, commit := uuid.New(), "0123456789abcdef0123456789abcdef01234567"
	execution := executions.Execute(t.Context(), protocol.Assign{Run: run, Fence: 1, Project: uuid.New(), Commit: commit}, func(time.Time) {})
	require.Equal(t, "errored", execution.Outcome.Verdict)
	require.Contains(t, execution.Outcome.Summary, "the run's objects could not be fetched: ")
	require.Contains(t, execution.Outcome.Summary, "no repository")
	require.Equal(t, []string{run.String() + "@" + commit, run.String() + "@" + commit}, objects.fetches, "the missing commit was fetched again")
	require.Equal(t, []string{run.String()}, objects.unpinned)
	var stages map[string]int64
	require.NoError(t, json.Unmarshal(execution.Stages, &stages))
	require.Contains(t, stages, "fetch")
	require.Nil(t, execution.Release, "no sandbox to release")
}
