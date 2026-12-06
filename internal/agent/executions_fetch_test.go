package agent_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/agent/execute"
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

func (*objectsFailing) UnpinAllBut(context.Context, func(string) bool) error { return nil }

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
	require.Empty(t, objects.unpinned, "nothing unpins on the verdict's path")
	_, err := execution.Release(t.Context())
	require.NoError(t, err)
	require.Equal(t, []string{run.String()}, objects.unpinned, "the release unpins what a failed fetch pinned")
	var stages map[string]int64
	require.NoError(t, json.Unmarshal(execution.Stages, &stages))
	require.Contains(t, stages, "fetch")
}

// UnpinningCheckout unpins the run's objects once the checkout succeeded, and leaves them pinned for
// the release when it failed (B92).
func TestTheCheckoutUnpinsOnceItSucceeded(t *testing.T) {
	t.Parallel()
	for _, failing := range []bool{false, true} {
		objects := &objectsFailing{}
		checkout := agent.UnpinningCheckout(objects, func(context.Context, execute.Assignment, string) error {
			if failing {
				return errors.New("the tree cannot be written")
			}
			return nil
		})
		run := uuid.New()
		err := checkout(t.Context(), execute.Assignment{Run: run, Project: uuid.New()}, t.TempDir())
		if failing {
			require.Error(t, err)
			require.Empty(t, objects.unpinned)
			continue
		}
		require.NoError(t, err)
		require.Equal(t, []string{run.String()}, objects.unpinned)
	}
}

// A fetch cut by a collection's window names the maintenance and never the host's paths (B117).
func TestAFetchsSummaryNamesNoPath(t *testing.T) {
	t.Parallel()
	objects := &objectsFailing{failures: []error{fmt.Errorf("hostshare: hold the objects of /var/lib/builder/git/x.git: the gate: %w: context deadline exceeded", hostshare.ErrHeld)}}
	execution := agent.ExecutionsOf(nil, nil, objects, protocol.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64}, "example.com/agent:1").Execute(
		t.Context(), protocol.Assign{Run: uuid.New(), Fence: 1, Project: uuid.New(), Commit: "0123456789abcdef0123456789abcdef01234567"}, func(time.Time) {})
	require.Equal(t, "the run's objects could not be fetched: the project's repository was under maintenance", execution.Outcome.Summary)
}

// pinsKept records which pins UnpinAllBut would keep.
type pinsKept struct {
	objectsFailing
	kept map[string]bool
}

func (p *pinsKept) UnpinAllBut(_ context.Context, keep func(pin string) bool) error {
	for pin := range p.kept {
		p.kept[pin] = keep(pin)
	}
	return nil
}

// The start's unpin keeps a held run's pin and a pin that names no run, and takes every other
// run's (B92).
func TestUnpinStaleKeepsHeldRuns(t *testing.T) {
	t.Parallel()
	held, left := uuid.New(), uuid.New()
	objects := &pinsKept{kept: map[string]bool{held.String(): false, left.String(): false, "pool-sandbox": false}}
	executions := agent.ExecutionsOf(nil, nil, objects, protocol.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64}, "example.com/agent:1")
	require.NoError(t, executions.UnpinStale(t.Context(), func(run uuid.UUID) bool { return run == held }))
	require.Equal(t, map[string]bool{held.String(): true, left.String(): false, "pool-sandbox": true}, objects.kept)
}
