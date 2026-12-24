package agent_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/agent/hostshare"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/runs"
	"github.com/govengers/builder/internal/client/origin"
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

func (*objectsFailing) Idle() ([]*hostshare.IdleStore, error)                { return nil, nil }
func (*objectsFailing) RemoveReplaced(context.Context) error                 { return nil }
func (*objectsFailing) UnpinAllBut(context.Context, func(string) bool) error { return nil }

func (*objectsFailing) Load() error { return nil }

func (*objectsFailing) Repair(context.Context, uuid.UUID, string, string) error { return nil }

func (*objectsFailing) RemoveUnread(context.Context) error { return nil }

func (o *objectsFailing) Unpin(_ uuid.UUID, pin string) {
	o.mutex.Lock()
	defer o.mutex.Unlock()
	o.unpinned = append(o.unpinned, pin)
}

// unpins answers the pins let go so far.
func (o *objectsFailing) unpins() []string {
	o.mutex.Lock()
	defer o.mutex.Unlock()
	return slices.Clone(o.unpinned)
}

// running runs background, a Background or an Unpinner's Run, until the test ends.
func running(t *testing.T, background func(ctx context.Context) error) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = background(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

// A run's objects are fetched first, pinned by its assignment and fence: a commit the server lacks for now is fetched
// again, any other failure ends the run errored with the fetch's stage, and the pin goes in every
// case (B80, B92, B99, B117).
func TestTheRunsObjectsAreFetchedFirst(t *testing.T) {
	t.Parallel()
	objects := &objectsFailing{failures: []error{hostshare.ErrCommitMissing, hostshare.ErrNoRepository}}
	executions := agent.ExecutionsOf(agent.ExecutionsOptions{Executor: nil, Runtime: nil, Objects: objects, Limits: protocol.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64}, ProbeImage: "example.com/agent:1"})
	running(t, executions.Background)
	run, commit := uuid.New(), "0123456789abcdef0123456789abcdef01234567"
	execution := executions.Execute(t.Context(), protocol.Assign{Assignment: run, Fence: 1, Project: uuid.New(), Commit: commit}, func(time.Time) {})
	require.Equal(t, "errored", execution.Outcome.Verdict)
	require.Contains(t, execution.Outcome.Summary, "the run's objects could not be fetched: ")
	require.Contains(t, execution.Outcome.Summary, "no repository")
	require.Equal(t, []string{run.String() + "-1@" + commit, run.String() + "-1@" + commit}, objects.fetches, "the missing commit was fetched again")
	require.Empty(t, objects.unpins(), "nothing unpins on the verdict's path")
	_, err := execution.Release(t.Context())
	require.NoError(t, err)
	require.Eventually(t, func() bool { return slices.Equal(objects.unpins(), []string{run.String() + "-1"}) }, 5*time.Second, 10*time.Millisecond,
		"the release lets go what a failed fetch pinned")
	var stages map[string]int64
	require.NoError(t, json.Unmarshal(execution.Stages, &stages))
	require.Contains(t, stages, "fetch")
}

// A server under maintenance or out of reach is tried again, as a commit not there yet is (B134);
// when the time runs out first, the summary says which.
func TestAFetchFromAServerOutOfReachIsTriedAgain(t *testing.T) {
	t.Parallel()
	underMaintenance := fmt.Errorf("%w: %w", hostshare.ErrHeld, hostshare.ErrUnavailable) // the server's 503
	objects := &objectsFailing{failures: []error{hostshare.ErrUnavailable, underMaintenance, hostshare.ErrNoRepository}}
	executions := agent.ExecutionsOf(agent.ExecutionsOptions{Objects: objects, Limits: protocol.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64}, ProbeImage: "example.com/agent:1"})
	running(t, executions.Background)
	assign := protocol.Assign{Assignment: uuid.New(), Fence: 1, Project: uuid.New(), Commit: "0123456789abcdef0123456789abcdef01234567"}

	execution := executions.Execute(t.Context(), assign, func(time.Time) {})

	require.Len(t, objects.fetches, 3, "tried again after each passing failure, not after the final one")
	require.Contains(t, execution.Outcome.Summary, "no repository")

	unreachable := &objectsFailing{failures: []error{hostshare.ErrUnavailable, hostshare.ErrUnavailable, hostshare.ErrUnavailable}}
	bounded, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	executions = agent.ExecutionsOf(agent.ExecutionsOptions{Objects: unreachable, Limits: protocol.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64}, ProbeImage: "example.com/agent:1"})
	running(t, executions.Background)

	execution = executions.Execute(bounded, assign, func(time.Time) {})

	require.Equal(t, "the run's objects could not be fetched: the server could not be reached", execution.Outcome.Summary)

	// a 503 is a standby's, a pause's, a proxy's or a collection's: the summary claims none
	unserved := &objectsFailing{failures: []error{underMaintenance, underMaintenance, underMaintenance}}
	bounded, cancel = context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	executions = agent.ExecutionsOf(agent.ExecutionsOptions{Objects: unserved, Limits: protocol.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64}, ProbeImage: "example.com/agent:1"})
	running(t, executions.Background)

	execution = executions.Execute(bounded, assign, func(time.Time) {})

	require.Equal(t, "the run's objects could not be fetched: the server could not serve them (unavailable, or the repository under maintenance)", execution.Outcome.Summary)
}

// A server that asks for a wait is not asked inside it (B164).
func TestAFetchWaitsAsLongAsTheServerAsks(t *testing.T) {
	t.Parallel()
	limited := fmt.Errorf("%w: %w", hostshare.ErrUnavailable, &origin.StatusError{Status: http.StatusTooManyRequests, RetryAfter: 2 * time.Second})
	objects := &objectsFailing{failures: []error{limited, hostshare.ErrNoRepository}}
	executions := agent.ExecutionsOf(agent.ExecutionsOptions{Objects: objects, Limits: protocol.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64}, ProbeImage: "example.com/agent:1"})
	running(t, executions.Background)
	began := time.Now()

	execution := executions.Execute(t.Context(), protocol.Assign{Assignment: uuid.New(), Fence: 1, Project: uuid.New(), Commit: "0123456789abcdef0123456789abcdef01234567"}, func(time.Time) {})

	require.GreaterOrEqual(t, time.Since(began), 2*time.Second)
	require.Len(t, objects.fetches, 2)
	require.Contains(t, execution.Outcome.Summary, "no repository")
}

// The wait a rate limit asks for is not cut to the backoff's cap (B164).
func TestAFetchWaitsLongerThanItsBackoffsCapWhereAsked(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		limited := fmt.Errorf("%w: %w", hostshare.ErrUnavailable, &origin.StatusError{Status: http.StatusTooManyRequests, RetryAfter: time.Minute})
		began, tries := time.Now(), 0

		require.NoError(t, agent.UntilPassed(t.Context(), func() error {
			tries++
			if tries == 1 {
				return limited
			}
			return nil
		}))

		require.Equal(t, time.Minute, time.Since(began))
	})
}

// repairing are objects whose repair answers each of failures first.
type repairing struct {
	objectsFailing
	repairs []error
	tried   int
}

func (r *repairing) Repair(context.Context, uuid.UUID, string, string) error {
	r.tried++
	if len(r.repairs) == 0 {
		return nil
	}
	failed := r.repairs[0]
	r.repairs = r.repairs[1:]
	return failed
}

// The repair's fetch is tried again as the first one is (B146, B164).
func TestARepairIsTriedAgainWhileTheServerCannotServeIt(t *testing.T) {
	t.Parallel()
	objects := &repairing{repairs: []error{hostshare.ErrUnavailable}}
	checkouts := 0
	checkout := agent.RepairingCheckout(objects, func(context.Context, execute.Assignment, string) error {
		checkouts++
		if checkouts == 1 {
			return errors.New("an object is missing")
		}
		return nil
	})

	require.NoError(t, checkout(t.Context(), execute.Assignment{Project: uuid.New()}, t.TempDir()))
	require.Equal(t, 2, objects.tried)
}

// A commit the server said it lacks ends the run at once; one the agent does not find by path yet
// is tried again (B117, B134).
func TestAFetchOfACommitTheServerLacksIsNotTriedAgain(t *testing.T) {
	t.Parallel()
	final := fmt.Errorf("%w: %w", hostshare.ErrCommitFinal, hostshare.ErrCommitMissing)
	objects := &objectsFailing{failures: []error{final, final}}
	executions := agent.ExecutionsOf(agent.ExecutionsOptions{Objects: objects, Limits: protocol.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64}, ProbeImage: "example.com/agent:1"})
	running(t, executions.Background)

	execution := executions.Execute(t.Context(), protocol.Assign{Assignment: uuid.New(), Fence: 1, Project: uuid.New(), Commit: "0123456789abcdef0123456789abcdef01234567"}, func(time.Time) {})

	require.Len(t, objects.fetches, 1)
	require.Equal(t, "the run's objects could not be fetched: the project's repository lacks the commit", execution.Outcome.Summary)
}

// UnpinningCheckout unpins the run's objects once the checkout succeeded, at once, and leaves them
// pinned for the release when it failed (B92).
func TestTheCheckoutUnpinsOnceItSucceeded(t *testing.T) {
	t.Parallel()
	for _, failing := range []bool{false, true} {
		objects := &objectsFailing{}
		checkout := agent.UnpinningCheckout(agent.NewUnpinner(objects, nil), func(context.Context, execute.Assignment, string) error {
			if failing {
				return errors.New("the tree cannot be written")
			}
			return nil
		})
		run := uuid.New()

		err := checkout(t.Context(), execute.Assignment{ID: run, Fence: 3, Project: uuid.New()}, t.TempDir())

		if failing {
			require.Error(t, err)
			require.Empty(t, objects.unpins())
			continue
		}
		require.NoError(t, err)
		require.Equal(t, []string{run.String() + "-3"}, objects.unpins(), "no background task runs: the pin went at once")
	}
}

// A fetch cut by a collection's window names the maintenance and never the host's paths (B117).
func TestAFetchsSummaryNamesNoPath(t *testing.T) {
	t.Parallel()
	objects := &objectsFailing{failures: []error{fmt.Errorf("hostshare: hold the objects of /var/lib/builder/git/x.git: the gate: %w: context deadline exceeded", hostshare.ErrHeld)}}
	execution := agent.ExecutionsOf(agent.ExecutionsOptions{Executor: nil, Runtime: nil, Objects: objects, Limits: protocol.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64}, ProbeImage: "example.com/agent:1"}).Execute(
		t.Context(), protocol.Assign{Assignment: uuid.New(), Fence: 1, Project: uuid.New(), Commit: "0123456789abcdef0123456789abcdef01234567"}, func(time.Time) {})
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

// The start's unpin keeps a held pair's pin and a pin that names no pair, and takes every other
// pair's, another fence of a held assignment's among them, and a bare id's (a version-1 agent's pin
// of a run). The fence is the suffix after the UUID's last dash; a suffix that is no fence keeps
// its pin and is answered (B92, B130).
func TestUnpinStaleKeepsHeldPairs(t *testing.T) {
	t.Parallel()
	held, left := uuid.New(), uuid.New()
	heldPin, otherFence, leftPin := held.String()+"-2", held.String()+"-1", left.String()+"-12"
	malformed := []string{left.String() + "-x", left.String() + "-0", left.String() + "-01", left.String() + "-", left.String() + "-1-2"}
	objects := &pinsKept{kept: map[string]bool{
		heldPin: false, otherFence: false, leftPin: false, held.String(): false, "pool-sandbox": false, strings.ToUpper(heldPin): false,
		strings.ToUpper(leftPin): false, strings.ToUpper(left.String()): false, // no canonical id: none of the runs path's
	}}
	for _, pin := range malformed {
		objects.kept[pin] = false
	}
	executions := agent.ExecutionsOf(agent.ExecutionsOptions{Executor: nil, Runtime: nil, Objects: objects, Limits: protocol.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64}, ProbeImage: "example.com/agent:1"})
	answered, err := executions.UnpinStale(t.Context(), func(pair runs.Pair) bool { return pair == runs.Pair{Assignment: held, Fence: 2} })
	require.NoError(t, err)
	want := map[string]bool{
		heldPin: true, otherFence: false, leftPin: false, held.String(): false, "pool-sandbox": true, strings.ToUpper(heldPin): true,
		strings.ToUpper(leftPin): true, strings.ToUpper(left.String()): true,
	}
	for _, pin := range malformed {
		want[pin] = true
	}
	require.Equal(t, want, objects.kept)
	require.ElementsMatch(t, malformed[:4], answered, "an id with a suffix that is no fence, an empty one too, is kept and said; behind a second dash no id stands before the suffix")
}

// A fetch cut by the budget before the command names that it ran out of its time (B92).
func TestAFetchOutOfItsTimeSaysSo(t *testing.T) {
	t.Parallel()
	objects := &objectsFailing{failures: []error{fmt.Errorf("hostshare: fetch 1 commits: %w: signal: killed", context.DeadlineExceeded)}}
	execution := agent.ExecutionsOf(agent.ExecutionsOptions{Objects: objects, Limits: protocol.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64}}).Execute(
		t.Context(), protocol.Assign{Assignment: uuid.New(), Fence: 1, Project: uuid.New(), Commit: "0123456789abcdef0123456789abcdef01234567"}, func(time.Time) {})
	require.Equal(t, "the run's objects could not be fetched: the fetch ran out of its time", execution.Outcome.Summary)
}
