package agent

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/runs"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testwait"
)

// poolRuntime answers each reference's digest as the test sets it.
type poolRuntime struct {
	mutex   sync.Mutex
	digests map[string]string
	lookups int
}

func (r *poolRuntime) digest(ctx context.Context, reference string) (string, error) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.lookups++
	digest, found := r.digests[reference]
	if digest == "hangs" { // a runtime that answers nothing for it: only the lookup's bound ends it
		r.mutex.Unlock()
		<-ctx.Done()
		r.mutex.Lock()
		return "", ctx.Err()
	}
	switch {
	case !found:
		return "", model.ErrImageMissing
	case digest == "unreachable":
		return "", errors.New("the runtime does not answer")
	default:
		return digest, nil
	}
}

func (r *poolRuntime) set(reference, digest string) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.digests[reference] = digest
}

// poolWire keeps the reports sent on the connection of its generation.
type poolWire struct {
	mutex      sync.Mutex
	generation int64
	reports    []protocol.Pool
}

func (w *poolWire) send(generation int64, frame any) error {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	if generation != w.generation {
		return errors.New("another generation")
	}
	w.reports = append(w.reports, frame.(protocol.Pool))
	return nil
}

func (w *poolWire) sent() []protocol.Pool {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	return append([]protocol.Pool(nil), w.reports...)
}

func digestOf(character string) string { return "sha256:" + strings.Repeat(character, 64) }

// The pool reports nothing before its connection delivers; then a report of the welcome's targets
// with the digest read for each image (none for an image the runtime lacks or a lookup that failed),
// again for a newer generation of targets (an older one is dropped), and again when an execution
// read a digest the last report did not name (B91).
func TestThePoolReportsTheDigestsOfItsTargets(t *testing.T) {
	t.Parallel()
	first, second, third := uuid.New(), uuid.New(), uuid.New()
	runtime := &poolRuntime{digests: map[string]string{"example.com/a:1": digestOf("a"), "example.com/c:1": "unreachable"}}
	wire := &poolWire{generation: 4}
	pool := newPool(runtime.digest, wideevent.EmitterFunc(func(*wideevent.Event) {}), time.Hour)
	pool.send = wire.send
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- pool.run(ctx) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-done)
	})

	pool.welcomed(protocol.Welcome{Generation: 4, PoolGeneration: 2, PoolTargets: []protocol.PoolTarget{
		{Project: first, Image: "example.com/a:1"}, {Project: second, Image: "example.com/b:1"}, {Project: third, Image: "example.com/c:1"},
	}})
	pool.signal()
	testwait.Never(t, func() bool { return len(wire.sent()) > 0 }, 50*time.Millisecond, 5*time.Millisecond, "no report before the delivery")

	pool.deliver()
	require.Eventually(t, func() bool { return len(wire.sent()) == 1 }, 5*time.Second, 5*time.Millisecond)
	report := wire.sent()[0]
	require.Equal(t, protocol.TypePool, report.Type)
	require.Equal(t, int64(2), report.Generation)
	require.Equal(t, []protocol.PoolProject{
		{Project: first, Digests: map[string]string{"example.com/a:1": digestOf("a")}},
		{Project: second, Digests: map[string]string{}},
		{Project: third, Digests: map[string]string{}},
	}, report.Projects)

	retarget := func(generation int64, targets ...protocol.PoolTarget) {
		data, err := json.Marshal(protocol.PoolTargets{Type: protocol.TypePoolTargets, Generation: generation, Targets: targets})
		require.NoError(t, err)
		require.NoError(t, pool.retarget(data))
	}
	retarget(3, protocol.PoolTarget{Project: first, Image: "example.com/a:1"})
	require.Eventually(t, func() bool { return len(wire.sent()) == 2 }, 5*time.Second, 5*time.Millisecond)
	require.Equal(t, int64(3), wire.sent()[1].Generation)
	require.Len(t, wire.sent()[1].Projects, 1)
	retarget(1, protocol.PoolTarget{Project: second, Image: "example.com/b:1"})
	testwait.Never(t, func() bool { return len(wire.sent()) > 2 }, 50*time.Millisecond, 5*time.Millisecond, "an older generation is dropped")

	pool.observed(first, "example.com/a:1", digestOf("a"))
	testwait.Never(t, func() bool { return len(wire.sent()) > 2 }, 50*time.Millisecond, 5*time.Millisecond, "a digest reported already")
	runtime.set("example.com/a:1", digestOf("b"))
	pool.observed(first, "example.com/a:1", digestOf("b"))
	require.Eventually(t, func() bool { return len(wire.sent()) == 3 }, 5*time.Second, 5*time.Millisecond)
	require.Equal(t, map[string]string{"example.com/a:1": digestOf("b")}, wire.sent()[2].Projects[0].Digests)

	require.Error(t, pool.retarget([]byte(`{"type":"poolTargets","generation":0}`)), "a malformed frame closes the connection")
}

// A project whose parts name images of their own has a target for each (B135) and one entry of the
// report, with every digest.
func TestThePoolReportsAProjectsImagesTogether(t *testing.T) {
	t.Parallel()
	project := uuid.New()
	runtime := &poolRuntime{digests: map[string]string{"example.com/a:1": digestOf("a"), "example.com/b:1": digestOf("b")}}
	pool := newPool(runtime.digest, wideevent.EmitterFunc(func(*wideevent.Event) {}), time.Hour)

	frame, read, failed := pool.read(t.Context(), 1, []protocol.PoolTarget{
		{Project: project, Image: "example.com/a:1"}, {Project: project, Image: "example.com/b:1"},
	})

	both := map[string]string{"example.com/a:1": digestOf("a"), "example.com/b:1": digestOf("b")}
	require.Empty(t, failed)
	require.Equal(t, []protocol.PoolProject{{Project: project, Digests: both}}, frame.Projects)
	require.Equal(t, map[uuid.UUID]map[string]string{project: both}, read)
}

// An execution tells the pool the digest it read, the moved one when its image moved (B83, B91).
func TestAnExecutionTellsThePoolTheDigestItRead(t *testing.T) {
	t.Parallel()
	project := uuid.New()
	runtime := &poolRuntime{digests: map[string]string{"example.com/a:1": digestOf("b")}}
	wire := &poolWire{generation: 1}
	pool := newPool(runtime.digest, wideevent.EmitterFunc(func(*wideevent.Event) {}), time.Hour)
	pool.send = wire.send
	pool.welcomed(protocol.Welcome{Generation: 1, PoolGeneration: 1, PoolTargets: []protocol.PoolTarget{{Project: project, Image: "example.com/a:1"}}})
	pool.reported = map[uuid.UUID]map[string]string{project: {"example.com/a:1": digestOf("a")}}
	executor := observing{Executor: staleExecutor{digests: map[string]string{"example.com/a:1": digestOf("b")}}, pool: pool}
	execution := executor.Execute(t.Context(), protocol.Assign{Project: project, Image: "example.com/a:1"}, func(time.Time) {})
	require.NotNil(t, execution.Stale)
	select {
	case <-pool.wake:
	default:
		require.Fail(t, "the moved digest woke the pool's report")
	}
}

// staleExecutor answers every execution refused with its digests.
type staleExecutor struct{ digests map[string]string }

func (s staleExecutor) Execute(context.Context, protocol.Assign, func(time.Time)) runs.Execution {
	return runs.Execution{Stale: s.digests}
}

// The execution is bound to the manifest's digest of the run's image, none when the manifest names
// another reference or no digest (B83).
func TestTheManifestBindsTheRunsImage(t *testing.T) {
	t.Parallel()
	manifest := []protocol.ManifestImage{{Reference: "example.com/fixture:1", Digest: digestOf("f")}, {Reference: "example.com/a:1", Digest: digestOf("a")}}
	require.Equal(t, digestOf("a"), manifestDigest(protocol.Assign{Image: "example.com/a:1", Manifest: manifest}))
	require.Empty(t, manifestDigest(protocol.Assign{Image: "example.com/b:1", Manifest: manifest}))
	require.Empty(t, manifestDigest(protocol.Assign{Image: "example.com/a:1", Manifest: []protocol.ManifestImage{{Reference: "example.com/a:1"}}}))
}

// An executor's refusal becomes the execution's stale with the digest read, for the run's image;
// a run that ran, or an id stale cannot carry, has none (B83).
func TestAnExecutorsRefusalIsTheExecutionsStale(t *testing.T) {
	t.Parallel()
	assign := protocol.Assign{Image: "example.com/a:1", Manifest: []protocol.ManifestImage{{Reference: "example.com/a:1", Digest: digestOf("a")}}}
	require.Equal(t, map[string]string{"example.com/a:1": digestOf("b")}, staleOf(assign, execute.Result{Stale: true, Digest: digestOf("b")}))
	require.Nil(t, staleOf(assign, execute.Result{Digest: digestOf("a")}), "it ran")
	require.Nil(t, staleOf(assign, execute.Result{Stale: true, Digest: "sha256:short"}), "an id stale cannot carry: errored")
}

// A tag that moved without an execution reading it is reported within the pool's rhythm; a read
// that finds what the last report named sends nothing (B83).
func TestThePoolReportsADigestThatMovedWithinItsRhythm(t *testing.T) {
	t.Parallel()
	project := uuid.New()
	runtime := &poolRuntime{digests: map[string]string{"example.com/a:1": digestOf("a")}}
	wire := &poolWire{generation: 1}
	pool := newPool(runtime.digest, wideevent.EmitterFunc(func(*wideevent.Event) {}), 20*time.Millisecond)
	pool.send = wire.send
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- pool.run(ctx) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-done)
	})
	pool.welcomed(protocol.Welcome{Generation: 1, PoolGeneration: 1, PoolTargets: []protocol.PoolTarget{{Project: project, Image: "example.com/a:1"}}})
	pool.deliver()
	require.Eventually(t, func() bool { return len(wire.sent()) == 1 }, 5*time.Second, 5*time.Millisecond)
	testwait.Never(t, func() bool { return len(wire.sent()) > 1 }, 200*time.Millisecond, 10*time.Millisecond, "unchanged: nothing sent")

	runtime.set("example.com/a:1", digestOf("b")) // a pull of the same tag, no execution
	require.Eventually(t, func() bool { return len(wire.sent()) == 2 }, 5*time.Second, 5*time.Millisecond)
	require.Equal(t, map[string]string{"example.com/a:1": digestOf("b")}, wire.sent()[1].Projects[0].Digests)
}

// Lookups that hang end at their bound and are reported without a digest, the others at once, the
// lookups of a pass running at once: the report waits about one bound, not one per hanging image (B83).
func TestHangingLookupsDelayAReportByTheirBoundOnly(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		first, second, third := uuid.New(), uuid.New(), uuid.New()
		runtime := &poolRuntime{digests: map[string]string{"example.com/a:1": digestOf("a"), "example.com/b:1": "hangs", "example.com/c:1": "hangs"}}
		wire := &poolWire{generation: 1}
		pool := newPool(runtime.digest, wideevent.EmitterFunc(func(*wideevent.Event) {}), time.Hour)
		pool.send = wire.send
		pool.welcomed(protocol.Welcome{Generation: 1, PoolGeneration: 1, PoolTargets: []protocol.PoolTarget{
			{Project: first, Image: "example.com/a:1"}, {Project: second, Image: "example.com/b:1"}, {Project: third, Image: "example.com/c:1"},
		}})
		pool.mutex.Lock()
		pool.delivering = true
		pool.mutex.Unlock()
		began := time.Now()
		pool.report(t.Context(), true)
		require.Equal(t, poolPassBound, time.Since(began), "one bound for both hanging lookups")
		require.Len(t, wire.sent(), 1)
		require.Equal(t, []protocol.PoolProject{
			{Project: first, Digests: map[string]string{"example.com/a:1": digestOf("a")}},
			{Project: second, Digests: map[string]string{}},
			{Project: third, Digests: map[string]string{}},
		}, wire.sent()[0].Projects, "a hanging image without a digest: no answer from it")
	})
}

// What the runtime lacks is told for pulling; an image whose lookup failed is not.
func TestThePoolTellsWhatTheRuntimeLacks(t *testing.T) {
	t.Parallel()
	runtime := &poolRuntime{digests: map[string]string{"example.com/there:1": digestOf("a"), "example.com/failing:1": "unreachable"}}
	pool := newPool(runtime.digest, wideevent.EmitterFunc(func(*wideevent.Event) {}), time.Hour)
	var looked []targetImage
	pool.looked = func(read []targetImage) { looked = read }
	images := []string{"example.com/there:1", "example.com/absent:1", "example.com/failing:1"}
	targets := make([]protocol.PoolTarget, 0, len(images))
	for _, image := range images {
		targets = append(targets, protocol.PoolTarget{Project: uuid.New(), Image: image})
	}

	pool.read(t.Context(), 1, targets)

	require.Equal(t, []targetImage{
		{reference: "example.com/there:1", present: true},
		{reference: "example.com/absent:1", lacking: true},
		{reference: "example.com/failing:1"},
	}, looked)
}
