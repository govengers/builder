package testapplication

import (
	"context"
	"fmt"
	"maps"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/database"
)

// unboundedOnPurpose are the goroutines, named by a function on their stack, whose statements
// may run without a bound, each with its reason.
var unboundedOnPurpose = map[string]string{
	"testing.tRunner":        "the test calls the server itself, on its own context",
	"net/http.(*conn).serve": "a request ends with its caller",
	// The leadership's attempt ends them after 2 minutes; an application without a leader has
	// no attempt.
	"github.com/govengers/builder/internal/service.(*Dispatcher).reconcile":           "bounded as a whole by the attempt",
	"github.com/govengers/builder/internal/service.(*Dispatcher).reconcileAfterPause": "bounded as a whole by the attempt",
}

// unboundedPackages are unboundedOnPurpose for every function of a package.
var unboundedPackages = map[string]string{
	"github.com/govengers/livewire":                     "a read or a subscription ends with its caller",
	"github.com/govengers/builder/internal/controller.": "a request or a subscription ends with its caller",
}

// onPurpose says whether a function on a statement's stack puts it on the lists.
func onPurpose(function, file string) bool {
	if _, listed := unboundedOnPurpose[function]; listed || strings.HasSuffix(file, "_test.go") {
		return true
	}
	for prefix := range unboundedPackages {
		if strings.HasPrefix(function, prefix) {
			return true
		}
	}
	// a test's wait for something, on a goroutine of its own
	return strings.Contains(function, "/internal/testapplication.") && strings.Contains(function, ".Await")
}

// tracer is all of the pool's own tracer.
type tracer interface {
	pgx.QueryTracer
	pgx.BatchTracer
	pgx.CopyFromTracer
}

// boundWatch holds every statement a goroutine of the server sends to a bound: a deadline, or
// database.BoundContext's. One without would hang for as long as the database does not answer.
type boundWatch struct {
	tracer

	mutex sync.Mutex
	found map[string]bool
}

func (w *boundWatch) TraceQueryStart(ctx context.Context, connection *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if _, deadline := ctx.Deadline(); !deadline {
		if _, bounded := database.BoundOf(ctx); !bounded {
			w.note(data.SQL)
		}
	}
	return w.tracer.TraceQueryStart(ctx, connection, data)
}

// note keeps where an unbounded statement came from, unless its goroutine is on the list.
func (w *boundWatch) note(statement string) {
	callers := make([]uintptr, 64)
	frames := runtime.CallersFrames(callers[:runtime.Callers(3, callers)])
	var ours []string
	for {
		frame, more := frames.Next()
		if onPurpose(frame.Function, frame.File) {
			return
		}
		if rest, mine := strings.CutPrefix(frame.Function, "github.com/govengers/builder/"); mine && !strings.HasPrefix(rest, "internal/testapplication.") {
			ours = append(ours, fmt.Sprintf("%s:%d", rest, frame.Line))
		}
		if !more {
			break
		}
	}
	first, _, _ := strings.Cut(statement, "\n")
	w.mutex.Lock()
	defer w.mutex.Unlock()
	w.found[fmt.Sprintf("BOUNDS %s | %.60s", strings.Join(ours, " < "), first)] = true
}

// watch holds every statement of the pool that configuration describes to a bound, checked once
// the test ended.
func watch(t *testing.T, configuration *pgxpool.Config) {
	t.Helper()
	traced, whole := configuration.ConnConfig.Tracer.(tracer)
	require.True(t, whole, "the pool's tracer")
	watched := &boundWatch{tracer: traced, found: map[string]bool{}}
	configuration.ConnConfig.Tracer = watched
	t.Cleanup(func() {
		watched.mutex.Lock()
		defer watched.mutex.Unlock()
		for _, one := range slices.Sorted(maps.Keys(watched.found)) {
			t.Errorf("a statement without a bound: %s", one)
		}
	})
}

// watchedPool is the pool with watch on its statements.
func watchedPool(t *testing.T, pool *pgxpool.Pool) *pgxpool.Pool {
	t.Helper()
	configuration := pool.Config()
	watch(t, configuration)
	watched, err := pgxpool.NewWithConfig(t.Context(), configuration)
	require.NoError(t, err)
	t.Cleanup(watched.Close)
	return watched
}
