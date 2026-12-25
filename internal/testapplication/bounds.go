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
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/service"
)

// unboundedOnPurpose are the functions that start a wait without a bound, each with its reason: a
// statement of a goroutine with one of them on its stack may be without. A name is part of the
// function's full name. An entry nothing uses fails TestEveryExemptionFromTheBoundsIsUsed.
//
// Besides these only a test's own goroutines and waits are let through. The end-to-end suite runs
// the built binary and is not watched.
var unboundedOnPurpose = map[string]string{
	"livewire.(*socket).guarded":                              "what a socket asks for ends with the socket",
	"(*handlers).call.":                                       "a caller's action over HTTP ends with its request",
	"(*handlers).read.":                                       "a caller's read over HTTP ends with its request",
	"(*handlers).batch":                                       "a caller's batch over HTTP ends with its request",
	"internal/authentication.(*Authentication).resolve":       "the lookup of a caller's key ends with its request",
	"internal/controller.(*GitController).advertise":          "a git request ends with its caller",
	"internal/controller.(*GitController).authenticate":       "a git request ends with its caller",
	"internal/controller.(*LogController).serve":              "a log's reader ends it with its request",
	"internal/controller.(*AgentBlobsController).upload":      "an agent's transfer ends with its request",
	"internal/controller.(*AgentBlobsController).download":    "an agent's transfer ends with its request",
	"internal/controller.(*AgentObjectsController).advertise": "an agent's fetch ends with its request",
	"internal/controller.(*AgentObjectsController).upload":    "an agent's fetch ends with its request",
	"internal/controller.(*AgentSocketController).agentKey":   "an agent's dial ends with the agent's request",
}

// listed is the entry of unboundedOnPurpose that names function.
func listed(function string) (string, bool) {
	for entry := range unboundedOnPurpose {
		if strings.Contains(function, entry) {
			return entry, true
		}
	}
	return "", false
}

// ofATest says whether a goroutine that started in function of file is a test's own.
func ofATest(function, file string) bool {
	return function == "testing.tRunner" || strings.HasSuffix(file, "_test.go") || strings.HasPrefix(function, "github.com/stretchr/testify/")
}

// awaiting says whether the function is a test's wait for something.
func awaiting(function string) bool {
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
	used  map[string]bool // the entries of unboundedOnPurpose that let a statement through
}

func (w *boundWatch) TraceQueryStart(ctx context.Context, connection *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if _, deadline := ctx.Deadline(); !deadline {
		if _, bounded := database.BoundOf(ctx); !bounded {
			w.note(data.SQL)
		}
	}
	return w.tracer.TraceQueryStart(ctx, connection, data)
}

// note keeps where an unbounded statement came from, unless its goroutine may send it so.
func (w *boundWatch) note(statement string) {
	callers := make([]uintptr, 128)
	frames := runtime.CallersFrames(callers[:runtime.Callers(3, callers)])
	var ours []string
	var exempt []string
	var root runtime.Frame // where the goroutine started
	for {
		frame, more := frames.Next()
		if strings.HasSuffix(frame.File, "_test.go") || awaiting(frame.Function) { // a test's own call, or its wait
			return
		}
		if entry, found := listed(frame.Function); found {
			exempt = append(exempt, entry)
		}
		if rest, mine := strings.CutPrefix(frame.Function, "github.com/govengers/builder/"); mine && !strings.HasPrefix(rest, "internal/testapplication.") {
			ours = append(ours, fmt.Sprintf("%s:%d", rest, frame.Line))
		}
		if !strings.HasPrefix(frame.Function, "runtime.") && !strings.HasPrefix(frame.Function, "sync.") {
			root = frame
		}
		if !more {
			break
		}
	}
	w.mutex.Lock()
	defer w.mutex.Unlock()
	for _, entry := range exempt {
		w.used[entry] = true
	}
	if len(exempt) > 0 || ofATest(root.Function, root.File) {
		return
	}
	first, _, _ := strings.Cut(statement, "\n")
	w.found[fmt.Sprintf("BOUNDS %s | %.60s", strings.Join(ours, " < "), first)] = true
}

// UnusedExemptions are the entries of the list of unbounded statements that let none of this
// application's through.
func (a *Application) UnusedExemptions() []string {
	a.bounds.mutex.Lock()
	defer a.bounds.mutex.Unlock()
	var unused []string
	for _, entry := range slices.Sorted(maps.Keys(unboundedOnPurpose)) {
		if !a.bounds.used[entry] {
			unused = append(unused, entry)
		}
	}
	return unused
}

// Resume resumes the dispatcher as the leadership does: with the bound of one attempt.
func (a *Application) Resume(t *testing.T, dispatcher *service.Dispatcher) {
	t.Helper()
	ctx, cancel := database.BoundContext(context.WithoutCancel(t.Context()), leadership.ResumeAttemptTimeout)
	defer cancel()
	require.NoError(t, dispatcher.Resume(ctx))
}

// watch holds every statement of the pool that configuration describes to a bound, checked once
// the test ended.
func watch(t *testing.T, configuration *pgxpool.Config) *boundWatch {
	t.Helper()
	traced, whole := configuration.ConnConfig.Tracer.(tracer)
	require.True(t, whole, "the pool's tracer")
	watched := &boundWatch{tracer: traced, found: map[string]bool{}, used: map[string]bool{}}
	configuration.ConnConfig.Tracer = watched
	t.Cleanup(func() {
		watched.mutex.Lock()
		defer watched.mutex.Unlock()
		for _, one := range slices.Sorted(maps.Keys(watched.found)) {
			t.Errorf("a statement without a bound: %s", one)
		}
	})
	return watched
}

// watchedPool is the pool with watch on its statements.
func watchedPool(t *testing.T, pool *pgxpool.Pool) (*pgxpool.Pool, *boundWatch) {
	t.Helper()
	configuration := pool.Config()
	bounds := watch(t, configuration)
	watched, err := pgxpool.NewWithConfig(t.Context(), configuration)
	require.NoError(t, err)
	t.Cleanup(watched.Close)
	return watched, bounds
}
