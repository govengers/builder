package testapplication

import (
	"context"
	"fmt"
	"maps"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/service"
)

// callers are the goroutines that answer a caller, named by a part of the name of the function
// they started with, each with its reason: what they send on a context made of the caller's request may
// be without a bound. An entry nothing uses fails TestEveryExemptionFromTheBoundsIsUsed.
//
// Not every such wait does end with the caller: livewire detaches a call from its request, a write
// so that it is not lost with it, and no bound follows. This list does not close that gap.
//
// Besides these only a test's own goroutines and waits are let through. Every other goroutine of
// the server is held to a bound, and so is the agents' socket: it answers a request only in name.
// The end-to-end suite runs the built binary and is not watched.
var callers = map[string]string{
	"net/http.(*conn).serve": "answers an HTTP request",
	"(*socket).spawn.":       "answers what a socket asks for",
}

// detachers are the functions that cut a caller's context loose from its request
// (context.WithoutCancel), named by a part of their name, each with what ends the wait instead. A
// caller's detached context passes with one of them on the stack only.
var detachers = map[string]string{
	"github.com/govengers/livewire.(*Engine).": "livewire runs a call to its end once begun: nothing but the database ends it",
}

// agentSocket begins the functions of the agents' socket, which no caller's end cuts.
const agentSocket = "github.com/govengers/builder/internal/controller.(*AgentSocketController)."

// tracer is all of the pool's own tracer.
type tracer interface {
	pgx.QueryTracer
	pgx.BatchTracer
	pgx.CopyFromTracer
}

// boundWatch holds every statement, batch and copy a goroutine of the server sends to a bound: a
// deadline, or database.BoundContext's. One without would hang for as long as the database does
// not answer.
type boundWatch struct {
	tracer

	before atomic.Pointer[func(ctx context.Context, sql string)]

	mutex sync.Mutex
	found map[string]bool
	used  map[string]bool // the entries of callers that let a statement through
}

func newBoundWatch(traced tracer) *boundWatch {
	return &boundWatch{tracer: traced, found: map[string]bool{}, used: map[string]bool{}}
}

func (w *boundWatch) TraceQueryStart(ctx context.Context, connection *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	w.check(ctx, data.SQL)
	if before := w.before.Load(); before != nil {
		(*before)(ctx, data.SQL)
	}
	return w.tracer.TraceQueryStart(ctx, connection, data)
}

func (w *boundWatch) TraceBatchStart(ctx context.Context, connection *pgx.Conn, data pgx.TraceBatchStartData) context.Context {
	statement := "a batch"
	if queued := data.Batch.QueuedQueries; len(queued) > 0 {
		statement = "a batch: " + queued[0].SQL
	}
	w.check(ctx, statement)
	return w.tracer.TraceBatchStart(ctx, connection, data)
}

func (w *boundWatch) TraceCopyFromStart(ctx context.Context, connection *pgx.Conn, data pgx.TraceCopyFromStartData) context.Context {
	w.check(ctx, "a copy into "+data.TableName.Sanitize())
	return w.tracer.TraceCopyFromStart(ctx, connection, data)
}

// named is the context's name, which lists what it was made by, newest last.
func named(ctx context.Context) string {
	if stringer, ok := ctx.(fmt.Stringer); ok {
		return stringer.String()
	}
	return fmt.Sprintf("%T", ctx)
}

// detached says whether ctx was cut loose from the end of the context it was made of: the name of
// a context lists what it was made by.
func detached(ctx context.Context) bool {
	name := named(ctx)
	return strings.LastIndex(name, ".WithoutCancel") > strings.LastIndex(name, "boundContext")
}

// bounded says whether ctx ends by itself: by a deadline, or by database.BoundContext with no
// context.WithoutCancel after it, which hides the end and keeps the values, the bound among them.
func bounded(ctx context.Context) bool {
	if _, deadline := ctx.Deadline(); deadline {
		return true
	}
	_, within := database.BoundOf(ctx)
	return within && !detached(ctx)
}

// goroutine is what the watch reads off the stack of a statement's goroutine.
type goroutine struct {
	root   string   // the function it began with
	ours   []string // the server's own frames, innermost first
	test   bool     // a test's own goroutine, or one in a test's wait
	agents bool     // the agents' socket is on it
	cutBy  string   // the entry of detachers on it, "" without one
}

func readGoroutine() goroutine {
	var read goroutine
	var rootFile string
	pointers := make([]uintptr, 256)
	frames := runtime.CallersFrames(pointers[:runtime.Callers(3, pointers)])
	for more := true; more; {
		var frame runtime.Frame
		frame, more = frames.Next()
		function := frame.Function
		read.test = read.test || strings.Contains(function, "/internal/testapplication.") && strings.Contains(function, ".Await")
		read.agents = read.agents || strings.HasPrefix(function, agentSocket)
		for detacher := range detachers {
			if strings.Contains(function, detacher) {
				read.cutBy = detacher
			}
		}
		if rest, mine := strings.CutPrefix(function, "github.com/govengers/builder/"); mine && !strings.HasPrefix(rest, "internal/testapplication.") {
			read.ours = append(read.ours, fmt.Sprintf("%s:%d", rest, frame.Line))
		}
		if !strings.HasPrefix(function, "runtime.") && !strings.HasPrefix(function, "sync.") {
			read.root, rootFile = function, frame.File
		}
	}
	read.test = read.test || read.root == "testing.tRunner" || strings.HasSuffix(rootFile, "_test.go") || strings.HasPrefix(read.root, "github.com/stretchr/testify/")
	return read
}

// check keeps where a statement without a bound came from, unless its goroutine may send it so.
func (w *boundWatch) check(ctx context.Context, statement string) {
	if bounded(ctx) {
		return
	}
	sender := readGoroutine()
	if sender.test {
		return
	}
	w.mutex.Lock()
	defer w.mutex.Unlock()
	// every context made of a request's carries the server's value
	cut := detached(ctx)
	if !sender.agents && (!cut || sender.cutBy != "") && strings.Contains(named(ctx), "net/http context value http-server") {
		for caller := range callers {
			if strings.Contains(sender.root, caller) {
				w.used[caller] = true
				if cut {
					w.used[sender.cutBy] = true
				}
				return
			}
		}
	}
	first, _, _ := strings.Cut(statement, "\n")
	w.found[fmt.Sprintf("BOUNDS %s [%s] | %.60s", strings.Join(sender.ours, " < "), sender.root, first)] = true
}

// unbounded are the statements the watch found without a bound.
func (w *boundWatch) unbounded() []string {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	return slices.Sorted(maps.Keys(w.found))
}

// UnusedExemptions are the entries of callers that let none of this application's statements
// through.
func (a *Application) UnusedExemptions() []string {
	a.bounds.mutex.Lock()
	defer a.bounds.mutex.Unlock()
	var unused []string
	for _, entry := range slices.Sorted(maps.Keys(callers)) {
		if !a.bounds.used[entry] {
			unused = append(unused, entry)
		}
	}
	for _, entry := range slices.Sorted(maps.Keys(detachers)) {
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
	watched := newBoundWatch(traced)
	configuration.ConnConfig.Tracer = watched
	t.Cleanup(func() {
		for _, one := range watched.unbounded() {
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

// BeforeStatement calls hook with every statement of the application's pool, on its sender's
// goroutine, before the statement is sent, with the context it is sent with: a test holds one there
// to move the record meanwhile.
func (a *Application) BeforeStatement(hook func(ctx context.Context, sql string)) {
	a.bounds.before.Store(&hook)
}

// Bounded is the context a test's hook gives the server where the server calls the hook: it runs
// on the server's goroutine, so what it asks of the server is held to a bound like the rest.
func Bounded(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), AwaitDeadline)
	t.Cleanup(cancel)
	return ctx
}

// asServer runs work on a goroutine that is not a test's own, as the server's are.
func asServer(work func()) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		work()
	}()
	<-done
}
