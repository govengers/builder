package testapplication

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/database"
)

// silentTracer is a pool's tracer that does nothing.
type silentTracer struct{}

func (silentTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return ctx
}
func (silentTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}
func (silentTracer) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	return ctx
}
func (silentTracer) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}
func (silentTracer) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData)     {}
func (silentTracer) TraceCopyFromStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceCopyFromStartData) context.Context {
	return ctx
}
func (silentTracer) TraceCopyFromEnd(context.Context, *pgx.Conn, pgx.TraceCopyFromEndData) {}

// Every way a statement leaves a goroutine of the server is held to a bound, and only a context
// that ends counts as one.
func TestTheWatchReportsWhatHasNoBound(t *testing.T) {
	t.Parallel()
	ending, stop := context.WithCancel(context.Background())
	defer stop()
	bounded, cancel := database.BoundContext(context.Background(), time.Minute)
	defer cancel()
	deadline, ended := context.WithTimeout(context.WithoutCancel(bounded), time.Minute)
	defer ended()
	below, release := context.WithCancel(context.WithoutCancel(bounded))
	defer release()
	again, over := database.BoundContext(context.WithoutCancel(bounded), time.Minute)
	defer over()
	batch := &pgx.Batch{}
	batch.Queue("INSERT INTO run_facts DEFAULT VALUES")
	sends := map[string]func(*boundWatch, context.Context){
		"a statement": func(w *boundWatch, ctx context.Context) {
			w.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{SQL: "SELECT 1"})
		},
		"a batch": func(w *boundWatch, ctx context.Context) {
			w.TraceBatchStart(ctx, nil, pgx.TraceBatchStartData{Batch: batch})
		},
		"a copy": func(w *boundWatch, ctx context.Context) {
			w.TraceCopyFromStart(ctx, nil, pgx.TraceCopyFromStartData{TableName: pgx.Identifier{"recipes"}})
		},
	}
	for name, send := range sends {
		for _, one := range []struct {
			on      string
			ctx     context.Context //nolint:containedctx // the case is the context
			without bool
		}{
			{"nothing", context.Background(), true},
			{"a context that may end", ending, true},
			{"a bound", bounded, false},
			{"a deadline", deadline, false},
			{"a bound cut loose", context.WithoutCancel(bounded), true},
			{"a context below a bound cut loose", below, true},
			{"a new bound after that", again, false},
		} {
			watched := newBoundWatch(silentTracer{})

			asServer(func() { send(watched, one.ctx) })

			require.Equal(t, one.without, len(watched.unbounded()) == 1, "%s on %s", name, one.on)
		}
		own := newBoundWatch(silentTracer{})
		send(own, context.Background())
		require.Empty(t, own.unbounded(), "%s of the test's own", name)
	}
}

// A caller's goroutine is let through on its request's context, which the caller's end cuts, and
// not on one cut loose from it, outside the detachers.
func TestAContextCutLooseFromARequestIsReported(t *testing.T) {
	t.Parallel()
	for name, one := range map[string]struct {
		on       func(request context.Context) context.Context
		reported int
	}{
		"the request's": {func(request context.Context) context.Context { return request }, 0},
		"one cut loose": {context.WithoutCancel, 1},
		"one below that": {func(request context.Context) context.Context {
			below, release := context.WithCancel(context.WithoutCancel(request))
			t.Cleanup(release)
			return below
		}, 1},
	} {
		watched := newBoundWatch(silentTracer{})
		served := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
			watched.TraceQueryStart(one.on(request.Context()), nil, pgx.TraceQueryStartData{SQL: "SELECT 1"})
		}))
		request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, served.URL, nil)
		require.NoError(t, err)
		response, err := served.Client().Do(request)
		require.NoError(t, err)
		require.NoError(t, response.Body.Close())
		served.Close()

		require.Len(t, watched.unbounded(), one.reported, name)
	}
}
