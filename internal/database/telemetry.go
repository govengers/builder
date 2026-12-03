package database

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	wideevent "github.com/govengers/wide-event-logger"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
)

// The released govengers/telemetry has no pgxadapter yet (docs/dependencies.md): until it has,
// this file counts a unit of work's queries for its wide event (LOG-004) and exports the pool's
// gauges (MET-006) itself.

// QueryCount sums the queries of one unit of work (a REST request, a socket frame, a job) for
// its wide event: the pool's tracer adds every query that runs on a context carrying one.
type QueryCount struct {
	mutex    sync.Mutex
	queries  int
	failed   int
	duration time.Duration
}

type queryCountKey struct{}

// CountQueries starts counting the queries that run on ctx; Record writes the sums.
func CountQueries(ctx context.Context) (context.Context, *QueryCount) {
	count := &QueryCount{}
	return context.WithValue(ctx, queryCountKey{}, count), count
}

// Record writes db.queries, db.failed and db.duration on the event.
func (c *QueryCount) Record(we *wideevent.Event) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	we.Int("db.queries", c.queries).Int("db.failed", c.failed).Duration("db.duration", c.duration)
}

// queryTracer is the pgx tracer that counts on the context's QueryCount and reports to its
// watcher what a statement left unknown.
type queryTracer struct {
	watcher Watcher
}

type (
	queryStartKey struct{}
	commitKey     struct{}
)

func (queryTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	ctx = context.WithValue(ctx, queryStartKey{}, time.Now())
	if isCommit(data.SQL) {
		ctx = context.WithValue(ctx, commitKey{}, true)
	}
	return ctx
}

func (t queryTracer) TraceQueryEnd(ctx context.Context, connection *pgx.Conn, data pgx.TraceQueryEndData) {
	if data.Err != nil && t.watcher != nil {
		// Every write of a transaction is decided by its commit, the explicit one of the
		// repositories' and livewire's transactions: whatever context it ran on, a commit
		// without the database's answer may have landed. A statement outside a transaction (the
		// jobs' leases, housekeeping's idempotent passes) is settled by its own design.
		if committing, _ := ctx.Value(commitKey{}).(bool); committing && unanswered(data.Err) {
			t.watcher.Unsettled(connection, data.Err)
		}
		// A connection closed by a failed statement whose context still runs was lost: pgx
		// closes a connection on a fatal error or a broken socket, and on a cancel, which this
		// excludes.
		if ctx.Err() == nil && connection.IsClosed() {
			t.watcher.Lost(connection)
		}
	}
	count, counting := ctx.Value(queryCountKey{}).(*QueryCount)
	started, timed := ctx.Value(queryStartKey{}).(time.Time)
	if !counting || !timed {
		return
	}
	count.mutex.Lock()
	defer count.mutex.Unlock()
	count.queries++
	count.duration += time.Since(started)
	if data.Err != nil {
		count.failed++
	}
}

// isCommit says whether a statement is the commit of a transaction, as pgx sends it.
func isCommit(statement string) bool {
	return strings.EqualFold(strings.TrimSpace(statement), "commit")
}

// unanswered says whether a statement failed without the database's answer, after it may have
// been sent: not an error of the database's (it rolled the transaction back), not one pgx raised
// before it sent a byte.
func unanswered(err error) bool {
	var postgresError *pgconn.PgError
	return !errors.As(err, &postgresError) && !pgconn.SafeToRetry(err)
}

// RegisterPoolMetrics exports the pool's connections as gauges, read at scrape time.
func RegisterPoolMetrics(registerer prometheus.Registerer, namespace string, pool *pgxpool.Pool) error {
	gauge := func(name, help string, value func(*pgxpool.Stat) float64) prometheus.Collector {
		return prometheus.NewGaugeFunc(prometheus.GaugeOpts{Namespace: namespace, Subsystem: "database_pool", Name: name, Help: help},
			func() float64 { return value(pool.Stat()) })
	}
	for _, collector := range []prometheus.Collector{
		gauge("acquired_connections", "Connections in use.", func(stat *pgxpool.Stat) float64 { return float64(stat.AcquiredConns()) }),
		gauge("idle_connections", "Idle connections.", func(stat *pgxpool.Stat) float64 { return float64(stat.IdleConns()) }),
		gauge("total_connections", "Open connections.", func(stat *pgxpool.Stat) float64 { return float64(stat.TotalConns()) }),
		gauge("maximum_connections", "The pool's size.", func(stat *pgxpool.Stat) float64 { return float64(stat.MaxConns()) }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Namespace: namespace, Subsystem: "database_pool", Name: "empty_acquires_total", Help: "Acquires that waited for a connection.",
		}, func() float64 { return float64(pool.Stat().EmptyAcquireCount()) }),
	} {
		if err := registerer.Register(collector); err != nil {
			return fmt.Errorf("pool metrics: %w", err)
		}
	}
	return nil
}
