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
	statementKey  struct{}
)

// statement is what the tracer tells apart: a transaction's bounds, and everything else.
type statement int

const (
	otherStatement statement = iota
	beginStatement
	commitStatement
	rollbackStatement
)

// wroteKey marks, in a connection's CustomData, an open transaction that changed a row.
const wroteKey = "builder.wrote"

func (queryTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	ctx = context.WithValue(ctx, queryStartKey{}, time.Now())
	return context.WithValue(ctx, statementKey{}, kindOf(data.SQL))
}

func (t queryTracer) TraceQueryEnd(ctx context.Context, connection *pgx.Conn, data pgx.TraceQueryEndData) {
	kind, _ := ctx.Value(statementKey{}).(statement)
	marks := connection.PgConn().CustomData()
	wrote, _ := marks[wroteKey].(bool)
	switch {
	case kind == otherStatement && data.Err == nil && changedRows(data.CommandTag):
		marks[wroteKey] = true
	case kind != otherStatement:
		delete(marks, wroteKey) // a transaction begins or ends
	}
	if data.Err != nil && t.watcher != nil {
		// Every write of a transaction is decided by its commit, the explicit one of the
		// repositories' and livewire's transactions (both commit on CommitContext, so only a
		// timeout or a lost connection leaves it without an answer): a commit of a transaction
		// that changed a row and got no answer may have landed. One that changed nothing (a
		// read) decides nothing. A statement outside a transaction (the jobs' leases,
		// housekeeping's idempotent passes) is settled by its own design.
		if kind == commitStatement && wrote && unanswered(data.Err) {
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

// TraceCopyFromStart implements pgx.CopyFromTracer.
func (queryTracer) TraceCopyFromStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceCopyFromStartData) context.Context {
	return ctx
}

// TraceCopyFromEnd marks the open transaction as one that changed a row when a COPY copied any.
func (queryTracer) TraceCopyFromEnd(_ context.Context, connection *pgx.Conn, data pgx.TraceCopyFromEndData) {
	if data.Err == nil && data.CommandTag.RowsAffected() > 0 {
		connection.PgConn().CustomData()[wroteKey] = true
	}
}

// TraceBatchStart implements pgx.BatchTracer.
func (queryTracer) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	return ctx
}

// TraceBatchQuery marks the open transaction as one that changed a row when a statement of a
// batch changed any.
func (queryTracer) TraceBatchQuery(_ context.Context, connection *pgx.Conn, data pgx.TraceBatchQueryData) {
	if data.Err == nil && changedRows(data.CommandTag) {
		connection.PgConn().CustomData()[wroteKey] = true
	}
}

// TraceBatchEnd implements pgx.BatchTracer.
func (queryTracer) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData) {}

var (
	_ pgx.CopyFromTracer = queryTracer{}
	_ pgx.BatchTracer    = queryTracer{}
)

// kindOf tells a transaction's bounds, as pgx sends them, from any other statement.
func kindOf(sql string) statement {
	sql = strings.ToLower(strings.TrimSpace(sql))
	switch {
	case sql == "commit":
		return commitStatement
	case sql == "rollback":
		return rollbackStatement
	case sql == "begin" || strings.HasPrefix(sql, "begin "):
		return beginStatement
	default:
		return otherStatement
	}
}

// changedRows says whether a statement changed a row. A data-modifying CTE under a SELECT
// answers SELECT and is not seen; builder runs none inside a transaction.
func changedRows(tag pgconn.CommandTag) bool {
	return (tag.Insert() || tag.Update() || tag.Delete() || strings.HasPrefix(tag.String(), "MERGE")) && tag.RowsAffected() > 0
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
