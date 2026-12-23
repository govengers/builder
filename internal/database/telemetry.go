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
	readOnlyBeginStatement
	commitStatement
	rollbackStatement
)

// readOnlyKey marks, in a connection's CustomData, an open transaction begun READ ONLY.
const readOnlyKey = "builder.read_only"

func (queryTracer) TraceQueryStart(ctx context.Context, connection *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	forgetWarning(connection)
	ctx = context.WithValue(ctx, queryStartKey{}, time.Now())
	return context.WithValue(ctx, statementKey{}, kindOf(data.SQL))
}

func (t queryTracer) TraceQueryEnd(ctx context.Context, connection *pgx.Conn, data pgx.TraceQueryEndData) {
	kind, _ := ctx.Value(statementKey{}).(statement)
	marks := connection.PgConn().CustomData()
	readOnly, _ := marks[readOnlyKey].(bool)
	switch kind {
	case readOnlyBeginStatement:
		marks[readOnlyKey] = true
	case beginStatement, commitStatement, rollbackStatement:
		delete(marks, readOnlyKey) // a transaction begins or ends
	case otherStatement:
	}
	refusedCommit := kind == commitStatement && refused(data.Err)
	if !readOnly && kind != rollbackStatement && !refusedCommit {
		t.judgeWarning(ctx, connection)
	}
	if data.Err != nil && t.watcher != nil {
		// Every write of a transaction is decided by its commit: a commit that was sent and got
		// no answer may have landed, unless the transaction was begun READ ONLY. What a
		// transaction changed is not read from its statements: a function, a DDL statement or a
		// COPY changes rows a command tag does not show. The repositories' and livewire's
		// transactions commit on CommitContext, so only a timeout or a lost connection, never a
		// caller that went, leaves a commit unanswered. A statement outside a transaction (the
		// jobs' leases, housekeeping's idempotent passes) is settled by its own design.
		if kind == commitStatement && !readOnly && unanswered(data.Err) {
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

// kindOf tells a transaction's bounds, as pgx sends them, from any other statement.
func kindOf(sql string) statement {
	sql = strings.ToLower(strings.TrimSpace(sql))
	switch {
	case sql == "commit":
		return commitStatement
	case sql == "rollback":
		return rollbackStatement
	case (sql == "begin" || strings.HasPrefix(sql, "begin ")) && strings.Contains(sql, " read only"):
		return readOnlyBeginStatement
	case sql == "begin" || strings.HasPrefix(sql, "begin "):
		return beginStatement
	default:
		return otherStatement
	}
}

// unanswered says whether a statement failed without the database's answer, after it may have
// been sent: not an error of the database's (it rolled the transaction back), not one pgx raised
// before it sent a byte.
func unanswered(err error) bool {
	var postgresError *pgconn.PgError
	return !errors.As(err, &postgresError) && !pgconn.SafeToRetry(err)
}

// refused says whether err, a commit's, is the database's word that it did not commit. A session's
// end (FATAL) is none: PostgreSQL ends one that waits for a standby after its commit.
func refused(err error) bool {
	var postgresError *pgconn.PgError
	return errors.As(err, &postgresError) && postgresError.SeverityUnlocalized == "ERROR"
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
