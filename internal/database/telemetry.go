package database

import (
	"context"
	"fmt"
	"sync"
	"time"

	wideevent "github.com/govengers/wide-event-logger"
	"github.com/jackc/pgx/v5"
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

// queryTracer is the pgx tracer that counts on the context's QueryCount and reports a statement
// whose connection broke under it to broken.
type queryTracer struct {
	broken func(connection *pgx.Conn)
}

type queryStartKey struct{}

func (queryTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return context.WithValue(ctx, queryStartKey{}, time.Now())
}

func (t queryTracer) TraceQueryEnd(ctx context.Context, connection *pgx.Conn, data pgx.TraceQueryEndData) {
	// A connection closed by a failed statement whose context still runs was lost: pgx closes
	// a connection on a fatal error or a broken socket, and on a cancel, which this excludes.
	if data.Err != nil && t.broken != nil && ctx.Err() == nil && connection.IsClosed() {
		t.broken(connection)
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
