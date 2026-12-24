package main

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/govengers/config/v2"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/testapplication"
)

// The server answers nothing before its startup's writes are through: each one that the database
// never answers ends with its own bound, and then fails the start or not as any failure of it
// does. Not parallel: it sets the environment.
func TestAHungStartupTaskEndsWithItsBound(t *testing.T) {
	url := postgres.Database(t)
	const key = "a-bootstrap-key-of-thirty-two-bytes-and-more"
	for variable, value := range map[string]string{
		"DATABASE_URL": url, "DATA_DIRECTORY": t.TempDir(), "READINESS_DELAY_SECONDS": "0", "BOOTSTRAP_ADMIN_KEY": key,
	} {
		t.Setenv(variable, value)
	}
	values, err := loadConfiguration(&config.LoadConfigOptions{DisableDotEnv: true})
	require.NoError(t, err)
	events := &testapplication.Events{}
	front, err := newFront(values, events, prometheus.NewRegistry())
	require.NoError(t, err)
	listen := func() net.Listener {
		listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
		require.NoError(t, err)
		return listener
	}
	api, metrics := listen(), listen()
	ctx, stop := context.WithCancel(t.Context())
	ended := make(chan error, 1)
	go func() { ended <- serve(ctx, front, values, listeners{api: api, metrics: metrics}) }()
	defer func() {
		stop()
		require.NoError(t, testapplication.Receive(t, ended, time.Minute, "the server's end"))
	}()
	require.Eventually(t, func() bool { return front.current.Load() != nil }, time.Minute, 10*time.Millisecond)
	running := front.current.Load()
	var lost atomic.Int32
	events.OnEmit(func(fields map[string]any) {
		if fields["name"] == "leadership.lost" {
			lost.Add(1)
		}
	})
	var mutex sync.Mutex
	var bounds []time.Duration
	running.within = func(ctx context.Context, bound time.Duration) (context.Context, context.CancelFunc) {
		mutex.Lock()
		defer mutex.Unlock()
		bounds = append(bounds, bound)
		return context.WithTimeout(ctx, 3*time.Second) // the test waits no bound out
	}
	other, err := pgxpool.New(t.Context(), url)
	require.NoError(t, err)
	defer other.Close()

	for _, task := range []struct {
		name, table string
		fails       bool
	}{
		{name: "the admin key", table: "api_keys", fails: true},
		{name: "the fact partitions", table: "run_facts"},
		{name: "the housekeeping request", table: "govengers_jobs", fails: true},
	} {
		locked, err := other.Begin(t.Context())
		require.NoError(t, err, task.name)
		defer func() { _ = locked.Rollback(context.WithoutCancel(t.Context())) }() // where a row failed
		_, err = locked.Exec(t.Context(), "LOCK TABLE "+task.table+" IN ACCESS EXCLUSIVE MODE")
		require.NoError(t, err, task.name)
		before := len(events.Matching("name", "startup.facts_maintain"))
		started := time.Now()

		err = running.startupTasks(t.Context(), events, key)

		require.GreaterOrEqual(t, time.Since(started), 3*time.Second, "%s waited for its lock", task.name)
		require.NoError(t, locked.Rollback(t.Context()), task.name)
		if task.fails {
			require.ErrorContains(t, err, context.DeadlineExceeded.Error(), task.name)
			continue
		}
		require.NoError(t, err, "%s never stops the start", task.name)
		facts := events.Matching("name", "startup.facts_maintain")[before:]
		require.Len(t, facts, 1, "%s: the start goes on", task.name)
		require.NotEqual(t, "success", facts[0]["outcome"], "%s: its failure is recorded", task.name)
	}
	require.Zero(t, lost.Load(), "a statement the bound cut is no session lost")
	require.NotEmpty(t, bounds)
	for _, bound := range bounds {
		require.Equal(t, startupTaskBound, bound)
	}
}
