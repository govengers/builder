package main

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/govengers/config/v2"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/testapplication"
)

// Each database call between the admission and the router has a bound: one that never answers, here
// a table another session holds, is cut. A task the server cannot do without runs again until it is
// answered; the facts' maintenance, which a lock alone holds for its lock timeout only, is left to
// its schedule. Not parallel: it sets the environment.
func TestACallOfTheStartThatNeverAnswersDoesNotKeepTheLeaderClosed(t *testing.T) {
	for _, hung := range []struct {
		event, table, mode string
		needed             bool
	}{
		{event: "startup.seal_keys", table: "projects", mode: "ACCESS EXCLUSIVE", needed: true},
		{event: "startup.bootstrap_admin", table: "api_keys", mode: "EXCLUSIVE", needed: true},
		{event: "startup.facts_maintain", table: "run_facts", mode: "ACCESS EXCLUSIVE"},
		{event: "startup.housekeeping", table: "govengers_jobs", mode: "EXCLUSIVE", needed: true},
	} {
		t.Run(hung.event, func(t *testing.T) {
			url := postgres.Database(t)
			pool, err := database.NewPool(t.Context(), url, 1)
			require.NoError(t, err)
			require.NoError(t, database.Migrate(t.Context(), pool))
			pool.Close()
			holder, err := pgx.Connect(t.Context(), url)
			require.NoError(t, err)
			t.Cleanup(func() { _ = holder.Close(context.WithoutCancel(t.Context())) })
			held, err := holder.Begin(t.Context())
			require.NoError(t, err)
			_, err = held.Exec(t.Context(), "LOCK TABLE "+pgx.Identifier{hung.table}.Sanitize()+" IN "+hung.mode+" MODE")
			require.NoError(t, err)
			for variable, value := range map[string]string{
				"DATABASE_URL": url, "DATA_DIRECTORY": t.TempDir(), "READINESS_DELAY_SECONDS": "0",
				"BOOTSTRAP_ADMIN_KEY": "a-bootstrap-key-of-thirty-two-bytes-and-more",
			} {
				t.Setenv(variable, value)
			}
			values, err := loadConfiguration(&config.LoadConfigOptions{DisableDotEnv: true})
			require.NoError(t, err)
			events := &testapplication.Events{}
			front, err := newFront(values, events, prometheus.NewRegistry())
			require.NoError(t, err)
			front.startupBound = 500 * time.Millisecond
			listen := func() net.Listener {
				listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
				require.NoError(t, err)
				return listener
			}
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			ended := make(chan error, 1)
			api, metrics := listen(), listen()
			go func() { ended <- serve(ctx, front, values, listeners{api: api, metrics: metrics}) }()
			said := func() int { return len(events.Matching("name", hung.event)) }
			if hung.needed {
				require.Eventually(t, func() bool { return said() >= 2 }, time.Minute, 10*time.Millisecond, "cut and run again")
				require.Nil(t, front.current.Load(), "no router without it")
				require.NoError(t, held.Rollback(t.Context()))
			}
			require.Eventually(t, func() bool { return front.current.Load() != nil }, time.Minute, 10*time.Millisecond, "the router is there")
			require.Contains(t, fmt.Sprint(events.Matching("name", hung.event)), context.DeadlineExceeded.Error(), "the bound cut it")

			stop()
			require.NoError(t, testapplication.Receive(t, ended, time.Minute, "the server's end"))
		})
	}
}
