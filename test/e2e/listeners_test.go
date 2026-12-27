//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/testwait"
)

// Every change feed of the server listens on a session of its own, outside the pool, and each is
// admitted like the pool's: once the leadership's row holds another epoch, none comes back.
func TestEveryChangeFeedListensOnAnAdmittedSession(t *testing.T) {
	t.Parallel()
	database := maintained.Database(t)
	server := startWith(t, launch{database: database, data: t.TempDir(), until: "startup.lead"})
	test := connect(t, database)
	listening := func() (feeds int) {
		err := test.QueryRow(context.WithoutCancel(t.Context()), `SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND application_name LIKE 'builder:%' AND query LIKE 'LISTEN %'`).Scan(&feeds)
		if err != nil {
			return -1 // a condition asks again; no require in it
		}
		return feeds
	}
	feeds := 4
	if runtime.GOOS != "linux" {
		feeds = 3 // no origins' feed: the server mirrors them on Linux only
	}
	require.Eventually(t, func() bool { return listening() == feeds }, 30*time.Second, 50*time.Millisecond, "the feeds listen")

	_, err := test.Exec(t.Context(), "UPDATE leadership SET epoch = epoch + 1")
	require.NoError(t, err)
	_, err = test.Exec(t.Context(), `SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity
		WHERE datname = current_database() AND application_name LIKE 'builder:%' AND query LIKE 'LISTEN %'`)
	require.NoError(t, err)

	server.events.await(t, 30*time.Second, func(event map[string]any) bool {
		return strings.Contains(fmt.Sprint(event), "another process led since this one")
	})
	testwait.Never(t, func() bool { return listening() > 0 }, 5*time.Second, 50*time.Millisecond, "a feed listens on a session nobody admitted")
}
