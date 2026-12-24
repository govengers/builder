package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/auth/seal"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// preparedDirectory is a server's configuration with a repository a former server left a ref
// lock in, and the lock.
func preparedDirectory(t *testing.T, databaseURL string) (values *configuration, lock string) {
	t.Helper()
	values = &configuration{
		databaseURL: databaseURL, listenAddress: "127.0.0.1:0", metricsAddress: "127.0.0.1:0",
		agentGraceSeconds: 150,
		execution:         executionConfiguration{executionMode: executionAgent, dataDirectory: t.TempDir(), packMaximumMebibytes: 1},
	}
	former, err := newClients(values.execution, uuid.New(), prometheus.NewRegistry(), wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: &said{}}), false)
	require.NoError(t, err)
	project := uuid.New()
	require.NoError(t, former.remote.Ensure(t.Context(), project))
	lock = filepath.Join(former.remote.Path(project), "packed-refs.lock")
	require.NoError(t, os.WriteFile(lock, nil, 0o600))
	return values, lock
}

// Without standbys the start keeps its order: nothing of it happens before the leadership.
func TestWithoutStandbysTheServerPreparesOnceItLeads(t *testing.T) {
	t.Parallel()
	values, lock := preparedDirectory(t, "postgres://builder@127.0.0.1:1/builder")
	events := &said{}
	front, err := newFront(values, wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: events}), prometheus.NewRegistry())
	require.NoError(t, err)
	defer front.close()

	running, err := lead(t.Context(), front, values)

	require.Error(t, err, "no database")
	require.Nil(t, running)
	require.FileExists(t, lock)
	require.NotContains(t, events.String(), `"startup.mirror"`)
}

// With standbys what can fail or takes time is done before the server waits for the leadership
// (B160), and its own disk decides whether it waits at all: here it cannot be written.
func TestWithStandbysTheServerPreparesAndChecksItsDiskBeforeItWaits(t *testing.T) {
	t.Parallel()
	// the suite's cluster commits without waiting, which a server with standbys refuses
	databaseURL := postgres.Database(t) + "&synchronous_commit=on"
	values, lock := preparedDirectory(t, databaseURL)
	values.standbys = true
	var err error
	values.origin.keys, err = seal.ParseKeys(testKeys)
	require.NoError(t, err)
	events := &said{}
	front, err := newFront(values, wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: events}), prometheus.NewRegistry())
	require.NoError(t, err)
	defer front.close()
	front.checkStorage = func(string) error { return errors.New("read-only file system") }
	test, err := pgx.Connect(t.Context(), databaseURL)
	require.NoError(t, err)
	defer func() { _ = test.Close(context.Background()) }()
	ctx, stop := context.WithCancel(t.Context())
	ended := make(chan error, 1)
	go func() {
		running, err := lead(ctx, front, values)
		if running != nil {
			err = errors.New("a server with a broken disk leads")
		}
		ended <- err
	}()
	defer func() {
		stop()
		require.NoError(t, <-ended)
	}()

	require.Eventually(t, func() bool {
		var healthy bool
		err := test.QueryRow(t.Context(), "SELECT healthy FROM server_processes").Scan(&healthy)
		return err == nil && !healthy
	}, time.Minute, 10*time.Millisecond, "it says that it is nobody to hand over to")
	require.NoFileExists(t, lock)
	require.Contains(t, events.String(), `"startup.mirror"`)
	var leader string
	require.NoError(t, test.QueryRow(t.Context(), "SELECT coalesce(process, '') FROM leadership").Scan(&leader))
	require.Empty(t, leader, "nobody took the leadership")
}
