package main

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/datadir"
	"github.com/govengers/builder/internal/leadership"
)

// said collects what is emitted from several goroutines.
type said struct {
	mutex  sync.Mutex
	buffer bytes.Buffer
}

func (s *said) Write(written []byte) (int, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.buffer.Write(written)
}

func (s *said) String() string {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.buffer.String()
}

// A server whose directory's check hangs or fails may not lead, and says so once; it may again
// once a check passes (B160).
func TestAServerMayNotLeadWhileItsDirectoryFails(t *testing.T) {
	t.Parallel()
	for name, fail := range map[string]func(ctx context.Context) error{
		"a check that fails": func(context.Context) error { return errors.New("input/output error") },
		"a check that hangs": func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var broken atomic.Bool
			release, stop := context.WithCancel(ctx)
			defer stop()
			events := &said{}
			storage, err := watchStorage(ctx, datadir.WatchOptions{
				Directory: t.TempDir(), Every: 10 * time.Millisecond, Bound: 100 * time.Millisecond,
				Check: func(string) error {
					if broken.Load() {
						return fail(release)
					}
					return nil
				},
			}, wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: events}))
			require.NoError(t, err)
			require.True(t, storage.mayLead(), "answered after the first check")
			require.True(t, storage.healthy())
			require.Empty(t, events.String(), "a good disk is nothing to say")

			broken.Store(true)

			// the event follows the state it tells of
			saysThat := func(healthy string) func() bool {
				return func() bool { return strings.Contains(events.String(), `"healthy":`+healthy) }
			}
			require.Eventually(t, saysThat("false"), time.Minute, 10*time.Millisecond)
			require.False(t, storage.mayLead())
			require.False(t, storage.healthy())

			broken.Store(false)
			stop() // the hanging check comes back

			require.Eventually(t, saysThat("true"), time.Minute, 10*time.Millisecond)
			require.True(t, storage.mayLead())
			require.Equal(t, 2, strings.Count(events.String(), `"storage.health"`), "once for each change")
		})
	}
}

// A directory that fails at the start keeps the server out from the first question on.
func TestAServerWithABrokenDirectoryStartsUnfit(t *testing.T) {
	t.Parallel()
	storage, err := watchStorage(t.Context(), datadir.WatchOptions{
		Directory: t.TempDir(), Every: time.Hour, Bound: time.Second,
		Check: func(string) error { return errors.New("read-only file system") },
	}, wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: &said{}}))

	require.NoError(t, err)
	require.False(t, storage.mayLead())
}

// A check that was slow is no reason to stop leading, and one to hand over to nobody.
func TestASlowDirectoryMayLeadAndIsNobodyToHandOverTo(t *testing.T) {
	t.Parallel()
	storage, err := watchStorage(t.Context(), datadir.WatchOptions{
		Directory: t.TempDir(), Every: time.Hour, Bound: time.Minute,
		Check: func(string) error { time.Sleep(storageQuick); return nil },
	}, wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: &said{}}))

	require.NoError(t, err)
	require.True(t, storage.mayLead())
	require.False(t, storage.healthy())
}

// One failed check does not stop a leader, and makes the server nobody to hand over to.
func TestAServerWhoseLastCheckFailedIsNobodyToHandOverTo(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var checks atomic.Int32
	held := make(chan struct{})
	defer close(held)
	storage, err := watchStorage(ctx, datadir.WatchOptions{
		Directory: t.TempDir(), Every: time.Millisecond, Bound: time.Hour,
		Check: func(string) error {
			switch checks.Add(1) {
			case 1:
				return nil
			case 2:
				return errors.New("no space left on device")
			}
			<-held // no third check says anything
			return nil
		},
	}, wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: &said{}}))
	require.NoError(t, err)

	require.Eventually(t, func() bool { return checks.Load() == 3 }, time.Minute, time.Millisecond)

	require.True(t, storage.mayLead())
	require.False(t, storage.healthy())
}

// Without standbys nothing checks the directory: today's behaviour.
func TestOnlyWithStandbysTheDirectoryDecidesWhoLeads(t *testing.T) {
	t.Parallel()
	emitter := wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: &said{}})
	values := &configuration{execution: executionConfiguration{dataDirectory: t.TempDir()}}
	var options leadership.Options
	require.NoError(t, guardByStorage(t.Context(), values, emitter, &options, nil))
	require.Nil(t, options.MayLead)
	require.Nil(t, options.Healthy)

	values.standbys = true
	require.NoError(t, guardByStorage(t.Context(), values, emitter, &options, nil))
	require.True(t, options.MayLead())
	require.True(t, options.Healthy())
}
