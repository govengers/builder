package main

import (
	"bytes"
	"context"
	"errors"
	"strconv"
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
	select {
	case <-storage.checked: // what wakes a leader to hand over
	case <-time.After(time.Minute):
		t.Fatal("the failed check woke nobody")
	}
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
	require.Nil(t, options.Checked)

	values.standbys = true
	require.NoError(t, guardByStorage(t.Context(), values, emitter, &options, nil))
	require.True(t, options.MayLead())
	require.True(t, options.Healthy())
	require.NotNil(t, options.Checked)
}

// A server that handed over ends itself after a moment, whatever its ordinary end does.
func TestAServerThatHandedOverEndsItself(t *testing.T) {
	t.Parallel()
	ended := make(chan int, 1)
	leaving := &front{emitter: wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: &said{}}), exit: func(code int) { ended <- code }}
	began := time.Now()

	leaving.leaveSoon()

	select {
	case code := <-ended:
		require.Equal(t, 1, code)
		require.GreaterOrEqual(t, time.Since(began), handedOverExit-lastWriteBound)
	case <-time.After(time.Minute):
		t.Fatal("it stays")
	}
}

// stuck is an emitter whose output never takes an event, until the test ends.
type stuck struct{ release chan struct{} }

func (s stuck) Emit(*wideevent.Event) { <-s.release }

func newStuck(t *testing.T) stuck {
	t.Helper()
	emitter := stuck{release: make(chan struct{})}
	t.Cleanup(func() { close(emitter.release) })
	return emitter
}

// The word of the forced end holds the end up no longer than a moment.
func TestAServerThatHandedOverEndsThoughItsOutputTakesNothing(t *testing.T) {
	t.Parallel()
	ended := make(chan int, 1)
	leaving := &front{emitter: newStuck(t), exit: func(code int) { ended <- code }}

	leaving.leaveSoon()

	select {
	case code := <-ended:
		require.Equal(t, 1, code)
	case <-time.After(time.Minute):
		t.Fatal("it stays")
	}
}

// The leader is woken before the check's event is told: an output that takes nothing keeps no
// failed check from it.
func TestTheWakeGoesOutBeforeTheChecksEvent(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	emitter := newStuck(t)
	answered := make(chan ownStorage, 1)
	var checks atomic.Int32
	go func() {
		storage, err := watchStorage(ctx, datadir.WatchOptions{
			Directory: t.TempDir(), Every: time.Millisecond, Bound: time.Minute,
			Check: func(string) error { checks.Add(1); return errors.New("input/output error") },
		}, emitter)
		if err == nil {
			answered <- storage
		}
	}()

	select {
	case storage := <-answered:
		select {
		case <-storage.checked:
		case <-time.After(time.Minute):
			t.Fatal("no wake")
		}
	case <-time.After(time.Minute):
		t.Fatal("no answer")
	}
}

// Every check wakes, a healthy one too: it is how a refusal is forgotten.
func TestAHealthyCheckWakesTheLeaderToo(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	storage, err := watchStorage(ctx, datadir.WatchOptions{
		Directory: t.TempDir(), Every: time.Millisecond, Bound: time.Minute,
		Check: func(string) error { return nil },
	}, wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: &said{}}))
	require.NoError(t, err)

	for range 3 {
		select {
		case <-storage.checked:
		case <-time.After(time.Minute):
			t.Fatal("a healthy check woke nobody")
		}
	}
}

// The forced end of a server that handed over writes its output out before it ends the process
// (B173): its last events are in the queue until then.
func TestTheForcedEndWritesTheOutputOutBeforeItExits(t *testing.T) {
	t.Parallel()
	did := make(chan string, 2)
	closeOutput := func() error {
		did <- "close"
		return errors.New("not written within the bound") // it ends the process all the same
	}
	leaving := &front{emitter: wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: &said{}})}
	leaving.exit = writtenThen(closeOutput, func(status int) { did <- "exit " + strconv.Itoa(status) })

	leaving.leave(time.Second)

	require.Equal(t, "close", <-did)
	require.Equal(t, "exit 1", <-did)
}
