package service

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/runlog"
	"github.com/govengers/builder/internal/testwait"
)

// askedAtOnce is a source that keeps every question until it is let go, and counts the bytes
// asked for by those under way.
type askedAtOnce struct {
	release chan struct{}

	mutex        sync.Mutex
	under, most  int64
	waiting, ran int
}

func (a *askedAtOnce) LogBytes(_ context.Context, _ uuid.UUID, _, _, length int64) ([]byte, error) {
	a.mutex.Lock()
	a.under += length
	a.most = max(a.most, a.under)
	a.waiting++
	a.mutex.Unlock()
	<-a.release
	a.mutex.Lock()
	defer a.mutex.Unlock()
	a.under -= length
	a.ran++
	return make([]byte, min(length, 8)), nil
}

func (a *askedAtOnce) now() (waiting, ran int) {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	return a.waiting, a.ran
}

// Some hundred claims at once ask for no more bytes together than there is room for, and every one
// of them is asked and answered; short logs are all asked at once.
func TestTheQuestionsForManyLogsShareOneRoom(t *testing.T) {
	t.Parallel()
	const many = 300
	for name, each := range map[string]struct {
		length   int64
		together int
	}{
		"logs of unknown length": {16 << 20, logFetchRoom / (16 << 20)},
		"short logs":             {4096, many},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				logs, err := runlog.New(&runlog.Options{DataDirectory: t.TempDir()})
				require.NoError(t, err)
				source := &askedAtOnce{release: make(chan struct{})}
				mender, err := NewLogMender(logs, source)
				require.NoError(t, err)
				var (
					all   sync.WaitGroup
					mutex sync.Mutex
					taken int
				)
				// a failed look leaves no claim behind: the bubble would end on the blocked ones
				answer := sync.OnceFunc(func() { close(source.release) })
				defer all.Wait()
				defer answer()
				for range many {
					all.Go(func() {
						mender.fetch(context.Background(), OwedLog{ID: uuid.New(), Generation: 1}, 0, each.length, func([]byte) {
							mutex.Lock()
							defer mutex.Unlock()
							taken++
						})
					})
				}

				require.Eventually(t, func() bool { waiting, _ := source.now(); return waiting >= each.together }, time.Minute, time.Millisecond)
				// the bubble's time: every claim that can ask has asked before it passes
				testwait.Never(t, func() bool { waiting, _ := source.now(); return waiting > each.together }, time.Minute, time.Second)
				answer()
				all.Wait()

				_, ran := source.now()
				require.Equal(t, many, ran)
				require.Equal(t, many, taken)
				require.LessOrEqual(t, source.most, int64(logFetchRoom))
			})
		})
	}
}
