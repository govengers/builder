package service_test

import (
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/service"
)

// started records the runs a Scheduler started, in order.
type started struct {
	mutex sync.Mutex
	runs  []uuid.UUID
}

func (s *started) start(run uuid.UUID) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.runs = append(s.runs, run)
}

func (s *started) list() []uuid.UUID {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return append([]uuid.UUID(nil), s.runs...)
}

func TestTheSchedulerRunsAtMostItsSlotsAndTheOldestNext(t *testing.T) {
	t.Parallel()
	record := &started{}
	scheduler, err := service.NewScheduler(&service.SchedulerOptions{Slots: 2, Start: record.start})
	require.NoError(t, err)
	base := time.Date(2026, 12, 3, 1, 0, 0, 0, time.UTC)
	first, second, oldest, newest, middle := uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New()

	scheduler.Offer(first, uuid.Nil, base.Add(time.Second))
	scheduler.Offer(second, uuid.Nil, base.Add(2*time.Second))
	scheduler.Offer(first, uuid.Nil, base.Add(time.Second))
	require.Equal(t, []uuid.UUID{first, second}, record.list(), "a free slot starts a run at once, a run offered again once")
	scheduler.Offer(newest, uuid.Nil, base.Add(5*time.Second))
	scheduler.Offer(oldest, uuid.Nil, base)
	scheduler.Offer(middle, uuid.Nil, base.Add(3*time.Second))
	scheduler.Offer(middle, uuid.Nil, base.Add(3*time.Second))
	executing, waiting := scheduler.Counts()
	require.Equal(t, 2, executing)
	require.Equal(t, 3, waiting)

	scheduler.Withdraw(middle)
	scheduler.Done(first)
	require.Equal(t, []uuid.UUID{first, second, oldest}, record.list(), "a freed slot takes the oldest queued run")
	scheduler.Done(uuid.New())
	scheduler.Done(second)
	scheduler.Done(oldest)
	require.Equal(t, []uuid.UUID{first, second, oldest, newest}, record.list(), "a withdrawn run never starts")
	scheduler.Done(newest)
	executing, waiting = scheduler.Counts()
	require.Zero(t, executing)
	require.Zero(t, waiting)
}

func TestNewSchedulerNeedsASlotAndStart(t *testing.T) {
	t.Parallel()
	_, err := service.NewScheduler(&service.SchedulerOptions{Slots: 0, Start: func(uuid.UUID) {}})
	require.Error(t, err)
}
