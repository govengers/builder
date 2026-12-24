package main

import (
	"context"
	"sync"
	"time"
)

// sharedLook lets all who ask share one look at the record: one is under way at a time, and who
// asks meanwhile takes the next one with the others. An asker that goes away ends its wait, never
// the look.
type sharedLook[T any] struct {
	look func(context.Context) (T, error)
	// keeps is how long after its beginning an answer serves who asks later; a failure serves
	// nobody later. At 0 an asker takes only a look that began after it asked.
	keeps time.Duration

	mutex          sync.Mutex
	latest, coming *flight[T]
}

type flight[T any] struct {
	began time.Time
	done  chan struct{}
	value T
	err   error
}

func (s *sharedLook[T]) get(ctx context.Context) (value T, err error) {
	taken := s.join(ctx)
	select {
	case <-taken.done:
		return taken.value, taken.err
	case <-ctx.Done():
		return value, ctx.Err()
	}
}

func (s *sharedLook[T]) join(ctx context.Context) *flight[T] {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	switch {
	case s.coming != nil:
	case s.latest != nil && time.Since(s.latest.began) < s.keeps && !s.latest.failed():
		return s.latest
	default:
		s.coming = &flight[T]{done: make(chan struct{})}
		go s.fly(context.WithoutCancel(ctx), s.coming, s.latest)
	}
	return s.coming
}

// fly takes the look once the one before it is over.
func (s *sharedLook[T]) fly(ctx context.Context, next, before *flight[T]) {
	defer close(next.done)
	if before != nil {
		<-before.done
	}
	s.mutex.Lock()
	next.began = time.Now()
	s.latest, s.coming = next, nil
	s.mutex.Unlock()
	next.value, next.err = s.look(ctx)
}

func (f *flight[T]) failed() bool {
	select {
	case <-f.done:
		return f.err != nil
	default:
		return false
	}
}
