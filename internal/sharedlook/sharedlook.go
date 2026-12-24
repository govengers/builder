// Package sharedlook lets all who ask at once share one question.
package sharedlook

import (
	"context"
	"sync"
	"time"
)

// Look lets all who ask share one look, at the record or the like: one is under way at a time, and
// who asks meanwhile takes the next one with the others. An asker that goes away ends its wait,
// never the look.
type Look[T any] struct {
	// Of takes the look.
	Of func(context.Context) (T, error)
	// Keeps is how long after its beginning an answer serves who asks later; a failure serves
	// nobody later. At 0 an asker takes only a look that began after it asked.
	Keeps time.Duration

	mutex          sync.Mutex
	latest, coming *flight[T]
}

type flight[T any] struct {
	began time.Time
	done  chan struct{}
	value T
	err   error
}

func (s *Look[T]) Get(ctx context.Context) (value T, err error) {
	taken := s.join(ctx)
	select {
	case <-taken.done:
		return taken.value, taken.err
	case <-ctx.Done():
		return value, ctx.Err()
	}
}

func (s *Look[T]) join(ctx context.Context) *flight[T] {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	switch {
	case s.coming != nil:
	case s.latest != nil && time.Since(s.latest.began) < s.Keeps && !s.latest.failed():
		return s.latest
	default:
		s.coming = &flight[T]{done: make(chan struct{})}
		go s.fly(context.WithoutCancel(ctx), s.coming, s.latest)
	}
	return s.coming
}

// fly takes the look once the one before it is over.
func (s *Look[T]) fly(ctx context.Context, next, before *flight[T]) {
	defer close(next.done)
	if before != nil {
		<-before.done
	}
	s.mutex.Lock()
	next.began = time.Now()
	s.latest, s.coming = next, nil
	s.mutex.Unlock()
	next.value, next.err = s.Of(ctx)
}

func (f *flight[T]) failed() bool {
	select {
	case <-f.done:
		return f.err != nil
	default:
		return false
	}
}
