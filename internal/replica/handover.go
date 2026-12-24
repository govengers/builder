package replica

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
)

// The handover (B166): a leader that goes sends each follower a mark with a random value, and the
// first standby that is complete and has everything before the mark on its disk says the value
// back. It is the one replica request that changes something, so it has a route of its own; the
// value counts once, for this process, so an old answer, replayed, ends nothing.

// handover is the wait for one value's acknowledgement.
type handover struct {
	value        string
	acknowledged chan struct{}
}

// HandOver asks every follower to say that it has everything up to now, and answers once one did,
// false once ctx ends first or at once without a follower. Nothing may be changed while it runs:
// what is told after the mark is not waited for.
func (f *Feed) HandOver(ctx context.Context) bool {
	asked, waiting := f.ask()
	if asked == 0 {
		return false
	}
	select {
	case <-waiting:
		return true
	case <-ctx.Done():
		return false
	}
}

// ask puts the question to every follower and answers how many there are.
func (f *Feed) ask() (int, <-chan struct{}) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.handover = &handover{value: uuid.NewString(), acknowledged: make(chan struct{})}
	for follower := range f.followers {
		select {
		case follower.asked <- f.handover.value:
		default: // one question waits already
		}
	}
	return len(f.followers), f.handover.acknowledged
}

// Acknowledge ends the wait for value: the handover's mark, false for any other value and for one
// acknowledged already, or a file's mark, true also when its wait is over.
func (f *Feed) Acknowledge(value string) bool {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if strings.HasPrefix(value, copyMark) {
		f.copiedBack(value)
		return true
	}
	if f.handover == nil || f.handover.value != value {
		return false
	}
	close(f.handover.acknowledged)
	f.handover = nil
	return true
}

// acknowledge says each mark's value back to the leader, until ctx ends.
func (s *session) acknowledge(ctx context.Context) {
	say := func(value string) {
		if err := s.post(ctx, HandoverPath, value); err != nil && ctx.Err() == nil {
			we := wideevent.Begin(s.follower.options.Emitter, "replica.acknowledge")
			we.Failure(err)
			we.Emit()
		}
	}
	for {
		select {
		case <-ctx.Done():
			return
		case value := <-s.reached:
			say(value)
		case <-s.answered:
			for _, value := range s.takeAnswers() {
				say(value)
			}
		}
	}
}

// askedMark is a mark that waits for a file, size bytes of it, since it was asked.
type askedMark struct {
	value string
	size  int64
	since time.Time
}

// askedFor is how long a mark is kept for its file: the leader has long stopped waiting then, and
// a file that never comes leaves nothing behind.
const askedFor = time.Minute

// ask keeps the mark of a file line until the file is here.
func (s *session) ask(line Line) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	for name, marks := range s.asked {
		s.keepAsked(name, slices.DeleteFunc(marks, func(mark askedMark) bool { return time.Since(mark.since) > askedFor }))
	}
	s.asked[line.Path] = append(s.asked[line.Path], askedMark{value: line.Mark, size: line.Size, since: time.Now()})
}

// keepAsked is the marks that still wait for name; the caller holds the mutex.
func (s *session) keepAsked(name string, marks []askedMark) {
	if len(marks) == 0 {
		delete(s.asked, name)
		return
	}
	s.asked[name] = marks
}

// unask forgets the marks of a file of size bytes that does not come: there is no room for it.
func (s *session) unask(name string, size int64) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.keepAsked(name, slices.DeleteFunc(s.asked[name], func(mark askedMark) bool { return mark.size <= size }))
}

// have answers the marks a file of size bytes on this disk serves, once it is durable. A disk
// that may not hold what it was given says nothing.
func (s *session) have(name string, size int64) {
	s.mutex.Lock()
	asked := len(s.asked[name]) > 0
	s.mutex.Unlock()
	files := s.follower.options.Files
	if !asked || files.Sync(name) != nil || files.Failed() {
		return
	}
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.keepAsked(name, slices.DeleteFunc(s.asked[name], func(mark askedMark) bool {
		if mark.size > size {
			return false
		}
		s.answers = append(s.answers, mark.value)
		return true
	}))
	select {
	case s.answered <- struct{}{}:
	default: // told already
	}
}

func (s *session) takeAnswers() []string {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	values := s.answers
	s.answers = nil
	return values
}

func (s *session) post(ctx context.Context, route, body string) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, s.leader.JoinPath(route).String(), strings.NewReader(body))
	if err != nil {
		return fmt.Errorf("replica: %w", err)
	}
	response, err := s.client.Do(request)
	if err != nil {
		return fmt.Errorf("replica: ask %s: %w", route, err)
	}
	defer func() { _ = response.Body.Close() }()
	_, _ = io.Copy(io.Discard, response.Body)
	if response.StatusCode != http.StatusNoContent {
		return fmt.Errorf("replica: ask %s: status %d", route, response.StatusCode)
	}
	return nil
}
