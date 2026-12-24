package replica

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"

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

// Acknowledge ends the wait for value, false for any other value and for one acknowledged already.
func (f *Feed) Acknowledge(value string) bool {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if f.handover == nil || f.handover.value != value {
		return false
	}
	close(f.handover.acknowledged)
	f.handover = nil
	return true
}

// acknowledge says each mark's value back to the leader, until ctx ends.
func (s *session) acknowledge(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case value := <-s.reached:
			if err := s.post(ctx, HandoverPath, value); err != nil && ctx.Err() == nil {
				we := wideevent.Begin(s.follower.options.Emitter, "replica.acknowledge")
				we.Failure(err)
				we.Emit()
			}
		}
	}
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
