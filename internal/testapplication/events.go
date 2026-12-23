package testapplication

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	wideevent "github.com/govengers/wide-event-logger"
)

// AwaitDeadline bounds an Await, and a test's own wait for an event: a deadline, never a poll. Generous, because it only ends a test
// that already failed: on a two-core CI runner under -race, a run of the controller tests that
// shares the processor with the 48 MiB log of the slow-reader test takes over 10 s to be judged.
const AwaitDeadline = 30 * time.Second

// Events is a wide-event emitter that keeps what it got, for tests that assert what a unit of
// work recorded (LOG-014).
type Events struct {
	mutex   sync.Mutex
	events  []emitted
	emitted chan struct{} // closed and replaced by every Emit
	onEmit  func(fields map[string]any)
}

// emitted is an event's fields and when it was emitted.
type emitted struct {
	at     time.Time
	fields map[string]any
}

// OnEmit has every later event call hook before it is kept, on its emitter's goroutine: a test
// holds a unit of work at its end by blocking there.
func (e *Events) OnEmit(hook func(fields map[string]any)) {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	e.onEmit = hook
}

// Emit keeps the event's fields and wakes every Await.
func (e *Events) Emit(we *wideevent.Event) {
	e.mutex.Lock()
	hook := e.onEmit
	e.mutex.Unlock()
	if hook != nil {
		hook(we.FieldsMap())
	}
	e.mutex.Lock()
	defer e.mutex.Unlock()
	e.events = append(e.events, emitted{at: time.Now(), fields: we.FieldsMap()})
	if e.emitted != nil {
		close(e.emitted)
		e.emitted = nil
	}
}

// Matching answers the events whose field key, dotted as recorded, holds value.
func (e *Events) Matching(key string, value any) []map[string]any {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	return e.matching(key, value)
}

// All answers every event's fields, in order.
func (e *Events) All() []map[string]any {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	all := make([]map[string]any, len(e.events))
	for i, event := range e.events {
		all[i] = event.fields
	}
	return all
}

// Timed is an event's fields and when it was emitted.
type Timed struct {
	At     time.Time
	Fields map[string]any
}

// MatchingTimed answers the events whose field key holds value with when each was emitted, in
// order, from one look at the events.
func (e *Events) MatchingTimed(key string, value any) []Timed {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	var found []Timed
	for _, event := range e.events {
		if field(event.fields, key) == value {
			found = append(found, Timed{At: event.at, Fields: event.fields})
		}
	}
	return found
}

// matching answers the events whose field key holds value; the caller holds mutex.
func (e *Events) matching(key string, value any) []map[string]any {
	var found []map[string]any
	for _, event := range e.events {
		if field(event.fields, key) == value {
			found = append(found, event.fields)
		}
	}
	return found
}

// Await waits until an event whose field key holds value was emitted, pushed by Emit, never
// polled; it fails the test when none came within AwaitDeadline.
func (e *Events) Await(t *testing.T, key string, value any) map[string]any {
	t.Helper()
	return e.await(t, fmt.Sprintf("%s %v", key, value), func(fields map[string]any) bool { return field(fields, key) == value })
}

// AwaitCount waits until count events whose field key holds value were emitted, as Await does,
// and answers them.
func (e *Events) AwaitCount(t *testing.T, key string, value any, count int) []map[string]any {
	t.Helper()
	started := time.Now()
	ctx, cancel := context.WithTimeout(t.Context(), AwaitDeadline)
	defer cancel()
	for {
		e.mutex.Lock()
		if found := e.matching(key, value); len(found) >= count {
			e.mutex.Unlock()
			return found
		}
		if e.emitted == nil {
			e.emitted = make(chan struct{})
		}
		emitted := e.emitted
		e.mutex.Unlock()
		select {
		case <-emitted:
		case <-ctx.Done():
			t.Fatalf("fewer than %d events with %s %v within %s; the events that came:\n%s", count, key, value, AwaitDeadline, e.report(started))
		}
	}
}

// AwaitFields waits until an event whose fields hold every value, compared as text, was
// emitted, as Await does.
func (e *Events) AwaitFields(t *testing.T, values map[string]string) map[string]any {
	t.Helper()
	return e.await(t, fmt.Sprint(values), func(fields map[string]any) bool { return holds(fields, values) })
}

// await waits for the first event that matches. When none came within AwaitDeadline it fails the
// test with every event that did come and when, relative to the await's start: whether a run was
// changed, started or executed late tells a slow runner from a lost dispatch.
func (e *Events) await(t *testing.T, wanted string, matches func(fields map[string]any) bool) map[string]any {
	t.Helper()
	started := time.Now()
	ctx, cancel := context.WithTimeout(t.Context(), AwaitDeadline)
	defer cancel()
	fields, found := e.waitFor(ctx, matches)
	if !found {
		t.Fatalf("no event with %s within %s; the events that came:\n%s", wanted, AwaitDeadline, e.report(started))
	}
	return fields
}

// Next answers the first event, emitted before the call or until ctx ends, whose fields hold
// every value, compared as text, as AwaitFields does, but answers false instead of failing: the
// caller's failure reports what it knows besides the events.
func (e *Events) Next(ctx context.Context, values map[string]string) (map[string]any, bool) {
	return e.waitFor(ctx, func(fields map[string]any) bool { return holds(fields, values) })
}

// waitFor answers the first event that matches, pushed by Emit, never polled; false once ctx
// ended without one.
func (e *Events) waitFor(ctx context.Context, matches func(fields map[string]any) bool) (map[string]any, bool) {
	for {
		e.mutex.Lock()
		for _, event := range e.events {
			if matches(event.fields) {
				e.mutex.Unlock()
				return event.fields, true
			}
		}
		if e.emitted == nil {
			e.emitted = make(chan struct{})
		}
		emitted := e.emitted
		e.mutex.Unlock()
		select {
		case <-emitted:
		case <-ctx.Done():
			return nil, false
		}
	}
}

// Report lists the events emitted at or after since, one per line, with their time relative to
// it, the last reportLines of them: the failure message of a test's own wait.
func (e *Events) Report(since time.Time) string {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	var kept []emitted
	for _, event := range e.events {
		if !event.at.Before(since) {
			kept = append(kept, event)
		}
	}
	var lines strings.Builder
	if earlier := len(kept) - reportLines; earlier > 0 {
		fmt.Fprintf(&lines, "... %d earlier\n", earlier)
		kept = kept[earlier:]
	}
	for _, event := range kept {
		fmt.Fprintf(&lines, "%+.3fs %v\n", event.at.Sub(since).Seconds(), event.fields)
	}
	return lines.String()
}

// reportLines bounds a Report: a stuck retry may emit an event every few milliseconds, and its
// latest events show where it stands.
const reportLines = 300

// report lists every event kept, one per line, with its time relative to since.
func (e *Events) report(since time.Time) string {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	var lines strings.Builder
	for _, event := range e.events {
		fmt.Fprintf(&lines, "%+.3fs %v\n", event.at.Sub(since).Seconds(), event.fields)
	}
	return lines.String()
}

func holds(fields map[string]any, values map[string]string) bool {
	for key, value := range values {
		found := field(fields, key)
		if found == nil || fmt.Sprint(found) != value {
			return false
		}
	}
	return true
}

// field is the value at a dotted key of an event's nested fields ("project.name"), nil when
// it is missing.
func field(fields map[string]any, key string) any {
	head, rest, nested := strings.Cut(key, ".")
	if !nested {
		return fields[key]
	}
	inner, isMap := fields[head].(map[string]any)
	if !isMap {
		return nil
	}
	return field(inner, rest)
}
