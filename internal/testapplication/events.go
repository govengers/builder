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

// awaitDeadline bounds an Await: a deadline, never a poll. Generous, because it only ends a test
// that already failed: on a two-core CI runner under -race, a run of the controller tests that
// shares the processor with the 48 MiB log of the slow-reader test takes over 10 s to be judged.
const awaitDeadline = 30 * time.Second

// Events is a wide-event emitter that keeps what it got, for tests that assert what a unit of
// work recorded (LOG-014).
type Events struct {
	mutex   sync.Mutex
	events  []map[string]any
	emitted chan struct{} // closed and replaced by every Emit
}

// Emit keeps the event's fields and wakes every Await.
func (e *Events) Emit(we *wideevent.Event) {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	e.events = append(e.events, we.FieldsMap())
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

// Await waits until an event whose field key holds value was emitted, pushed by Emit, never
// polled; it fails the test when none came within awaitDeadline.
func (e *Events) Await(t *testing.T, key string, value any) map[string]any {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), awaitDeadline)
	defer cancel()
	for {
		e.mutex.Lock()
		if found := e.matching(key, value); len(found) > 0 {
			e.mutex.Unlock()
			return found[0]
		}
		if e.emitted == nil {
			e.emitted = make(chan struct{})
		}
		emitted := e.emitted
		e.mutex.Unlock()
		select {
		case <-emitted:
		case <-ctx.Done():
			t.Fatalf("no event with %s %v", key, value)
		}
	}
}

// AwaitCount waits until count events whose field key holds value were emitted, as Await does,
// and answers them.
func (e *Events) AwaitCount(t *testing.T, key string, value any, count int) []map[string]any {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), awaitDeadline)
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
			t.Fatalf("fewer than %d events with %s %v", count, key, value)
		}
	}
}

// AwaitFields waits until an event whose fields hold every value, compared as text, was
// emitted, as Await does.
func (e *Events) AwaitFields(t *testing.T, values map[string]string) map[string]any {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), awaitDeadline)
	defer cancel()
	for {
		e.mutex.Lock()
		for _, fields := range e.events {
			if holds(fields, values) {
				e.mutex.Unlock()
				return fields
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
			t.Fatalf("no event with %v", values)
		}
	}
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

func (e *Events) matching(key string, value any) []map[string]any {
	var matching []map[string]any
	for _, fields := range e.events {
		if field(fields, key) == value {
			matching = append(matching, fields)
		}
	}
	return matching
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
