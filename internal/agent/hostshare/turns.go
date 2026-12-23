package hostshare

import (
	"context"
	"sync"
)

// turns admit one holder per key at a time; a key nobody holds or waits for is forgotten.
type turns struct {
	mutex sync.Mutex
	keys  map[string]*turn
}

// turn is one key's: its slot, and how many hold or wait for it.
type turn struct {
	slot  chan struct{}
	users int
}

func newTurns() *turns { return &turns{keys: map[string]*turn{}} }

// admit waits, until ctx ends, for the key's turn and answers its release.
func (t *turns) admit(ctx context.Context, key string) (func(), error) {
	t.mutex.Lock()
	held := t.keys[key]
	if held == nil {
		held = &turn{slot: make(chan struct{}, 1)}
		t.keys[key] = held
	}
	held.users++
	t.mutex.Unlock()
	leave := func() {
		t.mutex.Lock()
		defer t.mutex.Unlock()
		if held.users--; held.users == 0 {
			delete(t.keys, key)
		}
	}
	select {
	case held.slot <- struct{}{}:
		return func() { <-held.slot; leave() }, nil
	case <-ctx.Done():
		leave()
		return nil, ctx.Err()
	}
}

// count is how many keys have a holder or a waiter.
func (t *turns) count() int {
	t.mutex.Lock()
	defer t.mutex.Unlock()
	return len(t.keys)
}
