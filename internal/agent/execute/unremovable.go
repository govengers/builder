package execute

import (
	"context"
	"maps"
	"slices"
	"time"

	wideevent "github.com/govengers/wide-event-logger"
)

// A sandbox's directory that cannot be removed, whatever the reason, costs no slot (B86): its
// container, the one part of a sandbox that may still run, is gone before the directory is touched.
// The executor keeps its path, says it on an event and in Unremovable, and tries it again now and
// then. Its space is the disk's, so the disk bounds count it. An agent that starts over finds it
// among the leftovers, fails on it again and goes on.

// removeSandboxDirectory removes a sandbox's directory, or keeps it for RemoveUnremovableEvery.
func (e *Executor) removeSandboxDirectory(path string) {
	err := e.options.removeTree(path)
	e.mutex.Lock()
	_, kept := e.unremovable[path]
	if err == nil {
		delete(e.unremovable, path)
	} else {
		e.unremovable[path] = struct{}{}
	}
	e.metrics.unremovable.Set(float64(len(e.unremovable)))
	e.mutex.Unlock()
	if kept == (err != nil) || e.options.Emitter == nil { // said when it is kept and when it goes, not at each attempt
		return
	}
	we := wideevent.Begin(e.options.Emitter, "execute.unremovable").String("sandbox.directory", path)
	defer we.Emit()
	if err != nil {
		we.Failure(err)
		return
	}
	we.Success()
}

// Unremovable is the number of sandbox directories that could not be removed and are still there.
func (e *Executor) Unremovable() int {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	return len(e.unremovable)
}

// RemoveUnremovable tries the kept directories again.
func (e *Executor) RemoveUnremovable() {
	e.mutex.Lock()
	paths := slices.Collect(maps.Keys(e.unremovable))
	e.mutex.Unlock()
	for _, path := range paths {
		e.removeSandboxDirectory(path)
	}
}

// RemoveUnremovableEvery runs RemoveUnremovable every interval until ctx ends.
func (e *Executor) RemoveUnremovableEvery(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			e.RemoveUnremovable()
		case <-ctx.Done():
			return
		}
	}
}
