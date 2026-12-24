package main

import (
	"context"
	"fmt"
	"time"

	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/datadir"
	"github.com/govengers/builder/internal/leadership"
)

// The check of the server's own data directory, with standbys (B160).
const (
	storageEvery = 5 * time.Second
	storageBound = 10 * time.Second
	// storageQuick is how fast the last check was of a server worth handing over to: storage that
	// is slow for every server moves nobody.
	storageQuick = time.Second
)

// ownStorage is what the checks of the data directory say about leading.
type ownStorage struct {
	watch *datadir.Watch
	// checked gets a value after each check.
	checked <-chan struct{}
}

// mayLead says whether the server may queue for the leadership and take it.
func (s ownStorage) mayLead() bool {
	return s.watch.State().Healthy
}

// healthy says whether a leader whose own storage fails may count on this server.
func (s ownStorage) healthy() bool {
	state := s.watch.State()
	return state.Healthy && state.Err == nil && state.Took < storageQuick
}

// watchStorage checks the directory until ctx ends and answers after the first check, so the
// server does not ask for the leadership before it knows its own disk.
func watchStorage(ctx context.Context, options datadir.WatchOptions, emitter wideevent.Emitter) (ownStorage, error) {
	first := make(chan struct{})
	checked := make(chan struct{}, 1)
	checks, failed := 0, false // of the watch's goroutine alone, which calls Checked
	options.Checked = func(state datadir.CheckState) {
		changed := failed == state.Healthy || (checks == 0 && !state.Healthy)
		if checks == 0 {
			close(first)
		}
		checks++
		select {
		case checked <- struct{}{}:
		default: // one is waiting already
		}
		if changed {
			failed = !state.Healthy
			reportStorage(emitter, state) // after the wake: the output may lie on the failed disk
		}
	}
	watch, err := datadir.NewWatch(&options)
	if err != nil {
		return ownStorage{}, err
	}
	go func() {
		defer func() {
			if value := recover(); value != nil { // CON-001
				we := wideevent.Begin(emitter, "storage.watch")
				we.Failure(fmt.Errorf("the data directory's watch panicked: %v", value))
				we.Emit()
			}
		}()
		watch.Run(ctx)
	}()
	select {
	case <-first:
	case <-ctx.Done():
		return ownStorage{}, ctx.Err()
	}
	return ownStorage{watch: watch, checked: checked}, nil
}

// guardByStorage lets the server's own disk decide whether it leads. Without standbys there is
// nobody to leave the leadership to, so nothing is checked.
func guardByStorage(ctx context.Context, values *configuration, emitter wideevent.Emitter, options *leadership.Options, check func(string) error) error {
	if !values.standbys {
		return nil
	}
	storage, err := watchStorage(ctx, datadir.WatchOptions{Directory: values.execution.dataDirectory, Every: storageEvery, Bound: storageBound, Check: check}, emitter)
	if err != nil {
		return err
	}
	options.MayLead, options.Healthy, options.Checked = storage.mayLead, storage.healthy, storage.checked
	return nil
}

// reportStorage says on an event that the data directory went bad or came back.
func reportStorage(emitter wideevent.Emitter, state datadir.CheckState) {
	we := wideevent.Begin(emitter, "storage.health")
	we.Bool("storage.healthy", state.Healthy).Int64("storage.check_ms", state.Took.Milliseconds())
	if state.Err != nil {
		we.Err("storage.error", state.Err).Bool("degraded", true)
	}
	we.Success()
	we.Emit()
}
