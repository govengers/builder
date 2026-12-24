package datadir

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sync"
	"time"
)

// probePrefix begins the name of the file one Probe makes; a random end keeps it from being any
// file that is there already.
const probePrefix = ".probe-"

// probeName is a name Probe gives its file, and no other: the prefix and rand.Text's characters.
var probeName = regexp.MustCompile(`^` + regexp.QuoteMeta(probePrefix) + `[A-Z2-7]{26}$`)

// removeProbeLeftovers removes the files of probes whose process was killed before it removed
// them. A directory that cannot be read or written is for the check that follows to say.
func removeProbeLeftovers(directory string) {
	root, err := os.OpenRoot(directory)
	if err != nil {
		return
	}
	defer func() { _ = root.Close() }()
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return
	}
	for _, entry := range entries {
		if probeName.MatchString(entry.Name()) && entry.Type().IsRegular() {
			_ = root.Remove(entry.Name())
		}
	}
}

// firstCleaningProbe is Probe, with the leftovers removed before the first one: in the check, so
// that a disk that hangs holds it up no longer than a check's bound.
func firstCleaningProbe() func(directory string) error {
	var once sync.Once
	return func(directory string) error {
		once.Do(func() { removeProbeLeftovers(directory) })
		return Probe(directory)
	}
}

// Probe says whether the directory's disk takes a write: a new file of its own written and synced,
// read back and removed. It may block for as long as the disk does.
func Probe(directory string) (failed error) {
	root, err := os.OpenRoot(directory)
	if err != nil {
		return err
	}
	defer func() { failed = errors.Join(failed, root.Close()) }()
	name := probePrefix + rand.Text()
	file, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer func() {
		if removed := root.Remove(name); !errors.Is(removed, fs.ErrNotExist) {
			failed = errors.Join(failed, removed)
		}
	}()
	content := []byte(name)
	_, err = file.Write(content)
	if err := errors.Join(err, file.Sync(), file.Close()); err != nil {
		return err
	}
	read, err := root.ReadFile(name)
	if err == nil && !bytes.Equal(read, content) {
		err = fmt.Errorf("%s: read other bytes than written", filepath.Join(directory, name))
	}
	return err
}

// failuresToUnhealthy is how many checks in a row fail before a directory counts as unhealthy.
const failuresToUnhealthy = 2

// errHung is a check that did not come back within its bound.
var errHung = errors.New("the data directory's check did not come back in time")

// CheckState is what a Watch knows of its directory.
type CheckState struct {
	// Healthy is a directory checked at least once whose last two checks did not both fail.
	Healthy bool
	// Took is how long the last check took, the bound for one that did not come back.
	Took time.Duration
	// Err is why the last check failed, nil for one that passed.
	Err error
}

// WatchOptions configure a Watch. Directory, Every and Bound are required.
type WatchOptions struct {
	Directory string
	// Every is the time from one check's start to the next's, Bound how long one may take.
	Every, Bound time.Duration
	// Check checks the directory; nil is Probe, after the leftovers of killed probes were removed.
	Check func(directory string) error
	// Checked is called after every check with what is then known; nil tells nobody.
	Checked func(CheckState)
}

// Watch checks a data directory again and again (design B160). A check that hangs cannot be
// ended: it is waited for, and no second one starts beside it.
type Watch struct {
	options  WatchOptions
	mutex    sync.Mutex
	failures int
	state    CheckState
}

// NewWatch checks the options.
func NewWatch(options *WatchOptions) (*Watch, error) {
	if options == nil || options.Directory == "" || options.Every <= 0 || options.Bound <= 0 {
		return nil, errors.New("data directory watch: Directory, Every and Bound are required")
	}
	watch := &Watch{options: *options}
	if watch.options.Check == nil {
		watch.options.Check = firstCleaningProbe()
	}
	return watch, nil
}

// State is what the checks so far showed.
func (w *Watch) State() CheckState {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	return w.state
}

// Run checks at once and then every Every, from one check's start to the next, until ctx ends; a
// check that takes longer is followed by the next at once, never accompanied by it. A check still
// running at its Bound is a failure, and one again for each further Bound it takes; what it says
// when it comes back after that is dropped.
func (w *Watch) Run(ctx context.Context) {
	var running chan error
	var started time.Time
	counted := false // the running check failed for its time already
	for {
		if running == nil {
			running, started, counted = w.start(), time.Now(), false
		}
		bound := time.NewTimer(w.options.Bound)
		select {
		case err := <-running:
			running = nil
			took := time.Since(started)
			if err == nil && took > w.options.Bound {
				err = errHung // it came back, but too late to count
			}
			if !counted {
				w.record(took, err)
			}
		case <-bound.C:
			counted = true
			w.record(w.options.Bound, errHung)
		case <-ctx.Done():
			bound.Stop()
			return
		}
		bound.Stop()
		if running != nil {
			continue // a hanging check is waited for, its bound again
		}
		select {
		case <-time.After(time.Until(started.Add(w.options.Every))):
		case <-ctx.Done():
			return
		}
	}
}

// start runs one check beside the caller.
func (w *Watch) start() chan error {
	done := make(chan error, 1) // a check that outlives Run ends all the same
	go func() {
		defer func() {
			if value := recover(); value != nil { // CON-001
				done <- fmt.Errorf("the data directory's check panicked: %v", value)
			}
		}()
		done <- w.options.Check(w.options.Directory)
	}()
	return done
}

// record takes one check's result and tells it.
func (w *Watch) record(took time.Duration, err error) {
	w.mutex.Lock()
	if err == nil {
		w.failures = 0
	} else {
		w.failures++
	}
	healthy := w.failures == 0 || w.failures < failuresToUnhealthy && w.state.Healthy
	w.state = CheckState{Healthy: healthy, Took: took, Err: err}
	state := w.state
	w.mutex.Unlock()
	if w.options.Checked != nil {
		w.options.Checked(state)
	}
}
