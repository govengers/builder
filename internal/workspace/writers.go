package workspace

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"sync"
	"time"

	wideevent "github.com/govengers/wide-event-logger"
)

// maximumWriters is how many write a preparation's files beside one another: a checkout is
// processor time, mostly the writing, and eight were no faster than four.
const maximumWriters = 4

// writers is how many write a preparation's files: never more than the processors Go runs on, which
// a cgroup's limit bounds.
func writers() int { return min(maximumWriters, runtime.GOMAXPROCS(0)) }

// writeTree writes every entry of the tree into the workspace and hashes each written file into
// the index. The listing makes the directories as it streams them and hands files and symlinks to
// the writers, each with a cat-file of its own, one update-index behind them all; the directories
// get their times once all writers ended. The first failure ends the others, and it is the one
// answered. Nothing outlives the call, a panic included. How long it took is said on the unit of
// work's event as checkout.files_seconds.
func (w *Workspaces) writeTree(ctx context.Context, preparation Preparation) (err error) {
	began := time.Now()
	defer func() { wideevent.FromContext(ctx).Float64("checkout.files_seconds", time.Since(began).Seconds()) }()
	root, err := os.OpenRoot(preparation.Directory)
	if err != nil {
		return fmt.Errorf("workspace: open %s: %w", preparation.Directory, err)
	}
	defer func() { _ = root.Close() }() // nothing is written through it afterwards
	running, stop := context.WithCancel(ctx)
	defer stop()
	index, err := w.startIndexing(running, preparation.Directory, preparation.Tree)
	if err != nil {
		return err
	}
	team := &writing{files: make(chan entry), failure: firstFailure{stop: stop}}
	ended := false
	defer func() {
		if !ended { // a panic below: every git is stopped and waited for before it goes on
			stop()
			team.end()
			_ = index.close(errPanicked)
		}
	}()
	for range w.writers {
		opened, err := w.openSession(running, root, preparation.Source, preparation.Directory, index)
		if err != nil {
			team.failure.record(err)
			break
		}
		team.group.Go(func() { opened.writeAll(team.files, team.failure.record) })
	}
	directories := w.handOut(running, root, preparation, team)
	ended = true
	team.end()
	if err := index.close(team.failure.get()); err != nil {
		return err
	}
	for _, directory := range directories { // no entry is made any more
		if err := setTime(root, directory.path, directory.id); err != nil {
			return err
		}
	}
	return nil
}

// writing is the writers of one tree: what they take their files from and how they failed.
type writing struct {
	files   chan entry
	group   sync.WaitGroup
	failure firstFailure
}

// end lets the writers know that no file comes any more and waits for them.
func (t *writing) end() {
	close(t.files)
	t.group.Wait()
}

// handOut lists the tree, makes its directories and hands its files and links to the writers, until
// the listing or a writer fails. It answers the directories made.
func (w *Workspaces) handOut(ctx context.Context, root *os.Root, preparation Preparation, team *writing) []entry {
	var directories []entry
	if team.failure.get() != nil {
		return directories
	}
	listed := w.eachEntry(ctx, preparation.Source, preparation.Tree, func(listed entry) error {
		if err := team.failure.get(); err != nil {
			return err
		}
		w.beforeWrite(listed)
		if listed.isDirectory() {
			directories = append(directories, listed)
			return makeDirectory(root, listed)
		}
		team.files <- listed // a writer takes it: one that failed still takes what comes
		return nil
	})
	if listed != nil {
		team.failure.record(listed)
	}
	return directories
}

// firstFailure keeps the first failure of a writing, the tree's fault before any other (it is the
// run's, and trying again would not help it), and stops the git processes at it.
type firstFailure struct {
	mutex sync.Mutex
	err   error
	stop  func()
}

func (f *firstFailure) record(err error) {
	f.mutex.Lock()
	if f.err == nil || errors.Is(err, ErrTree) && !errors.Is(f.err, ErrTree) {
		f.err = err
	}
	f.mutex.Unlock()
	f.stop()
}

func (f *firstFailure) get() error {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	return f.err
}

// writeAll writes the files as they come until there are none left and ends the session. After a
// failure, a panic included (CON-001), it drops what still comes, so that nothing waits for it.
func (s *session) writeAll(files <-chan entry, failed func(err error)) {
	err := <-goRun(func() error {
		for listed := range files {
			if err := s.write(listed); err != nil {
				return err
			}
		}
		return nil
	}, failed)
	if err = s.close(err); err != nil {
		failed(err)
	}
	for range files {
		continue // the rest is dropped
	}
}
