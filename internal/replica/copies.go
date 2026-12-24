package replica

import (
	"context"
	"maps"
	"path/filepath"

	"github.com/google/uuid"
)

// An agent deletes its log once a standby has it (B166): the leader names the file to its
// followers with a mark, and a follower says the mark back once the file, that long, is on its
// disk. Many wait at a time, each on its own mark.

// copyMark begins the value of a file's mark, which every follower asked says back: one that is
// over is no failure of the later ones (the handover's mark is one follower's last word, and is).
const copyMark = "copy-"

// awaitedCopy is the wait for one file: the followers asked, and what to call once.
type awaitedCopy struct {
	asked map[*subscription]struct{}
	done  func()
}

// AwaitCopy asks every follower for the file at path, below the data directory, size bytes of it,
// and calls done, once and on a goroutine of its own: as soon as one of them has it on its disk,
// or none of those asked is left, at once without a follower. ctx ends the wait without done.
func (f *Feed) AwaitCopy(ctx context.Context, path string, size int64, done func()) {
	name, err := filepath.Rel(f.options.Files.directory, path)
	name = filepath.ToSlash(name)
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if err != nil || !copied.MatchString(name) || len(f.followers) == 0 {
		go done() // no follower could ever have it
		return
	}
	value := copyMark + uuid.NewString()
	wait := &awaitedCopy{asked: maps.Clone(f.followers), done: done}
	f.awaited[value] = wait
	context.AfterFunc(ctx, func() {
		f.mutex.Lock()
		defer f.mutex.Unlock()
		delete(f.awaited, value)
	})
	f.publishLocked(Line{Kind: KindFile, Path: name, Size: size, Mark: value})
}

// copiedBack ends the wait of a file's mark a follower said back, if it still waits. The caller
// holds the mutex.
func (f *Feed) copiedBack(value string) {
	if wait := f.awaited[value]; wait != nil {
		delete(f.awaited, value)
		go wait.done()
	}
}

// lost forgets a follower that left or fell behind: what only it was still asked for waits no
// more. The caller holds the mutex.
func (f *Feed) lost(follower *subscription) {
	for value, wait := range f.awaited {
		if _, asked := wait.asked[follower]; !asked {
			continue
		}
		delete(wait.asked, follower)
		if len(wait.asked) == 0 {
			delete(f.awaited, value)
			go wait.done()
		}
	}
}
