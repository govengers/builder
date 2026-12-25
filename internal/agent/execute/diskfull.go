package execute

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/datadir"
)

// A job that met a full disk says so only by its exit status, which reads as `red`: a wrong
// verdict where the disk was filled by another run, or by anything else on the volume (B179). So
// the agent looks at its volumes while a command runs. The sandboxes' directories may be a mount
// of their own, a memory disk to keep the builds' writes off the disk, which fills by itself.
const (
	// diskLook is how often: a look is one statfs.
	diskLook = time.Second
	// diskLookBound is the longest a command's start or end waits for a look: a volume that hangs
	// holds neither up.
	diskLookBound = 5 * time.Second
	// A volume is out of room under this much free: a byte count a job's next file can exceed, and
	// a hundredth of its inodes.
	diskFullBytes  = 1 << 30
	diskFullShares = 100
)

func outOfRoom(space datadir.Space) bool {
	return space.Bytes < diskFullBytes || space.Inodes > 0 && space.FreeInodes < space.Inodes/diskFullShares
}

// watchedVolumes are the directories on the volumes a sandbox writes to: the agent's own, where
// its sandboxes' directories lie, and the caches', which may be other volumes than each other's
// and than the data directory's own (as in the compose files), and the runtime's where it is named.
func (e *Executor) watchedVolumes() []string {
	volumes := []string{filepath.Join(e.options.DataDirectory, "agent"), e.cachesDirectory()}
	if e.options.RuntimeVolume != "" {
		volumes = append(volumes, e.options.RuntimeVolume)
	}
	return volumes
}

// sandboxesDirectory holds the directory of each sandbox, its workspace among them. It is no volume
// of watchedVolumes: what is free on a mount there says nothing about the disk.
func (e *Executor) sandboxesDirectory() string {
	return filepath.Join(e.options.DataDirectory, "agent", "sandboxes")
}

// diskWatch is the looks at one command's volumes, made by a goroutine of their own so that a
// look that hangs holds nobody up.
type diskWatch struct {
	// whether a volume, and the sandboxes' directory, were out of room at any look
	volumeFull, workspacesFull atomic.Bool

	last   chan struct{} // closed to ask for a last look and the watch's end
	looked chan struct{} // closed after that look
	end    func()        // ends the watch without waiting; any number of times
}

// watchDisks looks at the volumes at once and then every diskLook. It returns after the first
// look, or when ctx ends or the look takes longer than diskLookBound. A volume that cannot be
// looked at says nothing.
func (e *Executor) watchDisks(ctx context.Context) *diskWatch {
	volumes, workspaces := e.watchedVolumes(), e.sandboxesDirectory()
	watch := &diskWatch{last: make(chan struct{}), looked: make(chan struct{})}
	watch.end = sync.OnceFunc(func() { close(watch.last) })
	first := make(chan struct{})
	lookAt := func(directory string, full *atomic.Bool) {
		if space, err := e.options.spaceOf(directory); err == nil && outOfRoom(space) {
			full.Store(true)
		}
	}
	look := func() {
		lookAt(workspaces, &watch.workspacesFull)
		for _, volume := range volumes {
			lookAt(volume, &watch.volumeFull)
		}
	}
	go func() {
		defer func() {
			if recovered := recover(); recovered != nil && e.options.Emitter != nil {
				wideevent.Begin(e.options.Emitter, "execute.disk_watch").
					Failure(fmt.Errorf("the look at the volumes panicked: %v", recovered)).Emit()
			}
		}()
		look()
		close(first)
		ticker := time.NewTicker(e.options.diskLook)
		defer ticker.Stop()
		for {
			select {
			case <-watch.last:
				look()
				close(watch.looked)
				return
			case <-ticker.C:
				look()
			}
		}
	}()
	awaitLook(ctx, first)
	return watch
}

// wasFull ends the watch with one more look and answers the summary of what was out of room at
// any, "" for nothing. A volume goes first: without a mount of their own the sandboxes' directories
// lie on the agent's volume and are full only with it.
func (w *diskWatch) wasFull(ctx context.Context) string {
	w.end()
	awaitLook(ctx, w.looked)
	switch {
	case w.volumeFull.Load():
		return SummaryDiskFull
	case w.workspacesFull.Load():
		return SummaryWorkspacesFull
	}
	return ""
}

func awaitLook(ctx context.Context, looked <-chan struct{}) {
	bound := time.NewTimer(diskLookBound)
	defer bound.Stop()
	select {
	case <-looked:
	case <-bound.C:
	case <-ctx.Done():
	}
}
