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
// the agent looks at its volumes while a command runs.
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

// diskWatch is the looks at one command's volumes, made by a goroutine of their own so that a
// look that hangs holds nobody up.
type diskWatch struct {
	full   atomic.Bool
	last   chan struct{} // closed to ask for a last look and the watch's end
	looked chan struct{} // closed after that look
	end    func()        // ends the watch without waiting; any number of times
}

// watchDisks looks at the volumes at once and then every diskLook. It returns after the first
// look, or when ctx ends or the look takes longer than diskLookBound. A volume that cannot be
// looked at says nothing.
func (e *Executor) watchDisks(ctx context.Context) *diskWatch {
	volumes := e.watchedVolumes()
	watch := &diskWatch{last: make(chan struct{}), looked: make(chan struct{})}
	watch.end = sync.OnceFunc(func() { close(watch.last) })
	first := make(chan struct{})
	look := func() {
		for _, volume := range volumes {
			if space, err := e.options.spaceOf(volume); err == nil && outOfRoom(space) {
				watch.full.Store(true)
			}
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

// wasFull ends the watch with one more look and says whether a volume was out of room at any.
func (w *diskWatch) wasFull(ctx context.Context) bool {
	w.end()
	awaitLook(ctx, w.looked)
	return w.full.Load()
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
