package service

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
)

// ProjectLocks are the projects' admission boundaries (B114): the lock a mirror's publication, every
// change of the trust index and every lookup in it take, and the change of originUrl that resets
// the mirror (B110). Built once in main and handed to each. Under it run only map operations and
// the mirror's ref transactions, never a walk or the wait for a hold of the objects (B117): a
// holder that waited for a hold under the lock would deadlock with a publication that holds them
// and waits for the lock. The one exception is a change that moves the origin's generations (its
// URL, default branch or protected patterns), an admin's and rare: it holds the lock across the
// mirror's reset, which takes no hold and is bounded to two minutes (and ends when the server
// stops leading), and its row's statements in the mutation's transaction.
//
// Beside the locks, the origin generation each project's last such change left, as far as this
// server knows it: a publication that waited for the lock compares its fetch's generation with it
// under the lock, without a database read (B111: a fetch whose generation moved publishes nothing).
type ProjectLocks struct {
	locks       sync.Map // uuid.UUID -> chan struct{}, holding one token while the lock is taken
	generations sync.Map // uuid.UUID -> generationNote
	versions    atomic.Uint64
}

// generationNote is what this server knows of a project's origin generation: the one a locking
// read found, or that a change's outcome is unknown (its statements ran in a transaction the
// engine commits, or rolls back, after the change answered, and no locking read settled it since). version orders the notes: only a
// publication that observed a note of unknown and then read the row with a lock may settle it.
type generationNote struct {
	generation int64
	unknown    bool
	version    uint64
}

// NewProjectLocks answers the locks of every project, none taken.
func NewProjectLocks() *ProjectLocks {
	return &ProjectLocks{}
}

// Lock takes the project's lock and answers its release, or ctx's error when ctx ends first: a
// caller waits no longer than its request, so no wait for the lock outlives the call that asked.
func (l *ProjectLocks) Lock(ctx context.Context, project uuid.UUID) (unlock func(), err error) {
	held, _ := l.locks.LoadOrStore(project, make(chan struct{}, 1))
	token := held.(chan struct{}) //nolint:forcetypeassert // the map holds these only
	select {
	case token <- struct{}{}:
		var once sync.Once
		return func() { once.Do(func() { <-token }) }, nil
	case <-ctx.Done():
		return nil, fmt.Errorf("the project's lock: %w", ctx.Err())
	}
}

// Committed notes the origin generation the project's row holds, as a locking read found it after
// a change; under the project's lock.
func (l *ProjectLocks) Committed(project uuid.UUID, originGeneration int64) {
	l.generations.Store(project, generationNote{generation: originGeneration, version: l.versions.Add(1)})
}

// Unknown notes that the outcome of a change of the project is unknown: its statements ran in the
// engine's transaction, which commits or rolls back after the change answered. Under the
// project's lock.
func (l *ProjectLocks) Unknown(project uuid.UUID) {
	l.generations.Store(project, generationNote{unknown: true, version: l.versions.Add(1)})
}

// Observe answers the version of the project's note now and whether it is unknown, which a
// publication takes before it reads the project's row (its fence): with an unknown note it reads
// the row with a lock (generationFence.SettledOriginGeneration). No note is unknown too: a change
// before this server's start, or on another server, may still be in flight.
func (l *ProjectLocks) Observe(project uuid.UUID) (version uint64, unknown bool) {
	if note, found := l.note(project); found {
		return note.version, note.unknown
	}
	return 0, true
}

// FenceRead is a publication's read of the project's origin generation: the version of the note
// it observed before, and whether it read with a lock, which waits for a change in flight.
type FenceRead struct {
	Observed   uint64
	Generation int64
	Settled    bool
}

// CheckGeneration compares a fetch's origin generation with the one the project's last change
// left, under the project's lock: model.ErrMirrorGenerationMoved when they differ, or when a
// change's outcome is unknown and the publication's read of the row does not settle it. Only a
// locking read taken after the note (one that observed it) settles it, never a plain read, which may
// answer the row from before a commit still in flight.
func (l *ProjectLocks) CheckGeneration(project uuid.UUID, read FenceRead, fetchGeneration int64) error {
	note, found := l.note(project)
	if !found {
		if read.Settled && read.Observed == 0 { // a locking read observed no note: it decides
			l.Committed(project, read.Generation)
		}
		return nil // the fence's read compared the generation
	}
	if note.unknown {
		if !read.Settled || note.version != read.Observed {
			return model.ErrMirrorGenerationMoved
		}
		l.Committed(project, read.Generation)
		note.generation = read.Generation
	}
	if note.generation != fetchGeneration {
		return model.ErrMirrorGenerationMoved
	}
	return nil
}

func (l *ProjectLocks) note(project uuid.UUID) (generationNote, bool) {
	note, found := l.generations.Load(project)
	if !found {
		return generationNote{}, false
	}
	return note.(generationNote), true //nolint:forcetypeassert // the map holds these only
}
