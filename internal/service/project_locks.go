package service

import (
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
// mirror's reset, which takes no hold and is bounded to two minutes (and ends at the server's
// shutdown), and its row's transaction, bounded to 5 s, and the settling read after a commit that
// did not answer, another 5 s at most.
//
// Beside the locks, the origin generation each project's last such change left, as far as this
// server knows it: a publication that waited for the lock compares its fetch's generation with it
// under the lock, without a database read (B111: a fetch whose generation moved publishes nothing).
type ProjectLocks struct {
	locks       sync.Map // uuid.UUID -> *sync.Mutex
	generations sync.Map // uuid.UUID -> generationNote
	versions    atomic.Uint64
}

// generationNote is what this server knows of a project's origin generation: the one a change
// committed or a locking read found, or that a change's outcome is unknown (its commit was
// attempted, no answer came and no locking read settled it). version orders the notes: only a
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

// Lock takes the project's lock and answers its release.
func (l *ProjectLocks) Lock(project uuid.UUID) (unlock func()) {
	held, _ := l.locks.LoadOrStore(project, &sync.Mutex{})
	mutex := held.(*sync.Mutex) //nolint:forcetypeassert // the map holds these only
	mutex.Lock()
	return mutex.Unlock
}

// Committed notes the origin generation a change of the project committed, or that its row holds
// as read after a change; under the project's lock.
func (l *ProjectLocks) Committed(project uuid.UUID, originGeneration int64) {
	l.generations.Store(project, generationNote{generation: originGeneration, version: l.versions.Add(1)})
}

// Unknown notes that the outcome of a change of the project is unknown: its commit was attempted,
// no answer came, and no locking read of the row settled it since. Under the project's lock.
func (l *ProjectLocks) Unknown(project uuid.UUID) {
	l.generations.Store(project, generationNote{unknown: true, version: l.versions.Add(1)})
}

// Observe answers the version of the project's note now and whether it is unknown, which a
// publication takes before it reads the project's row (its fence): with an unknown note it reads
// the row with a lock (generationFence.SettledOriginGeneration).
func (l *ProjectLocks) Observe(project uuid.UUID) (version uint64, unknown bool) {
	if note, found := l.note(project); found {
		return note.version, note.unknown
	}
	return 0, false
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
		return nil // no change on this server since its start: the fence's read decides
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
