package service

import (
	"sync"

	"github.com/google/uuid"
)

// ProjectLocks are the projects' admission boundaries (B114): the lock a mirror's publication, every
// change of the trust index and every lookup in it take, and the change of originUrl that resets
// the mirror (B110). Built once in main and handed to each. Under it run only map operations and
// the publication's two ref transactions, never a walk or the wait for a hold of the objects
// (B117): a holder that waited for a hold under the lock would deadlock with a publication that
// holds them and waits for the lock. The one exception is a change that moves the origin's
// generations (its URL, default branch or protected patterns), an admin's and rare: it holds the
// lock across its row's transaction, bounded to 5 s, and the mirror's reset, which takes no hold.
type ProjectLocks struct {
	locks       sync.Map // uuid.UUID -> *sync.Mutex
	generations sync.Map // uuid.UUID -> int64, the origin generation a change committed under the lock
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

// Committed records the origin generation a change of the project committed (B110). Called under
// the project's lock, after the commit: a publication waiting for the lock then compares its
// fetch's generation with it, without a database read (B111: a fetch whose generation moved
// publishes nothing).
func (l *ProjectLocks) Committed(project uuid.UUID, originGeneration int64) {
	l.generations.Store(project, originGeneration)
}

// CommittedGeneration answers the origin generation the project's last change on this server
// committed, false when none did since the start. Read under the project's lock.
func (l *ProjectLocks) CommittedGeneration(project uuid.UUID) (int64, bool) {
	generation, found := l.generations.Load(project)
	if !found {
		return 0, false
	}
	return generation.(int64), true //nolint:forcetypeassert // the map holds these only
}
