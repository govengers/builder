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
// holds them and waits for the lock. The one exception is the change of originUrl, an admin's and
// rare: it holds the lock across its row's transaction and the mirror's reset, which takes no hold.
type ProjectLocks struct {
	locks sync.Map // uuid.UUID -> *sync.Mutex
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
