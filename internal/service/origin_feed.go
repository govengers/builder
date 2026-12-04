package service

import (
	"context"
	"sync"

	"github.com/google/uuid"
	"github.com/govengers/livewire"
)

// projectsTable is the table whose changes tell the origin service of a project created with a
// mirrored origin or a change of its origin generation (B112 (4)).
const projectsTable = "projects"

// projectChanges collects the feed's changed projects for the following goroutine: the feed's
// callbacks must return at once.
type projectChanges struct {
	mutex   sync.Mutex
	changed map[uuid.UUID]bool
	resync  bool
	signal  chan struct{}
}

func newProjectChanges() *projectChanges {
	return &projectChanges{changed: map[uuid.UUID]bool{}, signal: make(chan struct{}, 1)}
}

func (c *projectChanges) onChange(change livewire.Change) {
	if change.Table != projectsTable {
		return
	}
	project, err := uuid.Parse(change.ID)
	if err != nil {
		return
	}
	c.mutex.Lock()
	c.changed[project] = true
	c.mutex.Unlock()
	c.wake()
}

// onResync asks for every mirrored project to be compared again: changes may have been missed.
func (c *projectChanges) onResync() {
	c.mutex.Lock()
	c.resync = true
	c.mutex.Unlock()
	c.wake()
}

func (c *projectChanges) wake() {
	select {
	case c.signal <- struct{}{}:
	default:
	}
}

// take answers the changed projects and whether a resync is due, and empties the set.
func (c *projectChanges) take() (map[uuid.UUID]bool, bool) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	changed, resync := c.changed, c.resync
	c.changed, c.resync = map[uuid.UUID]bool{}, false
	return changed, resync
}

// follow reads the projects' changes after their commits and requests a fetch of every project
// whose mirrored origin is new or whose origin generation moved (B112 (4)). Its first resync, at
// the feed's first connect, requests every mirrored project: the leading period's fetches
// (B112 (5)).
func (s *OriginService) follow(ctx context.Context) {
	changes := newProjectChanges()
	go func() {
		if err := s.feed.Run(ctx, changes.onChange, changes.onResync); err != nil && ctx.Err() == nil {
			s.record(ctx, "origin.feed", uuid.Nil, err)
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case <-changes.signal:
		}
		changed, resync := changes.take()
		if resync {
			ids, err := s.projects.MirroredIDs(ctx)
			if err != nil {
				s.record(ctx, "origin.resync", uuid.Nil, err)
			}
			for _, id := range ids {
				changed[id] = true
			}
		}
		for project := range changed {
			s.compare(ctx, project)
		}
	}
}

// compare requests a fetch of a project whose mirrored origin the service has not seen at its
// current origin generation.
func (s *OriginService) compare(ctx context.Context, id uuid.UUID) {
	project, err := s.projects.ByID(ctx, id)
	if err != nil || !project.Mirrored() || project.DefaultBranch == nil {
		return // gone, or not mirrored (anymore): nothing to fetch
	}
	s.mutex.Lock()
	state := s.state(id)
	seen := state.seen && state.generation == project.OriginGeneration
	state.seen, state.generation = true, project.OriginGeneration
	s.mutex.Unlock()
	if !seen {
		s.Request(id)
	}
}
