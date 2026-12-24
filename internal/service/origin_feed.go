package service

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire"

	"github.com/govengers/builder/internal/model"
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

// retry marks projects whose read failed as changed again.
func (c *projectChanges) retry(projects []uuid.UUID) {
	c.mutex.Lock()
	for _, project := range projects {
		c.changed[project] = true
	}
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
		s.compareChanges(ctx, changes)
	}
}

// compareChanges compares the changed projects, and on a resync every mirrored one, whose targets
// alone are then kept; a project whose read failed is compared again after the retry ladder's
// first rung.
func (s *OriginService) compareChanges(ctx context.Context, changes *projectChanges) {
	changed, resync := changes.take()
	listed := false
	if resync {
		for _, id := range s.mirroredIDs(ctx, "origin.resync") { // retried until it succeeds or the period ends
			changed[id] = true
		}
		listed = ctx.Err() == nil
	}
	if listed {
		s.keepTargets(changed)
		for _, id := range s.waitedProjects() { // one that lost its mirror meanwhile wakes its runs
			changed[id] = true
		}
	}
	var moved, unread []uuid.UUID
	for project := range changed {
		switch isMoved, read := s.compare(ctx, project); {
		case !read:
			unread = append(unread, project)
		case isMoved:
			moved = append(moved, project)
		}
	}
	if ctx.Err() != nil {
		return // the period ended during the reads: nothing is loaded and no fetch is asked for
	}
	if len(unread) > 0 {
		retry := time.AfterFunc(s.ladder[0], func() { changes.retry(unread) })
		context.AfterFunc(ctx, func() { retry.Stop() }) // the leading period's end stops it
	}
	if listed {
		s.targetsLoaded()
	}
	// only now: a delivery answered as loading, which its sender does not retry, came before these
	// fetches, which therefore see its push
	for _, project := range moved {
		s.Request(project)
	}
}

// mirroredIDs reads the mirrored projects; a failed read is recorded and tried again on the retry
// ladder's rungs, its last one repeating, until it succeeds or the leading period ends.
func (s *OriginService) mirroredIDs(ctx context.Context, name string) []uuid.UUID {
	for attempt := 0; ; attempt++ {
		ids, err := s.listMirrored(ctx)
		if err == nil {
			return ids
		}
		s.record(ctx, name, uuid.Nil, err)
		retry := time.NewTimer(s.ladder[min(attempt, len(s.ladder)-1)])
		select {
		case <-ctx.Done():
			retry.Stop()
			return nil
		case <-retry.C:
		}
	}
}

// listMirrored is one bounded read of the mirrored projects.
func (s *OriginService) listMirrored(ctx context.Context) ([]uuid.UUID, error) {
	ctx, cancel := s.within(ctx, recordAttemptTimeout)
	defer cancel()
	return s.projects.MirroredIDs(ctx)
}

// compare answers moved for a project whose mirrored origin the service has not seen at its
// current origin generation, which the caller then requests a fetch of; a project gone or no
// longer mirrored loses its retries and stale status. A failed read answers read false: the project's webhook target is dropped until a read
// succeeds (fail closed: a rotated or cleared secret must not keep verifying), and the caller
// compares it again.
func (s *OriginService) compare(ctx context.Context, id uuid.UUID) (moved, read bool) {
	reading, cancel := s.within(ctx, recordAttemptTimeout)
	defer cancel()
	project, err := s.projects.ByID(reading, id)
	if err != nil && !errors.Is(err, model.ErrNotFound) {
		s.forgetTarget(id)
		s.unsee(id) // the read that succeeds asks for a fetch: deliveries are refused until then
		if ctx.Err() == nil {
			s.record(ctx, "origin.compare", id, err)
		}
		return false, ctx.Err() != nil
	}
	if err != nil || !project.Mirrored() || project.DefaultBranch == nil {
		s.forgetTarget(id) // gone, or not mirrored (anymore): nothing to fetch, no webhook
		s.mutex.Lock()
		if state, found := s.states[id]; found {
			state.seen = false
			s.forget(id, state)
		}
		waiting := s.waitingRuns(id) // nothing to wait for anymore
		s.mutex.Unlock()
		s.wake(waiting)
		return false, true
	}
	s.rememberTarget(ctx, project)
	s.mutex.Lock()
	state := s.state(id)
	seen := state.seen && state.generation == project.OriginGeneration
	state.seen, state.generation = true, project.OriginGeneration
	s.mutex.Unlock()
	return !seen, true
}

// unsee makes the project's next successful read count as a moved origin.
func (s *OriginService) unsee(id uuid.UUID) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if state, found := s.states[id]; found {
		state.seen = false
	}
}

// targetRegistry is the mirrored projects by name as the webhook route verifies against them,
// their secrets opened once and kept current by the change feed, so an unauthenticated delivery
// costs no query and no unsealing (B112).
type targetRegistry struct {
	mutex  sync.Mutex
	byName map[string]WebhookTarget
	names  map[uuid.UUID]string
	// loaded is set once the leading period's first resync compared every mirrored project.
	loaded bool
}

// WebhookTarget answers the mirrored project of a webhook path, while the server leads;
// ErrTargetsLoading until the leading period's first resync loaded the targets.
func (s *OriginService) WebhookTarget(name string) (WebhookTarget, bool, error) {
	s.targets.mutex.Lock()
	defer s.targets.mutex.Unlock()
	if !s.targets.loaded {
		return WebhookTarget{}, false, ErrTargetsLoading
	}
	target, found := s.targets.byName[name]
	return target, found, nil
}

func (s *OriginService) targetsLoaded() {
	s.targets.mutex.Lock()
	defer s.targets.mutex.Unlock()
	s.targets.loaded = true
}

// keepTargets forgets every target a resync did not list: a project that stopped being mirrored
// while the feed was disconnected.
func (s *OriginService) keepTargets(mirrored map[uuid.UUID]bool) {
	s.targets.mutex.Lock()
	defer s.targets.mutex.Unlock()
	for id, name := range s.targets.names {
		if !mirrored[id] {
			delete(s.targets.byName, name)
			delete(s.targets.names, id)
		}
	}
}

// rememberTarget opens the project's webhook secrets; a project whose secrets do not open has no
// target, so its deliveries are unauthenticated.
func (s *OriginService) rememberTarget(ctx context.Context, project *model.Project) {
	keys, err := s.secrets.OpenWebhookKeys(*project)
	if err != nil {
		s.record(ctx, "origin.webhook_secret", project.ID, err)
		s.forgetTarget(project.ID)
		return
	}
	s.targets.mutex.Lock()
	defer s.targets.mutex.Unlock()
	s.targets.byName[project.Name] = WebhookTarget{
		Project: project.ID, Keys: keys, Selection: MirrorSelection{DefaultBranch: *project.DefaultBranch, Patterns: project.Protected()},
	}
	s.targets.names[project.ID] = project.Name
}

func (s *OriginService) forgetTarget(id uuid.UUID) {
	s.targets.mutex.Lock()
	defer s.targets.mutex.Unlock()
	if name, found := s.targets.names[id]; found {
		delete(s.targets.byName, name)
		delete(s.targets.names, id)
	}
}

// forgetTargets empties the targets at the end of a leading period: a standby takes no delivery.
func (s *OriginService) forgetTargets() {
	s.targets.mutex.Lock()
	defer s.targets.mutex.Unlock()
	s.targets.byName, s.targets.names, s.targets.loaded = map[string]WebhookTarget{}, map[uuid.UUID]string{}, false
}
