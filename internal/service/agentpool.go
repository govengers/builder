package service

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// PoolProjects reads the pool's targets from the record: the images every project runs (B91, B135).
type PoolProjects interface {
	Images(ctx context.Context) ([]model.ProjectImage, error)
}

// agentPool is the leader's side of the agents' pool (B83, B91), the first step of W9b: the
// targets it sends, each change under a generation of its own, and the newest report of every
// agent, whose digests resolve a run's manifest at its assignment. Ready sandboxes are W9b's: every
// target asks for none, so a report names the targets' digests only.
type agentPool struct {
	projects PoolProjects

	mutex      sync.Mutex
	generation int64
	targets    []protocol.PoolTarget
	// reports are the newest report of each agent's current connection: per project, the digest it
	// read per reference. Manifests and the record's answers (B74) read nothing else.
	reports map[uuid.UUID]map[uuid.UUID]map[string]string
	// pulls are the pulls of each agent's newest report, by reference; pulling the images coming
	// by it, as the record shall keep them, and recorded as it does. ceased is when a reference
	// stopped coming at an agent, kept as long as departed.
	pulls    map[uuid.UUID]map[string]protocol.PoolPull
	pulling  map[uuid.UUID][]string
	recorded map[uuid.UUID][]string
	ceased   map[string]time.Time
	// holds are, for the routing alone, the images each current connection reported: those of its
	// newest report, and former targets' of earlier ones. departed is when a connection that had
	// reported an image last went, or a hold of it was dropped; it is kept for departuresKept, the
	// longest a routing waits after it.
	holds          map[uuid.UUID]map[projectImage]bool
	departed       map[projectImage]time.Time
	departuresKept time.Duration
}

// projectImage is a project's image as a pool report names it.
type projectImage struct {
	project   uuid.UUID
	reference string
}

// imageRoutes is what the routing reads of the pool at one moment, now.
type imageRoutes struct {
	now      time.Time
	holds    map[uuid.UUID]map[projectImage]bool
	departed map[projectImage]time.Time
	// coming are the references some connected agent pulls or is to pull, ceased when one stopped
	// being that at an agent.
	coming map[string]bool
	ceased map[string]time.Time
}

func newAgentPool(projects PoolProjects, departuresKept time.Duration) *agentPool {
	return &agentPool{
		projects: projects, departuresKept: departuresKept, targets: []protocol.PoolTarget{}, reports: map[uuid.UUID]map[uuid.UUID]map[string]string{},
		pulls: map[uuid.UUID]map[string]protocol.PoolPull{}, pulling: map[uuid.UUID][]string{},
		recorded: map[uuid.UUID][]string{}, ceased: map[string]time.Time{},
		holds: map[uuid.UUID]map[projectImage]bool{}, departed: map[projectImage]time.Time{},
	}
}

// Targets answers the current targets and their generation, a welcome's (B91).
func (p *agentPool) Targets() ([]protocol.PoolTarget, int64) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	return slices.Clone(p.targets), p.generation
}

// refresh reads the targets from the record; changed, they get the next generation and the frame
// that announces them, nil otherwise.
func (p *agentPool) refresh(ctx context.Context) (*protocol.PoolTargets, error) {
	images, err := p.projects.Images(ctx)
	if err != nil {
		return nil, fmt.Errorf("the pool's targets: %w", err)
	}
	targets := make([]protocol.PoolTarget, 0, len(images))
	for _, image := range images {
		targets = append(targets, protocol.PoolTarget{Project: image.Project, ProjectName: image.Name, Image: image.Image, Fixtures: []json.RawMessage{}})
	}
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if p.generation > 0 && slices.EqualFunc(p.targets, targets, sameTarget) {
		return nil, nil //nolint:nilnil // nothing changed: no frame
	}
	p.generation++
	p.targets = targets
	for agent := range p.holds {
		p.dropUnnamedTargets(agent)
	}
	return &protocol.PoolTargets{Type: protocol.TypePoolTargets, Generation: p.generation, Targets: slices.Clone(targets)}, nil
}

// dropUnnamedTargets drops the agent's holds of targets its newest report does not name: the hold
// is from before the reference was a target again, or the agent lost the image, or its lookup
// failed this time. A run of the image waits for a report anew, as after a departure. The caller
// holds the mutex.
func (p *agentPool) dropUnnamedTargets(agent uuid.UUID) {
	now := time.Now()
	p.expireDepartures(now)
	for image := range p.holds[agent] {
		if p.targeted(image) && p.reports[agent][image.project][image.reference] == "" {
			delete(p.holds[agent], image)
			p.departed[image] = now
		}
	}
}

// expireDepartures forgets the departures no routing waits after any more; the caller holds the
// mutex.
func (p *agentPool) expireDepartures(now time.Time) {
	maps.DeleteFunc(p.departed, func(_ projectImage, departed time.Time) bool { return now.Sub(departed) >= p.departuresKept })
	maps.DeleteFunc(p.ceased, func(_ string, ceased time.Time) bool { return now.Sub(ceased) >= p.departuresKept })
}

// sameTarget says whether two targets ask the same of an agent.
func sameTarget(left, right protocol.PoolTarget) bool {
	return left.Project == right.Project && left.ProjectName == right.ProjectName && left.Image == right.Image && left.ReadySandboxes == right.ReadySandboxes && left.Base == nil && right.Base == nil
}

// report keeps an agent's newest report, replacing the one before. For the routing, an image that
// is no target any more stays held while the connection lasts: a run queued before its project
// changed its image still finds its agent.
func (p *agentPool) report(agent uuid.UUID, pool protocol.Pool) (changed bool) {
	projects := make(map[uuid.UUID]map[string]string, len(pool.Projects))
	// An agent that sends a project once per image is read as one that sends it once: a digest lost
	// here would leave its key out of the record's lookup, and its red hidden (B74).
	for _, project := range pool.Projects {
		if known := projects[project.Project]; known != nil {
			maps.Copy(known, project.Digests)
			continue
		}
		projects[project.Project] = project.Digests
	}
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.reports[agent] = projects
	pulls := make(map[string]protocol.PoolPull, len(pool.Pulls))
	for _, pull := range pool.Pulls {
		pulls[pull.Image] = pull
	}
	p.cease(agent, pulls)
	p.pulls[agent] = pulls
	p.pulling[agent] = comingImages(pool.Pulls)
	held := p.holds[agent]
	if held == nil {
		held = map[projectImage]bool{}
		p.holds[agent] = held
	}
	for project, digests := range projects {
		for reference, digest := range digests {
			if digest != "" {
				held[projectImage{project: project, reference: reference}] = true
			}
		}
	}
	p.dropUnnamedTargets(agent)
	return !slices.Equal(p.pulling[agent], p.recorded[agent])
}

// cease notes which references the agent's pulls no longer bring, with next its new ones; the
// caller holds the mutex.
func (p *agentPool) cease(agent uuid.UUID, next map[string]protocol.PoolPull) {
	now := time.Now()
	for reference, pull := range p.pulls[agent] {
		if after, named := next[reference]; isComing(pull) && (!named || !isComing(after)) {
			p.ceased[reference] = now
		}
	}
}

// targeted says whether image is its project's target; the caller holds the mutex.
func (p *agentPool) targeted(image projectImage) bool {
	return slices.ContainsFunc(p.targets, func(target protocol.PoolTarget) bool {
		return target.Project == image.project && target.Image == image.reference
	})
}

// forget drops an agent's report: its connection ended, its runtime may change meanwhile. In the
// same step its images are noted as departed, so no reader of routes sees them neither held nor
// gone a moment ago.
func (p *agentPool) forget(agent uuid.UUID) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	now := time.Now()
	p.expireDepartures(now)
	for image := range p.holds[agent] {
		p.departed[image] = now
	}
	p.cease(agent, nil)
	delete(p.holds, agent)
	delete(p.reports, agent)
	delete(p.pulls, agent)
	delete(p.pulling, agent)
	delete(p.recorded, agent) // a new connection's record holds none
}

// routes is one consistent copy of what the routing reads.
func (p *agentPool) routes() imageRoutes {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	now := time.Now()
	p.expireDepartures(now)
	holds := make(map[uuid.UUID]map[projectImage]bool, len(p.holds))
	for agent, held := range p.holds {
		holds[agent] = maps.Clone(held)
	}
	coming := map[string]bool{}
	for _, pulls := range p.pulls {
		for reference, pull := range pulls {
			if isComing(pull) {
				coming[reference] = true
			}
		}
	}
	return imageRoutes{now: now, holds: holds, departed: maps.Clone(p.departed), coming: coming, ceased: maps.Clone(p.ceased)}
}

// PullFailure answers why the agent's last pull of reference failed or, where its newest report
// names none, the first other agent's by key: the run may have gone to one that never tried. Empty
// when no report names a failure.
func (p *agentPool) PullFailure(agent uuid.UUID, reference string) string {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if reason := p.pulls[agent][reference].Reason; reason != "" {
		return reason
	}
	for _, other := range slices.SortedFunc(maps.Keys(p.pulls), func(left, right uuid.UUID) int { return slices.Compare(left[:], right[:]) }) {
		if reason := p.pulls[other][reference].Reason; reason != "" {
			return reason
		}
	}
	return ""
}

// Digest answers the digest of reference in the agent's newest report of project (B83), empty when
// it reported none: the manifest's entry then means the agent's current digest.
func (p *agentPool) Digest(agent, project uuid.UUID, reference string) string {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	return p.reports[agent][project][reference]
}

// refreshPool reads the targets again and sends a change to every current connection (B91); a
// failed read is said and leaves the targets as they were, until the next change or resynchronisation.
func (h *AgentHub) refreshPool(ctx context.Context) {
	frame, err := h.pool.refresh(ctx)
	if err != nil {
		we := wideevent.Begin(h.emitter, "agent.pool_targets")
		we.Bool("degraded", true).Failure(err)
		we.Emit()
		return
	}
	if frame == nil {
		return
	}
	h.mutex.Lock()
	links := make([]*agentLink, 0, len(h.current))
	for _, link := range h.current {
		if link.welcomed { // one not welcomed yet gets the change from PoolWelcomed
			links = append(links, link)
		}
	}
	h.mutex.Unlock()
	for _, link := range links {
		own := *frame
		own.Targets = targetsFor(link.projects, frame.Targets)
		_ = link.connection.Send(own) // a failed send ends the connection; the next welcome names the targets
	}
	if h.observer != nil {
		h.observer.PoolChanged() // a hold may have been dropped: the runs' waits are armed anew
	}
}

// refreshPoolUntil refreshes the pool's targets at every wake until ctx ends (AgentHub.Run).
func (h *AgentHub) refreshPoolUntil(ctx context.Context, wake <-chan struct{}) {
	defer func() { _ = recover() }() // CON-001: a panic here only ends the pool's refreshes
	for {
		select {
		case <-ctx.Done():
			return
		case <-wake:
			h.refreshPool(ctx)
		}
	}
}

// PoolWelcomed notes that the connection's welcome went out with the targets of sent (B91): from
// now on a change reaches it, and one that came between the welcome's read and now is sent at once.
func (h *AgentHub) PoolWelcomed(key uuid.UUID, generation, sent int64) {
	h.mutex.Lock()
	link, found := h.current[key]
	current := found && link.generation == generation
	var projects model.AgentProjects
	if current {
		link.welcomed, projects = true, link.projects
	}
	h.mutex.Unlock()
	if !current {
		return
	}
	targets, now := h.pool.Targets()
	if now > sent {
		_ = link.connection.Send(protocol.PoolTargets{Type: protocol.TypePoolTargets, Generation: now, Targets: targetsFor(projects, targets)})
	}
}

// PoolTargets answers the pool's targets for an agent that takes projects, and their generation,
// for a welcome (B91).
func (h *AgentHub) PoolTargets(projects model.AgentProjects) ([]protocol.PoolTarget, int64) {
	targets, generation := h.pool.Targets()
	return targetsFor(projects, targets), generation
}

// PoolDigest answers the digest of reference the agent last reported for project, empty without one
// (B83: the manifest's entry is then the agent's current digest).
func (h *AgentHub) PoolDigest(agent, project uuid.UUID, reference string) string {
	return h.pool.Digest(agent, project, reference)
}

// pullingShown bounds the images the record keeps of an agent's pulls.
const pullingShown = 32

// pullFailuresWaited is the failure of a pull from which on its image no longer counts as coming
// (B145): a run waits through the first two retries.
const pullFailuresWaited = 3

// isComing says whether the pull still brings its image: it runs, is queued, or waits for an early
// retry. One that is never tried says retrying without a failure.
func isComing(pull protocol.PoolPull) bool {
	return pull.Failures < pullFailuresWaited && (pull.State != protocol.PullRetrying || pull.Failures > 0)
}

// comingImages are the images pulls brings, the one being pulled first, then in its order.
func comingImages(pulls []protocol.PoolPull) []string {
	active, images := []string{}, []string{}
	for _, pull := range pulls {
		switch {
		case !isComing(pull):
		case pull.State == protocol.PullPulling:
			active = append(active, pull.Image)
		default:
			images = append(images, pull.Image)
		}
	}
	images = append(active, images...)
	return images[:min(len(images), pullingShown)]
}

// unrecorded are the agents whose images coming the record does not hold, each with the
// generation of its connection.
func (h *AgentHub) unrecorded() map[uuid.UUID]pullingWrite {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	h.pool.mutex.Lock()
	defer h.pool.mutex.Unlock()
	writes := map[uuid.UUID]pullingWrite{}
	for key, images := range h.pool.pulling {
		if link, found := h.current[key]; found && !slices.Equal(images, h.pool.recorded[key]) {
			writes[key] = pullingWrite{generation: link.generation, images: images}
		}
	}
	return writes
}

type pullingWrite struct {
	generation int64
	images     []string
}

// recordPullingUntil writes what the agents pull whenever it changed, until ctx ends.
func (h *AgentHub) recordPullingUntil(ctx context.Context) {
	defer func() { _ = recover() }() // CON-001: a panic here only ends the writes
	retry := newAgentRetry(func() { signal(h.pulled) })
	defer retry.stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-h.pulled:
			retry.after(h.recordPulling(ctx))
		}
	}
}

// recordPulling keeps the images coming at each agent in the record, for the Fleet page and the
// run's. It is the one writer, so writes are in order; a failed one is tried again.
func (h *AgentHub) recordPulling(ctx context.Context) reconcileOutcome {
	outcome := reconciled
	for key, write := range h.unrecorded() {
		writing, release := h.fence(ctx)
		bounded, cancel := context.WithTimeout(writing, agentWriteTimeout)
		err := h.records.SetPulling(bounded, key, write.generation, write.images)
		cancel()
		release()
		if err != nil {
			we := wideevent.Begin(h.emitter, "agent.pulling")
			we.UUID("agent.key", key).Bool("degraded", true).Failure(err)
			we.Emit()
			outcome = reconcileFailed
			continue
		}
		h.mutex.Lock()
		if link, found := h.current[key]; found && link.generation == write.generation {
			h.pool.mutex.Lock()
			h.pool.recorded[key] = write.images
			// a report during the write was compared with what the record held before it
			if !slices.Equal(h.pool.pulling[key], write.images) {
				signal(h.pulled)
			}
			h.pool.mutex.Unlock()
		}
		h.mutex.Unlock()
	}
	return outcome
}

// receivePool takes a pool report of an agent's current connection (B91). It is published under
// the hub's mutex, so none of a connection that was replaced or ended comes back.
func (h *AgentHub) receivePool(key uuid.UUID, generation int64, frame []byte) error {
	var pool protocol.Pool
	if err := protocol.Decode(frame, &pool); err != nil {
		return err
	}
	changed := false
	h.mutex.Lock()
	link, found := h.current[key]
	current := found && link.generation == generation
	if current {
		changed = h.pool.report(key, pool)
	}
	h.mutex.Unlock()
	if changed {
		signal(h.pulled)
	}
	if current && h.observer != nil {
		h.observer.PoolChanged()
	}
	return nil
}
