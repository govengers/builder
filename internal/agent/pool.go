package agent

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/runs"
	"github.com/govengers/builder/internal/model"
)

// pool is the agent's side of the leader's pool (B91), the first step of W9b: the targets the
// leader names, and a report of the digest the runtime reads for each target's image, sent once a
// connection delivers, at every change of the targets, whenever an execution read another digest
// than the last report named, and when its read every PoolRhythm finds another. The agent keeps no digest to answer from (B91): every report
// reads them again. Ready sandboxes are W9b's: every target asks for none, so a report names none.
type pool struct {
	digest func(ctx context.Context, reference string) (string, error)
	// looked, when set, is told each read of the targets' images (B145).
	looked func([]targetImage)
	// pulls, when set, says where the pulls of the lacking images stand, for the report.
	pulls   func(looked []targetImage) []protocol.PoolPull
	emitter wideevent.Emitter
	rhythm  time.Duration
	// projects are the only ones whose targets the agent takes (B158).
	projects model.AgentProjects

	mutex sync.Mutex
	// send writes a frame on the connection that delivers; set once the socket exists.
	send func(generation int64, frame any) error
	// connection is the welcome's generation, delivering whether that connection delivers.
	connection int64
	delivering bool
	// generation and targets are the leader's newest targets; reported is the last report sent.
	generation int64
	targets    []protocol.PoolTarget
	reported   map[uuid.UUID]map[string]string
	said       []protocol.PoolPull
	wake       chan struct{}
}

// newPool is a pool that reads digests with digest and again every rhythm (PoolRhythm).
func newPool(digest func(ctx context.Context, reference string) (string, error), emitter wideevent.Emitter, rhythm time.Duration) *pool {
	return &pool{digest: digest, emitter: emitter, rhythm: rhythm, wake: make(chan struct{}, 1)}
}

// welcomed takes a welcome's targets; the connection delivers nothing yet.
func (p *pool) welcomed(welcome protocol.Welcome) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.connection, p.delivering = welcome.Generation, false
	p.generation, p.targets = welcome.PoolGeneration, takenTargets(p.projects, welcome.PoolTargets)
}

// deliver reports the pool on the connection that began to deliver.
func (p *pool) deliver() {
	p.mutex.Lock()
	p.delivering = true
	p.mutex.Unlock()
	p.signal()
}

// retarget takes the leader's poolTargets frame: a newer generation is reported, an older one
// dropped.
func (p *pool) retarget(data []byte) error {
	var targets protocol.PoolTargets
	if err := protocol.Decode(data, &targets); err != nil {
		return err
	}
	p.mutex.Lock()
	newer := targets.Generation > p.generation
	if newer {
		p.generation, p.targets = targets.Generation, takenTargets(p.projects, targets.Targets)
	}
	p.mutex.Unlock()
	if newer {
		p.signal()
	}
	return nil
}

// observed takes the digest an execution read for a project's image: one the last report did not
// name is reported (B91), so the leader binds the project's next run to it.
func (p *pool) observed(project uuid.UUID, reference, digest string) {
	if !protocol.IsImageDigest(digest) {
		return
	}
	p.mutex.Lock()
	moved := p.reported != nil && p.reported[project] != nil && p.reported[project][reference] != digest
	p.mutex.Unlock()
	if moved {
		p.signal()
	}
}

func (p *pool) signal() {
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

// run reports the pool at every wake, and reads its targets' digests again every rhythm, reporting
// only a change (B83: the bound of the answers' window after a tag moved), until ctx ends.
func (p *pool) run(ctx context.Context) error {
	ticker := time.NewTicker(p.rhythm)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-p.wake:
			p.report(ctx, true)
		case <-ticker.C:
			p.report(ctx, false)
		}
	}
}

// PoolRhythm is how often the agent reads its targets' digests again on its own (B83): a tag that
// moved without an execution reading it is reported within it, so the record answers from the old
// image at most this long after the move.
const PoolRhythm = 10 * time.Second

// poolPassBound ends the lookups of a pass as a whole, however many images hang (B83's answer
// window): what it did not finish is reported without a digest (no answer). poolLookups of them run
// at once.
const (
	poolPassBound = 2 * time.Second
	poolLookups   = 8
)

// poolReportBytes bounds the projects of one report, well below the leader's limit of a frame: past
// it the connection would close, at every report again. A project left out counts as one whose
// digests are not known.
const poolReportBytes = 2 << 20

// report reads the digest of every target's image and sends the report, if a connection
// delivers, always or only when a digest differs from the last report's: an image the runtime
// lacks is named without a digest, a lookup that failed too, said on the report's wide event.
func (p *pool) report(ctx context.Context, always bool) {
	p.mutex.Lock()
	connection, delivering, generation, targets := p.connection, p.delivering, p.generation, slices.Clone(p.targets)
	p.mutex.Unlock()
	if !delivering {
		return
	}
	frame, read, failed := p.read(ctx, generation, targets)
	p.mutex.Lock()
	unchanged := p.reported != nil && maps.EqualFunc(p.reported, read, maps.Equal) && slices.EqualFunc(p.said, frame.Pulls, samePull)
	p.mutex.Unlock()
	if !always && unchanged {
		return // the rhythm's read found what the leader has (a failed lookup names no digest): nothing to say
	}
	we := wideevent.Begin(p.emitter, "agent.pool")
	defer we.Emit()
	kept := fitting(frame.Projects)
	we.Int("pool.projects_left_out", len(frame.Projects)-len(kept))
	if len(kept) < len(frame.Projects) {
		we.Bool("degraded", true)
	}
	frame.Projects = kept
	we.Int64("pool.generation", generation).Int("pool.projects", len(read)).Int("pool.images", len(targets)).Int("pool.lookups_failed", len(failed)).Bool("pool.changed", !unchanged)
	if len(failed) > 0 {
		we.Bool("degraded", true).Err("pool.lookup_error", errors.Join(failed...))
	}
	p.mutex.Lock()
	send := p.send
	p.mutex.Unlock()
	if err := send(connection, frame); err != nil {
		we.Failure(err) // the next delivering connection reports again
		return
	}
	p.mutex.Lock()
	p.reported, p.said = read, frame.Pulls
	p.mutex.Unlock()
	we.Success()
}

// read reads the digest of every target's image, poolLookups lookups at once within poolPassBound: the
// report's frame, the digests by project and the lookups that failed.
func (p *pool) read(ctx context.Context, generation int64, targets []protocol.PoolTarget) (protocol.Pool, map[uuid.UUID]map[string]string, []error) {
	digests := make([]map[string]string, len(targets))
	errs := make([]error, len(targets))
	passing, cancel := context.WithTimeout(ctx, poolPassBound)
	defer cancel()
	slots := make(chan struct{}, poolLookups)
	var lookups sync.WaitGroup
	for index, target := range targets {
		slots <- struct{}{}
		lookups.Go(func() {
			defer func() { <-slots }()
			digests[index], errs[index] = p.lookup(passing, target.Image)
		})
	}
	lookups.Wait()
	// One entry per project: a project whose parts name images of their own has a target for each.
	frame := protocol.Pool{Type: protocol.TypePool, Generation: generation, Projects: make([]protocol.PoolProject, 0, len(targets))}
	read := make(map[uuid.UUID]map[string]string, len(targets))
	var failed []error
	looked := make([]targetImage, 0, len(targets))
	for index, target := range targets {
		if errs[index] != nil {
			failed = append(failed, errs[index])
		}
		present := digests[index][target.Image] != ""
		looked = append(looked, targetImage{reference: target.Image, present: present, lacking: errs[index] == nil && !present})
		if known, seen := read[target.Project]; seen {
			maps.Copy(known, digests[index]) // the map the project's entry of the frame holds
			continue
		}
		read[target.Project] = digests[index]
		frame.Projects = append(frame.Projects, protocol.PoolProject{Project: target.Project, Digests: digests[index]})
	}
	if p.looked != nil {
		p.looked(looked)
	}
	if p.pulls != nil {
		frame.Pulls = p.pulls(looked)
	}
	return frame, read, failed
}

// fitting are the first of projects that together stay within poolReportBytes.
func fitting(projects []protocol.PoolProject) []protocol.PoolProject {
	size := 0
	for index, project := range projects {
		encoded, err := json.Marshal(project)
		if err != nil {
			panic("agent: a pool report's project is always encodable: " + err.Error())
		}
		if size += len(encoded) + 1; size > poolReportBytes { // and its comma
			return projects[:index]
		}
	}
	return projects
}

// samePull says whether two reports say the same of a pull.
func samePull(left, right protocol.PoolPull) bool {
	return left.Image == right.Image && left.State == right.State && left.Reason == right.Reason && left.Failures == right.Failures
}

// lookup reads one image's digest within poolLookupBound: none for an image the runtime lacks, and
// none with the failure for one it could not read.
func (p *pool) lookup(ctx context.Context, image string) (map[string]string, error) {
	digest, err := p.digest(ctx, image)
	switch {
	case err == nil && protocol.IsImageDigest(digest):
		return map[string]string{image: digest}, nil
	case err == nil:
		return map[string]string{}, errors.New(image + " has an id that is no sha256 digest")
	case errors.Is(err, model.ErrImageMissing):
		return map[string]string{}, nil
	default:
		return map[string]string{}, err
	}
}

// observing is an Executor whose executions tell the pool the digest they read (B91).
type observing struct {
	runs.Executor

	pool *pool
}

func (o observing) Execute(ctx context.Context, assign protocol.Assign, started func(at time.Time)) runs.Execution {
	execution := o.Executor.Execute(ctx, assign, started)
	digest := execution.Digest
	if moved, found := execution.Stale[assign.Image]; found {
		digest = moved
	}
	o.pool.observed(assign.Project, assign.Image, digest)
	return execution
}
