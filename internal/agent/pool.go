package agent

import (
	"context"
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
	digest  func(ctx context.Context, reference string) (string, error)
	emitter wideevent.Emitter
	rhythm  time.Duration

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
	p.generation, p.targets = welcome.PoolGeneration, welcome.PoolTargets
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
		p.generation, p.targets = targets.Generation, targets.Targets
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

// poolLookupBound bounds one lookup of a target's digest.
const poolLookupBound = 10 * time.Second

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
	unchanged := p.reported != nil && maps.EqualFunc(p.reported, read, maps.Equal)
	p.mutex.Unlock()
	if !always && unchanged {
		return // the rhythm's read found what the leader has (a failed lookup names no digest): nothing to say
	}
	we := wideevent.Begin(p.emitter, "agent.pool")
	defer we.Emit()
	we.Int64("pool.generation", generation).Int("pool.projects", len(targets)).Int("pool.lookups_failed", len(failed)).Bool("pool.changed", !unchanged)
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
	p.reported = read
	p.mutex.Unlock()
	we.Success()
}

// read reads the digest of every target's image, one bounded lookup each: the report's frame,
// the digests by project and the lookups that failed.
func (p *pool) read(ctx context.Context, generation int64, targets []protocol.PoolTarget) (protocol.Pool, map[uuid.UUID]map[string]string, []error) {
	frame := protocol.Pool{Type: protocol.TypePool, Generation: generation, Projects: make([]protocol.PoolProject, 0, len(targets))}
	read := make(map[uuid.UUID]map[string]string, len(targets))
	var failed []error
	for _, target := range targets {
		digests := map[string]string{}
		looking, cancel := context.WithTimeout(ctx, poolLookupBound)
		digest, err := p.digest(looking, target.Image)
		cancel()
		switch {
		case err == nil && protocol.IsImageDigest(digest):
			digests[target.Image] = digest
		case err == nil:
			failed = append(failed, errors.New(target.Image+" has an id that is no sha256 digest"))
		case !errors.Is(err, model.ErrImageMissing):
			failed = append(failed, err)
		}
		read[target.Project] = digests
		frame.Projects = append(frame.Projects, protocol.PoolProject{Project: target.Project, Digests: digests})
	}
	return frame, read, failed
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
