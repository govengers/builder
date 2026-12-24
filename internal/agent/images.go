package agent

import (
	"cmp"
	"context"
	"errors"
	"net/url"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/distribution/reference"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/engine"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// imageRuntime is what pulling needs of the runtime (B145); the engine's.
type imageRuntime interface {
	Pull(ctx context.Context, image string) error
	Digest(ctx context.Context, image string) (string, error)
	RootDirectory(ctx context.Context) (string, error)
}

// Docker's client pulls: a changed signature must not switch pulling off unnoticed.
var _ imageRuntime = (*engine.Engine)(nil)

// targetImage is what the pool read of a target's image: present, lacking, or neither when the
// lookup failed.
type targetImage struct {
	reference string
	present   bool
	lacking   bool
}

// pullFreeBytes is what a volume keeps free: below it nothing is pulled.
const pullFreeBytes = 20 << 30

// pullRetries are the waits after a failed pull, the last one repeating.
var pullRetries = []time.Duration{time.Minute, 5 * time.Minute, 15 * time.Minute}

type pullRetry struct {
	failures int
	at       time.Time
	reason   string
}

// images pulls the targets' images the runtime lacks (B145), on a task of its own, one image at a
// time, so no run ever waits for a pull. The pool tells it what it read, every PoolRhythm at least,
// which is also when a retry comes due. It removes nothing.
type images struct {
	// full, when set, says that the agent is short of disk space: no pull begins meanwhile, which is
	// no attempt of one. Whoever set it signals once there is room again.
	full    func() bool
	runtime imageRuntime
	free    func() (int64, error)
	emitter wideevent.Emitter
	now     func() time.Time
	// changed tells the pool that a pull began or ended, to report it.
	changed func()

	mutex   sync.Mutex
	targets []targetImage
	wake    chan struct{}

	// by the reference in full: one image is pulled and waited for once. The task writes pulls and
	// pulling under the mutex, the pool reads them for its report; active is pulling as the target
	// spelled it.
	pulls   map[string]pullRetry
	pulling string
	active  string
	// lacked are the references the last look that answered found lacking, the pool's own.
	lacked  map[string]bool
	unnamed map[string]bool // references without a registry already said
}

func newImages(runtime imageRuntime, free func() (int64, error), emitter wideevent.Emitter, changed func()) *images {
	return &images{
		runtime: runtime, free: free, emitter: emitter, now: time.Now, changed: changed,
		wake: make(chan struct{}, 1), pulls: map[string]pullRetry{}, unnamed: map[string]bool{}, lacked: map[string]bool{},
	}
}

// look takes what the pool read of every target's image.
func (i *images) look(targets []targetImage) {
	i.mutex.Lock()
	i.targets = targets
	i.mutex.Unlock()
	i.signal()
}

func (i *images) signal() {
	select {
	case i.wake <- struct{}{}:
	default:
	}
}

// run works at every look until ctx ends.
func (i *images) run(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-i.wake:
			i.pass(ctx)
		}
	}
}

// pass makes at most one pull, so the next one is chosen from the newest targets.
func (i *images) pass(ctx context.Context) {
	i.mutex.Lock()
	targets := i.targets
	i.mutex.Unlock()
	for _, image := range i.due(targets) {
		if ctx.Err() != nil || i.suspended() {
			return // what is due stays queued
		}
		if i.pull(ctx, image) {
			i.signal()
			return
		}
	}
}

// suspended says whether no pull may begin for lack of room.
func (i *images) suspended() bool { return i.full != nil && i.full() }

// due are the lacking images whose pull may be tried, the one that waited longest first, so images
// whose pulls keep failing never keep another from its turn. A failed image's wait ends only once
// no target names it or the runtime is seen to hold it: a failed lookup says neither.
func (i *images) due(targets []targetImage) []string {
	present := map[string]bool{}
	for _, target := range targets {
		if target.present {
			present[canonical(target.reference)] = true
		}
	}
	waiting, listed := map[string]pullRetry{}, map[string]bool{}
	var lacking []string
	for _, target := range targets {
		name := canonical(target.reference)
		retry, failed := i.pulls[name]
		if failed && !present[name] {
			waiting[name] = retry
		}
		if target.lacking && !listed[name] && !i.now().Before(retry.at) {
			lacking, listed[name] = append(lacking, target.reference), true
		}
	}
	i.mutex.Lock()
	i.pulls = waiting
	i.mutex.Unlock()
	slices.SortStableFunc(lacking, func(left, right string) int { return waiting[canonical(left)].at.Compare(waiting[canonical(right)].at) })
	return lacking
}

// pull pulls image if it is still absent; it answers whether it tried.
func (i *images) pull(ctx context.Context, image string) bool {
	host, named := engine.RegistryOf(image)
	if !named {
		if !i.unnamed[image] {
			i.unnamed[image] = true
			we := wideevent.Begin(i.emitter, "agent.image_pull")
			we.String("image.reference", image).String("image.skipped", "it names no registry")
			we.Success()
			we.Emit()
		}
		return false
	}
	// asked again here: the look may be older than an earlier pull
	if _, err := i.runtime.Digest(ctx, image); !errors.Is(err, model.ErrImageMissing) {
		return false
	}
	err := i.checkFree()
	if i.suspended() { // asked last: the lookups can take long, and no more than a pull that begins is said
		return false
	}
	we := wideevent.Begin(i.emitter, "agent.image_pull")
	defer we.Emit()
	we.String("image.reference", image).String("image.registry", host)
	name := canonical(image)
	i.note(func() { i.pulling, i.active = name, image })
	if err == nil {
		err = i.fetch(ctx, image)
	}
	i.note(func() {
		i.pulling, i.active = "", ""
		if err != nil {
			i.pulls[name] = i.later(i.pulls[name], pullReason(err, image))
			return
		}
		delete(i.pulls, name)
	})
	if err != nil {
		we.Bool("degraded", true).Failure(err)
		return true
	}
	we.Success()
	return true
}

// note changes what the report says of the pulls, and has the pool say it.
func (i *images) note(change func()) {
	i.mutex.Lock()
	change()
	i.mutex.Unlock()
	i.changed()
}

// states says where the pulls stand (B145): of each target's image the runtime lacks, the last
// known word of one whose lookup failed, which a busy disk makes likely, and of the one being
// pulled whether a target still names it or not. The one being pulled comes first, then the queue's
// order, at most protocol.MaximumPulls.
func (i *images) states(looked []targetImage) []protocol.PoolPull {
	i.mutex.Lock()
	defer i.mutex.Unlock()
	lacked := map[string]bool{}
	var names []string
	for _, target := range looked {
		answered := target.present || target.lacking
		if target.lacking || !answered && i.lacked[target.reference] {
			lacked[target.reference] = true
			names = append(names, target.reference)
		}
		if !answered && !lacked[target.reference] && canonical(target.reference) == i.pulling {
			names = append(names, target.reference)
		}
	}
	i.lacked = lacked
	if i.active != "" && !slices.ContainsFunc(names, func(name string) bool { return canonical(name) == i.pulling }) {
		names = append(names, i.active)
	}
	said := map[string]bool{}
	pulls := make([]protocol.PoolPull, 0, len(names))
	for _, image := range names {
		if !said[image] {
			said[image] = true
			pulls = append(pulls, i.state(image))
		}
	}
	slices.SortStableFunc(pulls, i.queueOrder)
	return pulls[:min(len(pulls), protocol.MaximumPulls)]
}

// state is where the pull of image stands, the mutex held. The last failure's reason stays with it
// through the next attempt.
func (i *images) state(image string) protocol.PoolPull {
	name := canonical(image)
	retry, failed := i.pulls[name]
	pull := protocol.PoolPull{Image: image, State: protocol.PullQueued, Failures: retry.failures, Reason: retry.reason}
	switch _, named := engine.RegistryOf(image); {
	case !named:
		pull.State, pull.Reason = protocol.PullRetrying, "it names no registry: it is not pulled"
	case i.pulling == name:
		pull.State = protocol.PullPulling
	case failed:
		pull.State, pull.RetryAt = protocol.PullRetrying, &retry.at
	}
	return pull
}

// queueOrder puts the one being pulled first, then by when each is due, as due takes them, and
// what is never tried last.
func (i *images) queueOrder(left, right protocol.PoolPull) int {
	rank := func(pull protocol.PoolPull) int {
		switch {
		case pull.State == protocol.PullPulling:
			return 0
		case pull.State == protocol.PullRetrying && pull.RetryAt == nil:
			return 2
		default:
			return 1
		}
	}
	due := func(pull protocol.PoolPull) time.Time { return i.pulls[canonical(pull.Image)].at }
	return cmp.Or(cmp.Compare(rank(left), rank(right)), due(left).Compare(due(right)))
}

// checkFree is the failure of a pull whose volumes lack the room.
func (i *images) checkFree() error {
	free, err := i.free()
	if err == nil && free < pullFreeBytes {
		err = errors.New("less than 20 GiB are free: nothing is pulled")
	}
	return err
}

// fetch pulls image, and succeeds only once the runtime holds it: a pull that ends without the
// image waits its turn like a failed one.
func (i *images) fetch(ctx context.Context, image string) error {
	if err := i.runtime.Pull(ctx, image); err != nil {
		return err
	}
	_, err := i.runtime.Digest(ctx, image)
	return err
}

func (i *images) later(retry pullRetry, reason string) pullRetry {
	retry.reason = reason
	retry.at = i.now().Add(pullRetries[min(retry.failures, len(pullRetries)-1)])
	retry.failures++
	return retry
}

var urls = regexp.MustCompile(`[a-zA-Z][a-zA-Z0-9+.-]*://[^\s"]+`)

// pullReason is what a failed pull of image says of its cause, in the room a report has: without
// the daemon's preface and the reference, and no URL's user or query, which may hold a signature.
func pullReason(failure error, image string) string {
	text := urls.ReplaceAllStringFunc(failure.Error(), func(found string) string {
		parsed, err := url.Parse(found)
		if err != nil {
			return "(a URL)"
		}
		parsed.User, parsed.RawQuery, parsed.ForceQuery, parsed.Fragment, parsed.RawFragment = nil, "", false, "", ""
		return parsed.String()
	})
	for _, name := range []string{image, canonical(image)} {
		for _, preface := range []string{"pull image " + name + ": ", `failed to resolve reference "` + name + `": `} {
			text = strings.ReplaceAll(text, preface, "")
		}
		text = strings.ReplaceAll(text, name, "the image")
	}
	reason := model.SummaryLine(strings.ReplaceAll(text, "Error response from daemon: ", ""))
	return strings.ToValidUTF8(reason[:min(len(reason), protocol.MaximumPullReason)], "")
}

// canonical is a reference in full, its tag latest when it names neither a tag nor a digest, and
// without its tag when it names a digest, which alone decides the image then.
func canonical(image string) string {
	named, err := reference.ParseNormalizedNamed(image)
	if err != nil {
		return image
	}
	if digested, ok := named.(reference.Digested); ok {
		return named.Name() + "@" + digested.Digest().String()
	}
	return reference.TagNameOnly(named).String()
}

// sayUnwatched says, once at the start, that the free-space floor does not watch the volume of
// Docker's images: its root is not below the data directory, or cannot be asked.
func sayUnwatched(ctx context.Context, runtime imageRuntime, dataDirectory string, emitter wideevent.Emitter) {
	root, err := runtime.RootDirectory(ctx)
	if err == nil {
		if below, err := filepath.Rel(dataDirectory, root); err == nil && filepath.IsLocal(below) {
			return
		}
	}
	we := wideevent.Begin(emitter, "agent.images")
	defer we.Emit()
	we.Bool("degraded", true).Bool("images.docker_volume_watched", false)
	we.String("images.docker_root", root).String("images.advice", "Docker's volume is not watched: set DOCKER_VOLUME_DIRECTORY")
	if err != nil {
		we.Failure(err)
		return
	}
	we.Success()
}
