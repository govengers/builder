package agent

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/distribution/reference"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/engine"
	"github.com/govengers/builder/internal/model"
)

// imageRuntime is what pulling needs of the runtime (B145); the engine's.
type imageRuntime interface {
	Pull(ctx context.Context, image string) error
	Digest(ctx context.Context, image string) (string, error)
	RootDirectory(ctx context.Context) (string, error)
}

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
}

// images pulls the targets' images the runtime lacks (B145), on a task of its own, one image at a
// time, so no run ever waits for a pull. The pool tells it what it read, every PoolRhythm at least,
// which is also when a retry comes due. It removes nothing.
type images struct {
	runtime imageRuntime
	free    func() (int64, error)
	emitter wideevent.Emitter
	now     func() time.Time
	// arrived tells the pool that a pull brought an image, to report it.
	arrived func()

	mutex   sync.Mutex
	targets []targetImage
	wake    chan struct{}

	// the task's own, by the reference in full: one image is pulled and waited for once
	pulls   map[string]pullRetry
	unnamed map[string]bool // references without a registry already said
}

func newImages(runtime imageRuntime, free func() (int64, error), emitter wideevent.Emitter, arrived func()) *images {
	return &images{
		runtime: runtime, free: free, emitter: emitter, now: time.Now, arrived: arrived,
		wake: make(chan struct{}, 1), pulls: map[string]pullRetry{}, unnamed: map[string]bool{},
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
		if ctx.Err() != nil {
			return
		}
		if i.pull(ctx, image) {
			i.signal()
			return
		}
	}
}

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
	i.pulls = waiting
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
	we := wideevent.Begin(i.emitter, "agent.image_pull")
	defer we.Emit()
	we.String("image.reference", image).String("image.registry", host)
	name := canonical(image)
	if err := i.fetch(ctx, image); err != nil {
		we.Bool("degraded", true).Failure(err)
		i.pulls[name] = i.later(i.pulls[name])
		return true
	}
	delete(i.pulls, name)
	i.arrived()
	we.Success()
	return true
}

// fetch pulls image if the volumes have the room, and succeeds only once the runtime holds it: a
// pull that ends without the image waits its turn like a failed one.
func (i *images) fetch(ctx context.Context, image string) error {
	free, err := i.free()
	if err != nil {
		return err
	}
	if free < pullFreeBytes {
		return errors.New("less than 20 GiB are free: nothing is pulled")
	}
	if err := i.runtime.Pull(ctx, image); err != nil {
		return err
	}
	_, err = i.runtime.Digest(ctx, image)
	return err
}

func (i *images) later(retry pullRetry) pullRetry {
	retry.at = i.now().Add(pullRetries[min(retry.failures, len(pullRetries)-1)])
	retry.failures++
	return retry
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
