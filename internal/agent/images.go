package agent

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/distribution/reference"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/engine"
	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/model"
)

// imageRuntime is what pulling needs of the runtime (B145); the engine's.
type imageRuntime interface {
	Pull(ctx context.Context, image string) error
	ImageNames(ctx context.Context, image string) (string, []string, error)
	RemoveImage(ctx context.Context, image string) error
	RootDirectory(ctx context.Context) (string, error)
}

// targetImage is what the pool read of a target's image: its id, empty while the runtime lacks it
// or the lookup failed.
type targetImage struct {
	reference string
	id        string
	lacking   bool
}

const (
	// imagesFile lists, in the agent's directory, the images the agent pulled itself.
	imagesFile = "images.json"
	// pullFreeBytes is what a volume keeps free: below it nothing is pulled.
	pullFreeBytes = 20 << 30
	// unnamedImageLifetime is how long a pulled image stays once no target names it.
	unnamedImageLifetime = 48 * time.Hour
)

// imageRetries are the waits after a failed pull or removal, the last one repeating.
var imageRetries = []time.Duration{time.Minute, 5 * time.Minute, 15 * time.Minute}

// ownImage is an image the agent pulled: the reference it pulled, the id it got (empty until an
// inspection after the pull answered it), and since when no target names it (zero while one does).
type ownImage struct {
	Reference    string    `json:"reference"`
	ID           string    `json:"id"`
	UnnamedSince time.Time `json:"unnamedSince,omitzero"`
}

type keptImages struct {
	Images []ownImage `json:"images"`
}

type imageRetry struct {
	failures int
	at       time.Time
}

// images pulls the targets' images the runtime lacks, and removes the ones it pulled once no target
// named them for unnamedImageLifetime (B145). It works on a task of its own, one image at a time,
// so no run ever waits for a pull. The pool tells it what it read, every PoolRhythm at least, which
// is also when a retry and a removal come due.
type images struct {
	runtime   imageRuntime
	directory string
	free      func() (int64, error)
	emitter   wideevent.Emitter
	now       func() time.Time
	// arrived tells the pool that a pull brought an image, to report it.
	arrived func()

	mutex   sync.Mutex
	targets []targetImage
	// seen are the references and ids the targets named at any look since the last pass.
	seen map[string]bool
	wake chan struct{}

	// the task's own
	own      map[string]ownImage
	pulls    map[string]imageRetry
	removals map[string]imageRetry
	unnamed  map[string]bool // references without a registry already said
}

func newImages(runtime imageRuntime, directory string, free func() (int64, error), emitter wideevent.Emitter, arrived func()) *images {
	return &images{
		runtime: runtime, directory: directory, free: free, emitter: emitter, now: time.Now, arrived: arrived,
		wake: make(chan struct{}, 1), seen: map[string]bool{}, own: map[string]ownImage{}, pulls: map[string]imageRetry{},
		removals: map[string]imageRetry{}, unnamed: map[string]bool{},
	}
}

// look takes what the pool read of every target's image. What an earlier look named stays noted
// until a pass took it, however long a pull holds the task.
func (i *images) look(targets []targetImage) {
	i.mutex.Lock()
	i.targets = targets
	noteNames(i.seen, targets)
	i.mutex.Unlock()
	i.signal()
}

// noteNames adds to names every target's reference in full, and its image's id.
func noteNames(names map[string]bool, targets []targetImage) {
	for _, target := range targets {
		names[canonical(target.reference)] = true
		if target.id != "" {
			names[target.id] = true
		}
	}
}

func (i *images) newest() []targetImage {
	i.mutex.Lock()
	defer i.mutex.Unlock()
	return i.targets
}

func (i *images) signal() {
	select {
	case i.wake <- struct{}{}:
	default:
	}
}

// run works at every look until ctx ends.
func (i *images) run(ctx context.Context) error {
	i.load()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-i.wake:
			i.pass(ctx)
		}
	}
}

// pass ages the pulled images, removes the expired ones and makes at most one pull, so the next one
// is chosen from the newest targets.
func (i *images) pass(ctx context.Context) {
	i.mutex.Lock()
	targets, seen := i.targets, i.seen
	i.seen = map[string]bool{}
	i.mutex.Unlock()
	i.identify(ctx)
	i.age(targets, seen)
	for _, image := range i.expired() {
		i.remove(ctx, image)
	}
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
	waiting := map[string]imageRetry{}
	var lacking []string
	for _, target := range targets {
		retry, failed := i.pulls[target.reference]
		if failed && target.id == "" {
			waiting[target.reference] = retry
		}
		if target.lacking && !i.now().Before(retry.at) && !slices.Contains(lacking, target.reference) {
			lacking = append(lacking, target.reference)
		}
	}
	i.pulls = waiting
	slices.SortStableFunc(lacking, func(left, right string) int { return waiting[left].at.Compare(waiting[right].at) })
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
	// asked again here: the look may be older than an earlier pull, and an image loaded meanwhile is
	// not the agent's to pull or ever to remove
	if _, _, err := i.runtime.ImageNames(ctx, image); !errors.Is(err, model.ErrImageMissing) {
		return false
	}
	we := wideevent.Begin(i.emitter, "agent.image_pull")
	defer we.Emit()
	we.String("image.reference", image).String("image.registry", host)
	if err := i.fetch(ctx, image); err != nil {
		we.Bool("degraded", true).Failure(err)
		i.pulls[image] = i.later(i.pulls[image])
		return true
	}
	delete(i.pulls, image)
	// the agent's from here on, even while the inspection that says its id fails
	id, _, err := i.runtime.ImageNames(ctx, image)
	i.own[image] = ownImage{Reference: image, ID: id}
	i.save()
	i.arrived()
	if err != nil {
		we.Bool("degraded", true).Failure(err)
		return true
	}
	we.Success()
	return true
}

// fetch pulls image if the volumes have the room.
func (i *images) fetch(ctx context.Context, image string) error {
	free, err := i.free()
	if err != nil {
		return err
	}
	if free < pullFreeBytes {
		return errors.New("less than 20 GiB are free: nothing is pulled")
	}
	return i.runtime.Pull(ctx, image)
}

// identify asks again for the id of an image whose inspection failed after its pull.
func (i *images) identify(ctx context.Context) {
	for image, own := range i.own {
		if own.ID != "" {
			continue
		}
		id, _, err := i.runtime.ImageNames(ctx, image)
		switch {
		case errors.Is(err, model.ErrImageMissing):
			delete(i.own, image)
		case err != nil:
			continue
		default:
			own.ID = id
			i.own[image] = own
		}
		i.save()
	}
}

func (i *images) later(retry imageRetry) imageRetry {
	retry.at = i.now().Add(imageRetries[min(retry.failures, len(imageRetries)-1)])
	retry.failures++
	return retry
}

// age marks since when no target names a pulled image, by its reference or by its id: one image has
// many names. One that any look since the last pass named starts its time anew.
func (i *images) age(targets []targetImage, seen map[string]bool) {
	named := map[string]bool{}
	noteNames(named, targets)
	changed := false
	for image, own := range i.own {
		since := own.UnnamedSince
		if seen[canonical(image)] || seen[own.ID] {
			since = time.Time{}
		}
		if !named[canonical(image)] && !named[own.ID] && since.IsZero() {
			since = i.now()
		}
		if since.Equal(own.UnnamedSince) {
			continue
		}
		own.UnnamedSince = since
		i.own[image], changed = own, true
	}
	if changed {
		i.save()
	}
}

// expired are the pulled images due for removal.
func (i *images) expired() []string {
	var due []string
	for image, own := range i.own {
		if own.ID != "" && !own.UnnamedSince.IsZero() && i.now().Sub(own.UnnamedSince) >= unnamedImageLifetime && !i.now().Before(i.removals[image].at) {
			due = append(due, image)
		}
	}
	slices.Sort(due)
	return due
}

// remove removes a pulled image by its id, never a reference that may name another image by now,
// and never while a target resolves to it or cannot be resolved. It forgets the image without
// removing anything once it is not the agent's anymore: another image stands under the reference,
// or somebody gave it a tag of their own.
func (i *images) remove(ctx context.Context, image string) {
	we := wideevent.Begin(i.emitter, "agent.image_remove")
	defer we.Emit()
	we.String("image.reference", image)
	own := i.own[image]
	used, err := i.used(ctx, own.ID)
	if err == nil && used {
		own.UnnamedSince = time.Time{}
		i.own[image] = own
		i.save()
		we.Bool("image.removed", false)
		we.Success()
		return
	}
	ours := false
	if err == nil {
		ours, err = i.removeOwn(ctx, image, own.ID)
	}
	if err != nil {
		we.Bool("degraded", true).Failure(err)
		i.removals[image] = i.later(i.removals[image])
		return
	}
	we.Bool("image.removed", ours)
	delete(i.own, image)
	delete(i.removals, image)
	i.save()
	we.Success()
}

// used says whether any target's reference resolves to the image id now.
func (i *images) used(ctx context.Context, id string) (bool, error) {
	for _, target := range i.newest() {
		resolved, _, err := i.runtime.ImageNames(ctx, target.reference)
		switch {
		case errors.Is(err, model.ErrImageMissing):
		case err != nil:
			return false, err
		case resolved == id:
			return true, nil
		}
	}
	return false, nil
}

// removeOwn removes the image id if image still names it and every tag of it is one the agent
// pulled; it answers whether that was so.
func (i *images) removeOwn(ctx context.Context, image, id string) (bool, error) {
	held, tags, err := i.runtime.ImageNames(ctx, image)
	switch {
	case errors.Is(err, model.ErrImageMissing):
		return false, nil
	case err != nil:
		return false, err
	case held != id || slices.ContainsFunc(tags, func(tag string) bool { return !i.pulled(tag) }):
		return false, nil
	}
	return true, i.runtime.RemoveImage(ctx, id)
}

// pulled says whether the tag is a reference the agent pulled, however either is written.
func (i *images) pulled(tag string) bool {
	for image := range i.own {
		if canonical(image) == canonical(tag) {
			return true
		}
	}
	return false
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

// load reads the list of pulled images. A damaged list is reported and counts as empty, so the
// images it held are never removed.
func (i *images) load() {
	data, err := os.ReadFile(filepath.Join(i.directory, imagesFile))
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	var kept keptImages
	if err == nil {
		err = json.Unmarshal(data, &kept)
	}
	if err != nil {
		i.failed(err)
		return
	}
	for _, own := range kept.Images {
		i.own[own.Reference] = own
	}
}

func (i *images) save() {
	kept := keptImages{Images: make([]ownImage, 0, len(i.own))}
	for _, own := range i.own {
		kept.Images = append(kept.Images, own)
	}
	slices.SortFunc(kept.Images, func(left, right ownImage) int { return strings.Compare(left.Reference, right.Reference) })
	if err := execute.WriteDurably(i.directory, imagesFile, kept); err != nil {
		i.failed(err)
	}
}

func (i *images) failed(err error) {
	we := wideevent.Begin(i.emitter, "agent.images")
	we.Bool("degraded", true).Failure(err)
	we.Emit()
}
