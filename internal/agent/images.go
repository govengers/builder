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
}

const (
	// imagesFile lists, in the agent's directory, the images the agent pulled itself.
	imagesFile = "images.json"
	// pullFreeBytes is what the volume keeps free: below it nothing is pulled.
	pullFreeBytes = 20 << 30
	// unnamedImageLifetime is how long a pulled image stays once no target names it.
	unnamedImageLifetime = 48 * time.Hour
)

// imageRetries are the waits after a failed pull or removal, the last one repeating.
var imageRetries = []time.Duration{time.Minute, 5 * time.Minute, 15 * time.Minute}

// ownImage is an image the agent pulled: the reference it pulled, the id it got, and since when no
// target names it (zero while one does).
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
	named   []string
	lacking []string
	wake    chan struct{}

	// the task's own
	own      map[string]ownImage
	pulls    map[string]imageRetry
	removals map[string]imageRetry
	unnamed  map[string]bool // references without a registry already said
}

func newImages(runtime imageRuntime, directory string, free func() (int64, error), emitter wideevent.Emitter, arrived func()) *images {
	return &images{
		runtime: runtime, directory: directory, free: free, emitter: emitter, now: time.Now, arrived: arrived,
		wake: make(chan struct{}, 1), own: map[string]ownImage{}, pulls: map[string]imageRetry{},
		removals: map[string]imageRetry{}, unnamed: map[string]bool{},
	}
}

// look takes what the pool read: the references the targets name and those the runtime lacks.
func (i *images) look(named, lacking []string) {
	i.mutex.Lock()
	i.named, i.lacking = named, lacking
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
	named, lacking := i.named, i.lacking
	i.mutex.Unlock()
	i.age(named)
	for _, image := range i.expired() {
		i.remove(ctx, image)
	}
	for image := range i.pulls {
		if !slices.Contains(lacking, image) {
			delete(i.pulls, image)
		}
	}
	for _, image := range lacking {
		if ctx.Err() != nil {
			return
		}
		if i.pull(ctx, image) {
			i.signal()
			return
		}
	}
}

// pull pulls image if it is due and still absent; it answers whether it tried.
func (i *images) pull(ctx context.Context, image string) bool {
	if i.now().Before(i.pulls[image].at) {
		return false
	}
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
	id, err := i.fetch(ctx, image)
	if err != nil {
		we.Bool("degraded", true).Failure(err)
		i.pulls[image] = i.later(i.pulls[image])
		return true
	}
	delete(i.pulls, image)
	i.own[image] = ownImage{Reference: image, ID: id}
	i.save()
	i.arrived()
	we.Success()
	return true
}

// fetch pulls image if the volume has the room and answers the id it got.
func (i *images) fetch(ctx context.Context, image string) (string, error) {
	free, err := i.free()
	if err != nil {
		return "", err
	}
	if free < pullFreeBytes {
		return "", errors.New("less than 20 GiB are free: nothing is pulled")
	}
	if err := i.runtime.Pull(ctx, image); err != nil {
		return "", err
	}
	id, _, err := i.runtime.ImageNames(ctx, image)
	return id, err
}

func (i *images) later(retry imageRetry) imageRetry {
	retry.at = i.now().Add(imageRetries[min(retry.failures, len(imageRetries)-1)])
	retry.failures++
	return retry
}

// age marks since when no target names a pulled image.
func (i *images) age(named []string) {
	changed := false
	for image, own := range i.own {
		switch isNamed := slices.Contains(named, image); {
		case isNamed && !own.UnnamedSince.IsZero():
			own.UnnamedSince = time.Time{}
		case !isNamed && own.UnnamedSince.IsZero():
			own.UnnamedSince = i.now()
		default:
			continue
		}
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
		if !own.UnnamedSince.IsZero() && i.now().Sub(own.UnnamedSince) >= unnamedImageLifetime && !i.now().Before(i.removals[image].at) {
			due = append(due, image)
		}
	}
	slices.Sort(due)
	return due
}

// remove removes a pulled image, or forgets it without removing anything once it is not the agent's
// anymore: another image stands under the reference, or somebody gave it a tag of their own.
func (i *images) remove(ctx context.Context, image string) {
	we := wideevent.Begin(i.emitter, "agent.image_remove")
	defer we.Emit()
	we.String("image.reference", image)
	id, tags, err := i.runtime.ImageNames(ctx, image)
	gone := errors.Is(err, model.ErrImageMissing)
	ours := err == nil && id == i.own[image].ID && !slices.ContainsFunc(tags, func(tag string) bool { return !i.pulled(tag) })
	if ours {
		err = i.runtime.RemoveImage(ctx, image)
	}
	if err != nil && !gone {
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

// pulled says whether the tag is a reference the agent pulled, however either is written.
func (i *images) pulled(tag string) bool {
	for image := range i.own {
		if canonical(image) == canonical(tag) {
			return true
		}
	}
	return false
}

// canonical is a reference in full, its tag latest when it names neither a tag nor a digest.
func canonical(image string) string {
	named, err := reference.ParseNormalizedNamed(image)
	if err != nil {
		return image
	}
	return reference.TagNameOnly(named).String()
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
