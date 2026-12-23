package agent

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// imageHost is a runtime's images as the test sets them, and what the agent asked of it.
type imageHost struct {
	ids     map[string]string
	tags    map[string][]string
	asked   []string
	pulls   []string
	removes []string
	failing error            // every pull and removal
	blind   map[string]error // the inspections of these references
	// afterPull, when set, happens once a pull succeeded.
	afterPull func()
}

func (h *imageHost) Pull(_ context.Context, image string) error {
	h.pulls = append(h.pulls, image)
	if h.failing != nil {
		return h.failing
	}
	h.ids[image], h.tags[image] = digestOf("a"), []string{image}
	if h.afterPull != nil {
		h.afterPull()
	}
	return nil
}

func (h *imageHost) ImageNames(_ context.Context, image string) (string, []string, error) {
	h.asked = append(h.asked, image)
	if err := h.blind[image]; err != nil {
		return "", nil, err
	}
	id, found := h.ids[image]
	if !found {
		return "", nil, fmt.Errorf("image %s: %w", image, model.ErrImageMissing)
	}
	return id, h.tags[image], nil
}

func (h *imageHost) RemoveImage(_ context.Context, image string) error {
	h.removes = append(h.removes, image)
	if h.failing != nil {
		return h.failing
	}
	for reference, id := range h.ids {
		if id == image {
			delete(h.ids, reference)
		}
	}
	return nil
}

func (h *imageHost) RootDirectory(context.Context) (string, error) { return "/var/lib/docker", nil }

// puller is the images task driven pass by pass, on a clock and a volume of the test's.
type puller struct {
	*images
	host    *imageHost
	clock   time.Time
	free    int64
	arrived int
}

func newPuller(t *testing.T) *puller {
	t.Helper()
	driven := &puller{host: &imageHost{ids: map[string]string{}, tags: map[string][]string{}}, clock: time.Unix(1_000_000, 0), free: 100 << 30}
	driven.images = restarted(driven, t.TempDir())
	return driven
}

// restarted is the task of a new process of the agent on directory.
func restarted(driven *puller, directory string) *images {
	created := newImages(driven.host, directory, func() (int64, error) { return driven.free, nil }, wideevent.EmitterFunc(func(*wideevent.Event) {}), func() { driven.arrived++ })
	created.now = func() time.Time { return driven.clock }
	created.load()
	return created
}

// read is one look of the pool and the pass it wakes.
func (driven *puller) read(named, lacking []string) {
	driven.look(driven.targets(named, lacking))
	driven.pass(context.Background())
}

// targets are what the pool would read of the host: every named reference with the id it holds.
func (driven *puller) targets(named, lacking []string) []targetImage {
	read := make([]targetImage, 0, len(named))
	for _, image := range named {
		missing := slices.Contains(lacking, image)
		target := targetImage{reference: image, lacking: missing}
		if !missing && driven.host.blind[image] == nil {
			target.id = driven.host.ids[image]
		}
		read = append(read, target)
	}
	return read
}

const sandbox = "registry.example.com/sandbox:1"

func TestAnImageTheRuntimeLacksIsPulledOneAtATime(t *testing.T) {
	t.Parallel()
	driven := newPuller(t)
	second := "registry.example.com/other:1"
	both := []string{sandbox, second}

	driven.read(both, both)
	require.Equal(t, []string{sandbox}, driven.host.pulls, "one a pass")
	require.Equal(t, 1, driven.arrived, "the pool reports it at once")
	driven.read(both, both) // a look older than the pull names it lacking still
	driven.read(both, []string{second})

	require.Equal(t, []string{sandbox, second}, driven.host.pulls, "each once")
	require.Len(t, restarted(driven, driven.directory).own, 2, "the list outlives the process")
}

func TestANameWithoutARegistryIsNeverAskedFor(t *testing.T) {
	t.Parallel()
	driven := newPuller(t)
	named := []string{"builder-sandbox:abc", "team/sandbox:1"}

	driven.read(named, named)
	driven.read(named, named)

	require.Empty(t, driven.host.pulls)
	require.Empty(t, driven.host.asked)
}

func TestAFullVolumeAndADeniedImageAreTriedAgainLaterAndLater(t *testing.T) {
	t.Parallel()
	driven := newPuller(t)
	driven.free = pullFreeBytes - 1
	driven.read([]string{sandbox}, []string{sandbox})
	require.Empty(t, driven.host.pulls, "nothing is pulled below the free bytes")

	driven.free, driven.host.failing = pullFreeBytes, errors.New("denied")
	pulls := 0
	for _, wait := range []time.Duration{time.Minute, 5 * time.Minute, 15 * time.Minute, 15 * time.Minute} {
		driven.clock = driven.clock.Add(wait - time.Second)
		driven.read([]string{sandbox}, []string{sandbox})
		require.Len(t, driven.host.pulls, pulls, "not before %s", wait)
		driven.clock = driven.clock.Add(time.Second)
		driven.read([]string{sandbox}, []string{sandbox})
		pulls++
		require.Len(t, driven.host.pulls, pulls, "at %s", wait)
	}
	require.Empty(t, driven.own, "nothing came, so nothing is the agent's")
}

func TestAFailedImageDoesNotHoldBackTheNext(t *testing.T) {
	t.Parallel()
	driven := newPuller(t)
	driven.host.failing = errors.New("denied")
	both := []string{sandbox, "registry.example.com/other:1"}

	driven.read(both, both)
	driven.pass(context.Background())

	require.Equal(t, both, driven.host.pulls)
}

func TestAPulledImageNoTargetNamesForTwoDaysIsRemoved(t *testing.T) {
	t.Parallel()
	driven := newPuller(t)
	driven.read([]string{sandbox}, []string{sandbox})

	driven.read(nil, nil)
	driven.clock = driven.clock.Add(unnamedImageLifetime - time.Hour)
	driven.read([]string{sandbox}, nil) // named again: the two days start anew
	driven.read(nil, nil)
	driven.clock = driven.clock.Add(unnamedImageLifetime - time.Second)
	driven.read(nil, nil)
	require.Empty(t, driven.host.removes)
	driven.images = restarted(driven, driven.directory) // the days are the list's, not the process's
	driven.clock = driven.clock.Add(time.Second)
	driven.read(nil, nil)

	require.Equal(t, []string{digestOf("a")}, driven.host.removes, "by its id")
	require.Empty(t, restarted(driven, driven.directory).own)
}

func TestAnImageLoadedByHandIsNeverRemoved(t *testing.T) {
	t.Parallel()
	expire := func(driven *puller) {
		driven.read(nil, nil)
		driven.clock = driven.clock.Add(unnamedImageLifetime)
		driven.read(nil, nil)
	}

	driven := newPuller(t)
	driven.host.ids[sandbox] = digestOf("b") // there before any target: not pulled
	driven.read([]string{sandbox}, []string{sandbox})
	expire(driven)
	require.Empty(t, driven.host.pulls)
	require.Empty(t, driven.host.removes)

	for name, change := range map[string]func(driven *puller){
		"another image under the reference": func(driven *puller) { driven.host.ids[sandbox] = digestOf("b") },
		"a tag of somebody's own":           func(driven *puller) { driven.host.tags[sandbox] = []string{sandbox, "kept:latest"} },
	} {
		driven := newPuller(t)
		driven.read([]string{sandbox}, []string{sandbox})
		change(driven)
		expire(driven)
		require.Empty(t, driven.host.removes, name)
		require.Empty(t, driven.own, name+": it is not the agent's anymore")
	}
}

func TestAnImageInUseIsRemovedLater(t *testing.T) {
	t.Parallel()
	driven := newPuller(t)
	driven.read([]string{sandbox}, []string{sandbox})
	driven.read(nil, nil)
	driven.host.failing = errors.New("conflict: the image is used by a container")
	driven.clock = driven.clock.Add(unnamedImageLifetime)
	driven.read(nil, nil)
	driven.read(nil, nil)
	require.Len(t, driven.host.removes, 1, "not at every look")

	driven.host.failing = nil
	driven.clock = driven.clock.Add(time.Minute)
	driven.read(nil, nil)

	require.Len(t, driven.host.removes, 2)
	require.Empty(t, driven.own)
}

// A list that cannot be read removes nothing and stops nothing.
func TestAnUnreadableListOfImagesIsTakenAsEmpty(t *testing.T) {
	t.Parallel()
	driven := newPuller(t)
	require.NoError(t, os.WriteFile(filepath.Join(driven.directory, imagesFile), []byte("{"), 0o600))

	driven.images = restarted(driven, driven.directory)
	driven.read([]string{sandbox}, []string{sandbox})

	require.Equal(t, []string{sandbox}, driven.host.pulls)
}

// expire lets a pulled image's two days pass with these targets.
func (driven *puller) expire(named ...string) {
	driven.read(named, nil)
	driven.clock = driven.clock.Add(unnamedImageLifetime)
	driven.read(named, nil)
}

func TestImagesWhosePullsKeepFailingNeverKeepAnotherFromItsTurn(t *testing.T) {
	t.Parallel()
	driven := newPuller(t)
	driven.host.failing = errors.New("timed out")
	images := []string{}
	for _, name := range []string{"a", "b", "c", "d", "e"} {
		images = append(images, "registry.example.com/"+name+":1")
	}

	for range 8 { // each pull takes its whole bound, so an earlier image is always due again
		driven.read(images, images)
		driven.clock = driven.clock.Add(5 * time.Minute)
	}

	require.Contains(t, driven.host.pulls, images[4])
}

func TestOneImageUnderAnotherNameIsStillNamed(t *testing.T) {
	t.Parallel()
	const untagged, latest = "registry.example.com/sandbox", "registry.example.com/sandbox:latest"
	pinned := "registry.example.com/sandbox@" + digestOf("a")
	for name, renamed := range map[string][2]string{"the default tag written out": {untagged, latest}, "pinned to its digest": {sandbox, pinned}, "written with tag and digest": {pinned, "registry.example.com/sandbox:1@" + digestOf("a")}} {
		driven := newPuller(t)
		driven.read([]string{renamed[0]}, []string{renamed[0]})
		driven.host.ids[renamed[1]] = digestOf("a")

		driven.expire(renamed[1])

		require.Empty(t, driven.host.removes, name)
		require.Len(t, driven.own, 1, name)
	}
}

func TestNothingIsRemovedWhileATargetCannotBeResolved(t *testing.T) {
	t.Parallel()
	const other = "registry.example.com/other@sha256:0000"
	driven := newPuller(t)
	driven.read([]string{sandbox}, []string{sandbox})
	driven.host.blind = map[string]error{other: errors.New("no answer")}

	driven.expire(other)
	require.Empty(t, driven.host.removes)

	driven.host.blind = nil
	driven.host.ids[other] = digestOf("a") // it turns out to be the image
	driven.clock = driven.clock.Add(time.Hour)
	driven.pass(context.Background())
	require.Empty(t, driven.host.removes)
	require.Len(t, driven.own, 1)
}

func TestAnImageNamedBetweenTwoPassesStartsItsDaysAnew(t *testing.T) {
	t.Parallel()
	driven := newPuller(t)
	driven.read([]string{sandbox}, []string{sandbox})
	driven.read(nil, nil)
	driven.clock = driven.clock.Add(unnamedImageLifetime)

	// two looks while the task is held by a pull: named again, then dropped again
	driven.look(driven.targets([]string{sandbox}, nil))
	driven.look(nil)
	driven.pass(context.Background())

	require.Empty(t, driven.host.removes)
}

func TestAFailedLookupKeepsTheWaitAfterAFailedPull(t *testing.T) {
	t.Parallel()
	driven := newPuller(t)
	driven.host.failing = errors.New("denied")
	driven.read([]string{sandbox}, []string{sandbox})

	driven.host.blind = map[string]error{sandbox: errors.New("no answer")}
	driven.read([]string{sandbox}, nil) // neither there nor lacking
	driven.host.blind = nil
	driven.read([]string{sandbox}, []string{sandbox})

	require.Len(t, driven.host.pulls, 1)
}

func TestAPulledImageWhoseInspectionFailedStaysTheAgents(t *testing.T) {
	t.Parallel()
	driven := newPuller(t)
	driven.host.afterPull = func() { driven.host.blind = map[string]error{sandbox: errors.New("no answer")} }
	driven.read([]string{sandbox}, []string{sandbox})
	require.Empty(t, restarted(driven, driven.directory).own[sandbox].ID)
	require.Len(t, restarted(driven, driven.directory).own, 1)

	driven.host.blind = nil
	driven.expire()

	require.Equal(t, []string{digestOf("a")}, driven.host.removes)
}

// The floor holds for the data directory's volume and, when one is watched, for Docker's.
func TestThePullsSeeTheFullestVolume(t *testing.T) {
	t.Parallel()
	host := &Host{options: HostOptions{ImagesDirectory: "/data/agent"}}
	free := map[string]int64{"/data/agent": 100, "/docker-volume": 7}
	host.freeBytes = func(directory string) (int64, error) { return free[directory], nil }

	alone, err := host.freeForImages()
	require.NoError(t, err)
	require.Equal(t, int64(100), alone)

	host.options.DockerVolumeDirectory = "/docker-volume"
	both, err := host.freeForImages()
	require.NoError(t, err)
	require.Equal(t, int64(7), both)
}

func TestAnUnwatchedDockerVolumeIsSaidOnce(t *testing.T) {
	t.Parallel()
	for data, said := range map[string]int{"/var/lib/builder": 1, "/var/lib": 0, "/var/lib/docker": 0} {
		events := 0
		sayUnwatched(context.Background(), &imageHost{}, data, wideevent.EmitterFunc(func(*wideevent.Event) { events++ }))
		require.Equal(t, said, events, data)
	}
}
