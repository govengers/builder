package agent

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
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
	failing error // every pull and removal
}

func (h *imageHost) Pull(_ context.Context, image string) error {
	h.pulls = append(h.pulls, image)
	if h.failing != nil {
		return h.failing
	}
	h.ids[image], h.tags[image] = digestOf("a"), []string{image}
	return nil
}

func (h *imageHost) ImageNames(_ context.Context, image string) (string, []string, error) {
	h.asked = append(h.asked, image)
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
	delete(h.ids, image)
	return nil
}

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
	driven.look(named, lacking)
	driven.pass(context.Background())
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

	require.Equal(t, []string{sandbox}, driven.host.removes)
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
