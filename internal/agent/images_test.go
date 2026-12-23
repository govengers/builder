package agent

import (
	"context"
	"errors"
	"fmt"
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
	asked   []string
	pulls   []string
	failing error // every pull
	// vanishing, when set, is a pull that succeeds and leaves no image behind.
	vanishing bool
	blind     map[string]error // the inspections of these references
}

func (h *imageHost) Pull(_ context.Context, image string) error {
	h.pulls = append(h.pulls, image)
	if h.failing != nil {
		return h.failing
	}
	if !h.vanishing {
		h.ids[image] = digestOf("a")
	}
	return nil
}

func (h *imageHost) Digest(_ context.Context, image string) (string, error) {
	h.asked = append(h.asked, image)
	if err := h.blind[image]; err != nil {
		return "", err
	}
	id, found := h.ids[image]
	if !found {
		return "", fmt.Errorf("image %s: %w", image, model.ErrImageMissing)
	}
	return id, nil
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
	driven := &puller{host: &imageHost{ids: map[string]string{}}, clock: time.Unix(1_000_000, 0), free: 100 << 30}
	driven.images = newImages(driven.host, func() (int64, error) { return driven.free, nil },
		wideevent.EmitterFunc(func(*wideevent.Event) {}), func() { driven.arrived++ })
	driven.now = func() time.Time { return driven.clock }
	return driven
}

// read is one look of the pool and the pass it wakes.
func (driven *puller) read(named, lacking []string) {
	read := make([]targetImage, 0, len(named))
	for _, image := range named {
		missing := slices.Contains(lacking, image)
		read = append(read, targetImage{reference: image, lacking: missing, present: !missing && driven.host.blind[image] == nil})
	}
	driven.look(read)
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

// The floor holds for the data directory's volume and, when one is watched, for Docker's.
func TestThePullsSeeTheFullestVolume(t *testing.T) {
	t.Parallel()
	host := &Host{options: HostOptions{AgentDirectory: "/data/agent"}}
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

func TestAPullThatLeavesNoImageWaitsAndTheNextGetsItsTurn(t *testing.T) {
	t.Parallel()
	driven := newPuller(t)
	driven.host.vanishing = true
	both := []string{sandbox, "registry.example.com/other:1"}

	for range 4 {
		driven.read(both, both)
	}

	require.Equal(t, both, driven.host.pulls, "each once, then both wait")
	require.Zero(t, driven.arrived)
}

func TestOneImageUnderTwoSpellingsIsPulledAndWaitedForOnce(t *testing.T) {
	t.Parallel()
	driven := newPuller(t)
	driven.host.failing = errors.New("denied")
	both := []string{"registry.example.com/sandbox", "registry.example.com/sandbox:latest"}

	driven.read(both, both)
	driven.pass(context.Background())

	require.Equal(t, both[:1], driven.host.pulls)
}
