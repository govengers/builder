package agent

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/execute"
)

type silent struct{}

func (silent) Emit(*wideevent.Event) {}

const gibibyte = int64(1 << 30)

// disk is a volume with some space free and what the agent could remove of it.
type disk struct {
	mutex    sync.Mutex
	free     int64
	unused   []*removable
	leftover int   // interrupted removals
	fails    error // of a listing
	listings int   // that measured
	wholes   int   // under the floor
	during   func(ctx context.Context) error
}

// removable frees its bytes; taken is one a run uses by the time it would go.
type removable struct {
	disk  *disk
	used  time.Time
	bytes int64
	taken bool
	stuck error
	gone  bool
}

func (r *removable) Used() time.Time { return r.used }
func (r *removable) Bytes() int64    { return r.bytes }

func (r *removable) Remove(context.Context) (bool, error) {
	if r.taken || r.stuck != nil {
		return false, r.stuck
	}
	r.gone = true
	r.disk.add(r.bytes)
	return true, nil
}

// has adds something of gibibytes last used hours ago to the disk.
func (d *disk) has(hours int, gibibytes int64) *removable {
	added := &removable{disk: d, used: time.Now().Add(-time.Duration(hours) * time.Hour), bytes: gibibytes * gibibyte}
	d.unused = append(d.unused, added)
	return added
}

func (d *disk) add(bytes int64) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.free += bytes
}

func (d *disk) set(gibibytes int64) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.free = gibibytes * gibibyte
}

func (d *disk) read() (int64, error) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return d.free, nil
}

func (d *disk) RemoveInterrupted(context.Context) error { d.leftover = 0; return nil }

func (d *disk) Unused(ctx context.Context, whole bool) (execute.Unused, error) {
	if whole {
		d.wholes++
	} else {
		d.listings++
	}
	if d.during != nil && !whole {
		if err := d.during(ctx); err != nil {
			return execute.Unused{}, err
		}
	}
	d.unused = slices.DeleteFunc(d.unused, func(one *removable) bool { return one.gone })
	var unused execute.Unused
	for _, one := range d.unused {
		unused.Removables = append(unused.Removables, one)
	}
	return unused, d.fails
}

// keeperOf keeps the disk with these marks and this maximum, in gibibytes.
func keeperOf(volume *disk, low, floor, maximum int64) *roomKeeper {
	cleaned := make(chan struct{})
	close(cleaned)
	return &roomKeeper{
		low: low * gibibyte, floor: floor * gibibyte, maximum: maximum * gibibyte, free: volume.read, space: volume,
		say: func(bool) {}, emitter: silent{}, cleaned: cleaned, wake: make(chan struct{}, 1),
	}
}

// Under the mark the agent has no room until a tenth above it is free, so a free space close to
// the mark does not flap; what waited for room is told.
func TestTheAgentHasNoRoomUnderItsMark(t *testing.T) {
	t.Parallel()
	volume := &disk{}
	keeper := keeperOf(volume, 60, 0, 0)
	var said []bool
	back := 0
	keeper.say = func(noRoom bool) { said = append(said, noRoom) }
	keeper.back = func() { back++ }
	for _, step := range []struct {
		free int64
		said []bool
	}{
		{61, nil},
		{59, []bool{true}},
		{65, []bool{true}}, // within the tenth
		{66, []bool{true, false}},
		{60, []bool{true, false}},
	} {
		volume.set(step.free)
		keeper.look()
		require.Equal(t, step.said, said, "%d GiB free", step.free)
	}
	require.Equal(t, 1, back)
}

// A pass takes the longest unused first and asks the disk anew after each: it stops where a tenth
// above the mark is free.
func TestAPassStopsOnceThereIsRoom(t *testing.T) {
	t.Parallel()
	volume := &disk{free: 59 * gibibyte}
	keeper := keeperOf(volume, 60, 0, 0)
	newest, oldest, middle := volume.has(2, 5), volume.has(72, 4), volume.has(48, 3)

	keeper.look()
	keeper.pass(t.Context())

	require.True(t, oldest.gone)
	require.True(t, middle.gone)
	require.False(t, newest.gone, "66 GiB are free without it")
}

// One pass serves the free space and the bound of all caches: what goes for one counts for the
// other, so nothing is evicted twice.
func TestThePassServesTheRoomAndTheBoundAtOnce(t *testing.T) {
	t.Parallel()
	volume := &disk{free: 59 * gibibyte}
	keeper := keeperOf(volume, 60, 0, 13)
	for hours := range 20 {
		volume.has(hours+2, 1)
	}

	keeper.look()
	keeper.pass(t.Context())

	require.Equal(t, 66*gibibyte, volume.free, "7 GiB for both, not 14")
	require.Equal(t, 1, volume.listings)
}

// The bound is one of what can go: without any mark it takes the longest unused down to it, and
// what a run took meanwhile or what does not go leaves the sum instead of costing another its place.
func TestTheBoundIsOfWhatCanGo(t *testing.T) {
	t.Parallel()
	volume := &disk{}
	keeper := keeperOf(volume, 0, 0, 2)
	taken, stuck, idle, kept, newest := volume.has(9, 1), volume.has(8, 1), volume.has(7, 1), volume.has(6, 1), volume.has(5, 1)
	taken.taken, stuck.stuck = true, errors.New("it does not go")

	keeper.look()
	keeper.pass(t.Context())

	require.True(t, idle.gone, "three were left of the sum")
	require.False(t, kept.gone)
	require.False(t, newest.gone)
	keeper.look()
	keeper.pass(t.Context())
	require.Equal(t, 1, volume.listings, "the next measure comes at the slower rhythm")
}

// Where the disk stays full though nothing of the agent's is left to take, the caches are not
// measured at every look.
func TestAnExhaustedPassIsNotRepeatedAtOnce(t *testing.T) {
	t.Parallel()
	volume := &disk{free: 50 * gibibyte}
	keeper := keeperOf(volume, 60, 0, 0)
	volume.has(3, 1)

	for range 3 {
		keeper.look()
		keeper.pass(t.Context())
	}

	require.Equal(t, 1, volume.listings)
	require.True(t, keeper.full(), "and it stays without room")
}

// A pass that did not come to its end is tried again at the next look. What it had listed goes for
// the room; for the maximum nothing does, since nobody knows the sum of what was not listed.
func TestACutPassIsRepeatedAtTheNextLook(t *testing.T) {
	t.Parallel()
	for name, marks := range map[string]struct {
		low, maximum int64
		removes      bool
	}{
		"bound": {maximum: 1},
		"room":  {low: 60, removes: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			volume := &disk{free: 50 * gibibyte, fails: context.DeadlineExceeded}
			kept := keeperOf(volume, marks.low, 0, marks.maximum)
			listed := volume.has(4, 2)

			kept.look()
			kept.pass(t.Context())
			require.Equal(t, marks.removes, listed.gone)
			kept.look()
			kept.pass(t.Context())

			require.Equal(t, 2, volume.listings)
		})
	}
}

// Interrupted removals are finished at the start of a pass, also of one that has nothing to take.
func TestEveryPassFinishesInterruptedRemovals(t *testing.T) {
	t.Parallel()
	volume := &disk{leftover: 1}
	keeper := keeperOf(volume, 0, 0, 1)

	keeper.look()
	keeper.pass(t.Context())

	require.Zero(t, volume.leftover)
}

// Under the floor all that nothing uses is listed, whole and unmeasured, at every look: the longest
// unused goes first and what the room needs no more stays.
func TestUnderTheFloorEverythingUnusedMayGo(t *testing.T) {
	t.Parallel()
	volume := &disk{free: 30 * gibibyte}
	keeper := keeperOf(volume, 60, 50, 1)
	newest, oldest := volume.has(0, 20), volume.has(9, 40)

	keeper.look()
	keeper.pass(t.Context())

	require.Equal(t, 1, volume.wholes)
	require.Zero(t, volume.listings)
	require.True(t, oldest.gone)
	require.False(t, newest.gone)
	volume.set(20)
	keeper.look()
	keeper.pass(t.Context())
	require.True(t, newest.gone, "no rhythm holds it back")
}

// The look waits for no pass: while one measures the caches the agent loses its room at the next
// look, and the floor ends the measuring so that the quick pass follows.
func TestTheLookWaitsForNoPass(t *testing.T) {
	t.Parallel()
	volume := &disk{free: 80 * gibibyte}
	measuring := make(chan struct{}, 1)
	volume.during = func(ctx context.Context) error {
		measuring <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	}
	keeper := keeperOf(volume, 60, 50, 1)
	var noRoom atomic.Bool
	keeper.say = noRoom.Store
	idle := volume.has(2, 40)
	ended := make(chan error, 1)
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	go func() { ended <- keeper.clean(ctx) }()
	keeper.look()
	<-measuring

	volume.set(55)
	keeper.look()
	require.True(t, noRoom.Load())
	volume.set(45)
	keeper.look()

	require.Eventually(t, func() bool {
		free, _ := volume.read()
		return free == 85*gibibyte
	}, 10*time.Second, 5*time.Millisecond)
	stop()
	require.ErrorIs(t, <-ended, context.Canceled)
	require.True(t, idle.gone)
}

// The keeper says that the disk is full before the leftovers of an earlier process are gone, and
// removes nothing until then: what their sandboxes mount is on no record.
func TestTheKeeperRemovesNothingBeforeTheLeftoversAreGone(t *testing.T) {
	t.Parallel()
	volume := &disk{}
	keeper := keeperOf(volume, 1, 0, 0)
	cleaned := make(chan struct{})
	keeper.cleaned = cleaned
	idle := volume.has(3, 2)
	ended := make(chan error, 1)
	ctx, stop := context.WithCancel(t.Context())
	defer stop()

	keeper.look()
	require.True(t, keeper.full(), "nothing is pulled either")
	go func() { ended <- keeper.clean(ctx) }()
	time.Sleep(50 * time.Millisecond)
	free, _ := volume.read()
	require.Zero(t, free)
	close(cleaned)

	require.Eventually(t, func() bool {
		free, _ := volume.read()
		return free == 2*gibibyte
	}, 10*time.Second, 5*time.Millisecond)
	stop()
	require.ErrorIs(t, <-ended, context.Canceled)
	require.True(t, idle.gone)
}
