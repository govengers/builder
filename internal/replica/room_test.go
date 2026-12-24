package replica_test

import (
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/replica"
)

// disk is a volume of a standby: what others leave of it, less the files copied there.
type disk struct {
	side   *side
	others atomic.Int64
}

const floor = 1000

func (d *disk) free() int64 {
	files, err := d.side.files.List()
	if err != nil {
		return 0
	}
	free := d.others.Load()
	for _, file := range files {
		free -= file.Size
	}
	return free
}

func (d *disk) ReserveAbove(size, kept int64) (func(), error) {
	if free := d.free(); free-kept <= size {
		return nil, fmt.Errorf("%w: %d free", model.ErrNoRoom, free)
	}
	return func() {}, nil
}

// roomy follows with a disk of the standby's that has room bytes besides the floor.
func roomy(t *testing.T, leader *leading, standby *side, room int64) (*disk, *replica.Follower) {
	t.Helper()
	volume := &disk{side: standby}
	volume.others.Store(floor + room)
	follower, _ := follow(t, leader, standby, func(options *replica.FollowerOptions) {
		options.Room, options.Floor = volume, floor
	})
	return volume, follower
}

// Under its floor a standby gives up the files between agents, then the old logs, never a
// repository, and is not complete; it starts again only once all it lacks fits with room to
// spare, so it does not flap (B166).
func TestAStandbyUnderItsFloorGivesUpFilesThenOldLogs(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	project := leader.project(t)
	leader.commit(t, project, "refs/accepted/run", "content")
	content := strings.Repeat("f", 600)
	file := blobName(project, content)
	old, recent := logName(), logName()
	leader.write(t, file, content)
	leader.write(t, old, strings.Repeat("o", 300))
	leader.write(t, recent, strings.Repeat("r", 100))
	volume, follower := roomy(t, leader, standby, 2000)
	requireComplete(t, follower)
	standby.age(t, old)
	require.False(t, follower.Short())
	refs := standby.refs(t, project)

	// Others fill the disk: giving up the file is enough.
	volume.others.Store(floor + 600)
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		assert.NotContains(check, standby.contents(check), file)
	}, 10*time.Second, 10*time.Millisecond)
	require.True(t, follower.Short())
	require.False(t, follower.Complete())
	require.Contains(t, standby.contents(t), old, "enough was free without it")

	// What it gave up would fit, but not with the floor and room to spare.
	volume.others.Store(floor + 1000 + floor/10 - 1)
	require.Never(t, func() bool { return !follower.Short() }, 500*time.Millisecond, 10*time.Millisecond)
	require.NotContains(t, standby.contents(t), file)

	volume.others.Store(floor + 2000)
	requireComplete(t, follower)
	require.False(t, follower.Short())
	require.Equal(t, leader.contents(t), standby.contents(t))
	require.Equal(t, refs, standby.refs(t, project))
}

// Where the files do not free enough, the logs written here long ago go too; the others stay.
func TestAStandbyGivesUpOldLogsWhenItsFilesAreNotEnough(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	project := leader.project(t)
	content := strings.Repeat("f", 100)
	file := blobName(project, content)
	old, recent := logName(), logName()
	leader.write(t, file, content)
	leader.write(t, old, strings.Repeat("o", 300))
	leader.write(t, recent, strings.Repeat("r", 100))
	volume, follower := roomy(t, leader, standby, 2000)
	requireComplete(t, follower)
	standby.age(t, old) // three hours: not old enough yet

	volume.others.Store(floor + 150)
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		assert.NotContains(check, standby.contents(check), file)
	}, 10*time.Second, 10*time.Millisecond)
	require.Never(t, func() bool { _, there := standby.contents(t)[old]; return !there }, 300*time.Millisecond, 10*time.Millisecond)

	standby.ageBy(t, old, 8*24*time.Hour)
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		assert.NotContains(check, standby.contents(check), old)
	}, 10*time.Second, 10*time.Millisecond)
	require.Contains(t, standby.contents(t), recent)
}

// What does not fit is not copied, and a leader whose own copies are not complete has nothing
// given up under it: these may be the only ones.
func TestNothingIsGivenUpUnderAnIncompleteLeader(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	leader.incomplete.Store(true)
	project := leader.project(t)
	content := strings.Repeat("f", 600)
	file, kept := blobName(project, content), blobName(project, "kept")
	leader.write(t, file, content)
	standby.write(t, kept, "kept")

	volume, follower := roomy(t, leader, standby, 500)

	require.Eventually(t, follower.Short, 10*time.Second, 10*time.Millisecond)
	volume.others.Store(floor) // under the floor now, with a copy to give up
	require.Never(t, func() bool {
		contents := standby.contents(t)
		_, stays := contents[kept]
		_, copied := contents[file]
		return !stays || copied
	}, 500*time.Millisecond, 10*time.Millisecond)
}
