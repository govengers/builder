package replica_test

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/govengers/builder/internal/testapplication"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/replica"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testwait"
)

func asking(record *named) func(*replica.FollowerOptions) {
	return func(options *replica.FollowerOptions) { options.Record = record }
}

func (s *side) has(name string) bool {
	_, err := os.Stat(filepath.Join(s.directory, filepath.FromSlash(name)))
	return err == nil
}

// A leader that lacks what the record names, and calls itself complete, destroys nothing: neither
// by what its list lacks nor by what it tells. With a record that does not answer nothing is
// removed either (B166).
func TestNobodyRemovesWhatTheRecordNames(t *testing.T) {
	t.Parallel()
	for name, record := range map[string]func(file, log string, project uuid.UUID) *named{
		"named": func(file, log string, project uuid.UUID) *named {
			return &named{files: map[string]bool{file: true, log: true}, projects: map[uuid.UUID]bool{project: true}}
		},
		"unreadable": func(string, string, uuid.UUID) *named { return &named{failed: errors.New("the database is away")} },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			leader, standby := newLeading(t), newSide(t)
			project := standby.project(t)
			file, log := blobName(project, "only here"), logName()
			standby.write(t, file, "only here")
			standby.write(t, log, "a log")
			standby.age(t, file)
			standby.age(t, log)
			follow(t, leader, standby, asking(record(file, log, project)))
			testwait.Never(t, func() bool { return !standby.has(file) || !standby.has(log) }, 300*time.Millisecond, 10*time.Millisecond)
			leader.feed.FileRemoved(file)
			testwait.Never(t, func() bool { return !standby.has(file) }, 300*time.Millisecond, 10*time.Millisecond)
			_, err := os.Stat(standby.repositories.Path(project))
			require.NoError(t, err)
		})
	}
}

// For want of room a standby gives up only what the leader has just said it has, and first
// withdraws that its copies were ever whole.
func TestAStandbyShortOfRoomKeepsWhatTheLeaderLacks(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	project := leader.project(t)
	shared, only := blobName(project, strings.Repeat("s", 300)), blobName(project, strings.Repeat("o", 300))
	leader.write(t, shared, strings.Repeat("s", 300))
	standby.write(t, only, strings.Repeat("o", 300))
	volume, follower := roomy(t, leader, standby, 2000)
	requireComplete(t, follower)
	require.Eventually(t, func() bool { return !standby.files.CopiedUntil().IsZero() }, 10*time.Second, 10*time.Millisecond)

	volume.others.Store(floor + 100)
	require.Eventually(t, func() bool { return !standby.has(shared) }, 10*time.Second, 10*time.Millisecond)
	require.True(t, standby.has(only), "the only copy")
	require.True(t, standby.files.CopiedUntil().IsZero())
	until, err := replica.CopiedUntil(standby.directory)
	require.NoError(t, err)
	require.True(t, until.IsZero(), "withdrawn on the disk too")
}

// What was last written of copied-until is kept: asking reads no disk.
func TestCopiedUntilIsKeptInMemory(t *testing.T) {
	t.Parallel()
	standby := newSide(t)
	moment := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	require.NoError(t, standby.files.MarkCopiedUntil(moment))
	require.NoError(t, os.Remove(filepath.Join(standby.directory, "copied-until")))
	require.Equal(t, moment, standby.files.CopiedUntil())
	require.NoError(t, standby.files.MarkCopiedUntil(moment))
	again, err := replica.NewTree(standby.directory)
	require.NoError(t, err)
	require.Equal(t, moment, again.CopiedUntil(), "read once at the start")
}

// A new leader's fetch of what it lacks: from a replica that has it; lost when every one said no;
// to be asked again when one did not answer; nothing for what the record names no more.
func TestFillAsksTheOtherReplicas(t *testing.T) {
	t.Parallel()
	peer, leader := newLeading(t), newSide(t)
	project := uuid.Must(uuid.NewV7())
	held := replica.Wanted{Name: blobName(project, "held"), Size: 4}
	nowhere := replica.Wanted{Name: blobName(project, "gone"), Size: 4}
	unnamed := replica.Wanted{Name: blobName(project, "pruned"), Size: 6}
	peer.write(t, held.Name, "held")
	signer, err := replica.NewSigner(keys, "installation", nil)
	require.NoError(t, err)
	record := &named{files: map[string]bool{held.Name: true, nowhere.Name: true}}
	var told []string
	peers := []replica.Leader{peer.address()}
	options := &replica.FillOptions{
		Files: leader.files, Signer: signer, Record: record, Stall: time.Second, Until: time.Now().Add(time.Minute),
		Asked: map[string]string{}, Room: service.NewRoomLedger(t.TempDir()),
		Peers:   func(context.Context) ([]replica.Leader, error) { return peers, nil },
		Fetched: func(name string, _ int64) { told = append(told, name) },
	}
	missing, err := replica.Missing(leader.files, []replica.Wanted{held, nowhere, unnamed})
	require.NoError(t, err)
	require.Len(t, missing, 3)
	filled, err := replica.Fill(t.Context(), options, missing)
	require.NoError(t, err)
	require.Empty(t, filled.Left)
	require.ElementsMatch(t, []replica.Wanted{held, unnamed}, filled.Fetched)
	require.Equal(t, []replica.Wanted{nowhere}, filled.Absent)
	require.Equal(t, []string{held.Name}, told)
	require.True(t, leader.has(held.Name))

	peer.meddling(nowhere.Name, func(writer http.ResponseWriter, _ *http.Request) { writer.WriteHeader(http.StatusServiceUnavailable) })
	filled, err = replica.Fill(t.Context(), options, []replica.Wanted{nowhere})
	require.Error(t, err)
	require.Equal(t, []replica.Wanted{nowhere}, filled.Left)
	require.Empty(t, filled.Absent)

	options.Until = time.Now()
	filled, err = replica.Fill(t.Context(), options, []replica.Wanted{nowhere})
	require.NoError(t, err)
	require.Equal(t, []replica.Wanted{nowhere}, filled.Left, "after the time, not asked again of the same replica")
	require.True(t, options.AskedAll(nowhere.Name, peers))

	other := newLeading(t)
	other.name = "another"
	other.write(t, nowhere.Name, "gone")
	peers = append(peers, other.address())
	require.False(t, options.AskedAll(nowhere.Name, peers))
	filled, err = replica.Fill(t.Context(), options, []replica.Wanted{nowhere})
	require.NoError(t, err)
	require.Equal(t, []replica.Wanted{nowhere}, filled.Fetched, "a replica never asked is asked even then")
}

// Neither a disk without room nor a refusal is a replica's "no" (B166).
func TestFillTakesNeitherNoRoomNorARefusalForANo(t *testing.T) {
	t.Parallel()
	peer, leader := newLeading(t), newSide(t)
	wanted := replica.Wanted{Name: blobName(uuid.Must(uuid.NewV7()), "held"), Size: 4}
	peer.write(t, wanted.Name, "held")
	signer, err := replica.NewSigner(keys, "installation", nil)
	require.NoError(t, err)
	options := &replica.FillOptions{
		Files: leader.files, Signer: signer, Record: &named{files: map[string]bool{wanted.Name: true}}, Stall: time.Second,
		Until: time.Now().Add(time.Minute), Asked: map[string]string{}, Room: service.NewRoomLedger(t.TempDir()), Floor: 1 << 62,
		Peers:   func(context.Context) ([]replica.Leader, error) { return []replica.Leader{peer.address()}, nil },
		Fetched: func(string, int64) {},
	}

	filled, err := replica.Fill(t.Context(), options, []replica.Wanted{wanted})

	require.ErrorIs(t, err, model.ErrNoRoom)
	require.Equal(t, []replica.Wanted{wanted}, filled.Unwritten)

	options.Floor = 0
	old := peer.address()
	old.Epoch++ // a request the replica refuses
	options.Peers = func(context.Context) ([]replica.Leader, error) { return []replica.Leader{old}, nil }
	filled, err = replica.Fill(t.Context(), options, []replica.Wanted{wanted})
	require.Error(t, err)
	require.Equal(t, []replica.Wanted{wanted}, filled.Left)
	require.Empty(t, filled.Absent)
}

// The disk's half of a new leader's comparison, at the size the plan names.
func TestMissingLooksAt100000Names(t *testing.T) {
	t.Parallel()
	standby := newSide(t)
	project := uuid.Must(uuid.NewV7())
	named := make([]replica.Wanted, 100_000)
	for index := range named {
		named[index] = replica.Wanted{Name: blobName(project, strconv.Itoa(index)), Size: 1}
		if index%2 == 0 {
			standby.write(t, named[index].Name, "x")
		}
	}
	began := time.Now()
	missing, err := replica.Missing(standby.files, named)
	require.NoError(t, err)
	t.Logf("%d names compared in %s", len(named), time.Since(began))
	require.Len(t, missing, len(named)/2)
}

// A follower that has room again ends its session before it is short no longer: the old session
// marks no copy as whole that it gave up (B166).
func TestRoomAgainMarksNothingBeforeItIsCopiedAgain(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	file := blobName(leader.project(t), "data")
	leader.write(t, file, "data")
	volume := &disk{side: standby}
	volume.others.Store(floor + 2000)
	again := make(chan struct{}, 1)
	release := make(chan struct{})
	follower, stop := follow(t, leader, standby, func(options *replica.FollowerOptions) {
		options.Room, options.Floor, options.Retry = volume, floor, 2*time.Second
		options.Emitter = wideevent.EmitterFunc(func(event *wideevent.Event) {
			if event.FieldsMap()["name"] == "replica.room_again" {
				again <- struct{}{}
				<-release // the session's end is held up right after short ended
			}
		})
	})
	requireComplete(t, follower)
	volume.others.Store(floor)
	require.Eventually(t, func() bool { return !standby.has(file) }, testapplication.AwaitDeadline, 10*time.Millisecond)
	volume.others.Store(floor + 2000)
	testapplication.Receive(t, again, testapplication.AwaitDeadline, "room again")

	testwait.Never(t, follower.Complete, 300*time.Millisecond, 10*time.Millisecond)
	require.True(t, standby.files.CopiedUntil().IsZero())

	close(release)
	stop()
}

// One connection per replica and not one per file (B166).
func TestFillKeepsOneClientPerReplica(t *testing.T) {
	t.Parallel()
	var open atomic.Int64
	peer := httptest.NewUnstartedServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) { _, _ = writer.Write([]byte("abcd")) }))
	peer.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			open.Add(1)
		case http.StateClosed:
			open.Add(-1)
		case http.StateActive, http.StateIdle, http.StateHijacked:
		}
	}
	peer.Start()
	t.Cleanup(peer.Close)
	signer, err := replica.NewSigner(keys, "installation", nil)
	require.NoError(t, err)
	record := &named{files: map[string]bool{}}
	var missing []replica.Wanted
	for range 32 {
		name := blobName(uuid.New(), "abcd")
		record.files[name] = true
		missing = append(missing, replica.Wanted{Name: name, Size: 4})
	}
	options := &replica.FillOptions{
		Files: newSide(t).files, Signer: signer, Record: record, Stall: time.Second, Until: time.Now().Add(time.Minute),
		Asked: map[string]string{}, Room: service.NewRoomLedger(t.TempDir()), Fetched: func(string, int64) {},
		Peers: func(context.Context) ([]replica.Leader, error) { return []replica.Leader{{Address: peer.URL}}, nil },
	}

	filled, err := replica.Fill(t.Context(), options, missing)

	require.NoError(t, err)
	require.Len(t, filled.Fetched, len(missing))
	require.LessOrEqual(t, open.Load(), int64(2))
	options.Close()
	require.Eventually(t, func() bool { return open.Load() == 0 }, testapplication.AwaitDeadline, 10*time.Millisecond)
}

// A write that fails here is no replica's answer: the file is not lost and nobody is noted as
// asked for it (B166).
func TestAFileThisDiskDoesNotTakeIsNeitherAbsentNorAsked(t *testing.T) {
	t.Parallel()
	peer, leader := newLeading(t), newSide(t)
	project := uuid.Must(uuid.NewV7())
	wanted := replica.Wanted{Name: blobName(project, "held"), Size: 4}
	peer.write(t, wanted.Name, "held")
	blobs := filepath.Join(leader.directory, "blobs")
	require.NoError(t, os.MkdirAll(blobs, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(blobs, project.String()), nil, 0o600)) // no directory can be made here
	signer, err := replica.NewSigner(keys, "installation", nil)
	require.NoError(t, err)
	options := &replica.FillOptions{
		Files: leader.files, Signer: signer, Record: &named{files: map[string]bool{wanted.Name: true}}, Stall: time.Second,
		Until: time.Now().Add(time.Minute), Asked: map[string]string{}, Room: service.NewRoomLedger(t.TempDir()),
		Peers:   func(context.Context) ([]replica.Leader, error) { return []replica.Leader{peer.address()}, nil },
		Fetched: func(string, int64) {},
	}
	defer options.Close()

	filled, err := replica.Fill(t.Context(), options, []replica.Wanted{wanted})

	require.ErrorContains(t, err, wanted.Name)
	require.Equal(t, []replica.Wanted{wanted}, filled.Unwritten)
	require.Empty(t, filled.Absent)
	require.Empty(t, options.Asked)
}

// A directory that cannot be synced is a failed disk (B166): the owner is told once, and from then
// on a standby is not complete and no copied-until is written.
func TestAStandbyWhoseDiskDoesNotSyncMarksNothing(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	name := blobName(uuid.New(), "held")
	leader.write(t, name, "held")
	told := make(chan string, 8)
	standby.files.OnSyncFailure(func(name string, _ error) { told <- name })
	standby.files.FailSyncs(func(string) error { return errors.New("the disk failed") })

	follower, stop := follow(t, leader, standby)
	defer stop()

	select {
	case failed := <-told:
		require.Equal(t, name, failed)
	case <-time.After(testapplication.AwaitDeadline):
		t.Fatal("nobody was told")
	}
	require.True(t, standby.files.Failed())
	testwait.Never(t, follower.Complete, 500*time.Millisecond, 20*time.Millisecond)
	require.Error(t, standby.files.MarkCopiedUntil(time.Now()))
	require.Zero(t, standby.files.CopiedUntil())
	require.Empty(t, told, "told once")
}

// The same on a leader that fills what it misses: the file is not fetched in anyone's eyes.
func TestALeaderWhoseDiskDoesNotSyncPublishesNothing(t *testing.T) {
	t.Parallel()
	peer, leader := newLeading(t), newSide(t)
	wanted := replica.Wanted{Name: blobName(uuid.New(), "held"), Size: 4}
	peer.write(t, wanted.Name, "held")
	signer, err := replica.NewSigner(keys, "installation", nil)
	require.NoError(t, err)
	var told, fetched atomic.Int64
	leader.files.OnSyncFailure(func(string, error) { told.Add(1) })
	leader.files.FailSyncs(func(string) error { return errors.New("the disk failed") })
	options := &replica.FillOptions{
		Files: leader.files, Signer: signer, Record: &named{files: map[string]bool{wanted.Name: true}}, Stall: time.Second,
		Until: time.Now().Add(time.Minute), Asked: map[string]string{}, Room: service.NewRoomLedger(t.TempDir()),
		Peers:   func(context.Context) ([]replica.Leader, error) { return []replica.Leader{peer.address()}, nil },
		Fetched: func(string, int64) { fetched.Add(1) },
	}
	defer options.Close()

	filled, err := replica.Fill(t.Context(), options, []replica.Wanted{wanted})

	require.ErrorContains(t, err, "the disk failed")
	require.Equal(t, []replica.Wanted{wanted}, filled.Unwritten)
	require.Empty(t, filled.Fetched)
	require.Zero(t, fetched.Load())
	require.EqualValues(t, 1, told.Load())
	require.Error(t, leader.files.MarkCopiedUntil(time.Now()))
}

// Every file the disk did not take is named, with their number.
func TestEveryFileNotTakenIsNamed(t *testing.T) {
	t.Parallel()
	first, second := blobName(uuid.New(), "first"), blobName(uuid.New(), "second")
	signer, err := replica.NewSigner(keys, "installation", nil)
	require.NoError(t, err)
	options := &replica.FillOptions{
		Files: newSide(t).files, Signer: signer, Record: &named{files: map[string]bool{first: true, second: true}}, Stall: time.Second,
		Until: time.Now().Add(time.Minute), Asked: map[string]string{}, Room: service.NewRoomLedger(t.TempDir()), Floor: 1 << 62,
		Peers:   func(context.Context) ([]replica.Leader, error) { return nil, nil },
		Fetched: func(string, int64) {},
	}
	defer options.Close()

	_, err = replica.Fill(t.Context(), options, []replica.Wanted{{Name: first, Size: 5}, {Name: second, Size: 6}})

	require.ErrorContains(t, err, "2 files")
	require.ErrorContains(t, err, first)
	require.ErrorContains(t, err, second)
	require.ErrorIs(t, err, model.ErrNoRoom)
}

// The last failure names a file as well: it counts among the hundred.
func TestNoMoreThanAHundredFilesAreNamed(t *testing.T) {
	t.Parallel()
	signer, err := replica.NewSigner(keys, "installation", nil)
	require.NoError(t, err)
	project := uuid.New()
	wanted, recorded := make([]replica.Wanted, 101), map[string]bool{}
	for index := range wanted {
		wanted[index] = replica.Wanted{Name: blobName(project, strconv.Itoa(index)), Size: 5}
		recorded[wanted[index].Name] = true
	}
	options := &replica.FillOptions{
		Files: newSide(t).files, Signer: signer, Record: &named{files: recorded}, Stall: time.Second,
		Until: time.Now().Add(time.Minute), Asked: map[string]string{}, Room: service.NewRoomLedger(t.TempDir()), Floor: 1 << 62,
		Peers:   func(context.Context) ([]replica.Leader, error) { return nil, nil },
		Fetched: func(string, int64) {},
	}
	defer options.Close()

	_, err = replica.Fill(t.Context(), options, wanted)

	require.ErrorContains(t, err, "101 files")
	names := map[string]bool{}
	for _, name := range regexp.MustCompile(`blobs/[0-9a-f-]{36}/[0-9a-f]{64}`).FindAllString(err.Error(), -1) {
		names[name] = true
	}
	require.LessOrEqual(t, len(names), 100)
	require.Greater(t, len(names), 90)
}

// A walk that cannot finish has made nothing durable, whatever stopped it.
func TestAStartsWalkThatCannotFinishIsAnError(t *testing.T) {
	t.Parallel()
	for label, broken := range map[string]func(t *testing.T, data string){
		"a link where the repositories belong": func(t *testing.T, data string) {
			t.Helper()
			require.NoError(t, os.Symlink("git", filepath.Join(data, "origin-staging"))) // within the data directory
		},
		"a directory that cannot be listed": func(t *testing.T, data string) {
			t.Helper()
			if os.Geteuid() == 0 {
				t.Skip("root lists what it may not read")
			}
			closed := filepath.Join(data, "git", "closed.git")
			require.NoError(t, os.MkdirAll(closed, 0o750))
			require.NoError(t, os.Chmod(closed, 0o000))
			t.Cleanup(func() { require.NoError(t, os.Chmod(closed, 0o750)) }) //nolint:gosec // G302: a directory
		},
	} {
		t.Run(label, func(t *testing.T) {
			t.Parallel()
			side := newSide(t)
			broken(t, side.directory)

			require.Error(t, side.files.RemoveLeftovers("git", "origin-staging"))

			require.False(t, side.files.Failed(), "no sync failed")
		})
	}
}

// A start reads the cache a failed sync left, not the disk: before anything counts as here it
// makes the entries of the copies and of the repositories durable, and a failure is the same
// failed disk (B166).
func TestAStartSyncsTheDirectoriesOfTheCopies(t *testing.T) {
	t.Parallel()
	side := newSide(t)
	name := blobName(uuid.New(), "held")
	require.NoError(t, side.files.Put(name, func(output io.Writer) error {
		_, err := output.Write([]byte("held"))
		return err
	}))
	require.NoError(t, os.MkdirAll(filepath.Join(side.directory, "git", "a.git", "refs", "heads"), 0o750))
	var synced []string
	side.files.FailSyncs(func(directory string) error {
		synced = append(synced, directory)
		return nil
	})

	require.NoError(t, side.files.RemoveLeftovers("git", "origin-staging"))

	require.Subset(t, synced, []string{".", "blobs", path.Dir(name), "git", "git/a.git", "git/a.git/refs/heads"})
	require.False(t, side.files.Failed())

	var told []string
	side.files.OnSyncFailure(func(name string, _ error) { told = append(told, name) })
	side.files.FailSyncs(func(directory string) error {
		if directory == "git/a.git" {
			return errors.New("the disk failed")
		}
		return nil
	})
	require.ErrorContains(t, side.files.RemoveLeftovers("git"), "the disk failed")
	require.True(t, side.files.Failed())
	require.Equal(t, []string{"git/a.git"}, told)
}
