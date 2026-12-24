package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/auth/seal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/replica"
	"github.com/govengers/builder/internal/testapplication"
)

// namedFiles is a record that names these files.
type namedFiles []replica.Wanted

func (n namedFiles) Named(_ context.Context, names []string) (map[string]bool, error) {
	named := map[string]bool{}
	for _, name := range names {
		for _, file := range n {
			named[name] = named[name] || file.Name == name
		}
	}
	return named, nil
}

func (namedFiles) Projects(context.Context, []uuid.UUID) (map[uuid.UUID]bool, error) {
	return map[uuid.UUID]bool{}, nil
}

func (n namedFiles) wanted(context.Context) ([]replica.Wanted, error) { return n, nil }

// A new leader is complete once what the record names is here, or every living replica said no, or
// the time for asking is over, and never before its catch-up has ended (B166).
func TestANewLeaderComparesTheRecordWithItsDisk(t *testing.T) {
	t.Parallel()
	const content = "the file a unit needs"
	sum := sha256.Sum256([]byte(content))
	name := "blobs/" + uuid.NewString() + "/" + hex.EncodeToString(sum[:])
	for label, test := range map[string]struct {
		status        int
		fetched, lost float64
	}{
		"a replica has it":   {http.StatusOK, 1, 0},
		"nobody has it":      {http.StatusNotFound, 0, 1},
		"a replica hangs on": {http.StatusServiceUnavailable, 0, 1},
	} {
		t.Run(label, func(t *testing.T) {
			t.Parallel()
			copies, administration := standbyReplication(t)
			peer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
				if test.status == http.StatusNotFound {
					writer.Header().Set(replica.NotHereHeader, "1")
				}
				writer.WriteHeader(test.status)
				if test.status == http.StatusOK {
					_, _ = writer.Write([]byte(content))
				}
			}))
			t.Cleanup(peer.Close)
			_, err := administration.Exec(t.Context(), "INSERT INTO server_processes (process, address, release, schema_version, state, healthy, seen_at) VALUES ('0000000000000001', $1, 'test', 73, 'standby', true, now())", strings.TrimPrefix(peer.URL, "http://"))
			require.NoError(t, err)
			copies.record, copies.loseAfter, copies.askFor = namedFiles{{Name: name, Size: int64(len(content)), Run: uuid.New()}}, time.Second, 1500*time.Millisecond
			caughtUp := make(chan struct{})
			ended := func() bool {
				select {
				case <-caughtUp:
					return true
				default:
					return false
				}
			}
			copies.caughtUp.Store(&ended)
			compared := make(chan struct{})
			go func() {
				defer close(compared)
				copies.compare(t.Context())
			}()
			began := time.Now()
			require.Eventually(t, copies.filled.Load, 20*time.Second, 10*time.Millisecond)
			if test.lost > 0 {
				require.GreaterOrEqual(t, time.Since(began), 900*time.Millisecond, "not lost before its time, whatever the replicas say")
			}
			require.False(t, copies.holdsAll(), "the catch-up goes on: no prune on this leader's word")
			if test.lost > 0 { // named now, not only once the leader is complete
				copies.emitter.(*testapplication.Events).Await(t, "name", "replica.files_lost")
			}
			close(caughtUp)
			<-compared
			require.True(t, copies.holdsAll())
			fields := copies.emitter.(*testapplication.Events).Await(t, "name", "replica.takeover")["replica"].(map[string]any)
			require.EqualValues(t, test.fetched, fields["fetched_files"])
			require.EqualValues(t, test.lost, fields["lost_files"])
			require.EqualValues(t, 1, fields["missing_files"])
		})
	}
}

// The former leader, killed, has the only copy: it comes back on its own disk after the other
// replica said no, and is asked at once (B166).
func TestAFileIsNotLostWhileItsHolderMayComeBack(t *testing.T) {
	t.Parallel()
	const content = "the last file"
	sum := sha256.Sum256([]byte(content))
	name := "blobs/" + uuid.NewString() + "/" + hex.EncodeToString(sum[:])
	copies, administration := standbyReplication(t)
	var asked atomic.Int64
	without := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		asked.Add(1)
		writer.Header().Set(replica.NotHereHeader, "1")
		writer.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(without.Close)
	former := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) { _, _ = writer.Write([]byte(content)) }))
	t.Cleanup(former.Close)
	report := func(process, address string) {
		_, err := administration.Exec(t.Context(), "INSERT INTO server_processes (process, address, release, schema_version, state, healthy, seen_at) VALUES ($1, $2, 'test', 73, 'standby', true, now())", process, strings.TrimPrefix(address, "http://"))
		require.NoError(t, err)
	}
	report("0000000000000001", without.URL)
	copies.record, copies.loseAfter, copies.askFor = namedFiles{{Name: name, Size: int64(len(content)), Run: uuid.New()}}, time.Minute, 2*time.Minute
	ended := func() bool { return true }
	copies.caughtUp.Store(&ended)
	compared := make(chan struct{})
	go func() {
		defer close(compared)
		copies.compare(t.Context())
	}()
	require.Eventually(t, func() bool { return asked.Load() > 1 }, 20*time.Second, 10*time.Millisecond, "a no means: ask again")
	require.False(t, copies.holdsAll(), "a unit that asks meanwhile is told to come again")

	report("0000000000000002", former.URL)

	testapplication.Receive(t, compared, testapplication.AwaitDeadline, "the comparison")
	fields := copies.emitter.(*testapplication.Events).Await(t, "name", "replica.takeover")["replica"].(map[string]any)
	require.EqualValues(t, 1, fields["fetched_files"])
	require.EqualValues(t, 0, fields["lost_files"])
}

// lateRecord answers what it names only after a while.
type lateRecord struct {
	namedFiles
	from time.Time
}

func (l lateRecord) wanted(context.Context) ([]replica.Wanted, error) {
	if time.Now().Before(l.from) {
		return nil, errors.New("the database does not answer")
	}
	return l.namedFiles, nil
}

// The bounds count from the record's answer: a record that answers late loses no file unasked.
func TestARecordThatAnswersLateLosesNoFileUnasked(t *testing.T) {
	t.Parallel()
	const content = "the file a unit needs"
	sum := sha256.Sum256([]byte(content))
	name := "blobs/" + uuid.NewString() + "/" + hex.EncodeToString(sum[:])
	copies, administration := standbyReplication(t)
	peer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) { _, _ = writer.Write([]byte(content)) }))
	t.Cleanup(peer.Close)
	_, err := administration.Exec(t.Context(), "INSERT INTO server_processes (process, address, release, schema_version, state, healthy, seen_at) VALUES ('0000000000000001', $1, 'test', 73, 'standby', true, now())", strings.TrimPrefix(peer.URL, "http://"))
	require.NoError(t, err)
	copies.record = lateRecord{namedFiles{{Name: name, Size: int64(len(content)), Run: uuid.New()}}, time.Now().Add(1500 * time.Millisecond)}
	copies.loseAfter, copies.askFor = 500*time.Millisecond, time.Second
	ended := func() bool { return true }
	copies.caughtUp.Store(&ended)

	copies.compare(t.Context())

	fields := copies.emitter.(*testapplication.Events).Await(t, "name", "replica.takeover")["replica"].(map[string]any)
	require.EqualValues(t, 1, fields["fetched_files"])
	require.EqualValues(t, 0, fields["lost_files"])
}

// A standby answers under the epoch the record shows now, not the one its follower saw last.
func TestAStandbyAnswersUnderTheRecordsEpoch(t *testing.T) {
	t.Parallel()
	copies, administration := standbyReplication(t)
	_, err := administration.Exec(t.Context(), "UPDATE leadership SET epoch = 9")
	require.NoError(t, err)
	name := "blobs/" + uuid.NewString() + "/" + strings.Repeat("a", 64)
	path := filepath.Join(copies.directory, filepath.FromSlash(name))
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
	require.NoError(t, os.WriteFile(path, []byte("here"), 0o600))
	keys, err := seal.ParseKeys(testKeys)
	require.NoError(t, err)
	var installation uuid.UUID
	require.NoError(t, administration.QueryRow(t.Context(), "SELECT installation_id FROM leadership").Scan(&installation))
	signer, err := replica.NewSigner(keys, installation.String(), nil)
	require.NoError(t, err)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "http://example.com"+replica.FilesPath+name, nil)
	signer.Sign(request, nil, replica.Audience{Name: copies.leader.Process(), Epoch: 9})
	answer := httptest.NewRecorder()
	copies.ServeHTTP(answer, request)
	require.Equal(t, http.StatusOK, answer.Code)
}

// A comparison belongs to the epoch: a resume after a pause goes on with its bounds, and the
// takeover is said once, also where a pause came between the files and the catch-up (B166).
func TestAResumeGoesOnWithTheComparison(t *testing.T) {
	t.Parallel()
	copies, administration := standbyReplication(t)
	peer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) { writer.WriteHeader(http.StatusServiceUnavailable) }))
	t.Cleanup(peer.Close)
	_, err := administration.Exec(t.Context(), "INSERT INTO server_processes (process, address, release, schema_version, state, healthy, seen_at) VALUES ('0000000000000001', $1, 'test', 73, 'standby', true, now())", strings.TrimPrefix(peer.URL, "http://"))
	require.NoError(t, err)
	copies.record = namedFiles{{Name: "blobs/" + uuid.NewString() + "/" + strings.Repeat("a", 64), Size: 4, Run: uuid.New()}}
	copies.loseAfter, copies.askFor = 0, 600*time.Millisecond
	caughtUp := func() bool { return false }
	copies.caughtUp.Store(&caughtUp)
	for range 40 { // each period is shorter than the bound
		period, cancel := context.WithTimeout(t.Context(), 350*time.Millisecond)
		copies.compare(period)
		cancel()
		if copies.filled.Load() {
			break
		}
	}
	require.True(t, copies.filled.Load(), "the asking ends though every period was shorter than it")
	require.Empty(t, copies.emitter.(*testapplication.Events).Matching("name", "replica.takeover"))

	ended := func() bool { return true }
	copies.caughtUp.Store(&ended)
	copies.compare(t.Context())
	copies.compare(t.Context())

	require.Len(t, copies.emitter.(*testapplication.Events).Matching("name", "replica.takeover"), 1)
}

// Where no other replica lives at all, nothing is lost before the asking ends: all of them may be
// restarting (B166).
func TestNothingIsLostEarlyWithoutAnotherReplica(t *testing.T) {
	t.Parallel()
	copies, _ := standbyReplication(t)
	copies.record = namedFiles{{Name: "blobs/" + uuid.NewString() + "/" + strings.Repeat("a", 64), Size: 4, Run: uuid.New()}}
	copies.loseAfter, copies.askFor = 0, 1500*time.Millisecond
	ended := func() bool { return true }
	copies.caughtUp.Store(&ended)
	began := time.Now()

	copies.compare(t.Context())

	require.GreaterOrEqual(t, time.Since(began), copies.askFor)
	fields := copies.emitter.(*testapplication.Events).Await(t, "name", "replica.takeover")["replica"].(map[string]any)
	require.EqualValues(t, 1, fields["lost_files"])
}

// A fetch the period's end cut asked nobody: a leader that resumes after the time for asking asks
// once more before anything is lost (B166).
func TestAResumeAsksOnceMoreBeforeAFileIsLost(t *testing.T) {
	t.Parallel()
	for label, outage := range map[string]bool{"a pause": false, "an outage of the database": true} {
		t.Run(label, func(t *testing.T) {
			t.Parallel()
			resumeAfterAskingEnded(t, outage)
		})
	}
}

// resumeAfterAskingEnded cuts the first fetch with the period's end and resumes past askFor; after
// an outage the replica's report is old then, and comes only a moment later.
func resumeAfterAskingEnded(t *testing.T, outage bool) {
	t.Helper()
	const content = "the file a unit needs"
	sum := sha256.Sum256([]byte(content))
	name := "blobs/" + uuid.NewString() + "/" + hex.EncodeToString(sum[:])
	copies, administration := standbyReplication(t)
	var requests atomic.Int64
	arrived := make(chan struct{})
	peer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if requests.Add(1) == 1 {
			close(arrived)
			<-request.Context().Done() // the answer is under way as the period ends
			return
		}
		_, _ = writer.Write([]byte(content))
	}))
	t.Cleanup(peer.Close)
	_, err := administration.Exec(t.Context(), "INSERT INTO server_processes (process, address, release, schema_version, state, healthy, seen_at) VALUES ('0000000000000001', $1, 'test', 73, 'standby', true, now())", strings.TrimPrefix(peer.URL, "http://"))
	require.NoError(t, err)
	copies.record = namedFiles{{Name: name, Size: int64(len(content)), Run: uuid.New()}}
	copies.loseAfter, copies.askFor = 500*time.Millisecond, time.Second
	ended := func() bool { return true }
	copies.caughtUp.Store(&ended)

	period, pause := context.WithCancel(t.Context())
	paused := make(chan struct{})
	go func() {
		defer close(paused)
		copies.compare(period)
	}()
	<-arrived
	pause()
	<-paused
	time.Sleep(1500 * time.Millisecond) // the pause lasts past askFor
	seen := "UPDATE server_processes SET seen_at = now()"
	if outage {
		copies.reportsWithin = time.Second
		_, err = administration.Exec(t.Context(), seen+" - interval '1 minute'")
		require.NoError(t, err)
		reported := make(chan error, 1)
		time.AfterFunc(200*time.Millisecond, func() {
			_, err := administration.Exec(t.Context(), seen)
			reported <- err
		})
		defer func() { require.NoError(t, <-reported) }()
	} else {
		_, err = administration.Exec(t.Context(), seen)
		require.NoError(t, err)
	}

	copies.compare(t.Context())

	fields := copies.emitter.(*testapplication.Events).Await(t, "name", "replica.takeover")["replica"].(map[string]any)
	require.EqualValues(t, 0, fields["lost_files"], "a replica has the file")
}

// aRound is one round of asking over one file the record names, past the time a file is lost from,
// with a living standby for each handler; report adds another one.
func aRound(t *testing.T, handlers ...http.HandlerFunc) (*asking, []replica.Wanted, func(http.HandlerFunc) func(age time.Duration)) {
	t.Helper()
	copies, administration := standbyReplication(t)
	sum := sha256.Sum256([]byte("here"))
	files := namedFiles{{Name: "blobs/" + uuid.NewString() + "/" + hex.EncodeToString(sum[:]), Size: 4, Run: uuid.New()}}
	round := &asking{replication: copies, loseAt: time.Now().Add(-time.Second), until: time.Now().Add(time.Minute)}
	round.options = replica.FillOptions{
		Files: copies.files, Signer: copies.signer, Record: files, Stall: 5 * time.Second, Fetched: copies.feed.FilePut,
		Until: round.until, Asked: map[string]string{}, Room: copies.room,
		Peers: func(context.Context) ([]replica.Leader, error) { return round.peers, nil },
	}
	round.missingHere = func(files []replica.Wanted) ([]replica.Wanted, error) { return replica.Missing(copies.files, files) }
	t.Cleanup(round.options.Close)
	standbys := 0
	// report adds a standby; what it answers says how old the standby's report is.
	report := func(handler http.HandlerFunc) func(age time.Duration) {
		peer := httptest.NewServer(handler)
		t.Cleanup(peer.Close)
		standbys++
		name := fmt.Sprintf("%016d", standbys)
		_, err := administration.Exec(t.Context(), "INSERT INTO server_processes (process, address, release, schema_version, state, healthy, seen_at) VALUES ($1, $2, 'test', 73, 'standby', true, now())", name, strings.TrimPrefix(peer.URL, "http://"))
		require.NoError(t, err)
		return func(age time.Duration) {
			// from a replica's handler too, while nothing else uses the connection
			_, err := administration.Exec(context.WithoutCancel(t.Context()), "UPDATE server_processes SET seen_at = now() - make_interval(secs => $2) WHERE process = $1", name, age.Seconds())
			assert.NoError(t, err)
		}
	}
	for _, handler := range handlers {
		report(handler)
	}
	return round, files, report
}

func unable(writer http.ResponseWriter, _ *http.Request) {
	writer.WriteHeader(http.StatusServiceUnavailable)
}

// A round may take long: a file is lost only if every replica that lives then was asked for it.
func TestAReplicaThatReturnsDuringARoundIsAskedBeforeAFileIsLost(t *testing.T) {
	t.Parallel()
	asked, answer := make(chan struct{}), make(chan struct{})
	round, files, report := aRound(t, func(writer http.ResponseWriter, _ *http.Request) {
		close(asked)
		<-answer
		writer.Header().Set(replica.NotHereHeader, "1")
		writer.WriteHeader(http.StatusNotFound)
	})
	found := &takeover{}
	left := make(chan []replica.Wanted)
	go func() { left <- round.round(t.Context(), found, files) }()
	<-asked
	report(func(writer http.ResponseWriter, _ *http.Request) { _, _ = writer.Write([]byte("here")) })
	close(answer)

	require.Len(t, <-left, 1)
	require.Empty(t, found.lost)
}

// What is on this disk by now is found, also where no room would take a copy of it.
func TestAFileThatCameBackNeedsNoRoomAndIsNotLost(t *testing.T) {
	t.Parallel()
	round, files, _ := aRound(t, unable)
	round.options.Floor = 1 << 62
	found := &takeover{}
	left := round.round(t.Context(), found, files)
	require.Len(t, left, 1)
	path := filepath.Join(round.replication.directory, files[0].Name)
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
	require.NoError(t, os.WriteFile(path, []byte("here"), 0o600))
	round.until, round.options.Until = time.Now(), time.Now()

	require.Empty(t, round.round(t.Context(), found, left))
	require.Empty(t, found.lost)
	require.Len(t, found.fetched, 1)
}

// Want of room takes back what was noted as asked before: the file waits for room.
func TestWantOfRoomLosesNoFileThatWasAskedForBefore(t *testing.T) {
	t.Parallel()
	round, files, _ := aRound(t, unable)
	found := &takeover{}
	left := round.round(t.Context(), found, files)
	round.options.Floor = 1 << 62
	left = round.round(t.Context(), found, left)
	round.until, round.options.Until = time.Now(), time.Now()

	require.Len(t, round.round(t.Context(), found, left), 1)
	require.Empty(t, found.lost)
}

// A fetch cut by the period's end notes the replicas that were asked, not the ones behind them.
func TestAReplicaBehindACutFetchIsStillAsked(t *testing.T) {
	t.Parallel()
	period, pause := context.WithCancel(t.Context())
	defer pause()
	var paused atomic.Bool
	// whichever is asked first ends the period, so the other one has not been asked
	first := func(writer http.ResponseWriter, _ *http.Request) {
		if paused.CompareAndSwap(false, true) {
			pause()
			writer.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		_, _ = writer.Write([]byte("here"))
	}
	round, files, _ := aRound(t, first, first)
	found := &takeover{}
	left := round.round(period, found, files)
	require.Len(t, left, 1)
	round.until, round.options.Until = time.Now(), time.Now()

	round.round(t.Context(), found, left)

	require.Len(t, found.fetched, 1)
	require.Empty(t, found.lost)
}

func lacking(writer http.ResponseWriter, _ *http.Request) {
	writer.Header().Set(replica.NotHereHeader, "1")
	writer.WriteHeader(http.StatusNotFound)
}

// Before the time for asking has ended a file is lost only on a "no" of this very round from
// every replica that lives at the last look: an earlier attempt is no answer.
func TestAnEarlierAttemptIsNoAnswerBeforeAFileIsLost(t *testing.T) {
	t.Parallel()
	round, files, report := aRound(t)
	returns := report(unable)
	var again atomic.Bool
	report(func(writer http.ResponseWriter, request *http.Request) {
		if again.Load() {
			returns(0)
		}
		lacking(writer, request)
	})
	found := &takeover{}
	left := round.round(t.Context(), found, files)
	require.Len(t, left, 1)
	returns(time.Minute)
	again.Store(true)

	require.Len(t, round.round(t.Context(), found, left), 1)
	require.Empty(t, found.lost)
}

// A period that ends during the last look loses nothing: the next one asks again.
func TestAPeriodThatEndsAtTheLastLookLosesNothing(t *testing.T) {
	t.Parallel()
	round, files, _ := aRound(t, lacking)
	period, pause := context.WithCancel(t.Context())
	defer pause()
	read := round.missingHere
	round.missingHere = func(wanted []replica.Wanted) ([]replica.Wanted, error) {
		pause()
		return read(wanted)
	}
	found := &takeover{}

	require.Len(t, round.round(period, found, files), 1)
	require.Empty(t, found.lost)
}
