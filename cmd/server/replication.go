package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/blobs"
	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/replica"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/server"
	"github.com/govengers/builder/internal/service"
)

// replicaRoutes is the prefix of the routes between replicas, served with STANDBYS only, on the
// port of REPLICA_ADDRESS.
const replicaRoutes = controller.BasePath + "/replicas/"

// askCopies has the leadership ask the copies, beside the disk's guard, whether this server may
// lead, and tell them of each confirmation. copies is set before the first of either.
func askCopies(options *leadership.Options, copies **replication) {
	disk := options.MayLead
	// The disk is asked last: a look that hung is not answered with what the disk was before it.
	options.MayLead = func() bool {
		admitted := (*copies).mayLead() && (disk == nil || disk())
		// Asked last of all: a sync may have failed while the record was looked at.
		return admitted && !(*copies).files.Failed()
	}
	options.Confirmed = func(moment time.Time, period uint64) { (*copies).noteConfirmed(confirmation{moment, period}) }
}

// copiesPublisher is told of what a standby copies. *replica.Feed satisfies it.
type copiesPublisher interface {
	git.Publisher
	blobs.Publisher
}

// replication is this server's side of the copies (B166): a standby follows the leader, the leader
// tells its followers, and it decides which standby may take over.
type replication struct {
	emitter   wideevent.Emitter
	leader    *leadership.Leader
	feed      *replica.Feed
	follower  *replica.Follower
	routes    http.Handler
	directory string
	// epoch is the last one the follower saw a leader of: what a standby is asked under.
	epoch atomic.Int64
	// filled says that a comparison of the record with this disk has ended (compare).
	filled     atomic.Bool
	comparison comparison
	// loseAfter and askFor bound a comparison: before the first no file is lost, after the second
	// no replica that does not answer is waited for.
	loseAfter, askFor time.Duration
	// reportsWithin is how old a leading period is at least before it loses a file: peerLives.
	reportsWithin time.Duration
	// room and floor are the data volume's ledger and what copies leave free of it.
	room   *service.RoomLedger
	floor  int64
	record comparedRecord
	files  *replica.Tree
	// caughtUp is the catch-up's CaughtUp, once there is an application.
	caughtUp atomic.Pointer[func() bool]
	signer   *replica.Signer
	// Of the record, shared by all who ask at once: how it stands, for the epoch a standby answers
	// under, which each request has read after it came, so no older than one look of its own; and
	// who is asked for a log, the same for a second.
	seen       sharedLook[repository.LeaderView]
	logHolders sharedLook[[]replica.Leader]
	// repositories are what a catch-up fetches into from the other replicas.
	repositories *git.Repositories
	// The leadership's alone (mayLead): the rule of who may lead without complete copies.
	candidacy candidacy
	// confirmed carries the latest confirmation of this server's leadership to its writer.
	confirmed chan confirmation
	// release ends the writer of copied-until, which runs as long as the leadership may confirm. It
	// is called once the leadership is closed.
	release context.CancelFunc
	// closing is closed by end: the routes' streams end with the server.
	closing chan struct{}
	end     func()
}

// whileLeading starts the writer of copied-until, which lives as long as the leadership: one
// that stops goes on confirming. A write that hangs on the disk is not waited for.
func (r *replication) whileLeading(ctx context.Context) {
	running, release := context.WithCancel(context.WithoutCancel(ctx))
	r.release = release
	go r.markConfirmed(running)
}

// newReplication prepares the data directory's copies and the routes between replicas; nothing
// follows and nothing is served yet. It asks leader who leads. It copies into the repositories the
// application will use and reserves on their volume's one ledger.
func newReplication(ctx context.Context, front *front, values *configuration, leader *leadership.Leader, reached *clients) (*replication, error) {
	repositories, installation := reached.remote, reached.installation
	directory, err := filepath.Abs(values.execution.dataDirectory)
	if err != nil {
		return nil, fmt.Errorf("replication: %w", err)
	}
	signer, err := replica.NewSigner(values.origin.keys, installation.String(), nil)
	if err != nil {
		return nil, err
	}
	files, err := replica.NewTree(directory)
	if err != nil {
		return nil, err
	}
	created := &replication{
		emitter: front.emitter, leader: leader, signer: signer, repositories: repositories, files: files, directory: directory, askFor: askForMissing, loseAfter: loseAfter, reportsWithin: peerLives,
		room: reached.room, floor: int64(values.execution.blobDiskFloorGibibytes) << 30,
		record: copiesRecord{leader: leader, files: repository.NewCopiesRepository()}, closing: make(chan struct{}), confirmed: make(chan confirmation, 1),
	}
	created.seen.look = leader.View
	created.logHolders.keeps, created.logHolders.look = time.Second, func(ctx context.Context) ([]replica.Leader, error) { return created.peers(ctx, peerLives) }
	created.end = sync.OnceFunc(func() { close(created.closing) })
	files.OnSyncFailure(func(name string, err error) {
		created.end() // the streams to the other replicas, before the exit waits for its output
		front.syncFailed(name, err)
	})
	repositories.OnSyncFailure(files.Fail)
	// Before anything counts as here: what a stopped copy left goes, and what is there is made
	// durable.
	if err := files.RemoveLeftovers(repositories.Directories()...); err != nil {
		we := wideevent.Begin(front.emitter, "replica.leftovers")
		we.Failure(err)
		we.Emit()
		return nil, err // nothing counts as here that was not walked to its end
	}
	created.whileLeading(ctx)
	if created.feed, err = replica.NewFeed(&replica.FeedOptions{
		Repositories: repositories, Files: files, Now: created.now,
		Complete: func() bool { return created.holdsAll() && leader.Available() == nil },
		// No log is named ended before the record holds its length (S4).
		EndedLogs: func(context.Context, []string) (map[string]int64, error) { return nil, nil },
	}); err != nil {
		return nil, err
	}
	if created.follower, err = replica.NewFollower(&replica.FollowerOptions{
		Leader: created.leading, Signer: signer, Repositories: repositories, Files: files, Record: created.record, Emitter: front.emitter,
		// The floor uploads leave the leader, the standby's copies leave it too (B166).
		Room: created.room, Floor: created.floor,
	}); err != nil {
		return nil, err
	}
	routes, err := controller.NewReplicaController(&controller.ReplicaControllerOptions{
		Signer: signer, Feed: created.feed, Repositories: repositories, Files: files,
		Self:    created.self,
		Leading: func() bool { return leader.Available() == nil },
		Confirm: leader.Confirm, Period: leader.FenceContext,
	})
	if err != nil {
		return nil, err
	}
	if created.routes, err = server.NewReplicaRouter(front.emitter, version, routes.Register); err != nil {
		return nil, err
	}
	return created, replica.RegisterMetrics(front.metricsRegistry, server.Namespace, &replica.Gauges{
		Complete: created.standbyComplete, Lag: created.lag, Short: created.follower.Short,
	})
}

// application wires the application of this server, on a nil replication too: with standbys its
// changes are told to them, its catch-up asks the other replicas, and the feed learns how far it is.
func (r *replication) application(ctx context.Context, options *applicationOptions) (*application, error) {
	if r == nil {
		return newApplication(ctx, options)
	}
	r.join(options)
	running, err := newApplication(ctx, options)
	if err == nil {
		caughtUp := running.catchUp.CaughtUp
		r.caughtUp.Store(&caughtUp)
		running.catchUp.compare, running.catchUp.whole = r.compare, r.holdsAll
	}
	return running, err
}

// join gives the application what it has of this replica: the feed it tells of changes and the
// other replicas its catch-up and its mending of logs ask.
func (r *replication) join(options *applicationOptions) {
	options.Publisher, options.CatchUpSources, options.LogSource = r.feed, r.sources(), r.logs()
}

// logs are the other replicas as the source of a log's bytes that are short here (B163): those
// that live, a standby and a former leader alike.
func (r *replication) logs() *replica.LogSources {
	return &replica.LogSources{Signer: r.signer, Peers: r.logHolders.get}
}

// handOverWait is how long a leader that stops waits for one standby to say that it has everything.
const handOverWait = time.Second

// handOver, on a leader that stops, waits until one standby has everything it was told, at most
// handOverWait: nothing to wait for without a follower, and nothing to say on a server that does
// not lead.
func (r *replication) handOver(ctx context.Context) {
	if state, _ := r.leader.State(); state != leadership.StateLeading {
		return
	}
	bounded, cancel := context.WithTimeout(ctx, handOverWait)
	defer cancel()
	we := wideevent.Begin(r.emitter, "replica.handover")
	we.Bool("replica.acknowledged", r.feed.HandOver(bounded))
	we.Emit()
}

// confirmation is one of this server's leadership: the database's time and the leading period it
// was made in.
type confirmation struct {
	at     time.Time
	period uint64
}

// noteConfirmed is leadership.Options.Confirmed. It keeps the latest time only and waits for
// nothing: a disk that hangs delays no confirmation.
func (r *replication) noteConfirmed(latest confirmation) {
	for {
		select {
		case r.confirmed <- latest:
			return
		default:
		}
		select {
		case <-r.confirmed:
		default:
		}
	}
}

// markConfirmed writes, on a leader that is complete, that what the record said up to each
// confirmation is on its disk: it writes to its disk before it commits (B166). Only while the
// period the confirmation was made in stands: one that committed late says nothing about now.
func (r *replication) markConfirmed(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case latest := <-r.confirmed:
			// the period is asked last: it may end while the other is
			if !r.holdsAll() || !r.stands(latest.period) {
				continue
			}
			if err := r.files.MarkCopiedUntil(latest.at); err != nil {
				we := wideevent.Begin(r.emitter, "replica.copied_until")
				we.Failure(err)
				we.Emit()
			}
		}
	}
}

// stands says that the leading period still is, and this server leads in it.
func (r *replication) stands(period uint64) bool {
	return period != 0 && r.leader.Period() == period && r.leader.Available() == nil
}

// holdsAll says that this leader lacks nothing of what the record says: it was complete as it
// compared the record with its disk and its catch-up has ended for every project (B166). Neither
// a time nor the epoch says so at the start. Without an application yet there was no catch-up.
func (r *replication) holdsAll() bool {
	caughtUp := r.caughtUp.Load()
	return r.filled.Load() && !r.files.Failed() && caughtUp != nil && (*caughtUp)()
}

const (
	// peerStall ends a fetch from another replica that stands still.
	peerStall = 30 * time.Second
	// sourceLives is how old a replica's report may be for a catch-up to fetch from it.
	sourceLives = time.Minute
)

// sources bring a new leader's project from the other replicas (B166): every one that reported
// lately is asked, and one that does not answer keeps the runs waiting.
func (r *replication) sources() []func(ctx context.Context, project uuid.UUID) error {
	return []func(ctx context.Context, project uuid.UUID) error{func(ctx context.Context, project uuid.UUID) error {
		peers, err := r.peers(ctx, sourceLives)
		if err != nil {
			return err
		}
		var failures []error
		for _, from := range peers {
			failures = append(failures, r.signer.Fetch(ctx, from, r.repositories, project, peerStall))
		}
		return errors.Join(failures...)
	}}
}

// peers are the other replicas that reported within the time given, as a request to one of them
// names it.
func (r *replication) peers(ctx context.Context, within time.Duration) ([]replica.Leader, error) {
	found, err := r.leader.Peers(ctx, within)
	if err != nil {
		return nil, err
	}
	peers := make([]replica.Leader, len(found))
	for index, peer := range found {
		peers[index] = replica.Leader{Address: "http://" + peer.Address, Name: peer.Process, Epoch: r.leader.Epoch()}
	}
	return peers, nil
}

// follow copies whoever leads until the returned stop, which returns once no copy is under way.
func (r *replication) follow(ctx context.Context) (stop func()) {
	following, cancel := context.WithCancel(ctx)
	var running sync.WaitGroup
	running.Go(func() { r.follower.Run(following) })
	return func() {
		cancel()
		running.Wait()
	}
}

// leading is who the follower follows: another process that holds the leader's lock and says where
// it is reached.
func (r *replication) leading(ctx context.Context) (replica.Leader, bool) {
	seen, err := r.leader.View(ctx)
	// The lock decides who is asked: the row names a former leader until the next one raised.
	if err != nil || !seen.HeldByProcess || seen.Process == r.leader.Process() || seen.Address == "" {
		return replica.Leader{}, false
	}
	r.epoch.Store(seen.Epoch)
	return replica.Leader{Address: "http://" + seen.Address, Name: seen.Process, Epoch: seen.Epoch}, true
}

// mayLead is what the copies say to leadership.Options.MayLead, beside the disk. A server that
// has led resumes, its pause ended nothing; a standby needs complete copies, or what its candidacy
// says.
func (r *replication) mayLead() bool {
	if r.leader.Epoch() > 0 {
		return true
	}
	complete := r.follower.Complete()
	seen, failed := r.leader.View(context.Background()) // bounded by the leadership
	return r.candidacy.eligible(seen, failed, r.files.CopiedUntil(), time.Now()) || complete
}

func (r *replication) now(ctx context.Context) (time.Time, error) {
	seen, err := r.leader.View(ctx)
	return seen.Now, err
}

// self is who a request to this server names.
func (r *replication) self() replica.Audience {
	return replica.Audience{Name: r.leader.Process(), Epoch: max(r.leader.Epoch(), r.epoch.Load())}
}

func (r *replication) standbyComplete() bool {
	state, _ := r.leader.State()
	return state == leadership.StateStandby && r.follower.Complete()
}

func (r *replication) lag() float64 {
	if state, _ := r.leader.State(); state != leadership.StateStandby || r.follower.Complete() {
		return 0
	}
	until := r.files.CopiedUntil()
	if until.IsZero() {
		return math.Inf(1)
	}
	return time.Since(until).Seconds()
}

// ServeHTTP serves the routes between replicas; their streams end with Close.
func (r *replication) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	if r.files.Failed() { // nothing of this disk is passed on while the process ends
		writer.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	ctx, cancel := context.WithCancel(request.Context())
	defer cancel()
	// A standby answers under the epoch the record shows now: its follower's may be a leader old.
	if state, _ := r.leader.State(); state != leadership.StateLeading && r.signer.Signed(request) {
		if seen, err := r.seen.get(ctx); err == nil {
			r.epoch.Store(seen.Epoch)
		}
	}
	go func() {
		select {
		case <-r.closing:
			cancel()
		case <-ctx.Done():
		}
	}()
	r.routes.ServeHTTP(writer, request.WithContext(ctx))
}
