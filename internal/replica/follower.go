package replica

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
)

const (
	// DefaultPoll is how often a follower asks who leads.
	DefaultPoll = time.Second
	// DefaultStall ends a connection whose feed said nothing for this long.
	DefaultStall = 20 * time.Second
	// DefaultTransferStall ends a transfer that brought no byte for this long, and is how long a
	// change may wait before the copies are not complete.
	DefaultTransferStall = 30 * time.Second
	// DefaultRetry is the wait before a failed copy or a lost connection is tried again.
	DefaultRetry = 2 * time.Second
)

const (
	// copiesAtOnce bounds the fetches, and besides them the files, copied at once.
	copiesAtOnce = 2
	// failuresBeforeStuck is how often a copy fails before the copies are no longer complete.
	failuresBeforeStuck = 3
	// maximumPacks is how many packs a copy holds before it is renewed: every fetch adds one.
	maximumPacks = 32
	// DefaultRenewEvery is the least time between two renewals of one project for its packs or a
	// collection at the leader.
	DefaultRenewEvery = 10 * time.Minute
	// unlistedGrace keeps a file the leader's list lacks: after a takeover the new leader may be
	// the one that lacks it, and this side the only one that has it.
	unlistedGrace = 2 * time.Hour
	// maximumRepairWait is the longest wait between two fresh copies of a repository that fail.
	maximumRepairWait = 10 * time.Minute
	// copiedUntilName is the file in the data directory that says until when its copies were whole.
	copiedUntilName = "copied-until"
)

// Copies are a follower's repositories. *git.Repositories satisfies it.
type Copies interface {
	Listed
	Exists(project uuid.UUID) (bool, error)
	PackCount(project uuid.UUID) (int, error)
	Connected(ctx context.Context, project uuid.UUID) error
	Mirror(ctx context.Context, project uuid.UUID, url string, prune func() error) error
	Renew(ctx context.Context, project uuid.UUID, url string, wanted func() error) error
	Remove(project uuid.UUID) error
}

// Record says what the record still names (B166): nobody removes that, whatever the leader says.
// An error removes nothing.
type Record interface {
	// Named answers which of these copied files, logs and files between agents, the record names.
	Named(ctx context.Context, names []string) (map[string]bool, error)
	// Projects answers which of these projects there are.
	Projects(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]bool, error)
}

// Leader is who to follow: the base URL of its own address, the name of its process and its epoch.
type Leader struct {
	Address string
	Name    string
	Epoch   int64
}

// FollowerOptions configures the Follower. Leader, Signer, Repositories, Files and Emitter are
// required.
type FollowerOptions struct {
	// Leader answers who leads now, false for nobody else.
	Leader       func(ctx context.Context) (Leader, bool)
	Signer       *Signer
	Repositories Copies
	Files        *Tree
	Record       Record
	Emitter      wideevent.Emitter
	Poll         time.Duration
	Stall        time.Duration
	Retry        time.Duration
	RenewEvery   time.Duration
	// TransferStall is DefaultTransferStall when zero.
	TransferStall time.Duration
	// Room, when set, keeps Floor bytes of the volume free: under them the follower gives up
	// copies of files and logs (room.go).
	Room  Room
	Floor int64
}

// Follower keeps this server's data directory a copy of the leader's (B166).
type Follower struct {
	options FollowerOptions
	current atomic.Pointer[session]

	mutex sync.Mutex
	// collected are the projects the leader collected and this copy has not renewed since.
	collected map[uuid.UUID]bool
	// renewed is when each project's working copy was last renewed, or tried to be, for its packs
	// or a collection; the repair of a missing or broken one does not count.
	renewed map[uuid.UUID]time.Time
	// repairs are the projects whose repair failed: each failure doubles the wait for the next,
	// a copy that succeeds ends it.
	repairs map[uuid.UUID]repair
	// checked are the repositories whose objects were found whole, or that were copied whole, since
	// the connection began.
	checked map[uuid.UUID]bool

	// short says the volume is under its floor (room.go).
	short atomic.Bool
	room  sync.Mutex
	// lacked are the files the leader has that are not here for room, each with its size.
	lacked map[string]int64
	// reserving counts the reservations held for files under way.
	reserving int
}

type repair struct {
	wait  time.Duration
	after time.Time
}

// NewFollower checks the options.
func NewFollower(options *FollowerOptions) (*Follower, error) {
	if options == nil || options.Leader == nil || options.Signer == nil || options.Repositories == nil || options.Files == nil || options.Record == nil || options.Emitter == nil {
		return nil, errors.New("replica: FollowerOptions needs Leader, Signer, Repositories, Files, Record and Emitter")
	}
	follower := &Follower{options: *options, collected: map[uuid.UUID]bool{}, renewed: map[uuid.UUID]time.Time{}, repairs: map[uuid.UUID]repair{}, lacked: map[string]int64{}}
	for _, bound := range []struct {
		value    *time.Duration
		fallback time.Duration
	}{{&follower.options.Poll, DefaultPoll}, {&follower.options.Stall, DefaultStall}, {&follower.options.Retry, DefaultRetry}, {&follower.options.RenewEvery, DefaultRenewEvery}, {&follower.options.TransferStall, DefaultTransferStall}} {
		if *bound.value <= 0 {
			*bound.value = bound.fallback
		}
	}
	return follower, nil
}

// Complete says whether the copies are complete now: connected to a leader whose own are, the
// whole list settled, no copy failing again and again, and none waiting for long.
func (f *Follower) Complete() bool {
	current := f.current.Load()
	if current == nil || current.over() || !current.complete.Load() || f.Short() || f.options.Files.Failed() {
		return false
	}
	for _, jobs := range []*queue{current.repositories, current.files} {
		if since := jobs.waitingSince(); !since.IsZero() && time.Since(since) > f.options.TransferStall {
			return false
		}
	}
	return true
}

// CopiedUntil answers the database time until which the data directory's copies were whole, the
// zero time for one that never was.
func CopiedUntil(directory string) (time.Time, error) {
	content, err := os.ReadFile(filepath.Join(directory, copiedUntilName)) //nolint:gosec // G304: the server's own data directory
	if errors.Is(err, fs.ErrNotExist) {
		return time.Time{}, nil
	}
	if err != nil {
		return time.Time{}, fmt.Errorf("replica: read %s: %w", copiedUntilName, err)
	}
	// A switch of an installation writes the file by hand.
	until, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(string(content)))
	if err != nil {
		return time.Time{}, fmt.Errorf("replica: %s: %w", copiedUntilName, err)
	}
	return until, nil
}

// MarkCopiedUntil writes, durably, that what the record said up to the database's time until is on
// this disk: a standby's follower as its copies are whole, a complete leader as it confirms.
func (t *Tree) MarkCopiedUntil(until time.Time) error {
	t.marking.Lock()
	defer t.marking.Unlock()
	if t.Failed() {
		return errUnsynced
	}
	if err := t.put(copiedUntilName, []byte(until.UTC().Format(time.RFC3339Nano))); err != nil {
		return err
	}
	t.remember(until)
	return nil
}

// ForgetCopiedUntil withdraws, durably, that the copies were ever whole: before one of them is
// given up.
func (t *Tree) ForgetCopiedUntil() error {
	t.marking.Lock()
	defer t.marking.Unlock()
	t.remember(time.Time{})
	root, err := os.OpenRoot(t.directory)
	if err != nil {
		return fmt.Errorf("replica: open the data directory: %w", err)
	}
	defer func() { _ = root.Close() }() // a directory handle
	if err := root.Remove(copiedUntilName); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("replica: remove %s: %w", copiedUntilName, err)
	}
	if err := t.sync(root, "."); err != nil {
		return t.noteFailure(copiedUntilName, fmt.Errorf("%w: %w", errUnsynced, err))
	}
	return nil
}

// CopiedUntil is the time last written, without reading the disk.
func (t *Tree) CopiedUntil() time.Time {
	t.remembered.RLock()
	defer t.remembered.RUnlock()
	return t.copiedUntil
}

func (t *Tree) remember(until time.Time) {
	t.remembered.Lock()
	defer t.remembered.Unlock()
	t.copiedUntil = until
}

// mark writes copied-until unless the follower is short of room by now: what gives files up
// withdraws it under the same lock.
func (f *Follower) mark(until time.Time) (marked bool, err error) {
	f.room.Lock()
	defer f.room.Unlock()
	if f.short.Load() {
		return false, nil
	}
	return true, f.options.Files.MarkCopiedUntil(until)
}

// Run follows whoever leads until ctx ends, one connection at a time, and returns once every copy
// under way ended.
func (f *Follower) Run(ctx context.Context) {
	for ctx.Err() == nil {
		pause := f.options.Poll
		if leader, found := f.options.Leader(ctx); found {
			f.follow(ctx, leader)
			pause = f.options.Retry
		}
		select {
		case <-ctx.Done():
		case <-time.After(pause):
		}
	}
}

// follow is one connection: it ends with ctx, with the connection, and with another leader.
func (f *Follower) follow(ctx context.Context, leader Leader) {
	we := wideevent.Begin(f.options.Emitter, "replica.follow")
	we.String("replica.leader", leader.Address).Int64("replica.epoch", leader.Epoch)
	defer we.Emit()
	ctx, end := context.WithCancelCause(ctx)
	session, err := f.open(ctx, leader)
	if err != nil {
		end(nil)
		we.Failure(err)
		return
	}
	var running sync.WaitGroup
	defer func() {
		end(nil) // first: from here on the session is over, whatever its last copies still settle
		session.stopDeferred()
		running.Wait()
		f.current.Store(nil)
		session.relay.close()
		session.client.CloseIdleConnections()
		we.Int64("replica.lines", session.lines)
	}()
	f.mutex.Lock()
	f.checked = map[uuid.UUID]bool{} // what was lost meanwhile is found again
	f.mutex.Unlock()
	session.ended = ctx.Done()
	f.current.Store(session)
	running.Go(func() { f.watch(ctx, leader, end) })
	running.Go(func() { session.keepRoom(ctx, end) })
	running.Go(func() { session.acknowledge(ctx) })
	for _, jobs := range []*queue{session.repositories, session.files} {
		for range copiesAtOnce {
			running.Go(func() { jobs.work(ctx, session.done) })
		}
	}
	err = session.read(ctx, end)
	if cause := context.Cause(ctx); cause != nil {
		err = cause
	}
	if !errors.Is(err, context.Canceled) {
		we.Failure(err)
	}
}

var (
	errLeaderChanged    = errors.New("replica: another server leads")
	errLeaderIncomplete = errors.New("replica: the leader's copies are not complete")
	errNotThere         = errors.New("replica: the other server does not have the file")
	// errGone is the other server's own word that the file is not on its disk, which a refused
	// request does not say: what it has no longer, it names no longer, so nothing is owed of it.
	errGone       = fmt.Errorf("replica: the file is gone: %w", errNotThere)
	errNotVouched = errors.New("replica: the leader does not say that it leads with complete copies")
)

// watch ends the connection once it is lost who leads, or somebody else does.
func (f *Follower) watch(ctx context.Context, leader Leader, end context.CancelCauseFunc) {
	ticker := time.NewTicker(f.options.Poll)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if current, found := f.options.Leader(ctx); !found || current != leader {
				end(errLeaderChanged)
				return
			}
		}
	}
}

// session is one connection's state.
type session struct {
	follower            *Follower
	leader              *url.URL
	following           Leader
	client              *http.Client
	relay               *relay
	repositories, files *queue

	// The reader's own: what the list named, and what was here when it began.
	listed         bool
	lines          int64
	listedProjects map[uuid.UUID]bool
	localFiles     map[string]File
	listedFiles    map[string]bool

	// reached carries the value of a mark everything before which is done (handover.go).
	reached chan string
	// answered says that answers wait; asked are the marks of the files to come and answers those
	// to say back, both guarded by mutex.
	answered chan struct{}
	asked    map[string][]askedMark
	answers  []string

	// The workers read it.
	leaderComplete atomic.Bool
	// complete is this connection's own: another's is never set by it.
	complete atomic.Bool
	// ended is closed once the connection is over.
	ended <-chan struct{}

	mutex sync.Mutex
	// next is the sequence of the next change.
	next uint64
	// marks are the leader's times that wait for every change before them.
	marks []mark
	// settled: the list and everything it asked for is done.
	listSequence uint64
	settled      bool
	// stuck are the copies that keep failing.
	stuck map[string]bool
	// deferred are the renewals that wait for their time.
	deferred map[uuid.UUID]*time.Timer
}

type mark struct {
	sequence uint64
	time     time.Time
	value    string // to say back once reached
}

func (f *Follower) open(ctx context.Context, leader Leader) (*session, error) {
	address, err := url.Parse(leader.Address)
	if err != nil || address.Host == "" {
		return nil, fmt.Errorf("replica: the leader's address %q is no URL", leader.Address)
	}
	// A path joined to none would be sent without its leading slash.
	address = address.JoinPath("/")
	transport := f.options.Signer.transport(Audience{Name: leader.Name, Epoch: leader.Epoch}, f.options.TransferStall)
	started, err := startRelay(ctx, address, transport)
	if err != nil {
		return nil, err
	}
	local, err := f.options.Files.List()
	if err != nil {
		started.close()
		return nil, err
	}
	created := &session{
		follower: f, following: leader, leader: address, relay: started, next: 1,
		client:       &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		repositories: newQueue(f.options.Retry), files: newQueue(f.options.Retry), reached: make(chan string, 1), answered: make(chan struct{}, 1), asked: map[string][]askedMark{},
		listedProjects: map[uuid.UUID]bool{}, listedFiles: map[string]bool{}, localFiles: map[string]File{}, stuck: map[string]bool{}, deferred: map[uuid.UUID]*time.Timer{},
	}
	for _, file := range local {
		created.localFiles[file.Path] = file
	}
	return created, nil
}

// over says whether the connection is.
func (s *session) over() bool {
	select {
	case <-s.ended:
		return true
	default:
		return false
	}
}

// read reads the feed until it ends; one that stalls is cut.
func (s *session) read(ctx context.Context, end context.CancelCauseFunc) error {
	stall := time.AfterFunc(s.follower.options.Stall, func() { end(errors.New("replica: the leader's feed stalled")) })
	defer stall.Stop()
	response, err := s.get(ctx, ChangesPath)
	if err != nil {
		return err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("replica: the feed: status %d", response.StatusCode)
	}
	lines := json.NewDecoder(response.Body)
	for {
		var line Line
		if err := lines.Decode(&line); err != nil {
			return fmt.Errorf("replica: the feed: %w", err)
		}
		s.lines++
		stall.Reset(s.follower.options.Stall)
		if err := s.take(line); err != nil {
			return err
		}
	}
}

func (s *session) get(ctx context.Context, path string, query ...string) (*http.Response, error) {
	address := s.leader.JoinPath(path)
	address.RawQuery = strings.Join(query, "&")
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, address.String(), http.NoBody)
	if err != nil {
		return nil, fmt.Errorf("replica: %w", err)
	}
	request.Body = nil // a GET signs no body
	response, err := s.client.Do(request)
	if err != nil {
		return nil, fmt.Errorf("replica: ask the leader: %w", err)
	}
	return response, nil
}

// take takes one line of the feed.
func (s *session) take(line Line) error {
	switch line.Kind {
	case KindHead:
		s.leaderComplete.Store(line.Complete)
	case KindProject:
		s.takeProject(line)
	case KindFile:
		s.takeFile(line)
	case KindRemoved:
		// The word of a leader that is not complete removes nothing: its list, once it is,
		// does.
		s.follower.forget(line.Path)
		if s.leaderComplete.Load() {
			s.removeFile(line.Path)
		}
	case KindListed, KindAlive:
		// Another word on the leader's copies: start over, so the list is settled under it.
		if line.Complete != s.leaderComplete.Load() {
			return errors.New("replica: the leader's copies changed between complete and not")
		}
		if line.Kind == KindListed {
			if err := s.takeListed(); err != nil {
				return err
			}
		}
		s.mark(line.Time, line.Kind == KindListed, line.Mark)
		return s.settle()
	default:
		// A newer release's line: nothing this one copies.
	}
	return nil
}

// takeProject copies a project's repository: every one of the list once, then each one told.
func (s *session) takeProject(line Line) {
	if !s.listed {
		s.listedProjects[line.Project] = true
	}
	if line.Collected {
		s.follower.noteCollected(line.Project)
	}
	s.copyProject(line.Project)
}

func (s *session) copyProject(project uuid.UUID) {
	s.add(s.repositories, project.String(), false, func(ctx context.Context, _ int) error {
		err := s.follower.copyRepository(ctx, s.copyOf(ctx, project), s.leaderComplete.Load())
		if err == nil {
			s.deferRenewal(ctx, project)
		}
		return err
	})
}

// deferRenewal comes back to a project that is due a renewal the last one is too short ago for:
// nothing else may ever be told of it.
func (s *session) deferRenewal(ctx context.Context, project uuid.UUID) {
	wait, waits := s.follower.renewalWaits(project)
	if !waits {
		return
	}
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if s.deferred[project] != nil || ctx.Err() != nil {
		return
	}
	s.deferred[project] = time.AfterFunc(wait, func() {
		s.mutex.Lock()
		delete(s.deferred, project)
		s.mutex.Unlock()
		if ctx.Err() == nil {
			s.copyProject(project)
		}
	})
}

func (s *session) stopDeferred() {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	for _, timer := range s.deferred {
		timer.Stop()
	}
}

// stillLeads is asked right before something is removed: the leader whose word it is must still be
// the one that leads.
func (s *session) stillLeads(ctx context.Context) error {
	current, found := s.follower.options.Leader(ctx)
	if !found || current != s.following {
		return errLeaderChanged
	}
	return ctx.Err()
}

// confirm is asked right before something is destroyed because the leader does not have it: the
// leader still leads and says now, not when the feed began, that its copies are complete.
func (s *session) confirm(ctx context.Context) error {
	if err := s.stillLeads(ctx); err != nil {
		return err
	}
	response, err := s.get(ctx, StatePath)
	if err != nil {
		return err
	}
	defer func() { _ = response.Body.Close() }()
	var state State
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("replica: the leader's state: status %d", response.StatusCode)
	}
	if err := json.NewDecoder(response.Body).Decode(&state); err != nil {
		return fmt.Errorf("replica: the leader's state: %w", err)
	}
	if !state.Complete {
		return errLeaderIncomplete
	}
	return s.stillLeads(ctx)
}

// copying is one repository to copy: from where, and whether the source is still the one to take
// a fresh copy of.
type copying struct {
	project uuid.UUID
	address string
	wanted  func() error
}

// copyOf is a project's repository at the session's leader.
func (s *session) copyOf(ctx context.Context, project uuid.UUID) copying {
	return copying{project: project, address: s.relay.repository(project), wanted: func() error { return s.confirm(ctx) }}
}

// copyRepository brings one repository up to the leader's: by a fetch, or by a fresh copy where it
// is missing, the fetch fails, or it is due one. A fresh copy drops what only this side holds, so
// none is made on the word of a leader that is not complete.
func (f *Follower) copyRepository(ctx context.Context, from copying, complete bool) error {
	copies := f.options.Repositories
	found, err := copies.Exists(from.project)
	if err != nil {
		return err
	}
	if found {
		if err := f.check(ctx, from.project); err != nil {
			if !complete || ctx.Err() != nil {
				return err
			}
			return f.repair(ctx, from, err)
		}
	}
	if !complete {
		return copies.Mirror(ctx, from.project, from.address, nil)
	}
	if !found {
		return f.repair(ctx, from, nil)
	}
	if f.renewalDue(from.project) {
		return f.tidy(ctx, from)
	}
	if err := copies.Mirror(ctx, from.project, from.address, from.wanted); err != nil {
		if ctx.Err() != nil {
			return err
		}
		// Whatever failed: a fresh copy mends a broken repository, and a connection that is gone
		// fails it too, which costs nothing.
		return f.repair(ctx, from, err)
	}
	f.mended(from.project)
	// The fetch may have added the pack that is one too many.
	if f.renewalDue(from.project) {
		return f.tidy(ctx, from)
	}
	return nil
}

// check finds once per connection whether a repository lost objects: an unchanged ref is never
// fetched again.
func (f *Follower) check(ctx context.Context, project uuid.UUID) error {
	f.mutex.Lock()
	checked := f.checked[project]
	f.mutex.Unlock()
	if checked {
		return nil
	}
	if err := f.options.Repositories.Connected(ctx, project); err != nil {
		return err
	}
	f.noteChecked(project)
	return nil
}

func (f *Follower) noteChecked(project uuid.UUID) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.checked[project] = true
}

// renewalWaits says how long a project that is due a renewal still waits for it.
func (f *Follower) renewalWaits(project uuid.UUID) (time.Duration, bool) {
	packs, err := f.options.Repositories.PackCount(project)
	f.mutex.Lock()
	defer f.mutex.Unlock()
	wait := f.options.RenewEvery - time.Since(f.renewed[project])
	return max(wait, 0), err == nil && (packs > maximumPacks || f.collected[project]) && wait > 0
}

var errRepairWaits = errors.New("replica: the last fresh copy failed; the next one waits")

// repair takes a fresh copy of a repository that is missing, or whose fetch failed with cause,
// unless the last one failed too short a while ago.
func (f *Follower) repair(ctx context.Context, from copying, cause error) error {
	f.mutex.Lock()
	last := f.repairs[from.project]
	f.mutex.Unlock()
	if time.Now().Before(last.after) {
		return errors.Join(cause, errRepairWaits)
	}
	err := f.renew(ctx, from)
	if err == nil {
		f.mended(from.project)
		return nil
	}
	if ctx.Err() == nil {
		wait := min(max(2*last.wait, f.options.Retry), maximumRepairWait)
		f.mutex.Lock()
		f.repairs[from.project] = repair{wait: wait, after: time.Now().Add(wait)}
		f.mutex.Unlock()
	}
	return errors.Join(cause, err)
}

// mended ends the waits of a project whose copy succeeded.
func (f *Follower) mended(project uuid.UUID) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	delete(f.repairs, project)
}

func (f *Follower) noteCollected(project uuid.UUID) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.collected[project] = true
}

// renewalDue says whether a copy that works is renewed all the same, at most once in RenewEvery.
func (f *Follower) renewalDue(project uuid.UUID) bool {
	packs, err := f.options.Repositories.PackCount(project)
	f.mutex.Lock()
	defer f.mutex.Unlock()
	return err == nil && (packs > maximumPacks || f.collected[project]) && time.Since(f.renewed[project]) >= f.options.RenewEvery
}

// tidy renews a copy that works. The attempt counts, so one that fails is not repeated at once.
func (f *Follower) tidy(ctx context.Context, from copying) error {
	f.mutex.Lock()
	f.renewed[from.project] = time.Now()
	f.mutex.Unlock()
	return f.renew(ctx, from)
}

func (f *Follower) renew(ctx context.Context, from copying) error {
	f.mutex.Lock()
	collected := f.collected[from.project]
	delete(f.collected, from.project) // one told from here on may not be in this copy
	f.mutex.Unlock()
	err := f.options.Repositories.Renew(ctx, from.project, from.address, from.wanted)
	if err == nil {
		f.noteChecked(from.project) // copied whole
	} else {
		f.mutex.Lock()
		defer f.mutex.Unlock()
		f.collected[from.project] = f.collected[from.project] || collected
	}
	return err
}

func (s *session) takeFile(line Line) {
	if !s.listed {
		s.listedFiles[line.Path] = true
	}
	if line.Unended {
		return // the leader has it, but not to copy
	}
	name, size := line.Path, line.Size
	// A log the list names that this connection found here at that size is that log (B166): no job
	// is made of it, so a reconnect costs what it lacks. Short of room every name gets one, and so
	// does one with a mark, which only a job answers.
	if here, found := s.localFiles[name]; line.Mark == "" && !s.listed && found && isLog(name) && here.Size == size && !s.follower.Short() {
		return
	}
	if line.Mark != "" {
		s.ask(line)
	}
	// What the list names waits behind every change told meanwhile, not what a mark waits for.
	s.add(s.files, name, !s.listed && line.Mark == "", func(ctx context.Context, _ int) error {
		here, err := s.fetch(ctx, name, size)
		switch {
		case here:
			s.have(name, size)
		case err == nil || errors.Is(err, errNothing): // none comes: no room, or gone
			s.unask(name, size)
		}
		return err
	})
}

// removeFile removes a file on the word of the leader, asked again right before; of one that is
// not here nobody is asked. A removal waits with the list's backlog, behind the copies told: the
// leader prunes many at once, and a log that just ended does not wait for them.
func (s *session) removeFile(name string) {
	s.unask(name, math.MaxInt64) // its fetch, if one waits, gives way to this: no mark stays for it
	s.add(s.files, name, true, func(ctx context.Context, _ int) error {
		if _, here, err := s.follower.options.Files.Size(name); err != nil || !here {
			return cmp.Or(err, errNothing)
		}
		if err := s.confirm(ctx); err != nil {
			return err
		}
		named, err := s.follower.options.Record.Named(ctx, []string{name})
		if err != nil || named[name] {
			return err // what the record names nobody removes (B166)
		}
		return s.follower.options.Files.Remove(name)
	})
}

// takeListed removes what the list did not name, on the word of a complete leader only; a file
// only once it is older than unlistedGrace, or when the leader tells its removal.
func (s *session) takeListed() error {
	s.listed = true
	if !s.leaderComplete.Load() {
		return nil
	}
	projects, err := s.follower.options.Repositories.Projects()
	if err != nil {
		return err
	}
	for _, project := range projects {
		if !s.listedProjects[project] {
			s.add(s.repositories, project.String(), false, func(ctx context.Context, _ int) error {
				if err := s.confirm(ctx); err != nil {
					return err
				}
				there, err := s.follower.options.Record.Projects(ctx, []uuid.UUID{project})
				if err != nil || there[project] {
					return err
				}
				return s.follower.options.Repositories.Remove(project)
			})
		}
	}
	s.follower.forgetUnnamed(s.listedFiles)
	for name, file := range s.localFiles {
		if !s.listedFiles[name] && time.Since(file.Modified) >= unlistedGrace {
			s.removeFile(name)
		}
	}
	return nil
}

// keeps says whether the file here stands against the leader's of size bytes: a file between
// agents with the content its name says, a log as keepsLog has it. lost is the length of a longer
// log here that does not stand: the leader's takes its place.
func (s *session) keeps(ctx context.Context, name string, size int64) (kept bool, lost int64, err error) {
	here, found, err := s.follower.options.Files.Size(name)
	if err != nil || !found || here < size {
		return false, 0, err
	}
	if isLog(name) {
		// The same name and length is the same log, and nothing is asked (B166): a follower that
		// reconnects has every ended log already.
		if here == size {
			return true, 0, nil
		}
		kept, err = s.keepsLog(ctx, name, here, size)
		if !kept && err == nil {
			lost = here
		}
		return kept, lost, err
	}
	if here != size {
		return false, 0, nil
	}
	sum, err := s.follower.options.Files.Hash(name)
	return sum == path.Base(name), 0, err
}

// keepsLog says whether the log here, of here bytes and longer than the leader's, begins with the
// leader's size bytes. It may not: the server's own are written anew by a new leader, their parts
// perhaps in another order. A longer one that is kept is named.
func (s *session) keepsLog(ctx context.Context, name string, here, size int64) (bool, error) {
	sum, err := s.follower.options.Files.HashFirst(name, size)
	if err != nil {
		return false, err
	}
	leaders, err := s.leadersHash(ctx, name, len(sum), HashQuery)
	if err != nil {
		return false, err
	}
	same := leaders == sum
	if same {
		s.longerLog("replica.kept_longer_log", name, here, size)
	}
	return same, nil
}

// longerLog names what became of a log that was longer here than the leader's.
func (s *session) longerLog(event, name string, here, size int64) {
	we := wideevent.Begin(s.follower.options.Emitter, event)
	we.String("replica.file", name).Int64("replica.bytes_here", here).Int64("replica.bytes_leader", size)
	we.Emit()
}

// leadersHash asks the leader for the sha256 of its file, of length characters; query says
// whether with its word (VouchedHashQuery), which errNotVouched says it did not give.
func (s *session) leadersHash(ctx context.Context, name string, length int, query string) (string, error) {
	response, err := s.get(ctx, FilesPath+name, query)
	if err != nil {
		return "", err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode == http.StatusNotFound {
		absent := errNotThere
		if response.Header.Get(NotHereHeader) != "" {
			absent = errGone
		}
		return "", fmt.Errorf("replica: the hash of %s: %w", name, absent)
	}
	if response.StatusCode == http.StatusConflict {
		return "", fmt.Errorf("replica: the hash of %s: %w", name, errNotVouched)
	}
	if response.StatusCode != http.StatusOK {
		return "", fmt.Errorf("replica: the hash of %s: status %d", name, response.StatusCode)
	}
	leaders, err := io.ReadAll(io.LimitReader(response.Body, int64(length)+1))
	if err != nil {
		return "", fmt.Errorf("replica: the hash of %s: %w", name, err)
	}
	return string(leaders), nil
}

// fetch copies one file: it takes its place only with the size the leader named, the hash it ended
// with and, for a file between agents, the hash its path names. A log longer here than the leader's
// that begins with it is kept, and named: it may be the only whole one. One the leader does not give is a failure, a
// 404 too, which is also the answer to a refused signature: the file's removal, once told, takes
// this copy's place.
// here says that this disk has the file, size bytes of it at least.
func (s *session) fetch(ctx context.Context, name string, size int64) (here bool, err error) {
	// The one place where a named file stops being owed without arriving: the leader says that it
	// is not there (pruned or removed since it named it). Its removal, told or listed, follows.
	here, err = s.copyNamed(ctx, name, size)
	if errors.Is(err, errGone) {
		return false, errNothing
	}
	return here, err
}

func (s *session) copyNamed(ctx context.Context, name string, size int64) (here bool, err error) {
	if !copied.MatchString(name) {
		return false, fmt.Errorf("replica: the leader named %q, which is no copied file", name)
	}
	kept, lost, err := s.keeps(ctx, name, size)
	if err != nil {
		return false, err
	}
	if kept {
		return true, errNothing
	}
	release, fits, err := s.follower.reserve(name, size)
	if err != nil {
		return false, err
	}
	if !fits {
		return false, errNothing // without room it is lacked: a connection of a time with room lists it again
	}
	defer release()
	response, err := s.get(ctx, FilesPath+name)
	if err != nil {
		return false, err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode == http.StatusNotFound && response.Header.Get(NotHereHeader) != "" {
		return false, fmt.Errorf("replica: the file %s: %w", name, errGone)
	}
	if response.StatusCode != http.StatusOK {
		return false, fmt.Errorf("replica: the file %s: status %d", name, response.StatusCode)
	}
	// A log may have grown since it was named: all of it is taken then, under its own hash.
	if said, err := strconv.ParseInt(response.Header.Get(SizeHeader), 10, 64); err == nil && isLog(name) {
		size = max(size, said)
	}
	err = s.follower.options.Files.Put(name, func(output io.Writer) error {
		hash := sha256.New()
		read, err := io.Copy(io.MultiWriter(output, hash), io.LimitReader(response.Body, size+1))
		if err != nil {
			return err
		}
		// The trailer is there once the body was read to its end.
		sum := hex.EncodeToString(hash.Sum(nil))
		if read != size || response.Trailer.Get(HashTrailer) != sum || !isLog(name) && sum != path.Base(name) {
			return fmt.Errorf("replica: the file %s arrived cut or changed: %d of %d bytes", name, read, size)
		}
		return nil
	})
	if err == nil && lost > 0 {
		s.longerLog("replica.replaced_longer_log", name, lost, size) // only now are its bytes gone
	}
	return err == nil, err
}

func (s *session) add(jobs *queue, key string, listed bool, run func(context.Context, int) error) {
	s.mutex.Lock()
	sequence := s.next
	s.next++
	s.mutex.Unlock()
	jobs.add(&job{key: key, sequence: sequence, since: time.Now(), listed: listed, run: run})
}

func (s *session) mark(moment time.Time, listed bool, value string) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if listed {
		s.listSequence = s.next
	}
	s.marks = append(s.marks, mark{sequence: s.next, time: moment, value: value})
}

// done reports one copy and settles the marks it held back.
func (s *session) done(key string, failures int, err error) {
	// A job that copied nothing has no event, unless settling fails: a list names every file there is.
	nothing := errors.Is(err, errNothing)
	if nothing {
		err = nil
	}
	we := wideevent.Begin(s.follower.options.Emitter, "replica.copy")
	we.String("replica.key", strings.ReplaceAll(key, "\n", " "))
	s.mutex.Lock()
	if err != nil {
		we.Int("replica.failures", failures).Failure(err)
		if failures >= failuresBeforeStuck {
			s.stuck[key] = true
		}
	} else {
		delete(s.stuck, key)
	}
	s.mutex.Unlock()
	settled := s.settle()
	if settled != nil {
		we.Failure(settled)
	}
	if !nothing || settled != nil {
		we.Emit()
	}
}

// settle moves copied-until to the latest mark every change before which is done, and says
// whether the copies are complete.
func (s *session) settle() error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	oldest := min(s.repositories.oldest(), s.files.oldest())
	var reached time.Time
	var value string
	for len(s.marks) > 0 && s.marks[0].sequence <= oldest {
		reached = s.marks[0].time
		value = cmp.Or(s.marks[0].value, value)
		s.marks = s.marks[1:]
	}
	s.settled = s.settled || s.listSequence > 0 && s.listSequence <= oldest
	whole := s.settled && s.leaderComplete.Load() && len(s.stuck) == 0 && !s.follower.Short()
	s.complete.Store(whole)
	if !whole || reached.IsZero() || s.over() {
		return nil
	}
	if marked, err := s.follower.mark(reached); !marked || err != nil {
		return err
	}
	if value != "" {
		select {
		case s.reached <- value:
		default: // one is being said already
		}
	}
	return nil
}
