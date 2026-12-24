package main

import (
	"context"
	"slices"
	"strings"
	"time"

	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/replica"
)

const (
	// loseAfter is how long after a new leader read the record a file is not lost whatever the
	// replicas say: a killed leader comes back on its own disk, with what only that disk has.
	loseAfter = 2 * time.Minute
	// askForMissing is how long a replica that does not answer is waited for: what every living
	// replica was asked for and is still missing then is lost to the leader (B166).
	askForMissing = 10 * time.Minute
	// peersLook is how often a waiting leader looks for a replica that reports anew.
	peersLook = time.Second
	// peerLives is how old a replica's report may be for it to be asked for a file.
	peerLives = 30 * time.Second
	// lostNamed bounds the files one event names.
	lostNamed = 100
)

// comparison is a new leader's look at its disk against the record (B166). It belongs to the
// epoch, which one process raises once: a resume after a pause goes on with it and its bounds. One
// goroutine at a time, a leading period's, has it.
type comparison struct {
	began    time.Time // when the record was read; zero before
	left     []replica.Wanted
	asked    map[string]string // replica.FillOptions.Asked
	found    takeover
	reported bool
}

// takeover is what the comparison found.
type takeover struct{ missing, fetched, lost []replica.Wanted }

// compare is a new leader's second piece of work beside the catch-up: everything the record names
// against its disk, what is missing asked of the other replicas, until nothing is left to ask for.
// What is lost is named as soon as it is; once the catch-up has ended too the leader is complete,
// and one event says, once, what it took.
func (r *replication) compare(ctx context.Context) {
	done := &r.comparison
	if done.reported {
		return
	}
	if !r.filled.Load() {
		if !r.fill(ctx, done) {
			return
		}
		r.filled.Store(true)
	}
	for !r.holdsAll() {
		if !waited(ctx, 50*time.Millisecond) {
			return
		}
	}
	r.reportTakeover(done.found, time.Since(done.began))
	done.reported = true
}

// fill reads what the record names, for as long as that takes, and asks for what is missing until
// each file is here or lost. The two bounds count from the record's first answer. It answers false
// where the leading period ended first.
func (r *replication) fill(ctx context.Context, done *comparison) bool {
	if done.began.IsZero() {
		missing, ok := r.missing(ctx)
		if !ok {
			return false
		}
		done.began, done.left = time.Now(), missing
		done.found.missing = missing
	}
	done.asked = map[string]string{} // each leading period asks once more before anything is lost
	// Not before the replicas had their time to report to this period: after an outage of the
	// database every report is old, which says nothing of who lives.
	earliest := time.Now().Add(r.reportsWithin)
	asking := &asking{replication: r, loseAt: later(done.began.Add(r.loseAfter), earliest), until: later(done.began.Add(r.askFor), earliest)}
	asking.missingHere = func(files []replica.Wanted) ([]replica.Wanted, error) { return replica.Missing(r.files, files) }
	asking.options = replica.FillOptions{
		Files: r.files, Signer: r.signer, Record: r.record, Stall: peerStall, Fetched: r.feed.FilePut,
		Until: asking.until, Asked: done.asked, Room: r.room, Floor: r.floor,
		Peers: func(context.Context) ([]replica.Leader, error) { return asking.peers, nil },
	}
	defer asking.options.Close()
	for pause := time.Second; len(done.left) > 0; pause = min(2*pause, 30*time.Second) {
		done.left = asking.round(ctx, &done.found, done.left)
		if len(done.left) == 0 {
			break
		}
		anew, goesOn := asking.wait(ctx, pause)
		if !goesOn {
			return false
		}
		if anew {
			pause = peersLook / 2 // doubled: the next pause is the first again
		}
	}
	return ctx.Err() == nil
}

func later(one, other time.Time) time.Time {
	if one.Before(other) {
		return other
	}
	return one
}

// missing are the files the record names that are not here.
func (r *replication) missing(ctx context.Context) ([]replica.Wanted, bool) {
	for pause := time.Second; ; pause = min(2*pause, 30*time.Second) {
		named, err := r.record.wanted(ctx)
		if err == nil {
			var missing []replica.Wanted
			if missing, err = replica.Missing(r.files, named); err == nil {
				return missing, true
			}
		}
		r.failed("replica.compare", err)
		if !waited(ctx, pause) {
			return nil, false
		}
	}
}

// asking is one comparison's questions to the other replicas.
type asking struct {
	replication   *replication
	options       replica.FillOptions
	loseAt, until time.Time
	peers         []replica.Leader // those the last round asked
	// missingHere are those of the files that are not on this disk.
	missingHere func(files []replica.Wanted) ([]replica.Wanted, error)
}

// round asks the replicas that live now once, and answers what is still to be asked for. A file is
// lost from loseAt on where every one of them said no, and from until on where every one of them
// was asked: never for a file this disk did not take, which says nothing about who has it. Where no other replica
// lives at all, nothing is lost before until: all of them may be restarting.
func (a *asking) round(ctx context.Context, found *takeover, missing []replica.Wanted) []replica.Wanted {
	peers, err := a.replication.peers(ctx, peerLives)
	if err != nil {
		a.replication.failed("replica.fetch_missing", err)
		return missing
	}
	a.peers = peers
	began := time.Now()
	filled, err := replica.Fill(ctx, &a.options, missing)
	if err != nil {
		a.replication.failed("replica.fetch_missing", err)
	}
	found.fetched = append(found.fetched, filled.Fetched...)
	left, lost := filled.Left, filled.Absent
	if ctx.Err() != nil { // the period ended: nothing is judged
		return append(append(left, lost...), filled.Unwritten...)
	}
	if began.Before(a.loseAt) || (len(peers) == 0 && began.Before(a.until)) {
		left, lost = append(left, lost...), nil
	}
	if !began.Before(a.until) {
		unasked := left[:0:0]
		for _, file := range left {
			if a.options.AskedAll(file.Name, peers) {
				lost = append(lost, file)
			} else {
				unasked = append(unasked, file)
			}
		}
		left = unasked
	}
	if len(lost) > 0 {
		var back, again []replica.Wanted
		lost, back, again = a.lastLook(ctx, lost, !began.Before(a.until))
		found.fetched, left = append(found.fetched, back...), append(left, again...)
	}
	if ctx.Err() != nil { // the period ended during the last look: nothing is lost on it
		return append(append(left, lost...), filled.Unwritten...)
	}
	found.lost = append(found.lost, lost...)
	a.replication.reportLost(lost)
	return append(left, filled.Unwritten...)
}

// lastLook is taken before files are lost, after the round, which may have taken long: lost stays
// what is still not on this disk and what every replica that lives now said in this round it
// lacks, or, once the time for asking has ended, was asked for; back came meanwhile, again is
// asked for once more.
func (a *asking) lastLook(ctx context.Context, files []replica.Wanted, ended bool) (lost, back, again []replica.Wanted) {
	peers, err := a.replication.peers(ctx, peerLives)
	if err != nil {
		a.replication.failed("replica.fetch_missing", err)
		return nil, nil, files
	}
	missing, err := a.missingHere(files)
	if err != nil {
		a.replication.failed("replica.fetch_missing", err)
		return nil, nil, files
	}
	still := make(map[string]bool, len(missing))
	for _, file := range missing {
		still[file.Name] = true
	}
	said := a.options.RefusedAll
	if ended {
		said = a.options.AskedAll
	}
	alone := len(peers) == 0 && !ended
	for _, file := range files {
		switch {
		case !still[file.Name]:
			back = append(back, file)
		case alone || !said(file.Name, peers):
			again = append(again, file)
		default:
			lost = append(lost, file)
		}
	}
	return lost, back, again
}

// wait lets pause pass, or less: up to the next bound, and only until a replica reports that the
// last round did not ask, which anew says. goesOn is false where the leading period ended.
func (a *asking) wait(ctx context.Context, pause time.Duration) (anew, goesOn bool) {
	end := time.Now().Add(pause)
	for _, bound := range []time.Time{a.until, a.loseAt} {
		if time.Now().Before(bound) && bound.Before(end) {
			end = bound
		}
	}
	for time.Now().Before(end) {
		if !waited(ctx, min(peersLook, time.Until(end))) {
			return false, false
		}
		peers, err := a.replication.peers(ctx, peerLives)
		if err == nil && slices.ContainsFunc(peers, func(peer replica.Leader) bool {
			return !slices.ContainsFunc(a.peers, func(asked replica.Leader) bool { return asked.Name == peer.Name })
		}) {
			return true, true
		}
	}
	return false, true
}

func (r *replication) failed(event string, err error) {
	we := wideevent.Begin(r.emitter, event)
	we.Failure(err)
	we.Emit()
}

func (r *replication) reportTakeover(found takeover, after time.Duration) {
	we := wideevent.Begin(r.emitter, "replica.takeover")
	we.Bool("replica.complete", true).Int("replica.missing_files", len(found.missing)).Int("replica.fetched_files", len(found.fetched)).
		Int("replica.lost_files", len(found.lost)).Float64("replica.complete_after_seconds", after.Seconds())
	we.Emit()
}

// reportLost names files nobody had, the first lostNamed of them.
func (r *replication) reportLost(files []replica.Wanted) {
	if len(files) == 0 {
		return
	}
	named := make([]string, 0, lostNamed)
	for _, file := range files[:min(len(files), lostNamed)] {
		named = append(named, "run "+file.Run.String()+" "+file.Name)
	}
	lost := wideevent.Begin(r.emitter, "replica.files_lost")
	lost.String("replica.files", strings.Join(named, ", ")).Int("replica.lost_files", len(files))
	lost.Emit()
}

// waited waits for pause and answers false where ctx ended first.
func waited(ctx context.Context, pause time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(pause):
		return true
	}
}
