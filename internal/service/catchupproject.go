package service

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash"
	"io"
	"slices"

	"github.com/google/uuid"

	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
)

// projectCatchUp is one try of one project, and the only goroutine that touches its share.
type projectCatchUp struct {
	*CatchUp
	led     catchUpTerm // the one the try began in
	project uuid.UUID
	left    *leftBehind
	// What the last pass found: what failed for a passing reason, which proves nothing, the open
	// runs whose files are proven not to be here, and whether the pass ran out of time.
	failed []error
	absent map[uuid.UUID]bool
	cut    bool
	// refs are the last listing of the repository's refs: where a replay looks for the tree of the
	// base its body leaves out.
	refs map[uuid.UUID]git.RunCommit
	// holding is the run whose admission is held, under the disk's place, and answered what the
	// repository said to each question under it: each is asked once.
	holding  uuid.UUID
	answered map[string]answer
}

// answer is the repository's to one question.
type answer struct {
	text string
	err  error
}

// try is the first pass where the project is closed and, once it is open, what follows it. A panic
// is its failure (CON-001).
func (p *projectCatchUp) try(ctx context.Context) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("panic: %v", recovered)
		}
		if err != nil {
			err = fmt.Errorf("catch up with project %s: %w", p.project, err)
		}
	}()
	if err := p.first(ctx); err != nil {
		return err
	}
	return p.further(ctx)
}

// first is the pass over a closed project, from this server's disk and the record alone, after
// which the project opens, whatever is still missing: what is here is right, since a ref names
// whole trees only. Only refs that cannot be listed or a repository that cannot be made keep it
// closed: a push whose run or header cannot be read is its own passing failure.
func (p *projectCatchUp) first(ctx context.Context) error {
	if p.opened() {
		return nil
	}
	if err := p.passes(ctx); err != nil {
		return err
	}
	p.mutex.Lock()
	p.left.open = true
	p.mutex.Unlock()
	p.wake()
	return nil
}

func (p *projectCatchUp) opened() bool {
	p.mutex.RLock()
	defer p.mutex.RUnlock()
	return p.left.open
}

// over says whether the leadership the try began in is over.
func (p *projectCatchUp) over() bool {
	p.mutex.RLock()
	defer p.mutex.RUnlock()
	return p.led.period != p.period
}

// late says whether the runs without proof are lost by now.
func (p *projectCatchUp) late() bool { return p.now().Sub(p.led.began) >= catchUpLostAfter }

// further asks the sources while a run of the open project is without proof, judges once what is
// left and takes the project off the list once nothing is.
func (p *projectCatchUp) further(ctx context.Context) error {
	var unanswered []error
	if !p.left.settled() {
		if err := p.passes(ctx); err != nil {
			return err
		}
	}
	for index, source := range p.sources {
		if p.left.allHere() {
			break
		}
		if err := p.ask(ctx, source); err != nil {
			unanswered = append(unanswered, fmt.Errorf("source %d: %w", index+1, err))
		}
		if err := p.passes(ctx); err != nil {
			return err
		}
	}
	if !p.left.settled() {
		p.judge(ctx, len(unanswered) == 0)
		p.letOut(ctx) // what the judgement found here
	}
	if !p.left.settled() {
		return fmt.Errorf("runs wait for their files: %w", errors.Join(append(append(unanswered, p.failed...), model.ErrCatchingUp)...))
	}
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if p.led.period == p.period {
		delete(p.pending, p.project)
	}
	return nil
}

// ask asks one source, within its own bound: one that hangs takes no other's time.
func (p *projectCatchUp) ask(ctx context.Context, source func(context.Context, uuid.UUID) error) error {
	p.away <- struct{}{}
	defer func() { <-p.away }()
	ctx, cancel := p.within(ctx, p.bounds.source)
	defer cancel()
	return source(ctx, p.project)
}

// passes repeats the pass while one more push was taken or one more run found here: each happens once,
// so it ends. All of them together have the pass's bound: one cut short is a passing failure, since
// what it did not look at may be what a run without proof leans on.
func (p *projectCatchUp) passes(ctx context.Context) error {
	p.disk <- struct{}{}
	defer func() { <-p.disk }()
	bounded, cancel := p.within(ctx, p.bounds.pass)
	defer cancel()
	p.cut = false
	for {
		moved, err := p.pass(ctx, bounded)
		switch {
		case ctx.Err() != nil:
			return ctx.Err()
		case bounded.Err() != nil:
			p.cut = true
			wideevent.FromContext(ctx).Err("catch_up.pass_cut", bounded.Err())
			// Cut before the refs answered keeps the project closed.
			return err
		case err != nil || !moved:
			return err
		}
	}
}

// pass replays every outstanding push,
// oldest first, whatever its run's state (an ended run's may be the base of a queued one), and
// proves the open runs, a run before its parts, and lets out those that are here. moved says that a
// push was taken or a run found here. It ends nothing: that is judge's. An error is that the refs cannot be read; each
// step's other failure is its own.
func (p *projectCatchUp) pass(whole, ctx context.Context) (moved bool, err error) {
	p.failed, p.absent = nil, map[uuid.UUID]bool{}
	// Whatever the pass returns with. What is here is let out in one step per pass (letOut), so it
	// waits for the reads of the others, one that hangs or fails at most.
	defer p.letOut(whole)
	// A server that never saw the project has no repository of it yet.
	if err := p.remote.Ensure(ctx, p.project); err != nil {
		return false, err
	}
	if p.refs, err = p.remote.RunCommits(ctx, p.project); err != nil {
		return false, err
	}
	moved = p.replayPushes(ctx, p.refs)
	// The runs are proven whatever the replays used of the pass, on a time of their own: a run
	// whose ref is here must not wait for another's push.
	proving, cancel := p.within(whole, p.bounds.pass)
	defer cancel()
	if p.refs, err = p.remote.RunCommits(proving, p.project); err != nil {
		return false, err
	}
	proved := p.proveRuns(proving, p.refs)
	return moved || proved, nil
}

// replayPushes replays every outstanding push, those that ran out of time last. One whose run or
// header cannot be read is that push's failure alone.
func (p *projectCatchUp) replayPushes(ctx context.Context, refs map[uuid.UUID]git.RunCommit) (moved bool) {
	for _, id := range slowLast(slices.Clone(p.left.pushes), p.left.slowReplays) {
		if outOfTime(ctx) {
			break
		}
		if _, other := p.left.other[id]; other || p.left.here[id] || p.stillHeld(id, refs[id]) {
			continue
		}
		taken, err := p.replay(ctx, id, refs[id])
		if outOfTime(ctx) {
			break // out of time: what it failed with is not the record's
		}
		if err != nil {
			p.passing(ctx, fmt.Errorf("read the push of run %s: %w", id, err))
			continue
		}
		moved = moved || taken
	}
	return moved
}

// stillHeld says that the kept push of a run that is over has nothing to bring: a ref of the
// run names what it holds, and a replay that leans on its base writes it from that same listing.
// Such a run is never let out or judged, so nothing else is asked of it. The record keeps two hours of pushes,
// nearly all of this kind, and a replay costs each two reads of the record and two git processes,
// before the project opens.
func (p *projectCatchUp) stillHeld(run uuid.UUID, listed git.RunCommit) bool {
	kept, over := p.left.over[run]
	return over && (listed.Accepted == kept || listed.Pinned == kept)
}

// proveRuns proves the open runs, a run before its parts but for those that ran out of time.
func (p *projectCatchUp) proveRuns(ctx context.Context, refs map[uuid.UUID]git.RunCommit) (moved bool) {
	runs := map[uuid.UUID]model.Run{}
	ids := make([]uuid.UUID, 0, len(p.left.runs))
	for _, run := range p.left.runs {
		runs[run.ID] = run
		ids = append(ids, run.ID)
	}
	for _, id := range slowLast(ids, p.left.slowProofs) {
		if outOfTime(ctx) {
			break
		}
		// A waiting run's files come with its push, which the replay sees to.
		if _, other := p.left.other[id]; other || p.left.here[id] || p.left.ended[id] || runs[id].State == model.RunStateWaiting {
			continue
		}
		step, cancel := p.within(ctx, p.bounds.proof)
		held, err := p.holds(step, runs[id], refs[id])
		proven := err == nil && held && p.markUnder(step, id)
		// A slow mark goes only with a success: a quick failure behind it says nothing of the time.
		switch {
		case proven:
			delete(p.left.slowProofs, id)
		case step.Err() != nil:
			p.left.slowProofs[id] = true
		}
		cancel()
		if err != nil {
			p.passing(ctx, fmt.Errorf("the files of run %s: %w", id, err))
			continue
		}
		moved = moved || proven
	}
	return moved
}

// slowLast puts the runs whose last step ran out of time behind the others.
func slowLast(runs []uuid.UUID, slow map[uuid.UUID]bool) []uuid.UUID {
	slices.SortStableFunc(runs, func(first, second uuid.UUID) int {
		switch {
		case slow[first] == slow[second]:
			return 0
		case slow[first]:
			return 1
		}
		return -1
	})
	return runs
}

// outOfTime says that a pass's bound is over, which is no failure of the pass itself.
func outOfTime(ctx context.Context) bool { return ctx.Err() != nil }

// writeLeanedOn writes P(T) where it is the commit a kept body leaves out (B167), of the tree of
// an accepted or pinned ref, of an ended run too. It is written for the replay that leans on it and
// no sooner: no ref holds it, so a collection takes it again and a copy never brings it, and a push
// that is not a replay leans on base refs only, whose commits are here. parent is empty for a body
// that holds everything, and one no listed tree gives is here under a base ref or not here at all.
func (p *projectCatchUp) writeLeanedOn(ctx context.Context, parent string) error {
	if parent == "" {
		return nil
	}
	for _, held := range p.refs {
		for _, snapshot := range []model.Snapshot{held.Accepted, held.Pinned} {
			if snapshot.Tree == "" {
				continue
			}
			base, err := git.BaseCommitID(snapshot.Tree)
			if err != nil {
				return err
			}
			if base == parent {
				if err := p.remote.EnsureBaseCommits(ctx, p.project, []string{snapshot.Tree}); err != nil {
					return fmt.Errorf("write the base commit %s: %w", parent, err)
				}
				return nil
			}
		}
	}
	return nil
}

// passing keeps a failure that proves nothing.
func (p *projectCatchUp) passing(ctx context.Context, err error) {
	wideevent.FromContext(ctx).Err("catch_up.passing_error", err)
	p.failed = append(p.failed, err)
}

// replay sees to one kept push under its run's admission, its state, header and refs read there: a
// ref that names another commit than its header is nothing and dropped, then the stored body is
// taken by receive-pack, unless a ref of the header's commit is here already, and accepted with the
// commit and tree of the header: what its run is queued with, also of a run that waits for its
// count. Where the body cannot be taken but the commit is whole here, another run having brought
// it, the run gets its own ref. taken says that the run's ref is here now; an error is the record's, about this push alone.
func (p *projectCatchUp) replay(ctx context.Context, id uuid.UUID, listed git.RunCommit) (taken bool, err error) {
	release, admitted := p.hold(id)
	if !admitted {
		p.passing(ctx, fmt.Errorf("a push of run %s is in flight", id))
		return false, nil
	}
	defer release()
	step, cancel := p.within(ctx, p.bounds.replay)
	defer cancel()
	// The record's failure to answer is the caller's to note, but a read the step's bound cut is
	// the step's. A bound that ran out, the step's or the pass's, puts the replay last.
	unread := func(err error) error {
		if step.Err() == nil {
			return err
		}
		p.left.slowReplays[id] = true
		if ctx.Err() != nil {
			return err
		}
		p.passing(ctx, fmt.Errorf("read the push of run %s: %w", id, err))
		return nil
	}
	run, err := p.runs.ByID(step, id)
	if errors.Is(err, model.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, unread(err)
	}
	pack, err := p.readHeader(step, id)
	if errors.Is(err, model.ErrNotFound) {
		p.absent[id] = run.State == model.RunStateWaiting // no header: swept, or never kept
		return false, nil
	}
	if err != nil {
		return false, unread(err)
	}
	if agrees, err := p.takeHeader(step, *run, model.Snapshot{Commit: pack.Tip, Tree: pack.Tree}); !agrees {
		if err != nil {
			p.passing(ctx, err)
		}
		return false, nil
	}
	return p.bring(ctx, step, *run, pack, listed), nil
}

// bring makes the files of a kept push be here, the run's state and the header read and agreeing:
// receive-pack takes the body, or the commit another run brought gets the run's ref. A replay any
// of whose stages ran out of time goes last until one succeeds as a whole.
func (p *projectCatchUp) bring(ctx, step context.Context, run model.Run, pack model.PushedPack, listed git.RunCommit) (here bool) {
	id := run.ID
	taken, failure := p.receive(step, run, pack, listed.Pinned.Commit)
	if !taken && step.Err() != nil {
		p.left.slowReplays[id] = true
	}
	if _, other := p.left.other[id]; !taken && !other {
		taken, failure = p.brought(ctx, run, model.Snapshot{Commit: pack.Tip, Tree: pack.Tree}, failure)
	}
	if !taken {
		if failure != nil {
			p.passing(ctx, fmt.Errorf("replay the push of run %s: %w", id, failure))
		}
		return false
	}
	marking, stop := p.within(ctx, p.bounds.proof)
	defer stop()
	here = p.markHere(marking, run)
	switch {
	case here:
		delete(p.left.slowReplays, id)
	case marking.Err() != nil:
		p.left.slowReplays[id] = true
	}
	return here
}

// readHeader reads the header of the run's kept push; one that is gone is noted as read, naming
// nothing.
func (p *projectCatchUp) readHeader(ctx context.Context, run uuid.UUID) (model.PushedPack, error) {
	pack, err := p.record.PushedPack(ctx, run)
	if errors.Is(err, model.ErrNotFound) {
		p.left.headers[run] = model.Snapshot{}
	}
	return pack, err
}

// takeHeader is the one place a kept push's header is taken in, kept what it names: it notes it
// read where it agrees with the run's record. Where it names another commit or tree, the run's refs
// are dropped and the run is never here.
func (p *projectCatchUp) takeHeader(ctx context.Context, run model.Run, kept model.Snapshot) (agrees bool, err error) {
	if run.Commit != "" && !carries(kept, run) {
		return false, p.differs(ctx, run, kept.Commit, fmt.Errorf("its kept push is commit %s of tree %s", kept.Commit, kept.Tree))
	}
	p.left.headers[run.ID] = kept
	return true, nil
}

// brought asks for the commit another run brought, after a replay that did not take the push, and
// adds what keeps it unknown to the replay's failure. The step's time may be what failed, so the
// look has a time of its own; where that runs out too, the replay goes last in the next pass.
func (p *projectCatchUp) brought(ctx context.Context, run model.Run, kept model.Snapshot, failure error) (bool, error) {
	looking, cancel := p.within(ctx, p.bounds.proof)
	defer cancel()
	taken, err := p.fromAnother(looking, run, kept)
	if !taken && looking.Err() != nil {
		p.left.slowReplays[run.ID] = true
	}
	switch {
	case errors.Is(err, model.ErrNotFound):
		p.absent[run.ID] = run.State == model.RunStateWaiting && failure == nil
	case err != nil:
		failure = errors.Join(failure, err)
	}
	return taken, failure
}

// fromAnother gives the run its own ref where the kept commit is here whole though its body could
// not be taken; model.ErrNotFound says that it is proven not to be.
func (p *projectCatchUp) fromAnother(ctx context.Context, run model.Run, kept model.Snapshot) (bool, error) {
	if err := p.lookWhole(ctx, kept.Commit); err != nil {
		return false, err
	}
	// An accept of a run without a ref writes nothing and answers success.
	if err := p.remote.Land(ctx, p.project, run.ID, kept.Commit); err != nil {
		return false, err
	}
	if err := p.remote.Accept(ctx, p.project, run.ID, kept, run.State != model.RunStateWaiting); err != nil {
		return false, err
	}
	return true, nil
}

// replayBody hands the stored body to receive-pack. Not landed without an error is for sure.
func (p *projectCatchUp) replayBody(ctx context.Context, run model.Run, pack model.PushedPack) (landed bool, err error) {
	if err := p.writeLeanedOn(ctx, pack.Parent); err != nil {
		return false, err
	}
	body := &packReader{ctx: ctx, record: p.record, pack: pack, digest: sha256.New()}
	refused := p.remote.Replay(ctx, p.project, run.ID, pack.Tip, body)
	if errors.Is(refused, git.ErrOtherCommit) {
		// A late hook's ref: read once more, and never a proof of anything.
		if now, readError := p.remote.PushedRefs(ctx, p.project, run.ID); readError == nil && now.Pushed == pack.Tip {
			refused = nil
		}
	}
	switch {
	case body.failed != nil:
		return false, body.failed
	case body.damaged:
		wideevent.FromContext(ctx).Err("catch_up.damaged_push", fmt.Errorf("run %s: the stored body is not the header's", run.ID))
		return false, nil
	case errors.Is(refused, git.ErrNotTaken) && pack.Parent != "":
		if lacking := p.remote.Whole(ctx, p.project, pack.Parent); errors.Is(lacking, model.ErrNotFound) {
			wideevent.FromContext(ctx).Err("catch_up.replay_error", fmt.Errorf("run %s: %w", run.ID, refused))
			return false, nil
		}
	}
	return refused == nil, refused
}

// receive brings the run's ref to the commit of the header. Not taken without an error is for
// sure: the header is unusable, or the parent its body leaves out is proven not to be here. A pin
// counts only where the run waits no more: the intake does not look at pins.
func (p *projectCatchUp) receive(ctx context.Context, run model.Run, pack model.PushedPack, pinned string) (bool, error) {
	refs, err := p.remote.PushedRefs(ctx, p.project, run.ID)
	if err != nil {
		return false, err
	}
	var stray model.PushedRefs
	if refs.Pushed != pack.Tip {
		stray.Pushed = refs.Pushed
	}
	if refs.Accepted != pack.Tip {
		stray.Accepted = refs.Accepted
	}
	if stray != (model.PushedRefs{}) {
		if err := p.remote.DropPushed(ctx, p.project, run.ID, stray); err != nil {
			return false, err
		}
	}
	switch {
	case refs.Accepted == pack.Tip, pinned == pack.Tip && run.State != model.RunStateWaiting:
		return true, nil
	case refs.Pushed == pack.Tip: // landed, not accepted yet
	default:
		if landed, err := p.replayBody(ctx, run, pack); err != nil || !landed {
			return false, err
		}
	}
	brought, err := p.remote.Snapshot(ctx, p.project, run.ID)
	if err != nil {
		return false, err
	}
	if brought.Commit != pack.Tip {
		return false, fmt.Errorf("the run's ref names commit %s, not %s", brought.Commit, pack.Tip)
	}
	if brought.Tree != pack.Tree {
		return false, p.differs(ctx, run, pack.Tip, fmt.Errorf("the push holds commit %s of tree %s", brought.Commit, brought.Tree))
	}
	// A waiting run's tree is not counted yet, and a base exists only after the count (B92).
	return true, p.remote.Accept(ctx, p.project, run.ID, brought, run.State != model.RunStateWaiting)
}

// differs drops the refs of a run whose files are not what the record says it is to run, and
// leaves it to be ended: whatever else the repository holds, it is never proven.
func (p *projectCatchUp) differs(ctx context.Context, run model.Run, commit string, cause error) error {
	wideevent.FromContext(ctx).Err("catch_up.other_commit", fmt.Errorf("run %s: %w", run.ID, cause))
	p.left.other[run.ID] = commit
	return p.remote.Discard(ctx, p.project, run.ID)
}

// whole says whether the object is here with all it reaches, and marks the run whose files it is
// as absent where it is proven not to be.
func (p *projectCatchUp) whole(ctx context.Context, run uuid.UUID, object string) (bool, error) {
	switch err := p.lookWhole(ctx, object); {
	case errors.Is(err, model.ErrNotFound):
		p.absent[run] = true
		return false, nil
	case err != nil:
		return false, err
	}
	return true, nil
}

// lookUp is the repository's answer to a question, asked once under an admission: one that hangs
// costs its bound once.
func (p *projectCatchUp) lookUp(question string, ask func() (string, error)) (string, error) {
	if known, asked := p.answered[question]; asked {
		return known.text, known.err
	}
	text, err := ask()
	if p.answered != nil {
		p.answered[question] = answer{text: text, err: err}
	}
	return text, err
}

// lookWhole is the repository's Whole through lookUp.
func (p *projectCatchUp) lookWhole(ctx context.Context, object string) error {
	_, err := p.lookUp("whole "+object, func() (string, error) { return "", p.remote.Whole(ctx, p.project, object) })
	return err
}

// hold takes the run's admission at the intake, which is only ever tried; the caller holds the
// disk's place already, so nobody waits for a place while holding what another waits for.
func (p *projectCatchUp) hold(run uuid.UUID) (release func(), admitted bool) {
	let, admitted := p.admit(run)
	if !admitted {
		return nil, false
	}
	p.holding, p.answered = run, map[string]answer{}
	return func() {
		p.holding, p.answered = uuid.Nil, nil
		let()
	}, true
}

// markUnder is the way to markHere for one that holds the disk's place only: the run's admission,
// and its state read under both.
func (p *projectCatchUp) markUnder(ctx context.Context, id uuid.UUID) bool {
	release, admitted := p.hold(id)
	if !admitted {
		p.passing(ctx, fmt.Errorf("a push of run %s is in flight", id))
		return false
	}
	defer release()
	run, err := p.current(ctx, id)
	if err != nil {
		p.passing(ctx, fmt.Errorf("the files of run %s: %w", id, err))
		return false
	}
	if run.State.Ended() {
		p.bury(id)
		return false
	}
	return p.markHere(ctx, *run)
}

// takenOn is markUnder for one that holds neither.
func (p *projectCatchUp) takenOn(ctx context.Context, id uuid.UUID) bool {
	select {
	case p.disk <- struct{}{}:
	case <-ctx.Done():
		return false
	}
	defer func() { <-p.disk }()
	return p.markUnder(ctx, id)
}

// markHere is the one door to here: it notes that the run's files are on this disk, which stays
// so for the period, such a run never judged again and only its family ending it. Whoever calls it
// has found a candidate and holds the disk's place and then the run's admission (hold), run being
// the record's as read under both. Here it is once all of this holds: a kept push's
// header was read and agrees with the record; the commit and its tree, read from the repository,
// are what header and record say; and for a pushed run that is no part and not over, whose closing
// part may still be made, P(T) of the tree is written (B140, B167). It says whether it did. What fails for
// a passing reason is a passing failure.
func (p *projectCatchUp) markHere(ctx context.Context, run model.Run) bool {
	if _, other := p.left.other[run.ID]; other {
		return false
	}
	if p.holding != run.ID {
		p.passing(ctx, fmt.Errorf("the files of run %s are looked at without its admission", run.ID))
		return false
	}
	ctx, cancel := p.within(ctx, p.bounds.proof)
	defer cancel()
	here, err := p.stands(ctx, run)
	if err != nil {
		p.passing(ctx, fmt.Errorf("the files of run %s: %w", run.ID, err))
	}
	if here {
		p.left.here[run.ID] = true
	}
	return here
}

// stands is what markHere asks of a run.
func (p *projectCatchUp) stands(ctx context.Context, run model.Run) (bool, error) {
	wanted, err := p.wanted(ctx, run)
	if err != nil {
		return false, err
	}
	if wanted.Commit == "" {
		return false, nil // waiting for a push no header names
	}
	tree, err := p.lookUp("tree "+wanted.Commit, func() (string, error) { return p.remote.TreeOf(ctx, p.project, wanted.Commit) })
	if err != nil {
		return false, err
	}
	if wanted.Tree != "" && tree != wanted.Tree {
		return false, p.differs(ctx, run, wanted.Commit, fmt.Errorf("commit %s is of tree %s, not %s", wanted.Commit, tree, wanted.Tree))
	}
	if run.Pushed && run.ParentRun == nil && !run.State.Ended() {
		_, err := p.lookUp("base "+tree, func() (string, error) { return "", p.remote.EnsureBaseCommits(ctx, p.project, []string{tree}) })
		if err != nil {
			return false, fmt.Errorf("write the base commit: %w", err)
		}
	}
	return true, nil
}

// wanted is what the run's commit and tree are to be: what the header of its kept push names, read
// and agreeing with the record, else the record's; nothing where either is not so.
func (p *projectCatchUp) wanted(ctx context.Context, run model.Run) (model.Snapshot, error) {
	recorded := model.Snapshot{Commit: run.Commit, Tree: run.Tree}
	if !slices.Contains(p.left.pushes, run.ID) {
		return recorded, nil
	}
	header, read := p.left.headers[run.ID]
	switch {
	case !read:
		return model.Snapshot{}, errors.New("the header of its push is not read yet")
	case header.Commit == "":
		return recorded, nil
	}
	// Again: the record may have got its commit since the header was read.
	if agrees, err := p.takeHeader(ctx, run, header); !agrees {
		return model.Snapshot{}, err
	}
	return header, nil
}

// letOut lets out every run that is here and not out yet, a split run before its parts, and those
// whose state the last try could not read last. They are held back no longer all at once: a free
// slot takes the run whose turn it is among those that may be given (B174), so runs that left one by
// one would give it to the oldest before a run that goes first. A read that fails or runs out ends
// the step there, so no run waits for more than one of them; those whose read did come last, and the
// others do not wait for them.
func (p *projectCatchUp) letOut(ctx context.Context) {
	var out []uuid.UUID
	var waiting []uuid.UUID // those out that wait, for their intake
	let := func() {
		p.release(out)
		if len(waiting) > 0 && !p.over() {
			p.woken(waiting)
		}
		out, waiting = nil, nil
	}
	defer let()
	runs := map[uuid.UUID]model.Run{}
	ids := make([]uuid.UUID, 0, len(p.left.runs))
	for _, run := range p.left.runs {
		runs[run.ID] = run
		ids = append(ids, run.ID)
	}
	for _, id := range slowLast(ids, p.left.slowOuts) {
		if p.over() || ctx.Err() != nil {
			return
		}
		if !p.due(id, runs) {
			continue
		}
		if p.left.slowOuts[id] {
			let() // its read failed before: what is ready does not wait for it
		}
		state, err := p.letOutOne(ctx, runs[id])
		if err != nil {
			p.passing(ctx, fmt.Errorf("let out run %s: %w", id, err))
		}
		if p.left.slowOuts[id] {
			let() // its read failed now: what is ready has waited for one bound, no second one
		}
		if p.left.out[id] {
			out = append(out, id)
		}
		if state == model.RunStateWaiting {
			waiting = append(waiting, id)
		}
	}
}

// due says whether a run of runs is to be let out now: it is here, not out or over, and no part
// whose split run, open when the period began, is still in.
func (p *projectCatchUp) due(id uuid.UUID, runs map[uuid.UUID]model.Run) bool {
	if !p.left.here[id] || p.left.out[id] || p.left.ended[id] {
		return false
	}
	parent := runs[id].ParentRun
	if parent == nil {
		return true
	}
	_, open := runs[*parent]
	return !open || p.left.out[*parent]
}

// letOutOne is the one door out, the only one that gives a held run out: its state is read first, within the bound of a
// proof. A run that is over is held for good instead. It answers the state of a run it marked out;
// one that waits is handed to its intake by the caller, after its admission, under which it was
// read, is let go. A cancellation behind that read meets a run that is out, and its withdrawal
// reaches the agent as for every other run.
func (p *projectCatchUp) letOutOne(ctx context.Context, run model.Run) (model.RunState, error) {
	release := func() {}
	if run.State == model.RunStateWaiting {
		held, admitted := p.admit(run.ID)
		if !admitted {
			return "", errors.New("a push is in flight")
		}
		release = held
	}
	defer release()
	reading, cancel := p.within(ctx, p.bounds.proof)
	defer cancel()
	current, err := p.runs.ByID(reading, run.ID)
	p.left.slowOuts[run.ID] = err != nil
	if err != nil {
		return "", err
	}
	if current.State.Ended() {
		p.bury(run.ID)
		return "", nil
	}
	p.left.out[run.ID] = true
	return current.State, nil
}

// release holds the runs back no longer. Only a run let out leaves the held ones: one that
// ended may still have an assignment out, which its withdrawal has not reached yet.
func (p *projectCatchUp) release(runs []uuid.UUID) {
	if len(runs) == 0 {
		return
	}
	p.mutex.Lock()
	if p.led.period == p.period { // the leadership this try began in
		for _, run := range runs {
			delete(p.former, run)
		}
	}
	p.mutex.Unlock()
	p.wake()
}

// bury holds the run that is over back until the next Forget, apart from the ones that wait,
// whether it was held or not.
func (p *projectCatchUp) bury(run uuid.UUID) {
	p.left.ended[run] = true
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if p.led.period == p.period {
		delete(p.former, run)
		p.dead[run] = true
	}
}

// holds says whether the commit of a queued or running run is here under a ref of its own or its
// split run's, writing the ref where the objects are there already, and marks what is proven not to
// be here as absent.
func (p *projectCatchUp) holds(ctx context.Context, run model.Run, refs git.RunCommit) (bool, error) {
	for _, held := range []model.Snapshot{refs.Accepted, refs.Pinned} {
		if held.Commit != "" && carries(held, run) {
			return true, nil
		}
	}
	if run.ParentRun != nil {
		if settled, held, err := p.partHolds(ctx, run, *run.ParentRun); err != nil || settled {
			return held, err
		}
	}
	// A push landed and not taken: its intake's to finish, with the commit of the record. A ref of
	// another commit is nothing (B167): dropped, and the record's commit looked for.
	var stray model.PushedRefs
	if refs.Accepted.Commit != "" {
		stray.Accepted = refs.Accepted.Commit
	}
	if refs.Pushed.Commit != "" {
		if carries(refs.Pushed, run) {
			return true, p.remote.Accept(ctx, p.project, run.ID, refs.Pushed, true)
		}
		stray.Pushed = refs.Pushed.Commit
	}
	if stray != (model.PushedRefs{}) {
		if err := p.remote.DropPushed(ctx, p.project, run.ID, stray); err != nil {
			return false, err
		}
	}
	if whole, err := p.whole(ctx, run.ID, run.Commit); err != nil || !whole {
		return false, err
	}
	return true, p.remote.Pin(ctx, p.project, run.ID, run.Commit)
}

// carries says whether the snapshot is the one the record says run is to run.
func carries(held model.Snapshot, run model.Run) bool {
	return held.Commit == run.Commit && (run.Tree == "" || held.Tree == run.Tree)
}

// partHolds is what a part's parent says of its files. Unsettled, the part's commit is proven as
// any run's is.
func (p *projectCatchUp) partHolds(ctx context.Context, part model.Run, parentID uuid.UUID) (settled, held bool, err error) {
	index := slices.IndexFunc(p.left.runs, func(run model.Run) bool { return run.ID == parentID })
	if index < 0 {
		return false, false, nil
	}
	parent := p.left.runs[index]
	switch {
	case p.left.ended[parent.ID]:
		// A part ends with its parent, at the judgement: nothing is left to run it for.
		return true, false, nil
	case part.Commit == parent.Commit:
		// Its own commit, which its parent's ref holds: it shares its parent's fate.
		p.absent[part.ID] = p.absent[parent.ID]
		return true, p.left.here[parent.ID], nil
	}
	whole, err := p.cutAgain(ctx, part, parent)
	return !whole, false, err
}

// cutAgain writes the tree of a part with inputs from its run's tree again, the same tree and
// commit (B141); it answers false while the run's tree is not all here.
func (p *projectCatchUp) cutAgain(ctx context.Context, part, parent model.Run) (bool, error) {
	index := slices.IndexFunc(parent.Recipe.Parts, func(declared model.Part) bool { return declared.Name == part.Part })
	if index < 0 || parent.Recipe.Parts[index].Inputs == nil {
		return true, nil
	}
	if whole, err := p.whole(ctx, part.ID, parent.Tree); err != nil || !whole {
		return false, err
	}
	globs := parent.Recipe.Parts[index].Inputs
	cut, err := p.remote.Cut(ctx, p.project, parent.Tree, []func(string) bool{func(file string) bool { return model.ReadsInput(globs, file) }})
	if err != nil {
		return false, err
	}
	if cut[0].Snapshot.Tree != part.Tree {
		return false, p.differs(ctx, part, part.Commit, fmt.Errorf("cut again it is tree %s", cut[0].Snapshot.Tree))
	}
	return true, nil
}

// judge is the one place that ends a run, once a try, behind its passes and sources, the project
// open: a part whose split run is over, here or not; and of the runs that are not here, one whose kept push is another commit than its record's; a run whose files are proven
// not to be here, when nothing failed for a passing reason and every source answered; or any run
// once the catch-up is catchUpLostAfter old. A split run comes before its parts. A
// look that fails leaves its run to the next try.
func (p *projectCatchUp) judge(ctx context.Context, answered bool) {
	late := p.late()
	proof := answered && !p.cut && len(p.failed) == 0
	for _, run := range p.left.runs {
		if p.over() || ctx.Err() != nil {
			return
		}
		withParent := run.ParentRun != nil && p.splitOver(ctx, *run.ParentRun)
		if p.left.ended[run.ID] || p.left.here[run.ID] && !withParent {
			continue
		}
		_, other := p.left.other[run.ID]
		against := verdict{lose: other || late || withParent || proof && p.absent[run.ID], overdue: late, orphan: withParent}
		if err := p.judgeOne(ctx, run, against); err != nil {
			p.passing(ctx, fmt.Errorf("judge run %s: %w", run.ID, err))
		}
	}
}

// splitOver says whether the split run of a part is over: ended in this catch-up, or before it
// began, when it is none of the open runs, which the record then says. One that cannot be read is a
// passing failure and not over.
func (p *projectCatchUp) splitOver(ctx context.Context, parent uuid.UUID) bool {
	if p.left.ended[parent] {
		return true
	}
	if slices.ContainsFunc(p.left.runs, func(run model.Run) bool { return run.ID == parent }) {
		return false
	}
	current, err := p.current(ctx, parent)
	if err != nil {
		p.passing(ctx, fmt.Errorf("the split run %s: %w", parent, err))
		return false
	}
	return current.State.Ended()
}

// verdict is what judge holds against a run: lose it if the last look bears that out; overdue,
// even when not all of that look came to an end; orphan, the run it is a part of is over, so there
// is nothing to look for.
type verdict struct{ lose, overdue, orphan bool }

// judgeOne reads the run's state and ends it as lost where the verdict says so and the last look
// finds nothing that brings it here.
func (p *projectCatchUp) judgeOne(ctx context.Context, run model.Run, against verdict) error {
	current, err := p.current(ctx, run.ID)
	if err != nil {
		return err
	}
	switch {
	case current.State.Ended():
		p.bury(run.ID)
		return nil
	// Waiting when the period began and not any more: this leader's own intake took it on.
	case run.State == model.RunStateWaiting && current.State != model.RunStateWaiting && p.takenOn(ctx, run.ID):
		return nil
	case against.orphan:
		return p.orphan(ctx, *current)
	case !against.lose:
		return nil
	}
	return p.lastLook(ctx, run.ID, against.overdue)
}

// orphan ends a part whose split run is over: cancelled, as the split run's end cancels its open
// parts, unless the split run's files are lost, and then the part's are too.
func (p *projectCatchUp) orphan(ctx context.Context, part model.Run) error {
	parent, err := p.current(ctx, *part.ParentRun)
	if err != nil {
		return err
	}
	if parent.Summary == model.SummaryFilesLost {
		return p.lose(ctx, part, part.Commit)
	}
	return p.end(ctx, part.ID, func(ctx context.Context) error {
		_, err := p.runs.Abort(ctx, part.ID, model.SummaryParentEnded(*parent))
		return err
	})
}

// current is the run as the record has it now.
func (p *projectCatchUp) current(ctx context.Context, run uuid.UUID) (*model.Run, error) {
	reading, cancel := p.within(ctx, p.bounds.proof)
	defer cancel()
	return p.runs.ByID(reading, run)
}

// lastLook does, under the run's admission and each step on a live context of its own, in this
// order: the run's state, its kept push's header, all that could still bring it here (the kept
// push, the commit another run brought, its own refs and the pin, every one whatever the one before
// answered), and the run's own refs last. A run whose own ref names its commit is never lost,
// whatever failed before, and nothing is ended whose header or refs could not be read. It works on
// this server's disk, so it holds one of its places; the place comes before the admission, which is
// only ever tried, so nobody waits for a place while holding what another waits for. What it ends
// goes by the state read once it has both.
func (p *projectCatchUp) lastLook(ctx context.Context, id uuid.UUID, overdue bool) error {
	select {
	case p.disk <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-p.disk }()
	release, admitted := p.hold(id)
	if !admitted {
		return nil // that push decides
	}
	defer release()
	run, err := p.current(ctx, id)
	if err != nil {
		return err
	}
	if run.State.Ended() {
		p.bury(id)
		return nil
	}
	pack, err := p.lastHeader(ctx, *run)
	if err != nil {
		return err // not ended without its header read
	}
	if commit, other := p.left.other[id]; other {
		return p.lose(ctx, *run, commit)
	}
	failures, kept := len(p.failed), model.Snapshot{Commit: pack.Tip, Tree: pack.Tree}
	p.lastProof(ctx, *run, pack)
	if p.left.here[id] || p.left.ended[id] {
		return nil
	}
	named, err := p.ownRef(ctx, *run, kept)
	if err != nil {
		return err // not ended without its refs read
	}
	if commit, other := p.left.other[id]; other {
		return p.lose(ctx, *run, commit)
	}
	waiting := run.State == model.RunStateWaiting
	switch {
	case named && waiting:
		p.markHere(ctx, *run)
		return nil
	case named, len(p.failed) > failures && !overdue:
		return nil // tried again
	case waiting:
		return p.lose(ctx, *run, kept.Commit)
	}
	return p.lose(ctx, *run, run.Commit)
}

// lastHeader reads the header of the run's kept push, the one read of the last look, and takes it
// in; an empty one is a run's without a push or whose header is gone.
func (p *projectCatchUp) lastHeader(ctx context.Context, run model.Run) (model.PushedPack, error) {
	if !slices.Contains(p.left.pushes, run.ID) {
		return model.PushedPack{}, nil
	}
	ctx, cancel := p.within(ctx, p.bounds.proof)
	defer cancel()
	pack, err := p.readHeader(ctx, run.ID)
	if errors.Is(err, model.ErrNotFound) {
		return model.PushedPack{}, nil
	}
	if err != nil {
		return model.PushedPack{}, err
	}
	_, err = p.takeHeader(ctx, run, model.Snapshot{Commit: pack.Tip, Tree: pack.Tree})
	return pack, err
}

// lastProof replays the run's kept push once more and, for a run that was queued, proves it, with
// the state and header the last look read. The listing it begins with is a hint: without it each
// step looks for itself.
func (p *projectCatchUp) lastProof(ctx context.Context, run model.Run, pack model.PushedPack) {
	failing := func(err error) {
		if err != nil {
			p.passing(ctx, fmt.Errorf("the files of run %s: %w", run.ID, err))
		}
	}
	listing, cancel := p.within(ctx, p.bounds.proof)
	defer cancel()
	refs, err := p.remote.RunCommits(listing, p.project)
	failing(err)
	if err == nil {
		p.refs = refs
	}
	if pack.Tip != "" && !p.left.here[run.ID] {
		p.lastReplay(ctx, run, pack, refs[run.ID])
	}
	if _, other := p.left.other[run.ID]; other || p.left.here[run.ID] || run.State == model.RunStateWaiting {
		return
	}
	proving, stop := p.within(ctx, p.bounds.proof)
	defer stop()
	held, err := p.holds(proving, run, refs[run.ID])
	failing(err)
	if err == nil && held {
		p.markHere(proving, run)
	}
}

// lastReplay is the kept push's replay of the last look, within the bound of one.
func (p *projectCatchUp) lastReplay(ctx context.Context, run model.Run, pack model.PushedPack, listed git.RunCommit) {
	step, cancel := p.within(ctx, p.bounds.replay)
	defer cancel()
	p.bring(ctx, step, run, pack, listed)
}

// ownRef reads the run's own refs: whether one names its commit, a waiting run's that of its kept
// push.
func (p *projectCatchUp) ownRef(ctx context.Context, run model.Run, kept model.Snapshot) (named bool, err error) {
	ctx, cancel := p.within(ctx, p.bounds.proof)
	defer cancel()
	if run.State != model.RunStateWaiting {
		refs, err := p.remote.RunCommits(ctx, p.project)
		if err != nil {
			return false, err
		}
		held := refs[run.ID]
		return p.familyHolds(run, refs) || slices.ContainsFunc([]model.Snapshot{held.Accepted, held.Pinned, held.Pushed}, func(snapshot model.Snapshot) bool {
			return snapshot.Commit != "" && carries(snapshot, run)
		}), nil
	}
	refs, err := p.remote.PushedRefs(ctx, p.project, run.ID)
	if err != nil {
		return false, err
	}
	return kept.Commit != "" && (refs.Pushed == kept.Commit || refs.Accepted == kept.Commit), nil
}

// familyHolds says whether the split run's own accepted or pinned ref holds the files of its part
// run: the part's commit is the split run's own, or the base of the split run's tree, then only
// not written yet. A family is kept together as it ends together.
func (p *projectCatchUp) familyHolds(run model.Run, refs map[uuid.UUID]git.RunCommit) bool {
	if run.ParentRun == nil {
		return false
	}
	index := slices.IndexFunc(p.left.runs, func(parent model.Run) bool { return parent.ID == *run.ParentRun })
	if index < 0 {
		return false
	}
	parent := p.left.runs[index]
	held := refs[parent.ID]
	if run.Commit == parent.Commit && (held.Accepted.Commit == run.Commit || held.Pinned.Commit == run.Commit) {
		return true
	}
	base, err := git.BaseCommitID(parent.Tree)
	return err == nil && base == run.Commit && (held.Accepted.Tree == parent.Tree || held.Pinned.Tree == parent.Tree)
}

// lose ends the run whose files are lost. A split run ends with its open parts, the proven ones
// too, in one write; it stays held back all the while, and its parts with it.
func (p *projectCatchUp) lose(ctx context.Context, run model.Run, commit string) error {
	if !run.Split() || run.State == model.RunStateWaiting {
		return p.end(ctx, run.ID, p.asLost(run, commit))
	}
	if p.over() {
		return nil
	}
	ctx, cancel := p.within(ctx, p.bounds.proof)
	defer cancel()
	wideevent.FromContext(ctx).UUID("catch_up.lost_run", run.ID)
	ended, err := p.runs.LoseFamily(ctx, run.ID)
	if err != nil {
		return err
	}
	// Whom the write ended, not whom the period began with: a part made since is among them.
	for _, id := range append(ended, run.ID) {
		p.bury(id)
	}
	return nil
}

// asLost is the write that ends a run as one whose files are lost: errored, or refused where it
// waits, by the state the caller read; the write is guarded by it.
func (p *projectCatchUp) asLost(run model.Run, commit string) func(context.Context) error {
	return func(ctx context.Context) error {
		switch run.State {
		case model.RunStateQueued, model.RunStateRunning:
			wideevent.FromContext(ctx).UUID("catch_up.lost_run", run.ID)
			return p.runs.LoseFiles(ctx, run.ID)
		case model.RunStateWaiting:
			wideevent.FromContext(ctx).UUID("catch_up.lost_run", run.ID)
			return p.runs.LosePush(ctx, run.ID, commit)
		case model.RunStateFinished, model.RunStateCancelled: // over already
		}
		return nil
	}
}

// end writes a run's end and holds it for good, one that ended meanwhile too. It has the bound of
// a proof, on a context the leadership's end cancels.
func (p *projectCatchUp) end(ctx context.Context, run uuid.UUID, write func(context.Context) error) error {
	if p.over() {
		return nil
	}
	ctx, cancel := p.within(ctx, p.bounds.proof)
	defer cancel()
	if err := write(ctx); err != nil && !errors.Is(err, model.ErrConflict) {
		return err
	}
	p.bury(run)
	return nil
}

// packReader reads a kept push's body, one chunk of the record at a time, and holds it to the
// header's digest before it hands out the last one.
type packReader struct {
	ctx    context.Context //nolint:containedctx // the one replay it reads for
	record CatchUpRecord
	pack   model.PushedPack
	next   int
	chunk  bytes.Reader
	digest hash.Hash
	// failed is the record's failure to answer a chunk: the replay's refusal is then no proof.
	// damaged says that the chunks are not what the header names: the record has no push.
	failed  error
	damaged bool
}

func (p *packReader) Read(into []byte) (int, error) {
	if p.chunk.Len() == 0 {
		if p.next == p.pack.Chunks {
			return 0, io.EOF
		}
		body, err := p.record.PushedPackChunk(p.ctx, p.pack.ReceiveID, p.next)
		if err != nil {
			p.failed = err
			return 0, err
		}
		p.next++
		p.digest.Write(body)
		if p.next == p.pack.Chunks && [sha256.Size]byte(p.digest.Sum(nil)) != p.pack.SHA256 {
			p.damaged = true
			return 0, errors.New("the stored body is not the header's")
		}
		p.chunk.Reset(body)
	}
	return p.chunk.Read(into)
}
