package cli

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/urfave/cli/v3"
	"golang.org/x/sync/errgroup"

	"github.com/govengers/builder/internal/follow"
	"github.com/govengers/builder/internal/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/push"
	"github.com/govengers/builder/internal/snapshot"
)

const (
	flagRef               = "ref"
	flagNoFollow          = "no-follow"
	flagCancelOnInterrupt = "cancel-on-interrupt"
	flagFresh             = "fresh"
	flagFirst             = "first"
	flagLast              = "last"
	flagNoSupersede       = "no-supersede"
)

// cleanupTimeout bounds the cancel the CLI sends after an interrupt or a failed push, on a
// context of its own because the verb's is usually the one that ended.
const cleanupTimeout = 10 * time.Second

// objectIDPattern is a full git object id, SHA-1 or SHA-256.
var objectIDPattern = regexp.MustCompile(`^[0-9a-f]{40}([0-9a-f]{24})?$`)

func (c *CLI) runCommand() *cli.Command {
	return &cli.Command{
		Name:      "run",
		Usage:     "snapshot the working tree, push it and follow the recipe's run to its verdict",
		ArgsUsage: "<recipe>",
		Flags: []cli.Flag{
			&cli.StringFlag{Name: flagRef, Usage: "judge this commit instead of the working tree; pushed only when the server lacks it"},
			&cli.BoolFlag{Name: flagNoFollow, Usage: "return once the run is requested and pushed"},
			&cli.BoolFlag{Name: flagCancelOnInterrupt, Usage: "cancel the run on Ctrl-C instead of leaving it running"},
			&cli.BoolFlag{Name: flagNoSupersede, Usage: "keep the runs of this worktree and branch that have not started"},
			&cli.BoolFlag{Name: flagFresh, Usage: "execute the recipe even when an earlier green run of the same tree, recipe and image could answer it"},
			&cli.BoolFlag{Name: flagFirst, Usage: "go first among the project's waiting runs"},
			&cli.BoolFlag{Name: flagLast, Usage: "run only while no other work is on its way, also work requested later"},
		},
		Action: func(ctx context.Context, command *cli.Command) error {
			verb, err := c.newRunVerb(command)
			if err != nil {
				return err
			}
			return verb.execute(ctx)
		},
	}
}

// runVerb is one `builder run`.
type runVerb struct {
	cli      *CLI
	api      API
	follower LogFollower
	reporter reporter
	settings settings
	recipe   string
	ref      string
	// commit is what --ref named when the verb began: the only commit it ever pushes.
	commit            string
	noFollow          bool
	cancelOnInterrupt bool
	fresh             bool
	first             bool
	last              bool
	noSupersede       bool
	// line is where this verb works (B127), empty for a run that replaces none.
	line string
	// requestID names this verb's request of its run in every attempt and repeat (B131).
	requestID uuid.UUID
	// takeSnapshot answers what a run without --ref pushes: the working tree, or the commit of
	// a --ref the server lacks, and how long taking it took.
	takeSnapshot func(ctx context.Context) (snapshot.Snapshot, time.Duration, error)
	started      time.Time
	measured     durations
}

func (c *CLI) newRunVerb(command *cli.Command) (*runVerb, error) {
	started := time.Now()
	recipe, err := requireArgument(command, "recipe")
	if err != nil {
		return nil, err
	}
	resolved, api, err := c.connect(command)
	if err != nil {
		return nil, err
	}
	if resolved.Project == "" {
		return nil, fmt.Errorf("no project: pass --%s, set %s or name it in %s", flagProject, environmentProject, repositoryFileName)
	}
	follower, err := c.follower(resolved)
	if err != nil {
		return nil, err
	}
	requestID, err := newRequestID()
	if err != nil {
		return nil, err
	}
	takeWorkingTree := func(ctx context.Context) (snapshot.Snapshot, time.Duration, error) {
		began := time.Now()
		taken, err := c.options.TakeSnapshot(ctx, c.options.WorkingDirectory)
		return taken, time.Since(began), err
	}
	return &runVerb{
		cli: c, api: api, follower: follower, reporter: c.reporterFor(command), settings: resolved,
		recipe: recipe, ref: command.String(flagRef), noFollow: command.Bool(flagNoFollow),
		cancelOnInterrupt: command.Bool(flagCancelOnInterrupt), fresh: command.Bool(flagFresh), first: command.Bool(flagFirst), last: command.Bool(flagLast), noSupersede: command.Bool(flagNoSupersede), requestID: requestID, takeSnapshot: takeWorkingTree, started: started,
	}, nil
}

func newRequestID() (uuid.UUID, error) {
	requestID, err := uuid.NewV7()
	if err != nil {
		return uuid.Nil, fmt.Errorf("make a request id: %w", err)
	}
	return requestID, nil
}

func (r *runVerb) execute(ctx context.Context) error {
	requested, err := r.submit(ctx)
	if err != nil {
		return err
	}
	if ctx.Err() != nil {
		return r.interrupted(ctx, requested.Run.ID) // also with --no-follow, which leaves otherwise
	}
	if r.noFollow {
		return r.leave(ctx, requested.Run.ID)
	}
	return r.followToEnd(ctx, requested.Run.ID)
}

// leave ends the command without following the run. git was told a push landed also when a newer
// run replaced its run meanwhile, so a pushed run is read once: cancelled is said, and one that
// cannot be read is of unknown state, never said to go on (B142).
func (r *runVerb) leave(ctx context.Context, runID string) error {
	if r.ref == "" {
		run, read := r.readRun(ctx, runID)
		if !read {
			return fmt.Errorf("run %s was pushed, but its state is unknown, the server cannot be read; follow it with: %s", runID, reattachCommand(runID))
		}
		if run.State == RunStateCancelled {
			r.reporter.cancelled(run)
			return &verdictError{code: ExitCancelled}
		}
	}
	r.reporter.detached(runID)
	return nil
}

// submit requests the run and, without --ref, takes its snapshot and pushes it. The
// snapshot and the request run at once (B7); a run whose snapshot or push failed is cancelled,
// so it does not wait for a push that never comes.
func (r *runVerb) submit(ctx context.Context) (RequestedRun, error) {
	if r.ref != "" {
		return r.submitRef(ctx)
	}
	r.line = r.currentLine(ctx)
	taken, requested, err := r.snapshotWhileRequesting(ctx)
	if err == nil {
		err = ctx.Err() // an interrupt while the request was on its way
	}
	if err != nil {
		return RequestedRun{}, r.abandon(ctx, requested, err)
	}
	r.reporter.snapshotTaken(taken, *r.measured.Snapshot)
	r.reporter.requested(requested)
	pushStarted := time.Now()
	pushed, err := r.push(ctx, requested, taken, pushStarted)
	if err != nil {
		return RequestedRun{}, err
	}
	r.measured.Push = new(time.Since(pushStarted))
	r.reporter.pushed(requested, pushed, *r.measured.Push)
	return requested, nil
}

// currentLine is where this verb works, empty with --no-supersede. Where git does not tell, the
// CLI says why and sends none, so the run replaces nothing.
func (r *runVerb) currentLine(ctx context.Context) string {
	if r.noSupersede {
		return ""
	}
	line, err := r.cli.options.Line(ctx, r.cli.options.WorkingDirectory)
	if err != nil {
		r.reporter.noLine(err)
		return ""
	}
	return line
}

func (r *runVerb) submitRef(ctx context.Context) (RequestedRun, error) {
	commit, err := resolveCommit(ctx, r.cli.options.WorkingDirectory, r.ref)
	if err != nil {
		return RequestedRun{}, err
	}
	r.commit = commit
	requested, err := r.requestRun(ctx, RunRequest{Project: r.settings.Project, Recipe: r.recipe, Ref: commit, Fresh: r.fresh, First: r.first, Last: r.last})
	if err != nil {
		return RequestedRun{}, fmt.Errorf("request a run of %s for %s: %w", r.recipe, short(commit), err)
	}
	r.reporter.requested(requested)
	return requested, nil
}

func (r *runVerb) snapshotWhileRequesting(ctx context.Context) (snapshot.Snapshot, RequestedRun, error) {
	var (
		taken     snapshot.Snapshot
		requested RequestedRun
		untaken   error
		// unrequested is why the request failed, kept beside the snapshot's failure.
		unrequested error
		group       errgroup.Group // no shared cancel: a failed snapshot must not cut the request short
	)
	// a failed snapshot ends the request's wait for a server that gives no answer, as an
	// interrupt does (see requestRun)
	waiting, stopWaiting := context.WithCancel(ctx)
	defer stopWaiting()
	group.Go(recovering(func() error {
		var (
			took time.Duration
			err  error
		)
		taken, took, err = r.takeSnapshot(ctx)
		r.measured.Snapshot = &took
		if err != nil {
			untaken = err
			stopWaiting()
		}
		return err
	}))
	group.Go(recovering(func() error {
		var err error
		request := r.pushRunRequest()
		request.Searching = func(recovery time.Duration) {
			why := "interrupted"
			if ctx.Err() == nil {
				why = "the snapshot failed"
			}
			r.reporter.searching(why, true, recovery)
		}
		requested, err = r.requestRun(waiting, request)
		if err != nil {
			unrequested = fmt.Errorf("request a run of %s: %w", r.recipe, err)
		}
		return unrequested
	}))
	err := group.Wait()
	if errors.Is(unrequested, errRunLeft) {
		return taken, requested, errors.Join(untaken, unrequested)
	}
	return taken, requested, cmp.Or(untaken, err) // the request may have failed because of it
}

// recoveryReadTimeout bounds the one read of a run whose push failed.
const recoveryReadTimeout = 5 * time.Second

// pushBudget is how long the CLI tries to push one snapshot: the server's own bound of one push
// (design B66), so a collection's window that ends within it is waited out (B117).
const pushBudget = 30 * time.Minute

// pushRunRequest is the request of a run the working tree is pushed to.
func (r *runVerb) pushRunRequest() RunRequest {
	return RunRequest{Project: r.settings.Project, Recipe: r.recipe, Fresh: r.fresh, First: r.first, Last: r.last, Line: r.line}
}

// push pushes the snapshot and decides what a failed push means. A push refused for its token
// asks for the run once more: an attempt of the request that reached the server after the
// answered one replaced the token (B131), and the repeat answers the same run with a new one. A
// push the server's object collection refused is tried again once its window ended, while that
// lies within the push's budget from began; beyond it the CLI stops with ExitMaintenance and
// leaves the run, which the server ends errored with that time (B117).
func (r *runVerb) push(ctx context.Context, requested RequestedRun, taken snapshot.Snapshot, began time.Time) (string, error) {
	askedAgain := false
	for {
		attempt := &pushAttempt{began: time.Now()}
		target := r.pushTarget(requested, attempt)
		pushed, err := r.cli.options.PushSnapshot(ctx, r.cli.options.WorkingDirectory, taken, target)
		if err == nil {
			return pushed, nil
		}
		if errors.Is(err, push.ErrTokenRefused) && !askedAgain && ctx.Err() == nil {
			askedAgain = true
			if token, renewed := r.renewPushToken(ctx, requested.Run.ID); renewed {
				requested.PushToken = token
				continue
			}
		}
		until, err := r.recoverPush(ctx, requested, taken.Tree, attempt, err)
		if err != nil || until.IsZero() {
			return pushed, err
		}
		if until.After(began.Add(pushBudget)) {
			return "", &maintenanceError{until: until}
		}
		r.reporter.maintenance(until)
		if err := waitUntil(ctx, until); err != nil {
			return "", r.abandon(ctx, requested, err)
		}
	}
}

// pushAttempt is one push of the snapshot: when it began, and the run as the push last found it
// settled, nil while it did not.
type pushAttempt struct {
	began time.Time
	seen  *Run
}

// pushTarget is where attempt pushes to, and what the push asks and says meanwhile: it is settled
// once the run left waiting, or once the server's object collection refused it.
func (r *runVerb) pushTarget(requested RequestedRun, attempt *pushAttempt) push.Target {
	return push.Target{
		ServerURL: r.settings.ServerURL, Project: r.settings.Project, RunID: requested.Run.ID, PushToken: requested.PushToken,
		Settled: func(ctx context.Context) bool {
			run, read := r.readRun(ctx, requested.Run.ID)
			if !read || (run.State == RunStateWaiting && !refusedSince(run, attempt.began)) {
				return false
			}
			attempt.seen = &run
			return true
		},
		Waiting: r.reporter.pushFailing, Trust: r.settings.trust,
	}
}

// renewPushToken repeats the run's request and answers the new push token, when the server
// answered with the same run still waiting for its push.
func (r *runVerb) renewPushToken(ctx context.Context, runID string) (string, bool) {
	// alone: a second request would replace the token this one answers
	request := r.pushRunRequest()
	request.Alone = true
	repeated, err := r.requestRun(ctx, request)
	if err != nil || repeated.Run.ID != runID || repeated.PushToken == "" {
		return "", false
	}
	return repeated.PushToken, true
}

// recoverPush decides what a push that failed at attempt means (B66). It goes on (nil) when the
// run left waiting with the snapshot's tree: only the push's answer was lost. It answers the end
// of the collection's window that refused the push since attempt (B117): git may report the
// server's 503 only as a broken connection, so the run's record decides. It cancels the run only
// when no pack can have reached the server, or on the caller's interrupt. Anything else is
// ambiguous, and a cancel could throw away a run the server accepted: the run is left alone, the
// server's own deadline ends one that never got its push, and the caller learns how to follow it.
func (r *runVerb) recoverPush(ctx context.Context, requested RequestedRun, tree string, attempt *pushAttempt, failure error) (time.Time, error) {
	// a cancellation is for good: one seen while the push waited needs no read that may fail now
	if attempt.seen != nil && attempt.seen.State == RunStateCancelled {
		r.reporter.cancelled(*attempt.seen)
		return time.Time{}, &verdictError{code: ExitCancelled}
	}
	if ctx.Err() != nil || errors.Is(failure, push.ErrNotSent) {
		return time.Time{}, r.abandon(ctx, requested, failure)
	}
	run, read := r.readRun(ctx, requested.Run.ID)
	if !read && attempt.seen != nil {
		run, read = *attempt.seen, true // what was known a moment ago is not forgotten for a read that failed
	}
	switch {
	case read && run.State == RunStateCancelled: // a newer run replaced it, or someone cancelled it
		r.reporter.cancelled(run)
		return time.Time{}, &verdictError{code: ExitCancelled}
	case read && run.State != RunStateWaiting && run.Tree == tree:
		return time.Time{}, nil
	case read && refusedSince(run, attempt.began):
		return *run.MaintenanceUntil, nil
	}
	return time.Time{}, fmt.Errorf("%w; the server may have the snapshot, so run %s is left as it is: follow it with %s", failure, requested.Run.ID, reattachCommand(requested.Run.ID))
}

// refusedSince says whether the server's object collection refused a push of the waiting run
// since the time: the window's end it recorded lies after it (B117).
func refusedSince(run Run, since time.Time) bool {
	return run.State == RunStateWaiting && run.MaintenanceUntil != nil && run.MaintenanceUntil.After(since)
}

// readRun reads the run of a failed push once. Its push arrived when the run left waiting with
// the snapshot's tree; the tree decides, not the commit, which depends on the base (B68).
func (r *runVerb) readRun(ctx context.Context, runID string) (Run, bool) {
	readContext, stop := context.WithTimeout(ctx, recoveryReadTimeout)
	defer stop()
	run, err := r.api.Run(readContext, runID)
	return run, err == nil
}

// waitUntil waits until the time, or until ctx ends.
func waitUntil(ctx context.Context, until time.Time) error {
	timer := time.NewTimer(time.Until(until))
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// requestRun asks for the run. An interrupt cuts no request on its way: one that went out must
// answer, so the CLI knows the run and can cancel or report it, instead of leaving a run nobody
// knows waiting for a push. It ends the wait for a server that cannot have made the run.
func (r *runVerb) requestRun(ctx context.Context, request RunRequest) (RequestedRun, error) {
	request.RequestID, request.FinishAttempts = r.requestID, true
	request.Lost, request.Back = r.reporter.requestFailing, r.reporter.serverAnswers
	if request.Searching == nil {
		cancels := r.ref == "" || r.cancelOnInterrupt
		request.Searching = func(recovery time.Duration) { r.reporter.searching("interrupted", cancels, recovery) }
	}
	return r.api.RequestRun(ctx, request)
}

// abandon cancels a requested run whose snapshot or push failed and answers the failure. An
// interrupt is a cancellation the caller asked for; anything else is the CLI's failure.
func (r *runVerb) abandon(ctx context.Context, requested RequestedRun, failure error) error {
	if requested.Run.ID == "" {
		return failure
	}
	// a run that is cancelled already (a newer one replaced it) is the answer, not a failure
	if run, read := r.readRun(context.WithoutCancel(ctx), requested.Run.ID); read && run.State == RunStateCancelled {
		r.reporter.cancelled(run)
		return &verdictError{code: ExitCancelled}
	}
	cancelled, err := r.cancel(ctx, requested.Run.ID)
	if err != nil {
		return errors.Join(failure, fmt.Errorf("cancel run %s: %w", requested.Run.ID, err))
	}
	if ctx.Err() != nil {
		r.reporter.cancelled(cancelled)
		return &verdictError{code: ExitCancelled}
	}
	return fmt.Errorf("%w (run %s was cancelled)", failure, requested.Run.ID)
}

func (r *runVerb) cancel(ctx context.Context, runID string) (Run, error) {
	cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer stop()
	return r.api.CancelRun(cleanup, runID)
}

// followToEnd follows the log to the end frame and reports the outcome. A run with --ref whose
// commit the server lacks is followed by a run that pushes it. An interrupt detaches, or with
// --cancel-on-interrupt cancels the run.
func (r *runVerb) followToEnd(ctx context.Context, runID string) error {
	stopTelling := r.tellAwaited(ctx, runID)
	stop := sayFirstFailure(ctx, r.api, r.reporter, runID)
	end, err := followLog(ctx, r.follower, r.reporter, runID, 0)
	stopTelling()
	stop()
	if err != nil && ctx.Err() != nil {
		return r.interrupted(ctx, runID)
	}
	if err != nil {
		return fmt.Errorf("follow run %s: %w; follow it again with: %s", runID, err, reattachCommand(runID))
	}
	run, unread := r.endedRun(ctx, runID, end)
	r.measured.Queue, r.measured.Run = stageDurations(run)
	r.measured.Total = time.Since(r.started)
	if r.lacksCommit(run) {
		pushed, err := r.pushCommit(ctx, run)
		if pushed || err != nil {
			return err
		}
	}
	return report(r.reporter, run, partsOfEnded(ctx, r.api, r.reporter, run, unread), r.measured)
}

// awaitGrace is how long a followed run with --ref may wait for its commit unsaid.
const awaitGrace = 5 * time.Second

// tellAwaited watches a followed run with --ref beside its following and says once that it waits
// for its commit, and since when, and once why a fetch of the origin failed, so a wait is not
// silent (B113). It ends once the run waits no more; the returned function ends it and waits.
func (r *runVerb) tellAwaited(ctx context.Context, runID string) (stop func()) {
	if r.ref == "" {
		return func() {}
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer cancel()                   // the watch's subscription ends with the watching
		defer func() { _ = recover() }() // what is said here is never the run's outcome
		r.sayAwaited(ctx, runID)
	}()
	return func() {
		cancel()
		<-done
	}
}

// sayAwaited is tellAwaited's watching: the server pushes the run whenever it changes (B1). A
// watch that fails says nothing.
func (r *runVerb) sayAwaited(ctx context.Context, runID string) {
	watched, err := r.api.WatchRun(ctx, runID)
	if err != nil {
		return
	}
	grace := time.NewTimer(cmp.Or(r.cli.options.AwaitGrace, awaitGrace))
	defer grace.Stop()
	var latest *Run
	due, told, toldFailure := false, false, false
	for {
		select {
		case <-ctx.Done():
			return
		case <-grace.C:
			due = true
		case run, open := <-watched:
			if !open || run.WaitingFor != string(model.WaitingForCommit) {
				return
			}
			latest = &run
		}
		if due && latest != nil && (!told || (!toldFailure && latest.WaitingFailure != "")) {
			r.reporter.awaiting(*latest)
			told, toldFailure = true, latest.WaitingFailure != ""
		}
	}
}

func (r *runVerb) interrupted(ctx context.Context, runID string) error {
	if !r.cancelOnInterrupt {
		r.reporter.detached(runID)
		return &verdictError{code: ExitFailure}
	}
	cancelled, err := r.cancel(ctx, runID)
	if err != nil {
		return fmt.Errorf("cancel run %s: %w", runID, err)
	}
	r.reporter.cancelled(cancelled)
	return &verdictError{code: ExitCancelled}
}

// endedRun is runAfterEnd. An errored run with --ref is read once more when the read failed,
// since only its summary says whether the commit is to be pushed. A second failure is said, and
// the end frame's outcome stands (B72).
func (r *runVerb) endedRun(ctx context.Context, runID string, end follow.End) (Run, error) {
	run, err := runAfterEnd(ctx, r.api, runID, end)
	if err == nil || r.ref == "" || run.Verdict != VerdictErrored {
		return run, err
	}
	run, err = runAfterEnd(ctx, r.api, runID, end)
	if err != nil {
		r.reporter.refNotPushed(r.ref, fmt.Errorf("run %s could not be read, so nothing was pushed: %w", runID, err))
	}
	return run, err
}

// lacksCommit says whether the run with --ref ended because the server does not have the
// commit (B69).
func (r *runVerb) lacksCommit(run Run) bool {
	return r.ref != "" && run.Verdict == VerdictErrored && run.Tree == "" && model.LacksCommit(run.Summary)
}

// pushCommit is the verb once more, as another run the snapshot of --ref's commit is pushed to,
// with a request id of its own (B131). It answers false when the repository here has no such
// commit or cannot push it: the run that lacked it then stands. Only the commit resolved when
// the verb began is pushed, so a server that names another one gets nothing.
func (r *runVerb) pushCommit(ctx context.Context, lacking Run) (bool, error) {
	if lacking.Commit != r.commit {
		return false, fmt.Errorf("run %s names commit %q, not %s of --ref %s; nothing was pushed", lacking.ID, lacking.Commit, r.commit, r.ref)
	}
	taken, took, ok := r.takeCommit(ctx)
	if !ok {
		return false, nil
	}
	requestID, err := newRequestID()
	if err != nil {
		return false, err
	}
	r.reporter.pushingRef(lacking)
	// what is pushed now is the ref's commit, not this worktree's work: it replaces nothing
	r.requestID, r.ref, r.measured, r.noSupersede = requestID, "", durations{}, true
	r.takeSnapshot = func(context.Context) (snapshot.Snapshot, time.Duration, error) { return taken, took, nil }
	return true, r.execute(ctx)
}

// takeCommit snapshots the commit of --ref and answers how long that took. It answers false when
// the repository lacks the commit, silently, or cannot push it, said on standard error.
func (r *runVerb) takeCommit(ctx context.Context) (snapshot.Snapshot, time.Duration, bool) {
	began := time.Now()
	taken, err := r.cli.options.SnapshotCommit(ctx, r.cli.options.WorkingDirectory, r.commit)
	took := time.Since(began)
	if err != nil && !errors.Is(err, snapshot.ErrNoCommit) && ctx.Err() == nil {
		r.reporter.refNotPushed(r.ref, err)
	}
	return taken, took, err == nil
}

// resolveCommit answers the full commit id of ref: a revision the repository in directory knows
// (a branch, a short id, HEAD), or a full commit id as it is.
func resolveCommit(ctx context.Context, directory, ref string) (string, error) {
	output, err := git.Run(ctx, git.Invocation{
		Directory:   directory,
		Arguments:   []string{"rev-parse", "--verify", "--quiet", "--end-of-options", ref + "^{commit}"},
		Environment: git.WithoutRepositoryOverrides(os.Environ()),
	})
	if err == nil {
		return strings.TrimSpace(string(output)), nil
	}
	if objectIDPattern.MatchString(ref) {
		return ref, nil
	}
	return "", fmt.Errorf("--ref %s is neither a commit of the repository here nor a full commit id", ref)
}

func recovering(work func() error) func() error {
	return func() (err error) {
		defer func() {
			if recovered := recover(); recovered != nil {
				err = fmt.Errorf("panic: %v", recovered)
			}
		}()
		return work()
	}
}
