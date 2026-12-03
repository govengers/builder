package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/urfave/cli/v3"
	"golang.org/x/sync/errgroup"

	"github.com/govengers/builder/internal/git"
	"github.com/govengers/builder/internal/push"
	"github.com/govengers/builder/internal/snapshot"
)

const (
	flagRef               = "ref"
	flagNoFollow          = "no-follow"
	flagCancelOnInterrupt = "cancel-on-interrupt"
)

// cleanupTimeout bounds the cancel the CLI sends after an interrupt or a failed push, on a
// context of its own because the verb's is usually the one that ended.
const cleanupTimeout = 10 * time.Second

// requestTimeout bounds the request of a run, which an interrupt does not cut short.
const requestTimeout = 30 * time.Second

// objectIDPattern is a full git object id, SHA-1 or SHA-256.
var objectIDPattern = regexp.MustCompile(`^[0-9a-f]{40}([0-9a-f]{24})?$`)

func (c *CLI) runCommand() *cli.Command {
	return &cli.Command{
		Name:      "run",
		Usage:     "snapshot the working tree, push it and follow the recipe's run to its verdict",
		ArgsUsage: "<recipe>",
		Flags: []cli.Flag{
			&cli.StringFlag{Name: flagRef, Usage: "judge this commit of the project's origin instead of the working tree; nothing is pushed"},
			&cli.BoolFlag{Name: flagNoFollow, Usage: "return once the run is requested and pushed"},
			&cli.BoolFlag{Name: flagCancelOnInterrupt, Usage: "cancel the run on Ctrl-C instead of leaving it running"},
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
	cli               *CLI
	api               API
	follower          LogFollower
	reporter          reporter
	settings          settings
	recipe            string
	ref               string
	noFollow          bool
	cancelOnInterrupt bool
	started           time.Time
	measured          durations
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
	return &runVerb{
		cli: c, api: api, follower: follower, reporter: c.reporterFor(command), settings: resolved,
		recipe: recipe, ref: command.String(flagRef), noFollow: command.Bool(flagNoFollow),
		cancelOnInterrupt: command.Bool(flagCancelOnInterrupt), started: started,
	}, nil
}

func (r *runVerb) execute(ctx context.Context) error {
	requested, err := r.submit(ctx)
	if err != nil {
		return err
	}
	if r.noFollow {
		r.reporter.detached(requested.Run.ID)
		return nil
	}
	return r.followToEnd(ctx, requested.Run.ID)
}

// submit requests the run and, without --ref, snapshots and pushes the working tree. The
// snapshot and the request run at once (B7); a run whose snapshot or push failed is cancelled,
// so it does not wait for a push that never comes.
func (r *runVerb) submit(ctx context.Context) (RequestedRun, error) {
	if r.ref != "" {
		return r.submitRef(ctx)
	}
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
	pushed, err := r.cli.options.PushSnapshot(ctx, r.cli.options.WorkingDirectory, taken, push.Target{
		ServerURL: r.settings.ServerURL, Project: r.settings.Project, RunID: requested.Run.ID, PushToken: requested.PushToken,
	})
	if err != nil {
		if err := r.recoverPush(ctx, requested, taken.Tree, err); err != nil {
			return RequestedRun{}, err
		}
	}
	r.measured.Push = new(time.Since(pushStarted))
	r.reporter.pushed(requested, pushed, *r.measured.Push)
	return requested, nil
}

func (r *runVerb) submitRef(ctx context.Context) (RequestedRun, error) {
	commit, err := resolveCommit(ctx, r.cli.options.WorkingDirectory, r.ref)
	if err != nil {
		return RequestedRun{}, err
	}
	requested, err := r.requestRun(ctx, RunRequest{Project: r.settings.Project, Recipe: r.recipe, Ref: commit})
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
		group     errgroup.Group // no shared cancel: a failed snapshot must not cut the request short
	)
	group.Go(recovering(func() error {
		snapshotStarted := time.Now()
		var err error
		taken, err = r.cli.options.TakeSnapshot(ctx, r.cli.options.WorkingDirectory)
		r.measured.Snapshot = new(time.Since(snapshotStarted))
		return err
	}))
	group.Go(recovering(func() error {
		var err error
		requested, err = r.requestRun(ctx, RunRequest{Project: r.settings.Project, Recipe: r.recipe})
		if err != nil {
			return fmt.Errorf("request a run of %s: %w", r.recipe, err)
		}
		return nil
	}))
	err := group.Wait()
	return taken, requested, err
}

// pushOutcome is what the server says about a push that failed on the CLI's side.
type pushOutcome int

const (
	// pushArrived: the run left waiting with the snapshot's tree; only the answer was lost, or a
	// retry was refused because the first attempt had created the ref (B66).
	pushArrived pushOutcome = iota
	// pushNotAccepted: the run is still waiting after every re-read.
	pushNotAccepted
	// pushUnknown: the server could not be read, or the run is in a state that says neither.
	pushUnknown
)

// recheckAttempts and the doubling recheck interval (Options.RecheckInterval, 1 s by default)
// give the server about 3 s to reconcile a push whose answer was lost.
const recheckAttempts = 3

// recoverPush decides what a failed push means. It goes on (nil) when the push arrived, cancels
// the run only when the server says it is still waiting, and otherwise leaves the run alone and
// says how to follow it: the run may have been accepted, and a cancel would throw it away.
func (r *runVerb) recoverPush(ctx context.Context, requested RequestedRun, tree string, failure error) error {
	if ctx.Err() != nil {
		return r.abandon(ctx, requested, failure) // the caller asked to stop
	}
	switch r.pushOutcome(ctx, requested.Run.ID, tree) {
	case pushArrived:
		return nil
	case pushNotAccepted:
		return r.abandon(ctx, requested, failure)
	case pushUnknown:
	}
	return fmt.Errorf("%w; the server may have the snapshot, so run %s is left as it is: follow it with %s", failure, requested.Run.ID, reattachCommand(requested.Run.ID))
}

// pushOutcome reads the run up to recheckAttempts times, with a doubling wait, while it is
// waiting or cannot be read. The tree decides, not the commit, which depends on the base (B68).
func (r *runVerb) pushOutcome(ctx context.Context, runID, tree string) pushOutcome {
	outcome := pushUnknown
	for attempt := range recheckAttempts {
		if attempt > 0 && !sleepFor(ctx, r.cli.options.RecheckInterval<<(attempt-1)) {
			return pushUnknown
		}
		run, err := r.api.Run(ctx, runID)
		switch {
		case err != nil:
			outcome = pushUnknown
		case run.State == RunStateWaiting:
			outcome = pushNotAccepted
		case run.Tree == tree:
			return pushArrived
		default:
			return pushUnknown
		}
	}
	return outcome
}

// sleepFor waits for duration and answers false when ctx ended first.
func sleepFor(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// requestRun asks for the run on a context an interrupt does not end: a request that went out
// must answer, so the CLI knows the run and can cancel or report it, instead of leaving a run
// nobody knows waiting for a push.
func (r *runVerb) requestRun(ctx context.Context, request RunRequest) (RequestedRun, error) {
	detached, stop := context.WithTimeout(context.WithoutCancel(ctx), requestTimeout)
	defer stop()
	return r.api.RequestRun(detached, request)
}

// abandon cancels a requested run whose snapshot or push failed and answers the failure. An
// interrupt is a cancellation the caller asked for; anything else is the CLI's failure.
func (r *runVerb) abandon(ctx context.Context, requested RequestedRun, failure error) error {
	if requested.Run.ID == "" {
		return failure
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

// followToEnd follows the log to the end frame and reports the outcome. An interrupt detaches,
// or with --cancel-on-interrupt cancels the run.
func (r *runVerb) followToEnd(ctx context.Context, runID string) error {
	end, err := followLog(ctx, r.follower, r.reporter, runID, 0)
	if err != nil && ctx.Err() != nil {
		return r.interrupted(ctx, runID)
	}
	if err != nil {
		return fmt.Errorf("follow run %s: %w; follow it again with: %s", runID, err, reattachCommand(runID))
	}
	run := runAfterEnd(ctx, r.api, runID, end)
	r.measured.Queue, r.measured.Run = stageDurations(run)
	r.measured.Total = time.Since(r.started)
	return report(r.reporter, run, r.measured)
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
