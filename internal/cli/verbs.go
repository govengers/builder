package cli

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/urfave/cli/v3"

	"github.com/govengers/builder/internal/follow"
	"github.com/govengers/builder/internal/netfail"
	"github.com/govengers/builder/internal/patience"
)

const (
	flagOffset  = "offset"
	flagSource  = "source"
	flagPart    = "part"
	flagState   = "state"
	flagUnit    = "unit"
	flagBuild   = "build"
	flagAttempt = "attempt"
)

func (c *CLI) logCommand() *cli.Command {
	return &cli.Command{
		Name:      "log",
		Usage:     "follow a run's log from its start (or --offset) to its verdict",
		ArgsUsage: "<run>",
		Flags: []cli.Flag{
			&cli.Int64Flag{Name: flagOffset, Usage: "start at this byte of the log"},
			&cli.BoolFlag{Name: flagSource, Usage: "of a run answered from the record, the log of the run that answered it"},
			&cli.StringFlag{Name: flagPart, Usage: "of a split run, the log of one part: <name> or <name>/<shard>"},
			&cli.StringFlag{Name: flagUnit, Usage: "of a units run, the log of one unit: its import path or directory"},
			&cli.IntFlag{Name: flagAttempt, Usage: "with --unit, the attempt; the newest without"},
			&cli.BoolFlag{Name: flagBuild, Usage: "of a units run, the whole log of its build"},
		},
		Action: func(ctx context.Context, command *cli.Command) error {
			runID, err := requireArgument(command, "run id")
			if err != nil {
				return err
			}
			offset := command.Int64(flagOffset)
			if offset < 0 {
				return fmt.Errorf("--%s %d is negative", flagOffset, offset)
			}
			unit, err := logUnit(command)
			if err != nil {
				return err
			}
			resolved, api, err := c.connect(command)
			if err != nil {
				return err
			}
			follower, err := c.unitFollower(resolved, unit)
			if err != nil {
				return err
			}
			verb := logVerb{api: api, follower: follower, reporter: c.reporterFor(command), limits: c.options.Lookups, again: askedCommand(runID, command), trust: resolved.trust}
			if runID, err = verb.target(ctx, command, runID); err != nil {
				return err
			}
			if unit != (follow.Unit{}) {
				return verb.followUnit(ctx, runID, unit.Name, offset)
			}
			return verb.follow(ctx, runID, offset)
		},
	}
}

// askedCommand is `builder log` of runID with the selectors it was given.
func askedCommand(runID string, command *cli.Command) string {
	asked := reattachCommand(runID)
	if command.IsSet(flagPart) {
		asked += " --" + flagPart + " " + command.String(flagPart)
	}
	if command.Bool(flagSource) {
		asked += " --" + flagSource
	}
	if command.IsSet(flagUnit) {
		asked += " --" + flagUnit + " " + command.String(flagUnit)
	}
	if command.IsSet(flagAttempt) {
		asked += " --" + flagAttempt + " " + strconv.Itoa(command.Int(flagAttempt))
	}
	if command.Bool(flagBuild) {
		asked += " --" + flagBuild
	}
	return asked
}

// logUnit is the unit --unit and --attempt name, or the build of --build; the zero unit is the
// run's log.
func logUnit(command *cli.Command) (follow.Unit, error) {
	unit := follow.Unit{Name: command.String(flagUnit), Attempt: command.Int(flagAttempt), Build: command.Bool(flagBuild)}
	if unit.Build && command.IsSet(flagUnit) {
		return follow.Unit{}, fmt.Errorf("--%s is the build's log, --%s one unit's: one of them", flagBuild, flagUnit)
	}
	if command.IsSet(flagUnit) && unit.Name == "" {
		return follow.Unit{}, fmt.Errorf("--%s names no unit", flagUnit)
	}
	if command.IsSet(flagAttempt) && (unit.Name == "" || unit.Attempt < 1) {
		return follow.Unit{}, fmt.Errorf("--%s is 1 or more, of the unit --%s names", flagAttempt, flagUnit)
	}
	return unit, nil
}

// target is the run whose log is asked for: runID, with --part its part and with --source the run
// that answered it.
func (l logVerb) target(ctx context.Context, command *cli.Command, runID string) (string, error) {
	var err error
	if command.IsSet(flagPart) {
		if runID, err = l.part(ctx, runID, command.String(flagPart)); err != nil {
			return "", err
		}
	}
	if command.Bool(flagSource) {
		return l.source(ctx, runID)
	}
	return runID, nil
}

// logVerb is one `builder log`.
type logVerb struct {
	api      API
	follower LogFollower
	reporter reporter
	limits   patience.Limits
	again    string // the command as asked for, for a lookup that gives up
	trust    *netfail.Trust
}

// source answers the run that answered runID from the record (design B74).
func (l logVerb) source(ctx context.Context, runID string) (string, error) {
	var run Run
	err := l.lookUp(ctx, runID, func(ctx context.Context) (err error) {
		run, err = beside(ctx, func(ctx context.Context) (Run, error) { return l.api.Run(ctx, runID) })
		return err
	})
	if err != nil {
		return "", fmt.Errorf("read run %s: %w%s", runID, err, l.followAgain(err))
	}
	if run.SourceRun == "" {
		return "", fmt.Errorf("run %s was not answered from the record; its own log is: %s", runID, reattachCommand(runID))
	}
	return run.SourceRun, nil
}

// follow writes the log, then the summary; its durations are the run's own.
func (l logVerb) follow(ctx context.Context, runID string, offset int64) error {
	stop := sayFirstFailure(ctx, l.api, l.reporter, runID)
	end, err := followLog(ctx, l.follower, l.reporter, runID, offset)
	stop()
	if err != nil && ctx.Err() != nil {
		l.reporter.detached(runID)
		return &verdictError{code: ExitFailure}
	}
	if err != nil {
		return fmt.Errorf("follow run %s: %w; follow it again with: %s", runID, err, reattachCommand(runID))
	}
	run, unread := runAfterEnd(ctx, l.api, runID, end) // the end frame says all the verdict needs
	measured := durations{}
	measured.Queue, measured.Run = stageDurations(run)
	measured.Total = runTotal(run)
	return report(l.reporter, run, partsOfEnded(ctx, l.api, l.reporter, run, unread), measured)
}

// followUnit writes a unit's log, then how the attempt ended, which decides the exit code.
func (l logVerb) followUnit(ctx context.Context, runID, unit string, offset int64) error {
	end, err := followLog(ctx, l.follower, l.reporter, runID, offset)
	if err != nil && ctx.Err() != nil {
		l.reporter.detached(runID)
		return &verdictError{code: ExitFailure}
	}
	if err != nil {
		return fmt.Errorf("follow unit %s of run %s: %w; follow it again with: %s", unit, runID, err, l.again)
	}
	exit := exitCodeOf(Run{State: RunState(end.State), Verdict: Verdict(end.Verdict), TimedOut: end.TimedOut})
	l.reporter.unitEnded(runID, unit, end, exit)
	if exit != ExitGreen {
		return &verdictError{code: exit}
	}
	return nil
}

func (c *CLI) runsCommand() *cli.Command {
	return &cli.Command{
		Name:  "runs",
		Usage: "list the newest runs, of the project and in the state if given",
		Flags: []cli.Flag{
			&cli.StringFlag{Name: flagState, Usage: "only runs in this state: waiting, queued, running, finished or cancelled"},
		},
		Action: func(ctx context.Context, command *cli.Command) error {
			state := RunState(command.String(flagState))
			if state != "" && !slices.Contains(runStates(), state) {
				return fmt.Errorf("--%s %s is not one of waiting, queued, running, finished, cancelled", flagState, state)
			}
			resolved, api, err := c.connect(command)
			if err != nil {
				return err
			}
			runs, err := api.Runs(ctx, RunFilter{Project: resolved.Project, State: state})
			if err != nil {
				return fmt.Errorf("list runs: %w", err)
			}
			output := c.reporterFor(command)
			for _, run := range runs {
				output.listed(run)
			}
			return nil
		},
	}
}

func runStates() []RunState {
	return []RunState{RunStateWaiting, RunStateQueued, RunStateRunning, RunStateFinished, RunStateCancelled}
}

func (c *CLI) cancelCommand() *cli.Command {
	return &cli.Command{
		Name:      "cancel",
		Usage:     "cancel a waiting, queued or running run",
		ArgsUsage: "<run>",
		Action: func(ctx context.Context, command *cli.Command) error {
			runID, err := requireArgument(command, "run id")
			if err != nil {
				return err
			}
			_, api, err := c.connect(command)
			if err != nil {
				return err
			}
			run, err := api.CancelRun(ctx, runID)
			if err != nil {
				return fmt.Errorf("cancel run %s: %w", runID, err)
			}
			c.reporterFor(command).cancelled(run)
			return nil
		},
	}
}

// sayFirstFailure says a units run's first failure while its log is followed, as soon as the
// run names it (B124), until stop, which waits for it. Nothing is said when it cannot be read:
// the summary after the log says it too.
func sayFirstFailure(ctx context.Context, runs API, output reporter, runID string) (stop func()) {
	watching, cancel := context.WithCancel(ctx)
	told := make(chan struct{})
	go func() {
		defer close(told)
		if failure, err := runs.FirstFailure(watching, runID); err == nil && failure != nil {
			output.firstFailure(runID, *failure)
		}
	}()
	return func() {
		cancel()
		<-told
	}
}

// followLog writes the run's log through the reporter and answers the end frame.
func followLog(ctx context.Context, follower LogFollower, output reporter, runID string, offset int64) (follow.End, error) {
	log := output.log(runID)
	end, err := follower.Follow(ctx, runID, offset, log, follow.Events{
		Connected: func(offset int64, attempt int) { output.following(runID, offset, attempt) },
		Lost:      func(cause error, patience time.Duration) { output.serverLost(runID, cause, patience) },
		Back:      func(offset int64, attempt int) { output.serverBack(runID, offset, attempt) },
	})
	if closeError := log.Close(); closeError != nil && err == nil {
		err = closeError
	}
	return end, err
}

// runAfterEnd is the run as the end frame left it, with its times from the API. The end frame
// decides state, verdict and exit code (B72). A failed read is answered with the run as the end
// frame alone knows it: its times, commit and summary are then missing.
func runAfterEnd(ctx context.Context, api API, runID string, end follow.End) (Run, error) {
	run, err := api.Run(ctx, runID)
	if err != nil {
		run = Run{ID: runID}
	}
	run.State, run.Verdict, run.ExitCode, run.TimedOut = RunState(end.State), Verdict(end.Verdict), end.ExitCode, end.TimedOut
	return run, err
}

// stageDurations are the time a run waited for a sandbox and the time it ran (or ran until it
// was cancelled); nil where the run did not reach the stage.
func stageDurations(run Run) (queue, running *time.Duration) {
	stopped := run.FinishedAt
	if stopped == nil {
		stopped = run.CancelledAt
	}
	if run.QueuedAt != nil && run.StartedAt != nil {
		queue = new(run.StartedAt.Sub(*run.QueuedAt))
	}
	if run.StartedAt != nil && stopped != nil {
		running = new(stopped.Sub(*run.StartedAt))
	}
	return queue, running
}

// runTotal is the time from a run's request to its end, or zero when the times are unknown.
func runTotal(run Run) time.Duration {
	stopped := run.FinishedAt
	if stopped == nil {
		stopped = run.CancelledAt
	}
	if stopped == nil || run.CreatedAt.IsZero() {
		return 0
	}
	return stopped.Sub(run.CreatedAt)
}

// report writes the outcome of a followed run and ends the verb with its exit code.
func report(output reporter, run Run, parts []Run, measured durations) error {
	exit := exitCodeOf(run)
	output.ended(runOutcome{Run: run, Parts: parts, Exit: exit, Durations: measured})
	if exit != ExitGreen {
		return &verdictError{code: exit}
	}
	return nil
}
