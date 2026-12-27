package agent

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/runs"
	"github.com/govengers/builder/internal/datadir"
	"github.com/govengers/builder/internal/model"
)

// SlowSender makes host call sending before it writes each frame, as a slow connection would.
func SlowSender(host *Host, sending func()) { host.sending = sending }

// RoomForImages makes the host's volume read as having room for every pull.
func RoomForImages(host *Host) {
	host.freeBytes = func(string) (int64, error) { return 1 << 40, nil }
}

// FailUnlocks makes the agent's release of its data directory's lock answer err, after the real
// release: the tests of a release that failed.
func FailUnlocks(a *Agent, err error) {
	a.release = func(lock *datadir.Held) error {
		_ = lock.Unlock()
		return err
	}
}

// JobView is what an assignment's kind makes of its sandbox's job.
type JobView struct {
	Command     []string
	Environment []string
	Directory   string
	Timeout     time.Duration
	Inputs      []execute.Input
	Modes       []fs.FileMode     // of the placed inputs, in their order
	Unprepared  *model.Unprepared // of a refused job
}

// JobOf is the job executions build for assign, or the outcome it ends with before anything runs;
// the job's host-side work is ended at once.
func JobOf(e Executions, assign protocol.Assign) (JobView, *protocol.Outcome) {
	made, refused := e.(*executions).jobOf(context.Background(), assign)
	if refused != nil {
		return JobView{Unprepared: made.unprepared}, refused
	}
	defer made.done()
	return JobView{Command: made.command, Environment: made.environment, Directory: made.directory, Timeout: made.timeout, Inputs: made.inputs}, nil
}

// UnitResults are a unit's results from its execution's result and its stream.
var UnitResults = unitResults

// BuildResultsOf are a build's results from its execution's result, as executions take them.
func BuildResultsOf(ctx context.Context, e Executions, build uuid.UUID, result *execute.Result, candidates ...string) (json.RawMessage, *protocol.Outcome) {
	return e.(*executions).buildResults(ctx, build, candidates, result)
}

// SizeOf names a bound of bytes as its setting does.
var SizeOf = sizeOf

// TransferFault names why a test binary did not move.
var TransferFault = transferFault

// PartFiles runs a part's job around result: the job of assign, then what it makes of the
// execution's result.
func PartFiles(ctx context.Context, e Executions, assign protocol.Assign, result execute.Result) (JobView, *protocol.Outcome) {
	made, refused := e.(*executions).jobOf(ctx, assign)
	if refused != nil {
		return JobView{}, refused
	}
	defer made.done()
	view := JobView{Inputs: made.inputs}
	for _, input := range made.inputs {
		content, err := os.ReadFile(input.Path)
		if err != nil {
			return view, &protocol.Outcome{Summary: err.Error()}
		}
		view.Command = append(view.Command, input.Name+"="+string(content))
		information, err := os.Stat(input.Path)
		if err != nil {
			return view, &protocol.Outcome{Summary: err.Error()}
		}
		view.Modes = append(view.Modes, information.Mode().Perm())
	}
	_, outcome := made.results(ctx, &result)
	return view, outcome
}

// ResultsOf takes the results of assign's job, begun at began, from result, as Execute does.
func ResultsOf(ctx context.Context, e Executions, began time.Time, assign protocol.Assign, result execute.Result) *protocol.Outcome {
	made, refused := e.(*executions).jobOf(ctx, assign)
	if refused != nil {
		return refused
	}
	defer made.done()
	_, failed := resultsOf(ctx, assignedAt(began, assign), made, &result)
	return failed
}

// UntilPassed is the fetch's retry.
var UntilPassed = untilPassed

// RestoreUnder is a host's restore under sayer, what a start does with its machine before the
// socket's first hello.
func RestoreUnder(ctx context.Context, emitter wideevent.Emitter, sayer drainSayer, machine *runs.Machine) (<-chan struct{}, error) {
	host := &Host{options: HostOptions{Emitter: emitter}}
	return host.restore(ctx, sayer, machine)
}

// Staged is the job of assign while its host-side work goes on: done ends it.
func Staged(ctx context.Context, e Executions, assign protocol.Assign) (inputs []execute.Input, done func(), refused *protocol.Outcome) {
	made, refused := e.(*executions).jobOf(ctx, assign)
	if refused != nil {
		return nil, nil, refused
	}
	return made.inputs, made.done, nil
}

// FailLinks makes e run on a filesystem that does not link.
func FailLinks(e Executions) {
	e.(*executions).link = func(string, string) error { return errors.New("cross-device link") }
}

// Conclude is what Execute says on its event when it ends.
var Conclude = conclude
