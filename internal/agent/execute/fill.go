package execute

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"time"

	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/containers"
	"github.com/govengers/builder/internal/model"
)

// errContainerFailed cuts the checkout of a sandbox whose network or container cannot be made.
var errContainerFailed = errors.New("execute: the sandbox's network or container cannot be made")

// span is the time of one call of the runtime.
type span struct{ from, to time.Time }

// beyond is how much of the spans lies after since: what they added to a wait that lasted until
// then.
func beyond(since time.Time, spans ...span) time.Duration {
	var added time.Duration
	for _, call := range spans {
		from := call.from
		if since.After(from) {
			from = since
		}
		added += max(call.to.Sub(from), 0)
	}
	return added
}

// written is what became of a sandbox's directory.
type written struct {
	err      error
	at       time.Time
	checkout *time.Duration // nil when the checkout failed
	cut      bool           // the checkout ended by errContainerFailed, so its failure says nothing of its own
}

// fill makes the sandbox's network and creates its container while its workspace is checked out
// and its inputs are placed: the create mounts the directories, not what is in them. It starts the
// container only after the write: at the start the runtime may make directories below /workspace,
// a mount target behind a link of the image's, which the checkout would meet. Nothing outlives the call. A network or create that fails cuts the checkout. A
// failed checkout cuts no call of the runtime, whose lost answer would leave something behind: the
// release removes what the calls made. The checkout's own failure is the one said.
//
// The stages (B99) lie inside claim one after the other, so `network` is what its call added after
// the workspace was written, and `container` that of the create plus the start.
func (e *Executor) fill(ctx context.Context, box *sandbox, assignment Assignment, stages *Stages) error {
	checking, cut := context.WithCancelCause(ctx)
	defer cut(nil)
	writing := e.goWrite(checking, box, assignment)
	made, err := e.connect(ctx, box, assignment)
	if err != nil {
		cut(errContainerFailed)
	}
	workspace := <-writing
	stages.Checkout = workspace.checkout
	if workspace.err != nil && !workspace.cut {
		if err != nil { // both failed of their own: the run names one, the event keeps the other
			wideevent.FromContext(ctx).Err("execute.sandbox_error", err)
		}
		return workspace.err
	}
	if made.network != (span{}) {
		stages.Network = new(beyond(workspace.at, made.network))
	}
	if err != nil {
		return err
	}
	started, err := e.startContainer(ctx, box, assignment.ID, stages)
	if err != nil {
		return containerFailed(err)
	}
	stages.Container = new(beyond(workspace.at, made.create) + started)
	return nil
}

// containerFailed is a create's or a start's failure at its step.
func containerFailed(err error) error {
	if errors.Is(err, containers.ErrImageHome) {
		return err // the image's fault on every host, as a missing one: no step
	}
	return failedAt(model.PreparationContainer, err)
}

// goWrite writes the sandbox's directory on a goroutine of its own; a panic is its failure.
func (e *Executor) goWrite(ctx context.Context, box *sandbox, assignment Assignment) <-chan written {
	done := make(chan written, 1)
	go func() {
		var result written
		defer func() {
			if recovered := recover(); recovered != nil {
				result.err = failedAt(model.PreparationCheckout, fmt.Errorf("check out the workspace: panic: %v", recovered))
			}
			// no other failure here is one the cut could have made
			result.cut = result.checkout == nil && errors.Is(context.Cause(ctx), errContainerFailed)
			result.at = time.Now()
			done <- result
		}()
		result.checkout, result.err = e.write(ctx, box, assignment)
	}()
	return done
}

// write checks the workspace out and places the job's inputs.
func (e *Executor) write(ctx context.Context, box *sandbox, assignment Assignment) (*time.Duration, error) {
	began := time.Now()
	if err := e.options.Checkout(ctx, assignment, filepath.Join(box.directory, workspaceDirectory)); err != nil {
		return nil, checkoutFailed(err)
	}
	checkout := timed(began)
	copied, err := placeInputs(filepath.Join(box.directory, inputsDirectory), assignment.Inputs)
	if copied > 0 && e.options.Emitter != nil { // a host that cannot link copies every input again
		wideevent.Begin(e.options.Emitter, "execute.inputs").Int64("execute.inputs_copied", int64(copied)).
			Int64("execute.inputs", int64(len(assignment.Inputs))).Success().Emit()
	}
	if errors.Is(err, ErrInputChanged) {
		// "the input is not the file its hash names: <name>"
		return checkout, failedAt(model.PreparationChangedInput, &SummaryError{Summary: err.Error(), Err: err})
	}
	if err != nil {
		return checkout, failedAt(model.PreparationInputs, fmt.Errorf("place the job's inputs: %w", err))
	}
	return checkout, nil
}

// connected is what connect made, each call's time once it succeeded.
type connected struct {
	network, create span
}

// connect makes the sandbox's network and creates its container on it.
func (e *Executor) connect(ctx context.Context, box *sandbox, assignment Assignment) (connected, error) {
	var made connected
	labels := e.labels(assignment)
	box.network = sandboxName(assignment.Sandbox)
	began := time.Now()
	if err := e.options.Runtime.CreateNetwork(ctx, box.network, labels); err != nil {
		return made, failedAt(model.PreparationNetwork, err)
	}
	made.network = span{began, time.Now()}
	spec := e.spec(assignment, box, labels)
	box.containerName = spec.Name
	began = time.Now()
	id, err := e.options.Runtime.CreateContainer(ctx, spec)
	if err != nil {
		return made, containerFailed(err)
	}
	box.container = id
	made.create = span{began, time.Now()}
	return made, nil
}
