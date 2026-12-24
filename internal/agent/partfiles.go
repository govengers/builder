package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/agent/hostshare"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// declaredOutputsEntries bounds the entries the walk for a part's declared outputs lists (B140).
const declaredOutputsEntries = 10_000

// inputsAtOnce bounds the inputs of a part that are fetched side by side.
const inputsAtOnce = 4

// withPartFiles is a command's job with the files of a split run's part (B140): the inputs of a
// follower (B168) or the closing part, fetched by their sha256 before the job, and a part's declared outputs, taken from its
// workspace and put through the server after it, before its finished. The files on the host go
// with the job.
func (e *executions) withPartFiles(ctx context.Context, assign protocol.Assign, command job) (job, *protocol.Outcome) {
	if len(assign.Inputs) == 0 && len(assign.Outputs) == 0 {
		return command, nil
	}
	refuse := func(summary string) (job, *protocol.Outcome) {
		_ = e.executor.RemoveFiles(assign.Assignment) // what is left is the next start's (RemoveOrphanLogs)
		return job{}, &protocol.Outcome{Verdict: string(model.VerdictErrored), Summary: model.SummaryLine(summary)}
	}
	if e.files == nil {
		return refuse("the agent cannot move files between agents")
	}
	directory, err := e.executor.FilesDirectory(assign.Assignment)
	if err != nil {
		made, refused := refuse("the part's files could not be placed")
		made.unprepared = &model.Unprepared{Stage: model.PreparationDirectory}
		return made, refused
	}
	inputs, missing, err := e.fetchInputs(ctx, assign, directory)
	if missing != "" {
		made, refused := refuse("the input " + missing + " could not be fetched")
		made.unprepared = unfetched(ctx, err)
		return made, refused
	}
	command.inputs = append(command.inputs, inputs...)
	if len(assign.Outputs) > 0 {
		command.results = func(ctx context.Context, result *execute.Result) (json.RawMessage, *protocol.Outcome) {
			return nil, e.putOutputs(ctx, assign, *result, filepath.Join(directory, "outputs"))
		}
	}
	command.done = func() { _ = e.executor.RemoveFiles(assign.Assignment) }
	return command, nil
}

// fetchInputs fetches the assignment's inputs, inputsAtOnce side by side, each placed with its
// hash to be checked. They come through the host's store (B143), so followers on one host bring
// each once (B168). missing names the first input, in the assignment's order, that could not be
// fetched, and err is why.
func (e *executions) fetchInputs(ctx context.Context, assign protocol.Assign, directory string) (inputs []execute.Input, missing string, err error) {
	inputs = make([]execute.Input, len(assign.Inputs))
	failed := make([]error, len(assign.Inputs))
	turns := make(chan struct{}, inputsAtOnce)
	var fetches sync.WaitGroup
	for index, input := range assign.Inputs {
		turns <- struct{}{}
		fetches.Go(func() {
			defer func() { <-turns }()
			defer func() { // the assignment's end, never the agent's (CON-001)
				if recovered := recover(); recovered != nil {
					failed[index] = fmt.Errorf("the fetch of an input panicked: %v", recovered)
				}
			}()
			path := filepath.Join(directory, strconv.Itoa(index))
			failed[index] = e.fetchInput(ctx, assign.Assignment, input, path)
			inputs[index] = execute.Input{Name: input.Name, Path: path, SHA256: input.SHA256}
		})
	}
	fetches.Wait()
	if index := slices.IndexFunc(failed, func(err error) bool { return err != nil }); index >= 0 {
		wideevent.FromContext(ctx).Err("files.input_error", failed[index])
		return nil, assign.Inputs[index].Name, failed[index]
	}
	return inputs, "", nil
}

// fetchInput brings one input to path, a file of the assignment's own, so the store holds it no
// longer than that takes: a program is a link to the host store's file, or a copy where the store
// lies on another filesystem, any other input a copy that is not executable. Without a store it is fetched to path.
func (e *executions) fetchInput(ctx context.Context, assignment uuid.UUID, input model.PartInput, path string) error {
	if e.binaries == nil {
		return e.files.Get(ctx, assignment, input.SHA256, path, input.Executable)
	}
	kept, release, err := e.binaries.Take(ctx, assignment, input.SHA256)
	if err != nil {
		return err
	}
	defer release()
	if !input.Executable {
		return copyFile(kept, path)
	}
	if e.link(kept, path) == nil {
		return nil
	}
	return errors.Join(copyFile(kept, path), os.Chmod(path, 0o555)) //nolint:gosec // G302: a program the sandbox's user runs, written by nobody (B123)
}

// copyFile writes the bytes of source to destination, which is not there yet, readable and not
// executable.
func copyFile(source, destination string) error {
	origin, err := os.Open(source) //nolint:gosec // G304: a file of the agent's own store
	if err != nil {
		return err
	}
	target, err := os.OpenFile(destination, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o444) //nolint:gosec // G304, G302: the agent's own directory; the sandbox's user reads it
	if err != nil {
		return errors.Join(err, origin.Close())
	}
	_, err = io.Copy(target, origin)
	return errors.Join(err, origin.Close(), target.Close())
}

// putOutputs copies a part's declared outputs out of its workspace into staged and puts them
// through the server, whether the part is green or red. It answers the outcome that replaces the
// execution's, nil to keep it: errored where the agent or the server failed, and red for a green
// part that did not leave what it declares.
func (e *executions) putOutputs(ctx context.Context, assign protocol.Assign, result execute.Result, staged string) *protocol.Outcome {
	if !result.Exited || result.Workspace == "" {
		return nil // it never ran to its end, the outcome says why
	}
	green := result.Outcome.Verdict == model.VerdictGreen
	failed := func(verdict model.Verdict, summary string) *protocol.Outcome {
		// an output that is missing or unreadable after a full disk may be the disk's doing (B179)
		if verdict == model.VerdictRed && result.DiskFull {
			verdict, summary = model.VerdictErrored, execute.SummaryDiskFull
		}
		// an errored run keeps its reason ("killed for memory"), a red one its own failure
		if result.Outcome.Verdict == model.VerdictErrored || verdict == model.VerdictRed && !green {
			return nil
		}
		return &protocol.Outcome{Verdict: string(verdict), Summary: model.SummaryLine(summary)}
	}
	copied, unwritten, err := execute.CopyDeclared(ctx, result.Workspace, staged, assign.Outputs,
		execute.OutputBounds{Bytes: model.MaximumPartOutputBytes, Entries: declaredOutputsEntries})
	switch {
	case errors.Is(err, execute.ErrOutputsTooLarge), errors.Is(err, execute.ErrOutputsTooMany), errors.Is(err, execute.ErrOutputsTooDeep),
		errors.Is(err, execute.ErrOutputsPathTooLong), errors.Is(err, execute.ErrOutputsUnreadable):
		return failed(model.VerdictRed, "the declared outputs are over their bounds or cannot be read")
	case err != nil:
		return failed(model.VerdictErrored, "the part's outputs could not be kept")
	}
	for _, output := range copied {
		if !model.IsBlobName(output.Name()) {
			return failed(model.VerdictRed, "the output "+strconv.Quote(output.Name())+" has a name no file of a run may have")
		}
		path := filepath.Join(staged, filepath.FromSlash(output.Name()))
		information, err := os.Stat(path)
		if err == nil {
			_, err = e.files.Put(ctx, assign.Assignment, output.Name(), path, information.Mode()&fs.FileMode(0o111) != 0)
		}
		switch {
		case errors.Is(err, hostshare.ErrFileTooLarge):
			return failed(model.VerdictRed, "the output "+output.Name()+" is over the server's bound")
		case err != nil:
			return failed(model.VerdictErrored, "the output "+output.Name()+" could not be uploaded")
		}
	}
	if len(unwritten) > 0 {
		return failed(model.VerdictRed, "the output "+unwritten[0]+" was not written")
	}
	return nil
}
