package agent

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"

	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/agent/hostshare"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// declaredOutputsEntries bounds the entries the walk for a part's declared outputs lists (B140).
const declaredOutputsEntries = 10_000

// withPartFiles is a command's job with the files of a split run's part (B140): the closing part's
// inputs, fetched by their sha256 before the job, and a part's declared outputs, taken from its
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
		return refuse("the part's files could not be placed")
	}
	for index, input := range assign.Inputs {
		staged := filepath.Join(directory, strconv.Itoa(index))
		if err := e.files.Get(ctx, assign.Assignment, input.SHA256, staged, input.Executable); err != nil {
			return refuse("the input " + input.Name + " could not be fetched")
		}
		command.inputs = append(command.inputs, execute.Input{Name: input.Name, Path: staged})
	}
	if len(assign.Outputs) > 0 {
		command.results = func(ctx context.Context, result *execute.Result) (json.RawMessage, *protocol.Outcome) {
			return nil, e.putOutputs(ctx, assign, *result, filepath.Join(directory, "outputs"))
		}
	}
	command.done = func() { _ = e.executor.RemoveFiles(assign.Assignment) }
	return command, nil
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
