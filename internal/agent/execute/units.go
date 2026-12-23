package execute

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/units"
)

// The names of a unit run's files in the agent's directory of its build assignment (B120): the
// plan the build's job reads, and the build's test binaries, kept until the build is settled.
const (
	planFile    = "plan.json"
	binariesDir = "bin"
)

// The bounds of a unit's outputs (B123): its input log within the frame's bound, and room for it.
const (
	unitOutputsBytes   = 16 << 20
	unitOutputsEntries = 1000
	buildOutputEntries = 10_000
)

// InputLogName is a unit's input log in its outputs (`-test.testlogfile`).
const InputLogName = "testlog"

// ErrBinaryMissing is a build's test binary the agent does not keep.
var ErrBinaryMissing = errors.New("the agent keeps no such test binary of the build")

// filesDirectory holds an assignment's files between agents, below its run's directory.
const filesDirectory = "files"

// WritePlan writes a build's plan into the agent's directory of the build, the file its job's
// inputs take (B120), readable by everyone, and answers its path.
func (e *Executor) WritePlan(build uuid.UUID, plan units.Plan) (string, error) {
	directory := RunDirectory(e.agentDirectory(), build)
	if err := writeDurably(directory, planFile, plan); err != nil {
		return "", err
	}
	path := filepath.Join(directory, planFile)
	// readable by the sandbox's user 1000 whatever user the agent runs as: the job reads it
	if err := os.Chmod(path, 0o444); err != nil { //nolint:gosec // G302: the job's input, no secret
		return "", err
	}
	return path, nil
}

// RemovePlan removes a build's plan once its sandbox is gone; none is no error.
func (e *Executor) RemovePlan(build uuid.UUID) error {
	return removeDurably(RunDirectory(e.agentDirectory(), build), planFile)
}

// FilesDirectory makes and answers the agent's directory of an assignment's files between agents
// (B140): a closing part's inputs before the job, a part's outputs after it.
func (e *Executor) FilesDirectory(assignment uuid.UUID) (string, error) {
	directory := filepath.Join(RunDirectory(e.agentDirectory(), assignment), filesDirectory)
	return directory, os.MkdirAll(directory, 0o750)
}

// RemoveFiles removes that directory; none is no error.
func (e *Executor) RemoveFiles(assignment uuid.UUID) error {
	return os.RemoveAll(filepath.Join(RunDirectory(e.agentDirectory(), assignment), filesDirectory))
}

// KeepBuild copies a build's outputs into the agent's directory of the build within bytes and the
// build's 10 000 entries (B120, B123), keeps every test binary there in bin/ by the sha256 the copy
// took, readable and executable by everyone (0555), and answers the build's results: its report as the job wrote it (null when it wrote none, or
// not JSON), its binaries, and its compile logs cut to their bounds. Any other file the job left
// goes. A copy over its bounds or failing is its error; the caller decides the outcome.
func (e *Executor) KeepBuild(ctx context.Context, build uuid.UUID, outputs string, bytes int64) (units.BuildResults, error) {
	into := e.binDirectory(build)
	if err := os.RemoveAll(into); err != nil { // an earlier attempt's, whatever is left of it
		return units.BuildResults{}, err
	}
	copied, err := CopyOutputs(ctx, outputs, into, OutputBounds{Bytes: bytes, Entries: buildOutputEntries, Aside: units.StepsName})
	if err != nil {
		return units.BuildResults{}, err
	}
	results := units.BuildResults{Report: json.RawMessage("null"), Binaries: []units.BuiltBinary{}, Logs: []units.CompileLog{}}
	logs := map[int][]byte{}
	for _, output := range copied {
		name := output.Name()
		path := filepath.Join(into, filepath.FromSlash(name))
		if index, kind := outputIndex(name); kind == ".test" {
			// executable by the sandbox's user 1000 whatever user the agent runs as: a unit's job runs
			// it from the read-only inputs, and it holds no secret
			if err := os.Chmod(path, 0o555); err != nil { //nolint:gosec // G302: see above
				return units.BuildResults{}, err
			}
			results.Binaries = append(results.Binaries, units.BuiltBinary{Index: index, SHA256: hex.EncodeToString(output.SHA256[:]), Bytes: output.Size})
			continue
		}
		if err := readBuildOutput(path, output, &results, logs); err != nil {
			return units.BuildResults{}, err
		}
	}
	results.Logs = compileLogs(logs)
	slices.SortFunc(results.Binaries, func(a, b units.BuiltBinary) int { return a.Index - b.Index })
	return results, keepOnlyBinaries(into)
}

// A build's step times are bounded by these: their file's bytes, and each time by the longest a
// run can take.
const (
	maximumStepsBytes = 4 << 10
	maximumStepTime   = 24 * time.Hour
)

// ReadBuildSteps reads the step times a build left in its outputs, none where there is no such
// regular file within its bound or any of it is not a time: a figure that cannot be read is absent.
func ReadBuildSteps(outputs string) units.BuildSteps {
	var steps units.BuildSteps
	root, err := os.OpenRoot(outputs)
	if err != nil {
		return steps
	}
	defer func() { _ = root.Close() }()
	// the job's own directory: a link or a pipe under the name is never opened
	if listed, err := root.Lstat(units.StepsName); err != nil || !listed.Mode().IsRegular() || listed.Size() > maximumStepsBytes {
		return steps
	}
	file, err := root.OpenFile(units.StepsName, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return steps
	}
	defer func() { _ = file.Close() }()
	content, err := io.ReadAll(io.LimitReader(file, maximumStepsBytes))
	if err != nil || json.Unmarshal(content, &steps) != nil {
		return units.BuildSteps{}
	}
	for _, took := range []*time.Duration{steps.List, steps.Compile} {
		if took != nil && (*took < 0 || *took > maximumStepTime) {
			return units.BuildSteps{}
		}
	}
	return steps
}

// readBuildOutput takes what a build's output at path, no test binary, says into results and logs:
// its report or a candidate's compile log. Any other file says nothing.
func readBuildOutput(path string, output Output, results *units.BuildResults, logs map[int][]byte) error {
	index, kind := outputIndex(output.Name())
	report := output.Name() == units.ReportName
	if !report && (kind != ".log" || output.Size == 0) {
		return nil
	}
	content, err := os.ReadFile(path) //nolint:gosec // G304: the agent's own copy
	switch {
	case err != nil:
		return err
	case !report:
		logs[index] = content
	case json.Valid(content):
		results.Report = content
	}
	return nil
}

// outputIndex answers a build output's index and kind (".test", ".log") for a top-level file named
// as units.BinaryName or units.LogName writes it, else -1 and "".
func outputIndex(name string) (int, string) {
	for _, kind := range []string{".test", ".log"} {
		digits, found := strings.CutSuffix(name, kind)
		if !found {
			continue
		}
		index, err := strconv.Atoi(digits)
		if err == nil && index >= 0 && strconv.Itoa(index) == digits {
			return index, kind
		}
	}
	return -1, ""
}

// compileLogs are a build's compile logs in index order, each cut to its first and last
// units.CompileLogPart bytes, the logs together within units.CompileLogsBytes: a log past that
// total travels as its notice alone (B120).
func compileLogs(logs map[int][]byte) []units.CompileLog {
	indexes := make([]int, 0, len(logs))
	for index := range logs {
		indexes = append(indexes, index)
	}
	slices.Sort(indexes)
	answer := make([]units.CompileLog, 0, len(indexes))
	total := 0
	for _, index := range indexes {
		cut := units.CutCompileLog(logs[index])
		if total+len(cut) > units.CompileLogsBytes {
			answer = append(answer, units.CompileLog{Index: index, Notice: units.CompileLogDropped})
			continue
		}
		total += len(cut)
		answer = append(answer, units.CompileLog{Index: index, Text: cut})
	}
	return answer
}

// keepOnlyBinaries removes every entry of a build's bin/ that is no test binary.
func keepOnlyBinaries(directory string) error {
	entries, err := os.ReadDir(directory)
	if err != nil {
		return err
	}
	var errs []error
	for _, entry := range entries {
		if _, kind := outputIndex(entry.Name()); kind != ".test" || !entry.Type().IsRegular() {
			errs = append(errs, removeTree(filepath.Join(directory, entry.Name())))
		}
	}
	return errors.Join(errs...)
}

// BuildBinary answers the path of a build's kept test binary, ErrBinaryMissing when the agent keeps
// none of that index; the unit's input names its sha256, which the placed file is checked by
// (B123: checkPlaced hashes what the sandbox will see, never this path).
func (e *Executor) BuildBinary(build uuid.UUID, index int) (string, error) {
	path := filepath.Join(e.binDirectory(build), units.BinaryName(index))
	information, err := os.Lstat(path)
	if err != nil || !information.Mode().IsRegular() {
		return "", fmt.Errorf("%w: %s", ErrBinaryMissing, units.BinaryName(index))
	}
	return path, nil
}

// RemoveBuild removes a build's binaries once the build is settled, after every unit of its run
// (B120); none is no error.
func (e *Executor) RemoveBuild(build uuid.UUID) error {
	directory := RunDirectory(e.agentDirectory(), build)
	if err := removeTree(filepath.Join(directory, binariesDir)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return removeDurably(directory, binariesDir)
}

// ReadInputLog reads a unit's input log from its outputs after `exited` (B123): its raw bytes within
// units.MaximumInputLogBytes, or none with units.NotCachedNotice past them or when the job's outputs
// broke their bounds (16 MiB, 1 000 entries) or were unreadable to the agent before the log was
// read. A unit that wrote none (it ended before testing.M.Run) has an empty one, which no parse
// takes as a whole log, so it is not cached either. An error is the agent's own fault.
func ReadInputLog(ctx context.Context, outputs, into string) ([]byte, string, error) {
	copied, err := CopyOutputs(ctx, outputs, into, OutputBounds{Bytes: unitOutputsBytes, Entries: unitOutputsEntries})
	jobs := errors.Is(err, ErrOutputsTooLarge) || errors.Is(err, ErrOutputsTooMany) || errors.Is(err, ErrOutputsTooDeep) ||
		errors.Is(err, ErrOutputsPathTooLong) || errors.Is(err, ErrOutputsUnreadable)
	if err != nil && !jobs {
		return nil, "", err // the agent's own fault
	}
	for _, output := range copied {
		if output.Name() != InputLogName {
			continue
		}
		if output.Size > units.MaximumInputLogBytes {
			return nil, units.NotCachedNotice, nil
		}
		log, err := os.ReadFile(filepath.Join(into, InputLogName)) //nolint:gosec // G304: the agent's own copy
		return log, "", err
	}
	if jobs { // outputs the job made past their bounds or unreadable: its log may be among the rest
		return nil, units.NotCachedNotice, nil
	}
	return []byte{}, "", nil
}

// agentDirectory is the agent's directory below the data directory.
func (e *Executor) agentDirectory() string { return filepath.Join(e.options.DataDirectory, "agent") }

// binDirectory is a build's binaries' directory.
func (e *Executor) binDirectory(build uuid.UUID) string {
	return filepath.Join(RunDirectory(e.agentDirectory(), build), binariesDir)
}
