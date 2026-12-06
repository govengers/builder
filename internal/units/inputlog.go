package units

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
)

// MaximumInputLogBytes bounds a unit's input log, the agent's frame bound for mandatory data
// (B123): a longer log is never cut, its unit is not cached.
const MaximumInputLogBytes = 1 << 20

// The errors of ReadInputLog: either leaves the unit executed and reported, but not stored for
// replay (B122, B123).
var (
	// ErrInputsOverBound is an input log longer than MaximumInputLogBytes.
	ErrInputsOverBound = errors.New("not cached: its inputs exceed the bound")
	// ErrInputLogMalformed is an input log the testing framework did not write as a whole: no
	// header, an unknown operation, an empty line, a line without its name or without its end.
	ErrInputLogMalformed = errors.New("not cached: its input log is malformed")
)

// inputLogHeader opens every input log testing.M.Run writes (testing/internal/testdeps).
const inputLogHeader = "# test log\n"

// fixtureCoordinates are the variables that carry a fixture's coordinates (B93): they differ per
// sandbox, and the fixture key of the static key covers them, so they are left out by name (B121).
var fixtureCoordinates = []string{
	"BUILDER_POSTGRES_URL", "BUILDER_POSTGRES_TEMPLATE", "BUILDER_REDIS_URL",
	"BUILDER_S3_ENDPOINT", "BUILDER_S3_ACCESS_KEY", "BUILDER_S3_SECRET_KEY", "BUILDER_S3_BUCKETS",
}

// InputLog is what a unit's test binary was seen to read beyond its closure (B121), sorted and
// each once: the tree paths outside the closure (as TreePath answers them, a ".." kept for the
// resolver) and the names of the environment variables, the fixtures' coordinates left out.
type InputLog struct {
	Paths       []string
	Environment []string
}

// ReadInputLog reads a unit's input log, the binary's `-test.testlogfile` (B121): `getenv`, `open`,
// `stat` and `chdir` lines after the framework's header. A relative path is read behind the working
// directory, which starts at the unit's directory (the tree path its job runs in, B130's B87) and
// follows each `chdir`; Go logs the directory a chdir reached, so a chdir into the tree moves it to
// that directory as the tree resolves it. A path outside /workspace is keyed by the image digest
// and left out, as is every relative read after a chdir that left the tree. A read of the closure's
// own entries (Layout.InClosure) is keyed by the closure already; every other read of the tree is
// in the set, a directory's and an absent path's too, so its listing or its absence is keyed.
func (l *Layout) ReadInputLog(ctx context.Context, log io.Reader, closure []string, directory string) (InputLog, error) {
	content, err := io.ReadAll(io.LimitReader(log, MaximumInputLogBytes+1))
	if err != nil {
		return InputLog{}, fmt.Errorf("read the input log: %w", err)
	}
	if len(content) > MaximumInputLogBytes {
		return InputLog{}, ErrInputsOverBound
	}
	rest, found := bytes.CutPrefix(content, []byte(inputLogHeader))
	if !found {
		return InputLog{}, fmt.Errorf("%w: no header", ErrInputLogMalformed)
	}
	reading := inputReading{layout: l, closure: closure, working: directory, inTree: true, paths: map[string]bool{}, environment: map[string]bool{}}
	lines := bufio.NewScanner(bytes.NewReader(rest))
	lines.Buffer(nil, MaximumInputLogBytes)
	lines.Split(completeLines)
	for lines.Scan() {
		if err := reading.line(ctx, lines.Text()); err != nil {
			return InputLog{}, err
		}
	}
	if err := lines.Err(); err != nil {
		return InputLog{}, err
	}
	for _, name := range fixtureCoordinates {
		delete(reading.environment, name)
	}
	return InputLog{Paths: slices.Sorted(maps.Keys(reading.paths)), Environment: slices.Sorted(maps.Keys(reading.environment))}, nil
}

// errCutLine is a last line without its newline: the framework ends every line it writes.
var errCutLine = fmt.Errorf("%w: a line without its end", ErrInputLogMalformed)

// completeLines splits at newlines and refuses a last line without one.
func completeLines(data []byte, atEOF bool) (int, []byte, error) {
	if index := bytes.IndexByte(data, '\n'); index >= 0 {
		return index + 1, data[:index], nil
	}
	if atEOF && len(data) > 0 {
		return 0, nil, errCutLine
	}
	return 0, nil, nil
}

// inputReading is one input log's reading: where its binary works and what it read so far.
type inputReading struct {
	layout  *Layout
	closure []string
	// working is the working directory as a tree path; inTree false once a chdir left the tree.
	working     string
	inTree      bool
	paths       map[string]bool
	environment map[string]bool
}

// line takes one line of the log; the framework never writes an empty one or an empty name.
func (r *inputReading) line(ctx context.Context, line string) error {
	operation, name, found := strings.Cut(line, " ")
	if !found || name == "" {
		return fmt.Errorf("%w: %q", ErrInputLogMalformed, line)
	}
	switch operation {
	case "getenv":
		r.environment[name] = true
		return nil
	case "open", "stat":
		if treePath, inside := r.treePath(name); inside {
			r.read(treePath)
		}
		return nil
	case "chdir":
		return r.chdir(ctx, name)
	default:
		return fmt.Errorf("%w: %q", ErrInputLogMalformed, line)
	}
}

// treePath answers a logged path as a tree path; false when it lies outside the tree: absolute
// outside /workspace, or relative while the working directory is outside it.
func (r *inputReading) treePath(logged string) (string, bool) {
	if logged[0] != '/' && !r.inTree {
		return "", false
	}
	return TreePath(logged, r.working)
}

// read adds a read of the tree to the set unless the closure keys it already.
func (r *inputReading) read(treePath string) {
	if !r.layout.InClosure(r.closure, treePath) {
		r.paths[treePath] = true
	}
}

// chdir moves the working directory: into the tree, to where the tree resolves the directory (the
// path as logged when the tree holds no such directory, one the test made), which is itself a read;
// outside it, every later relative read is outside too.
func (r *inputReading) chdir(ctx context.Context, logged string) error {
	treePath, inside := r.treePath(logged)
	if !inside {
		r.inTree = false
		return nil
	}
	r.read(treePath)
	resolved, found, err := r.layout.ResolveDirectory(ctx, treePath)
	if err != nil {
		return fmt.Errorf("resolve the working directory %q: %w", logged, err)
	}
	if !found {
		resolved = treePath
	}
	r.working, r.inTree = resolved, true
	return nil
}
