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
	// ErrInputUnplaced is a read the log cannot place: an absolute path whose ".." climbs over a
	// directory outside the tree the log did not reach physically (it may be a link of the image),
	// or a path through /proc's or /dev's links to a process's directories and files, which may
	// lead into the tree by a way the log never names (B121).
	ErrInputUnplaced = errors.New("not cached: it read a path its input log cannot place")
)

// inputLogHeader opens every input log testing.M.Run writes (testing/internal/testdeps).
const inputLogHeader = "# test log\n"

// fixtureCoordinates are the variables that carry a fixture's coordinates (B93): each holds the
// fixture key's k and nothing else that varies, so the static key's fixture key covers them and
// they are left out by name (B121).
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
// follows each `chdir`, out of the tree and back; a chdir into the tree also reads every link that
// leads to where it went (inputReading.chdir). A path outside /workspace is keyed by the image
// digest and left out. A read of the closure's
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
	// working is the working directory: a tree path while inTree, else the absolute path of a
	// directory outside the tree, as Go logs it (physical, no link and no "..").
	working     string
	inTree      bool
	paths       map[string]bool
	environment map[string]bool
	// linked are the tree's symbolic links that lead to a directory of it, with that directory,
	// read at the first chdir into the tree.
	linked map[string]int32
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
		treePath, inside, err := r.treePath(name)
		if inside {
			r.read(treePath)
		}
		return err
	case "chdir":
		if name[0] != '/' { // Go logs the directory a chdir reached, always absolute
			return fmt.Errorf("%w: %q", ErrInputLogMalformed, line)
		}
		return r.chdir(ctx, name)
	default:
		return fmt.Errorf("%w: %q", ErrInputLogMalformed, line)
	}
}

// treePath answers a logged path as a tree path; false when it lies outside the tree. A relative
// path is read behind the working directory; one behind a directory outside the tree, and an
// absolute one, through outside, so a path that climbs back into /workspace is a tree path again.
func (r *inputReading) treePath(logged string) (string, bool, error) {
	var absolute string
	switch {
	case logged[0] == '/':
		absolute = "/"
	case r.inTree:
		treePath, inside := TreePath(logged, r.working)
		return treePath, inside, nil
	default:
		absolute = r.working
	}
	placed, err := outside(absolute, logged)
	if err != nil {
		return "", false, fmt.Errorf("%w: %q", err, logged)
	}
	treePath, inside := TreePath(placed, "")
	return treePath, inside, nil
}

// outside answers logged behind the directory base, an absolute path the log reached physically,
// as an absolute path: a ".." climbs one directory of base, which holds no link, until the path
// enters /workspace, from where every component stays as logged, for the resolver. A ".." over a
// component of logged itself outside the tree, or a path through a process's directories in /proc
// or /dev/fd, is ErrInputUnplaced: either may be a link of the image, which the log cannot follow.
func outside(base, logged string) (string, error) {
	components := splitPath(base)
	physical := len(components)
	for _, component := range splitPath(logged) {
		switch {
		case len(components) > 0 && components[0] == strings.TrimPrefix(workspace, "/"):
			components = append(components, component)
		case component == "..":
			if len(components) > physical {
				return "", ErrInputUnplaced
			}
			if len(components) > 0 {
				components = components[:len(components)-1]
				physical--
			}
		default:
			components = append(components, component)
		}
	}
	if throughProcess(components) {
		return "", ErrInputUnplaced
	}
	return "/" + strings.Join(components, "/"), nil
}

// throughProcess says whether a path goes through a process's links to its directories and files:
// /proc/<self, thread-self or a pid>/<cwd, root or fd> and /dev/fd.
func throughProcess(components []string) bool {
	if len(components) >= 2 && components[0] == "dev" && components[1] == "fd" {
		return true
	}
	if len(components) < 3 || components[0] != "proc" || !slices.Contains([]string{"cwd", "root", "fd"}, components[2]) {
		return false
	}
	process := components[1]
	return process == "self" || process == "thread-self" || strings.Trim(process, "0123456789") == ""
}

// read adds a read of the tree to the set unless the closure keys it already.
func (r *inputReading) read(treePath string) {
	if !r.layout.InClosure(r.closure, treePath) {
		r.paths[treePath] = true
	}
}

// chdir moves the working directory to the directory a chdir reached, which is itself a read: into
// the tree, to where the tree resolves it (the path as logged when the tree holds no such
// directory, one the test made); outside it, to the logged path. Go logs the reached directory,
// never the path given, so the links a chdir crossed are not in the log: every link of the tree
// that leads to the reached directory or to one above it is read too (B121), which keys more
// than the test may have crossed, never less.
func (r *inputReading) chdir(ctx context.Context, logged string) error {
	treePath, inside, err := r.treePath(logged)
	if err != nil {
		return err
	}
	if !inside {
		r.working, err = outside("/", logged)
		r.inTree = false
		return err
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
	if r.linked == nil {
		if r.linked, err = r.layout.linkedDirectories(ctx); err != nil {
			return err
		}
	}
	above := r.layout.directoriesAbove(resolved)
	for link, directory := range r.linked {
		if above[directory] {
			r.read(link)
		}
	}
	return nil
}

// linkedDirectories answers every symbolic link of the tree that resolves to a directory of it,
// with that directory; ErrTooManyLinks when the tree holds more than maximumLinksFollowed links,
// so the unit is not cached.
func (l *Layout) linkedDirectories(ctx context.Context) (map[string]int32, error) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	var links []string
	for index := range l.dirs {
		for name, found := range l.dirs[index].children {
			if found.mode == ModeSymlink {
				links = append(links, join(l.pathOf(int32(index)), name))
			}
		}
	}
	if len(links) > maximumLinksFollowed {
		return nil, ErrTooManyLinks
	}
	linked := make(map[string]int32, len(links))
	for _, link := range links {
		followed := 0
		reached, err := l.resolve(ctx, link, map[string]KeyEntry{}, &followed)
		if err != nil {
			return nil, err
		}
		if reached.found && reached.directory >= 0 {
			linked[link] = reached.directory
		}
	}
	return linked, nil
}

// directoriesAbove answers the directories from the deepest one of the tree a resolved tree path
// lies in up to the root, each by its index.
func (l *Layout) directoriesAbove(treePath string) map[int32]bool {
	current := int32(0)
	for _, name := range splitPath(treePath) {
		next, holds := l.dirs[current].children[name]
		if !holds || next.dir < 0 {
			break
		}
		current = next.dir
	}
	above := map[int32]bool{current: true}
	for current != 0 {
		current = l.dirs[current].parent
		above[current] = true
	}
	return above
}
