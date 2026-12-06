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
// follows each `chdir`, out of the tree and back; a chdir also reads every link of the tree
// (inputReading.chdir). A path outside /workspace is keyed by the image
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
	// linksRead says the first chdir read every link of the tree.
	linksRead bool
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

// treePath answers a logged path as a tree path; false when it lies outside the tree. Every path
// is placed (place) behind the directory it starts at: the root for an absolute one, else the
// working directory, so a path that climbs out of /workspace and back is placed where it lands.
func (r *inputReading) treePath(logged string) (string, bool, error) {
	base := r.working
	switch {
	case logged[0] == '/':
		base = "/"
	case r.inTree:
		base = workspace + "/" + r.working
	}
	placed, err := place(base, logged)
	if err != nil {
		return "", false, fmt.Errorf("%w: %q", err, logged)
	}
	treePath, inside := TreePath(placed, "")
	return treePath, inside, nil
}

// place answers logged behind base, an absolute directory the log reached physically (Go logs a
// chdir's directory, which holds no link), as an absolute path. A ".." climbs one directory where
// that is certain: over a component of base, over /workspace itself (the mount point, never a
// link) to the root, at the root it stays. A ".." inside the tree over a component of logged stays
// as logged, for the resolver, which knows the tree's links; one that would climb out of the tree
// that way, or one outside the tree over a component of logged (either may be a link of the tree
// or the image), is ErrInputUnplaced, as is a path through a process's links (throughProcess).
func place(base, logged string) (string, error) {
	placing := placing{depth: -1}
	for _, component := range splitPath(base) {
		if err := placing.add(component, true); err != nil {
			return "", err
		}
	}
	for _, component := range splitPath(logged) {
		if err := placing.add(component, false); err != nil {
			return "", err
		}
	}
	if throughProcess(placing.components) {
		return "", ErrInputUnplaced
	}
	return "/" + strings.Join(placing.components, "/"), nil
}

// placing is a path being placed: its components, whether each is certain (physical), and inside
// the tree its depth below /workspace and whether a component of the logged name was added there.
type placing struct {
	components []string
	physical   []bool
	depth      int // -1 outside the tree
	guessed    bool
}

// add places one component of the path.
func (p *placing) add(component string, physical bool) error {
	last := len(p.components) - 1
	switch {
	case component != "..":
		switch {
		case last < 0 && component == strings.TrimPrefix(workspace, "/"):
			p.depth, physical = 0, true // the mount point
		case p.depth >= 0:
			p.depth++
			p.guessed = p.guessed || !physical
		}
		p.components, p.physical = append(p.components, component), append(p.physical, physical)
	case last < 0: // "/.." is "/"
	case p.depth >= 0 && p.guessed:
		if p.depth == 0 {
			return ErrInputUnplaced
		}
		p.depth--
		p.components, p.physical = append(p.components, component), append(p.physical, false)
	case p.physical[last]:
		p.components, p.physical = p.components[:last], p.physical[:last]
		if p.depth >= 0 {
			p.depth--
		}
	default:
		return ErrInputUnplaced
	}
	return nil
}

// throughProcess says whether a path goes through a process's links to its directories and files:
// /proc/<self, thread-self or a pid>, or one of its tasks /task/<tid>, then cwd or root, or past
// its fd directory (a descriptor); and past /dev/fd. The fd directories' own listings lead
// nowhere and stay readable.
func throughProcess(components []string) bool {
	if len(components) > 2 && components[0] == "dev" && components[1] == "fd" {
		return true
	}
	if len(components) < 3 || components[0] != "proc" || !processID(components[1]) {
		return false
	}
	below := components[2:]
	if below[0] == "task" && len(below) > 2 && numeric(below[1]) {
		below = below[2:]
	}
	return below[0] == "cwd" || below[0] == "root" || below[0] == "fd" && len(below) > 1
}

// processID says whether a component of /proc names a process: self, thread-self or a pid.
func processID(component string) bool {
	return component == "self" || component == "thread-self" || numeric(component)
}

// numeric says whether a component is a number.
func numeric(component string) bool {
	return component != "" && strings.Trim(component, "0123456789") == ""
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
// never the path given, and the links a chdir crossed may lead anywhere before a ".." climbs back,
// in or out of the tree: the first chdir reads every link of the tree (B121), which keys more than
// the test may have crossed, never less.
func (r *inputReading) chdir(ctx context.Context, logged string) error {
	if !r.linksRead {
		links, err := r.layout.symbolicLinks()
		if err != nil {
			return err
		}
		for _, link := range links {
			r.read(link)
		}
		r.linksRead = true
	}
	treePath, inside, err := r.treePath(logged)
	if err != nil {
		return err
	}
	if !inside {
		r.working, err = place("/", logged)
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
	return nil
}

// symbolicLinks answers every symbolic link of the tree by its path, under the layout's lock, once
// per log at its first chdir; it resolves none: TreePart resolves each link it keys, reading a
// link's text once per layout. ErrTooManyLinks when the tree holds more than
// maximumLinksFollowed, so the unit is not cached.
func (l *Layout) symbolicLinks() ([]string, error) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	var links []string
	for index := range l.dirs {
		for name, found := range l.dirs[index].children {
			if found.mode != ModeSymlink {
				continue
			}
			if len(links) == maximumLinksFollowed {
				return nil, ErrTooManyLinks
			}
			links = append(links, join(l.pathOf(int32(index)), name))
		}
	}
	return links, nil
}
