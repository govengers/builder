package git

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
)

// The counts of B92. Both read the repository's own object index and stream git's output, so a
// tree of any size costs memory in proportion to its longest path (Walk) or to its changed
// entries (Difference), never to the tree. Both stop the moment their count passes the bounds
// (model.TreeBounds.Passed): git's process group is killed and nothing more is read, so a small
// pack whose trees repeat a subtree into billions of entries costs at most the bounds plus one
// entry. The caller's context bounds the time.

// gitlinkMode is the mode of a submodule's entry in a tree.
const gitlinkMode = "160000"

// treeMode is the mode of a subtree's entry in a tree object.
const treeMode = "40000"

// emptyTree is git's empty tree, the source of no attributes.
const emptyTree = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"

// Walk counts every entry of revision's tree with one `git ls-tree -r -l` (B71, B92), a commit or
// a tree; model.ErrCommitNotFound when the repository lacks it. A tree that passes bounds answers
// bounds.Cut of the count where it stopped, never its totals.
func (r *Repositories) Walk(ctx context.Context, project uuid.UUID, revision string, bounds model.TreeBounds) (model.TreeTotals, error) {
	return r.walk(ctx, project, revision, limitOf(bounds))
}

// countLimit is where a count stops (passed) and the refusal of a count stopped there (cut).
type countLimit struct {
	passed func(model.TreeTotals) bool
	cut    func(model.TreeTotals) error
}

// limitOf is the limit of bounds: model.TreeBounds.Passed and Cut.
func limitOf(bounds model.TreeBounds) countLimit {
	return countLimit{passed: bounds.Passed, cut: bounds.Cut}
}

// walk is Walk with the limit where it stops.
func (r *Repositories) walk(ctx context.Context, project uuid.UUID, revision string, limit countLimit) (model.TreeTotals, error) {
	if err := r.Ensure(ctx, project); err != nil {
		return model.TreeTotals{}, err
	}
	if _, err := r.git(ctx, r.Path(project), gitCall{arguments: []string{"cat-file", "-e", revision + "^{tree}"}}); err != nil {
		if process.ExitCode(err) > 0 {
			return model.TreeTotals{}, fmt.Errorf("count %s: %w", revision, model.ErrCommitNotFound)
		}
		return model.TreeTotals{}, err
	}
	counting, stop := context.WithCancel(ctx)
	defer stop()
	sizes := &treeSizes{passed: limit.passed, stop: stop}
	_, err := r.git(counting, r.Path(project), gitCall{arguments: []string{"ls-tree", "-r", "-l", "-z", "--full-tree", revision}, stdout: sizes, ownGroup: true})
	if sizes.stopped {
		return model.TreeTotals{}, limit.cut(sizes.totals)
	}
	if err != nil {
		return model.TreeTotals{}, fmt.Errorf("count %s: %w", revision, err)
	}
	return sizes.totals, sizes.err
}

// ParentTree answers the tree of commit's first parent, or "" for a commit without one: a pushed
// snapshot's parent is a base P(B) of a tree B (B67, B68).
func (r *Repositories) ParentTree(ctx context.Context, project uuid.UUID, commit string) (string, error) {
	output, err := r.git(ctx, r.Path(project), gitCall{arguments: []string{"rev-parse", "--verify", "--quiet", commit + "^1^{tree}"}})
	if process.ExitCode(err) == 1 {
		return "", nil // no parent
	}
	if err != nil {
		return "", fmt.Errorf("the parent of %s: %w", commit, err)
	}
	return string(bytes.TrimSpace(output)), nil
}

// Difference answers what to add to the totals of tree base to get those of tree (B92): every
// leaf entry that differs counts as Walk counts an entry. An entry that is absent on one side
// (added, deleted) counts on the other alone; a changed or type-changed entry leaves its old side
// and takes its new one; a subtree on one side only counts with every entry below it. It compares
// the two trees as `git diff-tree -r --no-renames` does, descending only into subtrees whose ids
// differ, but reads them itself through one `git cat-file --batch-command` (treeObjects): diff-tree
// collects every differing entry before it prints one, so a tree that repeats a subtree into
// billions of entries would never reach a bound. Each subtree and blob is read once, however often
// the trees name it. A submodule entry that is equal on both sides never shows: the totals of base
// carry it.
//
// The tree's totals are base's minus the old sides plus the new sides, and the old sides are
// entries of base, so the new sides alone are a lower bound of the tree's totals: once they pass
// bounds, the tree does, and the count stops there with bounds.Cut.
func (r *Repositories) Difference(ctx context.Context, project uuid.UUID, base, tree string, bounds model.TreeBounds) (model.TreeTotals, error) {
	return r.difference(ctx, project, base, tree, limitOf(bounds))
}

// difference is Difference with the limit where it stops.
func (r *Repositories) difference(ctx context.Context, project uuid.UUID, base, tree string, limit countLimit) (model.TreeTotals, error) {
	objects, err := r.openObjects(ctx, project)
	if err != nil {
		return model.TreeTotals{}, err
	}
	comparison := &treeComparison{objects: objects, passed: limit.passed, subtrees: map[string]model.TreeTotals{}}
	difference, err := comparison.compare(base, tree)
	err = errors.Join(err, objects.close())
	if errors.Is(err, errPassed) {
		return model.TreeTotals{}, limit.cut(comparison.added)
	}
	if err != nil {
		return model.TreeTotals{}, fmt.Errorf("compare %s with %s: %w", base, tree, err)
	}
	return difference, nil
}

// errPassed ends a comparison whose new sides passed the bounds.
var errPassed = errors.New("the count passed the bounds")

// treeComparison compares two trees entry by entry and counts what differs.
type treeComparison struct {
	objects *treeObjects
	passed  func(model.TreeTotals) bool
	// added are the new sides counted so far, the lower bound of the tree's totals.
	added model.TreeTotals
	// subtrees are the totals of every subtree counted whole, by id.
	subtrees map[string]model.TreeTotals
}

// compare answers the difference of tree to base, two trees whose ids differ.
func (c *treeComparison) compare(base, tree string) (model.TreeTotals, error) {
	old, err := c.objects.tree(base)
	if err != nil {
		return model.TreeTotals{}, err
	}
	current, err := c.objects.tree(tree)
	if err != nil {
		return model.TreeTotals{}, err
	}
	var difference model.TreeTotals
	for name, before := range old {
		entry, err := c.entry(before, current, name)
		if err != nil {
			return model.TreeTotals{}, err
		}
		difference = difference.Plus(entry)
	}
	for name, after := range current {
		if _, existed := old[name]; existed {
			continue
		}
		added, err := c.side(after, true)
		if err != nil {
			return model.TreeTotals{}, err
		}
		difference = difference.Plus(added)
	}
	return difference, nil
}

// entry counts the difference of one entry of base, before, to the entry of that name in current:
// gone, equal, a subtree compared, or changed.
func (c *treeComparison) entry(before treeEntry, current map[string]treeEntry, name string) (model.TreeTotals, error) {
	after, kept := current[name]
	switch {
	case !kept:
		gone, err := c.side(before, false)
		return model.TreeTotals{}.Minus(gone), err
	case before == after:
		return model.TreeTotals{}, nil
	case before.mode == treeMode && after.mode == treeMode:
		return c.compare(before.object, after.object)
	default:
		return c.change(before, after)
	}
}

// change counts an entry whose old side gives way to its new one.
func (c *treeComparison) change(before, after treeEntry) (model.TreeTotals, error) {
	gone, err := c.side(before, false)
	if err != nil {
		return model.TreeTotals{}, err
	}
	added, err := c.side(after, true)
	return added.Minus(gone), err
}

// side counts one side of an entry, a whole subtree when it is one; a new side adds to the lower
// bound, and passing the bounds ends the comparison.
func (c *treeComparison) side(entry treeEntry, isNew bool) (model.TreeTotals, error) {
	totals, err := c.count(entry, isNew)
	if err != nil || !isNew {
		return totals, err
	}
	c.added = c.added.Plus(totals)
	if c.passed(c.added) {
		return totals, errPassed
	}
	return totals, nil
}

// count counts one entry as Walk does; a subtree is read once and its totals kept. A new subtree
// stops as soon as it alone passes the bounds, so it is never read beyond them.
func (c *treeComparison) count(entry treeEntry, isNew bool) (model.TreeTotals, error) {
	switch entry.mode {
	case gitlinkMode:
		return model.TreeTotals{Files: 1, Submodules: 1}, nil
	case treeMode:
	default:
		size, err := c.objects.size(entry.object)
		return model.TreeTotals{Files: 1, Bytes: size}, err
	}
	if totals, counted := c.subtrees[entry.object]; counted {
		return totals, nil
	}
	children, err := c.objects.tree(entry.object)
	if err != nil {
		return model.TreeTotals{}, err
	}
	var totals model.TreeTotals
	for _, child := range children {
		below, err := c.count(child, isNew)
		if err != nil {
			return model.TreeTotals{}, err
		}
		totals = totals.Plus(below)
		if isNew && c.passed(c.added.Plus(totals)) {
			c.added = c.added.Plus(totals)
			return model.TreeTotals{}, errPassed
		}
	}
	c.subtrees[entry.object] = totals
	return totals, nil
}

// treeSizes counts the entries of `git ls-tree -r -l -z` as they stream by: "<mode> <type> <id>
// <size>\t<path>\x00" per entry, "-" as the size of a submodule entry. Once the totals passed, it
// stops git and reads nothing more.
type treeSizes struct {
	totals  model.TreeTotals
	partial []byte
	err     error
	passed  func(model.TreeTotals) bool
	stop    func()
	stopped bool
}

func (t *treeSizes) Write(data []byte) (int, error) {
	if t.stopped {
		return len(data), nil
	}
	t.partial = append(t.partial, data...)
	for {
		end := bytes.IndexByte(t.partial, 0)
		if end < 0 {
			return len(data), nil
		}
		header, _, _ := bytes.Cut(t.partial[:end], []byte("\t"))
		fields := strings.Fields(string(header))
		if len(fields) != 4 {
			t.err = errors.Join(t.err, fmt.Errorf("an entry of ls-tree that is not mode, type, id and size: %q", header))
		} else {
			t.totals = t.totals.Plus(entryTotals(fields[0], fields[3]))
		}
		t.partial = t.partial[end+1:]
		if t.passed(t.totals) {
			t.stopped, t.partial = true, nil
			t.stop()
			return len(data), nil
		}
	}
}

// entryTotals are the totals of one entry of mode with size, as ls-tree -l writes them: one file,
// its bytes, and one submodule entry for a gitlink (whose size is "-").
func entryTotals(mode, size string) model.TreeTotals {
	if mode == gitlinkMode {
		return model.TreeTotals{Files: 1, Submodules: 1}
	}
	bytesOfEntry, err := strconv.ParseInt(size, 10, 64)
	if err != nil {
		return model.TreeTotals{Files: 1}
	}
	return model.TreeTotals{Files: 1, Bytes: bytesOfEntry}
}

// treeEntry is one entry of a tree object: its mode as the object writes it and its object id.
type treeEntry struct {
	mode   string
	object string
}

// treeObjects reads tree objects and blob sizes from one `git cat-file --batch-command` that runs
// while the comparison does: each request is a line, each answer its header and, for contents,
// the object. Blob sizes are asked once per blob.
type treeObjects struct {
	requests *io.PipeWriter
	answers  *bufio.Reader
	sizes    map[string]int64
	done     chan error
	stop     func()
}

// openObjects starts the cat-file of the project's repository, in a process group of its own that
// close (or the end of ctx) kills.
func (r *Repositories) openObjects(ctx context.Context, project uuid.UUID) (*treeObjects, error) {
	if err := r.Ensure(ctx, project); err != nil {
		return nil, err
	}
	reading, stop := context.WithCancel(ctx)
	requestReader, requests := io.Pipe()
	answerReader, answerWriter := io.Pipe()
	objects := &treeObjects{requests: requests, answers: bufio.NewReader(answerReader), sizes: map[string]int64{}, done: make(chan error, 1), stop: stop}
	go func() {
		_, err := r.git(reading, r.Path(project), gitCall{arguments: []string{"cat-file", "--batch-command"}, stdin: requestReader, stdout: answerWriter, ownGroup: true})
		_ = answerWriter.CloseWithError(cmpError(err, io.ErrUnexpectedEOF)) // a pipe's close never fails
		_ = requestReader.CloseWithError(io.ErrClosedPipe)
		objects.done <- err
	}()
	return objects, nil
}

// cmpError is err, or fallback when err is nil.
func cmpError(err, fallback error) error {
	if err != nil {
		return err
	}
	return fallback
}

// close ends the cat-file: its input closes, and it is killed if it does not end by itself.
func (o *treeObjects) close() error {
	_ = o.requests.Close()
	o.stop()
	err := <-o.done
	if errors.Is(err, context.Canceled) {
		return nil // killed by close itself, its work done
	}
	return err
}

// header asks for one object and reads its answer's header: id, type and size.
func (o *treeObjects) header(command, object string) (string, int64, error) {
	if _, err := io.WriteString(o.requests, command+" "+object+"\n"); err != nil {
		return "", 0, fmt.Errorf("ask for %s: %w", object, err)
	}
	line, err := o.answers.ReadString('\n')
	if err != nil {
		return "", 0, fmt.Errorf("read %s: %w", object, err)
	}
	fields := strings.Fields(line)
	if len(fields) != 3 {
		return "", 0, fmt.Errorf("object %s: %q", object, strings.TrimSpace(line))
	}
	size, err := strconv.ParseInt(fields[2], 10, 64)
	if err != nil {
		return "", 0, fmt.Errorf("the size of %s: %w", object, err)
	}
	return fields[1], size, nil
}

// size answers a blob's size, asked once.
func (o *treeObjects) size(object string) (int64, error) {
	if size, known := o.sizes[object]; known {
		return size, nil
	}
	kind, size, err := o.header("info", object)
	if err != nil {
		return 0, err
	}
	if kind != "blob" {
		return 0, fmt.Errorf("object %s is a %s where a blob is named", object, kind)
	}
	o.sizes[object] = size
	return size, nil
}

// tree answers the entries of a tree object by name: "<mode> <name>\x00<binary id>" each.
func (o *treeObjects) tree(object string) (map[string]treeEntry, error) {
	kind, size, err := o.header("contents", object)
	if err != nil {
		return nil, err
	}
	if kind != "tree" {
		return nil, fmt.Errorf("object %s is a %s where a tree is named", object, kind)
	}
	content := make([]byte, size+1) // the object and its newline
	if _, err := io.ReadFull(o.answers, content); err != nil {
		return nil, fmt.Errorf("read tree %s: %w", object, err)
	}
	idLength := len(object) / 2
	entries := map[string]treeEntry{}
	for rest := content[:size]; len(rest) > 0; {
		header, after, found := bytes.Cut(rest, []byte{0})
		mode, name, spaced := bytes.Cut(header, []byte(" "))
		if !found || !spaced || len(after) < idLength {
			return nil, fmt.Errorf("tree %s has a malformed entry", object)
		}
		entries[string(name)] = treeEntry{mode: string(mode), object: hex.EncodeToString(after[:idLength])}
		rest = after[idLength:]
	}
	return entries, nil
}
