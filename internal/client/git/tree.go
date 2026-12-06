package git

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
)

// The counts of B92. Both read tree objects themselves, entry by entry, as `git cat-file
// --batch-command` streams them, and keep no entry they have counted: memory and reads grow with
// the bounds, never with the tree. Each stops the moment its count passes the bounds
// (model.TreeBounds.Passed), when the trees' objects list more entries than the bounds allow
// (MaximumEntries), at a tree object larger than MaximumTreeObjectBytes (checked from its header,
// before a byte of it is read), at a name longer than model.MaximumNameBytes and at a path longer
// than model.MaximumPathBytes (tracked through each subtree's longest path below it); git's process
// groups are killed and nothing more is read. So a small pack whose trees repeat a subtree into
// billions of entries, or one flat tree of millions of entries, costs at most the bounds. The
// caller's context bounds the time; its end kills git and ends every read.

// The modes of a tree entry as a tree object writes them.
const (
	gitlinkMode = 0o160000
	treeMode    = 0o40000
)

// emptyTree is git's empty tree, the source of no attributes.
const emptyTree = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"

// countLimit is where a count stops and what it answers there; the zero limit never stops.
type countLimit struct {
	bounds model.TreeBounds
	// cut is false for a count without a bound (a test's).
	cut bool
}

func (l countLimit) passed(totals model.TreeTotals) bool {
	return l.cut && l.bounds.Passed(totals)
}

func (l countLimit) tooManyEntries(entries int64) bool {
	return l.cut && entries > l.bounds.MaximumEntries()
}

func (l countLimit) tooLarge(size int64) bool {
	return l.cut && size > l.bounds.MaximumTreeObjectBytes()
}

// Walk counts every entry of revision's tree, a commit or a tree (B71, B92); model.ErrCommitNotFound
// when the repository lacks it. A tree that passes bounds answers the refusal of the bound it
// passed (model.TreeBounds.Cut and its kin), never its totals.
func (r *Repositories) Walk(ctx context.Context, project uuid.UUID, revision string, bounds model.TreeBounds) (model.TreeTotals, error) {
	return r.walk(ctx, project, revision, countLimit{bounds: bounds, cut: true})
}

// walk is Walk with the limit where it stops.
func (r *Repositories) walk(ctx context.Context, project uuid.UUID, revision string, limit countLimit) (model.TreeTotals, error) {
	if err := r.Ensure(ctx, project); err != nil {
		return model.TreeTotals{}, err
	}
	ctx, release, err := r.Hold(ctx, project, model.HoldIntake)
	if err != nil {
		return model.TreeTotals{}, err
	}
	defer release()
	output, err := r.git(ctx, r.Path(project), gitCall{arguments: []string{"rev-parse", "--verify", "--quiet", revision + "^{tree}"}})
	if process.ExitCode(err) > 0 {
		return model.TreeTotals{}, fmt.Errorf("count %s: %w", revision, model.ErrCommitNotFound)
	}
	if err != nil {
		return model.TreeTotals{}, err
	}
	root, err := parseID(string(bytes.TrimSpace(output)))
	if err != nil {
		return model.TreeTotals{}, err
	}
	counting, err := r.openCounter(ctx, project, limit, false)
	if err != nil {
		return model.TreeTotals{}, err
	}
	totals, err := counting.count(root, true, 0)
	err = errors.Join(err, counting.close())
	if refusal := counting.refusal(err); refusal != nil {
		return model.TreeTotals{}, refusal
	}
	if err != nil {
		return model.TreeTotals{}, fmt.Errorf("count %s: %w", revision, err)
	}
	return totals, nil
}

// ParentTree answers the tree of commit's first parent, or "" for a commit without one: a pushed
// snapshot's parent is a base P(B) of a tree B (B67, B68).
func (r *Repositories) ParentTree(ctx context.Context, project uuid.UUID, commit string) (string, error) {
	ctx, release, err := r.Hold(ctx, project, model.HoldIntake)
	if err != nil {
		return "", err
	}
	defer release()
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
// differ, reading both trees' objects side by side in git's order of names (a merge of two
// sorted lists: a name that changes between file and directory sorts apart on its two sides and
// counts as a deletion and an addition, which is what a change counts). A submodule entry that
// is equal on both sides never shows: the totals of base carry it.
//
// The tree's totals are base's minus the old sides plus the new sides, and the old sides are
// entries of base, so the new sides alone are a lower bound of the tree's totals: once they pass
// bounds, the tree does, and the count stops there with the bound's refusal. Base's totals were
// stored, so base is within the bounds; an old side that is not (a base counted otherwise) is an
// error, not a refusal, and the caller walks the tree instead.
func (r *Repositories) Difference(ctx context.Context, project uuid.UUID, base, tree string, bounds model.TreeBounds) (model.TreeTotals, error) {
	return r.difference(ctx, project, base, tree, countLimit{bounds: bounds, cut: true})
}

// difference is Difference with the limit where it stops.
func (r *Repositories) difference(ctx context.Context, project uuid.UUID, base, tree string, limit countLimit) (model.TreeTotals, error) {
	old, err := parseID(base)
	if err != nil {
		return model.TreeTotals{}, err
	}
	current, err := parseID(tree)
	if err != nil {
		return model.TreeTotals{}, err
	}
	if err := r.Ensure(ctx, project); err != nil {
		return model.TreeTotals{}, err
	}
	ctx, release, err := r.Hold(ctx, project, model.HoldIntake)
	if err != nil {
		return model.TreeTotals{}, err
	}
	defer release()
	counting, err := r.openCounter(ctx, project, limit, true)
	if err != nil {
		return model.TreeTotals{}, err
	}
	difference, err := counting.compare(old, current, 0)
	err = errors.Join(err, counting.close())
	if refusal := counting.refusal(err); refusal != nil {
		return model.TreeTotals{}, refusal
	}
	if err != nil {
		return model.TreeTotals{}, fmt.Errorf("compare %s with %s: %w", base, tree, err)
	}
	return difference, nil
}

// errPassed ends a count whose new sides passed the bounds.
var errPassed = errors.New("the count passed the bounds")

// errOldSide ends a difference whose old side is not within the bounds.
var errOldSide = errors.New("the base tree is not within the bounds")

// counter counts trees through readers of the repository's objects: the new side's trees, the
// old side's (a difference only) and the blobs' sizes, each a cat-file of its own, since a tree is
// read while sizes are asked for and while the other side's tree is read.
type counter struct {
	limit    countLimit
	newTrees *objectReader
	oldTrees *objectReader
	blobs    *objectReader
	// added are the new sides counted so far, the lower bound of the tree's totals; newEntries
	// and oldEntries the entries each side's objects listed so far.
	added      model.TreeTotals
	newEntries int64
	oldEntries int64
	// refused is the refusal of a count that stopped at a structural bound.
	refused error
	// subtrees are the totals of every subtree counted whole, sizes every blob's, by id: each
	// object is read once, however often the trees name it. heights are each counted subtree's
	// longest path below it in bytes, so a subtree named again at another depth is checked against
	// the path bound without being read again.
	subtrees map[objectID]model.TreeTotals
	heights  map[objectID]int
	sizes    map[objectID]int64
	// expanded are each counted subtree's entries, files and directories, every subtree below it
	// counted as often as it is named: git stores a repeated subtree once, but a workspace holds
	// each of its names, so every name of a subtree counted before charges them again against
	// MaximumEntries.
	expanded map[objectID]int64
}

// subtree is a tree entry left to read later: its id and the bytes its name adds to a path.
type subtree struct {
	id         objectID
	nameLength int
}

// openCounter starts the readers of the project's repository, the old side's for a difference.
func (r *Repositories) openCounter(ctx context.Context, project uuid.UUID, limit countLimit, difference bool) (*counter, error) {
	if err := r.Ensure(ctx, project); err != nil {
		return nil, err
	}
	counting := &counter{limit: limit, subtrees: map[objectID]model.TreeTotals{}, heights: map[objectID]int{}, sizes: map[objectID]int64{}, expanded: map[objectID]int64{}}
	var err error
	if counting.newTrees, err = r.openObjects(ctx, project); err != nil {
		return nil, err
	}
	if counting.blobs, err = r.openObjects(ctx, project); err != nil {
		return nil, errors.Join(err, counting.close())
	}
	if difference {
		if counting.oldTrees, err = r.openObjects(ctx, project); err != nil {
			return nil, errors.Join(err, counting.close())
		}
	}
	return counting, nil
}

// close ends every reader.
func (c *counter) close() error {
	var failures []error
	for _, reader := range []*objectReader{c.newTrees, c.oldTrees, c.blobs} {
		if reader != nil {
			failures = append(failures, reader.close())
		}
	}
	return errors.Join(failures...)
}

// refusal answers the refusal of a count that err ended at a bound, nil for any other end.
func (c *counter) refusal(err error) error {
	switch {
	case c.refused != nil && (errors.Is(err, errPassed) || errors.Is(err, c.refused)):
		return c.refused
	case errors.Is(err, errPassed):
		return c.limit.bounds.Cut(c.added)
	default:
		return nil
	}
}

// refuse ends the count at a structural bound of the new side.
func (c *counter) refuse(refusal error) error {
	c.refused = refusal
	return errPassed
}

// checkPath refuses a new side's path of length bytes over model.MaximumPathBytes.
func (c *counter) checkPath(length int, isNew bool) error {
	if isNew && c.limit.cut && length > model.MaximumPathBytes {
		return c.refuse(model.CutPath())
	}
	return nil
}

// add adds a new side's totals to the lower bound; passing the bounds ends the count.
func (c *counter) add(totals model.TreeTotals) error {
	c.added = c.added.Plus(totals)
	if c.limit.passed(c.added) {
		return errPassed
	}
	return nil
}

// leaf counts one entry that is no tree as Walk does: one file, its blob's bytes, a submodule
// entry without bytes.
func (c *counter) leaf(entry treeEntry) (model.TreeTotals, error) {
	if entry.mode == gitlinkMode {
		return model.TreeTotals{Files: 1, Submodules: 1}, nil
	}
	if size, known := c.sizes[entry.id]; known {
		return model.TreeTotals{Files: 1, Bytes: size}, nil
	}
	kind, size, err := c.blobs.info(entry.id)
	if err != nil {
		return model.TreeTotals{}, err
	}
	if kind != "blob" {
		return model.TreeTotals{}, fmt.Errorf("object %s is a %s where a blob is named", entry.id, kind)
	}
	c.sizes[entry.id] = size
	return model.TreeTotals{Files: 1, Bytes: size}, nil
}

// open starts reading a tree of one side and counts its entries against the side's bound.
func (c *counter) open(id objectID, isNew bool) (*treeStream, error) {
	reader, entries := c.oldTrees, &c.oldEntries
	if isNew || reader == nil {
		reader, entries = c.newTrees, &c.newEntries
	}
	stream, err := reader.tree(id, c.limit)
	if err != nil {
		return nil, c.structural(err, isNew)
	}
	stream.entries, stream.isNew, stream.counter = entries, isNew, c
	return stream, nil
}

// structural turns a structural refusal of a side into the count's end: a refusal of the new
// side, an error of the old (errOldSide) that no longer is a refusal (model.Refused), so the
// caller walks the new tree instead.
func (c *counter) structural(err error, isNew bool) error {
	if !model.Refused(err) {
		return err
	}
	if isNew {
		return c.refuse(err)
	}
	return fmt.Errorf("%w: %v", errOldSide, err) //nolint:errorlint // the base's refusal is no refusal of the tree: its sentinel stays out of the chain
}

// count counts a whole tree of one side, at prefix bytes of path above its entries (0 at the
// root, a directory's path and its slash below it): every entry below it, each subtree once. A new
// side's entries add to the lower bound as they are counted, so the count stops at the first entry
// that passes the bounds, the path bound included.
func (c *counter) count(id objectID, isNew bool, prefix int) (model.TreeTotals, error) {
	if totals, counted := c.subtrees[id]; counted {
		return totals, c.countAgain(id, totals, isNew, prefix)
	}
	read, err := c.leaves(id, isNew, prefix)
	if err != nil {
		return model.TreeTotals{}, err
	}
	totals, height, expanded := read.totals, read.height, read.entries
	for _, entry := range read.below {
		counted, err := c.count(entry.id, isNew, prefix+entry.nameLength+1)
		if err != nil {
			return model.TreeTotals{}, err
		}
		totals = totals.Plus(counted)
		height = max(height, entry.nameLength+pathBelow(c.heights[entry.id]))
		expanded += c.expanded[entry.id]
	}
	c.subtrees[id], c.heights[id], c.expanded[id] = totals, height, expanded
	return totals, nil
}

// countAgain counts a subtree counted before where it is named again: its longest path against
// the bound at this depth (an empty subtree has none below it: its own name was checked where it
// is named), and a new side's totals against the bounds.
func (c *counter) countAgain(id objectID, totals model.TreeTotals, isNew bool, prefix int) error {
	if err := c.charge(c.expanded[id], isNew); err != nil {
		return err
	}
	if height := c.heights[id]; height > 0 {
		if err := c.checkPath(prefix+height, isNew); err != nil {
			return err
		}
	}
	if isNew {
		return c.add(totals)
	}
	return nil
}

// charge adds entries a side holds without reading them again (a subtree counted before) to the
// side's entries; past MaximumEntries the side is refused as a tree read past it would be.
func (c *counter) charge(entries int64, isNew bool) error {
	side := &c.oldEntries
	if isNew || c.oldTrees == nil {
		side = &c.newEntries
	}
	*side += entries
	if c.limit.tooManyEntries(*side) {
		return c.structural(c.limit.bounds.CutEntries(), isNew)
	}
	return nil
}

// pathBelow is what a subtree whose longest path below it is height adds to its name: the slash and
// that path, nothing for an empty subtree, below which no path goes on.
func pathBelow(height int) int {
	if height == 0 {
		return 0
	}
	return 1 + height
}

// readTree is one tree read: its leaves' totals, its longest name, its entries and its subtrees.
type readTree struct {
	totals  model.TreeTotals
	height  int
	entries int64
	below   []subtree
}

// leaves reads one tree and counts its leaves, and answers its longest name; its subtrees it
// answers, to be read once this tree is, its reader then being free.
func (c *counter) leaves(id objectID, isNew bool, prefix int) (readTree, error) {
	stream, err := c.open(id, isNew)
	if err != nil {
		return readTree{}, err
	}
	var read readTree
	for {
		entry, more, err := stream.next()
		if err != nil || !more {
			return read, err
		}
		read.height = max(read.height, len(entry.name))
		read.entries++
		if err := c.checkPath(prefix+len(entry.name), isNew); err != nil {
			return readTree{}, err
		}
		if entry.mode == treeMode {
			read.below = append(read.below, subtree{id: entry.id, nameLength: len(entry.name)})
			continue
		}
		counted, err := c.leaf(entry)
		if err != nil {
			return readTree{}, err
		}
		read.totals = read.totals.Plus(counted)
		if isNew {
			if err := c.add(counted); err != nil {
				return readTree{}, err
			}
		}
	}
}

// pending is what a comparison of two trees found to count once both are read: subtrees whose
// ids differ, and subtrees on one side only, each with the length of its name.
type pending struct {
	pairs   []pair
	removed []subtree
	added   []subtree
}

// pair is a name that is a tree on both sides, with other ids.
type pair struct {
	old, current objectID
	nameLength   int
}

// compare answers the difference of tree current to tree old, two trees whose ids differ, at
// prefix bytes of path above their entries.
func (c *counter) compare(old, current objectID, prefix int) (model.TreeTotals, error) {
	before, err := c.open(old, false)
	if err != nil {
		return model.TreeTotals{}, err
	}
	after, err := c.open(current, true)
	if err != nil {
		return model.TreeTotals{}, err
	}
	difference, later, err := c.merge(before, after, prefix)
	if err != nil {
		return model.TreeTotals{}, err
	}
	for _, changed := range later.pairs {
		below, err := c.compare(changed.old, changed.current, prefix+changed.nameLength+1)
		if err != nil {
			return model.TreeTotals{}, err
		}
		difference = difference.Plus(below)
	}
	for _, gone := range later.removed {
		counted, err := c.count(gone.id, false, prefix+gone.nameLength+1)
		if err != nil {
			return model.TreeTotals{}, err
		}
		difference = difference.Minus(counted)
	}
	for _, added := range later.added {
		counted, err := c.count(added.id, true, prefix+added.nameLength+1)
		if err != nil {
			return model.TreeTotals{}, err
		}
		difference = difference.Plus(counted)
	}
	return difference, nil
}

// merge walks the entries of two trees in git's order and counts the leaves that differ; what
// needs another tree read is left for later.
func (c *counter) merge(before, after *treeStream, prefix int) (model.TreeTotals, pending, error) {
	var difference model.TreeTotals
	var later pending
	old, hasOld, err := before.next()
	if err != nil {
		return model.TreeTotals{}, pending{}, err
	}
	current, hasCurrent, err := after.next()
	if err != nil {
		return model.TreeTotals{}, pending{}, err
	}
	for hasOld || hasCurrent {
		order := 0
		switch {
		case !hasCurrent:
			order = -1
		case !hasOld:
			order = 1
		default:
			order = compareNames(old, current)
		}
		change, err := c.step(order, old, current, &later, prefix)
		if err != nil {
			return model.TreeTotals{}, pending{}, err
		}
		difference = difference.Plus(change)
		if order <= 0 {
			if old, hasOld, err = before.next(); err != nil {
				return model.TreeTotals{}, pending{}, err
			}
		}
		if order >= 0 {
			if current, hasCurrent, err = after.next(); err != nil {
				return model.TreeTotals{}, pending{}, err
			}
		}
	}
	return difference, later, nil
}

// step counts one step of a merge: the old entry alone (order < 0), the new one alone (order > 0),
// or both, of one name, at prefix bytes of path. A new entry's path is checked against the bound.
func (c *counter) step(order int, old, current treeEntry, later *pending, prefix int) (model.TreeTotals, error) {
	if order >= 0 {
		if err := c.checkPath(prefix+len(current.name), true); err != nil {
			return model.TreeTotals{}, err
		}
	}
	switch {
	case order < 0:
		return c.removeEntry(old, later)
	case order > 0:
		return c.addEntry(current, later)
	case old.mode == current.mode && old.id == current.id:
		return model.TreeTotals{}, nil
	case old.mode == treeMode && current.mode == treeMode:
		later.pairs = append(later.pairs, pair{old: old.id, current: current.id, nameLength: len(current.name)})
		return model.TreeTotals{}, nil
	default:
		return c.replaceEntry(old, current, later)
	}
}

// removeEntry counts an old side that goes: a leaf at once, a subtree later.
func (c *counter) removeEntry(entry treeEntry, later *pending) (model.TreeTotals, error) {
	if entry.mode == treeMode {
		later.removed = append(later.removed, subtree{id: entry.id, nameLength: len(entry.name)})
		return model.TreeTotals{}, nil
	}
	gone, err := c.leaf(entry)
	return model.TreeTotals{}.Minus(gone), err
}

// addEntry counts a new side: a leaf at once, against the bounds, a subtree later.
func (c *counter) addEntry(entry treeEntry, later *pending) (model.TreeTotals, error) {
	if entry.mode == treeMode {
		later.added = append(later.added, subtree{id: entry.id, nameLength: len(entry.name)})
		return model.TreeTotals{}, nil
	}
	added, err := c.leaf(entry)
	if err != nil {
		return model.TreeTotals{}, err
	}
	return added, c.add(added)
}

// replaceEntry counts an entry whose old side gives way to its new one.
func (c *counter) replaceEntry(old, current treeEntry, later *pending) (model.TreeTotals, error) {
	gone, err := c.removeEntry(old, later)
	if err != nil {
		return model.TreeTotals{}, err
	}
	added, err := c.addEntry(current, later)
	return gone.Plus(added), err
}

// compareNames orders two entries as git sorts a tree: by name, a tree's name followed by '/'.
func compareNames(left, right treeEntry) int {
	common := min(len(left.name), len(right.name))
	if order := bytes.Compare(left.name[:common], right.name[:common]); order != 0 {
		return order
	}
	return int(left.after(common)) - int(right.after(common))
}

// objectID is an object's binary id; SHA-1 fills 20 of its bytes, SHA-256 all 32.
type objectID struct {
	bytes  [32]byte
	length uint8
}

func parseID(text string) (objectID, error) {
	var id objectID
	if len(text) != 40 && len(text) != 64 {
		return id, fmt.Errorf("%q is no object id", text)
	}
	if _, err := hex.Decode(id.bytes[:], []byte(text)); err != nil {
		return id, fmt.Errorf("%q is no object id: %w", text, err)
	}
	id.length = uint8(len(text) / 2) //nolint:gosec // G115: 20 or 32
	return id, nil
}

func (id objectID) String() string { return hex.EncodeToString(id.bytes[:id.length]) }

// treeEntry is one entry of a tree object: its mode, its name (valid until the next entry is
// read) and its object id.
type treeEntry struct {
	mode uint32
	name []byte
	id   objectID
}

// after is the byte that follows the entry's name at position in git's order: '/' for a tree, 0
// at its end otherwise, the name's own byte before.
func (e treeEntry) after(position int) byte {
	switch {
	case position < len(e.name):
		return e.name[position]
	case position == len(e.name) && e.mode == treeMode:
		return '/'
	default:
		return 0
	}
}

// objectReader reads objects of a repository through one `git cat-file --batch-command` in a
// process group of its own. Its pipes are the operating system's, handed to git as they are, so
// no goroutine copies them: when ctx ends or the reader closes, git is killed, its ends of the
// pipes close with it, and a read or write blocked on the other ends returns.
type objectReader struct {
	// ctx is the caller's: its end is why a read fails once git is killed (failed).
	ctx      context.Context //nolint:containedctx // the caller's, read by failed after git's kill
	requests *os.File
	answers  *bufio.Reader
	answered *os.File
	stop     func()
	done     chan error
	// broken is set once an answer was left unread: the reader takes no more requests.
	broken  bool
	request []byte
}

// answerBuffer holds one answer's header or one entry's mode and name.
const answerBuffer = model.MaximumNameBytes + 64

// openObjects starts a cat-file of the project's repository.
func (r *Repositories) openObjects(ctx context.Context, project uuid.UUID) (*objectReader, error) {
	gitInput, requests, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	answered, gitOutput, err := os.Pipe()
	if err != nil {
		return nil, errors.Join(err, gitInput.Close(), requests.Close())
	}
	reading, stop := context.WithCancel(ctx)
	reader := &objectReader{ctx: ctx, requests: requests, answers: bufio.NewReaderSize(answered, answerBuffer), answered: answered, stop: stop, done: make(chan error, 1)}
	go func() {
		defer func() { // CON-001: a panic here ends the reader, not the server
			if recovered := recover(); recovered != nil {
				reader.done <- errors.Join(fmt.Errorf("the object reader panicked: %v", recovered), gitInput.Close(), gitOutput.Close())
			}
		}()
		_, err := r.git(reading, r.Path(project), gitCall{arguments: []string{"cat-file", "--batch-command"}, stdin: gitInput, stdout: gitOutput, ownGroup: true})
		// git is gone: its ends close, so a blocked read sees the end and a blocked write fails.
		reader.done <- errors.Join(err, gitInput.Close(), gitOutput.Close())
	}()
	return reader, nil
}

// close ends the cat-file: its input closes (it ends by itself once it answered), it is killed
// if it does not, and the reader's own ends close, so nothing stays blocked on them.
func (o *objectReader) close() error {
	failures := []error{o.requests.Close()}
	o.stop()
	failures = append(failures, o.answered.Close())
	err := <-o.done
	if errors.Is(err, context.Canceled) {
		err = nil // killed by close itself, its work done
	}
	return errors.Join(append(failures, err)...)
}

// failed answers a read or write of the reader that failed: once the caller's context ended, its
// end killed git and is the error, so a caller sees context.Canceled or DeadlineExceeded, with
// the read's own failure (an EOF of the killed git's pipe) as its detail.
func (o *objectReader) failed(err error) error {
	if ended := o.ctx.Err(); ended != nil {
		return fmt.Errorf("%w (%v)", ended, err) //nolint:errorlint // the read's failure is a detail, not a cause
	}
	return err
}

// header asks for one object and reads its answer's header: type and size.
func (o *objectReader) header(command string, id objectID) (string, int64, error) {
	if o.broken {
		return "", 0, errors.New("an answer of the object reader was left unread")
	}
	o.request = append(append(append(o.request[:0], command...), ' '), id.String()...)
	o.request = append(o.request, '\n')
	if _, err := o.requests.Write(o.request); err != nil {
		o.broken = true
		return "", 0, o.failed(fmt.Errorf("ask for %s: %w", id, err))
	}
	line, err := o.answers.ReadSlice('\n')
	if err != nil {
		o.broken = true
		return "", 0, o.failed(fmt.Errorf("read %s: %w", id, err))
	}
	fields := bytes.Fields(line)
	if len(fields) != 3 {
		o.broken = true
		return "", 0, fmt.Errorf("object %s: %q", id, bytes.TrimSpace(line))
	}
	size, err := strconv.ParseInt(string(fields[2]), 10, 64)
	if err != nil || size < 0 {
		o.broken = true
		return "", 0, fmt.Errorf("the size of %s: %q", id, fields[2])
	}
	return string(fields[1]), size, nil
}

// info answers an object's type and size.
func (o *objectReader) info(id objectID) (string, int64, error) {
	return o.header("info", id)
}

// tree starts reading a tree object's entries; one larger than the limit allows is refused from
// its size alone, before git reads it. Every other request waits until the stream ended.
func (o *objectReader) tree(id objectID, limit countLimit) (*treeStream, error) {
	// `info` first: git answers it from the object's header, while `contents` inflates the whole
	// object in git's memory before a byte of it is written, so a tree object too large is
	// refused before git ever holds it.
	kind, size, err := o.info(id)
	if err != nil {
		return nil, err
	}
	if kind != "tree" {
		return nil, fmt.Errorf("object %s is a %s where a tree is named", id, kind)
	}
	if limit.tooLarge(size) {
		return nil, limit.bounds.CutTreeObject(size)
	}
	if _, size, err = o.header("contents", id); err != nil {
		return nil, err
	}
	o.broken = true // until the stream read its end
	return &treeStream{reader: o, remaining: size, idLength: int(id.length), limit: limit}, nil
}

// treeStream reads the entries of one tree object, "<mode> <name>\x00<binary id>" each, one at a
// time, into one entry it reuses.
type treeStream struct {
	reader    *objectReader
	remaining int64
	idLength  int
	limit     countLimit
	entry     treeEntry
	// entries counts the entries of the stream's side; isNew says which side; counter refuses.
	entries *int64
	isNew   bool
	counter *counter
}

// next answers the next entry, false at the tree's end.
func (s *treeStream) next() (treeEntry, bool, error) {
	answers := s.reader.answers
	if s.remaining == 0 {
		if _, err := answers.Discard(1); err != nil { // the answer's closing newline
			return treeEntry{}, false, s.reader.failed(fmt.Errorf("read the end of a tree: %w", err))
		}
		s.reader.broken = false
		return treeEntry{}, false, nil
	}
	*s.entries++
	if s.limit.tooManyEntries(*s.entries) {
		return treeEntry{}, false, s.counter.structural(s.limit.bounds.CutEntries(), s.isNew)
	}
	mode, err := answers.ReadSlice(' ')
	if err != nil {
		return treeEntry{}, false, s.reader.failed(fmt.Errorf("a tree entry's mode: %w", err))
	}
	parsed, err := strconv.ParseUint(string(mode[:len(mode)-1]), 8, 32)
	if err != nil {
		return treeEntry{}, false, fmt.Errorf("a tree entry's mode %q: %w", mode, err)
	}
	s.entry.mode = uint32(parsed)
	name, err := answers.ReadSlice(0)
	if errors.Is(err, bufio.ErrBufferFull) || len(name) > model.MaximumNameBytes+1 {
		return treeEntry{}, false, s.counter.structural(model.CutName(), s.isNew)
	}
	if err != nil {
		return treeEntry{}, false, s.reader.failed(fmt.Errorf("a tree entry's name: %w", err))
	}
	s.entry.name = append(s.entry.name[:0], name[:len(name)-1]...)
	s.entry.id = objectID{length: uint8(s.idLength)} //nolint:gosec // G115: 20 or 32
	if _, err := io.ReadFull(answers, s.entry.id.bytes[:s.idLength]); err != nil {
		return treeEntry{}, false, s.reader.failed(fmt.Errorf("a tree entry's id: %w", err))
	}
	s.remaining -= int64(len(mode) + len(name) + s.idLength)
	if s.remaining < 0 {
		return treeEntry{}, false, errors.New("a tree entry runs past its tree")
	}
	return s.entry, true, nil
}
