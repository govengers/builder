package git

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
)

// The counts of B92. Both read the repository's own object index and stream git's output, so a
// tree of any size costs memory in proportion to its longest path (Walk) or to its changed
// entries (Difference), never to the tree. The caller's context bounds the time.

// gitlinkMode is the mode of a submodule's entry in a tree.
const gitlinkMode = "160000"

// absentMode is the mode diff-tree gives the side of an entry that does not exist.
const absentMode = "000000"

// emptyTree is git's empty tree, the source of no attributes.
const emptyTree = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"

// TreeOf answers the tree of commit, peeled as Checkout peels it (B69): model.ErrCommitNotFound
// when the repository lacks the object or it is no commit, a tree or a tag of one, so a run with
// ref is counted only for what its execution can check out.
func (r *Repositories) TreeOf(ctx context.Context, project uuid.UUID, commit string) (string, error) {
	if err := r.Ensure(ctx, project); err != nil {
		return "", err
	}
	output, err := r.git(ctx, r.Path(project), gitCall{arguments: []string{"rev-parse", "--verify", "--quiet", commit + "^{commit}^{tree}"}})
	if process.ExitCode(err) > 0 {
		return "", fmt.Errorf("the tree of %s: %w", commit, model.ErrCommitNotFound)
	}
	if err != nil {
		return "", fmt.Errorf("the tree of %s: %w", commit, err)
	}
	return string(bytes.TrimSpace(output)), nil
}

// Walk counts every entry of revision's tree with one `git ls-tree -r -l` (B71, B92), a commit or
// a tree; model.ErrCommitNotFound when the repository lacks it.
func (r *Repositories) Walk(ctx context.Context, project uuid.UUID, revision string) (model.TreeTotals, error) {
	if err := r.Ensure(ctx, project); err != nil {
		return model.TreeTotals{}, err
	}
	if _, err := r.git(ctx, r.Path(project), gitCall{arguments: []string{"cat-file", "-e", revision + "^{tree}"}}); err != nil {
		if process.ExitCode(err) > 0 {
			return model.TreeTotals{}, fmt.Errorf("count %s: %w", revision, model.ErrCommitNotFound)
		}
		return model.TreeTotals{}, err
	}
	sizes := &treeSizes{}
	if _, err := r.git(ctx, r.Path(project), gitCall{arguments: []string{"ls-tree", "-r", "-l", "-z", "--full-tree", revision}, stdout: sizes}); err != nil {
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

// Difference answers what to add to the totals of tree base to get those of tree (B92): `git
// diff-tree -r -z --no-renames` lists every leaf entry that differs, and each side of it counts as
// Walk counts an entry. An entry that is absent on one side (added, deleted) counts on the other
// alone; a changed or type-changed entry leaves its old side and takes its new one. The sizes of
// the differing blobs come from one `cat-file --batch-check`. A submodule entry that is equal on
// both sides never shows: the totals of base carry it.
func (r *Repositories) Difference(ctx context.Context, project uuid.UUID, base, tree string) (model.TreeTotals, error) {
	entries := &treeDifference{}
	if _, err := r.git(ctx, r.Path(project), gitCall{
		arguments: []string{"diff-tree", "-r", "-z", "--no-renames", "--no-commit-id", base, tree}, stdout: entries,
	}); err != nil {
		return model.TreeTotals{}, fmt.Errorf("compare %s with %s: %w", base, tree, err)
	}
	if entries.err != nil {
		return model.TreeTotals{}, entries.err
	}
	sizes, err := r.blobSizes(ctx, project, entries.blobs)
	if err != nil {
		return model.TreeTotals{}, err
	}
	difference := entries.totals
	for _, blob := range entries.blobs {
		difference.Bytes += blob.sign * sizes[blob.object]
	}
	return difference, nil
}

// blobSizes answers the size of each blob, read in one `cat-file --batch-check` for all of them.
func (r *Repositories) blobSizes(ctx context.Context, project uuid.UUID, blobs []signedBlob) (map[string]int64, error) {
	sizes := make(map[string]int64, len(blobs))
	if len(blobs) == 0 {
		return sizes, nil
	}
	var input strings.Builder
	for _, blob := range blobs {
		if _, asked := sizes[blob.object]; !asked {
			sizes[blob.object] = 0
			input.WriteString(blob.object + "\n")
		}
	}
	answers := &blobAnswers{sizes: sizes}
	if _, err := r.git(ctx, r.Path(project), gitCall{
		arguments: []string{"cat-file", "--batch-check=%(objectname) %(objecttype) %(objectsize)"}, stdin: strings.NewReader(input.String()), stdout: answers,
	}); err != nil {
		return nil, fmt.Errorf("sizes of the changed blobs: %w", err)
	}
	return sizes, answers.err
}

// treeSizes counts the entries of `git ls-tree -r -l -z` as they stream by: "<mode> <type> <id>
// <size>\t<path>\x00" per entry, "-" as the size of a submodule entry.
type treeSizes struct {
	totals  model.TreeTotals
	partial []byte
	err     error
}

func (t *treeSizes) Write(data []byte) (int, error) {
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

// signedBlob is a blob whose size the difference adds (sign 1) or takes away (sign -1).
type signedBlob struct {
	object string
	sign   int64
}

// treeDifference reads `git diff-tree -r -z --no-renames` as it streams by: per entry
// ":<old mode> <new mode> <old id> <new id> <status>\x00<path>\x00". It counts files and
// submodules at once and collects the blobs whose sizes it needs.
type treeDifference struct {
	totals  model.TreeTotals
	blobs   []signedBlob
	partial []byte
	header  string // the header of an entry whose path is still to come
	err     error
}

func (d *treeDifference) Write(data []byte) (int, error) {
	d.partial = append(d.partial, data...)
	for {
		end := bytes.IndexByte(d.partial, 0)
		if end < 0 {
			return len(data), nil
		}
		field := string(d.partial[:end])
		d.partial = d.partial[end+1:]
		if d.header == "" {
			d.header = field
			continue
		}
		d.entry(d.header) // field is the entry's path, which the totals do not need
		d.header = ""
	}
}

// entry adds one differing entry: its old side taken away, its new side added.
func (d *treeDifference) entry(header string) {
	fields := strings.Fields(strings.TrimPrefix(header, ":"))
	if len(fields) != 5 {
		d.err = errors.Join(d.err, fmt.Errorf("an entry of diff-tree that is not two modes, two ids and a status: %q", header))
		return
	}
	d.side(fields[0], fields[2], -1)
	d.side(fields[1], fields[3], 1)
}

func (d *treeDifference) side(mode, object string, sign int64) {
	switch mode {
	case absentMode:
	case gitlinkMode:
		d.totals.Files += sign
		d.totals.Submodules += sign
	default:
		d.totals.Files += sign
		d.blobs = append(d.blobs, signedBlob{object: object, sign: sign})
	}
}

// blobAnswers reads the answers of `cat-file --batch-check`, one line per blob, into the sizes
// asked for.
type blobAnswers struct {
	sizes   map[string]int64
	partial []byte
	err     error
}

func (b *blobAnswers) Write(data []byte) (int, error) {
	b.partial = append(b.partial, data...)
	for {
		end := bytes.IndexByte(b.partial, '\n')
		if end < 0 {
			return len(data), nil
		}
		b.answer(string(b.partial[:end]))
		b.partial = b.partial[end+1:]
	}
}

func (b *blobAnswers) answer(line string) {
	fields := strings.Fields(line)
	if len(fields) != 3 || fields[1] != "blob" {
		b.err = errors.Join(b.err, fmt.Errorf("a changed entry that is no blob of the repository: %q", line))
		return
	}
	size, err := strconv.ParseInt(fields[2], 10, 64)
	if err != nil {
		b.err = errors.Join(b.err, fmt.Errorf("the size of %s: %w", fields[0], err))
		return
	}
	b.sizes[fields[0]] = size
}
