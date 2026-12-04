package git

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
)

// The mirror's namespace in a project's repository (B111): the origin's branches, hidden from
// every advertisement, and the URL generation the mirror was published under.
const (
	mirrorRefs          = "refs/origin/heads/"
	mirrorGenerationRef = "refs/origin/generation"
)

// MirrorRefUpdate is one change of a mirror ref: Old empty creates, New empty deletes.
type MirrorRefUpdate struct {
	Branch string
	Old    string
	New    string
}

// MirrorHeads answers the mirror's branches and their heads.
func (r *Repositories) MirrorHeads(ctx context.Context, project uuid.UUID) (map[string]string, error) {
	if err := r.Ensure(ctx, project); err != nil {
		return nil, err
	}
	output, err := r.git(ctx, r.Path(project), gitCall{arguments: []string{"for-each-ref", "--format=%(objectname) %(refname)", mirrorRefs}})
	if err != nil {
		return nil, err
	}
	heads := map[string]string{}
	for line := range strings.Lines(string(output)) {
		id, name, _ := strings.Cut(strings.TrimSuffix(line, "\n"), " ")
		heads[strings.TrimPrefix(name, mirrorRefs)] = id
	}
	return heads, nil
}

// MarkMirror makes sure the mirror is marked with the project's URL generation (B111): a mirror
// marked with another, or not at all, is emptied and marked in one transaction, so a mirror of a
// former origin is never published into or indexed. It answers whether it emptied anything.
func (r *Repositories) MarkMirror(ctx context.Context, project uuid.UUID, urlGeneration int64) (bool, error) {
	marker, err := r.generationMarker(ctx, project, urlGeneration)
	if err != nil {
		return false, err
	}
	current, err := r.refValue(ctx, project, mirrorGenerationRef)
	if err != nil {
		return false, err
	}
	if current == marker {
		return false, nil
	}
	return true, r.ResetMirror(ctx, project, urlGeneration)
}

// ResetMirror deletes every mirror branch and marks the mirror with urlGeneration in one
// transaction: the step of a change of originUrl before its commit (B110), and MarkMirror's.
func (r *Repositories) ResetMirror(ctx context.Context, project uuid.UUID, urlGeneration int64) error {
	marker, err := r.generationMarker(ctx, project, urlGeneration)
	if err != nil {
		return err
	}
	heads, err := r.MirrorHeads(ctx, project)
	if err != nil {
		return err
	}
	var commands strings.Builder
	for branch, id := range heads {
		fmt.Fprintf(&commands, "delete %s%s %s\n", mirrorRefs, branch, id)
	}
	fmt.Fprintf(&commands, "update %s %s\n", mirrorGenerationRef, marker)
	_, err = r.git(ctx, r.Path(project), gitCall{arguments: []string{"update-ref", "--stdin"}, stdin: strings.NewReader(commands.String())})
	return err
}

// PublishMirror changes mirror refs in one `git update-ref --stdin` transaction, every old value
// checked and `refs/origin/generation` verified at urlGeneration: a fetch of a former origin
// publishes nothing (model.ErrMirrorGenerationMoved), and a ref that moved meanwhile fails the
// whole transaction.
func (r *Repositories) PublishMirror(ctx context.Context, project uuid.UUID, urlGeneration int64, updates []MirrorRefUpdate) error {
	if len(updates) == 0 {
		return nil
	}
	marker, err := r.generationMarker(ctx, project, urlGeneration)
	if err != nil {
		return err
	}
	if current, err := r.refValue(ctx, project, mirrorGenerationRef); err != nil {
		return err
	} else if current != marker {
		return model.ErrMirrorGenerationMoved
	}
	var commands strings.Builder
	fmt.Fprintf(&commands, "verify %s %s\n", mirrorGenerationRef, marker)
	for _, update := range updates {
		if !model.ValidBranchName(update.Branch) {
			return fmt.Errorf("git: mirror branch %q", update.Branch)
		}
		name := mirrorRefs + update.Branch
		switch {
		case update.Old == "":
			fmt.Fprintf(&commands, "create %s %s\n", name, update.New)
		case update.New == "":
			fmt.Fprintf(&commands, "delete %s %s\n", name, update.Old)
		default:
			fmt.Fprintf(&commands, "update %s %s %s\n", name, update.New, update.Old)
		}
	}
	_, err = r.git(ctx, r.Path(project), gitCall{arguments: []string{"update-ref", "--stdin"}, stdin: strings.NewReader(commands.String())})
	if err != nil {
		if current, readErr := r.refValue(ctx, project, mirrorGenerationRef); readErr == nil && current != marker {
			return model.ErrMirrorGenerationMoved
		}
		return fmt.Errorf("git: publish the mirror: %w", err)
	}
	return nil
}

// generationMarker is the blob that names a URL generation, written into the project's objects.
func (r *Repositories) generationMarker(ctx context.Context, project uuid.UUID, urlGeneration int64) (string, error) {
	if err := r.Ensure(ctx, project); err != nil {
		return "", err
	}
	output, err := r.git(ctx, r.Path(project), gitCall{
		arguments: []string{"hash-object", "-w", "--stdin"}, stdin: strings.NewReader(strconv.FormatInt(urlGeneration, 10) + "\n"),
	})
	if err != nil {
		return "", err
	}
	return string(bytes.TrimSpace(output)), nil
}

// refValue answers a ref's object id, empty when the ref does not exist.
func (r *Repositories) refValue(ctx context.Context, project uuid.UUID, name string) (string, error) {
	output, err := r.git(ctx, r.Path(project), gitCall{arguments: []string{"rev-parse", "--quiet", "--verify", name}})
	if process.ExitCode(err) == 1 {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return string(bytes.TrimSpace(output)), nil
}

// FirstParentForward says whether old is on the first-parent chain of new (B114's "forward"),
// read in a step's scratch repository, which holds both through its pack and its borrowed store.
// It walks only the commits new adds to old's history.
func (r *Repositories) FirstParentForward(ctx context.Context, directory, old, new string) (bool, error) {
	if old == new {
		return true, nil
	}
	output, err := r.git(ctx, directory, gitCall{
		configuration: scratchConfiguration, arguments: []string{"rev-list", "--first-parent", "--parents", new, "^" + old},
	})
	if err != nil {
		return false, err
	}
	lines := strings.Split(strings.TrimSpace(string(output)), "\n")
	last := strings.Fields(lines[len(lines)-1]) // the oldest commit of the chain new adds
	return len(last) >= 2 && last[1] == old, nil
}

// ImportMirror links a validated step's pack and its index into the project's repository, the
// pack before its index (git sees a pack by its index). A refetch's pack whose every object the
// repository already holds is not linked (B111: a restored branch costs no duplicate pack); it
// answers whether it linked.
func (r *Repositories) ImportMirror(ctx context.Context, project uuid.UUID, fetched *MirrorFetched) (bool, error) {
	if fetched.Pack == "" {
		return false, nil
	}
	if fetched.Refetched {
		present, err := r.holdsEveryObject(ctx, project, fetched)
		if err != nil || present {
			return false, err
		}
	}
	target := filepath.Join(r.Path(project), "objects", "pack")
	base := strings.TrimSuffix(fetched.Pack, ".pack")
	for _, extension := range []string{".pack", ".rev", ".idx"} {
		source := base + extension
		if _, err := os.Stat(source); errors.Is(err, fs.ErrNotExist) && extension == ".rev" {
			continue // an optional reverse index
		}
		if err := os.Link(source, filepath.Join(target, filepath.Base(source))); err != nil && !errors.Is(err, fs.ErrExist) {
			return false, fmt.Errorf("git: import %s: %w", filepath.Base(source), err)
		}
	}
	return true, nil
}

// holdsEveryObject says whether the project's repository already holds every object of the pack,
// read name by name from the pack's mapped index into one cat-file process.
func (r *Repositories) holdsEveryObject(ctx context.Context, project uuid.UUID, fetched *MirrorFetched) (bool, error) {
	index, err := openPackIndex(indexOf(fetched.Pack))
	if err != nil {
		return false, err
	}
	defer index.close()
	reader, writer := io.Pipe()
	go func() {
		var line [2*indexNameLength + 1]byte
		for position := range index.count {
			hex.Encode(line[:2*indexNameLength], index.name(position))
			line[2*indexNameLength] = '\n'
			if _, err := writer.Write(line[:]); err != nil {
				return
			}
		}
		_ = writer.Close()
	}()
	missing := false
	lines := &lineWriter{line: func(line []byte) error {
		missing = missing || bytes.HasSuffix(line, []byte(" missing"))
		return nil
	}}
	_, err = r.git(ctx, r.Path(project), gitCall{arguments: []string{"cat-file", "--batch-check=%(objectname)"}, stdin: reader, stdout: lines})
	_ = reader.Close() // ends the writer when cat-file stopped early
	if err != nil {
		return false, err
	}
	return !missing, lines.close()
}

// RepositoryBytes is the size of a project's object files as they are now: packs with their
// indexes and loose objects, read from the files each time (B111's present pack bytes, B117).
func (r *Repositories) RepositoryBytes(project uuid.UUID) (int64, error) {
	var total int64
	objects := filepath.Join(r.Path(project), "objects")
	err := filepath.WalkDir(objects, func(path string, entry fs.DirEntry, err error) error {
		switch {
		case errors.Is(err, fs.ErrNotExist):
			return nil
		case err != nil:
			return err
		case entry.IsDir():
			if path != objects && filepath.Base(path) == "info" {
				return filepath.SkipDir
			}
			return nil
		}
		information, err := entry.Info()
		if err != nil {
			return err
		}
		total += information.Size()
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("git: size of %s: %w", objects, err)
	}
	return total, nil
}
