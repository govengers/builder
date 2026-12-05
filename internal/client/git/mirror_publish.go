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
	mirrorNamespace     = "refs/origin/"
	mirrorRefs          = mirrorNamespace + "heads/"
	mirrorGenerationRef = mirrorNamespace + "generation"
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
// former origin is never published into or indexed. It answers whether it emptied anything. Its
// caller holds the project's lock: a reset is a transaction of the mirror's refs.
func (r *Repositories) MarkMirror(ctx context.Context, project uuid.UUID, urlGeneration int64) (bool, error) {
	marker, err := r.generationMarker(ctx, project, urlGeneration)
	if err != nil {
		return false, err
	}
	if err := r.hideMirror(ctx, project); err != nil {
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

// hideMirror keeps refs/origin/ out of every advertisement of the project's repository (B111):
// receive-pack's to a pusher and upload-pack's to a fetch by path. It is the repository's own
// configuration, so every git that serves it reads it; written once, before the first mirror ref.
func (r *Repositories) hideMirror(ctx context.Context, project uuid.UUID) error {
	output, err := r.git(ctx, r.Path(project), gitCall{arguments: []string{"config", "--get-all", "transfer.hideRefs"}})
	if err != nil && process.ExitCode(err) != 1 { // 1: the key is not set
		return err
	}
	for line := range strings.Lines(string(output)) {
		if strings.TrimSpace(line) == mirrorNamespace {
			return nil
		}
	}
	_, err = r.git(ctx, r.Path(project), gitCall{arguments: []string{"config", "--add", "transfer.hideRefs", mirrorNamespace}})
	return err
}

// ResetMirror deletes every mirror branch and marks the mirror with urlGeneration in one
// transaction: the step of a change of originUrl before its commit (B110), and MarkMirror's. The
// caller holds the project's lock, as for every transaction of the mirror's refs.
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
	return r.mirrorTransaction(ctx, project, commands.String())
}

// mirrorTransaction runs one `git update-ref --stdin` transaction of the mirror's refs. The caller
// holds the project's lock (B114), under which the server alone writes refs/origin/: a lock file
// there is one a transaction left when it was killed, and it is removed first, else every later
// transaction naming its ref would fail. git is ended with SIGTERM, never a kill mid-transaction,
// so it removes its own lock files.
func (r *Repositories) mirrorTransaction(ctx context.Context, project uuid.UUID, commands string) error {
	if err := removeMirrorLocks(r.Path(project)); err != nil {
		return err
	}
	_, err := r.git(ctx, r.Path(project), gitCall{refs: r.Path(project), arguments: []string{"update-ref", "--stdin"}, stdin: strings.NewReader(commands), interrupt: true})
	return err
}

// removeMirrorLocks removes the lock files below a repository's refs/origin/ (B111), through
// os.Root, so no link leads the removal out of the repository.
func removeMirrorLocks(repository string) error {
	root, err := os.OpenRoot(repository)
	if err != nil {
		return fmt.Errorf("git: remove the mirror's lock files: %w", err)
	}
	defer func() { _ = root.Close() }()
	err = fs.WalkDir(root.FS(), "refs/origin", func(path string, entry fs.DirEntry, err error) error {
		switch {
		case errors.Is(err, fs.ErrNotExist):
			return nil
		case err != nil:
			return err
		case !entry.IsDir() && strings.HasSuffix(entry.Name(), ".lock"):
			if err := root.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("git: remove the mirror's lock files: %w", err)
	}
	return nil
}

// PublishMirror changes mirror refs in one `git update-ref --stdin` transaction, every old value
// checked and `refs/origin/generation` verified at urlGeneration inside it: a fetch of a former
// origin publishes nothing (model.ErrMirrorGenerationMoved), and a ref that moved meanwhile fails
// the whole transaction. A failure's text is bounded: it carries ref names the origin chose.
func (r *Repositories) PublishMirror(ctx context.Context, project uuid.UUID, urlGeneration int64, updates []MirrorRefUpdate) error {
	if len(updates) == 0 {
		return nil
	}
	marker, err := r.generationMarker(ctx, project, urlGeneration)
	if err != nil {
		return err
	}
	var commands strings.Builder
	fmt.Fprintf(&commands, "verify %s %s\n", mirrorGenerationRef, marker)
	for _, update := range updates {
		if !model.ValidBranchName(update.Branch) {
			return fmt.Errorf("git: mirror branch %q", model.OriginExcerpt(update.Branch))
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
	err = r.mirrorTransaction(ctx, project, commands.String())
	if err == nil {
		return nil
	}
	if current, readErr := r.refValue(ctx, project, mirrorGenerationRef); readErr == nil && current != marker {
		return model.ErrMirrorGenerationMoved
	}
	var exitError *process.ExitError
	if errors.As(err, &exitError) {
		return fmt.Errorf("git: publish the mirror: exit status %d: %s", exitError.Code, model.OriginExcerpt(exitError.Stderr))
	}
	return fmt.Errorf("git: publish the mirror: %w", err)
}

// generationMarker is the blob that names a URL generation, written into the project's objects
// every time: a marker a window deleted under its ref is written again by the next mark.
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
// read in a step's scratch repository, which holds both through its pack and its borrowed store,
// under the step's limits like every git process of a step (B111). It walks only the commits new
// adds to old's history and keeps only the last line of the walk: the oldest commit of the chain.
func (r *Repositories) FirstParentForward(ctx context.Context, directory, old, new string, limits model.FetchLimits) (bool, error) {
	if old == new {
		return true, nil
	}
	var last []byte
	lines := &lineWriter{line: func(line []byte) error {
		last = append(last[:0], line...)
		return nil
	}}
	_, err := r.git(ctx, directory, gitCall{
		configuration: scratchConfiguration, arguments: []string{"rev-list", "--first-parent", "--parents", new, "^" + old},
		stdout: lines, ownGroup: true, limits: &limits,
	})
	if err := (stepProcess{subcommand: "rev-list", limits: limits}).failure(ctx, err); err != nil {
		return false, err
	}
	if err := lines.close(); err != nil {
		return false, err
	}
	fields := strings.Fields(string(last)) // the oldest commit of the chain new adds, and its parents
	return len(fields) >= 2 && fields[1] == old, nil
}

// MirrorPackNeeded says whether a validated step's pack is to be imported: a step without a pack
// is not, nor is a refetch's pack whose every object the repository already holds (B111: a
// restored branch costs no duplicate pack). It is decided before the repository's bound is
// checked, so a pack that will not be linked is never refused for its size. The caller holds the
// repository's objects (B117), from this presence check to the publication.
func (r *Repositories) MirrorPackNeeded(ctx context.Context, project uuid.UUID, fetched *MirrorFetched) (bool, error) {
	if fetched.Pack == "" {
		return false, nil
	}
	if !fetched.Refetched {
		return true, nil
	}
	present, err := r.holdsEveryObject(ctx, project, fetched)
	return !present, err
}

// ImportMirror links a validated step's pack and its index into the project's repository, the
// pack before its index (git sees a pack by its index). A link that fails unlinks what this call
// linked: a pack without its index is one git never sees and nothing else removes.
func (r *Repositories) ImportMirror(project uuid.UUID, fetched *MirrorFetched) error {
	target := filepath.Join(r.Path(project), "objects", "pack")
	base := strings.TrimSuffix(fetched.Pack, ".pack")
	var linked []string
	for _, extension := range []string{".pack", ".rev", ".idx"} {
		source := base + extension
		if _, err := os.Stat(source); errors.Is(err, fs.ErrNotExist) && extension == ".rev" {
			continue // an optional reverse index
		}
		destination := filepath.Join(target, filepath.Base(source))
		err := os.Link(source, destination)
		if err == nil {
			linked = append(linked, destination)
			continue
		}
		if errors.Is(err, fs.ErrExist) {
			continue // packs are named by their content: the same pack is there already
		}
		for _, path := range linked {
			_ = os.Remove(path) // best effort; a pack without an index older than the grace goes with a window (B117)
		}
		return fmt.Errorf("git: import %s: %w", filepath.Base(source), err)
	}
	return nil
}

// holdsEveryObject says whether the project's repository already holds every object of the pack,
// read name by name from the pack's mapped index into one cat-file process. The writer of the
// names has ended before the index is unmapped.
func (r *Repositories) holdsEveryObject(ctx context.Context, project uuid.UUID, fetched *MirrorFetched) (bool, error) {
	index, err := openPackIndex(indexOf(fetched.Pack))
	if err != nil {
		return false, err
	}
	defer index.close()
	reader, writer := io.Pipe()
	written := make(chan struct{})
	go func() {
		defer close(written)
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
	<-written          // the writer reads the mapped index: it ends before the deferred unmap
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
		if errors.Is(err, fs.ErrNotExist) {
			return nil // gone since the listing: a push's quarantine that landed, a consolidated pack
		}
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
