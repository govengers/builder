// Package workspace writes a run's tree into a sandbox's workspace and proves it equal to that
// tree (design B92, B69's successor): every file through os.Root on the workspace, its blob's
// bytes exactly, mode 0644 or 0755, symlinks as symlinks, and every file's and directory's
// modification time derived from its object id, so a file keeps its time while its content stays
// and has the same time in every sandbox. The workspace gets a `.git` of its own holding the
// tree's objects and the commit its HEAD names; `git update-index` hashes every written file,
// storing none, and `git write-tree` must answer the tree, else the workspace does not match it.
//
// It is the one writer of a sandbox's workspace: the agent's execution calls it (W9a's A3), and
// nothing else writes `/workspace` before the job starts.
//
// The workspace's file system must compare names byte for byte, as Linux's do: one that folds
// case or normalizes Unicode (macOS's default) takes two names of a tree for one, and HFS+ ignores
// characters that could hide a `.git`. RequireExactNames probes a directory for that; the agent
// runs it on its data directory at its start. Tests on macOS keep their trees free of such names.
package workspace

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
)

// ErrTree is the tree's own fault: a tree no workspace can hold (a path over 4096 bytes, a name
// over 255 bytes, a `.git` component, a submodule entry, more files, bytes or entries than the
// bounds). Its run is `errored` "the tree cannot be
// written: ..."; every other failure of a preparation is the pool's (B91).
var ErrTree = errors.New("the tree cannot be written")

// errPanicked ends a session whose writer panicked.
var errPanicked = errors.New("workspace: the writer panicked")

// ErrMismatch is a workspace whose index, hashed from the files written, does not name the tree.
var ErrMismatch = errors.New("the workspace does not match the tree")

// Options configure the Workspaces. Home is required and absolute: the empty home directory of
// every git process, so nothing of a user's home reaches git. Runner runs git (default
// process.Exec); Git is git's executable (default "git").
type Options struct {
	Home   string
	Runner process.Runner
	Git    string
	// Bounds, required, are the configured bounds of a workspace (B71) that intake counts against.
	// A preparation refuses a tree past its files, its bytes or its entries (MaximumEntries); an
	// apply, which writes a difference only, refuses past the entries, where intake's difference
	// counts only the new side (B92).
	Bounds model.TreeBounds
}

// Workspaces prepares workspaces from a git object store.
type Workspaces struct {
	home   string
	runner process.Runner
	git    string
	bounds model.TreeBounds
	// beforeWrite is a test's seam (export_test.go): it runs before each entry is written, and
	// before each blob an apply removes.
	beforeWrite func(entry)
}

// New checks the options.
func New(options *Options) (*Workspaces, error) {
	if options == nil || !filepath.IsAbs(options.Home) || options.Bounds.MaximumFiles <= 0 || options.Bounds.MaximumBytes <= 0 {
		return nil, errors.New("workspace: Options needs an absolute Home and positive Bounds")
	}
	created := &Workspaces{home: options.Home, runner: options.Runner, git: options.Git, bounds: options.Bounds, beforeWrite: func(entry) {}}
	if created.runner == nil {
		created.runner = process.Exec{}
	}
	if created.git == "" {
		created.git = "git"
	}
	return created, nil
}

// Preparation is a cold preparation: the tree written into an empty workspace.
type Preparation struct {
	// Source is the git directory of the object store that holds the tree and the commit.
	Source string
	// Directory is the workspace; it is created when missing and must be empty otherwise.
	Directory string
	// Tree is the tree to write.
	Tree string
	// Commit is the commit HEAD names, detached (B74's workspace commit); its tree is Tree.
	Commit string
}

// Prepare writes the tree into the empty workspace while its objects and the commit are packed
// into the workspace's own `.git`, points HEAD at the commit and proves the workspace equal to the
// tree.
// An error wrapping ErrTree is the tree's fault, ErrMismatch a workspace that does not match,
// anything else the preparation's own failure.
func (w *Workspaces) Prepare(ctx context.Context, preparation Preparation) error {
	if err := checkPreparation(preparation); err != nil {
		return err
	}
	if err := emptyDirectory(preparation.Directory); err != nil {
		return err
	}
	if err := w.initRepository(ctx, preparation.Directory, objectFormat(preparation.Tree)); err != nil {
		return err
	}
	objects, err := w.survey(ctx, preparation)
	if err != nil {
		return err
	}
	repository := filepath.Join(preparation.Directory, ".git")
	if err := w.writeBesidePacking(ctx, preparation, objects); err != nil {
		return err
	}
	if err := w.pointHead(ctx, repository, preparation.Commit); err != nil {
		return err
	}
	if err := w.requireIndexTree(ctx, preparation.Directory, preparation.Tree); err != nil {
		return err
	}
	return setRootTime(preparation.Directory, preparation.Tree)
}

// survey lists the tree before anything of it is written: it refuses one past the bounds, so that
// neither half of a preparation puts more on the disk than they allow, and answers the objects the
// workspace's `.git` takes.
func (w *Workspaces) survey(ctx context.Context, preparation Preparation) ([]string, error) {
	objects := newObjectList(preparation.Commit, preparation.Tree)
	entries, files, bytes := int64(0), int64(0), int64(0)
	err := w.eachEntry(ctx, preparation.Source, preparation.Tree, func(listed entry) error {
		if entries++; entries > w.bounds.MaximumEntries() {
			return fmt.Errorf("%w: more than %d files and directories", ErrTree, w.bounds.MaximumEntries())
		}
		if !listed.isDirectory() {
			if files++; files > w.bounds.MaximumFiles {
				return fmt.Errorf("%w: more than %d files", ErrTree, w.bounds.MaximumFiles)
			}
			if listed.size > w.bounds.MaximumBytes-bytes {
				return fmt.Errorf("%w: more than %d bytes", ErrTree, w.bounds.MaximumBytes)
			}
			bytes += listed.size
		}
		objects.add(listed.id)
		return nil
	})
	return objects.objects, err
}

// writeBesidePacking runs the two halves of a preparation side by side: the tree's files are
// written and hashed, and the objects are packed into `.git`. Either's failure ends the other, and
// neither outlives the call, a panic of the writing included.
func (w *Workspaces) writeBesidePacking(ctx context.Context, preparation Preparation, objects []string) error {
	both, end := context.WithCancel(ctx)
	defer end()
	packed := goRun(func() error {
		err := w.copyObjects(both, preparation.Source, filepath.Join(preparation.Directory, ".git"), objects)
		if err != nil {
			end()
		}
		return err
	}, func(error) { end() })
	waited := false
	defer func() {
		if !waited { // a panic of the writing: the packing is stopped and waited for before it goes on
			end()
			<-packed //nolint:errcheck // the panic goes on; the packing's end says nothing more
		}
	}()
	written := w.writeTree(both, preparation)
	stoppedByPacking := both.Err() != nil && ctx.Err() == nil // nobody else has ended it yet
	if written != nil {
		end()
	}
	packing := <-packed
	waited = true
	if written != nil && (!stoppedByPacking || errors.Is(written, ErrTree)) {
		return written
	}
	return packing
}

// writeTree writes every entry of the tree into the workspace as the listing streams it and
// hashes each written file into the index.
func (w *Workspaces) writeTree(ctx context.Context, preparation Preparation) error {
	root, err := os.OpenRoot(preparation.Directory)
	if err != nil {
		return fmt.Errorf("workspace: open %s: %w", preparation.Directory, err)
	}
	defer func() { _ = root.Close() }() // nothing is written through it afterwards
	writing, err := w.openSession(ctx, root, target{source: preparation.Source, directory: preparation.Directory, tree: preparation.Tree, timeDirectories: true})
	if err != nil {
		return err
	}
	closed := false
	defer func() {
		if !closed { // a panic below: git is stopped and waited for before it goes on
			_ = writing.close(errPanicked)
		}
	}()
	listed := w.eachEntry(ctx, preparation.Source, preparation.Tree, writing.write)
	closed = true
	return writing.close(listed)
}

func checkPreparation(preparation Preparation) error {
	if !filepath.IsAbs(preparation.Source) || !filepath.IsAbs(preparation.Directory) {
		return errors.New("workspace: Source and Directory must be absolute")
	}
	if !isObjectID(preparation.Tree) || !isObjectID(preparation.Commit) {
		return errors.New("workspace: Tree and Commit must be full object ids")
	}
	return nil
}

// emptyDirectory creates the workspace when it is missing and refuses one that holds anything:
// the equality proof covers only what this package wrote.
func emptyDirectory(directory string) error {
	if err := os.MkdirAll(directory, 0o755); err != nil { //nolint:gosec // G301: the workspace is the job's, mounted into its sandbox
		return fmt.Errorf("workspace: create %s: %w", directory, err)
	}
	listing, err := os.ReadDir(directory)
	if err != nil {
		return fmt.Errorf("workspace: read %s: %w", directory, err)
	}
	if len(listing) > 0 {
		return fmt.Errorf("workspace: %s is not empty", directory)
	}
	return nil
}

// isObjectID says whether text is a full SHA-1 or SHA-256 object id in lower-case hex.
func isObjectID(text string) bool {
	if len(text) != 40 && len(text) != 64 {
		return false
	}
	return strings.Trim(text, "0123456789abcdef") == ""
}

// RequireExactNames answers an error when the file system of directory takes two names that differ
// in case or in Unicode normalization for one (package comment). It writes and removes a scratch
// directory below directory.
func RequireExactNames(directory string) (err error) {
	scratch, err := os.MkdirTemp(directory, ".names-")
	if err != nil {
		return fmt.Errorf("workspace: probe the names of %s: %w", directory, err)
	}
	defer func() { err = errors.Join(err, os.RemoveAll(scratch)) }()
	for _, names := range [][2]string{{"a", "A"}, {"\u00e9", "e\u0301"}} {
		if err := os.WriteFile(filepath.Join(scratch, names[0]), nil, 0o600); err != nil {
			return fmt.Errorf("workspace: probe the names of %s: %w", directory, err)
		}
		if _, err := os.Lstat(filepath.Join(scratch, names[1])); err == nil {
			return fmt.Errorf("workspace: the file system of %s takes %q and %q for one name", directory, names[0], names[1])
		}
	}
	return nil
}
