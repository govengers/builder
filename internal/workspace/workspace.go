// Package workspace writes a run's tree into a sandbox's workspace and proves it equal to that
// tree (design B92, B69's successor): every file through os.Root on the workspace, its blob's
// bytes exactly, mode 0644 or 0755, symlinks as symlinks, and every file's and directory's
// modification time derived from its object id, so a file keeps its time while its content stays
// and has the same time in every sandbox. The workspace gets a `.git` of its own holding the
// tree's objects and the commit its HEAD names; `git update-index` hashes every written file and
// `git write-tree` must answer the tree, else the workspace does not match it.
//
// It is the one writer of a sandbox's workspace: the agent's execution calls it (W9a's A3), and
// nothing else writes `/workspace` before the job starts.
package workspace

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/govengers/builder/internal/process"
)

// ErrTree is the tree's own fault: a tree no workspace can hold (a path over 4096 bytes, a name
// over 255 bytes, a `.git` component, a submodule entry). Its run is `errored` "the tree cannot be
// written: ..."; every other failure of a preparation is the pool's (B91).
var ErrTree = errors.New("the tree cannot be written")

// ErrMismatch is a workspace whose index, hashed from the files written, does not name the tree.
var ErrMismatch = errors.New("the workspace does not match the tree")

// Options configure the Workspaces. Home is required and absolute: the empty home directory of
// every git process, so nothing of a user's home reaches git. Runner runs git (default
// process.Exec); Git is git's executable (default "git").
type Options struct {
	Home   string
	Runner process.Runner
	Git    string
}

// Workspaces prepares workspaces from a git object store.
type Workspaces struct {
	home   string
	runner process.Runner
	git    string
}

// New checks the options.
func New(options *Options) (*Workspaces, error) {
	if options == nil || !filepath.IsAbs(options.Home) {
		return nil, errors.New("workspace: Options needs an absolute Home")
	}
	created := &Workspaces{home: options.Home, runner: options.Runner, git: options.Git}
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

// Prepare writes the tree into the empty workspace, packs its objects and the commit into the
// workspace's own `.git`, points HEAD at the commit and proves the workspace equal to the tree.
// An error wrapping ErrTree is the tree's fault, ErrMismatch a workspace that does not match,
// anything else the preparation's own failure.
func (w *Workspaces) Prepare(ctx context.Context, preparation Preparation) error {
	if err := checkPreparation(preparation); err != nil {
		return err
	}
	if err := emptyDirectory(preparation.Directory); err != nil {
		return err
	}
	entries, err := w.listTree(ctx, preparation.Source, preparation.Tree)
	if err != nil {
		return err
	}
	root, err := os.OpenRoot(preparation.Directory)
	if err != nil {
		return fmt.Errorf("workspace: open %s: %w", preparation.Directory, err)
	}
	defer func() { _ = root.Close() }() // read-only use of the handle afterwards: nothing to report
	if err := w.writeTree(ctx, root, preparation.Source, entries, directoriesOf(entries)); err != nil {
		return err
	}
	repository := filepath.Join(preparation.Directory, ".git")
	if err := w.initRepository(ctx, preparation.Directory, objectFormat(preparation.Tree)); err != nil {
		return err
	}
	if err := w.copyObjects(ctx, preparation.Source, repository, objectsOf(preparation.Tree, preparation.Commit, entries)); err != nil {
		return err
	}
	if err := w.pointHead(ctx, repository, preparation.Commit); err != nil {
		return err
	}
	return w.proveEqual(ctx, preparation.Directory, preparation.Tree, filePaths(entries))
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
