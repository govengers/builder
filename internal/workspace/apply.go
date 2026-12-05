package workspace

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// Application is the apply of a run's tree to a workspace prepared at a base tree (B92).
type Application struct {
	// Source is the git directory of the object store that holds both trees and the commit.
	Source string
	// Directory is the workspace, prepared at Base and unchanged since: nothing writes a ready
	// sandbox's workspace (B90).
	Directory string
	// Base is the tree the workspace holds; Tree the run's tree.
	Base string
	Tree string
	// Commit is the run's workspace commit HEAD names (B74: P(T) for a pushed run, the requested
	// commit for a run with ref); its tree is Tree.
	Commit string
	// SnapshotBase marks a base from a flagged snapshot (B91): `.git` is filled again with the
	// commit's objects only, so nothing of the base stays readable. A default branch's base keeps
	// its objects, which every caller may see.
	SnapshotBase bool
}

// Applied is what an apply did: the files it wrote or removed, and the time of each step.
type Applied struct {
	Files int
	Steps Steps
}

// Steps are the times of an apply's steps.
type Steps struct {
	Check   time.Duration // the base checked in the index
	Diff    time.Duration // the trees' difference
	Objects time.Duration // T's new objects into `.git`, or `.git` filled again
	Write   time.Duration // removals and writes
	Prove   time.Duration // the index updated and write-tree compared
}

// change is one entry of `diff-tree -r -t`: the old and the new side of a path.
type change struct {
	status  byte
	oldMode string
	newMode string
	newID   string
	path    string
}

const absentMode = "000000"

func (c change) removesBlob() bool {
	return c.oldMode != absentMode && c.oldMode != modeDirectory && (c.newMode == absentMode || c.newMode == modeDirectory || c.status == 'M' || c.status == 'T')
}

func (c change) removesDirectory() bool {
	return c.oldMode == modeDirectory && c.newMode != modeDirectory
}

func (c change) writes() bool { return c.newMode != absentMode }

func (c change) entry() entry { return entry{mode: c.newMode, id: c.newID, path: c.path} }

// Apply turns the workspace from Base into Tree (B92): the difference of the two trees, the new
// objects copied into `.git` as an exact list, the deleted paths removed and dropped from the
// index, emptied directories removed deepest first, the added and changed paths written as a
// preparation writes them (a path whose kind changes removed first), the touched directories'
// times, HEAD at the commit, and the proof that the index names Tree. An error wrapping ErrTree
// is the tree's fault, ErrMismatch a workspace that does not match; every other failure is the
// pool's, and its sandbox goes cold (B91).
func (w *Workspaces) Apply(ctx context.Context, application Application) (Applied, error) {
	var applied Applied
	if err := checkApplication(application); err != nil {
		return applied, err
	}
	started := time.Now()
	if err := w.requireTree(ctx, application.Directory, application.Base); err != nil {
		return applied, err
	}
	applied.Steps.Check, started = time.Since(started), time.Now()
	changes, err := w.difference(ctx, application.Source, application.Base, application.Tree)
	if err != nil {
		return applied, err
	}
	applied.Steps.Diff, started = time.Since(started), time.Now()
	if err := w.fillObjects(ctx, application, changes); err != nil {
		return applied, err
	}
	applied.Steps.Objects, started = time.Since(started), time.Now()
	removed, written, err := w.applyChanges(ctx, application, changes)
	if err != nil {
		return applied, err
	}
	applied.Files = len(removed) + len(written)
	applied.Steps.Write, started = time.Since(started), time.Now()
	repository := filepath.Join(application.Directory, ".git")
	if err := w.pointHead(ctx, repository, application.Commit); err != nil {
		return applied, err
	}
	if err := w.updateIndex(ctx, application.Directory, application.Tree, removed, written); err != nil {
		return applied, err
	}
	applied.Steps.Prove = time.Since(started)
	return applied, nil
}

func checkApplication(application Application) error {
	if !filepath.IsAbs(application.Source) || !filepath.IsAbs(application.Directory) {
		return errors.New("workspace: Source and Directory must be absolute")
	}
	for _, id := range []string{application.Base, application.Tree, application.Commit} {
		if !isObjectID(id) {
			return errors.New("workspace: Base, Tree and Commit must be full object ids")
		}
	}
	return nil
}

// requireTree checks that the workspace's index names tree: a workspace prepared at another base,
// or one whose preparation never finished, is the pool's failure, never applied to. The index's
// cached trees make this cheap.
func (w *Workspaces) requireTree(ctx context.Context, directory, tree string) error {
	written, err := w.run(ctx, gitCall{directory: directory, arguments: []string{"write-tree"}})
	if err != nil {
		return fmt.Errorf("workspace: read the workspace's index: %w", err)
	}
	if got := strings.TrimSpace(string(written)); got != tree {
		return fmt.Errorf("workspace: the workspace holds %s, not the base %s", got, tree)
	}
	return nil
}

// difference lists every changed path of the two trees, subtrees included (`diff-tree -r -t -z
// --no-renames`), and refuses a new side no workspace can hold.
func (w *Workspaces) difference(ctx context.Context, source, base, tree string) ([]change, error) {
	output, err := w.run(ctx, gitCall{gitDirectory: source, arguments: []string{"diff-tree", "-r", "-t", "-z", "--no-renames", base, tree}})
	if err != nil {
		return nil, fmt.Errorf("workspace: compare %s with %s: %w", base, tree, err)
	}
	records := strings.Split(strings.TrimSuffix(string(output), "\x00"), "\x00")
	var changes []change
	for index := 0; index+1 < len(records); index += 2 {
		fields := strings.Fields(strings.TrimPrefix(records[index], ":"))
		if len(fields) != 5 || len(fields[4]) != 1 {
			return nil, fmt.Errorf("workspace: a diff-tree record git did not write: %q", records[index])
		}
		listed := change{status: fields[4][0], oldMode: fields[0], newMode: fields[1], newID: fields[3], path: records[index+1]}
		if listed.writes() {
			if err := checkEntry(listed.entry()); err != nil {
				return nil, err
			}
		}
		changes = append(changes, listed)
	}
	return changes, nil
}

// fillObjects gives `.git` the objects the apply leaves it naming. A default branch's base: the new
// objects only, T and the commit, as an exact list without a revision walk. A snapshot base: `.git`
// made again with exactly the commit's objects, as on the cold path; the index stays, since every
// entry it keeps is a blob T holds as well.
func (w *Workspaces) fillObjects(ctx context.Context, application Application, changes []change) error {
	repository := filepath.Join(application.Directory, ".git")
	if !application.SnapshotBase {
		seen := map[string]bool{application.Commit: true, application.Tree: true}
		objects := []string{application.Commit, application.Tree}
		for _, listed := range changes {
			if listed.writes() && !seen[listed.newID] {
				seen[listed.newID] = true
				objects = append(objects, listed.newID)
			}
		}
		return w.copyObjects(ctx, application.Source, repository, objects)
	}
	entries, err := w.listTree(ctx, application.Source, application.Tree)
	if err != nil {
		return err
	}
	index, err := os.ReadFile(filepath.Join(repository, "index")) //nolint:gosec // G304: the workspace's own index
	if err != nil {
		return fmt.Errorf("workspace: keep the index: %w", err)
	}
	if err := os.RemoveAll(repository); err != nil {
		return fmt.Errorf("workspace: remove the base's objects: %w", err)
	}
	if err := w.initRepository(ctx, application.Directory, objectFormat(application.Tree)); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(repository, "index"), index, 0o600); err != nil { //nolint:gosec // G703: the workspace's own .git, below the caller's absolute Directory
		return fmt.Errorf("workspace: put the index back: %w", err)
	}
	return w.copyObjects(ctx, application.Source, repository, objectsOf(application.Tree, application.Commit, entries))
}

// plan is what an apply does to the workspace's paths, from the trees' difference.
type plan struct {
	removed []string // blob paths dropped from the index
	written []string // blob paths written and hashed
	deleted []string // blob paths removed from the workspace, those rewritten included
	emptied []entry  // directories removed, deepest first
	created []entry  // directories and blobs written, in the difference's order
	timed   []entry  // directories added or changed, whose time is set
}

// planOf sorts the changes into the apply's steps.
func planOf(changes []change) plan {
	var planned plan
	for _, listed := range changes {
		if listed.removesBlob() {
			planned.deleted = append(planned.deleted, listed.path)
			if !listed.writes() || listed.newMode == modeDirectory {
				planned.removed = append(planned.removed, listed.path)
			}
		}
		if listed.removesDirectory() {
			planned.emptied = append(planned.emptied, entry{path: listed.path})
		}
		switch {
		case !listed.writes():
		case listed.newMode == modeDirectory:
			if listed.status != 'M' {
				planned.created = append(planned.created, listed.entry())
			}
			planned.timed = append(planned.timed, listed.entry())
		default:
			planned.created = append(planned.created, listed.entry())
			planned.written = append(planned.written, listed.path)
		}
	}
	// Deepest first: a directory is empty once its blobs and the directories below it are gone.
	slices.SortStableFunc(planned.emptied, func(left, right entry) int {
		return strings.Count(right.path, "/") - strings.Count(left.path, "/")
	})
	return planned
}

// applyChanges removes and writes the workspace's paths: every old blob that goes or is
// rewritten, then the emptied directories, then the new directories and blobs and the touched
// directories' times. It answers the blob paths to drop from the index and those to hash.
func (w *Workspaces) applyChanges(ctx context.Context, application Application, changes []change) ([]string, []string, error) {
	planned := planOf(changes)
	root, err := os.OpenRoot(application.Directory)
	if err != nil {
		return nil, nil, fmt.Errorf("workspace: open %s: %w", application.Directory, err)
	}
	defer func() { _ = root.Close() }() // nothing is written through it afterwards
	for _, deleted := range planned.deleted {
		if err := root.Remove(deleted); err != nil {
			return nil, nil, fmt.Errorf("workspace: remove %s: %w", deleted, err)
		}
	}
	for _, directory := range planned.emptied {
		if err := root.Remove(directory.path); err != nil {
			return nil, nil, fmt.Errorf("workspace: remove the directory %s: %w", directory.path, err)
		}
	}
	if err := w.writeTree(ctx, root, application.Source, planned.created, planned.timed); err != nil {
		return nil, nil, err
	}
	return planned.removed, planned.written, nil
}

// updateIndex drops the removed paths from the index, hashes the written ones and requires the
// index to name the tree.
func (w *Workspaces) updateIndex(ctx context.Context, directory, tree string, removed, written []string) error {
	if len(removed) > 0 {
		if _, err := w.run(ctx, gitCall{
			directory: directory, arguments: []string{"update-index", "--force-remove", "-z", "--stdin"}, stdin: strings.NewReader(nulTerminated(removed)),
		}); err != nil {
			return fmt.Errorf("workspace: drop the removed paths: %w", err)
		}
	}
	return w.proveEqual(ctx, directory, tree, written)
}

func nulTerminated(paths []string) string {
	var joined strings.Builder
	for _, listed := range paths {
		joined.WriteString(listed)
		joined.WriteByte(0)
	}
	return joined.String()
}
