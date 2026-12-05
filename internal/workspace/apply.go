package workspace

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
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
	Check   time.Duration // the base checked in the index, the difference read and checked
	Objects time.Duration // T's new objects into `.git`, or `.git` filled again
	Write   time.Duration // removals and writes, each written file hashed
	Prove   time.Duration // HEAD pointed at the commit, write-tree compared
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

// removesBlob says whether the old side is a blob that goes or is written again.
func (c change) removesBlob() bool {
	return c.oldMode != absentMode && c.oldMode != modeDirectory
}

// dropsFromIndex says whether the path leaves the index: a blob that is not written again at the
// same path as a blob.
func (c change) dropsFromIndex() bool {
	return c.removesBlob() && (c.newMode == absentMode || c.newMode == modeDirectory)
}

func (c change) removesDirectory() bool {
	return c.oldMode == modeDirectory && c.newMode != modeDirectory
}

func (c change) writes() bool { return c.newMode != absentMode }

func (c change) entry() entry { return entry{mode: c.newMode, id: c.newID, path: c.path} }

// Apply turns the workspace from Base into Tree (B92): the difference of the two trees read three
// times as git streams it, never held. First every new side is checked (a tree no workspace can
// hold is refused before anything changes) and the new objects are gathered and copied into `.git`
// as an exact list; then every old blob that goes or changes is removed and dropped from the
// index, and every directory that goes is removed once the listing left it; then the added and
// changed paths are written as a preparation writes them, each hashed at once, and every added or
// changed directory gets its time once the listing left it. HEAD then names the commit and the
// index must name Tree. An error wrapping ErrTree is the tree's fault, ErrMismatch a workspace that
// does not match; every other failure is the pool's, and its sandbox goes cold (B91).
func (w *Workspaces) Apply(ctx context.Context, application Application) (Applied, error) {
	var applied Applied
	if err := checkApplication(application); err != nil {
		return applied, err
	}
	started := time.Now()
	if err := w.requireIndexTree(ctx, application.Directory, application.Base); err != nil {
		// The pool's failure, never ErrMismatch: the workspace is not the one the apply was given.
		return applied, fmt.Errorf("workspace: the workspace is not at the base %s: %v", application.Base, err) //nolint:errorlint // a wrong base is no mismatch of the run's tree
	}
	objects := newObjectList(application.Commit, application.Tree)
	err := w.eachChange(ctx, application, func(listed change) error {
		if listed.writes() {
			if err := checkEntry(listed.entry()); err != nil {
				return err
			}
			objects.add(listed.newID)
		}
		if listed.removesBlob() || listed.writes() && !listed.isDirectory() {
			applied.Files++
		}
		return nil
	})
	if err != nil {
		return applied, err
	}
	applied.Steps.Check, started = time.Since(started), time.Now()
	if err := w.fillObjects(ctx, application, objects); err != nil {
		return applied, err
	}
	applied.Steps.Objects, started = time.Since(started), time.Now()
	if err := w.removeOldSides(ctx, application); err != nil {
		return applied, err
	}
	if err := w.writeNewSides(ctx, application); err != nil {
		return applied, err
	}
	applied.Steps.Write, started = time.Since(started), time.Now()
	if err := w.pointHead(ctx, filepath.Join(application.Directory, ".git"), application.Commit); err != nil {
		return applied, err
	}
	if err := w.requireIndexTree(ctx, application.Directory, application.Tree); err != nil {
		return applied, err
	}
	if err := setRootTime(application.Directory, application.Tree); err != nil {
		return applied, err
	}
	applied.Steps.Prove = time.Since(started)
	return applied, nil
}

func (c change) isDirectory() bool { return c.newMode == modeDirectory }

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

// eachChange hands every changed path of the two trees, subtrees included, to visit as `diff-tree
// -r -t -z --no-renames` streams it, in git's order (a directory before its entries), reading each
// record within the path bound, and stops git at the first error of visit.
func (w *Workspaces) eachChange(ctx context.Context, application Application, visit func(change) error) error {
	listing, stop := context.WithCancel(ctx)
	defer stop()
	output, input := io.Pipe()
	listed := goRun(func() error {
		_, err := w.run(listing, gitCall{
			gitDirectory: application.Source, arguments: []string{"diff-tree", "-r", "-t", "-z", "--no-renames", application.Base, application.Tree}, stdout: input,
		})
		_ = input.CloseWithError(endOf(err))
		return err
	}, func(err error) { _ = input.CloseWithError(err) })
	visited := readChanges(bufio.NewReaderSize(output, listingBuffer), visit)
	if visited != nil {
		stop() // git's answer no longer matters
		_ = output.Close()
	}
	listError := <-listed
	if visited != nil {
		return visited
	}
	if listError != nil {
		return fmt.Errorf("workspace: compare %s with %s: %w", application.Base, application.Tree, listError)
	}
	return nil
}

// readChanges reads the records of `diff-tree -z`: ":<old mode> <new mode> <old id> <new id>
// <status>" and the path, each ended by a NUL.
func readChanges(reader *bufio.Reader, visit func(change) error) error {
	for {
		header, err := readRecord(reader)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		path, err := readRecord(reader)
		if err != nil {
			return fmt.Errorf("workspace: a diff-tree record without its path: %w", err)
		}
		fields := strings.Fields(strings.TrimPrefix(header, ":"))
		if len(fields) != 5 || len(fields[4]) != 1 {
			return fmt.Errorf("workspace: a diff-tree record git did not write: %q", header)
		}
		if err := visit(change{status: fields[4][0], oldMode: fields[0], newMode: fields[1], newID: fields[3], path: path}); err != nil {
			return err
		}
	}
}

// readRecord reads one NUL-ended record within the listing's buffer; a longer one is a path no
// workspace holds.
func readRecord(reader *bufio.Reader) (string, error) {
	record, err := reader.ReadSlice(0)
	if errors.Is(err, bufio.ErrBufferFull) {
		return "", fmt.Errorf("%w: a path of more than %d bytes", ErrTree, maximumPathBytes)
	}
	if errors.Is(err, io.EOF) && len(record) == 0 {
		return "", io.EOF
	}
	if err != nil {
		return "", fmt.Errorf("workspace: read the trees' difference: %w", err)
	}
	return string(record[:len(record)-1]), nil
}

// fillObjects gives `.git` the objects the apply leaves it naming. A default branch's base: the new
// objects only, T and the commit, as an exact list without a revision walk. A snapshot base: `.git`
// made again with exactly the commit's objects, as on the cold path; the index stays, since every
// entry it keeps is a blob T holds as well.
func (w *Workspaces) fillObjects(ctx context.Context, application Application, objects *objectList) error {
	repository := filepath.Join(application.Directory, ".git")
	if !application.SnapshotBase {
		return w.copyObjects(ctx, application.Source, repository, objects.objects)
	}
	every := newObjectList(application.Commit, application.Tree)
	if err := w.eachEntry(ctx, application.Source, application.Tree, func(listed entry) error {
		every.add(listed.id)
		return nil
	}); err != nil {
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
	return w.copyObjects(ctx, application.Source, repository, every.objects)
}

// removeOldSides removes every old blob that goes or is written again, drops from the index each
// one that leaves it (one `update-index --force-remove --stdin` fed as they go), and removes every
// directory that goes once the listing has left it: its entries come after it and are gone then.
func (w *Workspaces) removeOldSides(ctx context.Context, application Application) error {
	root, err := os.OpenRoot(application.Directory)
	if err != nil {
		return fmt.Errorf("workspace: open %s: %w", application.Directory, err)
	}
	defer func() { _ = root.Close() }() // nothing is written through it afterwards
	running, stop := context.WithCancel(ctx)
	defer stop()
	paths, indexInput := io.Pipe()
	dropped := goRun(func() error {
		_, err := w.run(running, gitCall{directory: application.Directory, arguments: []string{"update-index", "--force-remove", "-z", "--stdin"}, stdin: paths})
		_ = paths.CloseWithError(endOf(err))
		return err
	}, func(err error) { _ = paths.CloseWithError(err) })
	removing := &remover{root: root, index: indexInput}
	removed := w.eachChange(ctx, application, removing.remove)
	if removed == nil {
		removed = removing.leave("")
	}
	if removed != nil {
		stop()
	}
	_ = indexInput.Close()
	droppedError := <-dropped
	if removed != nil {
		return removed
	}
	if droppedError != nil {
		return fmt.Errorf("workspace: drop the removed paths: %w", droppedError)
	}
	return nil
}

// remover removes the old sides of an apply as the difference streams.
type remover struct {
	root  *os.Root
	index io.Writer // update-index --force-remove's standard input
	// leaving are the directories that go, outermost first, removed once the listing left them.
	leaving []string
}

func (r *remover) remove(listed change) error {
	if err := r.leave(listed.path); err != nil {
		return err
	}
	if listed.removesDirectory() {
		r.leaving = append(r.leaving, listed.path)
	}
	if !listed.removesBlob() {
		return nil
	}
	if err := r.root.Remove(listed.path); err != nil {
		return fmt.Errorf("workspace: remove %s: %w", listed.path, err)
	}
	if !listed.dropsFromIndex() {
		return nil
	}
	if _, err := io.WriteString(r.index, listed.path+"\x00"); err != nil {
		return fmt.Errorf("workspace: drop %s from the index: %w", listed.path, err)
	}
	return nil
}

// leave removes every directory that goes and that path is not below.
func (r *remover) leave(path string) error {
	for len(r.leaving) > 0 && !strings.HasPrefix(path, r.leaving[len(r.leaving)-1]+"/") {
		if err := r.root.Remove(r.leaving[len(r.leaving)-1]); err != nil {
			return fmt.Errorf("workspace: remove the directory %s: %w", r.leaving[len(r.leaving)-1], err)
		}
		r.leaving = r.leaving[:len(r.leaving)-1]
	}
	return nil
}

// writeNewSides writes every added and changed path as a preparation does, each file hashed into
// the index as it is written, and gives every added or changed directory its time once the
// listing has left it.
func (w *Workspaces) writeNewSides(ctx context.Context, application Application) error {
	root, err := os.OpenRoot(application.Directory)
	if err != nil {
		return fmt.Errorf("workspace: open %s: %w", application.Directory, err)
	}
	defer func() { _ = root.Close() }() // nothing is written through it afterwards
	writing := w.openSession(ctx, root, target{source: application.Source, directory: application.Directory, tree: application.Tree})
	var touched []entry // added or changed directories, outermost first
	leave := func(path string) error {
		for len(touched) > 0 && !strings.HasPrefix(path, touched[len(touched)-1].path+"/") {
			innermost := touched[len(touched)-1]
			if err := setTime(root, innermost.path, innermost.id); err != nil {
				return err
			}
			touched = touched[:len(touched)-1]
		}
		return nil
	}
	written := w.eachChange(ctx, application, func(listed change) error {
		if err := leave(listed.path); err != nil {
			return err
		}
		if !listed.writes() {
			return nil
		}
		if listed.isDirectory() {
			touched = append(touched, listed.entry())
			if listed.oldMode == modeDirectory {
				return nil // it stays; only its time changes
			}
		}
		return writing.write(listed.entry())
	})
	if written == nil {
		written = leave("")
	}
	return writing.close(written)
}
