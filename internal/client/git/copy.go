package git

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
)

// The copies of another replica's repositories (B166). A ref names only commits whose whole tree
// is there, here as at the leader: fetch takes new objects in and checks that nothing is missing
// before it writes a ref. A standby never collects or consolidates: it renews.

// copyConfiguration is what a copy's fetch runs with: protocol version 2, every object kept as a
// pack (B75's reason at receive.unpackLimit) and checked, what was written synced, so a ref found
// after a power cut is a true one, and no maintenance inside the fetch.
var copyConfiguration = []string{
	"protocol.version=2",
	"fetch.unpackLimit=1",
	"fetch.fsckObjects=true",
	"core.fsync=committed,loose-object,reference",
	"gc.auto=0",
	"maintenance.auto=false",
}

// copyArguments fetch every ref exactly as the source has it, all in one transaction.
func copyArguments(url string) []string {
	return []string{"fetch", "--quiet", "--atomic", "--no-tags", "--no-write-fetch-head", "--no-recurse-submodules", url, "+refs/*:refs/*"}
}

// Mirror adds to the project's repository what the one at url has. With prune the refs the source
// no longer has go first, and prune is asked right before they do: an error keeps them. Without
// it (nil) they stay, for a source that does not say its copy is complete.
func (r *Repositories) Mirror(ctx context.Context, project uuid.UUID, url string, prune func() error) error {
	if err := r.Ensure(ctx, project); err != nil {
		return err
	}
	// Ensure may have made, healed or put back the repository.
	if err := r.verify(ctx, project); err != nil {
		return err
	}
	path := r.Path(project)
	// Before any ref of the origin can arrive (B111): the configuration is not copied, and this
	// replica may lead before it fetches the origin itself.
	err := r.hideMirror(ctx, path)
	if err == nil {
		err = r.pruneCopy(ctx, path, url, prune)
	}
	if err == nil {
		_, err = r.git(ctx, path, gitCall{refs: path, configuration: copyConfiguration, arguments: copyArguments(url)})
	}
	if err != nil {
		return fmt.Errorf("git: copy the repository of %s: %w", project, withoutRelayURL(err, url))
	}
	return nil
}

// pruneCopy deletes the refs of the repository that the source does not have. A ref deleted takes
// nothing from another's completeness, and deleted ahead of the fetch it leaves room for a ref
// whose name it was the directory of.
func (r *Repositories) pruneCopy(ctx context.Context, path, url string, allowed func() error) error {
	if allowed == nil {
		return nil
	}
	there := map[string]bool{}
	err := r.lines(ctx, path, gitCall{configuration: copyConfiguration, arguments: []string{"ls-remote", "--quiet", url}}, func(line []byte) error {
		if _, ref, found := strings.Cut(string(line), "\t"); found {
			there[ref] = true
		}
		return nil
	})
	if err != nil {
		return err
	}
	var commands strings.Builder
	err = r.lines(ctx, path, gitCall{arguments: []string{"for-each-ref", "--format=%(objectname) %(refname)"}}, func(line []byte) error {
		if object, ref, found := strings.Cut(string(line), " "); found && !there[ref] {
			fmt.Fprintf(&commands, "delete %s %s\n", ref, object)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if commands.Len() == 0 {
		return nil
	}
	if err := errors.Join(ctx.Err(), allowed()); err != nil {
		return fmt.Errorf("the refs the source lacks are kept: %w", err)
	}
	_, err = r.git(ctx, path, gitCall{refs: path, configuration: copyConfiguration, arguments: []string{"update-ref", "--stdin"}, stdin: strings.NewReader(commands.String())})
	return err
}

// Renew fetches the whole repository at url into a new one and puts that in the project's place:
// one pack of what the refs reach, whatever was broken or left over before. Until the new one is
// whole the former one stands, so a source that fails or a stop costs nothing. wanted is asked
// right before the swap: an error keeps the former one, for a source that is no longer the one to
// copy.
func (r *Repositories) Renew(ctx context.Context, project uuid.UUID, url string, wanted func() error) error {
	if err := r.ownStaging(); err != nil {
		return err
	}
	if err := os.MkdirAll(r.staging, 0o750); err != nil {
		return fmt.Errorf("git: create %s: %w", r.staging, err)
	}
	// Below the staging directory, which a start empties.
	staged := filepath.Join(r.staging, copyPrefix+uuid.NewString())
	defer func() { _ = os.RemoveAll(staged) }() // gone already once it took the project's place
	if err := r.initialize(ctx, staged); err != nil {
		return err
	}
	if err := r.hideMirror(ctx, staged); err != nil {
		return err
	}
	if _, err := r.git(ctx, staged, gitCall{configuration: copyConfiguration, arguments: copyArguments(url)}); err != nil {
		return fmt.Errorf("git: fetch the repository of %s whole: %w", project, withoutRelayURL(err, url))
	}
	// git syncs what core.fsync names: not HEAD or the configuration, nor the directories that
	// name the files.
	if err := r.syncTree(staged); err != nil {
		return err
	}
	if err := errors.Join(ctx.Err(), wanted()); err != nil {
		return fmt.Errorf("git: the copy of %s is dropped: %w", project, err)
	}
	if err := r.swap(project, staged); err != nil {
		return err
	}
	r.checkedWhole(project)
	return nil
}

// The names in the staging directory: a fresh copy being fetched, and, by its project, the
// repository a copy is about to take the place of, which RecoverCopies moves back.
const (
	copyPrefix   = "copy-"
	formerPrefix = "former-"
)

// swap puts the staged repository in the project's place and removes the former one. Each rename
// is durable before the next step relies on it, the new name ahead of the old, so a stop at any
// step leaves the former repository either in place or under its name in the staging directory.
// What an earlier swap left unfinished is put back first: a former repository is removed only
// while another is in the project's place.
func (r *Repositories) swap(project uuid.UUID, staged string) error {
	path := r.Path(project)
	former := r.former(project)
	if err := r.recoverCopy(project); err != nil {
		return err
	}
	if err := os.RemoveAll(former); err != nil {
		return fmt.Errorf("git: remove a former repository of %s: %w", project, err)
	}
	had, err := r.setAside(path, former)
	if err != nil {
		return err
	}
	if r.stoppedAt(swapSetAside) {
		return errStopped
	}
	if err := os.Rename(staged, path); err != nil {
		if had {
			err = errors.Join(err, os.Rename(former, path))
		}
		return fmt.Errorf("git: put the copy of %s in place: %w", project, err)
	}
	r.unchecked(project) // another repository is in the place from here on
	if r.stoppedAt(swapRenamed) {
		return errStopped
	}
	if err := r.syncEntries(r.repositories, r.staging); err != nil {
		return err
	}
	if r.stoppedAt(swapReplaced) {
		return errStopped
	}
	if err := os.RemoveAll(former); err != nil {
		return fmt.Errorf("git: remove the former repository of %s: %w", project, err)
	}
	return nil
}

var errStopped = errors.New("git: stopped in the middle of a swap")

// The steps of a swap a test stops it after.
const (
	swapMoved    = iota + 1 // the former one renamed away, not synced
	swapSetAside            // and synced
	swapRenamed             // the new one renamed into place, not synced
	swapReplaced            // and synced
)

func (r *Repositories) stoppedAt(step int) bool { return r.stopped != nil && r.stopped(step) }

// former is where a swap keeps the project's former repository.
func (r *Repositories) former(project uuid.UUID) string {
	return filepath.Join(r.staging, formerPrefix+project.String())
}

// setAside moves the repository at path, if there is one, to former.
func (r *Repositories) setAside(path, former string) (bool, error) {
	err := os.Rename(path, former)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("git: move %s aside: %w", path, err)
	}
	if r.stoppedAt(swapMoved) {
		return true, errStopped
	}
	return true, r.syncEntries(r.staging, r.repositories)
}

// RecoverCopies puts back every repository a swap moved aside and did not replace, and removes
// the fresh copies a stop left. It runs at a start, before anything serves or copies a repository
// and before the staging directory is emptied.
func (r *Repositories) RecoverCopies() error {
	if err := r.ownStaging(); err != nil {
		return err
	}
	entries, err := os.ReadDir(r.staging)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("git: list %s: %w", r.staging, err)
	}
	for _, entry := range entries {
		if project, found := generated(entry.Name(), formerPrefix); found {
			if err := r.recoverCopy(project); err != nil {
				return err
			}
		} else if _, found := generated(entry.Name(), copyPrefix); found {
			if err := os.RemoveAll(filepath.Join(r.staging, entry.Name())); err != nil {
				return fmt.Errorf("git: remove what a stopped copy left: %w", err)
			}
		}
	}
	return nil
}

// generated answers the id of a name that is prefix and a UUID as this server writes one.
func generated(name, prefix string) (uuid.UUID, bool) {
	rest, found := strings.CutPrefix(name, prefix)
	id, err := uuid.Parse(rest)
	return id, found && err == nil && id.String() == rest
}

// ownStaging refuses a staging directory that is a link: what is behind it is not this server's to
// remove or to take a repository from. None is fine.
func (r *Repositories) ownStaging() error {
	information, err := os.Lstat(r.staging)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("git: inspect %s: %w", r.staging, err)
	}
	if !information.IsDir() {
		return fmt.Errorf("git: %s is no directory of its own", r.staging)
	}
	return nil
}

// retireFormer removes, durably, what a swap kept of the project's former repository. The staging
// directory is synced even when nothing is there: a former sync may have failed.
func (r *Repositories) retireFormer(project uuid.UUID) error {
	if err := r.ownStaging(); err != nil {
		return err
	}
	if err := os.RemoveAll(r.former(project)); err != nil {
		return fmt.Errorf("git: remove a former repository of %s: %w", project, err)
	}
	return r.syncEntries(r.staging)
}

// OnSyncFailure has told a directory of a swap that could not be synced: a failed disk, on which
// the swap's renames may not last (B166). Set it before anything copies.
func (r *Repositories) OnSyncFailure(told func(path string, err error)) { r.unsynced = told }

// Directories are where the repositories and the swaps' staged ones lie, below the data
// directory.
func (r *Repositories) Directories() []string {
	return []string{filepath.Base(r.repositories), filepath.Base(r.staging)}
}

// syncEntries syncs directories a swap renames in; one that is not there has nothing to sync.
func (r *Repositories) syncEntries(directories ...string) error {
	var failures []error
	for _, directory := range directories {
		err := r.sync(directory)
		if err == nil || errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if r.unsynced != nil {
			r.unsynced(directory, err)
		}
		failures = append(failures, err)
	}
	return errors.Join(failures...)
}

// recoverCopy puts the project's former repository back where the project's place is empty.
func (r *Repositories) recoverCopy(project uuid.UUID) error {
	_, err := os.Lstat(r.Path(project))
	if err == nil {
		return nil // one is in place: a former one is left over
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("git: inspect the repository of %s: %w", project, err)
	}
	if err := r.ownStaging(); err != nil {
		return err
	}
	former := r.former(project)
	information, err := os.Lstat(former)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("git: inspect the former repository of %s: %w", project, err)
	}
	// A link put back would be a repository outside the data directory.
	if !information.IsDir() {
		return fmt.Errorf("git: %s is no directory of its own", former)
	}
	err = os.Rename(former, r.Path(project))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("git: put the repository of %s back: %w", project, err)
	}
	r.unchecked(project)
	return r.syncEntries(r.repositories, r.staging)
}

// syncTree syncs every file and directory below and including root.
func (r *Repositories) syncTree(root string) error {
	err := filepath.WalkDir(root, func(path string, _ fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		return r.sync(path)
	})
	if err != nil {
		return fmt.Errorf("git: sync %s: %w", root, err)
	}
	return nil
}

// syncPath syncs one file or directory.
func syncPath(path string) error {
	file, err := os.Open(path) //nolint:gosec // G304: the server's own repositories
	if err == nil {
		err = errors.Join(file.Sync(), file.Close())
	}
	if err != nil {
		return fmt.Errorf("git: sync %s: %w", path, err)
	}
	return nil
}

// Exists says whether the project has a repository.
func (r *Repositories) Exists(project uuid.UUID) (bool, error) {
	err := r.requireRepository(project)
	if errors.Is(err, model.ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

// Remove moves the project's repository into the trash and removes it there; one that is not
// there is no error. A former one that a swap left goes first: it would come back at the next start
// as the repository of a project that has none.
func (r *Repositories) Remove(project uuid.UUID) error {
	if err := r.retireFormer(project); err != nil {
		return err
	}
	if _, err := os.Lstat(r.Path(project)); errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	relative, err := filepath.Rel(r.dataDirectory, r.Path(project))
	if err != nil {
		return fmt.Errorf("git: remove the repository of %s: %w", project, err)
	}
	r.unchecked(project)
	return r.trash(relative)
}

// HeldRuns answers the runs whose commit the project's repository holds: a push's by its
// accepted ref, a run with ref's and a part's by its pin. None without anything in the project's
// place; a half-made repository is healed first, it may hold them.
func (r *Repositories) HeldRuns(ctx context.Context, project uuid.UUID) ([]uuid.UUID, error) {
	if _, err := os.Lstat(r.Path(project)); errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err := r.ensure(ctx, project, r.recoveryWait); err != nil {
		return nil, err
	}
	if err := r.verify(ctx, project); err != nil {
		return nil, err
	}
	return r.runsOf(ctx, project, acceptedRefs, pinRefs)
}
