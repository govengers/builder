package git

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
)

// collectionLock is the file in a project's repository that one collection holds at a time,
// across processes (flock); its time of change is when the repository was collected last.
const collectionLock = "builder-gc.lock"

// pruneDateLayout is a date git's --prune reads exactly.
const pruneDateLayout = "2006-01-02 15:04:05 -0700"

// Projects answers the projects that have a repository under <data>/git, the one collected
// longest ago first, so a pass that stops at its limit is continued by the next one with the
// repositories it did not reach. Entries that are no repository of a project id are left out.
func (r *Repositories) Projects() ([]uuid.UUID, error) {
	entries, err := os.ReadDir(r.repositories)
	if err != nil {
		return nil, fmt.Errorf("git: list %s: %w", r.repositories, err)
	}
	type collected struct {
		project uuid.UUID
		last    time.Time
	}
	var found []collected
	for _, entry := range entries {
		name, isRepository := strings.CutSuffix(entry.Name(), ".git")
		project, err := uuid.Parse(name)
		if !isRepository || err != nil || !entry.IsDir() || project.String() != name {
			continue
		}
		var last time.Time
		if information, err := os.Stat(filepath.Join(r.Path(project), collectionLock)); err == nil {
			last = information.ModTime()
		}
		found = append(found, collected{project: project, last: last})
	}
	slices.SortStableFunc(found, func(left, right collected) int { return left.last.Compare(right.last) })
	projects := make([]uuid.UUID, 0, len(found))
	for _, entry := range found {
		projects = append(projects, entry.project)
	}
	return projects, nil
}

// RunRefs answers the runs that have a ref refs/accepted/<run id> or refs/runs/<run id> in the
// project's repository; the base refs are not asked for (B68: housekeeping never removes them).
func (r *Repositories) RunRefs(ctx context.Context, project uuid.UUID) ([]uuid.UUID, error) {
	output, err := r.git(ctx, r.Path(project), gitCall{arguments: []string{"for-each-ref", "--format=%(refname)", acceptedRefs, runRefs}})
	if err != nil {
		return nil, err
	}
	var runs []uuid.UUID
	for _, ref := range strings.Fields(string(output)) {
		name := strings.TrimPrefix(strings.TrimPrefix(ref, acceptedRefs), runRefs)
		if run, err := uuid.Parse(name); err == nil && run.String() == name && !slices.Contains(runs, run) {
			runs = append(runs, run)
		}
	}
	return runs, nil
}

// DeleteRunRefs deletes refs/accepted/<run id> and refs/runs/<run id> of every run in one
// transaction; a ref that is gone already is no error. The base refs stay (B68, B75).
func (r *Repositories) DeleteRunRefs(ctx context.Context, project uuid.UUID, runs []uuid.UUID) error {
	if len(runs) == 0 {
		return nil
	}
	var commands strings.Builder
	commands.WriteString("start\n")
	for _, run := range runs {
		fmt.Fprintf(&commands, "delete %s%s\ndelete %s%s\n", acceptedRefs, run, runRefs, run)
	}
	commands.WriteString("prepare\ncommit\n")
	_, err := r.git(ctx, r.Path(project), gitCall{arguments: []string{"update-ref", "--stdin"}, stdin: strings.NewReader(commands.String())})
	return err
}

// Collect packs the project's repository and prunes the objects no ref reaches that are older
// than expire (git gc --prune=<expire>, B75), and answers by how many bytes the repository
// shrank. The grace before expire keeps every object a push in flight or a workspace's fetch
// may still need: a quarantined pack, a thin pack's base, an object written a moment ago. One
// collection runs per repository at a time, across processes: a repository whose lock another
// holds answers model.ErrConflict at once, it is never waited for.
func (r *Repositories) Collect(ctx context.Context, project uuid.UUID, expire time.Time) (int64, error) {
	path := r.Path(project)
	lock, err := os.OpenFile(filepath.Join(path, collectionLock), os.O_RDWR|os.O_CREATE, 0o640) //nolint:gosec // G304: the path is builder's own
	if err != nil {
		return 0, fmt.Errorf("git: open the collection lock of %s: %w", project, err)
	}
	defer func() { _ = lock.Close() }() // closing releases the lock
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return 0, fmt.Errorf("git: another collection of %s runs: %w", project, model.ErrConflict)
		}
		return 0, fmt.Errorf("git: lock the collection of %s: %w", project, err)
	}
	before, err := treeBytes(path)
	if err != nil {
		return 0, err
	}
	_, err = r.git(ctx, path, gitCall{
		// No detaching, no gc of its own afterwards; reflogs are off in a bare repository.
		configuration: []string{"gc.autoDetach=false", "gc.auto=0"},
		arguments:     []string{"gc", "--quiet", "--prune=" + expire.UTC().Format(pruneDateLayout)},
	})
	if err != nil {
		return 0, err
	}
	now := time.Now()
	if err := os.Chtimes(lock.Name(), now, now); err != nil {
		return 0, fmt.Errorf("git: record the collection of %s: %w", project, err)
	}
	after, err := treeBytes(path)
	if err != nil {
		return 0, err
	}
	return max(0, before-after), nil
}

// treeBytes adds up the sizes of the files under path without following a link.
func treeBytes(path string) (int64, error) {
	var total int64
	err := filepath.WalkDir(path, func(_ string, entry fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil // removed while it was walked: a repack replaces its packs
			}
			return err
		}
		if entry.Type().IsRegular() {
			if information, err := entry.Info(); err == nil {
				total += information.Size()
			}
		}
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("git: measure %s: %w", path, err)
	}
	return total, nil
}
