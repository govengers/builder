package git

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
)

// consolidationLock is the file in a project's repository that one consolidation holds at a
// time, across processes (flock).
const consolidationLock = "builder-consolidation.lock"

// Projects answers the projects that have a repository under <data>/git, in the order of their
// ids. Entries that are no repository of a project id are left out.
func (r *Repositories) Projects() ([]uuid.UUID, error) {
	entries, err := os.ReadDir(r.repositories)
	if err != nil {
		return nil, fmt.Errorf("git: list %s: %w", r.repositories, err)
	}
	var projects []uuid.UUID
	for _, entry := range entries {
		name, isRepository := strings.CutSuffix(entry.Name(), ".git")
		project, err := uuid.Parse(name)
		if isRepository && err == nil && entry.IsDir() && project.String() == name {
			projects = append(projects, project)
		}
	}
	return projects, nil
}

// RunRefs answers the runs that have a ref refs/accepted/<run id>, refs/runs/<run id> or
// refs/pins/<run id> in the project's repository; the base refs are not asked for (B68:
// housekeeping never removes them).
func (r *Repositories) RunRefs(ctx context.Context, project uuid.UUID) ([]uuid.UUID, error) {
	output, err := r.git(ctx, r.Path(project), gitCall{arguments: []string{"for-each-ref", "--format=%(refname)", acceptedRefs, runRefs, pinRefs}})
	if err != nil {
		return nil, err
	}
	var runs []uuid.UUID
	for _, ref := range strings.Fields(string(output)) {
		name := ref[strings.LastIndexByte(ref, '/')+1:]
		if run, err := uuid.Parse(name); err == nil && run.String() == name && !slices.Contains(runs, run) {
			runs = append(runs, run)
		}
	}
	return runs, nil
}

// DeleteRunRefs deletes refs/accepted/<run id>, refs/runs/<run id> and refs/pins/<run id> of
// every run in one transaction; a ref that is gone already is no error. The base refs stay (B68,
// B75). Every ref is loose (nothing packs refs), so no packed-refs.lock is taken.
func (r *Repositories) DeleteRunRefs(ctx context.Context, project uuid.UUID, runs []uuid.UUID) error {
	if len(runs) == 0 {
		return nil
	}
	var commands strings.Builder
	commands.WriteString("start\n")
	for _, run := range runs {
		fmt.Fprintf(&commands, "delete %s%s\ndelete %s%s\ndelete %s%s\n", acceptedRefs, run, runRefs, run, pinRefs, run)
	}
	commands.WriteString("prepare\ncommit\n")
	return r.updateRefs(ctx, project, commands.String())
}

// ExpireRetired deletes the retired base refs of the project retired before, and answers how
// many (B75).
func (r *Repositories) ExpireRetired(ctx context.Context, project uuid.UUID, before time.Time) (int, error) {
	output, err := r.git(ctx, r.Path(project), gitCall{arguments: []string{"for-each-ref", "--format=%(refname)", retiredRefs}})
	if err != nil {
		return 0, err
	}
	var commands strings.Builder
	commands.WriteString("start\n")
	expired := 0
	for _, ref := range strings.Fields(string(output)) {
		seconds, _, _ := strings.Cut(strings.TrimPrefix(ref, retiredRefs), "/")
		retiredAt, err := strconv.ParseInt(seconds, 10, 64)
		if err == nil && time.Unix(retiredAt, 0).Before(before) {
			fmt.Fprintf(&commands, "delete %s\n", ref)
			expired++
		}
	}
	if expired == 0 {
		return 0, nil
	}
	commands.WriteString("prepare\ncommit\n")
	return expired, r.updateRefs(ctx, project, commands.String())
}

func (r *Repositories) updateRefs(ctx context.Context, project uuid.UUID, commands string) error {
	_, err := r.git(ctx, r.Path(project), gitCall{arguments: []string{"update-ref", "--stdin"}, stdin: strings.NewReader(commands)})
	return err
}

// Pin holds the commit of a run with ref in the project's repository with refs/pins/<run id>,
// until housekeeping releases it with the run's other refs (B69, B75). It answers
// model.ErrCommitNotFound only when git confirms the repository has no such commit; any other
// failure is the infrastructure's, and the caller does not queue the run. The pin is written,
// then the object it names is checked.
func (r *Repositories) Pin(ctx context.Context, project, run uuid.UUID, commit string) error {
	if err := r.Ensure(ctx, project); err != nil {
		return err
	}
	path := r.Path(project)
	if _, err := r.git(ctx, path, gitCall{arguments: []string{"update-ref", pinRefs + run.String(), commit}}); err != nil {
		exists, checkError := r.objectExists(ctx, path, commit)
		switch {
		case checkError != nil:
			return errors.Join(err, checkError)
		case !exists:
			return fmt.Errorf("pin %s: %w", commit, model.ErrCommitNotFound)
		default:
			return err
		}
	}
	kind, err := r.git(ctx, path, gitCall{arguments: []string{"cat-file", "-t", commit}})
	if err != nil {
		return err
	}
	if strings.TrimSpace(string(kind)) != "commit" {
		_, deleteError := r.git(ctx, path, gitCall{arguments: []string{"update-ref", "-d", pinRefs + run.String()}})
		return errors.Join(fmt.Errorf("pin %s, a %s: %w", commit, strings.TrimSpace(string(kind)), model.ErrCommitNotFound), deleteError)
	}
	return nil
}

// objectExists asks git whether the repository holds the object: cat-file -e exits 1 for an
// object it does not have, and with another status when it could not look.
func (r *Repositories) objectExists(ctx context.Context, path, object string) (bool, error) {
	_, err := r.git(ctx, path, gitCall{arguments: []string{"cat-file", "-e", object}})
	if process.ExitCode(err) == 1 {
		return false, nil
	}
	return err == nil, err
}

// PackCount answers how many packs the project's repository holds: every push lands as one
// (receive.unpackLimit=1, B75).
func (r *Repositories) PackCount(project uuid.UUID) (int, error) {
	packs, err := filepath.Glob(filepath.Join(r.Path(project), "objects", "pack", "*.pack"))
	if err != nil {
		return 0, fmt.Errorf("git: count the packs of %s: %w", project, err)
	}
	return len(packs), nil
}

// Consolidate merges the project's packs geometrically (git repack -d --geometric=2) and removes
// no object that is not in the new pack: nothing unreachable is pruned (B75). One consolidation
// runs per repository at a time, across processes: a repository whose lock another holds answers
// model.ErrConflict at once, never a wait. repack runs in a process group of its own, which is
// killed and drained on every way out before the lock is released.
func (r *Repositories) Consolidate(ctx context.Context, project uuid.UUID) error {
	path := r.Path(project)
	lock, err := os.OpenFile(filepath.Join(path, consolidationLock), os.O_RDWR|os.O_CREATE, 0o640) //nolint:gosec // G304: the path is builder's own
	if err != nil {
		return fmt.Errorf("git: open the consolidation lock of %s: %w", project, err)
	}
	defer func() { _ = lock.Close() }() // the lock is released before, explicitly
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return fmt.Errorf("git: another consolidation of %s runs: %w", project, model.ErrConflict)
		}
		return fmt.Errorf("git: lock the consolidation of %s: %w", project, err)
	}
	// An explicit unlock, not the close alone: a process forked meanwhile holds a copy of the
	// descriptor until it executes its program, and the lock would live on with that copy.
	defer func() { _ = syscall.Flock(int(lock.Fd()), syscall.LOCK_UN) }() // a closed descriptor's lock is gone anyway
	_, err = r.git(ctx, path, gitCall{arguments: []string{"repack", "-d", "-q", "--geometric=2"}, ownGroup: true})
	return err
}
