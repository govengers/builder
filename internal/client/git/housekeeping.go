package git

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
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

// packedRefsLock is the lock git takes, at the repository's root, for every ref transaction that
// deletes a ref, whether a packed-refs file exists or not. A git killed while it holds it leaves
// it behind, and every later deletion in the repository then fails after git's wait for it (B75).
const packedRefsLock = "packed-refs.lock"

// RemoveStalePackedRefsLock removes the packed-refs.lock at the root of the project's repository
// when it is at least olderThan old at now (by its modification time), and answers its age and
// whether it went; no lock is no error. A link of that name is removed itself, never its target,
// and no other lock is touched. A live transaction holds the lock only from its prepare to its
// commit, so the caller chooses olderThan beyond every such hold, or calls it while no git of the
// server runs on the repository.
func (r *Repositories) RemoveStalePackedRefsLock(project uuid.UUID, olderThan time.Duration, now time.Time) (time.Duration, bool, error) {
	path := filepath.Join(r.Path(project), packedRefsLock)
	information, err := os.Lstat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("git: inspect %s: %w", path, err)
	}
	age := now.Sub(information.ModTime())
	if age < olderThan {
		return age, false, nil
	}
	// The lock exists as inspected: no git can take it while it is there, so nothing replaced it
	// between the inspection and the removal.
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return age, false, fmt.Errorf("git: remove %s: %w", path, err)
	}
	return age, true, nil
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
// B75). Every ref is loose (nothing packs refs), but git takes packed-refs.lock for the deletion
// all the same (RemoveStalePackedRefsLock).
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

// Unpin drops the pin of a run whose intake pinned it after the run stopped waiting (B117).
func (r *Repositories) Unpin(ctx context.Context, project, run uuid.UUID) error {
	_, err := r.git(ctx, r.Path(project), gitCall{arguments: []string{"update-ref", "-d", pinRefs + run.String()}})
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
	ctx, release, err := r.Hold(ctx, project, model.HoldIntake)
	if err != nil {
		return err
	}
	defer release()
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

// objectExists asks git whether the repository holds the object. git's cat-file -e exits 1 also
// when it could not look (an object directory it may not search), so an answer of absence is
// believed only when the server's own look at the object store finds nothing wrong: the loose
// object's entry is not there (ENOENT, no other error), the pack directory can be listed and
// every pack and index in it can be opened (B75). Anything else is the infrastructure's failure, never a missing commit.
func (r *Repositories) objectExists(ctx context.Context, path, object string) (bool, error) {
	_, err := r.git(ctx, path, gitCall{arguments: []string{"cat-file", "-e", object}})
	if process.ExitCode(err) != 1 {
		return err == nil, err
	}
	if !objectIDPattern.MatchString(object) {
		return false, nil
	}
	objects := filepath.Join(path, "objects")
	if _, err := os.Lstat(filepath.Join(objects, object[:2], object[2:])); !errors.Is(err, fs.ErrNotExist) {
		return false, fmt.Errorf("git: the object store of %s answers for %s: %w", path, object, errors.Join(err, errAmbiguousAbsence))
	}
	packs := filepath.Join(objects, "pack")
	entries, err := os.ReadDir(packs)
	if err != nil {
		return false, fmt.Errorf("git: the packs of %s: %w", path, errors.Join(err, errAmbiguousAbsence))
	}
	// A pack or index git could not read looks to it like a pack without the object: each one is
	// opened here (their number is bounded by the consolidation).
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".pack") && !strings.HasSuffix(entry.Name(), ".idx") {
			continue
		}
		file, err := os.Open(filepath.Join(packs, entry.Name())) //nolint:gosec // G304: the repository's own packs
		if err != nil {
			return false, fmt.Errorf("git: the pack %s of %s: %w", entry.Name(), path, errors.Join(err, errAmbiguousAbsence))
		}
		_ = file.Close() // opened for reading only
	}
	return false, nil
}

// errAmbiguousAbsence is git's "not there" that the object store does not confirm.
var errAmbiguousAbsence = errors.New("git found no object, but the object store could not be read")

// objectIDPattern is a full object id as git prints it.
var objectIDPattern = regexp.MustCompile(`^[0-9a-f]{40}([0-9a-f]{24})?$`)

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
// model.ErrConflict at once, never a wait. The lock is the whole group's: repack gets its
// descriptor and passes it on to every process it starts, so a group that outlives a server
// that died keeps the repository locked until its last process has ended. repack runs in a
// process group of its own, which is killed and drained on every way out; only then is the lock
// released.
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
	// An explicit unlock once the group is gone, not the close alone: a process forked meanwhile
	// holds a copy of the descriptor until it executes its program (then close-on-exec drops it),
	// and the lock would live on with that copy for that instant.
	defer func() { _ = syscall.Flock(int(lock.Fd()), syscall.LOCK_UN) }() // a closed descriptor's lock is gone anyway
	_, err = r.git(ctx, path, gitCall{
		// One thread: a consolidation is background work and never takes the CPUs of the runs.
		configuration: []string{"pack.threads=1"},
		arguments:     []string{"repack", "-d", "-q", "--geometric=2"}, ownGroup: true, extraFiles: []*os.File{lock},
	})
	return err
}
