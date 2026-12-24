package git

import (
	"context"
	"fmt"
	"strings"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
)

// RunCommit is what the project's repository holds of one run: the snapshot under each of its
// refs, zero for a ref that is not there.
type RunCommit struct {
	// Accepted and Pinned are what a run's intake wrote: the push it took, the commit it pinned.
	Accepted, Pinned model.Snapshot
	// Pushed is a push receive-pack landed and nothing has taken yet.
	Pushed model.Snapshot
}

// RunCommits are the refs of the project's repository by run (B166).
func (r *Repositories) RunCommits(ctx context.Context, project uuid.UUID) (map[uuid.UUID]RunCommit, error) {
	if err := r.Ensure(ctx, project); err != nil {
		return nil, err
	}
	commits := map[uuid.UUID]RunCommit{}
	// Streamed: a listing grows with the repository, past what is captured of an output, and a ref
	// it left out would be a run's files taken for lost.
	err := r.lines(ctx, r.Path(project), gitCall{arguments: []string{"for-each-ref", "--format=%(refname) %(objectname) %(tree)", acceptedRefs, pinRefs, runRefs}}, func(line []byte) error {
		fields := strings.Fields(string(line))
		if len(fields) < 2 {
			return nil
		}
		name := fields[0]
		run, err := uuid.Parse(name[strings.LastIndexByte(name, '/')+1:])
		if err != nil {
			return nil //nolint:nilerr // no run's ref
		}
		snapshot := model.Snapshot{Commit: fields[1]}
		if len(fields) > 2 {
			snapshot.Tree = fields[2]
		}
		held := commits[run]
		switch {
		case strings.HasPrefix(name, acceptedRefs):
			held.Accepted = snapshot
		case strings.HasPrefix(name, pinRefs):
			held.Pinned = snapshot
		default:
			held.Pushed = snapshot
		}
		commits[run] = held
		return nil
	})
	if err != nil {
		return nil, err
	}
	return commits, nil
}

// Whole says whether the project's repository has the object, a commit or a tree, with all it
// reaches that no ref holds: what a ref may be written on again (B166). model.ErrNotFound when
// git names it, or an object below it, as missing; any other failure is git's, not a proof.
func (r *Repositories) Whole(ctx context.Context, project uuid.UUID, object string) error {
	if err := r.Ensure(ctx, project); err != nil {
		return err
	}
	ctx, release, err := r.Hold(ctx, project, model.HoldIntake)
	if err != nil {
		return err
	}
	defer release()
	path := r.Path(project)
	switch exists, err := r.objectExists(ctx, path, object); {
	case err != nil:
		return err
	case !exists:
		return model.ErrNotFound
	}
	// With a pack it cannot read git names objects as missing and ends with 0: the first it names is
	// looked for again, the careful way. Its answer is streamed to the end: cut, it would say whole.
	named := ""
	err = r.lines(ctx, path, gitCall{arguments: []string{"rev-list", "--objects", "--missing=print", object, "--not", "--all"}}, func(line []byte) error {
		if missing, found := strings.CutPrefix(strings.TrimSpace(string(line)), "?"); found && named == "" {
			named = missing
		}
		return nil
	})
	if err != nil || named == "" {
		return err
	}
	switch exists, err := r.objectExists(ctx, path, named); {
	case err != nil:
		return err
	case exists:
		return fmt.Errorf("git: rev-list names %s missing below %s, the repository has it", named, object)
	}
	return model.ErrNotFound
}
