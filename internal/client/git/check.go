package git

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/process"
)

// The one rule of a repository's check (B166): a copy fetches nothing into a repository, and no
// run is reported held by one, that has not passed its check in this process. A machine that died
// may have left objects torn, files of the right name that cannot be read, so the first check of a
// process reads every object. Whoever makes, heals or puts back a repository marks it unchecked;
// only a fresh copy, fetched whole with every object checked and synced, counts as passed.

// check is what this process knows of one repository.
type check struct {
	// marked counts the marks, so a check that ran while the repository changed says nothing.
	marked int
	passed bool
	// failure is why the last check failed: it is not run again until the repository is another.
	failure error
}

// checkOf answers what is known of the project's repository.
func (r *Repositories) checkOf(project uuid.UUID) check {
	r.checking.Lock()
	defer r.checking.Unlock()
	return r.checks[project]
}

// unchecked marks the project's repository as another than any that was checked.
func (r *Repositories) unchecked(project uuid.UUID) { r.mark(project, false) }

// checkedWhole marks a repository that was just fetched whole.
func (r *Repositories) checkedWhole(project uuid.UUID) { r.mark(project, true) }

func (r *Repositories) mark(project uuid.UUID, passed bool) {
	r.checking.Lock()
	defer r.checking.Unlock()
	r.checks[project] = check{marked: r.checks[project].marked + 1, passed: passed}
}

// verify passes a repository that passed already; another is read whole once, and a failure is
// remembered.
func (r *Repositories) verify(ctx context.Context, project uuid.UUID) error {
	known := r.checkOf(project)
	if known.passed || known.failure != nil {
		return known.failure
	}
	return r.examine(ctx, project, known, true)
}

// Connected checks that every ref's objects are there, trees and blobs included: an unchanged ref
// is never fetched again, so only this finds what a repository lost since it passed. One that did
// not pass yet is read whole (verify), which finds torn objects too.
func (r *Repositories) Connected(ctx context.Context, project uuid.UUID) error {
	known := r.checkOf(project)
	if !known.passed {
		return r.verify(ctx, project)
	}
	return r.examine(ctx, project, known, false)
}

// examine runs git's check, with contents every object's too, and keeps its answer for the
// repository as known had it. A check that was cut off says nothing.
func (r *Repositories) examine(ctx context.Context, project uuid.UUID, known check, contents bool) error {
	arguments := []string{"fsck", "--no-dangling", "--no-progress"}
	if !contents {
		arguments = append(arguments, "--connectivity-only")
	}
	_, err := r.git(ctx, r.Path(project), gitCall{arguments: arguments})
	var answered *process.ExitError
	// else git did not run to an end, or was killed (no status): nothing is known
	said := err == nil || errors.As(err, &answered) && answered.Code >= 0
	if err != nil {
		err = fmt.Errorf("git: the repository of %s lacks objects: %w", project, err)
	}
	if ctx.Err() != nil || !said {
		return err
	}
	r.checking.Lock()
	defer r.checking.Unlock()
	if r.checks[project].marked == known.marked {
		r.checks[project] = check{marked: known.marked, passed: err == nil, failure: err}
	}
	return err
}
