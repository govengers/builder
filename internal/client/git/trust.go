package git

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/google/uuid"
)

// TrustMark is one commit of a protected branch's first-parent chain as the trust index keeps it
// (B114): the commit, its tree and its committer time, which orders marks across branches, and, as
// the walk read it, its first parent (empty for a root), which tells whether a fast-forward's
// additions join the head they were walked from.
type TrustMark struct {
	Commit    string
	Tree      string
	Committed int64 // seconds since the epoch
	Parent    string
}

// FirstParentWalk is a walk of a protected branch (B114): from Head, with Stop set only the commits
// a fast-forward from Stop to Head adds (`Head ^Stop`), at most Limit marks.
type FirstParentWalk struct {
	Head  string
	Stop  string
	Limit int
}

// errWalkEnough ends a walk that has its marks; it is no failure.
var errWalkEnough = errors.New("git: the walk has its marks")

// FirstParentMarks walks the first-parent chain of the walk's head in the project's repository,
// newest first, with `git rev-list --first-parent --format`, streamed: each mark goes to each as git
// prints it. It stops after the walk's limit of marks and answers whether more commits were there
// (B114: a commit the walk did not reach is not covered). git is interrupted, never killed, when ctx
// ends.
func (r *Repositories) FirstParentMarks(ctx context.Context, project uuid.UUID, walk FirstParentWalk, each func(TrustMark) error) (bool, error) {
	head, stop, limit := walk.Head, walk.Stop, walk.Limit
	if limit < 1 {
		return false, errors.New("git: a walk needs a positive limit")
	}
	arguments := []string{"rev-list", "--first-parent", "--format=%T %ct %P", "--max-count=" + strconv.Itoa(limit+1), head}
	if stop != "" {
		arguments = append(arguments, "^"+stop)
	}
	walked, more := 0, false
	var commit string
	lines := &lineWriter{line: func(line []byte) error {
		if found, isCommit := bytes.CutPrefix(line, []byte("commit ")); isCommit {
			commit = string(found)
			return nil
		}
		if walked == limit {
			more = true
			return errWalkEnough
		}
		mark, err := parseMark(commit, line)
		if err != nil {
			return err
		}
		walked++
		return each(mark)
	}}
	_, err := r.git(ctx, r.Path(project), gitCall{arguments: arguments, stdout: lines, interrupt: true})
	if more {
		return true, nil // git may end on its closed output: the walk has what it needs
	}
	if err != nil {
		return false, fmt.Errorf("git: walk the first-parent chain of %s: %w", head, err)
	}
	if err := lines.close(); err != nil {
		return false, err
	}
	return false, nil
}

// parseMark reads one "<tree> <committer time> <parents>" line of a commit.
func parseMark(commit string, line []byte) (TrustMark, error) {
	fields := strings.Fields(string(line))
	if len(fields) < 2 || commit == "" {
		return TrustMark{}, fmt.Errorf("git: an unexpected line of rev-list: %q", line)
	}
	seconds, err := strconv.ParseInt(fields[1], 10, 64)
	if err != nil {
		return TrustMark{}, fmt.Errorf("git: an unexpected line of rev-list: %q", line)
	}
	mark := TrustMark{Commit: commit, Tree: fields[0], Committed: seconds}
	if len(fields) > 2 {
		mark.Parent = fields[2]
	}
	return mark, nil
}
