package git

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
)

// PackOf writes a body of the push that brought commit as the run's, made from the repository
// (B167): the command that creates the run's ref and a pack of the commit, without its parent
// only where a base ref names that parent: a published base is one whose own push the record
// holds, so a replay has it first; of any other parent the record may hold nothing. It is what
// the record keeps of a push: made from what was accepted, whatever the client sent, and it fails
// when an object is missing. It answers the parent it left out, empty for none.
func (r *Repositories) PackOf(ctx context.Context, project, run uuid.UUID, commit string, output io.Writer) (string, error) {
	if err := r.Ensure(ctx, project); err != nil {
		return "", err
	}
	ctx, release, err := r.Hold(ctx, project, model.HoldIntake)
	if err != nil {
		return "", err
	}
	defer release()
	parent := r.publishedParent(ctx, r.Path(project), commit)
	revisions := commit + "\n"
	if parent != "" {
		revisions += "^" + parent + "\n"
	}
	command := strings.Repeat("0", len(commit)) + " " + commit + " " + runRefs + run.String() + "\x00 report-status\n"
	if _, err := fmt.Fprintf(output, "%04x%s0000", len(command)+4, command); err != nil {
		return "", fmt.Errorf("git: write the command of the body: %w", err)
	}
	_, err = r.git(ctx, r.Path(project), gitCall{arguments: []string{"pack-objects", "--revs", "--stdout", "--quiet"}, stdin: strings.NewReader(revisions), stdout: output})
	return parent, err
}

// publishedParent is the parent of commit where a base ref of the repository at path names it now,
// empty else. One git says it, since the push waits for it; where it cannot, of a commit without a
// parent for one, the whole commit is packed.
func (r *Repositories) publishedParent(ctx context.Context, path, commit string) string {
	published, err := r.git(ctx, path, gitCall{arguments: []string{"for-each-ref", "--count=1", "--format=%(objectname)", "--points-at=" + commit + "^", baseRefs}})
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(published))
}

// ErrNotTaken is a replayed push receive-pack refused for want of what it leans on: proof that
// something is missing. Every other failure of a replay is one of this machine, to be tried again.
var ErrNotTaken = errors.New("git: the replayed push was not taken")

// reportLacksObjects is what receive-pack's report says of a ref whose objects are not all there.
const reportLacksObjects = "missing necessary objects"

// ErrOtherCommit is a replayed push whose run's ref names another commit than expected.
var ErrOtherCommit = errors.New("git: the run's ref names another commit")

// Replay takes a kept body of the run's push into the project's repository (B167): the same
// receive-pack and hook as the push's, which does not ask for an advertised parent: a replica has
// the parent's objects from an earlier replay and no base ref for them. The body was proven by
// the record's count and digest, and one made again from the repository may be larger than the
// push was, so no bound on its size holds here. It ends with the run's ref at commit, there
// already or made by it; anything else is an error.
func (r *Repositories) Replay(ctx context.Context, project, run uuid.UUID, commit string, body io.Reader) error {
	if err := r.Ensure(ctx, project); err != nil {
		return err
	}
	ctx, release, err := r.Hold(ctx, project, model.HoldPush)
	if err != nil {
		return err
	}
	defer release()
	path := r.Path(project)
	var report strings.Builder
	if _, err := r.git(ctx, "", gitCall{
		// Without fsck: the body is what an accepted push was made of, checked then, and with fsck
		// a missing parent ends index-pack, whose report names no missing object.
		refs: path, configuration: append(r.receiveConfiguration(), "receive.maxInputSize=0", "receive.fsckObjects=false"), arguments: []string{"receive-pack", "--stateless-rpc", path},
		environment: []string{"BUILDER_PUSH_REF=" + runRefs + run.String(), "BUILDER_REPLAY=1"}, stdin: body, stdout: &report,
	}); err != nil {
		return err
	}
	output, err := r.git(ctx, path, gitCall{arguments: []string{"for-each-ref", "--format=%(objectname)", acceptedRefs + run.String(), runRefs + run.String()}})
	if err != nil {
		return err
	}
	switch named, _, _ := strings.Cut(string(output), "\n"); named {
	case "":
		if !strings.Contains(report.String(), reportLacksObjects) {
			return fmt.Errorf("git: the replayed push of run %s got no ref at %s: %q", run, commit, report.String())
		}
		return fmt.Errorf("%w: run %s got no ref at %s: %q", ErrNotTaken, run, commit, report.String())
	case commit:
		return nil
	default:
		return fmt.Errorf("%w: run %s names %s, not %s", ErrOtherCommit, run, named, commit)
	}
}
