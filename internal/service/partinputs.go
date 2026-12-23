package service

import (
	"context"
	"fmt"
	"slices"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
)

// cutParts answers the part runs of a waiting split run whose parts declare inputs (B141), and nil
// for any other run, a refused tree's among them: each such part's run holds only what its inputs
// name of the snapshot's tree, at the commit P of that tree, pinned under the run's id. The trees
// are written here, before the queue's transaction; a part whose inputs match nothing carries
// model.SummaryNoInputs and is ended red as it is queued. A pin whose run is never written goes
// with housekeeping (B75).
func (s *IntakeService) cutParts(ctx context.Context, id uuid.UUID, snapshot model.Snapshot, counted TreeCount) ([]model.Run, error) {
	run, err := s.runs.ByID(ctx, id)
	if err != nil {
		return nil, err
	}
	// a follower is cut at its insertion (B168)
	declared := slices.DeleteFunc(slices.Clone(run.Recipe.Parts), func(part model.Part) bool { return part.Inputs == nil || len(part.Needs) > 0 })
	// a repeated queue of a run that left waiting writes nothing: nothing is cut for it
	if counted.Refusal != nil || len(declared) == 0 || run.State != model.RunStateWaiting {
		return nil, nil //nolint:nilerr // a refused tree is queued refused, without parts: no failure of this step
	}
	queued := *run
	queued.Tree, queued.TreeTotals = snapshot.Tree, counted.Totals
	commit := run.Commit // the ref's commit, as a part without inputs names it
	if run.Pushed {
		if commit, err = s.remote.SnapshotCommitID(snapshot.Tree); err != nil {
			return nil, err
		}
	}
	cut, trees, err := cutInputs(ctx, s.remote, run.ProjectID, snapshot.Tree, declared)
	if err != nil {
		return nil, fmt.Errorf("the inputs of the parts of run %s: %w", id, err)
	}
	// the shards are chosen here, by the tree each part is keyed by, so each is cut and held once
	counts, err := s.runs.ShardCounts(ctx, queued, trees)
	if err != nil {
		return nil, err
	}
	parts := queued.WithShards(counts).PartRuns(commit)
	return parts, holdRuns(ctx, s.remote, parts, cut)
}

// holdRuns gives each part run an id and, where its part was cut, the tree cut for it, pinned
// under that id (B141).
func holdRuns(ctx context.Context, remote Remote, runs []model.Run, cut map[string]model.CutTree) error {
	for index := range runs {
		run := &runs[index]
		var err error
		if run.ID, err = uuid.NewV7(); err != nil {
			return fmt.Errorf("make a run id: %w", err)
		}
		if held, declared := cut[run.Part]; declared {
			if err := holdCut(ctx, remote, run, held); err != nil {
				return fmt.Errorf("the inputs of part %s: %w", run.Part, err)
			}
		}
	}
	return nil
}

// cutInputs cuts tree by the inputs of parts, all of which declare some, in one reading of it,
// and answers the cuts and their trees by part.
func cutInputs(ctx context.Context, remote Remote, project uuid.UUID, tree string, parts []model.Part) (map[string]model.CutTree, map[string]string, error) {
	cut, trees := map[string]model.CutTree{}, map[string]string{}
	if len(parts) == 0 {
		return cut, trees, nil
	}
	keeps := make([]func(string) bool, 0, len(parts))
	for _, part := range parts {
		keeps = append(keeps, func(file string) bool { return model.ReadsInput(part.Inputs, file) })
	}
	written, err := remote.Cut(ctx, project, tree, keeps)
	if err != nil {
		return nil, nil, err
	}
	for index, part := range parts {
		cut[part.Name], trees[part.Name] = written[index], written[index].Snapshot.Tree
	}
	return cut, trees, nil
}

// holdCut gives the part run the tree cut for it, its commit pinned under the run's id.
func holdCut(ctx context.Context, remote Remote, part *model.Run, cut model.CutTree) error {
	part.Commit, part.Tree, part.TreeTotals = cut.Snapshot.Commit, cut.Snapshot.Tree, &cut.Totals
	if cut.Totals.Files == 0 {
		part.Summary = model.SummaryNoInputs
		return nil
	}
	return remote.Pin(ctx, part.ProjectID, part.ID, part.Commit)
}
