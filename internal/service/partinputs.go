package service

import (
	"context"
	"fmt"
	"maps"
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
	inputs := map[string][]string{}
	for _, part := range run.Recipe.Parts {
		if part.Inputs != nil {
			inputs[part.Name] = part.Inputs
		}
	}
	// a repeated queue of a run that left waiting writes nothing: nothing is cut for it
	if counted.Refusal != nil || len(inputs) == 0 || run.State != model.RunStateWaiting {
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
	cut, err := s.cutTrees(ctx, run.ProjectID, snapshot.Tree, inputs)
	if err != nil {
		return nil, fmt.Errorf("the inputs of the parts of run %s: %w", id, err)
	}
	// the shards are chosen here, by the tree each part is keyed by, so each is cut and held once
	trees := make(map[string]string, len(cut))
	for name, held := range cut {
		trees[name] = held.Snapshot.Tree
	}
	counts, err := s.runs.ShardCounts(ctx, queued, trees)
	if err != nil {
		return nil, err
	}
	parts := queued.WithShards(counts).PartRuns(commit)
	for index := range parts {
		part := &parts[index]
		if part.ID, err = uuid.NewV7(); err != nil {
			return nil, fmt.Errorf("make a run id: %w", err)
		}
		if held, declared := cut[part.Part]; declared {
			if err := s.holdCut(ctx, part, held); err != nil {
				return nil, fmt.Errorf("the inputs of part %s: %w", part.Part, err)
			}
		}
	}
	return parts, nil
}

// cutTrees cuts tree by each part's inputs, all in one reading of it, and answers them by part.
func (s *IntakeService) cutTrees(ctx context.Context, project uuid.UUID, tree string, inputs map[string][]string) (map[string]model.CutTree, error) {
	names := slices.Sorted(maps.Keys(inputs))
	keeps := make([]func(string) bool, 0, len(names))
	for _, name := range names {
		globs := inputs[name]
		keeps = append(keeps, func(file string) bool { return model.ReadsInput(globs, file) })
	}
	written, err := s.remote.Cut(ctx, project, tree, keeps)
	if err != nil {
		return nil, err
	}
	cut := make(map[string]model.CutTree, len(names))
	for index, name := range names {
		cut[name] = written[index]
	}
	return cut, nil
}

// holdCut gives the part run the tree cut for it, its commit pinned under the run's id.
func (s *IntakeService) holdCut(ctx context.Context, part *model.Run, cut model.CutTree) error {
	part.Commit, part.Tree, part.TreeTotals = cut.Snapshot.Commit, cut.Snapshot.Tree, &cut.Totals
	if cut.Totals.Files == 0 {
		part.Summary = model.SummaryNoInputs
		return nil
	}
	return s.remote.Pin(ctx, part.ProjectID, part.ID, part.Commit)
}
