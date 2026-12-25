package service

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runlog"
)

// queueFollowers queues the runs of the due followers of the split run whose runs are parts
// (B168) and says so in its log. It answers whether the record changed. Files that cannot be given
// end the split run errored.
func (s *PartsService) queueFollowers(ctx context.Context, parent model.Run, parts []model.Run, due []model.Part) (bool, error) {
	insertions, err := s.insertions(ctx, parent, due)
	if err != nil {
		return false, fmt.Errorf("prepare the followers of run %s: %w", parent.ID, err)
	}
	var queued []model.Run
	err = s.step(ctx, func(ctx context.Context) (err error) {
		queued, err = s.runs.InsertFollowers(ctx, parent.ID, insertions)
		return err
	})
	if refused, over := errors.AsType[model.PartInputsError](err); over {
		return false, s.conclude(ctx, parent.ID, model.Errored(string(refused)), "[builder] "+string(refused)+"\n")
	}
	if err != nil || len(queued) == 0 {
		return false, err
	}
	wideevent.FromContext(ctx).Int("run.followers_queued", len(queued)).Duration("run.followers_wait", time.Since(neededEnd(parts, due)))
	return true, s.append(parent.ID, func(log *runlog.Writer) error {
		_, err := log.Write([]byte(followedLine(queued)))
		return err
	})
}

// neededEnd is when the last of the parts the followers need ended.
func neededEnd(parts []model.Run, followers []model.Part) time.Time {
	var last time.Time
	for _, part := range parts {
		needed := slices.ContainsFunc(followers, func(follower model.Part) bool { return slices.Contains(follower.Needs, part.Part) })
		if ended := endedAt(part); needed && ended.After(last) {
			last = ended
		}
	}
	return last
}

// insertions are the runs of the followers and what they need, each part at the commit and tree
// the split run gives it: its own, or the one cut by the part's inputs (B141). A follower's cut is
// pinned under its run's id; a follower with a target takes its count from its own record (B135).
func (s *PartsService) insertions(ctx context.Context, parent model.Run, followers []model.Part) ([]model.Insertion, error) {
	commit, err := workspaceCommit(parent)
	if err != nil {
		return nil, err
	}
	due := func(name string) bool {
		return slices.ContainsFunc(followers, func(follower model.Part) bool { return follower.Name == name })
	}
	cuttable := slices.DeleteFunc(slices.Clone(parent.Recipe.Parts), func(part model.Part) bool {
		needed := slices.ContainsFunc(followers, func(follower model.Part) bool { return slices.Contains(follower.Needs, part.Name) })
		return part.Inputs == nil || !needed && !due(part.Name)
	})
	cut, trees, err := cutInputs(ctx, s.remote, parent.ProjectID, parent.Tree, cuttable)
	if err != nil {
		return nil, err
	}
	var counts map[string]int
	if err := s.step(ctx, func(ctx context.Context) (err error) {
		counts, err = s.runs.ShardCounts(ctx, parent, trees)
		return err
	}); err != nil {
		return nil, err
	}
	split := parent.WithShards(counts)
	first := split.PartRuns(commit) // the needed parts are among these: they follow none
	insertions := make([]model.Insertion, 0, len(followers))
	for _, part := range split.Recipe.Parts {
		if !due(part.Name) {
			continue
		}
		insertion := model.Insertion{Runs: split.FollowerRuns(part, commit), Needs: neededRuns(parent.ID, part, first, cut)}
		if err := holdRuns(ctx, s.remote, insertion.Runs, cut); err != nil {
			return nil, err
		}
		insertions = append(insertions, insertion)
	}
	return insertions, nil
}

// neededRuns are the runs the split run parent gives the parts the follower needs, of its first
// runs, each at its commit and tree.
func neededRuns(parent uuid.UUID, follower model.Part, first []model.Run, cut map[string]model.CutTree) []model.Run {
	var needed []model.Run
	for _, wanted := range first {
		if !slices.Contains(follower.Needs, wanted.Part) {
			continue
		}
		wanted.ParentRun = &parent
		if held, declared := cut[wanted.Part]; declared {
			wanted.Commit, wanted.Tree = held.Snapshot.Commit, held.Snapshot.Tree
		}
		needed = append(needed, wanted)
	}
	return needed
}
