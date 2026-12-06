package repository

import (
	"context"
	"errors"
	"fmt"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository/internal/sqlc"
)

// recordUnits writes the unit attempts' facts, one batch, and their tests' facts, one statement
// (B5, B129), in the run facts' transaction.
func recordUnits(ctx context.Context, queries *sqlc.Queries, attempts []sqlc.InsertUnitAttemptFactParams, tests sqlc.InsertTestFactsParams) error {
	if len(attempts) == 0 {
		return nil
	}
	var failures []error
	results := queries.InsertUnitAttemptFact(ctx, attempts)
	results.Exec(func(_ int, err error) {
		if err != nil {
			failures = append(failures, err)
		}
	})
	if err := errors.Join(append(failures, results.Close())...); err != nil {
		return fmt.Errorf("record %d unit attempt facts: %w", len(attempts), err)
	}
	if len(tests.Tests) == 0 {
		return nil
	}
	if err := queries.InsertTestFacts(ctx, tests); err != nil {
		return fmt.Errorf("record %d test facts: %w", len(tests.Tests), err)
	}
	return nil
}

// toUnitAttemptFact is the fact of a decided unit attempt of the run whose fact is run.
func toUnitAttemptFact(run sqlc.InsertRunFactParams, attempt model.UnitAttemptFact) sqlc.InsertUnitAttemptFactParams {
	fact := sqlc.InsertUnitAttemptFactParams{
		RunID: run.RunID, FinishedOn: run.FinishedOn, FinishedAt: run.FinishedAt, ProjectID: run.ProjectID, Project: run.Project,
		Recipe: run.Recipe, Unit: attempt.Unit, Directory: attempt.Directory, Attempt: attempt.Attempt, Source: string(attempt.Source),
		Outcome: string(attempt.Outcome), Retry: attempt.Retry,
		AssignmentID: attempt.Assignment, AgentID: attempt.Agent, AgentSession: attempt.AgentSession, TestsOmitted: attempt.TestsOmitted,
	}
	if attempt.Notice != "" {
		fact.Notice = new(string(attempt.Notice))
	}
	if !attempt.FullKey.IsZero() {
		fact.FullKey = attempt.FullKey[:]
	}
	if attempt.Duration != nil {
		fact.DurationMilliseconds = new(attempt.Duration.Milliseconds())
	}
	if attempt.Queue != nil {
		fact.QueueMilliseconds = new(attempt.Queue.Milliseconds())
	}
	stages := map[model.Stage]**int64{
		model.StageDeliver: &fact.DeliverMilliseconds, model.StageFetch: &fact.FetchMilliseconds, model.StageClaim: &fact.ClaimMilliseconds,
		model.StageFixtures: &fact.FixturesMilliseconds, model.StageApply: &fact.ApplyMilliseconds, model.StageHandoff: &fact.HandoffMilliseconds,
		model.StageCommand: &fact.CommandMilliseconds, model.StageCollect: &fact.CollectMilliseconds, model.StageReport: &fact.ReportMilliseconds,
	}
	for stage, duration := range attempt.Stages {
		if into, kept := stages[stage]; kept {
			*into = new(duration.Milliseconds())
		}
	}
	return fact
}

// addTestFacts adds the executed tests of a unit attempt of the run whose fact is run to tests.
func addTestFacts(tests *sqlc.InsertTestFactsParams, run sqlc.InsertRunFactParams, attempt model.UnitAttemptFact) {
	if attempt.Source != model.UnitExecuted {
		return // "per executed test": a replayed or attached attempt ran none (B129)
	}
	for _, test := range attempt.Tests {
		tests.RunIds = append(tests.RunIds, run.RunID)
		tests.FinishedOns = append(tests.FinishedOns, run.FinishedOn)
		tests.ProjectIds = append(tests.ProjectIds, run.ProjectID)
		tests.Units = append(tests.Units, attempt.Unit)
		tests.Attempts = append(tests.Attempts, attempt.Attempt)
		tests.Tests = append(tests.Tests, test.Name)
		tests.Outcomes = append(tests.Outcomes, test.Outcome)
		tests.DurationMilliseconds = append(tests.DurationMilliseconds, test.Duration.Milliseconds())
	}
}
