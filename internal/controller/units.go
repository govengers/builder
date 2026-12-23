package controller

import (
	"context"
	"fmt"

	"github.com/govengers/livewire"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/pkg/api"
)

// unitDeclarations are the live reads of a run's units (design B122 to B128). A change of a unit
// re-reads them for its own run only: the trigger of run_units carries the run as partition.
func (c *controllers) unitDeclarations() []livewire.Declaration {
	return []livewire.Declaration{
		livewire.NewList("runUnits", "/runs/{id}/units", &livewire.ListOptions[api.RunUnitItem, api.RunParameters]{
			Description: "The unit attempts of a units run, those that failed first, then those that run or wait, at most 200; empty for any other run. runUnitCounts counts them all.",
			Tables:      []string{"run_units"}, Partition: runPartition, Read: isKey, Load: c.listRunUnits,
		}),
		livewire.NewObject("runUnitCounts", "/runs/{id}/unit-counts", &livewire.ObjectOptions[api.RunUnitCountsItem, api.RunParameters]{
			Description: "The counts of all unit attempts of a units run by state and outcome, and of the notices beside them.",
			Tables:      []string{"run_units"}, Partition: runPartition, Read: isKey, Load: c.runUnitCounts,
		}),
	}
}

// runPartition is the partition of a subscription to one run's rows.
func runPartition(_ context.Context, parameters any) string {
	if run, ok := parameters.(*api.RunParameters); ok {
		return run.ID.String()
	}
	return ""
}

func (c *controllers) listRunUnits(ctx context.Context, parameters *api.RunParameters) ([]api.RunUnitItem, error) {
	views, err := c.unitViews.Units(ctx, parameters.ID)
	if err != nil {
		return nil, responseError(err)
	}
	return mapItems(views, toRunUnitItem), nil
}

func (c *controllers) runUnitCounts(ctx context.Context, parameters *api.RunParameters) (*api.RunUnitCountsItem, error) {
	counts, err := c.unitViews.Counts(ctx, parameters.ID)
	if err != nil {
		return nil, responseError(err)
	}
	return new(api.RunUnitCountsItem(counts)), nil
}

func toRunUnitItem(view model.RunUnitView) api.RunUnitItem {
	item := api.RunUnitItem{
		ID: fmt.Sprintf("%s#%d", view.Unit, view.Attempt), Unit: view.Unit, Directory: view.Directory, Attempt: view.Attempt,
		State: string(view.State), DecidedAt: view.DecidedAt, AssignmentID: view.Assignment,
		AgentID: view.AgentID, Agent: view.AgentName, AssignedAt: view.AssignedAt, Contradicts: view.Contradicts,
	}
	decision := view.Decision
	if decision == nil {
		return item
	}
	item.Outcome, item.Source, item.Notice, item.Summary = string(decision.Outcome), string(decision.Source), string(decision.Notice), decision.Summary
	if decision.Replayed != nil {
		item.ReusedFrom = &decision.Replayed.Run
	}
	if decision.Duration != nil {
		item.DurationMs = new(decision.Duration.Milliseconds())
	}
	if decision.Log != "" {
		item.Log = new(decision.Log)
	}
	if tests := view.Tests; tests != nil {
		item.Tests = &api.RunUnitTestCounts{Passed: tests.Passed, Failed: tests.Failed, Skipped: tests.Skipped, Omitted: tests.Omitted}
		item.FailedTests = tests.FailedNames
	}
	return item
}
