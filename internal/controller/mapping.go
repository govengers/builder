package controller

import (
	"cmp"
	"slices"
	"time"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/pkg/api"
)

func toRecipes(recipes []api.Recipe) []model.Recipe {
	return mapItems(recipes, func(recipe api.Recipe) model.Recipe {
		timeout := time.Duration(recipe.TimeoutSeconds) * time.Second
		return model.Recipe{Name: recipe.Name, Command: recipe.Command, Units: toUnits(recipe.Units), Parts: toParts(recipe.Parts, recipe.Closing), Timeout: timeout, Kind: model.RecipeKind(recipe.Kind)}
	})
}

func toUnits(units *api.RecipeUnits) *model.Units {
	if units == nil {
		return nil
	}
	return &model.Units{
		Kind: model.UnitKind(units.Kind), Packages: units.Packages, Tags: units.Tags, Flags: mapItems(units.Flags, func(flag api.UnitFlag) string { return string(flag) }),
		Timeout: time.Duration(units.TimeoutSeconds) * time.Second, Inputs: units.Inputs, Uncached: units.Uncached,
	}
}

func toAPIRecipe(recipe model.Recipe) api.Recipe {
	return api.Recipe{
		Name: recipe.Name, Command: recipe.Command, Units: toAPIUnits(recipe.Units), Parts: toAPIParts(recipe.Parts), Closing: toAPIClosing(recipe),
		TimeoutSeconds: int(recipe.Timeout / time.Second), Kind: api.RecipeKind(recipe.Kind),
	}
}

func toAPIUnits(units *model.Units) *api.RecipeUnits {
	if units == nil {
		return nil
	}
	return &api.RecipeUnits{
		Kind: api.UnitKind(units.Kind), Packages: units.Packages, Tags: units.Tags, Flags: mapItems(units.Flags, func(flag string) api.UnitFlag { return api.UnitFlag(flag) }),
		TimeoutSeconds: int(units.Timeout / time.Second), Inputs: units.Inputs, Uncached: units.Uncached,
	}
}

// toParts is the declaration as the model holds it: the closing part, if any, is its last part,
// also of a recipe without parts, which the model then refuses.
func toParts(parts []api.RecipePart, closing *api.RecipeClosing) []model.Part {
	unset := 0 // the defaults are filled in by model; a value given is at least 1 (the body's validation)
	seconds := func(given *int) time.Duration { return time.Duration(*cmp.Or(given, &unset)) * time.Second }
	var declared []model.Part
	if parts != nil {
		declared = mapItems(parts, func(part api.RecipePart) model.Part {
			return model.Part{
				Name: part.Name, Command: part.Command, Shards: *cmp.Or(part.Shards, &unset), Timeout: seconds(part.TimeoutSeconds),
				Image: part.Image, Outputs: part.Outputs, Inputs: part.Inputs, Target: seconds(part.TargetSeconds), Needs: part.Needs,
			}
		})
	}
	if closing != nil {
		declared = append(declared, model.Part{Name: model.ClosingPartName, Command: closing.Command, Shards: 1, Timeout: seconds(closing.TimeoutSeconds), Closing: true})
	}
	return declared
}

func toAPIParts(parts []model.Part) []api.RecipePart {
	if parts == nil {
		return nil
	}
	ordinary := slices.DeleteFunc(slices.Clone(parts), func(part model.Part) bool { return part.Closing })
	return mapItems(ordinary, func(part model.Part) api.RecipePart {
		mapped := api.RecipePart{Name: part.Name, Command: part.Command, Shards: &part.Shards, TimeoutSeconds: new(int(part.Timeout / time.Second)), Image: part.Image, Outputs: part.Outputs, Inputs: part.Inputs, Needs: part.Needs}
		if part.Target != 0 {
			mapped.TargetSeconds = new(int(part.Target / time.Second))
		}
		return mapped
	})
}

func toAPIClosing(recipe model.Recipe) *api.RecipeClosing {
	part, found := model.Run{Recipe: recipe}.ClosingPart()
	if !found {
		return nil
	}
	return &api.RecipeClosing{Command: part.Command, TimeoutSeconds: new(int(part.Timeout / time.Second))}
}

func toProjectItem(project model.Project) api.ProjectItem {
	return api.ProjectItem{
		ID: project.ID, Name: project.Name, Image: project.Image, OriginURL: project.OriginURL,
		Recipes:       mapItems(project.Recipes, toAPIRecipe),
		DefaultBranch: project.DefaultBranch, ProtectedBranches: project.ProtectedBranches, WarmRecipes: project.WarmRecipes,
		OriginCredential: api.OriginCredentialState{
			Set: project.Secrets.Credential != nil, SetAt: project.Secrets.CredentialSetAt,
			ClearedAt: project.Secrets.CredentialClearedAt, Reason: project.Secrets.CredentialClearedReason,
		},
		OriginWebhookSecretRotatedAt: project.Secrets.WebhookSecretRotatedAt,
		MaximumRunning:               project.MaximumRunning,
		CreatedBy:                    project.CreatedBy, UpdatedBy: project.UpdatedBy, CreatedAt: project.CreatedAt, UpdatedAt: project.UpdatedAt,
	}
}

func toRunItem(run model.Run) api.RunItem {
	item := api.RunItem{
		ID: run.ID, Project: run.Project, Recipe: run.Recipe.Name, Command: run.Recipe.Command, Units: toAPIUnits(run.Recipe.Units), Parts: toAPIParts(run.Recipe.Parts),
		TimeoutSeconds: int(run.Recipe.Timeout / time.Second), Kind: api.RecipeKind(run.Recipe.Kind), Image: run.Image,
		State: api.RunState(run.State), ExitCode: run.ExitCode, TimedOut: run.TimedOut, ServerVersion: optionalText(run.ServerVersion),
		Stages: toRunStages(run.Stages), StageDurations: toStageDurations(run.StageDurations()),
		Summary: run.Summary, RequestedBy: run.RequestedBy, RequestedByName: run.RequestedByName, CancelledBy: run.CancelledBy, CreatedAt: run.CreatedAt,
		QueuedAt: run.QueuedAt, StartedAt: run.StartedAt, FinishedAt: run.FinishedAt, CancelledAt: run.CancelledAt,
		Fresh: run.Fresh, First: run.First, Last: run.Last, Replayed: run.AnsweredFrom != nil, SourceRun: run.AnsweredFrom, SavedSeconds: run.SavedSeconds,
		FilesPrunedAt: run.FilesPrunedAt, MaintenanceUntil: run.MaintenanceUntil, AgentID: run.AgentID, Moved: toMovedItem(run.Moved()),
		Load: toRunLoad(run.Load),
	}
	if failure := run.FirstFailure; failure != nil {
		item.FirstFailure = &api.FirstFailure{Unit: failure.Unit, Attempt: failure.Attempt, Tests: failure.Tests, WillRetry: failure.WillRetry}
	}
	if run.Verdict != "" {
		item.Verdict = new(api.Verdict(run.Verdict))
	}
	if waiting := run.WaitingFor(); waiting != "" {
		item.WaitingFor = new(api.WaitingFor(waiting))
	}
	if run.IsPart() {
		item.ParentRun, item.Part = run.ParentRun, &run.Part
	}
	if run.Shard.Total != 0 {
		item.ShardIndex, item.ShardTotal = &run.Shard.Index, &run.Shard.Total
	}
	if run.Commit != "" {
		item.Commit = &run.Commit
	}
	if run.AgentName != "" {
		item.AgentName = &run.AgentName
	}
	if run.ImageDigest != "" {
		item.ImageDigest = &run.ImageDigest
	}
	if run.Tree != "" {
		item.Tree = &run.Tree
	}
	return item
}

// toRunLoad is the load on a run's command in the API's units (B133), null when unknown. The CPU
// wait is the CPU pressure as measured, the command's own limit included: throttled_usec is
// summed over the CPUs, so it cannot be taken from a wall time.
func toRunLoad(load *model.Load) *api.RunLoad {
	if load == nil {
		return nil
	}
	seconds := func(micros *int64) *float64 {
		if micros == nil {
			return nil
		}
		return new((time.Duration(*micros) * time.Microsecond).Seconds())
	}
	item := &api.RunLoad{
		CPUSeconds: seconds(load.UsageMicros), CPULimit: load.CPULimit, CPUWaitSeconds: seconds(load.CPUSomeMicros),
		MemoryWaitSeconds: seconds(load.MemorySomeMicros), IOWaitSeconds: seconds(load.IOSomeMicros),
		MemoryPeakBytes: load.MemoryPeakBytes, MemoryLimitBytes: load.MemoryLimitBytes, Neighbours: load.Neighbours,
	}
	if load.Periods != nil && load.ThrottledPeriods != nil {
		percent := 0.0
		if *load.Periods > 0 {
			percent = min(100*float64(*load.ThrottledPeriods)/float64(*load.Periods), 100)
		}
		item.ThrottledPercent = &percent
	}
	return item
}

func toMovedItem(moved *model.Moved) *api.MovedItem {
	if moved == nil {
		return nil
	}
	return &api.MovedItem{AgentID: moved.Agent, AgentName: moved.Name, Reason: moved.Reason}
}

func toAgentItem(agent model.Agent) api.AgentItem {
	return api.AgentItem{
		Pulling: append([]string{}, agent.Pulling...), NoRoom: agent.NoRoom, Unprepared: agent.Unprepared, ID: agent.KeyID, Name: agent.Name, Session: agent.Session, Version: agent.Version, Runtime: agent.Runtime, CPUs: agent.Limits.CPUs,
		Projects: listed(agent.Projects), UnknownProjects: listed(agent.UnknownProjects), KeyProjects: listed(agent.KeyProjects),
		MemoryBytes: agent.Limits.MemoryBytes, Processes: agent.Limits.Processes, Capacity: agent.Capacity, Generation: agent.Generation,
		ConnectedAt: agent.ConnectedAt, DisconnectedAt: agent.DisconnectedAt, ForgottenAt: agent.ForgottenAt,
	}
}

func toKeyItem(key model.APIKey) api.KeyItem {
	return api.KeyItem{
		ID: key.ID, Name: key.Name, Role: api.Role(key.Role), CreatedBy: key.CreatedBy, CreatedAt: key.CreatedAt, RevokedAt: key.RevokedAt,
		CacheWriter: key.CacheWriter, SingleSignOn: key.SingleSignOn(), Projects: listed(key.Projects),
	}
}

func toRunStages(stages model.Stages) api.RunStages {
	return api.RunStages{
		PushBeganAt: stages.PushBegan, PushReceivedAt: stages.PushReceived, PackBytes: stages.PackBytes, PackObjects: stages.PackObjects,
		SlotGrantedAt: stages.SlotGranted, CheckoutBeganAt: stages.CheckoutBegan, CheckoutEndedAt: stages.CheckoutEnded,
		CheckoutFiles: stages.CheckoutFiles, CheckoutBytes: stages.CheckoutBytes, SandboxPreparedAt: stages.SandboxPrepared,
		ImageReadyAt: stages.ImageReady, NetworkCreatedAt: stages.NetworkCreated, ContainerCreatedAt: stages.ContainerCreated,
		SandboxCreatedAt: stages.SandboxCreated,
		CommandStartedAt: stages.CommandStarted, CommandEndedAt: stages.CommandEnded, SandboxRemovedAt: stages.SandboxRemoved,
		LogBytes: stages.LogBytes, DeliveredAt: stages.Delivered, ReportedAt: stages.Reported,
	}
}

func toStageDurations(durations []model.StageDuration) []api.StageDuration {
	return mapItems(durations, func(duration model.StageDuration) api.StageDuration {
		return api.StageDuration{Stage: api.Stage(duration.Stage), Milliseconds: duration.Duration.Milliseconds()}
	})
}

// figuresOfAll is the id of the figures of every project.
const figuresOfAll = "all"

func toRunFiguresItem(project string, figures model.RunFigures) api.RunFiguresItem {
	milliseconds := func(duration *time.Duration) *int64 {
		if duration == nil {
			return nil
		}
		return new(duration.Milliseconds())
	}
	id := project
	if id == "" {
		id = figuresOfAll
	}
	return api.RunFiguresItem{
		ID: id, Waiting: figures.Waiting, Queued: figures.Queued, Running: figures.Running,
		Green: figures.Green, Red: figures.Red, Errored: figures.Errored,
		TimeToVerdictMedianMs: milliseconds(figures.TimeToVerdictMedian), TimeToVerdictPercentile90Ms: milliseconds(figures.TimeToVerdictPercentile90),
		QueueWaitMedianMs: milliseconds(figures.QueueWaitMedian), SavedSeconds: int64(figures.Saved / time.Second),
		SlotsInUse: figures.SlotsInUse, SlotsTotal: figures.SlotsTotal, Day: figures.Day, TimeZone: figures.TimeZone,
		Rebuilding: figures.Rebuilding, Truncated: figures.Truncated,
	}
}

func optionalText(text string) *string {
	if text == "" {
		return nil
	}
	return &text
}

func toInsightsItem(scope string, insights model.Insights) api.InsightsItem {
	return api.InsightsItem{
		ID: scope, TimeZone: insights.TimeZone, Days: mapItems(insights.Days, toInsightsTotal), Weeks: mapItems(insights.Weeks, toInsightsTotal),
	}
}

func toInsightsTotal(rollup model.RunRollup) api.InsightsTotal {
	stages := make([]api.StageTotal, 0, len(rollup.Stages))
	for _, stage := range model.AllStages() { // in the order a run passes them
		if total, ended := rollup.Stages[stage]; ended {
			stages = append(stages, api.StageTotal{Stage: api.Stage(stage), Milliseconds: total.Milliseconds, Runs: total.Runs})
		}
	}
	return api.InsightsTotal{
		Day: rollup.Day.Format(time.DateOnly), Runs: rollup.Runs, Green: rollup.Green, Red: rollup.Red, Errored: rollup.Errored,
		Replayed: rollup.Replayed, SavedSeconds: rollup.SavedSeconds, TimeToVerdictMedianMs: rollup.TimeToVerdictMedianMs,
		TimeToVerdictPercentile90Ms: rollup.TimeToVerdictP90Ms, Stages: stages, FixLoops: rollup.FixLoops,
		FixLoopSeconds: rollup.FixLoopSeconds, FixLoopMedianSeconds: rollup.FixLoopMedianSeconds, AbandonedLoops: rollup.AbandonedLoops,
	}
}

// listed is names as a list the clients can always walk.
func listed(names []string) []string { return append([]string{}, names...) }
