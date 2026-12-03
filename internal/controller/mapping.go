package controller

import (
	"time"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/pkg/api"
)

func toRecipes(recipes []api.Recipe) []model.Recipe {
	return mapItems(recipes, func(recipe api.Recipe) model.Recipe {
		return model.Recipe{Name: recipe.Name, Command: recipe.Command, Timeout: time.Duration(recipe.TimeoutSeconds) * time.Second, Kind: model.RecipeKind(recipe.Kind)}
	})
}

func toProjectItem(project model.Project) api.ProjectItem {
	return api.ProjectItem{
		ID: project.ID, Name: project.Name, Image: project.Image, OriginURL: project.OriginURL,
		Recipes: mapItems(project.Recipes, func(recipe model.Recipe) api.Recipe {
			return api.Recipe{Name: recipe.Name, Command: recipe.Command, TimeoutSeconds: int(recipe.Timeout / time.Second), Kind: api.RecipeKind(recipe.Kind)}
		}),
		CreatedBy: project.CreatedBy, UpdatedBy: project.UpdatedBy, CreatedAt: project.CreatedAt, UpdatedAt: project.UpdatedAt,
	}
}

func toRunItem(run model.Run) api.RunItem {
	item := api.RunItem{
		ID: run.ID, Project: run.Project, Recipe: run.Recipe.Name, Command: run.Recipe.Command,
		TimeoutSeconds: int(run.Recipe.Timeout / time.Second), Kind: api.RecipeKind(run.Recipe.Kind), Image: run.Image,
		State: api.RunState(run.State), ExitCode: run.ExitCode,
		Summary: run.Summary, RequestedBy: run.RequestedBy, RequestedByName: run.RequestedByName, CancelledBy: run.CancelledBy, CreatedAt: run.CreatedAt,
		QueuedAt: run.QueuedAt, StartedAt: run.StartedAt, FinishedAt: run.FinishedAt, CancelledAt: run.CancelledAt,
		Fresh: run.Fresh, Replayed: run.AnsweredFrom != nil, SourceRun: run.AnsweredFrom, SavedSeconds: run.SavedSeconds,
		FilesPrunedAt: run.FilesPrunedAt,
	}
	if run.Verdict != "" {
		item.Verdict = new(api.Verdict(run.Verdict))
	}
	if run.Commit != "" {
		item.Commit = &run.Commit
	}
	if run.ImageDigest != "" {
		item.ImageDigest = &run.ImageDigest
	}
	if run.Tree != "" {
		item.Tree = &run.Tree
	}
	return item
}

func toKeyItem(key model.APIKey) api.KeyItem {
	return api.KeyItem{ID: key.ID, Name: key.Name, Role: api.Role(key.Role), CreatedBy: key.CreatedBy, CreatedAt: key.CreatedAt, RevokedAt: key.RevokedAt}
}
