// Package controller is builder's transport layer (ARC-001): the livewire registry, whose
// declarations translate REST, the socket and the generated clients into service calls (design
// B40), and the job controller, which does the same for govengers/jobs.
package controller

import (
	"context"
	"errors"
	"net/http"

	"github.com/govengers/auth"
	"github.com/govengers/auth/authorization"
	"github.com/govengers/livewire"
	"github.com/govengers/livewire/query"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/pkg/api"
)

// BasePath is the prefix of every route of the API.
const BasePath = "/api/v1"

// The bounds of a filterable read.
const (
	maximumPageSize = 100
	countCap        = 10000
)

// The static role gates (AUTH-005): an admin manages projects and keys, a member (or an admin)
// requests and cancels runs, and every active key reads.
var (
	isAdmin  = authorization.IsAdmin()
	isMember = authorization.Any(authorization.IsAdmin(), authorization.HasRole(string(model.RoleMember)))
	isKey    = authorization.IsUser()
)

// RegistryOptions configures the registry. The services are required; Observer receives every
// outcome of the engine and the REST adapter, StartUnit begins the units of work the engine
// runs on its own.
type RegistryOptions struct {
	ProjectService *service.ProjectService
	RunService     *service.RunService
	KeyService     *service.KeyService
	FiguresService *service.FiguresService
	// HousekeepingService takes the requests of a housekeeping pass (B75).
	HousekeepingService *service.HousekeepingService
	Observer            livewire.Observer
	StartUnit           livewire.UnitStarter
}

// NewRegistry declares the API of M1 (docs/design.md): projects, runs and API keys.
func NewRegistry(options *RegistryOptions) (*livewire.Registry, error) {
	if options == nil || options.ProjectService == nil || options.RunService == nil || options.KeyService == nil || options.HousekeepingService == nil ||
		options.FiguresService == nil {
		return nil, errors.New("controller: RegistryOptions needs the ProjectService, the RunService, the KeyService, the HousekeepingService and the FiguresService")
	}
	return newRegistry(&controllers{
		projects: options.ProjectService, runs: options.RunService, keys: options.KeyService, housekeeping: options.HousekeepingService,
		figures: options.FiguresService,
	}, options.Observer, options.StartUnit)
}

// Contract is the API's registry without services, for the generator (cmd/generate): it
// describes every declaration, and none of its handlers or loaders may run.
func Contract() (*livewire.Registry, error) {
	return newRegistry(&controllers{
		projects: &service.ProjectService{}, runs: &service.RunService{}, keys: &service.KeyService{}, housekeeping: &service.HousekeepingService{},
		figures: &service.FiguresService{},
	}, nil, nil)
}

// controllers translate the declarations into service calls.
type controllers struct {
	projects     *service.ProjectService
	runs         *service.RunService
	keys         *service.KeyService
	housekeeping *service.HousekeepingService
	figures      *service.FiguresService
}

func newRegistry(declarations *controllers, observer livewire.Observer, startUnit livewire.UnitStarter) (*livewire.Registry, error) {
	registry, err := livewire.NewRegistry(&livewire.RegistryOptions{BasePath: BasePath, Observer: observer, StartUnit: startUnit})
	if err != nil {
		return nil, err
	}
	return registry, registry.Add(
		declarations.projectResource(),
		livewire.NewMutation("createProject", http.MethodPost, "/projects", &livewire.MutationOptions[livewire.NoParameters, api.CreateProjectRequest, api.ProjectItem]{
			Description: "Creates a project with its recipes; the name is a slug that never changes, its name in the git URL /git/<name>.git and in the API. An https origin needs its defaultBranch (design B110).",
			Check:       isAdmin, Status: http.StatusCreated, Handle: declarations.createProject,
		}),
		livewire.NewMutation("updateProject", http.MethodPatch, "/projects/{name}", &livewire.MutationOptions[api.ProjectParameters, api.UpdateProjectRequest, api.ProjectItem]{
			Description: "Changes the settings of a project that the body carries; recipes, protectedBranches and warmRecipes replace their lists, clearOriginUrl removes the origin with its settings. A change of an https origin needs its defaultBranch (design B110). originCredential is sealed and never answered; a change of the origin's scheme, host or port clears it.",
			Check:       isAdmin, Handle: declarations.updateProject,
		}),
		livewire.NewMutation("rotateOriginWebhookSecret", http.MethodPost, "/projects/{name}/origin-webhook-secret", &livewire.MutationOptions[api.ProjectParameters, livewire.NoBody, api.OriginWebhookSecretItem]{
			Description: "Makes a new webhook secret for a project's https origin, shown once; the former one stays valid for 24 hours (design B110). Needs SEAL_KEYS.",
			Check:       isAdmin, SecretResponse: true, Handle: declarations.rotateOriginWebhookSecret,
		}),
		livewire.NewMutation("fetchOrigin", http.MethodPost, "/projects/{name}/fetch-origin", &livewire.MutationOptions[api.ProjectParameters, livewire.NoBody, api.ProjectItem]{
			Description: "Asks for a fetch of the project's origin now (design B112): it starts at once, or after the fetch or the interval that runs; a project without an https origin and its default branch is refused.",
			Check:       isAdmin, Status: http.StatusAccepted, Handle: declarations.fetchOrigin,
		}),
		declarations.runResource(),
		livewire.NewMutation("requestRun", http.MethodPost, "/runs", &livewire.MutationOptions[livewire.NoParameters, api.RequestRunRequest, api.RequestedRunItem]{
			Description: "Requests a run of a project's recipe. Without ref it waits for its snapshot, pushed to refName with the push token, which the answer shows once; with ref, a commit on the project's origin, it waits for its intake, which counts its tree and queues it or ends it errored; it needs no push and gets no token.",
			Check:       isMember, Status: http.StatusCreated, SecretResponse: true, Handle: declarations.requestRun,
		}),
		livewire.NewMutation("cancelRun", http.MethodPost, "/runs/{id}/cancel", &livewire.MutationOptions[api.RunParameters, livewire.NoBody, api.RunItem]{
			Description: "Cancels a waiting, queued or running run; its requester or an admin may.",
			Check:       isMember, Handle: declarations.cancelRun,
		}),
		livewire.NewObject("runFigures", "/run-figures", &livewire.ObjectOptions[api.RunFiguresItem, api.RunFiguresParameters]{
			Description: "The figures of the Live page (design B43), of one project or of every project: open runs, today's finished runs by verdict, their time to verdict, the last hour's queue wait, the slots. Live: pushed after every change of the runs.",
			Tables:      []string{service.FiguresTable}, Read: isKey, Load: declarations.runFigures,
		}),
		livewire.NewMutation("runHousekeeping", http.MethodPost, "/housekeeping", &livewire.MutationOptions[livewire.NoParameters, livewire.NoBody, api.HousekeepingItem]{
			Description: "Requests a housekeeping pass (design B75): the files and accepted refs of runs past the retention go, git packs and prunes. A worker starts it within a minute; a pass already waiting takes the request.",
			Check:       isAdmin, Status: http.StatusAccepted, Handle: declarations.runHousekeeping,
		}),
		livewire.NewList("keys", "/keys", &livewire.ListOptions[api.KeyItem, livewire.NoParameters]{
			Description: "The newest API keys, revoked ones included, at most 1000.",
			Tables:      []string{"api_keys"}, Read: isAdmin, Load: declarations.listKeys,
		}),
		livewire.NewMutation("createKey", http.MethodPost, "/keys", &livewire.MutationOptions[livewire.NoParameters, api.CreateKeyRequest, api.IssuedKeyItem]{
			Description: "Issues an API key; the answer shows the key once.",
			Check:       isAdmin, Status: http.StatusCreated, SecretResponse: true, Handle: declarations.createKey,
		}),
		livewire.NewMutation("revokeKey", http.MethodDelete, "/keys/{id}", &livewire.MutationOptions[api.KeyParameters, livewire.NoBody, api.KeyItem]{
			Description: "Revokes an API key; the last active admin key cannot be revoked.",
			Check:       isAdmin, Handle: declarations.revokeKey,
		}),
	)
}

func (c *controllers) projectResource() *livewire.Resource {
	return livewire.NewResource("projects", "/projects", &livewire.ResourceOptions[api.ProjectItem]{
		Description:  "The projects builder runs recipes for, with their recipes.",
		Tables:       []string{"projects", "recipes"},
		Read:         isKey,
		Fields:       c.projects.Fields(),
		DefaultSort:  []query.SortTerm{{Field: "name"}},
		MaximumLimit: maximumPageSize,
		CountCap:     countCap,
		Item:         &livewire.ItemKey{Parameter: "name", Field: "name"},
		List: func(ctx context.Context, listQuery *query.ListQuery) (*livewire.Page[api.ProjectItem], error) {
			page, err := c.projects.List(ctx, listQuery)
			if err != nil {
				return nil, responseError(err)
			}
			return &livewire.Page[api.ProjectItem]{Items: mapItems(page.Items, toProjectItem), Total: page.Total, Next: page.Next}, nil
		},
		Get: func(ctx context.Context, listQuery *query.ListQuery) (*api.ProjectItem, error) {
			project, err := c.projects.Get(ctx, listQuery)
			if err != nil {
				return nil, responseError(err)
			}
			return new(toProjectItem(*project)), nil
		},
	})
}

func (c *controllers) runResource() *livewire.Resource {
	return livewire.NewResource("runs", "/runs", &livewire.ResourceOptions[api.RunItem]{
		Description:  "The runs, newest first; filter by project and state.",
		Tables:       []string{"runs"},
		Read:         isKey,
		Fields:       c.runs.Fields(),
		DefaultSort:  []query.SortTerm{{Field: "createdAt", Descending: true}, {Field: "id", Descending: true}},
		MaximumLimit: maximumPageSize,
		CountCap:     countCap,
		Cursor:       true,
		Item:         &livewire.ItemKey{Parameter: "id", Field: "id"},
		List: func(ctx context.Context, listQuery *query.ListQuery) (*livewire.Page[api.RunItem], error) {
			page, err := c.runs.List(ctx, listQuery)
			if err != nil {
				return nil, responseError(err)
			}
			return &livewire.Page[api.RunItem]{Items: mapItems(page.Items, toRunItem), Total: page.Total, Next: page.Next}, nil
		},
		Get: func(ctx context.Context, listQuery *query.ListQuery) (*api.RunItem, error) {
			run, err := c.runs.Get(ctx, listQuery)
			if err != nil {
				return nil, responseError(err)
			}
			return new(toRunItem(*run)), nil
		},
	})
}

func (c *controllers) createProject(ctx context.Context, _ *livewire.NoParameters, body *api.CreateProjectRequest) (*api.ProjectItem, error) {
	project, err := c.projects.Create(ctx, model.NewProject{
		Name: body.Name, Image: body.Image, OriginURL: body.OriginURL, Recipes: toRecipes(body.Recipes),
		OriginSettings: model.OriginSettings{DefaultBranch: body.DefaultBranch, ProtectedBranches: body.ProtectedBranches, WarmRecipes: body.WarmRecipes},
	})
	if err != nil {
		return nil, responseError(err)
	}
	return new(toProjectItem(*project)), nil
}

func (c *controllers) rotateOriginWebhookSecret(ctx context.Context, parameters *api.ProjectParameters, _ *livewire.NoBody) (*api.OriginWebhookSecretItem, error) {
	rotated, err := c.projects.RotateWebhookSecret(ctx, parameters.Name)
	if err != nil {
		return nil, err
	}
	return &api.OriginWebhookSecretItem{Project: rotated.Project.Name, Secret: rotated.Secret, FormerUntil: rotated.FormerUntil}, nil
}

func (c *controllers) fetchOrigin(ctx context.Context, parameters *api.ProjectParameters, _ *livewire.NoBody) (*api.ProjectItem, error) {
	project, err := c.projects.FetchOrigin(ctx, parameters.Name)
	if err != nil {
		return nil, err
	}
	return new(toProjectItem(*project)), nil
}

func (c *controllers) updateProject(ctx context.Context, parameters *api.ProjectParameters, body *api.UpdateProjectRequest) (*api.ProjectItem, error) {
	change := model.ProjectChange{
		Image: body.Image, OriginURL: body.OriginURL, ClearOriginURL: body.ClearOriginURL,
		DefaultBranch: body.DefaultBranch, ProtectedBranches: body.ProtectedBranches, WarmRecipes: body.WarmRecipes,
		ClearCredential: body.ClearOriginCredential,
	}
	if body.OriginCredential != nil {
		change.Credential = &model.OriginCredential{User: body.OriginCredential.User, Token: body.OriginCredential.Token}
	}
	if body.Recipes != nil {
		change.Recipes = toRecipes(body.Recipes)
	}
	project, err := c.projects.Update(ctx, parameters.Name, change)
	if err != nil {
		return nil, responseError(err)
	}
	return new(toProjectItem(*project)), nil
}

func (c *controllers) requestRun(ctx context.Context, _ *livewire.NoParameters, body *api.RequestRunRequest) (*api.RequestedRunItem, error) {
	requested, err := c.runs.Request(ctx, model.NewRun{Project: body.Project, Recipe: body.Recipe, Ref: body.Ref, Fresh: body.Fresh != nil && *body.Fresh})
	if err != nil {
		return nil, responseError(err)
	}
	item := &api.RequestedRunItem{ID: requested.ID, Run: toRunItem(requested.Run), RefName: requested.RefName()}
	if requested.PushToken != "" {
		item.PushToken = &requested.PushToken
	}
	return item, nil
}

func (c *controllers) cancelRun(ctx context.Context, parameters *api.RunParameters, _ *livewire.NoBody) (*api.RunItem, error) {
	run, err := c.runs.Cancel(ctx, parameters.ID)
	if err != nil {
		return nil, responseError(err)
	}
	return new(toRunItem(*run)), nil
}

func (c *controllers) runFigures(_ context.Context, parameters *api.RunFiguresParameters) (*api.RunFiguresItem, error) {
	project := ""
	if parameters.Project != nil {
		project = *parameters.Project
	}
	return new(toRunFiguresItem(project, c.figures.Snapshot(project))), nil
}

func (c *controllers) runHousekeeping(ctx context.Context, _ *livewire.NoParameters, _ *livewire.NoBody) (*api.HousekeepingItem, error) {
	job, err := c.housekeeping.RequestPass(ctx)
	if err != nil {
		return nil, responseError(err)
	}
	return &api.HousekeepingItem{JobID: job}, nil
}

func (c *controllers) listKeys(ctx context.Context, _ *livewire.NoParameters) ([]api.KeyItem, error) {
	keys, err := c.keys.List(ctx)
	if err != nil {
		return nil, responseError(err)
	}
	return mapItems(keys, toKeyItem), nil
}

func (c *controllers) createKey(ctx context.Context, _ *livewire.NoParameters, body *api.CreateKeyRequest) (*api.IssuedKeyItem, error) {
	issued, err := c.keys.Create(ctx, model.NewAPIKey{Name: body.Name, Role: model.Role(body.Role)})
	if err != nil {
		return nil, responseError(err)
	}
	return &api.IssuedKeyItem{ID: issued.ID, Name: issued.Name, Role: api.Role(issued.Role), Key: issued.Secret, CreatedAt: issued.CreatedAt}, nil
}

func (c *controllers) revokeKey(ctx context.Context, parameters *api.KeyParameters, _ *livewire.NoBody) (*api.KeyItem, error) {
	key, err := c.keys.Revoke(ctx, parameters.ID)
	if err != nil {
		return nil, responseError(err)
	}
	return new(toKeyItem(*key)), nil
}

// responseError maps the domain's errors to livewire's refusals in one place (API-002); an
// *auth.Error answers its kind, any other error a 500 without its text.
func responseError(err error) error {
	var validation *model.ValidationError
	switch {
	case errors.As(err, &validation):
		return livewire.Invalid(validation.Fields)
	case errors.Is(err, model.ErrInvalid):
		return livewire.Invalid(nil)
	case errors.Is(err, model.ErrNotFound):
		return livewire.NotFound()
	case errors.Is(err, model.ErrConflict):
		return livewire.Conflict()
	case errors.Is(err, model.ErrPermissionDenied):
		return auth.ErrForbidden
	default:
		return err
	}
}

func mapItems[From, To any](items []From, mapping func(From) To) []To {
	mapped := make([]To, 0, len(items))
	for _, item := range items {
		mapped = append(mapped, mapping(item))
	}
	return mapped
}
