// Package controller is builder's transport layer (ARC-001): the livewire registry, whose
// declarations translate REST, the socket and the generated clients into service calls (design
// B40), and the job controller, which does the same for govengers/jobs.
package controller

import (
	"cmp"
	"context"
	"errors"
	"net/http"
	"slices"

	"github.com/google/uuid"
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

// MutationRevokeKey is the name of the mutation that revokes a key, whose commit the
// authentication learns of (server.NewObserver).
const MutationRevokeKey = "revokeKey"

// maximumPageSize bounds a filterable read's page.
const maximumPageSize = 100

// CountCap bounds a filterable read's count (livewire D14): a total above it reads "more than".
// Exported for the tests that plan the reads as the engine runs them.
const CountCap = 10000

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
	// RunUnitViewService answers a run's units (B122 to B128).
	RunUnitViewService *service.RunUnitViewService
	KeyService         *service.KeyService
	FiguresService     *service.FiguresService
	// InsightsService answers the Insights read (B118).
	InsightsService *service.InsightsService
	// HousekeepingService takes the requests of a housekeeping pass (B75).
	HousekeepingService *service.HousekeepingService
	// AgentHub answers the agents (B82).
	AgentHub  *service.AgentHub
	Observer  livewire.Observer
	StartUnit livewire.UnitStarter
	// CommitWaits, when set, says why a waiting run's commit is not there yet (B113).
	CommitWaits CommitWaits
}

// CommitWaits answer the waits of the runs for their commits (service.OriginService).
type CommitWaits interface {
	Waits(run uuid.UUID) (model.CommitWait, bool)
}

// NewRegistry declares the API of M1 (docs/design.md): projects, runs and API keys.
func NewRegistry(options *RegistryOptions) (*livewire.Registry, error) {
	if options == nil || options.ProjectService == nil || options.RunService == nil || options.KeyService == nil || options.HousekeepingService == nil ||
		options.FiguresService == nil || options.InsightsService == nil || options.AgentHub == nil || options.RunUnitViewService == nil {
		return nil, errors.New("controller: RegistryOptions needs the ProjectService, the RunService, the KeyService, the HousekeepingService, the FiguresService, the InsightsService, the AgentHub and the RunUnitViewService")
	}
	return newRegistry(&controllers{
		projects: options.ProjectService, runs: options.RunService, keys: options.KeyService, housekeeping: options.HousekeepingService,
		figures: options.FiguresService, insightsService: options.InsightsService, agents: options.AgentHub, commitWaits: options.CommitWaits, unitViews: options.RunUnitViewService,
	}, options.Observer, options.StartUnit)
}

// Contract is the API's registry without services, for the generator (cmd/generate): it
// describes every declaration, and none of its handlers or loaders may run.
func Contract() (*livewire.Registry, error) {
	return newRegistry(&controllers{
		projects: &service.ProjectService{}, runs: &service.RunService{}, keys: &service.KeyService{}, housekeeping: &service.HousekeepingService{},
		figures: &service.FiguresService{}, insightsService: &service.InsightsService{}, agents: &service.AgentHub{}, unitViews: &service.RunUnitViewService{},
	}, nil, nil)
}

// controllers translate the declarations into service calls.
type controllers struct {
	projects     *service.ProjectService
	runs         *service.RunService
	keys         *service.KeyService
	housekeeping *service.HousekeepingService
	figures      *service.FiguresService
	// insightsService is named apart from the read it answers (insights).
	insightsService *service.InsightsService
	agents          *service.AgentHub
	commitWaits     CommitWaits // nil: the server fetches no origin
	unitViews       *service.RunUnitViewService
}

func newRegistry(declarations *controllers, observer livewire.Observer, startUnit livewire.UnitStarter) (*livewire.Registry, error) {
	registry, err := livewire.NewRegistry(&livewire.RegistryOptions{BasePath: BasePath, Observer: observer, StartUnit: startUnit})
	if err != nil {
		return nil, err
	}
	return registry, registry.Add(slices.Concat(declarations.projectDeclarations(), declarations.unitDeclarations(), []livewire.Declaration{
		declarations.runResource(),
		declarations.agentRunResource(),
		livewire.NewList("runParts", "/runs/{id}/parts", &livewire.ListOptions[api.RunItem, api.RunParameters]{
			Description: "The parts of a split run (design B136), in declared order; empty for any other run.",
			Tables:      []string{"runs"}, Read: isKey, Load: declarations.listRunParts,
		}),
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
		livewire.NewObject("insights", "/insights", &livewire.ObjectOptions[api.InsightsItem, api.InsightsParameters]{
			Description: "The Insights page's rollups (design B118), of one project or of every project: every day and week of the last weeks, the runs by verdict, the time to verdict, the time in each stage, the fix loops. Live: pushed when the fact records' rollups change, after their batches, not on every change of the runs.",
			Tables:      []string{"run_rollups"}, Read: isKey, Load: declarations.insights,
		}),
		livewire.NewMutation("runHousekeeping", http.MethodPost, "/housekeeping", &livewire.MutationOptions[livewire.NoParameters, livewire.NoBody, api.HousekeepingItem]{
			Description: "Requests a housekeeping pass (design B75): the files and accepted refs of runs past the retention go, git packs and prunes. A worker starts it within a minute; a pass already waiting takes the request.",
			Check:       isAdmin, Status: http.StatusAccepted, Handle: declarations.runHousekeeping,
		}),
		livewire.NewList("agents", "/agents", &livewire.ListOptions[api.AgentItem, livewire.NoParameters]{
			Description: "The agents that connected (design B82), the most recently connected first, at most 1000: each key's session, version, limits, slots and the generation of its current connection.",
			Tables:      []string{"agents", "projects", service.AgentRoomsTable}, Read: isAdmin, Load: declarations.listAgents,
		}),
		livewire.NewObject("projectRoom", "/projects/{name}/room", &livewire.ObjectOptions[api.ProjectRoomItem, api.ProjectParameters]{
			Description: "Whether the project's runs wait for room: connected agents take the project and none of them has room on its disk (design B172).",
			Tables:      []string{"agents", service.AgentRoomsTable}, Read: isKey, Load: declarations.projectRoom,
		}),
		livewire.NewMutation("forgetAgent", http.MethodPost, "/agents/{id}/forget", &livewire.MutationOptions[api.AgentParameters, livewire.NoBody, api.AgentItem]{
			Description: "Declares an agent gone (design B85), one that was stopped and will not come back: refused while it has a current connection. A later hello of its session is told to stop every run it holds.",
			Check:       isAdmin, Handle: declarations.forgetAgent,
		}),
	}, declarations.keyDeclarations())...)
}

// keyDeclarations are the API keys' resource and its mutations.
func (c *controllers) keyDeclarations() []livewire.Declaration {
	return []livewire.Declaration{
		livewire.NewList("keys", "/keys", &livewire.ListOptions[api.KeyItem, livewire.NoParameters]{
			Description: "The newest API keys, revoked ones included, at most 1000.",
			Tables:      []string{"api_keys"}, Read: isAdmin, Load: c.listKeys,
		}),
		livewire.NewMutation("createKey", http.MethodPost, "/keys", &livewire.MutationOptions[livewire.NoParameters, api.CreateKeyRequest, api.IssuedKeyItem]{
			Description: "Issues an API key; the answer shows the key once. The caller may choose the key's id (a UUIDv7), so it knows the key it made when the answer is lost.",
			Check:       isAdmin, Status: http.StatusCreated, SecretResponse: true, ClientID: livewire.UUIDv7, Handle: c.createKey,
		}),
		livewire.NewMutation(MutationRevokeKey, http.MethodDelete, "/keys/{id}", &livewire.MutationOptions[api.KeyParameters, livewire.NoBody, api.KeyItem]{
			Description: "Revokes an API key; the last active admin key cannot be revoked. A batch with revokeKey may contain only revokeKey calls (400 otherwise): a key rotation is two requests, create, then revoke.",
			Check:       isAdmin, Handle: c.revokeKey,
		}),
		livewire.NewMutation("setKeyCacheWriter", http.MethodPost, "/keys/{id}/cache-writer", &livewire.MutationOptions[api.KeyParameters, api.SetKeyCacheWriterRequest, api.KeyItem]{
			Description: "Sets whether an active key's green runs write the overlay caches' next generation (design B94): the agents promote such a run's cache writes for every later run of its project. Until W5b's clean writer replaces it, set it only on a key that runs trusted trees, the default branch's checks.",
			Check:       isAdmin, Handle: c.setKeyCacheWriter,
		}),
		livewire.NewMutation("setKeyProjects", http.MethodPost, "/keys/{id}/projects", &livewire.MutationOptions[api.KeyParameters, api.SetKeyProjectsRequest, api.KeyItem]{
			Description: "Binds an active agent key to projects (design B175): `projects`, 1 to 100 names of projects that exist, or `everyProject` to widen it again. Its agent's connection is closed and the next hello takes the new list; runs it may no longer judge end errored.",
			Check:       isAdmin, Handle: c.setKeyProjects,
		}),
	}
}

// projectDeclarations are the projects' resource and its mutations.
func (c *controllers) projectDeclarations() []livewire.Declaration {
	return []livewire.Declaration{
		c.projectResource(),
		livewire.NewMutation("createProject", http.MethodPost, "/projects", &livewire.MutationOptions[livewire.NoParameters, api.CreateProjectRequest, api.ProjectItem]{
			Description: "Creates a project with its recipes; the name is a slug that never changes, its name in the git URL /git/<name>.git and in the API. An https origin needs its defaultBranch (design B110).",
			Check:       isAdmin, Status: http.StatusCreated, Handle: c.createProject,
		}),
		livewire.NewMutation("updateProject", http.MethodPatch, "/projects/{name}", &livewire.MutationOptions[api.ProjectParameters, api.UpdateProjectRequest, api.ProjectItem]{
			Description: "Changes the settings of a project that the body carries; recipes, protectedBranches and warmRecipes replace their lists, clearOriginUrl removes the origin with its settings, its credential and its webhook secrets; clearOriginCredential and clearOriginWebhookSecret remove one of them. A change of an https origin needs its defaultBranch (design B110).",
			Check:       isAdmin, Handle: c.updateProject,
		}),
		livewire.NewMutation("rotateOriginWebhookSecret", http.MethodPost, "/projects/{name}/origin-webhook-secret", &livewire.MutationOptions[api.ProjectParameters, livewire.NoBody, api.OriginWebhookSecretItem]{
			Description: "Makes a new webhook secret for a project's https origin, shown once; the former one stays valid for 24 hours (design B110). Needs SEAL_KEYS.",
			Check:       isAdmin, SecretResponse: true, Handle: c.rotateOriginWebhookSecret,
		}),
		livewire.NewMutation("fetchOrigin", http.MethodPost, "/projects/{name}/fetch-origin", &livewire.MutationOptions[api.ProjectParameters, livewire.NoBody, api.ProjectItem]{
			Description: "Asks for a fetch of the project's origin now (design B112): it starts at once, or after the fetch or the interval that runs; a project without an https origin and its default branch is refused (400), as is any project while the server's git cannot mirror (409, design B111).",
			Check:       isAdmin, Status: http.StatusAccepted, Handle: c.fetchOrigin,
		}),
	}
}

func (c *controllers) projectResource() *livewire.Resource {
	return livewire.NewResource("projects", "/projects", &livewire.ResourceOptions[api.ProjectItem]{
		Description:  "The projects builder runs recipes for, with their recipes.",
		Tables:       []string{"projects", "recipes"},
		Read:         isKey,
		Fields:       c.projects.Fields(),
		DefaultSort:  []query.SortTerm{{Field: "name"}},
		MaximumLimit: maximumPageSize,
		CountCap:     CountCap,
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
		Description:  "The runs, newest first, without the parts of split runs (design B136); filter by project and state.",
		Tables:       []string{"runs"},
		Read:         isKey,
		Fields:       c.runs.Fields(),
		DefaultSort:  []query.SortTerm{{Field: "createdAt", Descending: true}, {Field: "id", Descending: true}},
		MaximumLimit: maximumPageSize,
		CountCap:     CountCap,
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
			return new(c.runItem(*run)), nil
		},
	})
}

// runItem is one run as its read answers it: with why its commit is not there yet, which only the
// server that fetches knows.
func (c *controllers) runItem(run model.Run) api.RunItem {
	item := toRunItem(run)
	if c.commitWaits != nil && run.WaitingFor() == model.WaitingForCommit {
		if wait, _ := c.commitWaits.Waits(run.ID); wait.Failure != "" {
			item.WaitingFailure = &wait.Failure
		}
	}
	return item
}

// agentRunResource is the running runs that agents hold, oldest first (the Fleet page): the runs
// narrowed by a scope of literals, so every plan reads runs_agent_running (B43: re-read on every
// change of runs for every viewer).
func (c *controllers) agentRunResource() *livewire.Resource {
	return livewire.NewResource("agentRuns", "/agent-runs", &livewire.ResourceOptions[api.RunItem]{
		Description:  "The running runs that agents hold (design B82, B83), oldest first; filter by agent.",
		Tables:       []string{"runs"},
		Read:         isAdmin,
		Fields:       c.runs.Fields(),
		DefaultSort:  []query.SortTerm{{Field: "createdAt"}, {Field: "id"}},
		MaximumLimit: maximumPageSize,
		CountCap:     CountCap,
		Cursor:       true,
		Scope:        c.runs.RunningOnAgents,
		List: func(ctx context.Context, listQuery *query.ListQuery) (*livewire.Page[api.RunItem], error) {
			page, err := c.runs.ListOnAgents(ctx, listQuery)
			if err != nil {
				return nil, responseError(err)
			}
			return &livewire.Page[api.RunItem]{Items: mapItems(page.Items, toRunItem), Total: page.Total, Next: page.Next}, nil
		},
	})
}

func (c *controllers) listRunParts(ctx context.Context, parameters *api.RunParameters) ([]api.RunItem, error) {
	parts, err := c.runs.Parts(ctx, parameters.ID)
	if err != nil {
		return nil, responseError(err)
	}
	return mapItems(parts, toRunItem), nil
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
		return nil, responseError(err)
	}
	return &api.OriginWebhookSecretItem{Project: rotated.Project.Name, Secret: rotated.Secret, FormerUntil: rotated.FormerUntil}, nil
}

func (c *controllers) fetchOrigin(ctx context.Context, parameters *api.ProjectParameters, _ *livewire.NoBody) (*api.ProjectItem, error) {
	project, err := c.projects.FetchOrigin(ctx, parameters.Name)
	if err != nil {
		return nil, responseError(err)
	}
	return new(toProjectItem(*project)), nil
}

func (c *controllers) updateProject(ctx context.Context, parameters *api.ProjectParameters, body *api.UpdateProjectRequest) (*api.ProjectItem, error) {
	change := model.ProjectChange{
		Image: body.Image, OriginURL: body.OriginURL, ClearOriginURL: body.ClearOriginURL,
		DefaultBranch: body.DefaultBranch, ProtectedBranches: replacement(body.ProtectedBranches), WarmRecipes: replacement(body.WarmRecipes),
		ClearCredential: body.ClearOriginCredential, ClearWebhookSecret: body.ClearOriginWebhookSecret,
		MaximumRunning: body.MaximumRunning, ClearMaximumRunning: body.ClearMaximumRunning,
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

// replacement is a list a change replaces: nil when the request leaves it (absent, or JSON null),
// the list otherwise, an empty one clearing it.
func replacement(list *[]string) []string {
	if list == nil {
		return nil
	}
	return *list
}

func (c *controllers) requestRun(ctx context.Context, _ *livewire.NoParameters, body *api.RequestRunRequest) (*api.RequestedRunItem, error) {
	var line string
	if body.Line != nil {
		line = *body.Line
	}
	requested, err := c.runs.Request(ctx, model.NewRun{
		Project: body.Project, Recipe: body.Recipe, Ref: body.Ref, Fresh: body.Fresh != nil && *body.Fresh, First: body.First != nil && *body.First, Last: body.Last != nil && *body.Last, RequestID: body.RequestID, Line: line,
	})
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

func (c *controllers) insights(ctx context.Context, parameters *api.InsightsParameters) (*api.InsightsItem, error) {
	project, weeks := "", service.DefaultInsightsWeeks
	if parameters.Project != nil {
		project = *parameters.Project
	}
	if parameters.Weeks != nil {
		weeks = *parameters.Weeks
	}
	insights, err := c.insightsService.Insights(ctx, project, weeks)
	if err != nil {
		return nil, responseError(err)
	}
	return new(toInsightsItem(cmp.Or(project, figuresOfAll), *insights)), nil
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

func (c *controllers) listAgents(ctx context.Context, _ *livewire.NoParameters) ([]api.AgentItem, error) {
	agents, err := c.agents.List(ctx)
	if err != nil {
		return nil, responseError(err)
	}
	return mapItems(agents, toAgentItem), nil
}

func (c *controllers) projectRoom(ctx context.Context, parameters *api.ProjectParameters) (*api.ProjectRoomItem, error) {
	agents, err := c.agents.List(ctx)
	if err != nil {
		return nil, responseError(err)
	}
	return &api.ProjectRoomItem{NoRoom: model.NoRoomFor(agents, parameters.Name)}, nil
}

func (c *controllers) listKeys(ctx context.Context, _ *livewire.NoParameters) ([]api.KeyItem, error) {
	keys, err := c.keys.List(ctx)
	if err != nil {
		return nil, responseError(err)
	}
	return mapItems(keys, toKeyItem), nil
}

func (c *controllers) createKey(ctx context.Context, _ *livewire.NoParameters, body *api.CreateKeyRequest) (*api.IssuedKeyItem, error) {
	issued, err := c.keys.Create(ctx, model.NewAPIKey{ID: body.ID, Name: body.Name, Role: model.Role(body.Role), Projects: body.Projects})
	if err != nil {
		return nil, responseError(err)
	}
	return &api.IssuedKeyItem{ID: issued.ID, Name: issued.Name, Role: api.Role(issued.Role), Key: issued.Secret, CreatedAt: issued.CreatedAt}, nil
}

func (c *controllers) forgetAgent(ctx context.Context, parameters *api.AgentParameters, _ *livewire.NoBody) (*api.AgentItem, error) {
	agent, err := c.agents.Forget(ctx, parameters.ID)
	if err != nil {
		return nil, responseError(err)
	}
	return new(toAgentItem(*agent)), nil
}

func (c *controllers) revokeKey(ctx context.Context, parameters *api.KeyParameters, _ *livewire.NoBody) (*api.KeyItem, error) {
	key, err := c.keys.Revoke(ctx, parameters.ID)
	if err != nil {
		return nil, responseError(err)
	}
	return new(toKeyItem(*key)), nil
}

func (c *controllers) setKeyProjects(ctx context.Context, parameters *api.KeyParameters, body *api.SetKeyProjectsRequest) (*api.KeyItem, error) {
	key, err := c.keys.SetProjects(ctx, parameters.ID, model.ProjectBinding{Only: body.Projects, EveryProject: body.EveryProject})
	if err != nil {
		return nil, responseError(err)
	}
	return new(toKeyItem(*key)), nil
}

func (c *controllers) setKeyCacheWriter(ctx context.Context, parameters *api.KeyParameters, body *api.SetKeyCacheWriterRequest) (*api.KeyItem, error) {
	key, err := c.keys.SetCacheWriter(ctx, parameters.ID, body.CacheWriter)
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
	case errors.Is(err, model.ErrKeyRevoked):
		return auth.ErrUnauthenticated
	case errors.Is(err, model.ErrMixedBatch):
		return livewire.Invalid(map[string]string{"calls": model.ErrMixedBatch.Error() + "; send the other calls in a request of their own"})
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
