package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire"
	"github.com/govengers/livewire/postgresadapter"
	"github.com/govengers/livewire/query"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/govengers/builder/internal/actor"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository/internal/sqlc"
)

// projectSQL is what the filterable reads of projects read from.
var projectSQL = &query.ResourceSQL{From: "projects", IDColumn: "projects.id"}

// ProjectFields are the fields of the projects resource: the API names and the SQL that reads
// them.
func ProjectFields() query.Fields {
	return query.Fields{
		{Name: "id", Type: query.TypeUUID, SQL: "projects.id", Filter: true, Sort: true},
		{Name: "name", Type: query.TypeText, SQL: "projects.name", Filter: true, Sort: true, Search: true},
		{Name: "image", Type: query.TypeText, SQL: "projects.image", Filter: true, Sort: true, Search: true},
		{Name: "createdAt", Type: query.TypeTime, SQL: "projects.created_at", Filter: true, Sort: true},
		{Name: "updatedAt", Type: query.TypeTime, SQL: "projects.updated_at", Filter: true, Sort: true},
	}
}

// ProjectRepository stores projects and their recipes.
type ProjectRepository struct {
	transactions transactions
	mirroredPage int32 // how many projects one read of a list of them answers: the mirrored ones, the images
	keyIDBound   int32 // how many key IDs in use the start check reads at most
}

// ProjectRepositoryOptions are the dependencies of a ProjectRepository; both are required.
type ProjectRepositoryOptions struct {
	Pool    *pgxpool.Pool
	Auditor Auditor
}

// NewProjectRepository fails without the pool or the auditor.
func NewProjectRepository(options *ProjectRepositoryOptions) (*ProjectRepository, error) {
	if options == nil {
		return nil, errors.New("project repository: options are required")
	}
	created, err := newTransactions(options.Pool, options.Auditor)
	if err != nil {
		return nil, err
	}
	return &ProjectRepository{transactions: created, mirroredPage: 1000, keyIDBound: 1000}, nil
}

// List reads one page of projects under the query's filter, sort and page.
func (r *ProjectRepository) List(ctx context.Context, listQuery *query.ListQuery) (*livewire.Page[model.Project], error) {
	page, err := postgresadapter.ListPage(ctx, r.transactions.pool, projectSQL, listQuery, hydrateProjects)
	if err != nil {
		return nil, fmt.Errorf("list projects: %w", err)
	}
	return page, nil
}

// Get reads the one project the query names, or model.ErrNotFound.
func (r *ProjectRepository) Get(ctx context.Context, listQuery *query.ListQuery) (*model.Project, error) {
	page, err := r.List(ctx, listQuery)
	if err != nil {
		return nil, err
	}
	if len(page.Items) == 0 {
		return nil, model.ErrNotFound
	}
	return &page.Items[0], nil
}

// ByName reads a project with its recipes, or model.ErrNotFound.
func (r *ProjectRepository) ByName(ctx context.Context, name string) (*model.Project, error) {
	database := r.transactions.database(ctx)
	row, err := sqlc.New(database).GetProjectByName(ctx, name)
	if err != nil {
		return nil, fmt.Errorf("project %q: %w", name, mapError(err))
	}
	return withRecipes(ctx, database, row)
}

// Create stores a project and its recipes.
func (r *ProjectRepository) Create(ctx context.Context, project model.NewProject) (*model.Project, error) {
	var created *model.Project
	change := Change{Operation: "createProject", Parameters: map[string]string{"name": project.Name}}
	err := r.transactions.write(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		row, err := queries.InsertProject(ctx, sqlc.InsertProjectParams{
			Name: project.Name, Image: project.Image, OriginUrl: project.OriginURL, DefaultBranch: project.DefaultBranch,
			ProtectedBranches: orEmpty(project.ProtectedBranches), WarmRecipes: orEmpty(project.WarmRecipes), Actor: actor.KeyID(ctx),
		})
		if err != nil {
			return err
		}
		if err := insertRecipes(ctx, queries, row.ID, project.Recipes); err != nil {
			return err
		}
		created = toProject(row, project.Recipes)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("create project %q: %w", project.Name, mapError(err))
	}
	return created, nil
}

// Update locks a project, asks change for its new settings and writes them with an audit row of
// every changed field before and after, all in one transaction (DAT-008, INT-002). A change that
// changes nothing writes nothing (INT-003).
func (r *ProjectRepository) Update(ctx context.Context, name string, change func(current model.Project) (model.Project, error)) (*model.Project, error) {
	return r.update(ctx, name, 0, change)
}

// UpdateWaitingAtMost is Update whose wait for the row's lock ends after lockTimeout with
// model.ErrConflict, the project busy: a caller holding the project's admission boundary never
// waits for a row a holder of the row might hold while it waits for that boundary (B110). The
// rest of the transaction keeps its own lock timeout.
func (r *ProjectRepository) UpdateWaitingAtMost(
	ctx context.Context, name string, lockTimeout time.Duration, change func(current model.Project) (model.Project, error),
) (*model.Project, error) {
	return r.update(ctx, name, lockTimeout, change)
}

func (r *ProjectRepository) update(
	ctx context.Context, name string, lockTimeout time.Duration, change func(current model.Project) (model.Project, error),
) (*model.Project, error) {
	var updated *model.Project
	audit := Change{Operation: "updateProject", Parameters: map[string]string{"name": name}}
	err := r.transactions.write(ctx, audit, func(ctx context.Context, queries *sqlc.Queries) error {
		row, err := r.lockProject(ctx, queries, name, lockTimeout)
		if err != nil {
			return err
		}
		current, err := withRecipes(ctx, r.transactions.database(ctx), row)
		if err != nil {
			return err
		}
		changed, err := change(*current)
		if err != nil {
			return err
		}
		changes := changed.Changes(*current)
		if len(changes) == 0 {
			updated = current
			return errNoChange
		}
		if updated, err = saveProject(ctx, queries, changed.WithGenerations(*current)); err != nil {
			return err
		}
		return r.transactions.record(ctx, projectChangedOperation, projectChanged{Name: name, Changes: toAuditedFields(changes)})
	})
	if err != nil {
		return nil, fmt.Errorf("update project %q: %w", name, mapError(err))
	}
	return updated, nil
}

// lockProject locks the project's row, within lockTimeout when it is positive: the transaction's
// lock_timeout is set for that statement and restored after it.
func (r *ProjectRepository) lockProject(ctx context.Context, queries *sqlc.Queries, name string, lockTimeout time.Duration) (sqlc.Project, error) {
	if lockTimeout <= 0 {
		return queries.LockProjectByName(ctx, name)
	}
	database := r.transactions.database(ctx)
	var former string
	if err := database.QueryRow(ctx, "SELECT current_setting('lock_timeout')").Scan(&former); err != nil {
		return sqlc.Project{}, err
	}
	if _, err := database.Exec(ctx, "SELECT set_config('lock_timeout', $1, true)", strconv.FormatInt(lockTimeout.Milliseconds(), 10)+"ms"); err != nil {
		return sqlc.Project{}, err
	}
	row, err := queries.LockProjectByName(ctx, name)
	var postgresError *pgconn.PgError
	if errors.As(err, &postgresError) && postgresError.Code == lockNotAvailable {
		return row, fmt.Errorf("the project %q is busy, try again: %w", name, model.ErrConflict)
	}
	if err != nil {
		return row, err
	}
	_, err = database.Exec(ctx, "SELECT set_config('lock_timeout', $1, true)", former)
	return row, err
}

// projectChangedOperation names the audit row of a project's changed fields.
const projectChangedOperation = "projectChanged"

// projectChanged is the audit row of an update: the project and its changed fields, before and
// after (INT-002). An origin URL carries no credential (model.NewProject.Validate).
type projectChanged struct {
	Name    string         `json:"name"`
	Changes []auditedField `json:"changes"`
}

// auditedField is a changed field as the audit row stores it.
type auditedField struct {
	Field  string `json:"field"`
	Before any    `json:"before"`
	After  any    `json:"after"`
}

// auditedRecipe is a recipe as the audit row stores it, named as the API names it.
type auditedRecipe struct {
	Name           string          `json:"name"`
	Command        []string        `json:"command"`
	Units          json.RawMessage `json:"units,omitempty"`
	Parts          json.RawMessage `json:"parts,omitempty"`
	TimeoutSeconds int             `json:"timeoutSeconds"`
	Kind           string          `json:"kind"`
}

func toAuditedFields(changes []model.FieldChange) []auditedField {
	audited := make([]auditedField, 0, len(changes))
	for _, change := range changes {
		audited = append(audited, auditedField{Field: change.Field, Before: auditedValue(change.Before), After: auditedValue(change.After)})
	}
	return audited
}

func auditedValue(value any) any {
	recipes, isRecipes := value.([]model.Recipe)
	if !isRecipes {
		return value
	}
	audited := make([]auditedRecipe, 0, len(recipes))
	for _, recipe := range recipes {
		audited = append(audited, auditedRecipe{
			Name: recipe.Name, Command: recipe.Command, Units: unitsColumn(recipe), Parts: partsColumn(recipe), TimeoutSeconds: int(recipe.Timeout / time.Second), Kind: string(recipe.Kind),
		})
	}
	return audited
}

func saveProject(ctx context.Context, queries *sqlc.Queries, project model.Project) (*model.Project, error) {
	row, err := queries.UpdateProject(ctx, sqlc.UpdateProjectParams{
		ID: project.ID, Image: project.Image, OriginUrl: project.OriginURL, DefaultBranch: project.DefaultBranch,
		ProtectedBranches: orEmpty(project.ProtectedBranches), WarmRecipes: orEmpty(project.WarmRecipes),
		MaximumRunning:   maximumRunningColumn(project.MaximumRunning),
		OriginGeneration: project.OriginGeneration, OriginUrlGeneration: project.OriginURLGeneration,
		OriginCredential: project.Secrets.Credential, OriginCredentialSetAt: project.Secrets.CredentialSetAt,
		OriginCredentialClearedAt: project.Secrets.CredentialClearedAt, OriginCredentialClearedReason: project.Secrets.CredentialClearedReason,
		OriginWebhookSecret: project.Secrets.WebhookSecret, OriginWebhookSecretRotatedAt: project.Secrets.WebhookSecretRotatedAt,
		OriginWebhookSecretFormer: project.Secrets.FormerWebhookSecret, OriginWebhookSecretFormerUntil: project.Secrets.FormerWebhookSecretUntil,
		Actor: actor.KeyID(ctx),
	})
	if err != nil {
		return nil, err
	}
	if err := queries.DeleteRecipes(ctx, project.ID); err != nil {
		return nil, err
	}
	if err := insertRecipes(ctx, queries, project.ID, project.Recipes); err != nil {
		return nil, err
	}
	return toProject(row, project.Recipes), nil
}

func insertRecipes(ctx context.Context, queries *sqlc.Queries, projectID uuid.UUID, recipes []model.Recipe) error {
	if len(recipes) == 0 {
		return nil
	}
	rows := make([]sqlc.InsertRecipesParams, 0, len(recipes))
	for position, recipe := range recipes {
		rows = append(rows, sqlc.InsertRecipesParams{
			ProjectID: projectID, Name: recipe.Name, Position: int32(position),
			Command: recipe.Command, Units: unitsColumn(recipe), Parts: partsColumn(recipe),
			TimeoutSeconds: int32(recipe.Timeout / time.Second), //nolint:gosec // G115: model.Recipe bounds the timeout to a day
			Kind:           string(recipe.Kind),
		})
	}
	_, err := queries.InsertRecipes(ctx, rows)
	return err
}

// hydrateProjects reads a page's projects with their recipes by id (postgresadapter.Hydrate).
func hydrateProjects(ctx context.Context, database postgresadapter.DBTX, rows []postgresadapter.PageRow) (map[uuid.UUID]model.Project, error) {
	ids := postgresadapter.PageIDs(rows)
	queries := sqlc.New(database)
	found, err := queries.ListProjectsByIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	recipesByProject, err := recipesOf(ctx, queries, ids)
	if err != nil {
		return nil, err
	}
	projects := make(map[uuid.UUID]model.Project, len(found))
	for _, row := range found {
		projects[row.ID] = *toProject(row, recipesByProject[row.ID])
	}
	return projects, nil
}

func withRecipes(ctx context.Context, database postgresadapter.DBTX, row sqlc.Project) (*model.Project, error) {
	recipesByProject, err := recipesOf(ctx, sqlc.New(database), []uuid.UUID{row.ID})
	if err != nil {
		return nil, fmt.Errorf("recipes of project %q: %w", row.Name, err)
	}
	return toProject(row, recipesByProject[row.ID]), nil
}

func recipesOf(ctx context.Context, queries *sqlc.Queries, projectIDs []uuid.UUID) (map[uuid.UUID][]model.Recipe, error) {
	rows, err := queries.ListRecipesByProjectIDs(ctx, projectIDs)
	if err != nil {
		return nil, err
	}
	recipesByProject := make(map[uuid.UUID][]model.Recipe, len(projectIDs))
	for _, row := range rows {
		recipesByProject[row.ProjectID] = append(recipesByProject[row.ProjectID], model.Recipe{
			Name: row.Name, Command: row.Command, Units: unitsOf(row.Units), Parts: partsOf(row.Parts), Timeout: time.Duration(row.TimeoutSeconds) * time.Second, Kind: model.RecipeKind(row.Kind),
		})
	}
	return recipesByProject, nil
}

func toProject(row sqlc.Project, recipes []model.Recipe) *model.Project {
	if recipes == nil {
		recipes = []model.Recipe{}
	}
	return &model.Project{
		ID: row.ID, Name: row.Name, Image: row.Image, OriginURL: row.OriginUrl, Recipes: recipes,
		OriginSettings: model.OriginSettings{
			DefaultBranch: row.DefaultBranch, ProtectedBranches: orEmpty(row.ProtectedBranches), WarmRecipes: orEmpty(row.WarmRecipes),
		},
		MaximumRunning:   maximumRunningOf(row.MaximumRunning),
		OriginGeneration: row.OriginGeneration, OriginURLGeneration: row.OriginUrlGeneration,
		Secrets: model.OriginSecrets{
			Credential: row.OriginCredential, CredentialSetAt: row.OriginCredentialSetAt,
			CredentialClearedAt: row.OriginCredentialClearedAt, CredentialClearedReason: row.OriginCredentialClearedReason,
			WebhookSecret: row.OriginWebhookSecret, WebhookSecretRotatedAt: row.OriginWebhookSecretRotatedAt,
			FormerWebhookSecret: row.OriginWebhookSecretFormer, FormerWebhookSecretUntil: row.OriginWebhookSecretFormerUntil,
		},
		CreatedBy: row.CreatedBy, UpdatedBy: row.UpdatedBy, CreatedAt: row.CreatedAt, UpdatedAt: row.UpdatedAt,
	}
}

// orEmpty stores and answers an absent list as an empty one.
func orEmpty(values []string) []string {
	if values == nil {
		return []string{}
	}
	return values
}

// SettledOriginGeneration is OriginGeneration read with a shared row lock: it waits for a
// transaction that changes the row to end and answers what that left, where a plain read may
// answer the row from before a commit still in flight (B110: settling a change whose answer was
// lost).
func (r *ProjectRepository) SettledOriginGeneration(ctx context.Context, project uuid.UUID) (int64, error) {
	generation, err := sqlc.New(r.transactions.database(ctx)).GetProjectOriginGenerationSettled(ctx, project)
	if err != nil {
		return 0, fmt.Errorf("origin generation of %s: %w", project, mapError(err))
	}
	return generation, nil
}

// ByID reads a project with its recipes, or model.ErrNotFound.
func (r *ProjectRepository) ByID(ctx context.Context, id uuid.UUID) (*model.Project, error) {
	database := r.transactions.database(ctx)
	row, err := sqlc.New(database).GetProjectByID(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("project %s: %w", id, mapError(err))
	}
	return withRecipes(ctx, database, row)
}

// MirroredIDs answers the projects whose origin the server mirrors, read in pages.
func (r *ProjectRepository) MirroredIDs(ctx context.Context) ([]uuid.UUID, error) {
	return r.MirroredIDsEachPageWithin(ctx, nil)
}

// MirroredIDsEachPageWithin is MirroredIDs with each page within a bound of its own.
func (r *ProjectRepository) MirroredIDsEachPageWithin(ctx context.Context, bound PageBound) ([]uuid.UUID, error) {
	queries := sqlc.New(r.transactions.database(ctx))
	var ids []uuid.UUID
	after := uuid.Nil
	for {
		reading, cancel := bound.of(ctx)
		page, err := queries.ListMirroredProjectIDs(reading, sqlc.ListMirroredProjectIDsParams{After: after, PageSize: r.mirroredPage})
		cancel()
		if err != nil {
			return nil, fmt.Errorf("mirrored projects: %w", mapError(err))
		}
		ids = append(ids, page...)
		if len(page) < int(r.mirroredPage) {
			return ids, nil
		}
		after = page[len(page)-1]
	}
}

// Images answers the pool's targets (B91), page by page: each project's images and those of its
// open runs.
func (r *ProjectRepository) Images(ctx context.Context) ([]model.ProjectImage, error) {
	return r.ImagesEachPageWithin(ctx, nil)
}

// ImagesEachPageWithin is Images with each page within a bound of its own.
func (r *ProjectRepository) ImagesEachPageWithin(ctx context.Context, bound PageBound) ([]model.ProjectImage, error) {
	queries := sqlc.New(r.transactions.database(ctx))
	var images []model.ProjectImage
	after := uuid.Nil
	for {
		reading, cancel := bound.of(ctx)
		page, err := queries.ListProjectImages(reading, sqlc.ListProjectImagesParams{After: after, PageSize: r.mirroredPage})
		cancel()
		if err != nil {
			return nil, fmt.Errorf("projects' images: %w", mapError(err))
		}
		for _, row := range page {
			for _, image := range row.Images {
				images = append(images, model.ProjectImage{Project: row.ID, Name: row.Name, Image: image})
			}
		}
		if len(page) < int(r.mirroredPage) {
			return images, nil
		}
		after = page[len(page)-1].ID
	}
}

// SealedSecrets answers one sealed origin secret per key ID in use (B116), which the start opens.
// More key IDs than its bound is an error: the start refuses rather than check a part of them.
func (r *ProjectRepository) SealedSecrets(ctx context.Context) ([]model.SealedSecret, error) {
	rows, err := sqlc.New(r.transactions.database(ctx)).ListSealedOriginSecrets(ctx, r.keyIDBound+1)
	if err != nil {
		return nil, fmt.Errorf("sealed origin secrets: %w", mapError(err))
	}
	if len(rows) > int(r.keyIDBound) {
		return nil, fmt.Errorf("sealed origin secrets: more than %d key IDs in use, more than the start checks", r.keyIDBound)
	}
	sealed := make([]model.SealedSecret, 0, len(rows))
	for _, row := range rows {
		sealed = append(sealed, model.SealedSecret{KeyID: row.KeyID, Project: row.ID, OriginURL: row.OriginUrl, Webhook: row.Webhook, Former: row.Former, Value: row.Value})
	}
	return sealed, nil
}

// OriginGeneration answers a project's origin generation now (B110), the fence of a fetch's
// publication.
func (r *ProjectRepository) OriginGeneration(ctx context.Context, project uuid.UUID) (int64, error) {
	generation, err := sqlc.New(r.transactions.database(ctx)).GetProjectOriginGeneration(ctx, project)
	if err != nil {
		return 0, fmt.Errorf("origin generation of %s: %w", project, mapError(err))
	}
	return generation, nil
}

// unitsColumn is a recipe's units declaration as its column stores it: the canonical JSON
// (B119, B130), nil for a command recipe.
func unitsColumn(recipe model.Recipe) []byte {
	if recipe.Units == nil {
		return nil
	}
	return []byte(recipe.Units.Canonical())
}

// unitsOf reads a stored units declaration, nil for none. The column only ever holds what
// unitsColumn wrote; one that does not decode reads as an empty declaration, which every check of
// a units recipe refuses, rather than as a command recipe.
func unitsOf(column []byte) *model.Units {
	if column == nil {
		return nil
	}
	units, err := model.ParseUnits(column)
	if err != nil {
		return &model.Units{}
	}
	return units
}

func maximumRunningColumn(maximum *int) *int64 {
	if maximum == nil {
		return nil
	}
	return new(int64(*maximum))
}

func maximumRunningOf(column *int64) *int {
	if column == nil {
		return nil
	}
	return new(int(*column))
}
