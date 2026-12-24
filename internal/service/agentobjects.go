package service

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/auth"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
)

// AgentHoldings says which projects an agent holds a running assignment of.
type AgentHoldings interface {
	Holds(agent, project uuid.UUID) bool
	// Unproven says whether one of them is of a run whose files are not proven after a takeover.
	Unproven(agent, project uuid.UUID) bool
}

// AgentObjects serves a project's objects to an agent on another host (design B134): upload-pack,
// for an agent key that holds a running assignment of the project.
type AgentObjects struct {
	gate         ProjectGate
	keys         *KeyService
	holdings     AgentHoldings
	repositories *git.Repositories
}

// AgentObjectsOptions are NewAgentObjects' dependencies, all required.
type AgentObjectsOptions struct {
	KeyService   *KeyService
	Holdings     AgentHoldings
	Repositories *git.Repositories
	// Gate, when set, keeps the fetches of a project out until the server has caught up with it
	// (B166).
	Gate ProjectGate
}

// NewAgentObjects checks the options.
func NewAgentObjects(options *AgentObjectsOptions) (*AgentObjects, error) {
	if options == nil || options.KeyService == nil || options.Holdings == nil || options.Repositories == nil {
		return nil, errors.New("agent objects: KeyService, Holdings and Repositories are required")
	}
	return &AgentObjects{keys: options.KeyService, holdings: options.Holdings, repositories: options.Repositories, gate: cmp.Or(options.Gate, ProjectGate(openGate{}))}, nil
}

// authenticateAgent answers the agent key that secret is: auth.ErrUnauthenticated for anything but
// an active key of the role agent.
func authenticateAgent(ctx context.Context, keys *KeyService, secret string) (*model.APIKey, error) {
	key, err := keys.Authenticate(ctx, secret)
	switch {
	case errors.Is(err, model.ErrNotFound):
		return nil, auth.ErrUnauthenticated
	case err != nil:
		return nil, fmt.Errorf("read the key: %w", err)
	case key.Role != model.RoleAgent:
		return nil, auth.ErrUnauthenticated
	}
	return key, nil
}

// allowedByKey refuses a project the agent's key is not bound to as one that does not exist
// (B175): a key bound while its agent holds work of the project reaches it no longer, whether or
// not the agent dialed again.
func allowedByKey(ctx context.Context, keys *KeyService, agent model.APIKey, project uuid.UUID) error {
	allowed, err := keys.Allows(ctx, agent, project)
	switch {
	case err != nil:
		return fmt.Errorf("%w: %w", model.ErrKeyUnread, err)
	case !allowed:
		return fmt.Errorf("the key is not bound to the project %s: %w", project, model.ErrNotFound)
	}
	return nil
}

// Authorize answers the agent key that secret is: auth.ErrUnauthenticated for anything but an
// active key of the role agent, model.ErrNotFound for a project the agent holds no running
// assignment of or its key does not allow, an unknown one alike, so a caller learns nothing of the projects.
func (a *AgentObjects) Authorize(ctx context.Context, secret string, project uuid.UUID) (uuid.UUID, error) {
	agent, err := authenticateAgent(ctx, a.keys, secret)
	if err != nil {
		return uuid.Nil, fmt.Errorf("agent objects: %w", err)
	}
	key := agent.ID
	wideevent.FromContext(ctx).UUID("agent.key", key).UUID("project.id", project)
	if !a.holdings.Holds(key, project) {
		return uuid.Nil, fmt.Errorf("agent objects: no running assignment of the project %s: %w", project, model.ErrNotFound)
	}
	if err := allowedByKey(ctx, a.keys, *agent, project); err != nil {
		return uuid.Nil, fmt.Errorf("agent objects: %w", err)
	}
	// To an agent "the commit is not there" is final, "come again" is not (B166).
	if a.holdings.Unproven(key, project) {
		return uuid.Nil, fmt.Errorf("agent objects: %w", model.ErrCatchingUp)
	}
	return key, nil
}

// Advertise writes upload-pack's advertisement of an authorized project.
func (a *AgentObjects) Advertise(ctx context.Context, project uuid.UUID, output io.Writer) error {
	if err := a.gate.Ready(project); err != nil {
		return err
	}
	return a.repositories.AdvertiseUpload(ctx, project, output)
}

// Upload answers one upload-pack request of an authorized project; model.ErrObjectsCollected,
// with nothing written, while a collection holds the repository.
func (a *AgentObjects) Upload(ctx context.Context, project uuid.UUID, input io.Reader, output io.Writer) error {
	if err := a.gate.Ready(project); err != nil {
		return err
	}
	began := time.Now()
	held, release, err := a.repositories.HoldUpload(ctx, project)
	wideevent.FromContext(ctx).Int64("objects.hold_wait_ms", time.Since(began).Milliseconds())
	if err != nil {
		return err
	}
	defer release()
	return a.repositories.UploadPack(held, project, input, output)
}
