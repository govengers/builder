package service

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/govengers/auth/seal"
	"github.com/govengers/events"

	"github.com/govengers/builder/internal/client/origin"
	"github.com/govengers/builder/internal/model"
)

// ErrSealingUnavailable is a secret to seal or open on a server without SEAL_KEYS (B116).
var ErrSealingUnavailable = errors.New("SEAL_KEYS is not set: the server keeps no origin secret")

// The purposes a sealed origin secret is bound to (EVT-006), with its table and row.
const (
	credentialPurpose = "origin_credential" //nolint:gosec // G101: a purpose's name, no credential
	webhookPurpose    = "origin_webhook_secret"
	projectsTableName = "projects"
	// formerSecretValidity is how long a rotated webhook secret is still accepted (B110).
	formerSecretValidity = 24 * time.Hour
)

// OriginSecrets seal and open a project's origin secrets: the credential, bound to the project and
// to the origin's scheme, host and port, so that it opens only for the origin it was given for,
// and the webhook secrets, bound to the project (B110).
type OriginSecrets struct {
	sealer *seal.Sealer
}

// NewOriginSecrets wraps the key ring of SEAL_KEYS; a nil sealer makes every seal and open
// ErrSealingUnavailable.
func NewOriginSecrets(sealer *seal.Sealer) *OriginSecrets {
	return &OriginSecrets{sealer: sealer}
}

// sealedCredential is a credential as it is sealed.
type sealedCredential struct {
	User  string `json:"user"`
	Token string `json:"token"`
}

// SealCredential seals a credential for the project's origin.
func (s *OriginSecrets) SealCredential(project model.Project, credential model.OriginCredential) (string, error) {
	if s.sealer == nil {
		return "", ErrSealingUnavailable
	}
	plaintext, err := json.Marshal(sealedCredential{User: credential.User, Token: credential.Token})
	if err != nil {
		return "", fmt.Errorf("seal the credential: %w", err)
	}
	sealed, err := s.sealer.Seal(credentialData(project), plaintext)
	if err != nil {
		return "", fmt.Errorf("seal the credential: %w", err)
	}
	return sealed, nil
}

// OpenCredential opens the project's credential for its origin; found is false for a project
// without one (a public origin).
func (s *OriginSecrets) OpenCredential(project model.Project) (credential origin.Credential, found bool, err error) {
	if project.Secrets.Credential == nil {
		return origin.Credential{}, false, nil
	}
	if s.sealer == nil {
		return origin.Credential{}, false, ErrSealingUnavailable
	}
	plaintext, err := s.sealer.Open(credentialData(project), *project.Secrets.Credential)
	if err != nil {
		return origin.Credential{}, false, fmt.Errorf("open the credential: %w", err)
	}
	var sealed sealedCredential
	if err := json.Unmarshal(plaintext, &sealed); err != nil {
		return origin.Credential{}, false, fmt.Errorf("open the credential: %w", err)
	}
	return origin.Credential{User: sealed.User, Token: sealed.Token}, true, nil
}

// CheckKeys opens one sealed secret per key ID in use (SealedSecrets): nil when SEAL_KEYS opens
// every one, an error naming the key IDs it lacks or whose key does not open their secrets
// otherwise, never a key or a secret (B116).
func (s *OriginSecrets) CheckKeys(sealed []model.SealedSecret) error {
	if s.sealer == nil && len(sealed) > 0 {
		ids := make([]string, 0, len(sealed))
		for _, secret := range sealed {
			ids = append(ids, secret.KeyID)
		}
		return fmt.Errorf("SEAL_KEYS is required: origin secrets are sealed under the keys %s", strings.Join(ids, ", "))
	}
	var missing, wrong []string
	for _, secret := range sealed {
		err := s.openSealed(secret)
		switch {
		case err == nil:
		case errors.Is(err, seal.ErrUnknownKey):
			missing = append(missing, secret.KeyID)
		default:
			wrong = append(wrong, secret.KeyID)
		}
	}
	switch {
	case len(missing) > 0:
		return fmt.Errorf("SEAL_KEYS lacks the keys %s that origin secrets are sealed under: a former key stays in SEAL_KEYS until no secret uses it", strings.Join(missing, ", "))
	case len(wrong) > 0:
		return fmt.Errorf("the keys %s of SEAL_KEYS do not open the origin secrets sealed under their IDs", strings.Join(wrong, ", "))
	}
	return nil
}

func (s *OriginSecrets) openSealed(secret model.SealedSecret) error {
	project := model.Project{ID: secret.Project, OriginURL: secret.OriginURL}
	data := webhookData(project)
	if !secret.Webhook {
		data = credentialData(project)
	}
	_, err := s.sealer.Open(data, secret.Value)
	return err
}

// credentialData binds a credential to its project and to the origin's scheme, host and port.
func credentialData(project model.Project) seal.AssociatedData {
	return seal.AssociatedData{Purpose: credentialPurpose + " " + model.CredentialOrigin(project.OriginURL), Table: projectsTableName, Row: project.ID.String()}
}

// RotatedWebhookSecret is a new webhook secret: the plaintext the admin sees once, and the
// project's secrets with it sealed, the former one valid for 24 hours more.
type RotatedWebhookSecret struct {
	Secret      string
	Secrets     model.OriginSecrets
	FormerUntil *time.Time
}

// RotateWebhookSecret makes a new webhook secret for the project (B110: 32 random bytes, in
// Standard Webhooks' whsec_ form, which a GitHub hook takes as its secret too).
func (s *OriginSecrets) RotateWebhookSecret(project model.Project, now time.Time) (*RotatedWebhookSecret, error) {
	if s.sealer == nil {
		return nil, ErrSealingUnavailable
	}
	secret := events.NewSecret()
	sealed, err := s.sealer.Seal(webhookData(project), []byte(secret))
	if err != nil {
		return nil, fmt.Errorf("seal the webhook secret: %w", err)
	}
	secrets := project.Secrets
	secrets.FormerWebhookSecret, secrets.FormerWebhookSecretUntil = nil, nil
	if secrets.WebhookSecret != nil {
		until := now.Add(formerSecretValidity)
		secrets.FormerWebhookSecret, secrets.FormerWebhookSecretUntil = secrets.WebhookSecret, &until
	}
	secrets.WebhookSecret, secrets.WebhookSecretRotatedAt = &sealed, &now
	return &RotatedWebhookSecret{Secret: secret, Secrets: secrets, FormerUntil: secrets.FormerWebhookSecretUntil}, nil
}

// OpenWebhookSecrets opens the project's webhook secret and, while it is valid at now, the former
// one; either is empty when there is none. A former secret that does not open (its key left
// SEAL_KEYS) counts as none: it must not hold back the current one.
func (s *OriginSecrets) OpenWebhookSecrets(project model.Project, now time.Time) (current, former string, err error) {
	if project.Secrets.WebhookSecret == nil {
		return "", "", nil
	}
	if s.sealer == nil {
		return "", "", ErrSealingUnavailable
	}
	opened, err := s.sealer.Open(webhookData(project), *project.Secrets.WebhookSecret)
	if err != nil {
		return "", "", fmt.Errorf("open the webhook secret: %w", err)
	}
	current = string(opened)
	if project.Secrets.FormerWebhookSecret != nil && project.Secrets.FormerWebhookSecretUntil != nil && now.Before(*project.Secrets.FormerWebhookSecretUntil) {
		if openedFormer, err := s.sealer.Open(webhookData(project), *project.Secrets.FormerWebhookSecret); err == nil {
			former = string(openedFormer)
		}
	}
	return current, former, nil
}

func webhookData(project model.Project) seal.AssociatedData {
	return seal.AssociatedData{Purpose: webhookPurpose, Table: projectsTableName, Row: project.ID.String()}
}
