package service

import (
	"encoding/json"
	"errors"
	"fmt"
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

// OpenCredential opens the project's credential for its origin, nil without one.
func (s *OriginSecrets) OpenCredential(project model.Project) (*origin.Credential, error) {
	if project.Secrets.Credential == nil {
		return nil, nil //nolint:nilnil // no credential is a valid answer: a public origin
	}
	if s.sealer == nil {
		return nil, ErrSealingUnavailable
	}
	plaintext, err := s.sealer.Open(credentialData(project), *project.Secrets.Credential)
	if err != nil {
		return nil, fmt.Errorf("open the credential: %w", err)
	}
	var credential sealedCredential
	if err := json.Unmarshal(plaintext, &credential); err != nil {
		return nil, fmt.Errorf("open the credential: %w", err)
	}
	return &origin.Credential{User: credential.User, Token: credential.Token}, nil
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

// WebhookKeys are a project's webhook secrets as the webhook route verifies with them: the current
// one and the former one with the time until which it is still accepted; either empty when absent.
type WebhookKeys struct {
	Current     string
	Former      string
	FormerUntil time.Time
}

// OpenWebhookKeys opens the project's webhook secrets.
func (s *OriginSecrets) OpenWebhookKeys(project model.Project) (WebhookKeys, error) {
	var keys WebhookKeys
	if project.Secrets.WebhookSecret == nil {
		return keys, nil
	}
	if s.sealer == nil {
		return keys, ErrSealingUnavailable
	}
	opened, err := s.sealer.Open(webhookData(project), *project.Secrets.WebhookSecret)
	if err != nil {
		return keys, fmt.Errorf("open the webhook secret: %w", err)
	}
	keys.Current = string(opened)
	if project.Secrets.FormerWebhookSecret != nil && project.Secrets.FormerWebhookSecretUntil != nil {
		former, err := s.sealer.Open(webhookData(project), *project.Secrets.FormerWebhookSecret)
		if err != nil {
			return keys, fmt.Errorf("open the former webhook secret: %w", err)
		}
		keys.Former, keys.FormerUntil = string(former), *project.Secrets.FormerWebhookSecretUntil
	}
	return keys, nil
}

// Valid answers the secrets a delivery may be signed with at now: the former one only within its
// 24 hours.
func (k WebhookKeys) Valid(now time.Time) (current, former string) {
	if k.Former != "" && now.Before(k.FormerUntil) {
		return k.Current, k.Former
	}
	return k.Current, ""
}

func webhookData(project model.Project) seal.AssociatedData {
	return seal.AssociatedData{Purpose: webhookPurpose, Table: projectsTableName, Row: project.ID.String()}
}
