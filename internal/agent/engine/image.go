package engine

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/distribution/reference"
	"github.com/moby/moby/api/pkg/authconfig"
	"github.com/moby/moby/api/types/registry"
	"github.com/moby/moby/client"
)

// Pulling images is Docker's alone (B145), so none of this is part of containers.Runtime.

const (
	callImagePull = "image_pull"
	// pullTimeout bounds one attempt to pull an image, its layers included.
	pullTimeout = 5 * time.Minute
)

// Login is the one registry's account the agent pulls with (B145), empty for none.
type Login struct {
	// Registry is the host, with its port if any, as the references name it.
	Registry string
	User     string
	Password Secret
}

// Secret holds a password where no print of a value that holds it reaches: a func, of which fmt and
// a dump show an address, also where they read the unexported fields of a struct and call no method.
// Empty, it is the zero Secret.
type Secret struct{ read func() string }

// NewSecret holds value.
func NewSecret(value string) Secret {
	if value == "" {
		return Secret{}
	}
	return Secret{read: func() string { return value }}
}

// Value answers the password, empty without one.
func (s Secret) Value() string {
	if s.read == nil {
		return ""
	}
	return s.read()
}

// Empty says that the login names nothing.
func (l Login) Empty() bool { return l.Registry == "" && l.User == "" && l.Password.read == nil }

// RegistryOf answers the registry a reference names, as it is written there. A reference that names
// none has no answer: Docker would ask the public default registry for it, where anybody may own
// the name.
func RegistryOf(image string) (string, bool) {
	host, _, found := strings.Cut(image, "/")
	if !found || (!strings.ContainsAny(host, ".:") && host != "localhost") {
		return "", false
	}
	named, err := reference.ParseNormalizedNamed(image)
	if err != nil || reference.Domain(named) != host {
		return "", false
	}
	return host, true
}

// Pull pulls the image from the registry its reference names, with the login only when that is
// exactly the login's registry, within pullTimeout. Its error never holds the login.
func (e *Engine) Pull(ctx context.Context, image string) error {
	host, named := RegistryOf(image)
	if !named {
		return fmt.Errorf("image %s names no registry: it is not pulled", image)
	}
	options, secrets := client.ImagePullOptions{}, []string(nil)
	if e.login.Registry == host {
		header, err := authconfig.Encode(registry.AuthConfig{Username: e.login.User, Password: e.login.Password.Value(), ServerAddress: host})
		if err != nil {
			return errors.New("encode the registry login") // the cause could quote it
		}
		options.RegistryAuth = header
		password := e.login.Password.Value()
		secrets = []string{header, password, base64.StdEncoding.EncodeToString([]byte(e.login.User + ":" + password))}
	}
	calling, cancel := context.WithTimeout(ctx, pullTimeout)
	defer cancel()
	began := time.Now()
	response, err := e.client.ImagePull(calling, image, options)
	if err == nil {
		err = response.Wait(calling) // the pull's own failures come in the stream
	}
	e.metrics.Observe(callImagePull, began, err)
	if err != nil {
		return fmt.Errorf("pull image %s: %w", image, redacted(err, secrets))
	}
	return nil
}

// redacted is err, or its text without the secrets when a daemon or a registry echoed one.
func redacted(err error, secrets []string) error {
	text := err.Error()
	for _, secret := range secrets {
		text = strings.ReplaceAll(text, secret, "[redacted]")
	}
	if text == err.Error() {
		return err
	}
	return errors.New(text)
}
