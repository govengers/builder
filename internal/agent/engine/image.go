package engine

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"time"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/distribution/reference"
	"github.com/moby/moby/api/pkg/authconfig"
	"github.com/moby/moby/api/types/registry"
	"github.com/moby/moby/client"

	"github.com/govengers/builder/internal/model"
)

// Pulling images is Docker's alone (B145), so none of this is part of containers.Runtime.

const (
	callImagePull   = "image_pull"
	callImageRemove = "image_remove"
	// pullTimeout bounds one attempt to pull an image, its layers included.
	pullTimeout = 5 * time.Minute
)

// Login is the one registry's account the agent pulls with (B145), empty for none. Printed or
// encoded, it never shows its password.
type Login struct {
	// Registry is the host, with its port if any, as the references name it.
	Registry string
	User     string
	Password string `json:"-"`
}

// Format prints the login without its password, under every verb.
func (l Login) Format(state fmt.State, _ rune) {
	password := ""
	if l.Password != "" {
		password = "[hidden]"
	}
	_, _ = fmt.Fprintf(state, "{Registry:%s User:%s Password:%s}", l.Registry, l.User, password)
}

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
		header, err := authconfig.Encode(registry.AuthConfig{Username: e.login.User, Password: e.login.Password, ServerAddress: host})
		if err != nil {
			return errors.New("encode the registry login") // the cause could quote it
		}
		options.RegistryAuth = header
		secrets = []string{header, e.login.Password, base64.StdEncoding.EncodeToString([]byte(e.login.User + ":" + e.login.Password))}
	}
	calling, cancel := context.WithTimeout(ctx, pullTimeout)
	defer cancel()
	began := time.Now()
	response, err := e.client.ImagePull(calling, image, options)
	if err == nil {
		err = response.Wait(calling) // the pull's own failures come in the stream
	}
	e.metrics.observe(callImagePull, began, err)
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

// ImageNames answers the id of the image the runtime holds under reference and every tag that
// image has; model.ErrImageMissing when it holds none.
func (e *Engine) ImageNames(ctx context.Context, image string) (string, []string, error) {
	calling, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	began := time.Now()
	inspected, err := e.client.ImageInspect(calling, image)
	if err != nil && cerrdefs.IsNotFound(err) {
		e.metrics.observe(callImageInspect, began, nil)
		return "", nil, fmt.Errorf("image %s: %w", image, model.ErrImageMissing)
	}
	e.metrics.observe(callImageInspect, began, err)
	if err != nil {
		return "", nil, fmt.Errorf("inspect image %s: %w", image, err)
	}
	return inspected.ID, inspected.RepoTags, nil
}

// RemoveImage removes reference, and the image with it once nothing else names it; never by force,
// so an image a container uses stays. An absent one counts as removed.
func (e *Engine) RemoveImage(ctx context.Context, image string) error {
	calling, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	began := time.Now()
	_, err := e.client.ImageRemove(calling, image, client.ImageRemoveOptions{PruneChildren: true})
	if err != nil && cerrdefs.IsNotFound(err) {
		err = nil
	}
	e.metrics.observe(callImageRemove, began, err)
	if err != nil {
		return fmt.Errorf("remove image %s: %w", image, err)
	}
	return nil
}
