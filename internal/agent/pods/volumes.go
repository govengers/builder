package pods

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"runtime"
	"slices"

	"github.com/distribution/reference"

	"github.com/govengers/builder/internal/agent/containers"
	"github.com/govengers/builder/internal/model"
)

// checked is what the lookup of an image's configuration found: the manifest of the agent's
// platform, which the pod is pinned to so that the node runs what was looked at, and the paths
// that image declares volumes at.
type checked struct {
	manifest string
	volumes  []string
}

// checkImageVolumes refuses an image that declares a volume in the sandbox's way. The node's
// runtime makes such a volume, writable and filled from the image, over whatever the container has
// there by default. It answers the digest of the manifest it judged.
func (p *Pods) checkImageVolumes(ctx context.Context, spec containers.ContainerSpec) (string, error) {
	image, err := p.imageOf(ctx, spec)
	if err != nil {
		return "", fmt.Errorf("read the volumes of image %s: %w", spec.Reference, err)
	}
	if err := containers.CheckImageVolumes(image.volumes, spec); err != nil {
		return "", err
	}
	return image.manifest, nil
}

// manifest is what of an image's manifest, or of an index of them, the lookup reads.
type manifest struct {
	Config    *descriptor  `json:"config"`
	Manifests []descriptor `json:"manifests"`
}

type descriptor struct {
	Digest   string `json:"digest"`
	Platform struct {
		OS           string `json:"os"`
		Architecture string `json:"architecture"`
	} `json:"platform"`
}

// imageOf reads the image of the agent's platform and its configuration from the registry, once
// per digest.
func (p *Pods) imageOf(ctx context.Context, spec containers.ContainerSpec) (checked, error) {
	if known, found := p.images.Load(spec.Image); found {
		return known.(checked), nil //nolint:forcetypeassert // the map holds nothing else
	}
	named, err := registryReference(spec.Reference)
	if err != nil {
		return checked{}, err
	}
	read, digest, err := p.platformManifest(ctx, named, spec.Image)
	if err != nil {
		return checked{}, err
	}
	image := checked{manifest: digest}
	if read.Config == nil {
		return checked{}, errors.New("the manifest names no configuration")
	}
	var configured struct {
		Config struct {
			Volumes map[string]struct{} `json:"Volumes"`
		} `json:"config"`
		OS           string `json:"os"`
		Architecture string `json:"architecture"`
	}
	if err := p.document(ctx, named, "blobs/", read.Config.Digest, &configured); err != nil {
		return checked{}, err
	}
	// an index was chosen from by platform; a single image says it only in its configuration
	if (configured.OS != "" && configured.OS != "linux") || (configured.Architecture != "" && configured.Architecture != runtime.GOARCH) {
		return checked{}, fmt.Errorf("the image is of %s/%s, not linux/%s: %w", configured.OS, configured.Architecture, runtime.GOARCH, model.ErrImageMissing)
	}
	image.volumes = slices.Sorted(maps.Keys(configured.Config.Volumes))
	p.images.Store(spec.Image, image)
	return image, nil
}

// platformManifest reads the manifest of the one image the node runs for digest, which names that
// image or an index with it, and answers its own digest.
func (p *Pods) platformManifest(ctx context.Context, named reference.Named, digest string) (manifest, string, error) {
	var read manifest
	if err := p.document(ctx, named, "manifests/", digest, &read); err != nil || len(read.Manifests) == 0 {
		return read, digest, err
	}
	if read.Config != nil {
		return manifest{}, "", errors.New("the manifest reads both as one image and as an index of several")
	}
	own, err := ownPlatform(read.Manifests)
	if err != nil {
		return manifest{}, "", err
	}
	var child manifest
	if err := p.document(ctx, named, "manifests/", own, &child); err != nil {
		return manifest{}, "", err
	}
	if len(child.Manifests) > 0 {
		return manifest{}, "", errors.New("the index names an index, of which the node would choose for itself")
	}
	return child, own, nil
}

// ownPlatform is the digest of the index's one image for the agent's platform, the node's. Of
// several, as variants of one architecture, the node's runtime would choose for itself.
func ownPlatform(index []descriptor) (string, error) {
	found := ""
	for _, one := range index {
		if one.Platform.OS != "linux" || one.Platform.Architecture != runtime.GOARCH || one.Digest == found {
			continue
		}
		if found != "" {
			return "", fmt.Errorf("the index names several images for linux/%s, and which the node would run cannot be told", runtime.GOARCH)
		}
		found = one.Digest
	}
	if found == "" {
		return "", fmt.Errorf("no image for linux/%s: %w", runtime.GOARCH, model.ErrImageMissing)
	}
	return found, nil
}

// document reads the JSON of one digest of named's repository, refused unless it has that digest.
func (p *Pods) document(ctx context.Context, named reference.Named, kind, digest string, into any) error {
	if !imageID.MatchString(digest) {
		return fmt.Errorf("%q is no sha256 digest", digest)
	}
	response, err := p.ask(ctx, http.MethodGet, named, kind+digest)
	if err != nil {
		return err
	}
	if sum := sha256.Sum256(response.body); "sha256:"+hex.EncodeToString(sum[:]) != digest {
		return fmt.Errorf("the registry's answer is not %s", digest)
	}
	return json.Unmarshal(response.body, into)
}
