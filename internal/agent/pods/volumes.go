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
	"path"
	"runtime"
	"slices"
	"strings"

	"github.com/distribution/reference"

	"github.com/govengers/builder/internal/agent/containers"
	"github.com/govengers/builder/internal/model"
)

// kernelPaths are the file systems of a container that no image may lay a volume over: the
// runner reads what the kernel says about its sandbox there.
var kernelPaths = []string{"/sys", "/proc", "/dev"}

// errVolumeInTheWay is an image whose declared volume would cover what the sandbox needs.
var errVolumeInTheWay = errors.New("the image declares a volume the sandbox cannot allow")

// checked is what the lookup of an image's configuration found: the manifest of the agent's
// platform, which the pod is pinned to so that the node runs what was looked at, and the paths
// that image declares volumes at.
type checked struct {
	manifest string
	volumes  []string
}

// checkImageVolumes refuses an image that declares a volume over the kernel's file systems or
// over one of the sandbox's mounts. The node's runtime makes such a volume, writable and filled
// from the image, over whatever the container has there by default. It answers the digest of the
// manifest it judged.
func (p *Pods) checkImageVolumes(ctx context.Context, spec containers.ContainerSpec) (string, error) {
	image, err := p.imageOf(ctx, spec)
	if err != nil {
		return "", fmt.Errorf("read the volumes of image %s: %w", spec.Reference, err)
	}
	protected := slices.Clone(kernelPaths)
	for _, bind := range spec.Mounts {
		protected = append(protected, bind.Target)
	}
	if spec.Tmpfs > 0 {
		protected = append(protected, model.SandboxTmpfsPath)
	}
	for _, volume := range image.volumes {
		for _, kept := range protected {
			if within(volume, kept) || within(kept, volume) {
				return "", fmt.Errorf("%w: %s (at %s)", errVolumeInTheWay, volume, kept)
			}
		}
	}
	return image.manifest, nil
}

// within says whether inner is outer or lies below it.
func within(inner, outer string) bool {
	inner, outer = unlinked(inner), unlinked(outer)
	return inner == outer || strings.HasPrefix(inner, strings.TrimSuffix(outer, "/")+"/")
}

// linked are the symbolic links nearly every distribution's images carry, which the node follows
// when it mounts. Another link in an image cannot be known before it runs.
var linked = map[string]string{"/var/run": "/run", "/var/lock": "/run/lock"}

// unlinked is the path, cleaned and absolute, with a well-known link in it followed.
func unlinked(value string) string {
	value = path.Clean("/" + value)
	for link, target := range linked {
		if rest, found := strings.CutPrefix(value, link); found && (rest == "" || rest[0] == '/') {
			return target + rest
		}
	}
	return value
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
	}
	if err := p.document(ctx, named, "blobs/", read.Config.Digest, &configured); err != nil {
		return checked{}, err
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
