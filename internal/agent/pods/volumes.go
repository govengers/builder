package pods

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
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

// checkImageVolumes refuses an image that declares a volume over the kernel's file systems or
// over one of the sandbox's mounts. The node's runtime makes such a volume, writable and filled
// from the image, over whatever the container has there by default.
func (p *Pods) checkImageVolumes(ctx context.Context, spec containers.ContainerSpec) error {
	declared, err := p.imageVolumes(ctx, spec)
	if err != nil {
		return fmt.Errorf("read the volumes of image %s: %w", spec.Reference, err)
	}
	protected := slices.Clone(kernelPaths)
	for _, bind := range spec.Mounts {
		protected = append(protected, bind.Target)
	}
	if spec.Tmpfs > 0 {
		protected = append(protected, model.SandboxTmpfsPath)
	}
	for _, volume := range declared {
		for _, kept := range protected {
			if within(volume, kept) || within(kept, volume) {
				return fmt.Errorf("%w: %s (at %s)", errVolumeInTheWay, volume, kept)
			}
		}
	}
	return nil
}

// within says whether inner is outer or lies below it.
func within(inner, outer string) bool {
	inner, outer = path.Clean("/"+inner), path.Clean("/"+outer)
	return inner == outer || strings.HasPrefix(inner, strings.TrimSuffix(outer, "/")+"/")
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

// imageVolumes are the paths the image's configuration declares volumes at, read from the
// registry once per digest.
func (p *Pods) imageVolumes(ctx context.Context, spec containers.ContainerSpec) ([]string, error) {
	if known, found := p.volumes.Load(spec.Image); found {
		return known.([]string), nil //nolint:forcetypeassert // the map holds nothing else
	}
	named, err := registryReference(spec.Reference)
	if err != nil {
		return nil, err
	}
	var read manifest
	if err := p.document(ctx, named, "manifests/", spec.Image, &read); err != nil {
		return nil, err
	}
	if read.Config == nil { // an index: the node takes the manifest of its own platform, the agent's
		found := slices.IndexFunc(read.Manifests, func(one descriptor) bool {
			return one.Platform.OS == "linux" && one.Platform.Architecture == runtime.GOARCH
		})
		if found < 0 {
			return nil, fmt.Errorf("no image for linux/%s: %w", runtime.GOARCH, model.ErrImageMissing)
		}
		platform := read.Manifests[found].Digest
		read = manifest{}
		if err := p.document(ctx, named, "manifests/", platform, &read); err != nil {
			return nil, err
		}
	}
	if read.Config == nil {
		return nil, errors.New("the manifest names no configuration")
	}
	var configured struct {
		Config struct {
			Volumes map[string]struct{} `json:"Volumes"`
		} `json:"config"`
	}
	if err := p.document(ctx, named, "blobs/", read.Config.Digest, &configured); err != nil {
		return nil, err
	}
	declared := []string{}
	for volume := range configured.Config.Volumes {
		declared = append(declared, volume)
	}
	slices.Sort(declared)
	p.volumes.Store(spec.Image, declared)
	return declared, nil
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
