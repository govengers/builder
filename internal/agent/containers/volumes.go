package containers

import (
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"

	"github.com/govengers/builder/internal/model"
)

// kernelPaths are the file systems of a container that no image may lay a volume over: the
// runner reads what the kernel says about its sandbox there.
var kernelPaths = []string{"/sys", "/proc", "/dev"}

// ErrVolumeInTheWay is an image whose declared volume would cover what the sandbox needs.
var ErrVolumeInTheWay = errors.New("the image declares a volume the sandbox cannot allow")

// CheckImageVolumes refuses the volumes an image declares when one of them overlaps the kernel's
// file systems or one of the sandbox's mounts. A container runtime makes such a volume, writable
// and filled from the image, over or under whatever the sandbox has there.
func CheckImageVolumes(declared []string, spec ContainerSpec) error {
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
				return fmt.Errorf("%w: %s (at %s)", ErrVolumeInTheWay, volume, kept)
			}
		}
	}
	return nil
}

// within says whether inner is outer or lies below it.
func within(inner, outer string) bool {
	inner, outer = unlinked(inner), unlinked(outer)
	return inner == outer || strings.HasPrefix(inner, strings.TrimSuffix(outer, "/")+"/")
}

// linked are the symbolic links nearly every distribution's images carry, which a container
// runtime follows when it mounts. Another link in an image cannot be known before it runs.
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
