package execute

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/govengers/builder/internal/model"
)

// CgroupReader reads a sandbox's cgroup: Cgroups in production.
type CgroupReader interface {
	Path(containerID string) string
	Processes(containerID string) (int, error)
	OOMKills(containerID string) (int64, error)
	Load(containerID string) model.Load
}

// Cgroups reads a sandbox's cgroup through the host's /sys/fs/cgroup mounted read-only into the
// agent (B88): with the runtime's systemd cgroup driver its scope is
// <Root>/system.slice/docker-<the container's full id>.scope.
type Cgroups struct {
	Root string
}

// Path is the scope of the container's cgroup.
func (c Cgroups) Path(containerID string) string {
	return filepath.Join(c.Root, "system.slice", "docker-"+containerID+".scope")
}

// ErrCgroupGone is a read of a cgroup that is gone: its container ended (B88's second kill).
var ErrCgroupGone = errors.New("the sandbox's cgroup is gone")

// Processes counts the entries of the cgroup's cgroup.procs: the agent keeps its own pid
// namespace, so it counts and matches no pid (a process it cannot see reads 0).
func (c Cgroups) Processes(containerID string) (int, error) {
	data, err := c.read(containerID, "cgroup.procs")
	if err != nil {
		return 0, err
	}
	count := 0
	for line := range strings.Lines(string(data)) {
		if strings.TrimSpace(line) != "" {
			count++
		}
	}
	return count, nil
}

// OOMKills reads oom_kill of the cgroup's memory.events: the kills of its whole life (B88).
func (c Cgroups) OOMKills(containerID string) (int64, error) {
	data, err := c.read(containerID, "memory.events")
	if err != nil {
		return 0, err
	}
	scanner := bufio.NewScanner(bytes.NewReader(data))
	for scanner.Scan() {
		name, value, found := strings.Cut(scanner.Text(), " ")
		if found && name == "oom_kill" {
			kills, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
			if err != nil {
				return 0, fmt.Errorf("memory.events of %s: oom_kill %q: %w", containerID, value, err)
			}
			return kills, nil
		}
	}
	return 0, fmt.Errorf("memory.events of %s has no oom_kill", containerID)
}

// read reads a file of the container's cgroup; a cgroup that is gone is ErrCgroupGone.
func (c Cgroups) read(containerID, name string) ([]byte, error) {
	data, err := os.ReadFile(filepath.Join(c.Path(containerID), name)) //nolint:gosec // G304: the host's cgroup tree, read-only
	if err == nil {
		return data, nil
	}
	if errors.Is(err, os.ErrNotExist) {
		if _, statErr := os.Stat(c.Path(containerID)); errors.Is(statErr, os.ErrNotExist) {
			return nil, fmt.Errorf("%s of %s: %w", name, containerID, ErrCgroupGone)
		}
	}
	return nil, fmt.Errorf("read %s of %s: %w", name, containerID, err)
}
