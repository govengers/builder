package hostshare

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"

	"github.com/google/uuid"
)

// storeConfiguration is the whole configuration of a store: no git process collects, repacks or
// writes a commit graph behind the pins (a prune is W9b's, under an exclusivity of its own), and
// every fetch keeps its objects as one pack, so the store's size is a handful of files to read.
const storeConfiguration = `[core]
	repositoryformatversion = %d
	bare = true
[gc]
	auto = 0
[maintenance]
	auto = false
[fetch]
	writeCommitGraph = false
	unpackLimit = 1
%s`

// ensureStore creates the project's store unless it exists, in the server repository's object
// format: made in a directory of its own and renamed into place, so a store is whole or absent,
// once per project at a time.
func (s *Store) ensureStore(ctx context.Context, project uuid.UUID) error {
	lock, _ := s.creating.LoadOrStore(project, &sync.Mutex{})
	creating := lock.(*sync.Mutex) //nolint:forcetypeassert // the map holds only mutexes
	creating.Lock()
	defer creating.Unlock()
	directory := s.GitDirectory(project)
	if _, err := os.Stat(filepath.Join(directory, "config")); err == nil {
		return nil
	} else if !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("hostshare: read the store of %s: %w", project, err)
	}
	format, err := s.objectFormat(ctx, project)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(directory), 0o750); err != nil {
		return fmt.Errorf("hostshare: create the stores' directory: %w", err)
	}
	staged, err := os.MkdirTemp(filepath.Dir(directory), "."+project.String()+"-")
	if err != nil {
		return fmt.Errorf("hostshare: stage the store of %s: %w", project, err)
	}
	defer func() { _ = os.RemoveAll(staged) }() // renamed away on success
	if _, err := s.git(ctx, "", "init", "--quiet", "--bare", "--template=", "--object-format="+format, staged); err != nil {
		return fmt.Errorf("hostshare: create the store of %s: %w", project, err)
	}
	version, extensions := 0, ""
	if format == "sha256" {
		version, extensions = 1, "[extensions]\n\tobjectformat = sha256\n"
	}
	if err := os.WriteFile(filepath.Join(staged, "config"), fmt.Appendf(nil, storeConfiguration, version, extensions), 0o600); err != nil {
		return fmt.Errorf("hostshare: configure the store of %s: %w", project, err)
	}
	if err := os.Rename(staged, directory); err != nil {
		return fmt.Errorf("hostshare: publish the store of %s: %w", project, err)
	}
	return nil
}

// objectFormat is the object format of the server's repository of the project.
func (s *Store) objectFormat(ctx context.Context, project uuid.UUID) (string, error) {
	repository := s.serverRepository(project)
	if _, err := os.Stat(filepath.Join(repository, "HEAD")); errors.Is(err, fs.ErrNotExist) {
		return "", fmt.Errorf("%w: %s", ErrNoRepository, project)
	} else if err != nil {
		return "", fmt.Errorf("hostshare: read the server's repository of %s: %w", project, err)
	}
	output, err := s.git(ctx, repository, "rev-parse", "--show-object-format")
	if err != nil {
		return "", fmt.Errorf("hostshare: read the object format of %s: %w", project, err)
	}
	return strings.TrimSpace(string(output)), nil
}

// git runs one short git process on gitDirectory (none: no repository) with the isolated
// environment.
func (s *Store) git(ctx context.Context, gitDirectory string, arguments ...string) ([]byte, error) {
	if gitDirectory != "" {
		arguments = append([]string{"--git-dir=" + gitDirectory}, arguments...)
	}
	command := exec.CommandContext(ctx, s.options.Git, append(baseArguments(), arguments...)...) //nolint:gosec // G204: the executable is the store's own; the arguments are built here
	command.Env = s.environment()
	var stderr bytes.Buffer
	command.Stderr = &limitedBuffer{buffer: &stderr, limit: stderrLimit}
	output, err := command.Output()
	if err != nil {
		return nil, fmt.Errorf("git %s: %w: %s", arguments[len(arguments)-1], err, strings.TrimSpace(stderr.String()))
	}
	return output, nil
}

// baseArguments keep every configuration a host or a repository could bring away from git.
func baseArguments() []string {
	return []string{"-c", "core.hooksPath=" + os.DevNull, "-c", "gc.auto=0", "-c", "maintenance.auto=false", "-c", "submodule.recurse=false"}
}

// environment is built from nothing: the path, an empty home, the C locale, no system or global
// configuration and no prompts. No setting of the agent reaches a git process.
func (s *Store) environment() []string {
	return []string{
		"PATH=" + os.Getenv("PATH"), "HOME=" + s.options.Home, "XDG_CONFIG_HOME=" + filepath.Join(s.options.Home, ".config"), "LANG=C", "TZ=UTC",
		"GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=" + os.DevNull, "GIT_TERMINAL_PROMPT=0",
	}
}

// size is the bytes of the store's objects and the number of its packs.
func (s *Store) size(project uuid.UUID) (int64, int, error) {
	var total int64
	packs := 0
	err := filepath.WalkDir(filepath.Join(s.GitDirectory(project), "objects"), func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.Type().IsRegular() {
			return nil
		}
		if strings.HasSuffix(path, ".pack") {
			packs++
		}
		information, err := entry.Info()
		if err != nil {
			return err
		}
		total += information.Size()
		return nil
	})
	return total, packs, err
}

// stderrLimit bounds what a git process's standard error keeps: enough to classify its failure.
const stderrLimit = 64 << 10

// limitedBuffer keeps the first limit bytes written to it and drops the rest.
type limitedBuffer struct {
	buffer *bytes.Buffer
	limit  int
}

func (l *limitedBuffer) Write(data []byte) (int, error) {
	if room := l.limit - l.buffer.Len(); room > 0 {
		l.buffer.Write(data[:min(room, len(data))])
	}
	return len(data), nil
}
