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

// makeStore makes the store at directory, which is none yet, in the server repository's object
// format, which commit is one of: made in a directory of its own and renamed into place, so a store
// is whole or absent. The caller holds the project's turn.
func (s *Store) makeStore(ctx context.Context, project uuid.UUID, directory, commit string) error {
	format, err := s.source.Format(ctx, project, commit)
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

// ownStore takes the store's ownership (takeStore) and clears what a killed process left.
func (s *Store) ownStore(ctx context.Context, directory string) (*os.File, error) {
	owned, err := takeStore(ctx, directory)
	if err != nil {
		return nil, err
	}
	if err := removeStaleLocks(directory); err != nil {
		_ = owned.Close()
		return nil, err
	}
	return owned, nil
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

// account answers a store's size after a fetch: read whole at Load or at the store's first fetch,
// then by its packs directory's new files alone (each fetch writes one pack, B92), stat'ing only
// those. The caller holds the project's turn. The stores' totals are the gauges.
func (s *Store) account(directory string) (account, error) {
	s.accountsMutex.Lock()
	defer s.accountsMutex.Unlock()
	current, found := s.accounts[directory]
	if !found {
		read, err := readWhole(directory)
		if err != nil {
			return account{}, err
		}
		s.keep(directory, read)
		return *read, nil
	}
	entries, err := os.ReadDir(filepath.Join(directory, "objects", "pack"))
	if err != nil {
		return account{}, err
	}
	for _, entry := range entries {
		if current.known[entry.Name()] || !entry.Type().IsRegular() || strings.HasPrefix(entry.Name(), "tmp_") {
			continue
		}
		information, err := entry.Info()
		if err != nil {
			return account{}, err
		}
		current.known[entry.Name()] = true
		current.bytes += information.Size()
		s.bytes.Add(float64(information.Size()))
		if strings.HasSuffix(entry.Name(), ".pack") {
			current.packs++
			s.packs.Inc()
		}
	}
	return *current, nil
}

// keep takes a store read whole into the accounts and the totals. The caller holds the mutex.
func (s *Store) keep(directory string, read *account) {
	s.accounts[directory] = read
	s.bytes.Add(float64(read.bytes))
	s.packs.Add(float64(read.packs))
}

// readAll reads every generation of every store once, at Load: the gauges are their totals from the
// agent's start, not only those fetched since. A generation that cannot be read is left out: it
// fails no start.
func (s *Store) readAll() error {
	found, err := s.generations()
	if err != nil {
		return err
	}
	directories, err := entriesNamed(s.stores(), replacedPrefix, "") // those still to be removed count too
	if err != nil {
		return err
	}
	for project, numbers := range found {
		for _, n := range numbers {
			directories = append(directories, s.generation(project, n))
		}
	}
	s.accountsMutex.Lock()
	defer s.accountsMutex.Unlock()
	for _, directory := range directories {
		if read, err := readWhole(directory); err == nil { // else the start's sweep or its next fetch leaves it
			s.keep(directory, read)
		}
	}
	return nil
}

// readWhole reads the size of every file of the store's objects once.
func readWhole(directory string) (*account, error) {
	read := &account{known: map[string]bool{}}
	packs := filepath.Join(directory, "objects", "pack")
	err := filepath.WalkDir(filepath.Join(directory, "objects"), func(path string, entry fs.DirEntry, err error) error {
		if err != nil || !entry.Type().IsRegular() || strings.HasPrefix(entry.Name(), "tmp_") {
			return err
		}
		information, err := entry.Info()
		if err != nil {
			return err
		}
		read.bytes += information.Size()
		if filepath.Dir(path) == packs {
			read.known[entry.Name()] = true
			if strings.HasSuffix(path, ".pack") {
				read.packs++
			}
		}
		return nil
	})
	return read, err
}

// staleLocks are the lock files git takes in a bare store that fetches and deletes refs. The
// store's turn admits one git process at a time and one agent owns the data directory (B82), so a
// lock present at the start of a turn was left by a process that died (a canceled or timed out
// fetch) and would fail every later one.
var staleLocks = []string{
	"shallow.lock", "HEAD.lock", "config.lock", "packed-refs.lock",
	filepath.Join("objects", "info", "packs.lock"), filepath.Join("objects", "info", "alternates.lock"),
	filepath.Join("objects", "info", "commit-graph.lock"),
}

// removeStaleLocks removes what a fetch killed mid-way left: the lock files of staleLocks, every
// *.lock below refs/, and the temporary packs objects/pack/tmp_* (up to a pack's size each). The
// caller owns the store (takeStore), so no git process of an earlier fetch still runs in it.
func removeStaleLocks(store string) error {
	stale := make([]string, 0, len(staleLocks))
	for _, name := range staleLocks {
		stale = append(stale, filepath.Join(store, name))
	}
	temporaries, err := entriesNamed(filepath.Join(store, "objects", "pack"), "tmp_", "")
	if err != nil {
		return fmt.Errorf("hostshare: list the temporary packs of %s: %w", store, err)
	}
	failures := []error{removeEach(append(stale, temporaries...)), removeRefLocks(store)}
	if err := errors.Join(failures...); err != nil {
		return fmt.Errorf("hostshare: remove the stale locks of %s: %w", store, err)
	}
	return nil
}

// entriesNamed answers the paths of directory's entries named with the prefix and the suffix, none
// without a directory. No glob: the directory's own path may hold a pattern's characters.
func entriesNamed(directory, prefix, suffix string) ([]string, error) {
	entries, err := os.ReadDir(directory)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var paths []string
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), prefix) && strings.HasSuffix(entry.Name(), suffix) {
			paths = append(paths, filepath.Join(directory, entry.Name()))
		}
	}
	return paths, nil
}

// removeEach removes every path that exists.
func removeEach(paths []string) error {
	var failures []error
	for _, path := range paths {
		if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}

// removeRefLocks removes every *.lock below the store's refs/, through os.Root.
func removeRefLocks(store string) error {
	root, err := os.OpenRoot(store)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }() // read and removals done
	var failures []error
	err = fs.WalkDir(root.FS(), "refs", func(path string, entry fs.DirEntry, err error) error {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if entry.Type().IsRegular() && strings.HasSuffix(entry.Name(), ".lock") {
			if err := root.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
				failures = append(failures, err)
			}
		}
		return nil
	})
	return errors.Join(append(failures, err)...)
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
