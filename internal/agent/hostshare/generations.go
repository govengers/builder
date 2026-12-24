package hostshare

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
)

// A project's store is one bare repository, <project>.git, until it has to be left while callers'
// pins read it: then a new, empty one, <project>.<n>.git, takes every later fetch, and the old one
// stays for its readers until their last pin is gone. Each such directory is a generation; nothing
// is shared between them, so removing one takes nothing from another (B146). Which generation a
// caller reads is kept in memory alone: after an agent's end no caller is alive, and its start
// leaves at most the newest.

// generation is the directory of the project's n-th store.
func (s *Store) generation(project uuid.UUID, number int) string {
	name := project.String()
	if number > 0 {
		name += "." + strconv.Itoa(number)
	}
	return filepath.Join(s.stores(), name+".git")
}

// stores is the directory of every project's generations.
func (s *Store) stores() string { return filepath.Join(s.options.DataDirectory, "agent", "git") }

// parseGeneration reads a generation's directory name; false for any other entry, a store being
// made or removed among them.
func parseGeneration(name string) (uuid.UUID, int, bool) {
	stem, found := strings.CutSuffix(name, ".git")
	if !found {
		return uuid.Nil, 0, false
	}
	id, text, numbered := strings.Cut(stem, ".")
	project, err := uuid.Parse(id)
	if err != nil || project.String() != id {
		return uuid.Nil, 0, false
	}
	if !numbered {
		return project, 0, true
	}
	number, err := strconv.Atoi(text)
	return project, number, err == nil && number > 0 && strconv.Itoa(number) == text
}

// generations are every project's generations' numbers, ascending.
func (s *Store) generations() (map[uuid.UUID][]int, error) {
	entries, err := os.ReadDir(s.stores())
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("hostshare: list the stores: %w", err)
	}
	found := map[uuid.UUID][]int{}
	for _, entry := range entries {
		if project, number, is := parseGeneration(entry.Name()); is && entry.IsDir() {
			found[project] = append(found[project], number)
		}
	}
	for _, numbers := range found {
		slices.Sort(numbers)
	}
	return found, nil
}

// reader is one caller's pin.
type reader struct {
	project uuid.UUID
	pin     string
}

// current is the generation that takes the project's fetches, and whether it exists yet.
func (s *Store) current(project uuid.UUID) (string, bool, error) {
	found, err := s.generations()
	if err != nil {
		return "", false, err
	}
	numbers := found[project]
	if len(numbers) == 0 {
		return s.generation(project, 0), false, nil
	}
	return s.generation(project, numbers[len(numbers)-1]), true, nil
}

// Source is the store to read the pin's objects from: the one its last fetch pinned them in, which
// stays while the pin does.
func (s *Store) Source(_ context.Context, project uuid.UUID, pin string) (string, error) {
	s.readersMutex.Lock()
	directory, reads := s.readers[reader{project, pin}]
	s.readersMutex.Unlock()
	if reads {
		return directory, nil
	}
	directory, _, err := s.current(project)
	return directory, err
}

// reads says whether a caller holds the pin.
func (s *Store) reads(project uuid.UUID, pin string) bool {
	s.readersMutex.Lock()
	defer s.readersMutex.Unlock()
	_, reads := s.readers[reader{project, pin}]
	return reads
}

// isRead says whether a caller's pin reads the generation.
func (s *Store) isRead(directory string) bool {
	s.readersMutex.Lock()
	defer s.readersMutex.Unlock()
	for _, read := range s.readers {
		if read == directory {
			return true
		}
	}
	return false
}

// handover is why a project's store was left for a new one.
type handover string

const (
	outgrownStore handover = "outgrown"
	brokenStore   handover = "broken"
)

// handOver gives the project an empty generation after its newest, in the object format of commit,
// and counts why. The old one is not looked at: it may be past reading. The caller holds the project's turn.
func (s *Store) handOver(ctx context.Context, project uuid.UUID, commit string, why handover) (string, error) {
	found, err := s.generations()
	if err != nil {
		return "", err
	}
	number := 0
	if numbers := found[project]; len(numbers) > 0 {
		number = numbers[len(numbers)-1] + 1
	}
	next := s.generation(project, number)
	if err := s.makeStore(ctx, project, next, commit); err != nil {
		return "", err
	}
	s.handovers.WithLabelValues(string(why)).Inc()
	wideevent.FromContext(ctx).String("store.handover", string(why))
	return next, nil
}

// retireUnread removes every generation of the project but the newest that no caller's pin reads,
// and tries again what an earlier removal left. It answers the generations it could not take out of
// their names, and those whose removal failed just now.
func (s *Store) retireUnread(ctx context.Context, project uuid.UUID) error {
	// What is left of an earlier removal was answered when it failed, and the start says it again:
	// here it fails no release, its own project's or another's.
	_ = s.removeReplaced(ctx)
	unread, failures, err := s.setUnreadAside(project)
	if err != nil {
		return err
	}
	for _, aside := range unread {
		failures = append(failures, s.removeStore(ctx, aside))
	}
	return errors.Join(failures...)
}

// setUnreadAside takes every generation of the project but the newest that no caller's pin reads
// out of its name and answers where they are now.
func (s *Store) setUnreadAside(project uuid.UUID) (aside []string, failures []error, err error) {
	s.retiring.Lock()
	defer s.retiring.Unlock()
	found, err := s.generations()
	if err != nil {
		return nil, nil, err
	}
	numbers := found[project]
	for _, number := range numbers[:max(0, len(numbers)-1)] {
		if directory := s.generation(project, number); !s.isRead(directory) {
			s.beforeAside()
			moved, err := s.setAside(directory)
			failures = append(failures, err)
			if moved != "" {
				aside = append(aside, moved)
			}
		}
	}
	return aside, failures, nil
}

// retire takes a generation nobody reads out of its name and removes it; a removal that does not
// finish leaves it under its other name (replacedPrefix), counted until it is gone. One already
// gone is no failure.
func (s *Store) retire(ctx context.Context, directory string) error {
	aside, err := s.setAside(directory)
	if err != nil || aside == "" {
		return err
	}
	return s.removeStore(ctx, aside)
}

// setAside takes a generation out of its name and answers its other one, empty for one that is gone.
func (s *Store) setAside(directory string) (string, error) {
	aside := filepath.Join(s.stores(), replacedPrefix+uuid.NewString())
	if err := os.Rename(directory, aside); errors.Is(err, fs.ErrNotExist) {
		return "", nil
	} else if err != nil {
		return "", fmt.Errorf("hostshare: retire a store: %w", err)
	}
	s.moveAccount(directory, aside)
	return aside, nil
}

// removeStore removes a replaced store and then takes it out of the totals.
func (s *Store) removeStore(ctx context.Context, aside string) error {
	if err := os.RemoveAll(aside); err != nil {
		return fmt.Errorf("hostshare: remove a replaced store: %w", err)
	}
	if size := s.forget(aside); size.packs > 0 {
		wideevent.FromContext(ctx).Int64("store.replaced_bytes", size.bytes).Int("store.replaced_packs", size.packs)
	}
	return nil
}

// removeReplaced removes the replaced stores a removal did not finish, until ctx ends.
func (s *Store) removeReplaced(ctx context.Context) error {
	aside, err := entriesNamed(s.stores(), replacedPrefix, "")
	if err != nil {
		return err
	}
	var failures []error
	for _, directory := range aside {
		if err := ctx.Err(); err != nil {
			return errors.Join(append(failures, err)...)
		}
		failures = append(failures, s.removeStore(ctx, directory))
	}
	return errors.Join(failures...)
}
