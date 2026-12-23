package hostshare

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/process"
)

// basePin is the store's own pin, of the last commit fetched of a project (B146): a fetch offers it
// to the source as what it has, so only a difference comes over, and a later run of that commit
// finds it here. No caller's pin has this name, and no sweep takes it.
const basePin = "base"

// checkCallersPin is checkPin for a pin a caller names.
func checkCallersPin(pin string, commits []string) error {
	if pin == basePin {
		return fmt.Errorf("hostshare: %q is no pin of a caller", pin)
	}
	return checkPin(pin, commits)
}

// pinSet is a store's pins: the commits of each.
type pinSet map[string][]string

// without answers the commits no pin names: a commit a ref names is complete in the store, git
// writes a fetch's refs only once its objects are.
func (p pinSet) without(commits []string) []string {
	named := map[string]bool{}
	for _, pinned := range p {
		for _, commit := range pinned {
			named[commit] = true
		}
	}
	var missing []string
	for _, commit := range commits {
		if !named[commit] {
			missing = append(missing, commit)
		}
	}
	return missing
}

// pins reads the store's refs below refs/pins/.
func (s *Store) pins(ctx context.Context, store string) (pinSet, error) {
	refs, err := s.git(ctx, store, "for-each-ref", "--format=%(refname)", "refs/pins/")
	if err != nil {
		return nil, fmt.Errorf("hostshare: list the pins of %s: %w", store, err)
	}
	pins := pinSet{}
	for ref := range strings.SplitSeq(strings.TrimSpace(string(refs)), "\n") {
		if pin, commit, found := strings.Cut(strings.TrimPrefix(ref, "refs/pins/"), "/"); found {
			pins[pin] = append(pins[pin], commit)
		}
	}
	return pins, nil
}

// pinLocally pins under holder those commits the fetch did not (fetched it did), makes the last of
// the commits the base and deletes the refs of pins no caller holds any more, all in one
// transaction. The caller holds the store's turn.
func (s *Store) pinLocally(ctx context.Context, store string, holder reader, commits, fetched []string) error {
	owned, err := s.ownStore(ctx, store)
	if err != nil {
		return err
	}
	defer func() { _ = owned.Close() }() // its git processes are this call's and ended
	pins, err := s.pins(ctx, store)
	if err != nil {
		return err
	}
	var changes strings.Builder
	for other, held := range pins {
		if other != basePin && other != holder.pin && !s.reads(holder.project, other) {
			deletePin(&changes, other, held)
		}
	}
	for _, commit := range commits {
		if !slices.Contains(fetched, commit) {
			changes.WriteString("update refs/pins/" + holder.pin + "/" + commit + " " + commit + "\n")
		}
	}
	newest := commits[len(commits)-1]
	if !slices.Equal(pins[basePin], []string{newest}) {
		for _, old := range pins[basePin] {
			if old != newest {
				changes.WriteString("delete refs/pins/" + basePin + "/" + old + "\n")
			}
		}
		changes.WriteString("update refs/pins/" + basePin + "/" + newest + " " + newest + "\n")
	}
	return s.updateRefs(ctx, store, owned, changes.String())
}

// updateRefs runs one `update-ref --stdin` of changes, none when empty. It inherits the store's
// lock (owned): should the agent die while it runs, a new owner waits until it ended, so it never
// changes a pin a later fetch wrote.
func (s *Store) updateRefs(ctx context.Context, store string, owned *os.File, changes string) error {
	if changes == "" {
		return nil
	}
	command := exec.CommandContext(ctx, s.options.Git, append(baseArguments(), "--git-dir="+store, "update-ref", "--stdin")...) //nolint:gosec // G204: the store's own executable and arguments
	command.Env = s.environment()
	command.Stdin = strings.NewReader(changes)
	command.ExtraFiles = []*os.File{owned}
	command.WaitDelay = waitDelay
	var output bytes.Buffer
	command.Stdout, command.Stderr = &output, &output
	group := &process.Group{}
	group.Starts(command) // ctx's end kills its whole group
	if err := process.RunInGroup(command, group); err != nil {
		if ctx.Err() != nil {
			err = fmt.Errorf("%w: %w", ctx.Err(), err)
		}
		return fmt.Errorf("hostshare: update the pins of %s: %w: %s", store, err, strings.TrimSpace(output.String()))
	}
	return nil
}

// deletePin writes the deletion of every ref of the pin into changes.
func deletePin(changes *strings.Builder, pin string, commits []string) {
	for _, commit := range commits {
		changes.WriteString("delete refs/pins/" + pin + "/" + commit + "\n")
	}
}

// Unpin implements Objects: the pin reads no store any more. It touches the memory alone.
func (s *Store) Unpin(project uuid.UUID, pin string) {
	s.readersMutex.Lock()
	defer s.readersMutex.Unlock()
	delete(s.readers, reader{project, pin})
}

// RemoveUnread implements Objects: it runs no git and waits for no fetch.
func (s *Store) RemoveUnread(ctx context.Context) error {
	found, err := s.generations()
	if err != nil {
		return err
	}
	var failures []error
	for project := range found {
		failures = append(failures, s.retireUnread(ctx, project))
	}
	return errors.Join(failures...)
}

// UnpinAllBut implements Objects, at the agent's start, when no caller is alive: every generation
// of every project goes but a newest one git can read, and of its pins every one but the base that
// keep does not keep.
func (s *Store) UnpinAllBut(ctx context.Context, keep func(pin string) bool) error {
	found, err := s.generations()
	if err != nil {
		return err
	}
	failures := []error{s.removeReplaced(ctx)}
	for project, numbers := range found {
		release, err := s.admit(ctx, project)
		if err != nil {
			return fmt.Errorf("hostshare: wait for a fetch of %s: %w", project, err)
		}
		for index, number := range numbers {
			failures = append(failures, s.sweep(ctx, s.generation(project, number), index == len(numbers)-1, keep))
		}
		release()
	}
	return errors.Join(failures...)
}

// sweep is UnpinAllBut on one generation, its ownership before it lists or removes it, so what a
// git of a killed agent still writes is seen.
func (s *Store) sweep(ctx context.Context, store string, newest bool, keep func(pin string) bool) error {
	owned, err := takeStore(ctx, store)
	if err != nil {
		return err
	}
	defer func() { _ = owned.Close() }() // its git processes are this call's and ended
	if !newest {
		return s.retire(ctx, store)
	}
	// A git of a killed agent may have added packs since Load: counted now that none runs.
	if _, err := s.account(store); err != nil {
		wideevent.FromContext(ctx).Err("store.size_error", err)
	}
	var pins pinSet
	if err = removeStaleLocks(store); err == nil {
		pins, err = s.pins(ctx, store)
	}
	switch {
	case err == nil:
	case ctx.Err() != nil:
		return err
	default:
		wideevent.FromContext(ctx).Err("store.broken", err)
		return s.retire(ctx, store)
	}
	var deletions strings.Builder
	for pin, commits := range pins {
		if pin != basePin && !keep(pin) {
			deletePin(&deletions, pin, commits)
		}
	}
	return s.updateRefs(ctx, store, owned, deletions.String())
}
