package hostshare

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"github.com/google/uuid"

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

// anyOfACallerBut says whether a caller's pin besides own reads the store; the base is none.
func (p pinSet) anyOfACallerBut(own string) bool {
	for pin := range p {
		if pin != basePin && pin != own {
			return true
		}
	}
	return false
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

// pinLocally pins under pin those commits the fetch did not (fetched it did), and makes the last of
// the commits the base, all in one transaction. The caller holds the store's turn.
func (s *Store) pinLocally(ctx context.Context, project uuid.UUID, pin string, commits, fetched []string) error {
	owned, err := s.ownStore(ctx, project)
	if err != nil {
		return err
	}
	defer func() { _ = owned.Close() }() // its git processes are this call's and ended
	store := s.GitDirectory(project)
	pins, err := s.pins(ctx, store)
	if err != nil {
		return err
	}
	var changes strings.Builder
	for _, commit := range commits {
		if !slices.Contains(fetched, commit) {
			changes.WriteString("update refs/pins/" + pin + "/" + commit + " " + commit + "\n")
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

// Unpin implements Objects: one `update-ref --stdin` deletes every ref of the pin.
func (s *Store) Unpin(ctx context.Context, project uuid.UUID, pin string) error {
	if err := checkCallersPin(pin, nil); err != nil {
		return err
	}
	return s.unpin(ctx, project, func(name string) bool { return name == pin })
}

// unpin deletes the refs of the project's pins that takes names. It takes the store's turn as a
// fetch does, so it never races a fetch writing refs of the same pin, and its ownership before it
// lists, so a pin a git of a killed agent still writes is listed too.
func (s *Store) unpin(ctx context.Context, project uuid.UUID, takes func(pin string) bool) error {
	release, err := s.admit(ctx, project)
	if err != nil {
		return fmt.Errorf("hostshare: wait for a fetch of %s: %w", project, err)
	}
	defer release() // held across the listing and the deletion
	store := s.GitDirectory(project)
	if _, err := os.Stat(store); errors.Is(err, os.ErrNotExist) {
		return nil // nothing was fetched, nothing is pinned
	}
	owned, err := s.ownStore(ctx, project)
	if err != nil {
		return err
	}
	defer func() { _ = owned.Close() }() // its git processes are this call's and ended
	pins, err := s.pins(ctx, store)
	if err != nil {
		return err
	}
	var deletions strings.Builder
	for pin, commits := range pins {
		if !takes(pin) {
			continue
		}
		for _, commit := range commits {
			deletions.WriteString("delete refs/pins/" + pin + "/" + commit + "\n")
		}
	}
	return s.updateRefs(ctx, store, owned, deletions.String())
}

// UnpinAllBut implements Objects: every store below `<data>/agent/git/`, every pin of it but the
// base that keep does not keep.
func (s *Store) UnpinAllBut(ctx context.Context, keep func(pin string) bool) error {
	root := filepath.Dir(s.GitDirectory(uuid.Nil))
	entries, err := os.ReadDir(root)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("hostshare: list the stores: %w", err)
	}
	var errs []error
	for _, entry := range entries {
		project, parseErr := uuid.Parse(strings.TrimSuffix(entry.Name(), ".git"))
		if !entry.IsDir() || !strings.HasSuffix(entry.Name(), ".git") || parseErr != nil {
			continue // a store being created or replaced, or none of the agent's
		}
		errs = append(errs, s.unpin(ctx, project, func(pin string) bool { return pin != basePin && !keep(pin) }))
	}
	return errors.Join(errs...)
}
