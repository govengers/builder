package hostshare

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/process"
)

// waitDelay bounds how long a fetch's end waits for its output once its process group was killed.
const waitDelay = 5 * time.Second

// Fetch implements Objects (B80 (1), B92, B117 (6)): it creates the store once, owns it (takeStore),
// opens the source, and starts one `git fetch` at depth 1 of the commits from it, writing
// refs/pins/<pin>/<commit> in the same process, under a timeout process of its own that kills it
// after Options.Timeout. The descriptors of the store's lock and of what the source holds go to
// that process group and the agent closes its own right after the start, so a hold ends with the
// fetch. A canceled ctx kills the group and waits for it. A failure the source names itself
// (Remote.Close) is the fetch's, over git's words for it.
func (s *Store) Fetch(ctx context.Context, project uuid.UUID, pin string, commits ...string) (string, error) {
	if err := checkPin(pin, commits); err != nil {
		return "", err
	}
	if len(commits) == 0 {
		return "", errors.New("hostshare: a fetch needs a commit")
	}
	if err := s.ensureStore(ctx, project, commits[0]); err != nil {
		return "", err
	}
	release, err := s.admit(ctx, project)
	if err != nil {
		return "", fmt.Errorf("hostshare: wait for another fetch of %s: %w", project, err)
	}
	defer release()
	if err := s.fetchInto(ctx, project, pin, commits); err != nil {
		return "", fmt.Errorf("hostshare: fetch %d commits of %s for %s: %w", len(commits), project, pin, err)
	}
	s.measure(ctx, project)
	return s.GitDirectory(project), nil
}

// fetchInto owns the store, opens the source and runs the fetch; the caller holds the store's turn.
func (s *Store) fetchInto(ctx context.Context, project uuid.UUID, pin string, commits []string) error {
	store := s.GitDirectory(project)
	owned, err := takeStore(ctx, store)
	if err != nil {
		return err
	}
	if err := s.removeStaleLocks(project); err != nil {
		_ = owned.Close()
		return err
	}
	remote, err := s.source.Open(ctx, project)
	if err != nil {
		_ = owned.Close()
		return err
	}
	arguments := baseArguments()
	for _, entry := range remote.Configuration {
		arguments = append(arguments, "-c", entry)
	}
	arguments = append(arguments, "--git-dir="+store, "fetch", "--quiet", "--no-tags", "--no-write-fetch-head", "--recurse-submodules=no", "--no-auto-gc", "--depth=1", remote.URL)
	for _, commit := range commits {
		arguments = append(arguments, "+"+commit+":refs/pins/"+pin+"/"+commit)
	}
	err = s.runFetch(ctx, append(remote.Held, owned), arguments)
	failed := remote.Close()
	// A commit the server lacks is git's word alone: the server ends that answer by cutting it,
	// which the source names as unreachable.
	if err != nil && failed != nil && ctx.Err() == nil && !errors.Is(err, ErrTimedOut) && !errors.Is(err, ErrCommitMissing) {
		return fmt.Errorf("%w (git: %v)", failed, err) //nolint:errorlint // git's text must not classify what the source named
	}
	if remote.MissingIsFinal && errors.Is(err, ErrCommitMissing) {
		return fmt.Errorf("%w: %w", ErrCommitFinal, err)
	}
	return err
}

// admit waits, until ctx ends, for the project's store to have no fetch running, and answers the
// release of its turn. The wait comes before the server's hold, so no fetch holds the server's lock
// while it waits for another.
func (s *Store) admit(ctx context.Context, project uuid.UUID) (func(), error) {
	turn, _ := s.fetching.LoadOrStore(project, make(chan struct{}, 1))
	slot := turn.(chan struct{}) //nolint:forcetypeassert // the map holds only these channels
	select {
	case slot <- struct{}{}:
		return func() { <-slot }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// runFetch runs the fetch under its supervisor (Supervise, B117 (6)): a process of its own that
// gets the held files (the source's and the store's lock, its descriptors 3 and up) and the read
// end of a pipe as its standard input, starts git in a process group of its own with them and
// kills that group at the deadline or when the agent goes. The agent closes its own copies right
// after the start, so both are held exactly as long as the fetch's processes live; it ends a fetch
// early (ctx) by closing its end of the pipe, never by killing the supervisor, which would leave
// git's group without its keeper. The forking thread is locked until the supervisor ended: the
// supervisor's parent-death signal (Linux) follows that thread, not the agent's process. (Covered
// by reading only: no test ends the forking thread of a fetch.)
func (s *Store) runFetch(ctx context.Context, held []*os.File, arguments []string) error {
	closeHeld := func() error {
		var failures []error
		for _, file := range held {
			failures = append(failures, file.Close())
		}
		return errors.Join(failures...)
	}
	pipes, err := openPipe()
	if err != nil {
		_ = closeHeld()
		return err
	}
	seconds := strconv.Itoa(max(1, int(s.options.Timeout.Seconds())))
	supervision := append(append(slices.Clone(s.options.Supervisor[1:]), "--held", strconv.Itoa(len(held)), "--deadline", seconds, "--", s.options.Git), arguments...)
	command := exec.CommandContext(ctx, s.options.Supervisor[0], supervision...) //nolint:gosec // G204: the agent's own executable and arguments
	command.Env = s.environment()
	command.Stdin = pipes.reader
	command.ExtraFiles = held
	command.Cancel = pipes.writer.Close // the supervisor kills git's group and ends
	command.WaitDelay = waitDelay
	var stderr bytes.Buffer
	command.Stderr = &limitedBuffer{buffer: &stderr, limit: stderrLimit}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	started := command.Start()
	// The supervisor holds the files and the pipe's read end now, the agent no longer.
	closeError := errors.Join(closeHeld(), pipes.reader.Close())
	if started != nil {
		_ = pipes.writer.Close()
		return fmt.Errorf("start the fetch's supervisor: %w", started)
	}
	waited := false
	defer func() {
		if !waited { // a panic below: the supervisor kills git's group and is waited for first
			_ = pipes.writer.Close()
			_ = command.Wait()
		}
	}()
	s.afterStart(command.Process.Pid)
	err = command.Wait()
	waited = true
	_ = pipes.writer.Close() // the supervisor has ended; its stdin's end says nothing more
	if closeError != nil {
		return errors.Join(err, fmt.Errorf("hand the held files to the supervisor: %w", closeError))
	}
	return classify(ctx, command, err, stderr.String())
}

// pipe is an operating system pipe: the supervisor's standard input, whose end tells it the agent
// went.
type pipe struct {
	reader, writer *os.File
}

func openPipe() (pipe, error) {
	reader, writer, err := os.Pipe()
	if err != nil {
		return pipe{}, fmt.Errorf("hostshare: open the supervisor's pipe: %w", err)
	}
	return pipe{reader: reader, writer: writer}, nil
}

// classify names a fetch's failure: the caller's end, the supervisor's deadline, a commit the
// server lacks, or git's own words. A kill of git before the deadline (the kernel's, for memory)
// is git's own end, never a timeout.
func classify(ctx context.Context, command *exec.Cmd, err error, stderr string) error {
	if err == nil {
		return nil
	}
	stderr = strings.TrimSpace(stderr)
	switch {
	case ctx.Err() != nil:
		return fmt.Errorf("%w: %w", ctx.Err(), err)
	case strings.Contains(stderr, "not our ref"), strings.Contains(stderr, "unadvertised object"), strings.Contains(stderr, "couldn't find remote ref"):
		return fmt.Errorf("%w: %s", ErrCommitMissing, stderr)
	case command.ProcessState != nil && command.ProcessState.ExitCode() == supervisorTimedOut:
		return fmt.Errorf("%w: %w", ErrTimedOut, err)
	default:
		return fmt.Errorf("%w: %s", err, stderr)
	}
}

// measure counts the fetch's new pack into the stores' gauges and names the store's own size on
// the caller's wide event: the store gains one pack per fetch and only grows until W9b prunes and
// compacts it (B92).
func (s *Store) measure(ctx context.Context, project uuid.UUID) {
	size, err := s.account(project)
	we := wideevent.FromContext(ctx)
	if err != nil {
		we.Err("store.size_error", err)
		return
	}
	we.Int64("store.bytes", size.bytes).Int("store.packs", size.packs)
}

// Unpin implements Objects: one `update-ref --stdin` deletes every ref of the pin. It takes the
// store's turn as a fetch does, so it never races a fetch writing refs of the same pin.
func (s *Store) Unpin(ctx context.Context, project uuid.UUID, pin string) error {
	if err := checkPin(pin, nil); err != nil {
		return err
	}
	release, err := s.admit(ctx, project)
	if err != nil {
		return fmt.Errorf("hostshare: wait for a fetch of %s: %w", project, err)
	}
	defer release() // held across the listing and the deletion
	store := s.GitDirectory(project)
	if _, err := os.Stat(store); errors.Is(err, os.ErrNotExist) {
		return nil // nothing was fetched, nothing is pinned
	}
	owned, err := takeStore(ctx, store)
	if err != nil {
		return err
	}
	defer func() { _ = owned.Close() }() // its git processes are this call's and ended
	if err := s.removeStaleLocks(project); err != nil {
		return err
	}
	refs, err := s.git(ctx, store, "for-each-ref", "--format=%(refname)", "refs/pins/"+pin+"/")
	if err != nil {
		return fmt.Errorf("hostshare: list the pins of %s: %w", pin, err)
	}
	var deletions strings.Builder
	for ref := range strings.SplitSeq(strings.TrimSpace(string(refs)), "\n") {
		if ref != "" {
			deletions.WriteString("delete " + ref + "\n")
		}
	}
	if deletions.Len() == 0 {
		return nil
	}
	// The deletion inherits the store's lock: should the agent die while it runs, a new owner
	// waits until it ended, so it never deletes a pin a later fetch wrote.
	command := exec.CommandContext(ctx, s.options.Git, append(baseArguments(), "--git-dir="+store, "update-ref", "--stdin")...) //nolint:gosec // G204: the store's own executable and arguments
	command.Env = s.environment()
	command.Stdin = strings.NewReader(deletions.String())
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
		return fmt.Errorf("hostshare: delete the pins of %s: %w: %s", pin, err, strings.TrimSpace(output.String()))
	}
	return nil
}

// UnpinAllBut implements Objects: every store below `<data>/agent/git/`, every pin of it keep does
// not keep, one Unpin each.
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
			continue // a store being created, or none of the agent's
		}
		refs, err := s.git(ctx, s.GitDirectory(project), "for-each-ref", "--format=%(refname)", "refs/pins/")
		if err != nil {
			errs = append(errs, fmt.Errorf("hostshare: list the pins of %s: %w", project, err))
			continue
		}
		seen := map[string]bool{}
		for ref := range strings.SplitSeq(strings.TrimSpace(string(refs)), "\n") {
			pin, _, found := strings.Cut(strings.TrimPrefix(ref, "refs/pins/"), "/")
			if ref == "" || !found || seen[pin] || keep(pin) {
				continue
			}
			seen[pin] = true
			errs = append(errs, s.Unpin(ctx, project, pin))
		}
	}
	return errors.Join(errs...)
}
