package hostshare

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
)

// waitDelay bounds how long a fetch's end waits for its output once its process group was killed.
const waitDelay = 5 * time.Second

// Fetch implements Objects (B80 (1), B92, B117 (6), B146): it creates the store once and takes its
// turn, and answers the generation the pin reads from then on. A commit some pin of the store already names is complete there: it is pinned again locally
// and the source is not asked. For the others it owns the store (takeStore), replaces one that has
// outgrown its bounds or that it cannot fetch into (bring), opens the source, and starts one `git fetch` at depth 1 of
// them from it, writing refs/pins/<pin>/<commit> in the same process, under a timeout process of its own that kills it
// after Options.Timeout. The descriptors of the store's lock and of what the source holds go to
// that process group and the agent closes its own right after the start, so a hold ends with the
// fetch. A canceled ctx kills the group and waits for it. A failure the source names itself
// (Remote.Close) is the fetch's, over git's words for it. The last commit asked for stays pinned
// as the project's base, so the next fetch brings only its difference to it.
func (s *Store) Fetch(ctx context.Context, project uuid.UUID, pin string, commits ...string) (string, error) {
	if err := checkCallersPin(pin, commits); err != nil {
		return "", err
	}
	if len(commits) == 0 {
		return "", errors.New("hostshare: a fetch needs a commit")
	}
	commits = lastOfEach(commits)
	release, err := s.admit(ctx, project)
	if err != nil {
		return "", fmt.Errorf("hostshare: wait for another fetch of %s: %w", project, err)
	}
	defer release()
	// Inside the turn: one before it may have made the store.
	directory, exists, err := s.current(project)
	if err == nil && !exists {
		err = s.makeStore(ctx, project, directory, commits[0])
	}
	if err != nil {
		return "", err
	}
	if directory, err = s.bring(ctx, project, pin, commits); err != nil {
		return "", fmt.Errorf("hostshare: fetch %d commits of %s for %s: %w", len(commits), project, pin, err)
	}
	return directory, nil
}

// lastOfEach answers the commits, each once, where it is asked for last: git refuses two updates of
// one ref in a transaction, and the last commit becomes the base.
func lastOfEach(commits []string) []string {
	unique := make([]string, 0, len(commits))
	for i, commit := range commits {
		if !slices.Contains(commits[i+1:], commit) {
			unique = append(unique, commit)
		}
	}
	return unique
}

// bring makes the commits complete in the project's newest store, pins them under pin and as the
// base, and answers that store, which the pin reads from then on. A store that outgrew its bounds
// before a fetch hands over to an empty one, and so does one that fails for a fault of its own,
// which is then tried once more. The caller holds the project's turn.
func (s *Store) bring(ctx context.Context, project uuid.UUID, pin string, commits []string) (string, error) {
	defer func() {
		if err := s.retireUnread(ctx, project); err != nil {
			wideevent.FromContext(ctx).Err("store.remove_error", err)
		}
	}()
	directory, _, err := s.current(project)
	if err != nil {
		return "", err
	}
	if s.outgrown(directory) {
		if pins, err := s.pins(ctx, directory); err == nil && len(pins.without(commits)) > 0 {
			if directory, err = s.handOver(ctx, project, commits[0], outgrownStore); err != nil {
				return "", err
			}
		}
	}
	err = s.bringInto(ctx, project, directory, pin, commits)
	if err == nil || !faultOfTheStore(ctx, err) {
		return directory, err
	}
	wideevent.FromContext(ctx).Err("store.broken", err)
	if directory, err = s.handOver(ctx, project, commits[0], brokenStore); err != nil {
		return "", err
	}
	return directory, s.bringInto(ctx, project, directory, pin, commits)
}

// bringInto is bring on one store: fetched are only the commits no pin of it names.
func (s *Store) bringInto(ctx context.Context, project uuid.UUID, directory, pin string, commits []string) error {
	defer s.measure(ctx, directory) // what a fetch installed counts, whatever follows
	holder := reader{project, pin}
	pins, err := s.pins(ctx, directory)
	if err != nil {
		return err
	}
	fetched := pins.without(commits)
	if len(fetched) > 0 {
		if err := s.fetchPack(ctx, project, directory, pin, fetched); err != nil {
			return err
		}
	}
	if err := s.pinLocally(ctx, directory, holder, commits, fetched); err != nil {
		return err
	}
	s.markUse(ctx, directory)
	s.readersMutex.Lock()
	defer s.readersMutex.Unlock()
	s.readers[holder] = directory
	return nil
}

// garbled says whether git's failure names bytes that are not the protocol's, which a source that
// goes on sending brings: git hangs up then, and the relay blames nobody (B176).
func garbled(err error) bool {
	said := err.Error()
	return strings.Contains(said, "protocol error") || strings.Contains(said, "bad line length")
}

// sourceError marks a fetch's failure that is the source's, which no other store would spare.
type sourceError struct{ error }

func (e sourceError) Unwrap() error { return e.error }

// faultOfTheStore says whether a fetch's failure may be the store's: not the source's, the commit's,
// the timeout's or the caller's end, and not a process killed from outside, a supervisor's whose git
// may still run.
func faultOfTheStore(ctx context.Context, err error) bool {
	var source sourceError
	var exit *exec.ExitError
	if errors.As(err, &exit) && !exit.Exited() {
		return false
	}
	return ctx.Err() == nil && !errors.As(err, &source) && !errors.Is(err, ErrCommitMissing) && !errors.Is(err, ErrTimedOut)
}

// fetchPack fetches the commits. A fetch into a store without a pack is a whole one, whose size is
// recorded.
func (s *Store) fetchPack(ctx context.Context, project uuid.UUID, directory, pin string, commits []string) error {
	before, err := packFiles(directory)
	if err != nil {
		return err
	}
	if err := s.fetchInto(ctx, project, directory, pin, commits); err != nil {
		return err
	}
	if len(before) == 0 {
		if err := recordWhole(directory); err != nil {
			wideevent.FromContext(ctx).Err("store.size_error", err) // the store is handed over at its next fetch
		}
	}
	return nil
}

// fetchInto owns the store, opens the source and runs the fetch; the caller holds the store's turn.
func (s *Store) fetchInto(ctx context.Context, project uuid.UUID, store, pin string, commits []string) error {
	owned, err := s.ownStore(ctx, store)
	if err != nil {
		return err
	}
	remote, err := s.source.Open(ctx, project)
	if err != nil {
		_ = owned.Close()
		return sourceError{err}
	}
	arguments := baseArguments()
	for _, entry := range remote.Configuration {
		arguments = append(arguments, "-c", entry)
	}
	// One pack per fetch is what the bounds count: said here too, whatever the store's configuration
	// still holds.
	arguments = append(arguments, "-c", "fetch.unpackLimit=1", "--git-dir="+store, "fetch", "--quiet", "--no-tags", "--no-write-fetch-head", "--recurse-submodules=no", "--no-auto-gc", "--depth=1", remote.URL)
	for _, commit := range commits {
		arguments = append(arguments, "+"+commit+":refs/pins/"+pin+"/"+commit)
	}
	// Out of git's text here, before anything cuts it: a cut could leave half of it.
	err = without(s.runFetch(ctx, append(remote.Held, owned), arguments), remote.Secret)
	failed := remote.Close()
	// A commit the server lacks is git's word alone: the server ends that answer by cutting it,
	// which the source names as unreachable.
	if err != nil && failed != nil && ctx.Err() == nil && !errors.Is(err, ErrTimedOut) && !errors.Is(err, ErrCommitMissing) {
		return sourceError{fmt.Errorf("%w (git: %v)", failed, err)} //nolint:errorlint // git's text must not classify what the source named
	}
	if err != nil && garbled(err) {
		return sourceError{err} // the source sent on what git rejects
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

// measure counts the fetch's new pack into the stores' gauges and names the size of the store it
// went into on the caller's wide event: a store gains one pack per fetch and only grows until it is
// handed over (B146).
func (s *Store) measure(ctx context.Context, directory string) {
	size, err := s.account(directory)
	we := wideevent.FromContext(ctx)
	if err != nil {
		we.Err("store.size_error", err)
		return
	}
	we.Int64("store.bytes", size.bytes).Int("store.packs", size.packs)
}
