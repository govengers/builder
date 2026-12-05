package hostshare

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/process"
)

// waitDelay bounds how long a fetch's end waits for its output once its process group was killed.
const waitDelay = 5 * time.Second

// Fetch implements Objects (B80 (1), B92, B117 (6)): it creates the store once, takes the server's
// hold, and starts one `git fetch` at depth 1 of the commits from the server's repository by path,
// writing refs/pins/<pin>/<commit> in the same process, under a timeout process of its own that
// kills it after Options.Timeout. The lock's descriptor goes to that process group and the agent
// closes its own right after the start, so the hold ends with the fetch. A canceled ctx kills the
// group and waits for it.
func (s *Store) Fetch(ctx context.Context, project uuid.UUID, pin string, commits ...string) (string, error) {
	if err := checkPin(pin, commits); err != nil {
		return "", err
	}
	if len(commits) == 0 {
		return "", errors.New("hostshare: a fetch needs a commit")
	}
	if err := s.ensureStore(ctx, project); err != nil {
		return "", err
	}
	release, err := s.admit(ctx, project)
	if err != nil {
		return "", fmt.Errorf("hostshare: wait for another fetch of %s: %w", project, err)
	}
	defer release()
	if err := s.requireServerRepository(project); err != nil {
		return "", err
	}
	if err := s.removeStaleLocks(project); err != nil {
		return "", err
	}
	repository := s.serverRepository(project)
	lock, err := takeHold(ctx, repository)
	if err != nil {
		return "", err
	}
	store := s.GitDirectory(project)
	arguments := append(baseArguments(), "-c", "protocol.file.allow=always", "-c", "uploadpack.allowAnySHA1InWant=true",
		"--git-dir="+store, "fetch", "--quiet", "--no-tags", "--no-write-fetch-head", "--recurse-submodules=no", "--no-auto-gc", "--depth=1", repository)
	for _, commit := range commits {
		arguments = append(arguments, "+"+commit+":refs/pins/"+pin+"/"+commit)
	}
	if err := s.runFetch(ctx, lock, arguments); err != nil {
		return "", fmt.Errorf("hostshare: fetch %d commits of %s for %s: %w", len(commits), project, pin, err)
	}
	s.measure(ctx, project)
	return store, nil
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

// runFetch runs the fetch in a process group of its own, under the timeout program, with the
// lock's descriptor as its descriptor 3, and closes the agent's own descriptor once it started. The
// group is killed as a whole when ctx ends and once more when its leader has exited (a timeout
// program's watcher, git's upload-pack), never after the leader was reaped (process.Group).
func (s *Store) runFetch(ctx context.Context, lock *os.File, arguments []string) error {
	seconds := strconv.Itoa(max(1, int(s.options.Timeout.Seconds())))
	command := exec.CommandContext(ctx, s.options.TimeoutProgram, append([]string{"-s", "KILL", seconds, s.options.Git}, arguments...)...) //nolint:gosec // G204: the programs are the store's own
	command.Env = s.environment()
	command.ExtraFiles = []*os.File{lock}
	command.WaitDelay = waitDelay
	var stderr bytes.Buffer
	command.Stderr = &limitedBuffer{buffer: &stderr, limit: stderrLimit}
	group := &process.Group{}
	group.Starts(command) // ctx's end kills the whole group
	// before the start: the timeout program's own clock starts later
	began := time.Now()
	started := command.Start()
	closeError := lock.Close() // the fetch's process group holds the lock now, the agent no longer
	if started != nil {
		return fmt.Errorf("start the fetch: %w", started)
	}
	group.Started(command)
	waited := false
	defer func() {
		if !waited { // a panic below: the group is killed and waited for before it goes on
			group.Kill()
			_ = group.AwaitExit()
			_ = command.Wait()
		}
	}()
	s.afterStart()
	watchError := group.AwaitExit()
	err := command.Wait()
	waited = true
	if watchError != nil {
		err = errors.Join(err, fmt.Errorf("watch the fetch's exit: %w", watchError))
	}
	if closeError != nil {
		return errors.Join(err, fmt.Errorf("close the agent's lock: %w", closeError))
	}
	return classify(ctx, command, err, stderr.String(), time.Since(began) >= s.options.Timeout)
}

// classify names a fetch's failure: the caller's end, the timeout's kill (a kill once the timeout
// passed: a kill before it, the kernel's for memory, is no timeout), a commit the server lacks, or
// git's own words.
func classify(ctx context.Context, command *exec.Cmd, err error, stderr string, timeUp bool) error {
	if err == nil {
		return nil
	}
	stderr = strings.TrimSpace(stderr)
	switch {
	case ctx.Err() != nil:
		return fmt.Errorf("%w: %w", ctx.Err(), err)
	case strings.Contains(stderr, "not our ref"), strings.Contains(stderr, "unadvertised object"), strings.Contains(stderr, "couldn't find remote ref"):
		return fmt.Errorf("%w: %s", ErrCommitMissing, stderr)
	case timeUp && killedByTimeout(command):
		return fmt.Errorf("%w: %w", ErrTimedOut, err)
	default:
		return fmt.Errorf("%w: %s", err, stderr)
	}
}

// killedByTimeout says whether the timeout program ended the fetch: it then exits 124 (GNU, BSD
// with another signal) or by the signal it sent, which with SIGKILL reports 137 or a kill.
func killedByTimeout(command *exec.Cmd) bool {
	state := command.ProcessState
	if state == nil {
		return false
	}
	if status, isUnix := state.Sys().(syscall.WaitStatus); isUnix && status.Signaled() && status.Signal() == syscall.SIGKILL {
		return true
	}
	code := state.ExitCode()
	return code == 124 || code == 137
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
	if err := s.removeStaleLocks(project); err != nil {
		return err
	}
	store := s.GitDirectory(project)
	if _, err := os.Stat(store); errors.Is(err, os.ErrNotExist) {
		return nil // nothing was fetched, nothing is pinned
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
	command := exec.CommandContext(ctx, s.options.Git, append(baseArguments(), "--git-dir="+store, "update-ref", "--stdin")...) //nolint:gosec // G204: the store's own executable and arguments
	command.Env = s.environment()
	command.Stdin = strings.NewReader(deletions.String())
	if output, err := command.CombinedOutput(); err != nil {
		return fmt.Errorf("hostshare: delete the pins of %s: %w: %s", pin, err, strings.TrimSpace(string(output)))
	}
	return nil
}
