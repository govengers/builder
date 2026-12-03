// Package push sends a snapshot commit to the server's git remote as `refs/runs/<run id>` (B10,
// B64).
//
// The push runs from a scratch repository of its own that borrows the caller's objects through
// an alternates file, with an empty git configuration and no hooks. Nothing of the caller's git
// setup (credential helpers, `url.<base>.insteadOf`, a pre-push hook, `core.hooksPath`, trace
// variables) applies to it, so none of it can break the push or see the push token.
//
// The push token travels as an `Authorization: Basic` header that git reads from its
// environment (GIT_CONFIG_COUNT with http.extraHeader). It is never an argument, so the process
// list does not show it; it is never written to a configuration file; and it is cut from git's
// error output before that output reaches an error.
package push

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/govengers/builder/internal/git"
	"github.com/govengers/builder/internal/snapshot"
)

// Target is where a snapshot goes: the server's git remote of a project and the run it belongs
// to.
type Target struct {
	// ServerURL is the server's base URL; the remote is `<ServerURL>/git/<Project>.git`.
	ServerURL string
	Project   string
	RunID     string
	// PushToken is the run's push token (B64), the password of HTTP basic authentication.
	PushToken string
}

const redacted = "[redacted]"

// Options configure a Pusher; zero values take the defaults.
type Options struct {
	// MaximumAttempts bounds the pushes of one snapshot (default 3). Only a transient failure
	// (HTTP 5xx or 429, a refused or reset connection) is tried again; B66 keeps the push token
	// valid for a retried push.
	MaximumAttempts int
	// InitialBackoff is the wait before the second attempt (default 500 ms); it doubles.
	InitialBackoff time.Duration
}

const (
	defaultMaximumAttempts = 3
	defaultInitialBackoff  = 500 * time.Millisecond
)

// Pusher pushes snapshots.
type Pusher struct {
	options Options
}

// New answers a Pusher.
func New(options *Options) (*Pusher, error) {
	if options == nil {
		return nil, errors.New("push: options are required")
	}
	resolved := *options
	if resolved.MaximumAttempts <= 0 {
		resolved.MaximumAttempts = defaultMaximumAttempts
	}
	if resolved.InitialBackoff <= 0 {
		resolved.InitialBackoff = defaultInitialBackoff
	}
	return &Pusher{options: resolved}, nil
}

// Push pushes the snapshot from the repository that holds directory to target as
// `refs/runs/<run id>` and answers the commit it pushed: the snapshot's tree with the newest
// base the server advertises and the repository holds as its parent, so the pack carries only
// the change (B68), or the snapshot's parentless commit P(T) (B67).
func (p *Pusher) Push(ctx context.Context, directory string, taken snapshot.Snapshot, target Target) (string, error) {
	remote, err := remoteURL(target)
	if err != nil {
		return "", notSent(err)
	}
	source, err := locateObjects(ctx, directory)
	if err != nil {
		return "", notSent(err)
	}
	scratch, err := os.MkdirTemp("", "builder-push-")
	if err != nil {
		return "", notSent(fmt.Errorf("push: scratch directory: %w", err))
	}
	defer func() { _ = os.RemoveAll(scratch) }() // only our own scratch repository lives there

	if err := borrowObjects(ctx, scratch, source); err != nil {
		return "", notSent(err)
	}
	commit, err := commitToPush(ctx, scratch, taken, newestLocalBase(ctx, remote, scratch, target))
	if err != nil {
		return "", notSent(err)
	}
	invocation := git.Invocation{
		Directory:   scratch,
		Arguments:   []string{"push", "--quiet", "--no-verify", remote, commit + ":refs/runs/" + target.RunID},
		Environment: pushEnvironment(scratch, target),
	}
	packMayHaveGone, err := p.pushWithRetries(ctx, invocation)
	if err != nil {
		err = fmt.Errorf("push %s to run %s: %w", shortCommit(commit), target.RunID, redact(err, target))
		if !packMayHaveGone {
			err = notSent(err)
		}
		return commit, err
	}
	return commit, nil
}

// ErrNotSent marks a push that failed before any pack could reach the server: the server has
// not got the snapshot, so its run will never start (B66).
var ErrNotSent = errors.New("no pack was sent")

func notSent(err error) error {
	return fmt.Errorf("%w: %w", ErrNotSent, err)
}

// commitToPush answers the commit whose tree is the snapshot's: P(T) itself without a base or
// when the base is P(T) (an accepted run had the same tree), else the commit of T with the base
// as its parent. A base is always a parentless P (B67), so no chain grows beyond two commits and
// old snapshots stay prunable on both sides. That commit is written into the scratch repository
// only, with git's isolated environment: what the caller keeps is P(T), which Take wrote, for a
// later push to find as a base.
func commitToPush(ctx context.Context, scratch string, taken snapshot.Snapshot, base string) (string, error) {
	if base == "" || base == taken.Commit {
		return taken.Commit, nil
	}
	output, err := git.Run(ctx, git.Invocation{
		Directory:   scratch,
		Arguments:   []string{"--git-dir=" + scratch, "hash-object", "-w", "-t", "commit", "--stdin"},
		Environment: isolatedEnvironment(),
		Stdin:       bytes.NewReader(snapshot.CommitObject(taken.Tree, base)),
	})
	if err != nil {
		return "", fmt.Errorf("push: commit the snapshot onto its base: %w", err)
	}
	return strings.TrimSpace(string(output)), nil
}

// pushWithRetries pushes, again after a transient failure, and says whether a pack may have
// reached the server in any attempt: every failure but one of discovery may have come after it.
func (p *Pusher) pushWithRetries(ctx context.Context, invocation git.Invocation) (bool, error) {
	var err error
	packMayHaveGone := false
	for attempt := range p.options.MaximumAttempts {
		if attempt > 0 {
			if waitError := wait(ctx, p.options.InitialBackoff<<(attempt-1)); waitError != nil {
				return packMayHaveGone, err
			}
		}
		_, err = git.Run(ctx, invocation)
		if err != nil && !failedInDiscovery(err) {
			packMayHaveGone = true
		}
		if err == nil || !transient(err) || ctx.Err() != nil {
			return packMayHaveGone, err
		}
	}
	return packMayHaveGone, err
}

// discoveryFailure matches what git writes when the push failed at the reference discovery,
// before it sent a pack: curl's "unable to access" (a failure of the POST reads "RPC failed"),
// a refused authentication (with prompts off git asks for a user name it cannot read), a
// repository not found.
var discoveryFailure = regexp.MustCompile(`unable to access '|Authentication failed for '|could not read (Username|Password) for '|repository '[^']*' not found`)

func failedInDiscovery(err error) bool {
	var exitError *git.ExitError
	return errors.As(err, &exitError) && discoveryFailure.MatchString(exitError.Stderr)
}

func wait(ctx context.Context, backoff time.Duration) error {
	backoff += rand.N(backoff/5 + 1) //nolint:gosec // G404: jitter needs no cryptographic randomness
	timer := time.NewTimer(backoff)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// transientFailure matches what git and curl write for a failure that a new attempt may not
// meet. git reports the HTTP status and the transport error only as text, so the text is all
// there is to tell them by (RES-002).
var transientFailure = regexp.MustCompile(`returned error: (5\d\d|429)|RPC failed; HTTP (5\d\d|429)|Failed to connect|Connection reset|Recv failure|Send failure|Empty reply from server`)

func transient(err error) bool {
	var exitError *git.ExitError
	return errors.As(err, &exitError) && transientFailure.MatchString(exitError.Stderr)
}

func remoteURL(target Target) (string, error) {
	server, err := url.Parse(target.ServerURL)
	if err != nil {
		return "", fmt.Errorf("push: server URL %q: %w", target.ServerURL, err)
	}
	if server.Scheme != "http" && server.Scheme != "https" {
		return "", fmt.Errorf("push: server URL %q is not http or https", target.ServerURL)
	}
	if target.Project == "" || target.RunID == "" || target.PushToken == "" {
		return "", errors.New("push: project, run id and push token are required")
	}
	return server.JoinPath("git", target.Project+".git").String(), nil
}

// objectSource is where the snapshot's objects are and how they are named.
type objectSource struct {
	directory string
	// format is the repository's object format, sha1 or sha256; the scratch repository must
	// match it.
	format string
}

func locateObjects(ctx context.Context, directory string) (objectSource, error) {
	objects, err := revParse(ctx, directory, "--path-format=absolute", "--git-path", "objects")
	if err != nil {
		return objectSource{}, fmt.Errorf("push: %s is not inside a git repository: %w", directory, err)
	}
	format, err := revParse(ctx, directory, "--show-object-format")
	if err != nil {
		return objectSource{}, fmt.Errorf("push: the object format of %s: %w", directory, err)
	}
	return objectSource{directory: objects, format: format}, nil
}

// revParse answers one value of `git rev-parse`, cut only at its last line break, so a path
// that holds a line break stays whole.
func revParse(ctx context.Context, directory string, arguments ...string) (string, error) {
	output, err := git.Run(ctx, git.Invocation{
		Directory:   directory,
		Arguments:   append([]string{"rev-parse"}, arguments...),
		Environment: git.WithoutRepositoryOverrides(os.Environ()),
	})
	if err != nil {
		return "", err
	}
	return strings.TrimSuffix(string(output), "\n"), nil
}

// borrowObjects makes scratch a bare repository without hooks, in the caller's object format,
// whose object database reads the caller's (gitrepository-layout: objects/info/alternates).
func borrowObjects(ctx context.Context, scratch string, source objectSource) error {
	_, err := git.Run(ctx, git.Invocation{
		Directory:   scratch,
		Arguments:   []string{"init", "--quiet", "--bare", "--template=", "--object-format=" + source.format, "."},
		Environment: isolatedEnvironment(),
	})
	if err != nil {
		return fmt.Errorf("push: scratch repository: %w", err)
	}
	information := filepath.Join(scratch, "objects", "info")
	if err := os.MkdirAll(information, 0o700); err != nil {
		return fmt.Errorf("push: scratch repository: %w", err)
	}
	if err := os.WriteFile(filepath.Join(information, "alternates"), []byte(alternatesLine(source.directory)), 0o600); err != nil {
		return fmt.Errorf("push: scratch repository: %w", err)
	}
	return nil
}

// alternatesLine is one line of an alternates file. A path with a line break, a tab, a
// backslash or a leading double quote is written C-quoted, which git reads back.
func alternatesLine(path string) string {
	if !strings.ContainsAny(path, "\n\t\\") && !strings.HasPrefix(path, `"`) {
		return path + "\n"
	}
	quoted := strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`, "\t", `\t`).Replace(path)
	return `"` + quoted + "\"\n"
}

// pushEnvironment is isolatedEnvironment plus the configuration of this push, given through
// GIT_CONFIG_COUNT so it lives in git's environment only.
func pushEnvironment(scratch string, target Target) []string {
	configuration := [][2]string{
		{"http.extraHeader", "Authorization: Basic " + basicCredential(target)},
		// A redirect could carry the header to another host.
		{"http.followRedirects", "false"},
		// A connection that moves less than 1 KiB/s for 30 s is given up instead of hanging.
		{"http.lowSpeedLimit", "1024"},
		{"http.lowSpeedTime", "30"},
	}
	environment := append(isolatedEnvironment(), "GIT_DIR="+scratch, "GIT_CONFIG_COUNT="+strconv.Itoa(len(configuration)))
	for index, entry := range configuration {
		environment = append(environment,
			"GIT_CONFIG_KEY_"+strconv.Itoa(index)+"="+entry[0],
			"GIT_CONFIG_VALUE_"+strconv.Itoa(index)+"="+entry[1],
		)
	}
	return environment
}

// isolatedEnvironment is the process environment without any git variable except the TLS ones
// (a private certificate authority) and without the locale, with neither system nor global
// configuration and with prompts off: a failed authentication fails instead of asking anyone.
// git speaks English (LC_ALL=C), because transient and failedInDiscovery read its messages.
func isolatedEnvironment() []string {
	environment := git.Without(os.Environ(), func(name string) bool {
		switch {
		case name == "SSH_ASKPASS", name == "LANG", name == "LANGUAGE", strings.HasPrefix(name, "LC_"):
			return true
		default:
			return strings.HasPrefix(name, "GIT_") && !strings.HasPrefix(name, "GIT_SSL_")
		}
	})
	return append(environment,
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_CONFIG_GLOBAL="+os.DevNull,
		"GIT_TERMINAL_PROMPT=0",
		"LC_ALL=C",
		"LANGUAGE=",
	)
}

func basicCredential(target Target) string {
	return base64.StdEncoding.EncodeToString([]byte(target.RunID + ":" + target.PushToken))
}

// redact cuts the push token, in clear and as the basic credential, from a git failure.
func redact(err error, target Target) error {
	var exitError *git.ExitError
	if !errors.As(err, &exitError) {
		return err
	}
	replacer := strings.NewReplacer(target.PushToken, redacted, basicCredential(target), redacted)
	return fmt.Errorf("git push: exit status %d: %s", exitError.ExitCode, replacer.Replace(exitError.Stderr))
}

func shortCommit(commit string) string {
	const shortLength = 12
	if len(commit) > shortLength {
		return commit[:shortLength]
	}
	return commit
}
