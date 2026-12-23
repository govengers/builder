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
	// Refused, when set, says whether the server refused an attempt that failed: its object
	// collection keeps the project's repository for a time (B117), so the attempt is not tried
	// again blindly and its caller decides. git may report that 503 only as a broken connection.
	Refused func(ctx context.Context) bool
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
	session := pushSession{pusher: p, remote: remote, scratch: scratch, target: target, taken: taken, objectFormat: source.format}
	commit, err := session.prepare(ctx)
	if err != nil {
		return "", notSent(err)
	}
	// From here on a pack may reach the server, whatever git reports: no failure is ErrNotSent.
	err = session.send(ctx, commit)
	if err != nil && commit != taken.Commit && refusedForItsBase(err) {
		// The base was pruned between the read of the advertisement and the push (B68): read
		// it again and push once more, onto the newest base now or as P(T).
		if again, prepareError := session.prepare(ctx); prepareError == nil {
			commit, err = again, session.send(ctx, again)
		}
	}
	if err != nil {
		return commit, fmt.Errorf("push %s to run %s: %w", shortCommit(commit), target.RunID, redact(err, target))
	}
	return commit, nil
}

// ErrTokenRefused marks a push the server refused for its credentials: the run's push token is
// no longer the one the server holds, because a repeat of the run's request replaced it (B131).
// Authentication comes before any pack is read, so the server took nothing of that attempt.
var ErrTokenRefused = errors.New("the server refused the push token")

// tokenRefusal is what git writes for an answer 401: with prompts off it cannot ask for other
// credentials, and with a credential helper it would give up on them.
var tokenRefusal = regexp.MustCompile(`terminal prompts disabled|Authentication failed|returned error: 401|HTTP 401`)

func refusedForItsToken(err error) bool {
	var exitError *git.ExitError
	return errors.As(err, &exitError) && tokenRefusal.MatchString(exitError.Stderr)
}

// pushSession is one push of a snapshot to a run's ref.
type pushSession struct {
	pusher       *Pusher
	remote       string
	scratch      string
	target       Target
	taken        snapshot.Snapshot
	objectFormat string
}

// prepare is the push's pre-flight: it reads the server's advertisement as the push would be
// sent, refuses a repository whose object format the server does not use, and answers the commit
// to push. When it fails, git push is not started at all, so no pack can have been sent.
func (s pushSession) prepare(ctx context.Context) (string, error) {
	var offered advertisement
	err := s.pusher.retrying(ctx, func() error {
		var err error
		offered, err = advertisedBases(ctx, s.remote, s.scratch, s.target)
		return err
	}, nil)
	if err != nil {
		return "", fmt.Errorf("push to run %s: read the server's references: %w", s.target.RunID, redact(err, s.target))
	}
	if err := sameObjectFormat(s.objectFormat, offered.objectFormat); err != nil {
		return "", err
	}
	return commitToPush(ctx, s.scratch, s.taken, newestLocalBase(ctx, s.scratch, offered.bases))
}

func (s pushSession) send(ctx context.Context, commit string) error {
	invocation := git.Invocation{
		Directory:   s.scratch,
		Arguments:   []string{"push", "--quiet", "--no-verify", s.remote, commit + ":refs/runs/" + s.target.RunID},
		Environment: pushEnvironment(s.scratch, s.target),
	}
	return s.pusher.retrying(ctx, func() error {
		_, err := git.Run(ctx, invocation)
		return err
	}, s.target.Refused)
}

// ErrObjectFormat is a repository whose hash algorithm the server's repositories do not use; git
// would stop the push right after the discovery.
var ErrObjectFormat = errors.New("the server does not take this repository's object format")

// sameObjectFormat compares the caller's object format with the server's; a server that does not
// say uses sha1, git's default.
func sameObjectFormat(caller, server string) error {
	if server == "" {
		server = "sha1"
	}
	if caller == server {
		return nil
	}
	return fmt.Errorf("this server's repositories use %s; a %s repository cannot push to it yet: %w", server, caller, ErrObjectFormat)
}

// baseRefusal is the server hook's refusal of a parent that is not an advertised base (B68): the
// text is the server's, part of its contract with the CLI.
const baseRefusal = "the parent of a snapshot must be one of the advertised base refs"

func refusedForItsBase(err error) bool {
	var exitError *git.ExitError
	return errors.As(err, &exitError) && strings.Contains(exitError.Stderr, baseRefusal)
}

// ErrNotSent marks a push that failed before git push was started: no pack can have reached the
// server, so the run will never start (B66).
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

// retrying runs attempt, again after a transient failure, up to MaximumAttempts times, unless
// refused says the server refused it for a time (B117).
func (p *Pusher) retrying(ctx context.Context, attempt func() error, refused func(ctx context.Context) bool) error {
	var err error
	for number := range p.options.MaximumAttempts {
		if number > 0 {
			if waitError := wait(ctx, p.options.InitialBackoff<<(number-1)); waitError != nil {
				return err
			}
		}
		err = attempt()
		if err == nil || !transient(err) || ctx.Err() != nil || (refused != nil && refused(ctx)) {
			return err
		}
	}
	return err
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
// there is to tell them by (RES-002). A wrong guess is harmless: it costs one attempt more or
// less, a repeated push of a run whose ref exists is refused by the server (B65), and whether a
// run is cancelled never depends on it.
var transientFailure = regexp.MustCompile(`returned error: (5\d\d|429)|RPC failed; HTTP (5\d\d|429)|Failed to connect|Connection reset|Recv failure|Send failure|Empty reply from server`)

func transient(err error) bool {
	var exitError *git.ExitError
	return errors.As(err, &exitError) && transientFailure.MatchString(exitError.Stderr)
}

func remoteURL(target Target) (string, error) {
	server, err := url.Parse(target.ServerURL)
	if err != nil {
		// neither the URL nor the parser's error, which repeats it: it may carry a secret
		return "", errors.New("push: the server URL does not parse")
	}
	if server.Scheme != "http" && server.Scheme != "https" {
		return "", errors.New("push: the server URL is not http or https")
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
		// A stalled connection is given up instead of hanging: libcurl ends the transfer once its
		// rate, sent and received bytes together averaged over its last 5 s, stays below 1 B/s for
		// 60 s in a row; git has no idle deadline of its own. The server's silent work counts as no
		// stall: receive-pack sends a keepalive every second while it checks the pack and runs the
		// hook (5 B/s); after its report the server cannot send one, and what follows (the count of
		// the tree, its accept or the keep of a push that found no free count, the queuing) shares
		// one recovery window of 30 s, so that silence lasts at most 30 s plus milliseconds, well
		// within the rule (B66, B68, B92). Not covered: a retried push that waits behind the same
		// run's earlier push before receive-pack starts is bounded only by the push duration
		// (30 min), so such a retry is given up after about 60 s of silence. A rate in KiB/s would
		// end a push a busy server is still working on.
		{"http.lowSpeedLimit", "1"},
		{"http.lowSpeedTime", "60"},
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
// git speaks English (LC_ALL=C), because transient reads its messages.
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

// redact cuts the push token, in clear and as the basic credential, from a git failure, and
// marks a failure that refused the token with ErrTokenRefused.
func redact(err error, target Target) error {
	var exitError *git.ExitError
	if !errors.As(err, &exitError) {
		return err
	}
	replacer := strings.NewReplacer(target.PushToken, redacted, basicCredential(target), redacted)
	redactedError := fmt.Errorf("git push: exit status %d: %s", exitError.ExitCode, replacer.Replace(exitError.Stderr))
	if refusedForItsToken(err) {
		return fmt.Errorf("%w: %w", ErrTokenRefused, redactedError)
	}
	return redactedError
}

func shortCommit(commit string) string {
	const shortLength = 12
	if len(commit) > shortLength {
		return commit[:shortLength]
	}
	return commit
}
