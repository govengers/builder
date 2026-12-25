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
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/govengers/builder/internal/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/netfail"
	"github.com/govengers/builder/internal/patience"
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
	// Settled, when set, is asked before every further attempt whether there is nothing left to
	// try: the run no longer waits for its push (an attempt whose answer was lost landed, or
	// someone cancelled it), or the server's object collection keeps the project's repository
	// for a time (B117). The push then ends with the last failure and its caller decides.
	Settled func(ctx context.Context) bool
	// Waiting, when set, hears once per step of a push that the server is away and for how long
	// the step is tried.
	Waiting func(cause error, patience time.Duration)
	// Trust is the command's: once a certificate of the server has verified, git's failure to
	// verify one is tried again, as a proxy that has not loaded the server's passes.
	Trust *netfail.Trust
}

const redacted = "[redacted]"

// Options configure a Pusher; zero values take the defaults.
type Options struct {
	// Patience is how long a step of a push, the read of the server's references or git push
	// itself, is tried from its first failure while no leader answers (default 5 min): a change
	// of leader is ridden out. B66 keeps the push token valid for a retried push.
	Patience time.Duration
	// MaximumAttempts bounds the attempts a leader answered with a failure that may pass (HTTP
	// 500 or 429; default 3). Attempts nobody answered are bounded by Patience alone.
	MaximumAttempts int
	// InitialBackoff is the wait before the second attempt (default 500 ms); it doubles up to 5 s.
	InitialBackoff time.Duration
	// AdvertisementTimeout bounds one read of the server's references (default 10 s). A read that
	// runs out of it counts as one nobody answered.
	AdvertisementTimeout time.Duration
	// ConnectTimeout is how long the first git push waits for a connection before git is ended
	// and started again (default 5 s); it doubles after each one ended so.
	ConnectTimeout time.Duration
	// UserAgent, when set, names the release in every request of git, after git's own product
	// name, so that the server's events say who is behind.
	UserAgent string
}

const (
	defaultMaximumAttempts = 3
	defaultInitialBackoff  = 500 * time.Millisecond
)

// Pusher pushes snapshots.
type Pusher struct {
	limits               patience.Limits
	advertisementTimeout time.Duration
	connectTimeout       time.Duration
	userAgent            string
}

// New answers a Pusher.
func New(options *Options) (*Pusher, error) {
	if options == nil {
		return nil, errors.New("push: options are required")
	}
	limits := patience.Limits{Patience: options.Patience, MaximumAttempts: options.MaximumAttempts, InitialBackoff: options.InitialBackoff}
	if limits.MaximumAttempts <= 0 {
		limits.MaximumAttempts = defaultMaximumAttempts
	}
	if limits.InitialBackoff <= 0 {
		limits.InitialBackoff = defaultInitialBackoff
	}
	bound := options.AdvertisementTimeout
	if bound <= 0 {
		bound = defaultAdvertisementTimeout
	}
	connect := options.ConnectTimeout
	if connect <= 0 {
		connect = defaultConnectTimeout
	}
	return &Pusher{limits: limits.WithDefaults(), advertisementTimeout: bound, connectTimeout: connect, userAgent: options.UserAgent}, nil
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

// environment is git's for a request of this push.
func (s pushSession) environment() []string {
	environment := pushEnvironment(s.scratch, s.target)
	if s.pusher.userAgent != "" {
		environment = append(environment, "GIT_HTTP_USER_AGENT=git/builder "+s.pusher.userAgent)
	}
	return environment
}

// prepare is the push's pre-flight: it reads the server's advertisement as the push would be
// sent, refuses a repository whose object format the server does not use, and answers the commit
// to push. When it fails, git push is not started at all, so no pack can have been sent.
func (s pushSession) prepare(ctx context.Context) (string, error) {
	var offered advertisement
	err := s.retrying(ctx, func() error {
		var err error
		offered, err = advertisedBases(ctx, s.remote, s.scratch, s.environment(), s.pusher.advertisementTimeout)
		return err
	})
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
		Environment: s.environment(),
	}
	trace, bound := filepath.Join(s.scratch, "trace"), s.pusher.connectTimeout
	return s.retrying(ctx, func() error {
		err := sendConnected(ctx, invocation, trace, bound)
		if errors.Is(err, errSilent) {
			bound *= 2 // a connection that is only slow gets through, later
		}
		return err
	})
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

// retrying runs attempt, again after a failure that may pass, as long as the pusher's patience
// and attempts allow, unless the caller says there is nothing left to try.
func (s pushSession) retrying(ctx context.Context, attempt func() error) error {
	budget := patience.New(s.pusher.limits)
	told := false
	doubt := s.target.Trust.Doubt()
	for {
		err := attempt()
		if err == nil || ctx.Err() != nil || refusedForGood(err) {
			return err
		}
		unverified := matches(err, unverifiedCertificate)
		// git has a trust store of its own: one that never knew the server's certificate would
		// outlast the whole patience
		if doubt.Over(unverified) {
			return err
		}
		away := s.away(err, unverified)
		if !away && !matches(err, passingAnswer) {
			return err
		}
		pause, spent := budget.Next(patience.Failure{Since: time.Now(), Unanswered: away, Cause: err})
		if spent != nil {
			return err
		}
		if away && !told && s.target.Waiting != nil {
			told = true
			s.target.Waiting(redact(err, s.target), doubt.Patience(unverified, s.pusher.limits.Patience))
		}
		if budget.Await(ctx, pause) != nil {
			return err
		}
		// Asked after the wait: the answer is the newest there is when the next attempt begins.
		if s.settled(ctx, budget) {
			return err
		}
	}
}

// away says whether a failed push is as one nobody answered. A push the server could not store
// is one too: the same outage, outlasted by patience.
func (s pushSession) away(err error, unverified bool) bool {
	return errors.Is(err, errSilent) || matches(err, noLeaderAnswer) || matches(err, askedAgain) ||
		(matches(err, endedInProtocol) && !matches(err, passingAnswer)) ||
		(s.target.Trust.Reached() && unverified)
}

// settled asks the caller, within what is left of the patience, whether there is nothing left to
// try; so is a patience that ran out while it was asked.
func (s pushSession) settled(ctx context.Context, budget *patience.Budget) bool {
	if s.target.Settled == nil {
		return false
	}
	lookup, done := budget.Bound(ctx)
	defer done()
	return s.target.Settled(lookup) || budget.Over()
}

// What git and curl write for a failure that a new attempt may not meet. git reports the HTTP
// status and the transport error only as text, so the text is all there is to tell them by
// (RES-002). A wrong guess is harmless: it costs attempts or one attempt less, a repeated push of
// a run whose ref exists is refused by the server (B65), and whether a run is cancelled never
// depends on it.
var (
	// noLeaderAnswer is no answer of a leader: a proxy's answer for a server that is not there, a
	// connection that was refused, reset or stalled, or an answer cut on its way (curl 18, 56 and
	// 92, also after receive-pack reported "ok": whether the run was queued is then unknown).
	noLeaderAnswer = regexp.MustCompile(`returned error: 50[234]|RPC failed; HTTP 50[234]|RPC failed; curl (16|18|28|52|55|56|92)\b|` +
		`Failed to connect|Couldn't connect|Connection refused|Connection reset|Connection timed out|Recv failure|Send failure|` +
		`Empty reply from server|Operation too slow|transfer closed with|was not closed cleanly`)
	// passingAnswer is a server's own failure that may pass.
	passingAnswer = regexp.MustCompile(`returned error: (5\d\d|429)|RPC failed; HTTP (5\d\d|429)`)
	// unverifiedCertificate is what curl, with any of its TLS libraries, says of a certificate
	// that does not verify.
	unverifiedCertificate = regexp.MustCompile(`SSL certificate (problem|verification failed|OpenSSL verify result)|` +
		`server (certificate )?verification failed|SSL: certificate subject name|` +
		`no alternative certificate subject name|SSL peer certificate`)
	// endedInProtocol is what git says of an answer that ended in order as HTTP and in the middle
	// of git's protocol, as of a leader that goes while it answers: no status, no curl code. A
	// refusal ends like that too, behind the line that says why, so those are asked first.
	endedInProtocol = regexp.MustCompile(`Could not read from remote repository|the remote end hung up|unexpected disconnect`)
	// finalRefusal is the server's last word, which stands also where the connection broke behind
	// it and curl says so: the pack's bound (receive.maxInputSize) and a status that refuses the
	// caller or names nothing (every 4xx but 429). An unpack that failed is none of them.
	finalRefusal = regexp.MustCompile(`pack exceeds maximum allowed size|repository '[^']*' not found|` +
		`terminal prompts disabled|Authentication failed|(returned error:|RPC failed; HTTP) 4([013-9]\d|2[0-8])`)
)

// serverLine is what the server's own lines begin with, as git shows them.
const serverLine = "remote: builder: "

var askedAgain = regexp.MustCompile(regexp.QuoteMeta(serverLine) + `[^\n]*` + regexp.QuoteMeta(model.PushAgain))

// refusedForGood says whether no new attempt can succeed: a final refusal, or a line of the
// server's that does not ask for the push again.
func refusedForGood(err error) bool {
	var exitError *git.ExitError
	if !errors.As(err, &exitError) {
		return false
	}
	for line := range strings.SplitSeq(exitError.Stderr, "\n") {
		if strings.Contains(line, serverLine) && !strings.Contains(line, model.PushAgain) {
			return true
		}
	}
	return finalRefusal.MatchString(exitError.Stderr)
}

func matches(err error, failure *regexp.Regexp) bool {
	var exitError *git.ExitError
	return errors.As(err, &exitError) && failure.MatchString(exitError.Stderr)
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
// git speaks English (LC_ALL=C), because noLeaderAnswer and passingAnswer read its messages.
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
