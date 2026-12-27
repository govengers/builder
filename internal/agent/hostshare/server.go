package hostshare

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/client/origin"
	"github.com/govengers/builder/internal/serverconn"
)

// ErrUnavailable is a fetch over the network that did not get through for now: the server or the
// way to it failed, an answer stalled, or (with ErrHeld) its repository is under maintenance. Its
// caller tries it again (B134).
var ErrUnavailable = errors.New("hostshare: the server could not be reached")

// objectsPath is the server's route of a project's objects below BUILDER_URL.
const objectsPath = "/api/v1/agents/objects/"

// The bounds of the relay's connection to the server: hosts that lose connections give up early and
// try again.
const (
	serverDialTimeout      = 5 * time.Second
	serverHandshakeTimeout = 10 * time.Second
	serverIdleTimeout      = 30 * time.Second
)

// serverPostBuffer keeps git's whole request in one piece up to more than the server admits
// (8 MiB): above its postBuffer git sends a probe first, without the Git-Protocol header, which
// the server refuses.
const serverPostBuffer = "16777216"

// ServerSourceOptions configure NewServerSource: ServerURL is BUILDER_URL, Key the agent's key.
type ServerSourceOptions struct {
	ServerURL string
	Key       string
	// StallTimeout ends an answer during which no byte arrived for this long, the relay's
	// default when zero.
	StallTimeout time.Duration
}

// serverSource is the Source of an agent on another host: the server's upload-pack routes through
// a loopback relay, which alone holds the key (B134).
type serverSource struct {
	base  *url.URL
	key   string
	relay *origin.Relay
}

// NewServerSource checks the options and builds the relay, with a client of its own: no proxy of
// the environment, no redirect.
func NewServerSource(options *ServerSourceOptions) (Source, error) {
	if options == nil || options.ServerURL == "" || options.Key == "" {
		return nil, errors.New("hostshare: a server source needs the ServerURL and the Key")
	}
	base, err := parseServerURL(options.ServerURL)
	if err != nil {
		return nil, err
	}
	relay, err := origin.NewRelay(&origin.Options{Upstream: &http.Client{Transport: serverTransport()}, AllowHTTP: base.Scheme == "http", StallTimeout: options.StallTimeout})
	if err != nil {
		return nil, fmt.Errorf("hostshare: build the relay: %w", err)
	}
	return &serverSource{base: base, key: options.Key, relay: relay}, nil
}

// parseServerURL is BUILDER_URL as the agent's clients take it.
func parseServerURL(serverURL string) (*url.URL, error) {
	base, err := url.Parse(serverURL)
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") || base.Host == "" || base.User != nil || base.RawQuery != "" || base.Fragment != "" {
		return nil, errors.New("hostshare: BUILDER_URL is no absolute http or https URL with a host")
	}
	return base, nil
}

// serverTransport is a connection to the server of its own: no proxy of the environment.
func serverTransport() *http.Transport {
	return serverconn.Transport(&http.Transport{
		TLSHandshakeTimeout: serverHandshakeTimeout,
		IdleConnTimeout:     serverIdleTimeout,
	}, serverconn.Dialer(serverDialTimeout))
}

// serverPath is the URL of path below base.
func serverPath(base *url.URL, path string) *url.URL {
	target := *base
	target.Path = strings.TrimSuffix(target.Path, "/") + path
	if target.RawPath != "" {
		target.RawPath = strings.TrimSuffix(target.RawPath, "/") + path
	}
	return &target
}

// Format implements Source: the commit id's length says it, without a request.
func (*serverSource) Format(_ context.Context, _ uuid.UUID, commit string) (string, error) {
	if len(commit) == 64 {
		return "sha256", nil
	}
	return "sha1", nil
}

// Open implements Source: one relay session for the fetch.
func (s *serverSource) Open(ctx context.Context, project uuid.UUID) (Remote, error) {
	session, err := s.relay.Open(ctx, origin.Target{
		URL: serverPath(s.base, objectsPath+project.String()+".git"), Credential: &origin.Credential{User: "agent", Token: s.key}, MaximumAnswerBytes: math.MaxInt64, // the server is trusted
	})
	if err != nil {
		return Remote{}, fmt.Errorf("hostshare: open the relay: %w", err)
	}
	return Remote{
		URL: session.URL(), Secret: session.Token(),
		Configuration: []string{
			"protocol.version=2", "protocol.allow=never", "protocol.http.allow=always", "http.followRedirects=false",
			"http.lowSpeedLimit=1", "http.lowSpeedTime=90", // the relay ends a silent answer first
			"http.postBuffer=" + serverPostBuffer,
		},
		MissingIsFinal: true,
		Close:          func() error { return serverFailure(session.Close()) },
	}, nil
}

// RetryAfter is the wait a rate limit (429) asked for with the answer err stands for, 0 where
// err stands for none. The wait of a 503 is not taken: the server's own backoff is shorter, and a
// fetch after a takeover would wait seconds for nothing (B164).
func RetryAfter(err error) time.Duration {
	var status *origin.StatusError
	if errors.As(err, &status) && status.Status == http.StatusTooManyRequests {
		return status.RetryAfter
	}
	return 0
}

// serverFailure names a session's failure (B134): 503 is the server's repository under
// maintenance, and 429, a proxy's rate limit, passes as it does (B164), 404 a project it has none of, the network and other server errors ErrUnavailable;
// a refused credential (401) and everything else are final.
func serverFailure(err error) error {
	if err == nil {
		return nil
	}
	var status *origin.StatusError
	var refused *origin.RefusalError
	var upstream *origin.UpstreamError
	named := error(nil)
	switch {
	case errors.As(err, &status) && (status.Status == http.StatusServiceUnavailable || status.Status == http.StatusTooManyRequests):
		named = fmt.Errorf("%w: %w", ErrHeld, ErrUnavailable)
	case errors.As(err, &status) && status.Status == http.StatusNotFound:
		named = ErrNoRepository
	case errors.As(err, &status) && status.Status >= http.StatusInternalServerError,
		errors.As(err, &upstream),
		errors.As(err, &refused) && refused.Reason == origin.ReasonStall:
		named = ErrUnavailable
	default:
		return fmt.Errorf("hostshare: the server's objects were refused: %w", err)
	}
	return fmt.Errorf("%w: %w", named, err)
}
