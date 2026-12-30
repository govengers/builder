package cli

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire"
	"github.com/govengers/livewire/client"

	"github.com/govengers/builder/internal/netfail"
	"github.com/govengers/builder/internal/patience"
	"github.com/govengers/builder/internal/serverconn"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// APIClient is API on the generated client of the server's API (pkg/apiclient).
type APIClient struct {
	client *apiclient.Client
	// patience bounds how long the request of a run is tried, recovery how long after an
	// interrupt while the server may have made the run.
	patience patience.Limits
	recovery time.Duration
	trust    *netfail.Trust
}

// APIClientOptions configure an APIClient. ServerURL is the server's base URL without the API's
// path; RequestTimeout bounds each request with its answer's body (default 30 s, RES-001).
type APIClientOptions struct {
	ServerURL string
	APIKey    string
	// Version is the CLI's release, sent as `User-Agent: builder/<version>` with every request,
	// so the server's events say who is behind; empty is "dev".
	Version        string
	RequestTimeout time.Duration
	// Patience bounds how long the request of a run is tried while the server is away or answers
	// that it cannot serve (B131); zero values take patience's defaults, 5 minutes.
	Patience patience.Limits
	// Recovery bounds how long after an interrupt a run's request is still tried while the
	// server may have made the run (default 30 s).
	Recovery time.Duration
	// Transport replaces Go's default transport (tests); nil takes the default.
	Transport http.RoundTripper
	// Trust hears of a verified certificate and, after one, lets a request outlast one that does
	// not verify; nil hears nothing.
	Trust *netfail.Trust
}

// defaultRequestTimeout bounds a request of the API when the options name none.
const defaultRequestTimeout = 30 * time.Second

// connectTimeout bounds a dial of the server, as http.DefaultTransport's does.
const connectTimeout = 30 * time.Second

// defaultRecovery is how long an interrupted request of a run still looks for the run it may
// have made.
const defaultRecovery = 30 * time.Second

// runsPageSize is how many runs `builder runs` lists.
const runsPageSize = 50

// serverTransport is the standard transport with connections that notice a silent server,
// dialled raced (B181) with dialer.
func serverTransport(dialer *net.Dialer) *http.Transport {
	standard := http.DefaultTransport.(*http.Transport).Clone() //nolint:forcetypeassert // net/http's own
	transport := serverconn.Transport(standard, dialer)
	transport.DialContext = serverconn.Raced(dialer)
	return transport
}

// ProbeDefaultRequests has the process's default transport notice a silent server: the generated
// commands (`builder api`) build their client themselves and take no transport.
func ProbeDefaultRequests() {
	http.DefaultTransport = serverTransport(serverconn.Dialer(connectTimeout))
}

// NewAPIClient answers a client, or an error for a missing key or a server URL that is not http
// or https.
func NewAPIClient(options *APIClientOptions) (*APIClient, error) {
	if options == nil || options.APIKey == "" {
		return nil, errors.New("api client: APIKey is required")
	}
	server, err := url.Parse(options.ServerURL)
	if err != nil || (server.Scheme != "http" && server.Scheme != "https") || server.Host == "" {
		return nil, errors.New("api client: the server URL is not an http or https URL") // never named: it may carry a secret
	}
	if port := server.Port(); port != "" {
		if number, err := strconv.ParseUint(port, 10, 16); err != nil || number == 0 {
			return nil, fmt.Errorf("api client: the server URL's port %q is not between 1 and 65535", port)
		}
	}
	timeout := options.RequestTimeout
	if timeout <= 0 {
		timeout = defaultRequestTimeout
	}
	transport := options.Transport
	if transport == nil {
		transport = serverTransport(serverconn.Dialer(connectTimeout))
	}
	generated, err := apiclient.New(&client.Options{
		BaseURL: server.JoinPath("api", "v1").String(),
		APIKey:  options.APIKey,
		// The generated client's RequestTimeout bounds its socket only; the REST calls need a
		// client of their own whose timeout covers the answer's body.
		HTTP:           &http.Client{Timeout: timeout, Transport: heeding(NamedTransport(options.Trust.Watching(netfail.Transport(transport)), options.Version))},
		RequestTimeout: timeout,
	})
	if err != nil {
		return nil, fmt.Errorf("api client: %w", err)
	}
	recovery := options.Recovery
	if recovery <= 0 {
		recovery = defaultRecovery
	}
	return &APIClient{client: generated, patience: options.Patience, recovery: recovery, trust: options.Trust}, nil
}

// UserAgent names the CLI's release in its requests; empty is "dev".
func UserAgent(version string) string { return "builder/" + cmp.Or(version, "dev") }

// NamedTransport sends every request with the CLI's release as its User-Agent.
func NamedTransport(base http.RoundTripper, version string) http.RoundTripper {
	return userAgent{base: base, value: UserAgent(version)}
}

type userAgent struct {
	base  http.RoundTripper
	value string
}

func (u userAgent) RoundTrip(request *http.Request) (*http.Response, error) {
	request = request.Clone(request.Context()) // a RoundTripper leaves the caller's request alone
	request.Header.Set("User-Agent", u.value)
	return u.base.RoundTrip(request)
}

// requestBody is what the request of a run sends.
func requestBody(request RunRequest) api.RequestRunRequest {
	body := api.RequestRunRequest{Project: request.Project, Recipe: request.Recipe, RequestID: &request.RequestID}
	if request.Ref != "" {
		body.Ref = &request.Ref
	}
	if request.Fresh {
		body.Fresh = &request.Fresh
	}
	if request.First {
		body.First = &request.First
	}
	// never left out for a server that does not know it, unlike the line: without it the run would
	// not yield, which is what its caller asked for
	if request.Last {
		body.Last = &request.Last
	}
	if request.Line != "" {
		body.Line = &request.Line
	}
	return body
}

// RequestRun requests a run under the request's id, and sends the request again with the same
// id while the server is away or gives no answer, as long as the client's patience: the server
// answers a repeat with the run the first request created, so a retry never makes a second run
// (B131). What is tried again, requestFailure says.
func (c *APIClient) RequestRun(ctx context.Context, request RunRequest) (RequestedRun, error) {
	if request.RequestID == uuid.Nil {
		return RequestedRun{}, errors.New("the request of a run needs a request id")
	}
	body := requestBody(request)
	attempts := ctx
	if request.FinishAttempts {
		outliving, stop := outlive(ctx, c.recovery)
		defer stop()
		attempts = outliving
	}
	var requested *api.RequestedRunItem
	// unresolved says that an attempt before the one on its way may have made the run
	unresolved := false
	row := ride{
		limits: c.patience, classify: c.requestFailure, lost: request.Lost, back: request.Back,
		open: func(err error, sent bool) bool {
			open := fateOf(err, sent) == unknownFate
			unresolved = unresolved || open
			return open
		},
		searching: request.Searching, recovery: c.recovery, doubt: c.trust.Doubt(), alone: request.Alone,
	}
	if row.lost == nil {
		row.lost = func(error, time.Duration) {}
	}
	send := func(attempt context.Context) (*api.RequestedRunItem, error) {
		sent := body // a second request may still be on its way while the line is dropped
		return beside(attempt, func(ctx context.Context) (*api.RequestedRunItem, error) {
			return c.client.RequestRun(ctx, sent, nil)
		})
	}
	open, err := row.run(ctx, attempts, func(attempt context.Context) (err error) {
		requested, err = send(attempt)
		if body.Line != nil && unknownToServer(err, "line") {
			// a server of an earlier release, which supersedes nothing: the same request without it
			body.Line = nil
			anew(attempt)
			if ended := ctx.Err(); ended != nil && !unresolved {
				return ended // a caller who gave up is owed no further request while nothing is open
			}
			requested, err = send(attempt)
		}
		if err == nil && requested.Run.ID == uuid.Nil {
			return errNoRun
		}
		return err
	})
	if err != nil && open {
		err = fmt.Errorf("%w (%w)", errRunLeft, err)
	}
	if err != nil {
		return RequestedRun{}, sayingWhyNotLast(err)
	}
	return RequestedRun{Run: toRun(requested.Run), RefName: requested.RefName, PushToken: valueOf(requested.PushToken)}, nil
}

// sayingWhyNotLast puts the server's reason for refusing to run last before its refusal, whose
// text names no member.
func sayingWhyNotLast(err error) error {
	var refusal *client.Error
	if errors.As(err, &refusal) && refusal.Fields["last"] != "" {
		return fmt.Errorf("--last %s: %w", refusal.Fields["last"], err)
	}
	return err
}

// unknownToServer says whether the server refused a request for the member field alone, which it
// does not know.
func unknownToServer(err error, field string) bool {
	var refusal *client.Error
	return errors.As(err, &refusal) && refusal.Status == http.StatusBadRequest && len(refusal.Fields) == 1 && refusal.Fields[field] == "unknown field"
}

// errRunLeft ends a request of a run that failed while the server may have made the run, whether
// it was interrupted or its patience ran out.
var errRunLeft = errors.New("a run may have been made and was not cancelled: builder runs")

// errNoRun is an answer of success that names no run, as something other than the server gives.
var errNoRun = errors.New("the server's answer to the request of the run names no run")

// requestFailure says whether a run's request may be sent again: nobody serves (502, 503, 504),
// no answer came and the failure may heal (a refused connection or a timeout, not a host that
// does not resolve or a TLS handshake that failed, see netfail.Trust.Unhealable), an answer came that
// does not decode, or the transport's own resend of an attempt met its Idempotency-Key
// (not_replayable, in_progress). Any other refusal is final.
func (c *APIClient) requestFailure(err error) (unanswered, again bool) {
	var refusal *client.Error
	if client.IsNotReplayable(err) || (errors.As(err, &refusal) && refusal.Code == livewire.CodeInProgress) {
		// net/http sent an attempt again by itself, under the attempt's Idempotency-Key, after
		// its answer was lost on a reused connection: the server ran it and refuses to replay an
		// answer that held a push token, or still runs it. The next attempt carries a key of its
		// own and is answered by the request id, once the first committed (B131).
		return false, true
	}
	if errors.As(err, &refusal) {
		away := noServer(refusal)
		return away, away
	}
	return noAnswer(c.trust, err), !c.trust.Unhealable(err) // the request may or may not have reached the server
}

// Run reads one run.
func (c *APIClient) Run(ctx context.Context, id string) (Run, error) {
	runID, err := parseRunID(id)
	if err != nil {
		return Run{}, err
	}
	run, err := c.client.GetRunsItem(ctx, apiclient.RunsItemParameters{ID: runID})
	if err != nil {
		return Run{}, err
	}
	return toRun(*run), nil
}

// WatchRun subscribes to the run on the client's live connection.
func (c *APIClient) WatchRun(ctx context.Context, id string) (<-chan Run, error) {
	runID, err := parseRunID(id)
	if err != nil {
		return nil, err
	}
	pushes, err := c.client.SubscribeRunsItem(ctx, apiclient.RunsItemParameters{ID: runID})
	if err != nil {
		return nil, fmt.Errorf("watch run %s: %w", id, err)
	}
	runs := make(chan Run)
	go func() {
		defer close(runs)
		defer func() { _ = recover() }() // the watch ends; its caller reads the run by itself
		for push := range pushes {
			if push.Kind == livewire.PushError {
				return
			}
			select {
			case runs <- toRun(push.Data):
			case <-ctx.Done():
				return
			}
		}
	}()
	return runs, nil
}

// FirstFailure subscribes to the run and answers its first red unit once it has one (B124).
func (c *APIClient) FirstFailure(ctx context.Context, id string) (*api.FirstFailure, error) {
	runID, err := parseRunID(id)
	if err != nil {
		return nil, err
	}
	subscription, cancel := context.WithCancel(ctx)
	defer cancel()
	pushes, err := c.client.SubscribeRunsItem(subscription, apiclient.RunsItemParameters{ID: runID})
	if err != nil {
		return nil, err
	}
	for push := range pushes {
		if push.Kind == livewire.PushError {
			return nil, push.Err
		}
		if push.Data.FirstFailure != nil {
			return push.Data.FirstFailure, nil
		}
	}
	return nil, cmp.Or(ctx.Err(), errors.New("the subscription of the run ended"))
}

// RunParts reads a split run's parts.
func (c *APIClient) RunParts(ctx context.Context, id string) ([]Run, error) {
	runID, err := parseRunID(id)
	if err != nil {
		return nil, err
	}
	page, err := c.client.GetRunParts(ctx, apiclient.RunPartsParameters{ID: runID})
	if err != nil {
		return nil, err
	}
	parts := make([]Run, 0, len(page.Items))
	for _, item := range page.Items {
		parts = append(parts, toRun(item))
	}
	return parts, nil
}

// CancelRun cancels a run.
func (c *APIClient) CancelRun(ctx context.Context, id string) (Run, error) {
	runID, err := parseRunID(id)
	if err != nil {
		return Run{}, err
	}
	run, err := c.client.CancelRun(ctx, apiclient.CancelRunParameters{ID: runID}, nil)
	if err != nil {
		return Run{}, err
	}
	return toRun(*run), nil
}

// Runs lists the newest runs under filter, at most runsPageSize.
func (c *APIClient) Runs(ctx context.Context, filter RunFilter) ([]Run, error) {
	page, err := c.client.GetRuns(ctx, apiclient.RunsListQuery{Filter: runsFilter(filter), Limit: runsPageSize})
	if err != nil {
		return nil, err
	}
	runs := make([]Run, 0, len(page.Items))
	for _, item := range page.Items {
		runs = append(runs, toRun(item))
	}
	return runs, nil
}

func parseRunID(id string) (uuid.UUID, error) {
	runID, err := uuid.Parse(id)
	if err != nil {
		return uuid.Nil, fmt.Errorf("run id %q is not a UUID", id)
	}
	return runID, nil
}

// runsFilter is the filter document of filter, or nil for no filter.
func runsFilter(filter RunFilter) *apiclient.RunsFilter {
	var conditions []client.Node[apiclient.RunsField]
	if filter.Project != "" {
		conditions = append(conditions, apiclient.RunsProjectEqual(filter.Project))
	}
	if filter.State != "" {
		conditions = append(conditions, apiclient.RunsStateEqual(apiclient.RunsState(filter.State)))
	}
	switch len(conditions) {
	case 0:
		return nil
	case 1:
		return &apiclient.RunsFilter{Where: &conditions[0]}
	default:
		return &apiclient.RunsFilter{Where: new(client.And(conditions...))}
	}
}

func toRun(item api.RunItem) Run {
	run := Run{
		ID: item.ID.String(), Project: item.Project, Recipe: item.Recipe, State: RunState(item.State),
		Verdict: Verdict(valueOf(item.Verdict)), Commit: valueOf(item.Commit), Tree: valueOf(item.Tree),
		ExitCode: item.ExitCode, TimedOut: item.TimedOut, Summary: item.Summary, CreatedAt: item.CreatedAt, QueuedAt: item.QueuedAt,
		StartedAt: item.StartedAt, FinishedAt: item.FinishedAt, CancelledAt: item.CancelledAt,
		StageDurations: toStageDurations(item.StageDurations),
		Load:           item.Load,
		FirstFailure:   item.FirstFailure,
		Agent:          valueOf(item.AgentName),
		Moved:          item.Moved,
		Replayed:       item.Replayed, SavedSeconds: item.SavedSeconds, MaintenanceUntil: item.MaintenanceUntil,
		WaitingFor: string(valueOf(item.WaitingFor)), WaitingFailure: valueOf(item.WaitingFailure),
	}
	if item.SourceRun != nil {
		run.SourceRun = item.SourceRun.String()
	}
	if item.ParentRun != nil {
		run.ParentRun = item.ParentRun.String()
	}
	if item.AgentID != nil {
		run.AgentID = item.AgentID.String()
	}
	run.Part, run.ShardIndex, run.ShardTotal, run.Split = valueOf(item.Part), item.ShardIndex, item.ShardTotal, item.Parts != nil && item.ParentRun == nil
	if run.Split {
		run.Declared = item.Parts
	}
	return run
}

func toStageDurations(durations []api.StageDuration) []StageDuration {
	if len(durations) == 0 {
		return nil
	}
	converted := make([]StageDuration, 0, len(durations))
	for _, duration := range durations {
		converted = append(converted, StageDuration{Stage: string(duration.Stage), Milliseconds: duration.Milliseconds})
	}
	return converted
}

func valueOf[T any](pointer *T) T {
	var zero T
	if pointer == nil {
		return zero
	}
	return *pointer
}
