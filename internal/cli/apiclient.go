package cli

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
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
	// retryWait is how long the request of a run waits before its attempt after attempt (1, 2, ...).
	retryWait func(attempt int) time.Duration
}

// APIClientOptions configure an APIClient. ServerURL is the server's base URL without the API's
// path; RequestTimeout bounds each request with its answer's body (default 30 s, RES-001).
type APIClientOptions struct {
	ServerURL      string
	APIKey         string
	RequestTimeout time.Duration
	// RetryWait replaces the waits between the attempts of a run's request (tests); nil waits
	// requestRetryWait.
	RetryWait func(attempt int) time.Duration
	// Transport replaces Go's default transport (tests); nil takes the default.
	Transport http.RoundTripper
}

// defaultRequestTimeout bounds a request of the API when the options name none.
const defaultRequestTimeout = 30 * time.Second

// connectTimeout bounds a dial of the server, as http.DefaultTransport's does.
const connectTimeout = 30 * time.Second

// runsPageSize is how many runs `builder runs` lists.
const runsPageSize = 50

// serverTransport is the standard transport with connections that notice a silent server.
func serverTransport() *http.Transport {
	standard := http.DefaultTransport.(*http.Transport).Clone() //nolint:forcetypeassert // net/http's own
	return serverconn.Transport(standard, serverconn.Dialer(connectTimeout))
}

// ProbeDefaultRequests has the process's default transport notice a silent server: the generated
// commands (`builder api`) build their client themselves and take no transport.
func ProbeDefaultRequests() {
	http.DefaultTransport = serverTransport()
}

// NewAPIClient answers a client, or an error for a missing key or a server URL that is not http
// or https.
func NewAPIClient(options *APIClientOptions) (*APIClient, error) {
	if options == nil || options.APIKey == "" {
		return nil, errors.New("api client: APIKey is required")
	}
	server, err := url.Parse(options.ServerURL)
	if err != nil || (server.Scheme != "http" && server.Scheme != "https") || server.Host == "" {
		return nil, fmt.Errorf("api client: server URL %q is not an http or https URL", options.ServerURL)
	}
	timeout := options.RequestTimeout
	if timeout <= 0 {
		timeout = defaultRequestTimeout
	}
	transport := options.Transport
	if transport == nil {
		transport = serverTransport()
	}
	generated, err := apiclient.New(&client.Options{
		BaseURL: server.JoinPath("api", "v1").String(),
		APIKey:  options.APIKey,
		// The generated client's RequestTimeout bounds its socket only; the REST calls need a
		// client of their own whose timeout covers the answer's body.
		HTTP:           &http.Client{Timeout: timeout, Transport: netfail.Transport(transport)},
		RequestTimeout: timeout,
	})
	if err != nil {
		return nil, fmt.Errorf("api client: %w", err)
	}
	retryWait := options.RetryWait
	if retryWait == nil {
		retryWait = requestRetryWait
	}
	return &APIClient{client: generated, retryWait: retryWait}, nil
}

// The attempts of a run's request (B131): at most maximumRequestAttempts, the n-th retry after
// requestRetryWait(n), within the request's own bound (requestTimeout).
const maximumRequestAttempts = 6

// requestRetryWait is 1, 2, 4 s, then the 5 s a paused server's Retry-After asks.
func requestRetryWait(attempt int) time.Duration {
	return min(time.Second<<(attempt-1), 5*time.Second)
}

// RequestRun requests a run under the request's id, and sends the request again with the same
// id when the server answers 502, 503 or 504 (a pause after a commit whose outcome is unknown,
// B81) or the answer never came: the server answers a repeat with the run the first request
// created, so a retry never makes a second run (B131). Any other refusal is final, and so is a
// failure no wait can heal (see retryable).
func (c *APIClient) RequestRun(ctx context.Context, request RunRequest) (RequestedRun, error) {
	if request.RequestID == uuid.Nil {
		return RequestedRun{}, errors.New("the request of a run needs a request id")
	}
	body := api.RequestRunRequest{Project: request.Project, Recipe: request.Recipe, RequestID: &request.RequestID}
	if request.Ref != "" {
		body.Ref = &request.Ref
	}
	if request.Fresh {
		body.Fresh = &request.Fresh
	}
	if request.Line != "" {
		body.Line = &request.Line
	}
	for attempt := 1; ; attempt++ {
		requested, err := c.client.RequestRun(ctx, body, nil)
		if err == nil {
			return RequestedRun{Run: toRun(requested.Run), RefName: requested.RefName, PushToken: valueOf(requested.PushToken)}, nil
		}
		if body.Line != nil && unknownToServer(err, "line") {
			// a server of an earlier release, which supersedes nothing: the same request without it
			body.Line = nil
			attempt--
			continue
		}
		if attempt == maximumRequestAttempts || !retryable(ctx, err) {
			return RequestedRun{}, err
		}
		wait := c.retryWait(attempt)
		if request.Retrying != nil {
			request.Retrying(attempt+1, wait, err)
		}
		if err := patience.Pause(ctx, wait); err != nil {
			return RequestedRun{}, errors.Join(err, fmt.Errorf("the request of a run: %w", ctx.Err()))
		}
	}
}

// unknownToServer says whether the server refused a request for the member field alone, which it
// does not know.
func unknownToServer(err error, field string) bool {
	var refusal *client.Error
	return errors.As(err, &refusal) && refusal.Status == http.StatusBadRequest && len(refusal.Fields) == 1 && refusal.Fields[field] == "unknown field"
}

// retryable says whether a run's request may be sent again: the server answered that it cannot
// serve now (502, 503, 504), the transport's own resend of an attempt met its Idempotency-Key
// (not_replayable, in_progress), or
// no answer came while ctx still lives and the failure may heal within the request's bound: a
// refused connection or a timeout (a server that restarts), not a host that does not resolve or a
// TLS handshake that failed (see netfail.Unhealable).
func retryable(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return false
	}
	var refusal *client.Error
	if client.IsNotReplayable(err) || (errors.As(err, &refusal) && refusal.Code == livewire.CodeInProgress) {
		// net/http sent an attempt again by itself, under the attempt's Idempotency-Key, after
		// its answer was lost on a reused connection: the server ran it and refuses to replay an
		// answer that held a push token, or still runs it. The next attempt carries a key of its
		// own and is answered by the request id, once the first committed (B131).
		return true
	}
	if errors.As(err, &refusal) {
		switch refusal.Status {
		case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
			return true
		}
		return false
	}
	return !netfail.Unhealable(err) // a transport failure: the request may or may not have reached the server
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
