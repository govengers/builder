package cli

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire/client"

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
}

// defaultRequestTimeout bounds a request of the API when the options name none.
const defaultRequestTimeout = 30 * time.Second

// runsPageSize is how many runs `builder runs` lists.
const runsPageSize = 50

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
	generated, err := apiclient.New(&client.Options{
		BaseURL: server.JoinPath("api", "v1").String(),
		APIKey:  options.APIKey,
		// The generated client's RequestTimeout bounds its socket only; the REST calls need a
		// client of their own whose timeout covers the answer's body.
		HTTP:           &http.Client{Timeout: timeout},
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

// RequestRun requests a run under one request id it makes for this call, and sends the request
// again with the same id when the server answers 502, 503 or 504 (a pause after a commit whose
// outcome is unknown, B81) or the answer never came: the server answers a repeat with the run the
// first request created, so a retry never makes a second run (B131). Any other refusal is final.
func (c *APIClient) RequestRun(ctx context.Context, request RunRequest) (RequestedRun, error) {
	requestID, err := uuid.NewV7()
	if err != nil {
		return RequestedRun{}, fmt.Errorf("make a request id: %w", err)
	}
	body := api.RequestRunRequest{Project: request.Project, Recipe: request.Recipe, RequestID: &requestID}
	if request.Ref != "" {
		body.Ref = &request.Ref
	}
	if request.Fresh {
		body.Fresh = &request.Fresh
	}
	for attempt := 1; ; attempt++ {
		requested, err := c.client.RequestRun(ctx, body, nil)
		if err == nil {
			return RequestedRun{Run: toRun(requested.Run), RefName: requested.RefName, PushToken: valueOf(requested.PushToken)}, nil
		}
		if attempt == maximumRequestAttempts || !retryable(ctx, err) {
			return RequestedRun{}, err
		}
		if err := waitFor(ctx, c.retryWait(attempt)); err != nil {
			return RequestedRun{}, errors.Join(err, fmt.Errorf("the request of a run: %w", ctx.Err()))
		}
	}
}

// retryable says whether a run's request may be sent again: the server answered that it cannot
// serve now (502, 503, 504), or no answer came while ctx still lives.
func retryable(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return false
	}
	var refusal *client.Error
	if errors.As(err, &refusal) {
		switch refusal.Status {
		case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
			return true
		}
		return false
	}
	return true // a transport failure: the request may or may not have reached the server
}

// waitFor waits wait, or until ctx ends.
func waitFor(ctx context.Context, wait time.Duration) error {
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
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
		ExitCode: item.ExitCode, Summary: item.Summary, CreatedAt: item.CreatedAt, QueuedAt: item.QueuedAt,
		StartedAt: item.StartedAt, FinishedAt: item.FinishedAt, CancelledAt: item.CancelledAt,
		StageDurations: toStageDurations(item.StageDurations),
		Replayed:       item.Replayed, SavedSeconds: item.SavedSeconds, MaintenanceUntil: item.MaintenanceUntil,
	}
	if item.SourceRun != nil {
		run.SourceRun = item.SourceRun.String()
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
