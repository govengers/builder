package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/google/uuid"
)

// RESTClient is a hand-written client of the run routes of "API of M1". It is temporary: it
// stands in until the generated client (pkg/apiclient, work package W1) exists, and is then
// replaced by an adapter over that client.
type RESTClient struct {
	base       *url.URL
	apiKey     string
	httpClient *http.Client
}

// RESTClientOptions configure a RESTClient; Timeout bounds each request (default 30 s).
type RESTClientOptions struct {
	ServerURL string
	APIKey    string
	Timeout   time.Duration
}

const (
	defaultRequestTimeout = 30 * time.Second
	listLimit             = 50
	maximumAnswerBytes    = 4 << 20
)

// NewRESTClient answers a client, or an error for a missing key or a server URL that is not http
// or https.
func NewRESTClient(options *RESTClientOptions) (*RESTClient, error) {
	if options == nil || options.APIKey == "" {
		return nil, errors.New("rest client: APIKey is required")
	}
	base, err := url.Parse(options.ServerURL)
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") || base.Host == "" {
		return nil, fmt.Errorf("rest client: server URL %q is not an http or https URL", options.ServerURL)
	}
	timeout := options.Timeout
	if timeout <= 0 {
		timeout = defaultRequestTimeout
	}
	return &RESTClient{base: base.JoinPath("api", "v1"), apiKey: options.APIKey, httpClient: &http.Client{Timeout: timeout}}, nil
}

// APIError is an answer of the server that refuses a request: its status and the code and
// message of livewire's error body.
type APIError struct {
	Status  int
	Code    string
	Message string
}

func (e *APIError) Error() string {
	if e.Code == "" {
		return fmt.Sprintf("the server answered HTTP %d", e.Status)
	}
	return fmt.Sprintf("the server answered HTTP %d %s: %s", e.Status, e.Code, e.Message)
}

// wireRun is a run as the API encodes it; nullable fields are pointers.
type wireRun struct {
	ID          string     `json:"id"`
	Project     string     `json:"project"`
	Recipe      string     `json:"recipe"`
	State       RunState   `json:"state"`
	Verdict     *Verdict   `json:"verdict"`
	Commit      *string    `json:"commit"`
	Tree        *string    `json:"tree"`
	ExitCode    *int       `json:"exitCode"`
	Summary     string     `json:"summary"`
	CreatedAt   time.Time  `json:"createdAt"`
	QueuedAt    *time.Time `json:"queuedAt"`
	StartedAt   *time.Time `json:"startedAt"`
	FinishedAt  *time.Time `json:"finishedAt"`
	CancelledAt *time.Time `json:"cancelledAt"`
}

func (w wireRun) toRun() Run {
	return Run{
		ID: w.ID, Project: w.Project, Recipe: w.Recipe, State: w.State, Verdict: valueOf(w.Verdict),
		Commit: valueOf(w.Commit), Tree: valueOf(w.Tree), ExitCode: w.ExitCode, Summary: w.Summary,
		CreatedAt: w.CreatedAt, QueuedAt: w.QueuedAt, StartedAt: w.StartedAt, FinishedAt: w.FinishedAt, CancelledAt: w.CancelledAt,
	}
}

func valueOf[T any](pointer *T) T {
	var zero T
	if pointer == nil {
		return zero
	}
	return *pointer
}

// RequestRun is `POST /api/v1/runs`.
func (c *RESTClient) RequestRun(ctx context.Context, request RunRequest) (RequestedRun, error) {
	body := map[string]any{"project": request.Project, "recipe": request.Recipe}
	if request.Ref != "" {
		body["ref"] = request.Ref
	}
	var answer struct {
		Run       wireRun `json:"run"`
		RefName   string  `json:"refName"`
		PushToken *string `json:"pushToken"`
	}
	if err := c.call(ctx, http.MethodPost, c.base.JoinPath("runs"), body, &answer); err != nil {
		return RequestedRun{}, err
	}
	return RequestedRun{Run: answer.Run.toRun(), RefName: answer.RefName, PushToken: valueOf(answer.PushToken)}, nil
}

// Run is `GET /api/v1/runs/{id}`.
func (c *RESTClient) Run(ctx context.Context, id string) (Run, error) {
	var answer wireRun
	if err := c.call(ctx, http.MethodGet, c.base.JoinPath("runs", id), nil, &answer); err != nil {
		return Run{}, err
	}
	return answer.toRun(), nil
}

// CancelRun is `POST /api/v1/runs/{id}/cancel`.
func (c *RESTClient) CancelRun(ctx context.Context, id string) (Run, error) {
	var answer wireRun
	if err := c.call(ctx, http.MethodPost, c.base.JoinPath("runs", id, "cancel"), nil, &answer); err != nil {
		return Run{}, err
	}
	return answer.toRun(), nil
}

// Runs is `GET /api/v1/runs` with a livewire filter document, the newest first.
func (c *RESTClient) Runs(ctx context.Context, filter RunFilter) ([]Run, error) {
	address := c.base.JoinPath("runs")
	query := url.Values{"limit": {fmt.Sprint(listLimit)}}
	if document := filterDocument(filter); document != nil {
		encoded, err := json.Marshal(document)
		if err != nil {
			return nil, fmt.Errorf("encode the filter: %w", err)
		}
		query.Set("filter", string(encoded))
	}
	address.RawQuery = query.Encode()
	var answer struct {
		Items []wireRun `json:"items"`
	}
	if err := c.call(ctx, http.MethodGet, address, nil, &answer); err != nil {
		return nil, err
	}
	runs := make([]Run, 0, len(answer.Items))
	for _, item := range answer.Items {
		runs = append(runs, item.toRun())
	}
	return runs, nil
}

// filterDocument is the livewire filter document of filter, or nil for no filter.
func filterDocument(filter RunFilter) map[string]any {
	var conditions []map[string]any
	if filter.Project != "" {
		conditions = append(conditions, map[string]any{"field": "project", "op": "eq", "value": filter.Project})
	}
	if filter.State != "" {
		conditions = append(conditions, map[string]any{"field": "state", "op": "eq", "value": filter.State})
	}
	switch len(conditions) {
	case 0:
		return nil
	case 1:
		return map[string]any{"where": conditions[0]}
	default:
		return map[string]any{"where": map[string]any{"and": conditions}}
	}
}

// call sends one request and decodes its answer. Mutations carry a fresh Idempotency-Key, which
// livewire requires; none is retried, so none runs twice (RES-004).
func (c *RESTClient) call(ctx context.Context, method string, address *url.URL, body, answer any) error {
	request, err := c.newRequest(ctx, method, address, body)
	if err != nil {
		return err
	}
	response, err := c.httpClient.Do(request)
	if err != nil {
		return fmt.Errorf("%s %s: %w", method, address.Path, err)
	}
	defer func() { _ = response.Body.Close() }() // read-only
	content, err := io.ReadAll(io.LimitReader(response.Body, maximumAnswerBytes))
	if err != nil {
		return fmt.Errorf("%s %s: read the answer: %w", method, address.Path, err)
	}
	if response.StatusCode >= http.StatusBadRequest {
		return fmt.Errorf("%s %s: %w", method, address.Path, decodeAPIError(response.StatusCode, content))
	}
	if err := json.Unmarshal(content, answer); err != nil {
		return fmt.Errorf("%s %s: decode the answer: %w", method, address.Path, err)
	}
	return nil
}

func (c *RESTClient) newRequest(ctx context.Context, method string, address *url.URL, body any) (*http.Request, error) {
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("encode the request: %w", err)
		}
		reader = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(ctx, method, address.String(), reader)
	if err != nil {
		return nil, fmt.Errorf("%s %s: %w", method, address.Path, err)
	}
	request.Header.Set("Authorization", "Bearer "+c.apiKey)
	request.Header.Set("Accept", "application/json")
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	if method != http.MethodGet {
		key, err := uuid.NewV7()
		if err != nil {
			return nil, fmt.Errorf("idempotency key: %w", err)
		}
		request.Header.Set("Idempotency-Key", key.String())
	}
	return request, nil
}

func decodeAPIError(status int, content []byte) error {
	refusal := &APIError{Status: status}
	var body struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	if json.Unmarshal(content, &body) == nil {
		refusal.Code, refusal.Message = body.Code, body.Message
	}
	return refusal
}
