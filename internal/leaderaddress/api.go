package leaderaddress

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/govengers/builder/internal/retryafter"
)

// The package asks the cluster's API five questions on two kinds of object, so it speaks them
// itself: client-go would add tens of megabytes to the server for them. The types hold the fields
// it reads and writes, named as the API's (the tests decode them as the API's own).
type (
	objectMeta struct {
		Name            string            `json:"name"`
		Namespace       string            `json:"namespace,omitempty"`
		UID             string            `json:"uid,omitempty"`
		ResourceVersion string            `json:"resourceVersion,omitempty"`
		Labels          map[string]string `json:"labels,omitempty"`
		Annotations     map[string]string `json:"annotations,omitempty"`
		OwnerReferences []ownerReference  `json:"ownerReferences,omitempty"`
	}
	ownerReference struct {
		APIVersion string `json:"apiVersion"`
		Kind       string `json:"kind"`
		Name       string `json:"name"`
		UID        string `json:"uid"`
	}
	service struct {
		Metadata objectMeta `json:"metadata"`
		Spec     struct {
			Selector map[string]string `json:"selector,omitempty"`
			Ports    []struct {
				Name string `json:"name,omitempty"`
			} `json:"ports,omitempty"`
		} `json:"spec"`
	}
	endpointSlice struct {
		APIVersion  string         `json:"apiVersion"`
		Kind        string         `json:"kind"`
		Metadata    objectMeta     `json:"metadata"`
		AddressType string         `json:"addressType"`
		Endpoints   []endpoint     `json:"endpoints"`
		Ports       []endpointPort `json:"ports"`
	}
	endpoint struct {
		Addresses  []string   `json:"addresses"`
		Conditions conditions `json:"conditions"`
	}
	conditions struct {
		Ready       bool `json:"ready"`
		Serving     bool `json:"serving"`
		Terminating bool `json:"terminating"`
	}
	endpointPort struct {
		Name     string `json:"name"`
		Port     int32  `json:"port"`
		Protocol string `json:"protocol"`
	}
	sliceList struct {
		Items []endpointSlice `json:"items"`
	}
)

const (
	// serviceAccountDirectory is where a pod finds its account's token and the API's authority.
	serviceAccountDirectory = "/var/run/secrets/kubernetes.io/serviceaccount"
	// answerLimit bounds an answer of the API.
	answerLimit = 1 << 20
)

// errNotFound is an object the API has none of.
var errNotFound = errors.New("leaderaddress: not found")

// The pings of a silent connection: a node that died says nothing on its connections, and a
// takeover lives in seconds.
const (
	pingAfter  = 5 * time.Second
	pingAnswer = 5 * time.Second
	// idleLimit closes a connection nothing uses: one whose requests timed out stays open while
	// the API answers its pings.
	idleLimit = 30 * time.Second
)

// statusError is an answer of the API that is no success.
type statusError struct {
	status  int
	message string
	// retryAfter is the wait a rate limit (429) named, 0 otherwise.
	retryAfter time.Duration
}

func (e *statusError) Error() string {
	return fmt.Sprintf("the cluster's API answered %d: %s", e.status, e.message)
}

// API is the cluster's API as a pod reaches it.
type API struct {
	base      *url.URL
	tokenFile string
	// authorityFile, "" for a client of the caller's, holds the authority the client trusts.
	authorityFile string
	mutex         sync.Mutex
	authority     []byte
	client        *http.Client
}

// NewAPI is the API at server, asked with client and the token tokenFile holds, which is read at
// every request: the cluster renews it.
func NewAPI(server string, client *http.Client, tokenFile string) (*API, error) {
	base, err := url.Parse(server)
	if err != nil || base.Host == "" || client == nil || tokenFile == "" {
		return nil, errors.New("leaderaddress: the API needs its server's URL, a client and the token's file")
	}
	return &API{base: base, client: client, tokenFile: tokenFile}, nil
}

// InCluster is the API of the cluster this pod runs in, as its service account: only its own
// authority is trusted, no proxy of the environment is used and no redirect followed.
func InCluster() (*API, error) {
	return inCluster(serviceAccountDirectory, os.Getenv("KUBERNETES_SERVICE_HOST"), os.Getenv("KUBERNETES_SERVICE_PORT"))
}

func inCluster(directory, host, port string) (*API, error) {
	if host == "" || port == "" {
		return nil, errors.New("leaderaddress: no pod of a cluster: KUBERNETES_SERVICE_HOST and KUBERNETES_SERVICE_PORT are not set")
	}
	base, err := url.Parse("https://" + net.JoinHostPort(host, port))
	if err != nil {
		return nil, fmt.Errorf("leaderaddress: the API's address: %w", err)
	}
	api := &API{base: base, tokenFile: filepath.Join(directory, "token"), authorityFile: filepath.Join(directory, "ca.crt")}
	if _, err := api.trusting(); err != nil {
		return nil, err
	}
	return api, nil
}

// trusting is the client of the next request: the caller's, or one that trusts the authority the
// file holds now. The cluster renews it, and a new one takes new connections.
func (a *API) trusting() (*http.Client, error) {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	if a.authorityFile == "" {
		return a.client, nil
	}
	authority, err := os.ReadFile(a.authorityFile)
	if err != nil {
		return nil, fmt.Errorf("leaderaddress: read the API's authority: %w", err)
	}
	if a.client != nil && bytes.Equal(authority, a.authority) {
		return a.client, nil
	}
	trusted := x509.NewCertPool()
	if !trusted.AppendCertsFromPEM(authority) {
		return nil, errors.New("leaderaddress: the API's authority holds no certificate")
	}
	if a.client != nil {
		a.client.CloseIdleConnections()
	}
	a.authority = authority
	a.client = &http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{RootCAs: trusted, MinVersion: tls.VersionTLS12}, ForceAttemptHTTP2: true, IdleConnTimeout: idleLimit,
			HTTP2: &http.HTTP2Config{SendPingTimeout: pingAfter, PingTimeout: pingAnswer},
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return a.client, nil
}

// leave drops the client of a request that ran into its time: its connection may be one nobody
// answers on, so the next request takes a transport of its own and dials. Closing idle connections
// alone would miss it: HTTP/2 frees the cancelled stream only after RoundTrip has returned.
func (a *API) leave(client *http.Client) {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	client.CloseIdleConnections()
	if a.authorityFile != "" && a.client == client {
		a.client = nil
	}
}

// asked is one request: the object's path, what is sent (nil for nothing) and what takes the
// answer (nil for nothing).
type asked struct {
	method string
	path   string
	query  url.Values
	send   any
	take   any
}

// do sends a request; the context bounds it.
func (a *API) do(ctx context.Context, asked asked) (err error) {
	token, err := os.ReadFile(a.tokenFile)
	if err != nil {
		return fmt.Errorf("read the service account's token: %w", err)
	}
	var body io.Reader
	if asked.send != nil {
		encoded, err := json.Marshal(asked.send)
		if err != nil {
			return err
		}
		body = bytes.NewReader(encoded)
	}
	target := a.base.JoinPath(asked.path)
	target.RawQuery = asked.query.Encode()
	request, err := http.NewRequestWithContext(ctx, asked.method, target.String(), body)
	if err != nil {
		return err
	}
	request.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))
	request.Header.Set("Accept", "application/json")
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	client, err := a.trusting()
	if err != nil {
		return err
	}
	defer func() {
		if ctx.Err() != nil {
			a.leave(client)
		}
	}()
	response, err := client.Do(request)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, response.Body.Close()) }()
	return read(response, asked.take)
}

// read takes a success's answer into take (nil for none) and says what another one was.
func read(response *http.Response, take any) error {
	answer := io.LimitReader(response.Body, answerLimit)
	switch {
	case response.StatusCode == http.StatusNotFound:
		return errNotFound
	case response.StatusCode < 200 || response.StatusCode > 299:
		// the API's Status object says why: a conflict, a refused account
		var status struct {
			Message string `json:"message"`
		}
		_ = json.NewDecoder(answer).Decode(&status) // without it the status code says it
		refused := &statusError{status: response.StatusCode, message: status.Message}
		if response.StatusCode == http.StatusTooManyRequests {
			refused.retryAfter, _ = retryafter.Of(response.Header)
		}
		return refused
	case take == nil:
		return nil
	}
	return json.NewDecoder(answer).Decode(take)
}

func servicePath(namespace, name string) string {
	return "/api/v1/namespaces/" + url.PathEscape(namespace) + "/services/" + url.PathEscape(name)
}

func slicesPath(namespace string) string {
	return "/apis/discovery.k8s.io/v1/namespaces/" + url.PathEscape(namespace) + "/endpointslices"
}
