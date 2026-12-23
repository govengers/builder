package pods

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/distribution/reference"

	"github.com/govengers/builder/internal/model"
)

// manifestTypes are the manifests a digest is asked of: an image of one platform or an index of
// several, of which the node takes its own.
var manifestTypes = strings.Join([]string{
	"application/vnd.oci.image.index.v1+json", "application/vnd.oci.image.manifest.v1+json",
	"application/vnd.docker.distribution.manifest.list.v2+json", "application/vnd.docker.distribution.manifest.v2+json",
}, ", ")

// The default registry's references name another host than its API answers on.
const (
	defaultDomain = "docker.io"
	defaultHost   = "registry-1.docker.io"
	hubRealmHost  = "auth.docker.io"
)

// bodyLimit caps how much of an answer the registry client takes in (RES-005).
const bodyLimit = 4 << 20

// Digest asks the registry, not the node, for the manifest's digest, anew at every call (B91); the
// pod is created from that digest. A reference without a registry counts as a missing image.
func (p *Pods) Digest(ctx context.Context, value string) (string, error) {
	calling, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	began := time.Now()
	digest, err := p.digest(calling, value)
	if errors.Is(err, model.ErrImageMissing) {
		p.metrics.Observe(callImage, began, nil) // a missing image is an answer, not a failed call
	} else {
		p.metrics.Observe(callImage, began, err)
	}
	if err != nil {
		return "", fmt.Errorf("look image %s up: %w", value, err)
	}
	return digest, nil
}

func (p *Pods) digest(ctx context.Context, value string) (string, error) {
	named, err := registryReference(value)
	if err != nil {
		return "", errors.Join(err, model.ErrImageMissing)
	}
	wanted, pin := "latest", ""
	if pinned, ok := named.(reference.Digested); ok {
		wanted, pin = pinned.Digest().String(), pinned.Digest().String()
	} else if tagged, ok := named.(reference.Tagged); ok {
		wanted = tagged.Tag()
	}
	response, err := p.ask(ctx, http.MethodHead, named, "manifests/"+wanted)
	if err != nil {
		return "", err
	}
	digest := response.header.Get("Docker-Content-Digest")
	switch {
	case !imageID.MatchString(digest):
		return "", fmt.Errorf("the registry %s names no sha256 digest", reference.Domain(named))
	case pin != "" && digest != pin:
		return "", fmt.Errorf("the registry %s answers the digest %s for %s", reference.Domain(named), digest, pin)
	}
	return digest, nil
}

// answer is what a registry answers.
type answer struct {
	status int
	header http.Header
	body   []byte
}

// ask sends one request about named's repository, logging in when the registry asks for it, and
// answers a 200; model.ErrImageMissing for a 404.
func (p *Pods) ask(ctx context.Context, method string, named reference.Named, what string) (answer, error) {
	domain := reference.Domain(named)
	host := domain
	if domain == defaultDomain {
		host = defaultHost
	}
	address := "https://" + host + "/v2/" + reference.Path(named) + "/" + what
	response, err := p.send(ctx, method, address, "")
	if err != nil {
		return answer{}, err
	}
	if response.status == http.StatusUnauthorized {
		authorization, err := p.authorize(ctx, domain, host, response.header.Get("Www-Authenticate"))
		if err != nil {
			return answer{}, err
		}
		if response, err = p.send(ctx, method, address, authorization); err != nil {
			return answer{}, err
		}
	}
	switch response.status {
	case http.StatusOK:
		return response, nil
	case http.StatusNotFound:
		return answer{}, model.ErrImageMissing
	default:
		return answer{}, fmt.Errorf("the registry %s answers %d", domain, response.status)
	}
}

// send sends one request and reads its answer's body, within bodyLimit.
func (p *Pods) send(ctx context.Context, method, address, authorization string) (answer, error) {
	request, err := http.NewRequestWithContext(ctx, method, address, http.NoBody)
	if err != nil {
		return answer{}, err
	}
	request.Header.Set("Accept", manifestTypes)
	if authorization != "" {
		request.Header.Set("Authorization", authorization)
	}
	response, err := p.do(request)
	if err != nil {
		return answer{}, err
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, bodyLimit))
	if err := errors.Join(err, response.Body.Close()); err != nil {
		return answer{}, err
	}
	return answer{status: response.StatusCode, header: response.Header, body: body}, nil
}

// inURL are the parts of a URL that may be a secret: a user's login and the query, which in the
// address a registry redirects a blob to is the signature that gives access.
var inURL = regexp.MustCompile(`(://)[^/\s"]*@|\?[^\s"]*`)

// redacted is a text told without what of its URLs may be a secret.
func redacted(text string) string { return inURL.ReplaceAllString(text, "$1") }

// transportError is a failed request told without the secrets of its address: its text ends up in
// a run's summary. What it wraps is matched, never handed out: its parts carry the whole address.
type transportError struct{ cause error }

func (t transportError) Error() string { return redacted(t.cause.Error()) }

func (t transportError) Is(target error) bool { return errors.Is(t.cause, target) }

// do sends a request; every request of this package goes through it.
func (p *Pods) do(request *http.Request) (*http.Response, error) {
	response, err := p.options.HTTP.Do(request)
	if err != nil {
		return nil, transportError{err}
	}
	return response, nil
}

// maximumRedirects is how many redirects a lookup follows, as Go's own client does.
const maximumRedirects = 10

// keptSafe is client, nil for one bounded like every other call, that follows no redirect to
// plain HTTP and takes no login to another host than the one asked: registries redirect their
// blobs to stores of others, which get the request without it.
func keptSafe(client *http.Client) *http.Client {
	safe := http.Client{Timeout: callTimeout}
	if client != nil {
		safe = *client
	}
	safe.CheckRedirect = func(next *http.Request, via []*http.Request) error {
		switch {
		case len(via) >= maximumRedirects:
			return errors.New("too many redirects")
		case next.URL.Scheme != "https":
			return errors.New("a redirect to plain HTTP is not followed")
		case next.URL.Host != via[0].URL.Host:
			next.Header.Del("Authorization")
		}
		return nil
	}
	return &safe
}

// challengeValue is one name="value" of a Www-Authenticate header.
var challengeValue = regexp.MustCompile(`(\w+)="([^"]*)"`)

// authorize answers the challenge of the registry at host: the domain's login itself for Basic, a
// token of the named realm for Bearer. The realm is the registry's own host, Docker Hub's alone
// being another: a challenge cannot send the login elsewhere. A login goes to https only.
func (p *Pods) authorize(ctx context.Context, domain, host, challenge string) (string, error) {
	login, known := p.options.Logins[domain]
	scheme, parameters, _ := strings.Cut(challenge, " ")
	if strings.EqualFold(scheme, "Basic") && known {
		request := http.Request{Header: http.Header{}}
		request.SetBasicAuth(login.Username, login.Password)
		return request.Header.Get("Authorization"), nil
	}
	values := map[string]string{}
	for _, match := range challengeValue.FindAllStringSubmatch(parameters, -1) {
		values[match[1]] = match[2]
	}
	realm, err := url.Parse(values["realm"])
	if !strings.EqualFold(scheme, "Bearer") || err != nil || realm.Scheme != "https" {
		return "", fmt.Errorf("the registry %s refuses the lookup and offers no way to log in that the agent has", domain)
	}
	if realm.Host != host && (host != defaultHost || realm.Host != hubRealmHost) {
		return "", fmt.Errorf("the registry %s asks for a token of another host, %q, which the agent sends no login to", domain, realm.Host)
	}
	query := realm.Query()
	for _, name := range []string{"service", "scope"} {
		if values[name] != "" {
			query.Set(name, values[name])
		}
	}
	realm.RawQuery = query.Encode()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, realm.String(), http.NoBody)
	if err != nil {
		return "", err
	}
	if known {
		request.SetBasicAuth(login.Username, login.Password)
	}
	response, err := p.do(request)
	if err != nil {
		return "", err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return "", fmt.Errorf("the registry %s gives no token: %s", domain, response.Status)
	}
	var token struct {
		Token       string `json:"token"`
		AccessToken string `json:"access_token"`
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, bodyLimit)).Decode(&token); err != nil {
		return "", fmt.Errorf("read the token of registry %s: %w", domain, err)
	}
	if token.Token == "" {
		token.Token = token.AccessToken
	}
	return "Bearer " + token.Token, nil
}
