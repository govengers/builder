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
)

// bodyLimit bounds what is read of a registry's answer (RES-005).
const bodyLimit = 1 << 20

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
	wanted := "latest"
	if pinned, ok := named.(reference.Digested); ok {
		wanted = pinned.Digest().String()
	} else if tagged, ok := named.(reference.Tagged); ok {
		wanted = tagged.Tag()
	}
	domain := reference.Domain(named)
	host := domain
	if domain == defaultDomain {
		host = defaultHost
	}
	manifest := "https://" + host + "/v2/" + reference.Path(named) + "/manifests/" + wanted
	response, err := p.head(ctx, manifest, "")
	if err != nil {
		return "", err
	}
	if response.status == http.StatusUnauthorized {
		authorization, err := p.authorize(ctx, domain, response.header.Get("Www-Authenticate"))
		if err != nil {
			return "", err
		}
		if response, err = p.head(ctx, manifest, authorization); err != nil {
			return "", err
		}
	}
	switch response.status {
	case http.StatusOK:
	case http.StatusNotFound:
		return "", model.ErrImageMissing
	default:
		return "", fmt.Errorf("the registry %s answers %d", domain, response.status)
	}
	digest := response.header.Get("Docker-Content-Digest")
	if !imageID.MatchString(digest) {
		return "", fmt.Errorf("the registry %s names no sha256 digest", domain)
	}
	return digest, nil
}

// answer is what a registry answers a manifest's HEAD.
type answer struct {
	status int
	header http.Header
}

// head asks a manifest's headers.
func (p *Pods) head(ctx context.Context, address, authorization string) (answer, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodHead, address, http.NoBody)
	if err != nil {
		return answer{}, err
	}
	request.Header.Set("Accept", manifestTypes)
	if authorization != "" {
		request.Header.Set("Authorization", authorization)
	}
	response, err := p.options.HTTP.Do(request)
	if err != nil {
		return answer{}, err
	}
	return answer{status: response.StatusCode, header: response.Header}, response.Body.Close()
}

// challengeValue is one name="value" of a Www-Authenticate header.
var challengeValue = regexp.MustCompile(`(\w+)="([^"]*)"`)

// authorize answers the registry's challenge: the domain's login itself for Basic, a token of the
// named realm for Bearer. A login goes to https only.
func (p *Pods) authorize(ctx context.Context, domain, challenge string) (string, error) {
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
	response, err := p.options.HTTP.Do(request)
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
