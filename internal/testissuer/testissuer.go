// Package testissuer is an OpenID Connect provider for tests of single sign-on (design B159):
// discovery, keys, an authorization endpoint that signs its one user in without asking, and a token
// endpoint that checks client, code and PKCE verifier. govengers/auth's own fake is internal to
// that module. It is test support and never imported by the server.
package testissuer

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/url"
	"sync"
	"time"
)

// ClientID and ClientSecret are the one client the issuer knows.
const (
	ClientID     = "builder"
	ClientSecret = "test-client-secret"
)

const tokenLifetime = 5 * time.Minute

// User is who the issuer signs in; Roles are its roles of the client, in the access token as
// Keycloak puts them.
type User struct {
	Subject, Username, Email string
	Roles                    []string
}

// Issuer is the provider as an http.Handler, safe for concurrent use. Its issuer URL is the
// address the requests come to.
type Issuer struct {
	key *rsa.PrivateKey

	mutex      sync.Mutex
	url        string
	user       User
	down       bool
	wrongNonce bool
	codes      map[string]grant
	discovered int
}

// grant is what an authorization code stands for.
type grant struct{ nonce, challenge, redirectURI string }

// New is an issuer at url (no trailing slash) that signs user in.
func New(url string, user User) (*Issuer, error) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return nil, err
	}
	return &Issuer{key: key, url: url, user: user, codes: map[string]grant{}}, nil
}

// SetUser changes who the next sign-in signs in.
func (i *Issuer) SetUser(user User) {
	i.mutex.Lock()
	defer i.mutex.Unlock()
	i.user = user
}

// SetDown makes the issuer answer 503 to everything, or again as usual.
func (i *Issuer) SetDown(down bool) {
	i.mutex.Lock()
	defer i.mutex.Unlock()
	i.down = down
}

// SetWrongNonce makes the ID tokens carry another nonce than was asked for.
func (i *Issuer) SetWrongNonce(wrong bool) {
	i.mutex.Lock()
	defer i.mutex.Unlock()
	i.wrongNonce = wrong
}

// Discoveries is how often the discovery document was served.
func (i *Issuer) Discoveries() int {
	i.mutex.Lock()
	defer i.mutex.Unlock()
	return i.discovered
}

// ServeHTTP serves the provider's endpoints.
func (i *Issuer) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	i.mutex.Lock()
	defer i.mutex.Unlock()
	if i.down {
		http.Error(writer, "down", http.StatusServiceUnavailable)
		return
	}
	switch request.URL.Path {
	case "/.well-known/openid-configuration":
		i.discovered++
		answer(writer, http.StatusOK, map[string]any{
			"issuer": i.url, "authorization_endpoint": i.url + "/authorize", "token_endpoint": i.url + "/token", "jwks_uri": i.url + "/keys",
			"response_types_supported": []string{"code"}, "subject_types_supported": []string{"public"},
			"id_token_signing_alg_values_supported": []string{"RS256"},
		})
	case "/keys":
		answer(writer, http.StatusOK, map[string]any{"keys": []map[string]string{{
			"kty": "RSA", "use": "sig", "alg": "RS256", "kid": "test",
			"n": encode(i.key.N.Bytes()), "e": encode(big.NewInt(int64(i.key.E)).Bytes()),
		}}})
	case "/authorize":
		i.authorize(writer, request)
	case "/token":
		i.token(writer, request)
	default:
		http.NotFound(writer, request)
	}
}

// authorize signs the user in at once: back to the client with a code.
func (i *Issuer) authorize(writer http.ResponseWriter, request *http.Request) {
	query := request.URL.Query()
	target, err := url.Parse(query.Get("redirect_uri"))
	if err != nil || query.Get("client_id") != ClientID || query.Get("state") == "" || query.Get("code_challenge_method") != "S256" {
		http.Error(writer, "not an authorization request of this client", http.StatusBadRequest)
		return
	}
	code := rand.Text()
	i.codes[code] = grant{nonce: query.Get("nonce"), challenge: query.Get("code_challenge"), redirectURI: target.String()}
	target.RawQuery = url.Values{"code": {code}, "state": {query.Get("state")}}.Encode()
	http.Redirect(writer, request, target.String(), http.StatusFound) //nolint:gosec // G710: a test issuer goes back where the client under test says
}

// token redeems a code, once.
func (i *Issuer) token(writer http.ResponseWriter, request *http.Request) {
	client, secret, basic := request.BasicAuth()
	if !basic {
		client, secret = request.PostFormValue("client_id"), request.PostFormValue("client_secret")
	}
	if client != ClientID || secret != ClientSecret {
		answer(writer, http.StatusUnauthorized, map[string]string{"error": "invalid_client"})
		return
	}
	code := request.PostFormValue("code")
	granted, found := i.codes[code]
	delete(i.codes, code)
	verifier := sha256.Sum256([]byte(request.PostFormValue("code_verifier")))
	if !found || granted.redirectURI != request.PostFormValue("redirect_uri") || granted.challenge != encode(verifier[:]) {
		answer(writer, http.StatusBadRequest, map[string]string{"error": "invalid_grant"})
		return
	}
	if i.wrongNonce {
		granted.nonce = "not-the-nonce"
	}
	now := time.Now()
	claims := map[string]any{"iss": i.url, "sub": i.user.Subject, "aud": ClientID, "iat": now.Unix(), "exp": now.Add(tokenLifetime).Unix()}
	identityClaims := map[string]any{"nonce": granted.nonce, "preferred_username": i.user.Username, "email": i.user.Email}
	accessClaims := map[string]any{"resource_access": map[string]any{ClientID: map[string]any{"roles": append([]string{}, i.user.Roles...)}}}
	identityToken, identityError := i.sign(claims, identityClaims)
	accessToken, accessError := i.sign(claims, accessClaims)
	if identityError != nil || accessError != nil {
		http.Error(writer, "signing failed", http.StatusInternalServerError)
		return
	}
	answer(writer, http.StatusOK, map[string]any{"token_type": "Bearer", "expires_in": int(tokenLifetime.Seconds()), "access_token": accessToken, "id_token": identityToken})
}

// sign is the compact RS256 token of the claims of both maps.
func (i *Issuer) sign(claims, more map[string]any) (string, error) {
	all := map[string]any{}
	for _, part := range []map[string]any{claims, more} {
		for name, value := range part {
			all[name] = value
		}
	}
	payload, err := json.Marshal(all)
	if err != nil {
		return "", err
	}
	signed := encode([]byte(`{"alg":"RS256","typ":"JWT","kid":"test"}`)) + "." + encode(payload)
	digest := sha256.Sum256([]byte(signed))
	signature, err := rsa.SignPKCS1v15(rand.Reader, i.key, crypto.SHA256, digest[:])
	if err != nil {
		return "", err
	}
	return signed + "." + encode(signature), nil
}

func encode(value []byte) string { return base64.RawURLEncoding.EncodeToString(value) }

func answer(writer http.ResponseWriter, status int, body any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(body) // the client hung up: nothing left to do
}
