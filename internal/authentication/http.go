package authentication

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
)

// sameOrigin says whether a request comes from a page of this origin or from no page at all (a
// script): a browser names a cross-site request in Sec-Fetch-Site and Origin, which a page
// cannot forge.
func sameOrigin(request *http.Request) bool {
	switch request.Header.Get("Sec-Fetch-Site") {
	case "", "same-origin", "none":
	default:
		return false
	}
	origin := request.Header.Get("Origin")
	if origin == "" {
		return true
	}
	parsed, err := url.Parse(origin)
	return err == nil && parsed.Host == request.Host
}

// isJSON says whether the body is declared JSON; a cross-site form cannot send that type without
// a preflight, which the API never grants.
func isJSON(request *http.Request) bool {
	mediaType, _, err := mime.ParseMediaType(request.Header.Get("Content-Type"))
	return err == nil && mediaType == "application/json"
}

// errBody is a body that is not exactly one JSON value within its limit.
var errBody = errors.New("the body is not one JSON value within its limit")

// readJSON decodes the body into target: at most limit bytes, exactly one JSON value, nothing
// after it but white space (API-005).
func readJSON(request *http.Request, limit int64, target any) error {
	body, err := io.ReadAll(io.LimitReader(request.Body, limit+1))
	if err != nil {
		return err
	}
	if int64(len(body)) > limit {
		return errBody
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errBody
	}
	return nil
}

// writeJSON answers value as JSON that no cache keeps.
func writeJSON(writer http.ResponseWriter, status int, value any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.Header().Set("Cache-Control", "no-store")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(value) // the status is sent; a broken connection has no one to tell
}
