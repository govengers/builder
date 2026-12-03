package authentication

import (
	"encoding/json"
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

// readJSON decodes one JSON value of at most limit bytes from the body into target.
func readJSON(request *http.Request, limit int64, target any) error {
	decoder := json.NewDecoder(io.LimitReader(request.Body, limit))
	decoder.DisallowUnknownFields()
	return decoder.Decode(target)
}

// writeJSON answers value as JSON that no cache keeps.
func writeJSON(writer http.ResponseWriter, status int, value any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.Header().Set("Cache-Control", "no-store")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(value) // the status is sent; a broken connection has no one to tell
}
