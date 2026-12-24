package server

import (
	"fmt"
	"net/http"
	"net/url"
	pathpkg "path"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/govengers/auth"
)

// CheckTrustedOrigins says whether the server can trust these origins (ALLOWED_ORIGINS): each is
// scheme://host[:port] with http or https. The router and the engine are built once the server
// leads, so the settings are checked with this before. A refused entry is named by its position
// alone: it may hold a password or a token, and so may the parser's error.
func CheckTrustedOrigins(origins []string) error {
	for index, origin := range origins {
		parsed, err := url.Parse(origin)
		if err != nil || parsed.Scheme != "http" && parsed.Scheme != "https" || parsed.User != nil ||
			http.NewCrossOriginProtection().AddTrustedOrigin(origin) != nil {
			return fmt.Errorf("ALLOWED_ORIGINS: entry %d is not scheme://host[:port] with http or https (no user, path, query or fragment)", index+1)
		}
	}
	return nil
}

// newCrossOrigin refuses a browser's cross-origin request under /api/ and /auth/ (AUTH-002): a
// write (every method but GET, HEAD and OPTIONS) and a WebSocket upgrade. The session cookie is
// SameSite=Strict, or Lax with single sign-on (B159); neither keeps out a sibling subdomain or
// another port of this site, and the API reads a body whatever its Content-Type; so this check is
// the defence: a request a browser marks as
// coming from another origin (Sec-Fetch-Site, else Origin against Host) is refused with 403
// whatever authenticates it. A script or the CLI sends neither header and passes. trusted are
// the origins of ALLOWED_ORIGINS. The git routes take no cookie and are not checked.
func newCrossOrigin(trusted []string) (gin.HandlerFunc, error) {
	protection := http.NewCrossOriginProtection()
	for _, origin := range trusted {
		if err := protection.AddTrustedOrigin(origin); err != nil {
			return nil, err
		}
	}
	return func(ginContext *gin.Context) {
		request := ginContext.Request
		if !isServerPath(request.URL.Path) || strings.HasPrefix(cleanPath(request.URL.Path), "/git") {
			ginContext.Next()
			return
		}
		if err := protection.Check(asWrite(request)); err != nil {
			ginContext.Abort()
			auth.WriteError(ginContext.Writer, auth.ErrForbidden)
			return
		}
		ginContext.Next()
	}, nil
}

// asWrite is the request as CrossOriginProtection checks a write: a WebSocket upgrade is a GET,
// which it lets through as safe, yet the socket's frames change state, so it is checked as a
// POST. The clone shares the headers; the request itself is unchanged.
func asWrite(request *http.Request) *http.Request {
	if !strings.EqualFold(request.Header.Get("Upgrade"), "websocket") {
		return request
	}
	clone := request.Clone(request.Context())
	clone.Method = http.MethodPost
	return clone
}

// cleanPath is the path as isServerPath compares it.
func cleanPath(raw string) string {
	return strings.ToLower(pathpkg.Clean("/" + raw))
}
