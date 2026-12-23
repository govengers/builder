package server

import (
	"net/http"
	pathpkg "path"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/govengers/auth"
)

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
