package server

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/leadership"
)

// pauseKey holds the cancel of a request's fence on its context, for a handler that plays the
// pause cutting it.
type pauseKey struct{}

// pausing is a router with the fence of available, whose handlers can cut their own request's fence
// as a pause does (leadership.ErrNotLeading); the server leads when each answers, as after a resume.
func pausing(t *testing.T) *httptest.Server {
	t.Helper()
	gin.SetMode(gin.ReleaseMode)
	router := gin.New()
	fence := func(ctx context.Context) (context.Context, context.CancelFunc) {
		fenced, cancel := context.WithCancelCause(ctx)
		return context.WithValue(fenced, pauseKey{}, cancel), func() { cancel(nil) }
	}
	router.Use(available(func() error { return nil }, fence, nil))
	pause := func(ginContext *gin.Context) {
		ginContext.Request.Context().Value(pauseKey{}).(context.CancelCauseFunc)(leadership.ErrNotLeading) //nolint:forcetypeassert // the test's fence put it there
	}
	router.GET("/plain", func(ginContext *gin.Context) {
		ginContext.JSON(http.StatusInternalServerError, gin.H{"code": "internal"})
	})
	router.GET("/cut", func(ginContext *gin.Context) {
		pause(ginContext) // the pause cut the request; it answers after the server leads again
		ginContext.JSON(http.StatusInternalServerError, gin.H{"code": "internal"})
	})
	router.GET("/cut-refused", func(ginContext *gin.Context) {
		pause(ginContext)
		ginContext.JSON(http.StatusConflict, gin.H{"code": "conflict"})
	})
	router.GET("/streamed", func(ginContext *gin.Context) {
		ginContext.Status(http.StatusOK)
		_, _ = ginContext.Writer.WriteString("line 1\n")
		ginContext.Writer.Flush()
		pause(ginContext)
		ginContext.JSON(http.StatusInternalServerError, gin.H{"code": "internal"})
	})
	server := httptest.NewServer(router)
	t.Cleanup(server.Close)
	return server
}

// The 503 of a request that ran into a pause is decided by the request's own fence, whenever it
// answers: a server error of a request the pause cut is the 503 with Retry-After also after the
// resume; one of a request no pause touched stays a 500; a refusal stays itself; and an answer
// already under way is left alone (B81, B131).
func TestOnlyARequestThePauseCutAnswers503(t *testing.T) {
	t.Parallel()
	server := pausing(t)
	for path, want := range map[string]struct {
		status     int
		retryAfter string
		body       string
	}{
		"/plain":       {status: http.StatusInternalServerError, body: `{"code":"internal"}`},
		"/cut":         {status: http.StatusServiceUnavailable, retryAfter: "5"},
		"/cut-refused": {status: http.StatusConflict, body: `{"code":"conflict"}`},
		"/streamed":    {status: http.StatusOK, body: "line 1\n" + `{"code":"internal"}`}, // the handler's own bytes, no 503 body
	} {
		request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+path, nil)
		require.NoError(t, err)
		response, err := server.Client().Do(request)
		require.NoError(t, err)
		body, err := io.ReadAll(response.Body)
		require.NoError(t, response.Body.Close())
		require.NoError(t, err)
		require.Equal(t, want.status, response.StatusCode, path)
		require.Equal(t, want.retryAfter, response.Header.Get("Retry-After"), path)
		if want.body != "" {
			require.Equal(t, want.body, string(body), path)
		}
	}
}
