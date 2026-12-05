package web

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/require"
)

func TestTheUIAnswersDeepLinksAndRefusesLostAssets(t *testing.T) {
	t.Parallel()
	root := fstest.MapFS{
		"index.html":        {Data: []byte("<!doctype html><title>builder</title>")},
		"assets/main-1a.js": {Data: []byte("console.log(1)")},
		"favicon.svg":       {Data: []byte("<svg/>")},
	}
	serve := handler(root)
	for _, test := range []struct {
		name, path   string
		status       int
		body, caches string
	}{
		{"the root", "/", http.StatusOK, "<!doctype html>", "no-cache"},
		{"index.html itself", "/index.html", http.StatusOK, "<!doctype html>", "no-cache"},
		{"a deep link", "/runs/0192?x=1", http.StatusOK, "<!doctype html>", "no-cache"},
		{"a hashed asset", "/assets/main-1a.js", http.StatusOK, "console.log(1)", "immutable"},
		{"an asset of an older build", "/assets/main-0f.js", http.StatusNotFound, "404", ""},
		{"a file at the root", "/favicon.svg", http.StatusOK, "<svg/>", "max-age=3600"},
		{"a climb out of the root", "/../../etc/passwd", http.StatusOK, "<!doctype html>", "no-cache"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			recorder := httptest.NewRecorder()
			serve.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet, test.path, nil))
			require.Equal(t, test.status, recorder.Code)
			require.Contains(t, recorder.Body.String(), test.body)
			require.Contains(t, recorder.Header().Get("Cache-Control"), test.caches)
			require.Contains(t, recorder.Header().Get("Content-Security-Policy"), "frame-ancestors 'none'")
			require.Contains(t, recorder.Header().Get("Content-Security-Policy"), "default-src 'self'")
			require.Equal(t, "DENY", recorder.Header().Get("X-Frame-Options"))
			require.Equal(t, "nosniff", recorder.Header().Get("X-Content-Type-Options"))
			require.Equal(t, "same-origin", recorder.Header().Get("Referrer-Policy"))
		})
	}
}

func TestTheBinaryServesAUIBuiltOrNot(t *testing.T) {
	t.Parallel()
	serve, err := Handler()
	require.NoError(t, err)
	recorder := httptest.NewRecorder()
	serve.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil))
	require.Equal(t, http.StatusOK, recorder.Code)
	require.Contains(t, recorder.Body.String(), "builder")
}
