package main

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

// `builder api` says its release with every request, as the verbs do: before a switch the
// server's events have to show who still runs an old CLI.
func TestTheGeneratedCommandsNameTheRelease(t *testing.T) {
	agents := make(chan string, 8)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		agents <- request.UserAgent()
		writer.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(server.Close)
	transport := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = transport })
	t.Setenv("BUILDER_URL", server.URL)
	t.Setenv("BUILDER_BASE_URL", "")
	t.Setenv("BUILDER_API_KEY", "key")

	apiCommands(t.Context(), []string{"builder", "runs", "list"})

	require.Equal(t, "builder/"+version, <-agents)
}
