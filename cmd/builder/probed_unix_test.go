//go:build linux || darwin

package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/govengers/builder/internal/serverconn/serverconntest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
)

// The pods' runtime's connection to the cluster's API notices a dead node and bounds no send: its
// watches are long and silent. Not parallel: it reads the process's environment.
func TestTheClusterClientsConnectionIsProbed(t *testing.T) {
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		_, _ = writer.Write([]byte(`{"kind":"PodList","apiVersion":"v1","items":[]}`))
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	t.Cleanup(server.Close)
	client, err := clusterClient(&rest.Config{Host: server.URL, TLSClientConfig: rest.TLSClientConfig{Insecure: true}})
	require.NoError(t, err)
	ctx, connections := serverconntest.Watch(t.Context())

	_, err = client.CoreV1().Pods("builder").List(ctx, metav1.ListOptions{})

	require.NoError(t, err)
	connections.Require(t, false)
	assert.Equal(t, "5", os.Getenv("HTTP2_READ_IDLE_TIMEOUT_SECONDS"), "client-go pings a silent connection")
	assert.Equal(t, "5", os.Getenv("HTTP2_PING_TIMEOUT_SECONDS"))
}

// The generated commands (`builder api ...`) reach the server over a probed connection too. Not
// parallel: it sets the environment and the process's default transport.
func TestTheGeneratedCommandsConnectionIsProbed(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(server.Close)
	standard := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = standard })
	t.Setenv("BUILDER_URL", server.URL)
	t.Setenv("BUILDER_BASE_URL", server.URL+"/api/v1")
	t.Setenv("BUILDER_API_KEY", "key")
	ctx, connections := serverconntest.Watch(context.WithoutCancel(t.Context()))

	apiCommands(ctx, []string{"builder", "runs", "list"})

	connections.Require(t, true)
}
