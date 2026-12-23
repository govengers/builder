//go:build docker

package docker

import (
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/agent/containers"
	"github.com/govengers/builder/internal/agent/engine"
)

// dockerAt is a host's runtime on the engine at socket.
func dockerAt(socket string) func(instance string) (containers.Runtime, error) {
	return func(instance string) (containers.Runtime, error) {
		return engine.New(&engine.Options{Socket: socket, Instance: instance, Registerer: prometheus.NewRegistry(), Namespace: "builder"})
	}
}
