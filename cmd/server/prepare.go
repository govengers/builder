package main

import (
	"net/http"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/authentication"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/web"
)

// prepared is everything of a server's start that needs no database and can fail or take time.
// With standbys it is ready before the server waits for the leadership (B160), so that a takeover
// waits for none of it; without them it is built once the server leads.
type prepared struct {
	clients      *clients
	secrets      *service.OriginSecrets
	singleSignOn *authentication.SingleSignOnOptions
	ui           http.Handler
}

// prepare builds them. The caller holds the data directory, which no other server writes, so its
// hook directory is written and its stale ref locks are removed here (B75).
func prepare(values *configuration, installation uuid.UUID, metrics prometheus.Registerer, emitter wideevent.Emitter) (*prepared, error) {
	var ready prepared
	var err error
	if ready.singleSignOn, err = values.singleSignOn.options(); err != nil {
		return nil, err
	}
	if ready.secrets, err = newOriginSecrets(&values.origin); err != nil {
		return nil, err
	}
	if ready.ui, err = web.Handler(); err != nil {
		return nil, err
	}
	if ready.clients, err = newClients(values.execution, installation, metrics, emitter, values.standbys); err != nil {
		return nil, err
	}
	ready.clients.mirror = reportMirror(ready.clients.remote, emitter)
	return &ready, nil
}
