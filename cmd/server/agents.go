package main

import (
	"context"

	"github.com/govengers/livewire/postgresadapter"
	"github.com/jackc/pgx/v5"

	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/server"
	"github.com/govengers/builder/internal/service"
)

// agents are the agent hub and its socket (design B82).
type agents struct {
	sockets *controller.AgentSocketController
}

// newAgents wires the agent hub on a change feed of its own (the keys' revocations reach it, B82),
// which listens while the server leads, and the agents' socket; the hub goes into the business
// services, whose live resource agents reads it.
func newAgents(options *applicationOptions, businessServices *services, feedErrors func(err error)) (*agents, error) {
	listener, err := postgresadapter.NewListener(&postgresadapter.ListenerOptions{
		Connect: func(ctx context.Context) (*pgx.Conn, error) {
			return pgx.ConnectConfig(ctx, options.Pool.Config().ConnConfig.Copy())
		},
		OnError: feedErrors,
	})
	if err != nil {
		return nil, err
	}
	businessServices.agents, err = service.NewAgentHub(&service.AgentHubOptions{
		AgentRecords: businessServices.agentRecords, AgentKeys: businessServices.keyRecords, Leadership: options.Leader,
		ChangeFeed: options.Leader.Feed(listener), Emitter: options.Emitter, Grace: options.AgentGrace, Standbys: options.Standbys, PoolProjects: businessServices.projectRecords, Registerer: options.Metrics,
		Namespace: server.Namespace, Absence: options.AgentAbsence, ExecutionPolicy: service.AgentExecutionPolicy(options.Execution.treeBounds()),
	})
	if err != nil {
		return nil, err
	}
	sockets, err := controller.NewAgentSocketController(&controller.AgentSocketControllerOptions{
		AgentHub: businessServices.agents, KeyService: businessServices.keys, WorkspaceBounds: options.Execution.treeBounds(),
		ServerExecutes: options.Execution.executionMode == executionServer,
	})
	if err != nil {
		return nil, err
	}
	return &agents{sockets: sockets}, nil
}
