package server

import (
	"fmt"

	"github.com/prometheus/client_golang/prometheus"
)

// ExecutionModes are EXECUTION's values (design B80): the agents, or M1's executor in the server.
var ExecutionModes = []string{"agent", "server"}

// RegisterExecution registers builder_execution, 1 for mode and 0 for the other: the alerts tell a
// server with agents from one without by it (deploy/prometheus, no agent connected).
func RegisterExecution(registerer prometheus.Registerer, mode string) error {
	gauge := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: Namespace, Name: "execution",
		Help: "1 for who executes the runs (EXECUTION, design B80): agent or server; 0 for the other.",
	}, []string{"mode"})
	for _, known := range ExecutionModes {
		gauge.WithLabelValues(known).Set(0)
	}
	gauge.WithLabelValues(mode).Set(1)
	if err := registerer.Register(gauge); err != nil {
		return fmt.Errorf("register the execution's gauge: %w", err)
	}
	return nil
}
