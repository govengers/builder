//go:build linux

package main

import (
	"context"
	"fmt"
	"net"
	"os"

	"github.com/govengers/builder/internal/runner"
)

// runRunner is `builder runner`, PID 1 of a sandbox (design B87). It hardens itself before it
// does anything else, refuses to run as any other pid, and reports a failure on standard error,
// which only the container's log keeps: the agent learns of it from the connection's end.
func runRunner(arguments []string) int {
	if err := startRunner(arguments); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "builder runner: %v\n", err) // nowhere else to report it
		return 1
	}
	return 0
}

func startRunner(arguments []string) error {
	ctx := context.Background()
	if len(arguments) != 0 {
		return fmt.Errorf("takes no arguments, got %q", arguments)
	}
	score, err := runner.Harden()
	if err != nil {
		return err
	}
	others, err := runner.NewNamespaceKiller()
	if err != nil {
		return err
	}
	connection, err := (&net.Dialer{}).DialContext(ctx, "unix", runner.SocketPath)
	if err != nil {
		return fmt.Errorf("connect to the agent: %w", err)
	}
	sandboxRunner, err := runner.New(&runner.Options{
		Connection:  connection,
		Directory:   runner.WorkspaceDirectory,
		Environment: os.Environ(),
		Others:      others,
		Cgroup:      runner.CgroupDirectory,
		OOMScore:    score,
	})
	if err != nil {
		_ = connection.Close() // the runner never took it
		return err
	}
	return sandboxRunner.Run(ctx)
}
