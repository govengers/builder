// Command builder is the CLI of a builder server (docs/cli.md): `builder run <recipe>`
// snapshots the working tree, pushes it and follows the run to its verdict; `builder api` is the
// generated command of every API route (pkg/command); `builder runner` is PID 1 of a sandbox
// (design B87), `builder agent` the agent of a host (B80) and `builder units build` a run's build
// job (B120), all dispatched before anything of the CLI runs.
package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"

	corev1 "k8s.io/api/core/v1"

	"github.com/govengers/builder/internal/cli"
	"github.com/govengers/builder/internal/follow"
	"github.com/govengers/builder/internal/push"
	"github.com/govengers/builder/internal/snapshot"
	"github.com/govengers/builder/pkg/command"
)

// version is set at build time (-ldflags "-X main.version=...").
var version = "dev"

func main() {
	if len(os.Args) > 1 && os.Args[1] == "runner" {
		os.Exit(runRunner(os.Args[2:]))
	}
	if len(os.Args) > 1 && os.Args[1] == "agent" {
		os.Exit(runAgent(os.Args[2:], os.Stderr))
	}
	if len(os.Args) > 1 && os.Args[1] == "seed-home" {
		os.Exit(runSeedHome(os.Args[2:], os.Stderr, corev1.TerminationMessagePathDefault))
	}
	if len(os.Args) > 1 && os.Args[1] == "units" {
		os.Exit(runUnits(os.Args[2:]))
	}
	os.Exit(run())
}

func run() int {
	// The first interrupt ends ctx: the CLI stops following and says how to re-attach; the run
	// goes on unless --cancel-on-interrupt.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// After the first interrupt the default handling returns: a second Ctrl-C ends the process
	// at once, also during the cleanup of the first.
	context.AfterFunc(ctx, stop)
	// A closed pipe on standard output is a write error the CLI reports with exit 4 (B63),
	// not a SIGPIPE that kills it with another code. Notify rather than Ignore: an ignored signal
	// would stay ignored in the git processes the CLI starts.
	brokenPipes := make(chan os.Signal, 1)
	signal.Notify(brokenPipes, syscall.SIGPIPE)

	application, err := newCLI()
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "builder: %v\n", err) // nowhere else to report it
		return int(cli.ExitFailure)
	}
	return int(application.Run(ctx, os.Args))
}

func newCLI() (*cli.CLI, error) {
	workingDirectory, err := os.Getwd()
	if err != nil {
		return nil, fmt.Errorf("working directory: %w", err)
	}
	homeDirectory, err := os.UserHomeDir()
	if err != nil {
		return nil, fmt.Errorf("home directory: %w", err)
	}
	pusher, err := push.New(&push.Options{UserAgent: cli.UserAgent(version)})
	if err != nil {
		return nil, err
	}
	return cli.New(&cli.Options{
		Version:          version,
		Environment:      environment(),
		HomeDirectory:    homeDirectory,
		WorkingDirectory: workingDirectory,
		Stdout:           os.Stdout,
		Stderr:           os.Stderr,
		NewAPI: func(connection cli.Connection) (cli.API, error) {
			return cli.NewAPIClient(&cli.APIClientOptions{ServerURL: connection.ServerURL, APIKey: connection.APIKey, Version: version, Trust: connection.Trust})
		},
		NewFollower: func(connection cli.Connection) (cli.LogFollower, error) {
			return follow.New(&follow.Options{ServerURL: connection.ServerURL, APIKey: connection.APIKey, Unit: connection.Unit, UserAgent: cli.UserAgent(version), Trust: connection.Trust})
		},
		TakeSnapshot:   snapshot.Take,
		Line:           snapshot.Line,
		SnapshotCommit: snapshot.OfCommit,
		PushSnapshot:   pusher.Push,
		APICommands:    apiCommands,
	})
}

// apiCommands runs the generated commands (pkg/command). They read BUILDER_BASE_URL, the API's
// base with its path; it defaults to BUILDER_URL's, so one variable configures both.
func apiCommands(ctx context.Context, arguments []string) int {
	if err := setBaseURL(); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "builder: %v\n", err) // nowhere else to report it
		return int(cli.ExitFailure)
	}
	cli.ProbeDefaultRequests()
	// The generated client takes no transport: its requests go through the default one. Its socket
	// says nothing of the release (docs/dependencies.md).
	http.DefaultTransport = cli.NamedTransport(http.DefaultTransport, version)
	return command.Run(ctx, arguments, os.Stdin, os.Stdout, os.Stderr)
}

// setBaseURL sets what the generated commands read, without anything their errors must not say.
func setBaseURL() error {
	base := os.Getenv("BUILDER_BASE_URL")
	if base == "" {
		serverURL, err := cli.PlainServerURL(os.Getenv("BUILDER_URL"))
		if err != nil || serverURL == "" {
			return err
		}
		base = strings.TrimSuffix(serverURL, "/") + "/api/v1"
	}
	base, err := cli.PlainServerURL(base)
	if err != nil {
		return err
	}
	return os.Setenv("BUILDER_BASE_URL", base)
}

// environment is the process environment as a map, the one place the CLI reads it (CFG-006).
func environment() map[string]string {
	variables := make(map[string]string)
	for _, variable := range os.Environ() {
		name, value, _ := strings.Cut(variable, "=")
		variables[name] = value
	}
	return variables
}
