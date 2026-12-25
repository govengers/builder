// Package cli is the logic of the builder CLI's verbs (run, log, runs, cancel, version): their
// command line, their configuration and their output. The server's API, the snapshot, the push
// and the log stream come in through interfaces, so main wires the real ones and tests fakes.
// docs/cli.md is the reference of the command line this package implements.
package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/urfave/cli/v3"

	"github.com/govengers/builder/internal/follow"
	"github.com/govengers/builder/internal/netfail"
	"github.com/govengers/builder/internal/patience"
	"github.com/govengers/builder/internal/push"
	"github.com/govengers/builder/internal/snapshot"
)

// Connection is the server and the API key a verb talks to.
type Connection struct {
	ServerURL string
	APIKey    string
	// Unit is the unit whose log the follower reads, none for a run's.
	Unit follow.Unit
	// Trust is the command's, one for every connection it makes to the server.
	Trust *netfail.Trust
}

// LogFollower follows a run's log stream to its end frame (B72).
type LogFollower interface {
	Follow(ctx context.Context, runID string, offset int64, output io.Writer, events follow.Events) (follow.End, error)
}

// Options are the CLI's collaborators and the process it runs in. main fills them from the real
// process. Environment is the process environment the CLI's settings come from (CFG-006); the
// git processes of the snapshot and the push inherit the process environment as git needs it.
type Options struct {
	Version          string
	Environment      map[string]string
	HomeDirectory    string
	WorkingDirectory string
	Stdout           io.Writer
	Stderr           io.Writer
	// NewAPI and NewFollower are called once the connection is known from flags, environment
	// and files.
	NewAPI      func(connection Connection) (API, error)
	NewFollower func(connection Connection) (LogFollower, error)
	// TakeSnapshot is snapshot.Take (B67), SnapshotCommit snapshot.OfCommit (B11), PushSnapshot a push.Pusher's Push (B64, B68), which
	// answers the commit it pushed.
	TakeSnapshot func(ctx context.Context, directory string) (snapshot.Snapshot, error)
	// Line is snapshot.Line: where the working directory stands (B127).
	Line           func(ctx context.Context, directory string) (string, error)
	SnapshotCommit func(ctx context.Context, directory, commit string) (snapshot.Snapshot, error)
	PushSnapshot   func(ctx context.Context, directory string, taken snapshot.Snapshot, target push.Target) (string, error)
	// APICommands, when set, is mounted as `builder api`: the generated command of every API
	// route (pkg/command). It gets the arguments after `api`, the program's name first, and
	// answers its own exit code; the CLI exits 4 for any that is not 0 (B63).
	APICommands func(ctx context.Context, arguments []string) int
	// AwaitGrace is how long a followed run with --ref may wait for its commit before the CLI
	// says so (B113), 5 s when zero: a commit the server has is taken at once.
	AwaitGrace time.Duration
	// Lookups bound how long `builder log` tries the reads it needs before it can follow (--part,
	// --source) while the server is away; zero values are those of a follow.
	Lookups patience.Limits
}

// CLI runs the verbs.
type CLI struct {
	options Options
	// failures is set for one Run: where the output that could not be produced is recorded.
	failures *outputFailures
}

// New answers a CLI, or an error naming a missing collaborator.
func New(options *Options) (*CLI, error) {
	if options == nil || options.Stdout == nil || options.Stderr == nil || options.NewAPI == nil ||
		options.NewFollower == nil || options.TakeSnapshot == nil || options.Line == nil || options.SnapshotCommit == nil || options.PushSnapshot == nil {
		return nil, errors.New("cli: Stdout, Stderr, NewAPI, NewFollower, TakeSnapshot, Line, SnapshotCommit and PushSnapshot are required")
	}
	if options.WorkingDirectory == "" {
		return nil, errors.New("cli: WorkingDirectory is required")
	}
	resolved := *options
	resolved.Environment = make(map[string]string, len(options.Environment))
	for name, value := range options.Environment {
		resolved.Environment[name] = value
	}
	return &CLI{options: resolved}, nil
}

// Run runs the command line arguments (as os.Args, the program's name first) and answers the
// exit code (B63). An interrupt arrives as the end of ctx. Output that could not be written (a
// full disk, a closed pipe) makes the exit code 4, whatever the verdict: the caller did not get
// what it asked for.
func (c *CLI) Run(ctx context.Context, arguments []string) ExitCode {
	failures := &outputFailures{}
	current := &CLI{options: c.options, failures: failures}
	current.options.Stdout = &recordingWriter{writer: c.options.Stdout, failures: failures}
	current.options.Stderr = &recordingWriter{writer: c.options.Stderr, failures: failures}
	code := current.run(ctx, arguments)
	if failure := failures.first(); failure != nil {
		_, _ = fmt.Fprintf(c.options.Stderr, "builder: write the output: %v\n", failure) // the last attempt to say why; it may fail too
		return ExitFailure
	}
	return code
}

func (c *CLI) run(ctx context.Context, arguments []string) ExitCode {
	root := c.command()
	root.Writer, root.ErrWriter = c.options.Stdout, c.options.Stderr
	root.ExitErrHandler = func(context.Context, *cli.Command, error) {}
	err := root.Run(ctx, arguments)
	if err == nil {
		return ExitGreen
	}
	var verdict *verdictError
	if !errors.As(err, &verdict) {
		c.reporterFor(root).failed(err)
	}
	return exitCodeOfError(err)
}

// outputFailures keeps the first output that could not be produced: a write that failed or an
// event that could not be encoded. Either loses output, and either ends the run with exit 4.
type outputFailures struct {
	mutex   sync.Mutex
	failure error
}

func (o *outputFailures) record(err error) {
	o.mutex.Lock()
	defer o.mutex.Unlock()
	if o.failure == nil {
		o.failure = err
	}
}

func (o *outputFailures) first() error {
	o.mutex.Lock()
	defer o.mutex.Unlock()
	return o.failure
}

// recordingWriter records every error of its writer, so a lost line of output is not lost
// silently.
type recordingWriter struct {
	writer   io.Writer
	failures *outputFailures
}

func (r *recordingWriter) Write(data []byte) (int, error) {
	written, err := r.writer.Write(data)
	if err != nil {
		r.failures.record(err)
	}
	return written, err
}

// The flags every verb shares.
const (
	flagURL     = "url"
	flagAPIKey  = "api-key"
	flagProject = "project"
	flagJSON    = "json"
)

func (c *CLI) command() *cli.Command {
	root := &cli.Command{
		Name:  "builder",
		Usage: "ask a builder server whether a tree is green (docs/cli.md)",
		Flags: []cli.Flag{
			&cli.StringFlag{Name: flagURL, Usage: "the server's base URL (" + environmentURL + ")"},
			&cli.StringFlag{Name: flagAPIKey, Usage: "the API key (" + environmentAPIKey + "; prefer the variable, a flag shows in the process list)"},
			&cli.StringFlag{Name: flagProject, Usage: "the project (" + environmentProject + ", or project in .builder.toml)"},
			&cli.BoolFlag{Name: flagJSON, Usage: "write one JSON object per line instead of text"},
		},
		HideHelpCommand: true,
		Action: func(context.Context, *cli.Command) error {
			return errors.New("name a verb: run, log, runs, cancel, version or api (builder --help lists them)")
		},
		Commands: []*cli.Command{
			c.runCommand(),
			c.logCommand(),
			c.runsCommand(),
			c.cancelCommand(),
			c.versionCommand(),
		},
	}
	if c.options.APICommands != nil {
		root.Commands = append(root.Commands, c.apiCommand())
	}
	// A wrong command line is reported as the error alone, never with the help on standard
	// output, which --json keeps for events.
	for _, command := range append([]*cli.Command{root}, root.Commands...) {
		command.OnUsageError = func(_ context.Context, _ *cli.Command, err error, _ bool) error { return err }
	}
	return root
}

func (c *CLI) apiCommand() *cli.Command {
	return &cli.Command{
		Name:            "api",
		Usage:           "call any route of the API, JSON in and out (generated; see builder api --help); exits 0 or 4",
		SkipFlagParsing: true,
		Action: func(ctx context.Context, command *cli.Command) error {
			code := c.options.APICommands(ctx, append([]string{"builder"}, command.Args().Slice()...))
			if code != 0 {
				// Its codes 1 to 3 would read as red, errored and cancelled (B63): every failure of
				// the generated command is the CLI's failure, 4, with its own code in the message.
				return fmt.Errorf("api failed with the generated command's exit code %d (1 server or network, 2 usage, 3 refused)", code)
			}
			return nil
		},
	}
}

func (c *CLI) versionCommand() *cli.Command {
	return &cli.Command{
		Name:  "version",
		Usage: "print the CLI's version",
		Action: func(_ context.Context, command *cli.Command) error {
			c.reporterFor(command).version(c.options.Version)
			return nil
		},
	}
}

func (c *CLI) reporterFor(command *cli.Command) reporter {
	if command.Bool(flagJSON) {
		return newJSONReporter(c.options.Stdout, c.options.Stderr, c.failures)
	}
	return &humanReporter{stdout: c.options.Stdout, stderr: c.options.Stderr}
}

// settings resolves the connection and project of a verb: flags, then the environment, then the
// repository's .builder.toml, then the user's configuration file.
func (c *CLI) settings(command *cli.Command) (settings, error) {
	repository, err := readRepositoryFile(repositoryFilePath(c.options.WorkingDirectory))
	if err != nil {
		return settings{}, err
	}
	user, err := readSettingsFile(userConfigurationPath(c.options.Environment, c.options.HomeDirectory))
	if err != nil {
		return settings{}, err
	}
	sources := settingSources{
		flags:       settings{ServerURL: command.String(flagURL), APIKey: command.String(flagAPIKey), Project: command.String(flagProject)},
		environment: environmentSettings(c.options.Environment),
		repository:  repository,
		user:        user,
	}
	resolved := sources.resolve()
	if resolved.ServerURL == "" {
		return settings{}, fmt.Errorf("no server URL: pass --%s, set %s or put url into a configuration file", flagURL, environmentURL)
	}
	if resolved.APIKey == "" {
		return settings{}, fmt.Errorf("no API key: set %s or put api_key into the user's configuration file", environmentAPIKey)
	}
	if resolved.ServerURL, err = PlainServerURL(resolved.ServerURL); err != nil {
		return settings{}, err
	}
	return resolved, nil
}

func (c *CLI) connect(command *cli.Command) (settings, API, error) {
	resolved, err := c.settings(command)
	if err != nil {
		return settings{}, nil, err
	}
	resolved.trust = &netfail.Trust{}
	api, err := c.options.NewAPI(Connection{ServerURL: resolved.ServerURL, APIKey: resolved.APIKey, Trust: resolved.trust})
	if err != nil {
		return settings{}, nil, err
	}
	return resolved, api, nil
}

func (c *CLI) follower(resolved settings) (LogFollower, error) {
	return c.unitFollower(resolved, follow.Unit{})
}

// unitFollower is a follower of a unit's log, of a run's for the zero unit.
func (c *CLI) unitFollower(resolved settings, unit follow.Unit) (LogFollower, error) {
	return c.options.NewFollower(Connection{ServerURL: resolved.ServerURL, APIKey: resolved.APIKey, Unit: unit, Trust: resolved.trust})
}

// requireArgument answers the single positional argument of a verb.
func requireArgument(command *cli.Command, name string) (string, error) {
	if command.Args().Len() != 1 {
		return "", fmt.Errorf("%s takes exactly one argument, the %s", command.Name, name)
	}
	return command.Args().First(), nil
}
