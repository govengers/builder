package testapplication

import (
	"encoding/base64"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// Checkout is a caller's working tree that snapshots and pushes as the CLI does (B64, B67):
// a parentless commit, pushed with basic authentication sent on the first request.
type Checkout struct {
	t         *testing.T
	Directory string
}

// NewCheckout is an empty repository in a temporary directory.
func NewCheckout(t *testing.T) *Checkout {
	t.Helper()
	checkout := &Checkout{t: t, Directory: t.TempDir()}
	checkout.Git("init", "--quiet")
	return checkout
}

// Git runs git in the checkout with an empty configuration and fails the test on an error.
func (c *Checkout) Git(arguments ...string) string {
	c.t.Helper()
	output, err := c.Run(nil, arguments...)
	require.NoError(c.t, err, output)
	return strings.TrimSpace(output)
}

// GitInput runs git in the checkout with input on its standard input and answers its output.
func (c *Checkout) GitInput(input string, arguments ...string) string {
	c.t.Helper()
	output, err := c.run(strings.NewReader(input), nil, arguments...)
	require.NoError(c.t, err, output)
	return strings.TrimSpace(output)
}

// Run runs git in the checkout with extra configuration (key=value) and answers its output.
func (c *Checkout) Run(configuration []string, arguments ...string) (string, error) {
	return c.run(nil, configuration, arguments...)
}

// localReceivePack is the receive-pack a checkout's push runs in a local repository: git passes
// neither -c nor GIT_CONFIG_* to it, and with git's default receive.autogc it detaches a maintenance
// into the repository under test that holds objects/maintenance.lock past the push. The server's
// own receive-pack runs with receive.autogc=false as well.
const localReceivePack = "--receive-pack=git -c receive.autogc=false receive-pack"

func (c *Checkout) run(input io.Reader, configuration []string, arguments ...string) (string, error) {
	command := c.command(configuration, arguments...)
	command.Stdin = input
	output, err := command.CombinedOutput()
	return string(output), err
}

// command is git in the checkout, not yet run, with no configuration of the host's.
func (c *Checkout) command(configuration []string, arguments ...string) *exec.Cmd {
	if len(arguments) > 0 && arguments[0] == "push" {
		arguments = append([]string{"push", localReceivePack}, arguments[1:]...)
	}
	full := []string{"-C", c.Directory}
	for _, entry := range configuration {
		full = append(full, "-c", entry)
	}
	command := exec.CommandContext(c.t.Context(), "git", append(full, arguments...)...) //nolint:gosec // G204: the test's own git
	command.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull, "GIT_TERMINAL_PROMPT=0",
		"GIT_AUTHOR_NAME=builder", "GIT_AUTHOR_EMAIL=builder@example.com", "GIT_COMMITTER_NAME=builder", "GIT_COMMITTER_EMAIL=builder@example.com")
	return command
}

// Write writes a file of the working tree.
func (c *Checkout) Write(name, content string) {
	c.t.Helper()
	path := filepath.Join(c.Directory, name)
	require.NoError(c.t, os.MkdirAll(filepath.Dir(path), 0o750))
	require.NoError(c.t, os.WriteFile(path, []byte(content), 0o600))
}

// Snapshot commits the working tree as a parentless commit and answers it.
func (c *Checkout) Snapshot() string {
	c.t.Helper()
	c.Git("add", "-A")
	return c.Git("commit-tree", "-m", "snapshot", c.Git("write-tree"))
}

// Sending is git in the checkout, not yet run, that authenticates over HTTP as the run with its
// token. The token goes through git's environment, never its arguments.
func (c *Checkout) Sending(run, token string, arguments ...string) *exec.Cmd {
	command := c.command(nil, arguments...)
	command.Env = append(command.Env, "GIT_CONFIG_COUNT=2",
		"GIT_CONFIG_KEY_0=http.extraHeader", "GIT_CONFIG_VALUE_0=Authorization: Basic "+base64.StdEncoding.EncodeToString([]byte(run+":"+token)),
		"GIT_CONFIG_KEY_1=http.followRedirects", "GIT_CONFIG_VALUE_1=false")
	return command
}

// Push pushes refspec to the remote URL as the run with its token and answers git's output.
func (c *Checkout) Push(remote, run, token string, refspecs ...string) (string, error) {
	output, err := c.Sending(run, token, append([]string{"push", "--porcelain", remote}, refspecs...)...).CombinedOutput()
	return string(output), err
}
