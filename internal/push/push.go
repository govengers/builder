// Package push sends a snapshot commit to the server's git remote as `refs/runs/<run id>` (B10,
// B64).
//
// The push runs from a scratch repository of its own that borrows the caller's objects through
// an alternates file, with an empty git configuration and no hooks. Nothing of the caller's git
// setup (credential helpers, `url.<base>.insteadOf`, a pre-push hook, `core.hooksPath`, trace
// variables) applies to it, so none of it can break the push or see the push token.
//
// The push token travels as an `Authorization: Basic` header that git reads from its
// environment (GIT_CONFIG_COUNT with http.extraHeader). It is never an argument, so the process
// list does not show it; it is never written to a configuration file; and it is cut from git's
// error output before that output reaches an error.
package push

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/govengers/builder/internal/git"
)

// Target is where a snapshot goes: the server's git remote of a project and the run it belongs
// to.
type Target struct {
	// ServerURL is the server's base URL; the remote is `<ServerURL>/git/<Project>.git`.
	ServerURL string
	Project   string
	RunID     string
	// PushToken is the run's push token (B64), the password of HTTP basic authentication.
	PushToken string
}

const redacted = "[redacted]"

// Push pushes commit from the repository that holds directory to target as
// `refs/runs/<run id>`.
func Push(ctx context.Context, directory, commit string, target Target) error {
	remote, err := remoteURL(target)
	if err != nil {
		return err
	}
	objects, err := objectDirectory(ctx, directory)
	if err != nil {
		return err
	}
	scratch, err := os.MkdirTemp("", "builder-push-")
	if err != nil {
		return fmt.Errorf("push: scratch directory: %w", err)
	}
	defer func() { _ = os.RemoveAll(scratch) }() // only our own scratch repository lives there

	if err := borrowObjects(ctx, scratch, objects); err != nil {
		return err
	}
	_, err = git.Run(ctx, git.Invocation{
		Directory:   scratch,
		Arguments:   []string{"push", "--quiet", "--no-verify", remote, commit + ":refs/runs/" + target.RunID},
		Environment: pushEnvironment(scratch, target),
	})
	if err != nil {
		return fmt.Errorf("push %s to run %s: %w", shortCommit(commit), target.RunID, redact(err, target))
	}
	return nil
}

func remoteURL(target Target) (string, error) {
	server, err := url.Parse(target.ServerURL)
	if err != nil {
		return "", fmt.Errorf("push: server URL %q: %w", target.ServerURL, err)
	}
	if server.Scheme != "http" && server.Scheme != "https" {
		return "", fmt.Errorf("push: server URL %q is not http or https", target.ServerURL)
	}
	if target.Project == "" || target.RunID == "" || target.PushToken == "" {
		return "", errors.New("push: project, run id and push token are required")
	}
	return server.JoinPath("git", target.Project+".git").String(), nil
}

func objectDirectory(ctx context.Context, directory string) (string, error) {
	output, err := git.Run(ctx, git.Invocation{
		Directory:   directory,
		Arguments:   []string{"rev-parse", "--path-format=absolute", "--git-path", "objects"},
		Environment: git.WithoutRepositoryOverrides(os.Environ()),
	})
	if err != nil {
		return "", fmt.Errorf("push: %s is not inside a git repository: %w", directory, err)
	}
	return strings.TrimSpace(string(output)), nil
}

// borrowObjects makes scratch a bare repository without hooks whose object database reads the
// caller's (gitrepository-layout: objects/info/alternates).
func borrowObjects(ctx context.Context, scratch, objects string) error {
	_, err := git.Run(ctx, git.Invocation{
		Directory:   scratch,
		Arguments:   []string{"init", "--quiet", "--bare", "--template=", "."},
		Environment: isolatedEnvironment(),
	})
	if err != nil {
		return fmt.Errorf("push: scratch repository: %w", err)
	}
	information := filepath.Join(scratch, "objects", "info")
	if err := os.MkdirAll(information, 0o700); err != nil {
		return fmt.Errorf("push: scratch repository: %w", err)
	}
	if err := os.WriteFile(filepath.Join(information, "alternates"), []byte(objects+"\n"), 0o600); err != nil {
		return fmt.Errorf("push: scratch repository: %w", err)
	}
	return nil
}

// pushEnvironment is isolatedEnvironment plus the configuration of this push, given through
// GIT_CONFIG_COUNT so it lives in git's environment only.
func pushEnvironment(scratch string, target Target) []string {
	configuration := [][2]string{
		{"http.extraHeader", "Authorization: Basic " + basicCredential(target)},
		// A redirect could carry the header to another host.
		{"http.followRedirects", "false"},
	}
	environment := append(isolatedEnvironment(), "GIT_DIR="+scratch, "GIT_CONFIG_COUNT="+strconv.Itoa(len(configuration)))
	for index, entry := range configuration {
		environment = append(environment,
			"GIT_CONFIG_KEY_"+strconv.Itoa(index)+"="+entry[0],
			"GIT_CONFIG_VALUE_"+strconv.Itoa(index)+"="+entry[1],
		)
	}
	return environment
}

// isolatedEnvironment is the process environment without any git variable except the TLS ones
// (a private certificate authority), with neither system nor global configuration and with
// prompts off: a failed authentication fails instead of asking anyone.
func isolatedEnvironment() []string {
	environment := git.Without(os.Environ(), func(name string) bool {
		if name == "SSH_ASKPASS" {
			return true
		}
		return strings.HasPrefix(name, "GIT_") && !strings.HasPrefix(name, "GIT_SSL_")
	})
	return append(environment,
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_CONFIG_GLOBAL="+os.DevNull,
		"GIT_TERMINAL_PROMPT=0",
	)
}

func basicCredential(target Target) string {
	return base64.StdEncoding.EncodeToString([]byte(target.RunID + ":" + target.PushToken))
}

// redact cuts the push token, in clear and as the basic credential, from a git failure.
func redact(err error, target Target) error {
	var exitError *git.ExitError
	if !errors.As(err, &exitError) {
		return err
	}
	replacer := strings.NewReplacer(target.PushToken, redacted, basicCredential(target), redacted)
	return fmt.Errorf("git push: exit status %d: %s", exitError.ExitCode, replacer.Replace(exitError.Stderr))
}

func shortCommit(commit string) string {
	const shortLength = 12
	if len(commit) > shortLength {
		return commit[:shortLength]
	}
	return commit
}
