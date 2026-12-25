package cli

import (
	"bytes"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/pelletier/go-toml/v2"

	"github.com/govengers/builder/internal/netfail"
)

// The environment variables the CLI reads.
const (
	environmentURL     = "BUILDER_URL"
	environmentAPIKey  = "BUILDER_API_KEY" //nolint:gosec // G101: the name of the variable, not a key
	environmentProject = "BUILDER_PROJECT"
	environmentConfig  = "XDG_CONFIG_HOME"
)

// repositoryFileName names the file in a repository that names its project.
const repositoryFileName = ".builder.toml"

// settings is where the CLI talks to and for which project.
type settings struct {
	ServerURL string
	APIKey    string
	Project   string
	// trust is the command's (netfail.Trust), made as it connects.
	trust *netfail.Trust
}

// fileSettings is the content of a configuration file.
type fileSettings struct {
	URL     string `toml:"url"`
	APIKey  string `toml:"api_key"`
	Project string `toml:"project"`
}

// settingSources are the places a setting can come from, strongest first: a flag, the
// environment, the repository's .builder.toml, the user's configuration file.
type settingSources struct {
	flags       settings
	environment settings
	repository  fileSettings
	user        fileSettings
}

func (s settingSources) resolve() settings {
	return settings{
		ServerURL: firstNonEmpty(s.flags.ServerURL, s.environment.ServerURL, s.repository.URL, s.user.URL),
		APIKey:    firstNonEmpty(s.flags.APIKey, s.environment.APIKey, s.user.APIKey),
		Project:   firstNonEmpty(s.flags.Project, s.environment.Project, s.repository.Project, s.user.Project),
	}
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

func environmentSettings(environment map[string]string) settings {
	return settings{
		ServerURL: environment[environmentURL],
		APIKey:    environment[environmentAPIKey],
		Project:   environment[environmentProject],
	}
}

// PlainServerURL is the server's URL as it is used and may be said. A user and password are
// dropped, which the API key replaces; a query or a fragment is refused, since no path can follow
// one. A URL that does not parse is handed on for its user to refuse. No error names the URL.
func PlainServerURL(raw string) (string, error) {
	server, err := url.Parse(raw)
	if err != nil {
		return raw, nil //nolint:nilerr // its user refuses it, without naming it
	}
	if server.RawQuery != "" || server.ForceQuery || strings.Contains(raw, "#") {
		return "", errors.New("the server URL takes no query and no fragment")
	}
	if server.User == nil {
		return raw, nil
	}
	server.User = nil
	return server.String(), nil
}

// userConfigurationPath is `$XDG_CONFIG_HOME/builder/config.toml`, by default
// `~/.config/builder/config.toml` on every platform.
func userConfigurationPath(environment map[string]string, homeDirectory string) string {
	base := environment[environmentConfig]
	if base == "" {
		base = filepath.Join(homeDirectory, ".config")
	}
	return filepath.Join(base, "builder", "config.toml")
}

// repositoryFilePath answers the .builder.toml nearest above directory, looking no further up
// than the repository's root (the first directory with a .git entry), or "" when there is none.
func repositoryFilePath(directory string) string {
	for current := directory; ; {
		candidate := filepath.Join(current, repositoryFileName)
		if fileExists(candidate) {
			return candidate
		}
		parent := filepath.Dir(current)
		if fileExists(filepath.Join(current, ".git")) || parent == current {
			return ""
		}
		current = parent
	}
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// readSettingsFile reads a configuration file; a missing one is empty. Unknown keys are refused,
// so a misspelt key is not silently ignored.
func readSettingsFile(path string) (fileSettings, error) {
	if path == "" {
		return fileSettings{}, nil
	}
	content, err := os.ReadFile(path) //nolint:gosec // G304: the user's own configuration file
	if errors.Is(err, os.ErrNotExist) {
		return fileSettings{}, nil
	}
	if err != nil {
		return fileSettings{}, fmt.Errorf("read %s: %w", path, err)
	}
	var read fileSettings
	decoder := toml.NewDecoder(bytes.NewReader(content)).DisallowUnknownFields()
	if err := decoder.Decode(&read); err != nil {
		return fileSettings{}, fmt.Errorf("read %s: %w", path, describeDecodeError(err))
	}
	return read, nil
}

// describeDecodeError names the unknown keys of a strict decode, which go-toml's message does
// not.
func describeDecodeError(err error) error {
	var strictError *toml.StrictMissingError
	if !errors.As(err, &strictError) {
		return err
	}
	keys := make([]string, 0, len(strictError.Errors))
	for _, unknown := range strictError.Errors {
		keys = append(keys, strings.Join(unknown.Key(), "."))
	}
	return fmt.Errorf("unknown keys %s (known: url, api_key, project): %w", strings.Join(keys, ", "), err)
}

// readRepositoryFile reads a repository's .builder.toml, which is committed and so must never
// hold the API key.
func readRepositoryFile(path string) (fileSettings, error) {
	read, err := readSettingsFile(path)
	if err != nil {
		return fileSettings{}, err
	}
	if read.APIKey != "" {
		return fileSettings{}, fmt.Errorf("%s holds api_key: the API key never lives in the repository; set %s or put it in the user's configuration file", path, environmentAPIKey)
	}
	return read, nil
}
