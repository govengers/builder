package git_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
)

func TestGitGetsNoSettingOfTheServer(t *testing.T) {
	t.Setenv("SEAL_KEYS", "k")
	t.Setenv("DATABASE_URL", "postgres://example.com")
	t.Setenv("GIT_DIR", "/elsewhere")

	environment := git.IsolatedEnvironment("/data/home")

	names := make([]string, 0, len(environment))
	for _, entry := range environment {
		name, _, _ := strings.Cut(entry, "=")
		names = append(names, name)
	}
	require.ElementsMatch(t, []string{
		"PATH", "HOME", "XDG_CONFIG_HOME", "LANG", "TZ", "GIT_CONFIG_NOSYSTEM", "GIT_CONFIG_GLOBAL", "GIT_ATTR_NOSYSTEM", "GIT_TERMINAL_PROMPT",
	}, names)
	require.Contains(t, environment, "HOME=/data/home", "an empty home of the server's, never the server's own")
}
