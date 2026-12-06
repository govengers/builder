package model_test

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// A unit's job environment is B90's fixed one with the frame's Go environment over it, without the
// variables naming the execution: what a unit's key reads (B121); the frame itself carries those too.
func TestAUnitsJobEnvironmentIsTheKeyedOne(t *testing.T) {
	t.Parallel()
	environment := model.GoEnvironment{GoArch: "amd64", GoAMD64: "v1"}
	require.Equal(t, map[string]string{
		"HOME": "/home/builder", "TZ": "UTC", "CI": "true", "GOCACHE": "/cache/go-build", "GOMODCACHE": "/cache/go-mod",
		"BUN_INSTALL_CACHE_DIR": "/cache/bun", "GOLANGCI_LINT_CACHE": "/cache/golangci-lint",
		"GOENV": "off", "GOTOOLCHAIN": "local", "GOFLAGS": "", "GOWORK": "off", "GOEXPERIMENT": "",
		"GOARCH": "amd64", "GOAMD64": "v1", "GOOS": "", "GOARM64": "", "CGO_ENABLED": "",
	}, model.UnitJobEnvironment(environment, nil))
	require.Equal(t, "on", model.UnitJobEnvironment(environment, []string{"GOFLAGS=on"})["GOFLAGS"], "the frame's own variables win, as the runner merges them")
	run, assignment := uuid.New(), uuid.New()
	require.Equal(t, append([]string{"BUILDER_RUN_ID=" + run.String(), "BUILDER_ASSIGNMENT_ID=" + assignment.String()}, environment.JobVariables()...),
		model.UnitJobVariables(run, assignment, environment))
}
