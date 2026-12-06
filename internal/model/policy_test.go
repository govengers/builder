package model_test

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// A Go environment reads back exactly as it was written, and only so: the agent runs a unit run with
// what the leader keyed (B120, B130).
func TestAGoEnvironmentReadsBackOnlyAsWritten(t *testing.T) {
	t.Parallel()
	for _, environment := range []model.GoEnvironment{
		{GoArch: "amd64", GoAMD64: "v3", CGOEnabled: "0"},
		{GoArch: "arm64", GoARM64: "v8.0"},
		{},
	} {
		encoded, err := json.Marshal(environment)
		require.NoError(t, err)
		var read model.GoEnvironment
		require.NoError(t, json.Unmarshal(encoded, &read))
		require.Equal(t, environment, read)
	}
	frozen := `"GOENV=off","GOTOOLCHAIN=local","GOFLAGS=","GOWORK=off","GOEXPERIMENT="`
	for name, encoded := range map[string]string{
		"not a list":                      `{"GoArch":"amd64"}`,
		"without the frozen settings":     `["GOARCH=amd64"]`,
		"frozen settings in other order":  `["GOTOOLCHAIN=local","GOENV=off","GOFLAGS=","GOWORK=off","GOEXPERIMENT="]`,
		"an unknown variable":             `[` + frozen + `,"GOOS=linux"]`,
		"a wrong order":                   `[` + frozen + `,"GOAMD64=v1","GOARCH=amd64"]`,
		"a duplicate":                     `[` + frozen + `,"GOARCH=amd64","GOARCH=arm64"]`,
		"a level without GOARCH":          `[` + frozen + `,"GOAMD64=v1"]`,
		"an empty value":                  `[` + frozen + `,"GOARCH="]`,
		"an unknown GOARCH":               `[` + frozen + `,"GOARCH=pdp11"]`,
		"another architecture's level":    `[` + frozen + `,"GOARCH=arm64","GOAMD64=v3"]`,
		"a level Go does not read":        `[` + frozen + `,"GOARCH=amd64","GOAMD64=v5"]`,
		"an arm64 level Go does not read": `[` + frozen + `,"GOARCH=arm64","GOARM64=v9.6"]`,
		"a GOARCH with a flag":            `[` + frozen + `,"GOARCH=amd64 -x"]`,
		"CGO_ENABLED not 0 or 1":          `[` + frozen + `,"GOARCH=amd64","CGO_ENABLED=yes"]`,
		"a value with a newline":          `[` + frozen + `,"GOARCH=amd64","CGO_ENABLED=1\n"]`,
	} {
		var read model.GoEnvironment
		require.Error(t, json.Unmarshal([]byte(encoded), &read), name)
	}
}

// A job frame names every target setting, the unset ones empty, so an image's own never reaches a
// unit run (B87, B130).
func TestAJobFrameNamesEveryTargetSetting(t *testing.T) {
	t.Parallel()
	require.Equal(t, []string{
		"GOENV=off", "GOTOOLCHAIN=local", "GOFLAGS=", "GOWORK=off", "GOEXPERIMENT=", "GOARCH=amd64", "GOAMD64=v1",
		"GOOS=", "GOARM64=", "CGO_ENABLED=",
	}, model.GoEnvironment{GoArch: "amd64", GoAMD64: "v1"}.JobVariables())
}
